"""Session .jsonl O(1) tail snapshot, zero-progress atomic rollback, and compact_boundary accurate token reader."""

from __future__ import annotations

from dataclasses import dataclass
import fcntl
import hashlib
import json
import os
from typing import Any, Optional, Tuple


@dataclass(frozen=True)
class JsonlSnapshot:
    """Byte-level tail snapshot taken before submitting a new turn to a CLI session .jsonl file."""

    path: str
    existed: bool
    size_bytes: int
    tail_sha256: str
    tail_window_len: int


def snapshot_session_jsonl(jsonl_path: str, tail_bytes: int = 4096) -> JsonlSnapshot:
    """Captures an O(1) tail SHA-256 + byte-offset snapshot of `jsonl_path` under shared flock."""
    path = str(jsonl_path or "").strip()
    if not path:
        return JsonlSnapshot(path="", existed=False, size_bytes=0, tail_sha256="", tail_window_len=0)

    win_cap = max(1, int(tail_bytes))
    try:
        with open(path, "rb") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_SH)
            try:
                fh.seek(0, os.SEEK_END)
                size = fh.tell()
                if size <= 0:
                    return JsonlSnapshot(
                        path=path,
                        existed=True,
                        size_bytes=0,
                        tail_sha256=hashlib.sha256(b"").hexdigest(),
                        tail_window_len=0,
                    )
                start = max(0, size - win_cap)
                fh.seek(start, os.SEEK_SET)
                tail = fh.read(size - start)
                actual_size = start + len(tail)
                return JsonlSnapshot(
                    path=path,
                    existed=True,
                    size_bytes=actual_size,
                    tail_sha256=hashlib.sha256(tail).hexdigest(),
                    tail_window_len=len(tail),
                )
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except FileNotFoundError:
        return JsonlSnapshot(path=path, existed=False, size_bytes=0, tail_sha256="", tail_window_len=0)
    except OSError:
        # Non-ENOENT I/O errors return empty path so rollback fails safe without touching anything.
        return JsonlSnapshot(path="", existed=False, size_bytes=0, tail_sha256="", tail_window_len=0)


def rollback_zero_progress_jsonl(
    snap: Optional[JsonlSnapshot],
    *,
    allow_unlink_new: bool = False,
) -> Tuple[bool, str]:
    """
    Atomically truncates garbage lines appended by a 0-progress failed turn AFTER the subprocess has exited.
    Invariants:
      - Exclusive flock (LOCK_EX) during verification + truncate + fsync.
      - Verifies cur_size > snap.size_bytes, exact tail SHA-256 match, and trailing newline boundary
        (byte at offset size_bytes - 1 == b"\\n" when size_bytes > 0).
      - Fails safe (0 mutation) if any check mismatches.
    """
    if snap is None or not snap.path:
        return False, "empty_snapshot"
    if not os.path.exists(snap.path):
        return False, "missing_file"

    if not snap.existed:
        if not allow_unlink_new:
            return False, "new_file_preserved"
        try:
            with open(snap.path, "r+b") as fh:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                try:
                    fh.seek(0, os.SEEK_END)
                    cur_size = fh.tell()
                    fh.truncate(0)
                    fh.flush()
                    os.fsync(fh.fileno())
                    try:
                        os.unlink(snap.path)
                    except FileNotFoundError:
                        pass
                finally:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            return True, f"unlinked_new_file(bytes={cur_size})"
        except FileNotFoundError:
            return False, "missing_file"
        except OSError as exc:
            return False, f"os_error:{exc}"

    try:
        with open(snap.path, "r+b") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                fh.seek(0, os.SEEK_END)
                cur_size = fh.tell()
                if cur_size < snap.size_bytes:
                    return False, "file_shrank"
                if cur_size == snap.size_bytes:
                    return False, "no_growth"

                if snap.size_bytes > 0:
                    if snap.tail_window_len <= 0 or snap.tail_window_len > snap.size_bytes:
                        return False, "invalid_snapshot_window"
                    fh.seek(snap.size_bytes - snap.tail_window_len, os.SEEK_SET)
                    cur_tail = fh.read(snap.tail_window_len)
                    if len(cur_tail) != snap.tail_window_len:
                        return False, "short_tail_read"
                    if hashlib.sha256(cur_tail).hexdigest() != snap.tail_sha256:
                        return False, "tail_hash_mismatch"
                    if not cur_tail.endswith(b"\n"):
                        return False, "missing_newline_boundary"

                fh.truncate(snap.size_bytes)
                fh.flush()
                os.fsync(fh.fileno())
                dropped = cur_size - snap.size_bytes
                return True, f"truncated(dropped_bytes={dropped})"
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except FileNotFoundError:
        return False, "missing_file"
    except OSError as exc:
        return False, f"os_error:{exc}"


def extract_compact_boundary_post_tokens(ev: Any) -> Optional[int]:
    """
    Extracts post-compaction token count from Claude stream-json / .jsonl `system/compact_boundary` events.
    Returns None for non-compact_boundary events; returns int (>= 0) when compact_boundary is recognized.
    """
    if not isinstance(ev, dict):
        return None
    if ev.get("type") != "system" or ev.get("subtype") != "compact_boundary":
        return None
    meta = ev.get("compactMetadata")
    if not isinstance(meta, dict):
        meta = ev.get("compact_metadata")
    if isinstance(meta, dict):
        for key in ("postTokens", "post_tokens", "afterTokens", "after_tokens"):
            val = meta.get(key)
            if val is not None and not isinstance(val, bool):
                try:
                    n = int(val)
                    return max(0, n)
                except (TypeError, ValueError):
                    pass
    return 0


def read_accurate_jsonl_ctx_tokens(jsonl_path: str, *, max_scan_bytes: int = 2 * 1024 * 1024) -> Optional[int]:
    """
    Reads the latest context token count from a Claude session .jsonl file in reverse order.
    Stops immediately at `system/compact_boundary` (returning its postTokens) so pre-compaction
    usage entries never cause false secondary rollovers.
    """
    path = str(jsonl_path or "").strip()
    if not path or not os.path.isfile(path):
        return None
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            if size <= 0:
                return 0
            start = max(0, size - max(4096, int(max_scan_bytes)))
            fh.seek(start, os.SEEK_SET)
            raw = fh.read(size - start)
    except OSError:
        return None

    lines = raw.splitlines()
    # If we started mid-line, drop the partial leading fragment.
    if start > 0 and lines:
        lines = lines[1:]

    for line_b in reversed(lines):
        if b"compact_boundary" not in line_b and b'"usage"' not in line_b:
            continue
        try:
            ev = json.loads(line_b.decode("utf-8", errors="replace"))
        except (ValueError, UnicodeError):
            continue
        if not isinstance(ev, dict):
            continue
        post_tok = extract_compact_boundary_post_tokens(ev)
        if post_tok is not None:
            return post_tok
        # Check assistant / result usage
        usage = None
        msg = ev.get("message")
        if isinstance(msg, dict) and isinstance(msg.get("usage"), dict):
            usage = msg["usage"]
        elif isinstance(ev.get("usage"), dict):
            usage = ev["usage"]
        if isinstance(usage, dict):
            inp = int(usage.get("input_tokens") or 0)
            cr = int(usage.get("cache_read_input_tokens") or 0)
            cc = int(usage.get("cache_creation_input_tokens") or 0)
            total = inp + cr + cc
            if total > 0:
                return total
    return None
