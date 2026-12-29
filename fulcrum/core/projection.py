"""One-way read-only Markdown workspace projection (e.g. Obsidian Vault) & desensitized pool activity sampler."""

from __future__ import annotations

import hashlib
import os
import re
import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Tuple

from fulcrum.core.guardrails import redact_secrets

MAX_PROJECTION_BYTES = 500 * 1024  # 500 KiB hard cap per projected file
_PRIVATE_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


def normalize_projection_relpath(rel_path: str) -> str:
    """Validates a relative projection path, rejecting traversal, leading slash, backslash, and control chars."""
    raw = str(rel_path or "").strip()
    if not raw or raw.startswith("/") or "\\" in raw or _CONTROL_CHAR_RE.search(raw):
        return ""
    parts = [p for p in raw.split("/") if p]
    if not parts or any(seg in (".", "..") for seg in parts):
        return ""
    return "/".join(parts)


def sanitize_projection_content(content: str, extra_secrets: Iterable[str] = ()) -> Tuple[Optional[str], str]:
    """Blocks PEM private keys completely and redacts tokens/API keys before external projection."""
    text = str(content if content is not None else "")
    if _PRIVATE_KEY_RE.search(text):
        return None, "sensitive_private_key_blocked"
    return redact_secrets(text, extra_secrets), ""


def truncate_utf8_bytes(text: str, *, max_bytes: int = MAX_PROJECTION_BYTES, local_path: str = "") -> Tuple[str, bool]:
    """Truncates text strictly by UTF-8 byte length without splitting multi-byte codepoints."""
    raw = str(text or "")
    encoded = raw.encode("utf-8")
    if len(encoded) <= max_bytes:
        return raw, False
    loc_hint = f"（完整原件保留于本机：{local_path}）" if local_path else ""
    suffix = f"\n\n---\n> ⚠️ 内容超出单文件投影上限，已安全截断{loc_hint}\n"
    suffix_bytes = suffix.encode("utf-8")
    if len(suffix_bytes) >= max_bytes:
        return encoded[:max_bytes].decode("utf-8", errors="ignore"), True
    budget = max_bytes - len(suffix_bytes)
    prefix = encoded[:budget].decode("utf-8", errors="ignore")
    final = prefix + suffix
    if len(final.encode("utf-8")) > max_bytes:
        final = final.encode("utf-8")[:max_bytes].decode("utf-8", errors="ignore")
    return final, True


class WorkspaceProjector:
    """
    One-way, read-only local Markdown mirror (e.g., to an Obsidian Vault or synced knowledge folder).

    Invariants:
      1. One-way read-only: Fulcrum SQLite & data_dir remain the sole authoritative source of truth.
      2. SHA-256 idempotent skip: unchanged documents trigger 0 disk writes.
      3. Secret safety: PEM private keys hard-blocked, tokens/API keys redacted.
      4. UTF-8 byte-safe truncation (<= 500 KiB) & strict path containment.
      5. Fail-soft async execution: projection I/O never raises or blocks the kernel loop.
    """

    def __init__(self, target_dir: str = "", *, extra_secrets_fn=None) -> None:
        self._lock = threading.Lock()
        self._target_dir = os.path.abspath(os.path.expanduser(target_dir)) if str(target_dir or "").strip() else ""
        self._extra_secrets_fn = extra_secrets_fn
        self._hash_cache: Dict[str, str] = {}

    @property
    def enabled(self) -> bool:
        return bool(self._target_dir)

    def configure(self, target_dir: str) -> None:
        with self._lock:
            new_dir = os.path.abspath(os.path.expanduser(target_dir)) if str(target_dir or "").strip() else ""
            if new_dir != self._target_dir:
                self._target_dir = new_dir
                self._hash_cache.clear()

    def project_document(
        self,
        rel_path: str,
        content: str,
        *,
        local_source_path: str = "",
        extra_secrets: Iterable[str] = (),
    ) -> Dict[str, Any]:
        with self._lock:
            root = self._target_dir
        if not root:
            return {"ok": False, "skipped": True, "reason": "projection_disabled"}

        norm = normalize_projection_relpath(rel_path)
        if not norm:
            return {"ok": False, "skipped": True, "reason": "invalid_relpath"}

        secrets_list = list(extra_secrets)
        if callable(self._extra_secrets_fn):
            try:
                secrets_list.extend(self._extra_secrets_fn())
            except Exception:
                pass

        sanitized, err = sanitize_projection_content(content, secrets_list)
        if sanitized is None:
            return {"ok": False, "skipped": True, "reason": err}

        bounded, truncated = truncate_utf8_bytes(sanitized, local_path=local_source_path)
        digest = hashlib.sha256(bounded.encode("utf-8")).hexdigest()

        with self._lock:
            if self._hash_cache.get(norm) == digest:
                return {"ok": True, "skipped": True, "reason": "unchanged_sha256", "path": norm}

        try:
            root_real = os.path.realpath(root)
            os.makedirs(root_real, mode=0o700, exist_ok=True)
            dest = os.path.abspath(os.path.join(root_real, norm))
            dest_parent = os.path.dirname(dest)
            os.makedirs(dest_parent, mode=0o700, exist_ok=True)
            if os.path.commonpath([os.path.realpath(dest_parent), root_real]) != root_real:
                return {"ok": False, "skipped": True, "reason": "path_escape_blocked"}
            tmp = f"{dest}.tmp.{os.getpid()}.{threading.get_ident()}"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(bounded)
            os.replace(tmp, dest)
            with self._lock:
                self._hash_cache[norm] = digest
            return {"ok": True, "skipped": False, "path": dest, "sha256": digest, "truncated": truncated}
        except OSError as exc:
            return {"ok": False, "skipped": False, "reason": f"io_error:{exc}"}

    def project_document_async(
        self,
        rel_path: str,
        content: str,
        *,
        local_source_path: str = "",
        extra_secrets: Iterable[str] = (),
    ) -> None:
        if not self.enabled:
            return

        def _bg() -> None:
            try:
                self.project_document(
                    rel_path,
                    content,
                    local_source_path=local_source_path,
                    extra_secrets=extra_secrets,
                )
            except Exception:
                pass

        threading.Thread(target=_bg, daemon=True, name="fulcrum-projection").start()


def collect_pool_activity_summary(
    *,
    leaders: List[Dict[str, Any]],
    active_workers: List[Dict[str, Any]],
    pending_decisions: int = 0,
    active_waves: int = 0,
) -> Dict[str, Any]:
    """
    Produces a strictly desensitized multi-layer pool activity summary.
    L3 Privacy Invariant: NEVER exposes external peer IDs, external chat content, or external task titles.
    """
    owner_running_leaders = 0
    ext_running_leaders = 0
    for ld in leaders or []:
        busy = bool(int(ld.get("active_turns") or 0) > 0 or str(ld.get("status") or "") == "running")
        if not busy:
            continue
        if str(ld.get("scope") or "owner") == "external_readonly":
            ext_running_leaders += 1
        else:
            owner_running_leaders += 1

    owner_write_ids: List[str] = []
    owner_read_ids: List[str] = []
    ext_worker_count = 0
    for w in active_workers or []:
        scope = str(w.get("session_scope") or "owner")
        if scope == "external_readonly":
            ext_worker_count += 1
            continue
        short_id = str(w.get("instance_id") or w.get("task_id") or "")[:24]
        if str(w.get("exec_mode") or "") == "read":
            owner_read_ids.append(short_id)
        else:
            owner_write_ids.append(short_id)

    total_busy = owner_running_leaders + ext_running_leaders + len(owner_write_ids) + len(owner_read_ids) + ext_worker_count
    state = "busy" if total_busy > 0 else "idle"
    return {
        "state": state,
        "owner_running_leaders": owner_running_leaders,
        "external_running_leaders": ext_running_leaders,
        "owner_active_write_workers": len(owner_write_ids),
        "owner_active_read_workers": len(owner_read_ids),
        "external_active_workers": ext_worker_count,
        "owner_worker_ids": (owner_write_ids + owner_read_ids)[:12],
        "pending_decisions": int(pending_decisions),
        "active_waves": int(active_waves),
        "sampled_at": time.time(),
    }
