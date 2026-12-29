"""5-gate stale Git worktree GC, tiered run-artifact GC, atomic log rotation & test prod-data hard guard (I-12)."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from fulcrum.core.store import StateStore

PROTECTED_GC_STATUSES = frozenset({"starting", "running", "queued", "waiting_gate", "warm_standby", "verifying"})
DEFAULT_WORKTREE_MAX_AGE_HOURS = 72.0
DEFAULT_STREAM_MAX_AGE_DAYS = 3.0
DEFAULT_TMP_MAX_AGE_HOURS = 24.0
DEFAULT_LOG_MAX_BYTES = 20 * 1024 * 1024
ALLOW_PROD_IN_TEST_ENV = "FULCRUM_ALLOW_PROD_IN_TEST"


def is_test_runtime() -> bool:
    """Detects unittest / pytest execution so production ~/.fulcrum data is protected (Invariant I-12)."""
    if "pytest" in sys.modules or os.environ.get("PYTEST_CURRENT_TEST"):
        return True
    if "unittest" in sys.modules:
        argv0 = os.path.basename(str(sys.argv[0] or "")).lower()
        joined = " ".join(str(a) for a in sys.argv[:4]).lower()
        if "unittest" in joined or argv0.startswith("test_"):
            return True
    return False


def _default_prod_root_realpath() -> str:
    """Resolves the OS account's real ~/.fulcrum path (immune to tests patching os.environ['HOME'] to a temp dir)."""
    real_home = ""
    try:
        import pwd

        real_home = pwd.getpwuid(os.getuid()).pw_dir
    except Exception:
        real_home = os.path.expanduser("~")
    return os.path.realpath(os.path.join(real_home, ".fulcrum"))


def guard_prod_data_dir(*paths: str, dry_run: bool = False) -> None:
    """
    Invariant I-12: Under test runtimes, refuses non-dry-run destructive operations targeting real
    `~/.fulcrum` (or any descendant) unless `FULCRUM_ALLOW_PROD_IN_TEST=1` is explicitly set.
    """
    if dry_run or not is_test_runtime():
        return
    if os.environ.get(ALLOW_PROD_IN_TEST_ENV) == "1":
        return
    prod_real = _default_prod_root_realpath()
    for p in paths:
        if not p:
            continue
        target_real = os.path.realpath(os.path.abspath(os.path.expanduser(str(p))))
        if target_real == prod_real or target_real.startswith(prod_real + os.sep):
            raise RuntimeError(
                f"Invariant I-12: test process refused mutating real production Fulcrum directory: {target_real} "
                f"(use a temporary directory or set {ALLOW_PROD_IN_TEST_ENV}=1)"
            )


def _run_git(cwd: str, *args: str, timeout: float = 10.0) -> Tuple[int, str, str]:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=timeout,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
            check=False,
        )
        return int(proc.returncode), proc.stdout or "", proc.stderr or ""
    except (OSError, subprocess.TimeoutExpired) as exc:
        return -1, "", str(exc)


def _resolve_main_repo_for_worktree(wt_path: str) -> str:
    rc, out, _ = _run_git(wt_path, "rev-parse", "--git-common-dir")
    if rc != 0 or not out.strip():
        return ""
    common = out.strip()
    if not os.path.isabs(common):
        common = os.path.normpath(os.path.join(wt_path, common))
    if os.path.basename(common) == ".git":
        return os.path.dirname(common)
    return ""


def _is_branch_merged_into_default(wt_path: str) -> bool:
    rc_head, head_sha, _ = _run_git(wt_path, "rev-parse", "HEAD")
    if rc_head != 0 or not head_sha.strip():
        return False
    head_sha = head_sha.strip()
    for candidate in ("origin/main", "origin/master", "main", "master"):
        rc_ref, _, _ = _run_git(wt_path, "rev-parse", "--verify", "--quiet", candidate)
        if rc_ref == 0:
            rc_anc, _, _ = _run_git(wt_path, "merge-base", "--is-ancestor", head_sha, candidate)
            if rc_anc == 0:
                return True
    return False


def _latest_dir_mtime(path: str) -> float:
    try:
        newest = os.lstat(path).st_mtime
    except OSError:
        return time.time()
    try:
        for entry in os.scandir(path):
            try:
                mt = entry.stat(follow_symlinks=False).st_mtime
                if mt > newest:
                    newest = mt
            except OSError:
                pass
    except OSError:
        pass
    return newest


def _active_worktree_paths_from_store(store: Optional["StateStore"]) -> Set[str]:
    protected: Set[str] = set()
    if store is None:
        return protected
    try:
        sessions = store.list_sessions(limit=500)
    except Exception:
        return protected
    for rec in sessions:
        if rec.status in PROTECTED_GC_STATUSES or rec.keep_open:
            for meta in (rec.worktrees or {}).values():
                wp = str((meta or {}).get("worktree_path") or "").strip()
                if wp:
                    protected.add(os.path.realpath(os.path.abspath(wp)))
    return protected


def gc_stale_worktrees(
    worktrees_root: str,
    *,
    store: Optional["StateStore"] = None,
    max_age_hours: float = DEFAULT_WORKTREE_MAX_AGE_HOURS,
    dry_run: bool = False,
    now: Optional[float] = None,
    extra_protected_paths: Iterable[str] = (),
) -> Dict[str, Any]:
    """
    5-Gate Stale Worktree GC:
      Gate 1: Real non-symlink directory strictly inside `worktrees_root` with `.git` file.
      Gate 2: Not referenced by any active/protected/keep_open session in SQLite (or extra_protected_paths).
      Gate 3: Clean `git status --porcelain` (never deletes uncommitted work).
      Gate 4: Branch merged into main/master OR older than `max_age_hours`.
      Gate 5: Re-verifies Gate 2 immediately before removal to prevent TOCTOU races.
    """
    root = os.path.abspath(os.path.expanduser(str(worktrees_root or "")))
    guard_prod_data_dir(root, dry_run=dry_run)
    now_ts = time.time() if now is None else float(now)
    max_age_sec = max(0.0, float(max_age_hours)) * 3600.0
    result: Dict[str, Any] = {
        "root": root,
        "dry_run": bool(dry_run),
        "scanned": 0,
        "removed": [],
        "skipped": [],
    }
    if not os.path.isdir(root):
        return result

    root_real = os.path.realpath(root)
    protected = _active_worktree_paths_from_store(store)
    for ep in extra_protected_paths:
        if ep:
            protected.add(os.path.realpath(os.path.abspath(ep)))

    # Worktrees are nested as `<worktrees_root>/<task_id>/<repo_name>` or direct `<worktrees_root>/<name>`.
    candidates: List[str] = []
    try:
        for entry in os.scandir(root):
            if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                continue
            if os.path.isfile(os.path.join(entry.path, ".git")):
                candidates.append(entry.path)
            else:
                try:
                    for sub in os.scandir(entry.path):
                        if not sub.is_symlink() and sub.is_dir(follow_symlinks=False):
                            if os.path.isfile(os.path.join(sub.path, ".git")):
                                candidates.append(sub.path)
                except OSError:
                    pass
    except OSError:
        return result

    for wt_path in sorted(candidates):
        result["scanned"] += 1
        wt_real = os.path.realpath(wt_path)
        # Gate 1: containment & non-symlink
        if not wt_real.startswith(root_real + os.sep):
            result["skipped"].append({"path": wt_path, "reason": "outside_root"})
            continue
        # Gate 2: not active/protected
        if wt_real in protected:
            result["skipped"].append({"path": wt_path, "reason": "active_session"})
            continue
        # Gate 3: clean git status
        rc_st, out_st, _ = _run_git(wt_path, "status", "--porcelain")
        if rc_st != 0 or out_st.strip():
            result["skipped"].append({"path": wt_path, "reason": "dirty_or_git_error"})
            continue
        # Gate 4: merged OR exceeds max_age_hours
        age_sec = max(0.0, now_ts - _latest_dir_mtime(wt_path))
        merged = _is_branch_merged_into_default(wt_path)
        if not merged and age_sec < max_age_sec:
            result["skipped"].append({"path": wt_path, "reason": "unmerged_and_recent"})
            continue

        if dry_run:
            result["removed"].append({"path": wt_path, "merged": merged, "age_hours": round(age_sec / 3600.0, 2)})
            continue

        # Gate 5: TOCTOU re-check against SQLite immediately prior to deletion
        fresh_protected = _active_worktree_paths_from_store(store)
        if wt_real in fresh_protected:
            result["skipped"].append({"path": wt_path, "reason": "became_active_toctou"})
            continue

        main_repo = _resolve_main_repo_for_worktree(wt_path)
        removed_ok = False
        if main_repo and os.path.isdir(main_repo):
            rc_rm, _, _ = _run_git(main_repo, "worktree", "remove", wt_path)
            removed_ok = (rc_rm == 0)
        if not removed_ok and os.path.isdir(wt_path):
            shutil.rmtree(wt_path, ignore_errors=True)
            removed_ok = not os.path.exists(wt_path)
            if main_repo and os.path.isdir(main_repo):
                _run_git(main_repo, "worktree", "prune")
        if removed_ok:
            # Remove empty parent task directory if inside root
            parent = os.path.dirname(wt_path)
            if os.path.realpath(parent) != root_real:
                try:
                    if os.path.isdir(parent) and not os.listdir(parent):
                        os.rmdir(parent)
                except OSError:
                    pass
            result["removed"].append({"path": wt_path, "merged": merged, "age_hours": round(age_sec / 3600.0, 2)})
        else:
            result["skipped"].append({"path": wt_path, "reason": "remove_failed"})

    return result


def gc_stale_artifacts(
    data_dir: str,
    *,
    store: Optional["StateStore"] = None,
    stream_max_age_days: float = DEFAULT_STREAM_MAX_AGE_DAYS,
    tmp_max_age_hours: float = DEFAULT_TMP_MAX_AGE_HOURS,
    dry_run: bool = False,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Tiered Artifact GC:
      1. `<data_dir>/runs/<instance_id>/events.jsonl` (and rotated segments): only pruned for
         terminal non-protected instances older than `stream_max_age_days`. Always preserves
         `meta.json`, `result.json`, and archived `reports/*/report.md`.
      2. `<data_dir>/tmp/*`: regular non-symlink files older than `tmp_max_age_hours`.
    """
    root = os.path.abspath(os.path.expanduser(str(data_dir or "")))
    guard_prod_data_dir(root, dry_run=dry_run)
    now_ts = time.time() if now is None else float(now)
    stream_cutoff = max(0.0, float(stream_max_age_days)) * 86400.0
    tmp_cutoff = max(0.0, float(tmp_max_age_hours)) * 3600.0

    protected_iids: Set[str] = set()
    if store is not None:
        try:
            for rec in store.list_sessions(limit=500):
                if rec.status in PROTECTED_GC_STATUSES or rec.keep_open:
                    if rec.instance_id:
                        protected_iids.add(rec.instance_id)
                    if rec.task_id:
                        protected_iids.add(rec.task_id)
        except Exception:
            pass

    removed_files: List[Dict[str, Any]] = []
    freed_bytes = 0

    runs_dir = os.path.join(root, "runs")
    if os.path.isdir(runs_dir):
        try:
            for entry in os.scandir(runs_dir):
                if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                    continue
                iid = entry.name
                if iid in protected_iids:
                    continue
                for fname in ("events.jsonl", "events.jsonl.1", "stream.jsonl", "stderr.log"):
                    fp = os.path.join(entry.path, fname)
                    if not os.path.isfile(fp) or os.path.islink(fp):
                        continue
                    try:
                        st = os.lstat(fp)
                    except OSError:
                        continue
                    if (now_ts - st.st_mtime) < stream_cutoff:
                        continue
                    if not dry_run:
                        try:
                            os.unlink(fp)
                        except OSError:
                            continue
                    freed_bytes += st.st_size
                    removed_files.append({"path": fp, "bytes": st.st_size, "category": "run_stream"})
        except OSError:
            pass

    tmp_dir = os.path.join(root, "tmp")
    if os.path.isdir(tmp_dir):
        try:
            for entry in os.scandir(tmp_dir):
                if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                    continue
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if (now_ts - st.st_mtime) < tmp_cutoff:
                    continue
                if not dry_run:
                    try:
                        os.unlink(entry.path)
                    except OSError:
                        continue
                freed_bytes += st.st_size
                removed_files.append({"path": entry.path, "bytes": st.st_size, "category": "tmp"})
        except OSError:
            pass

    return {
        "data_dir": root,
        "dry_run": bool(dry_run),
        "removed_count": len(removed_files),
        "freed_bytes": freed_bytes,
        "removed": removed_files,
    }


def rotate_log_file(
    log_path: str,
    *,
    max_bytes: int = DEFAULT_LOG_MAX_BYTES,
    keep_files: int = 3,
) -> bool:
    """Atomically rotates `log_path` when it exceeds `max_bytes`, keeping up to `keep_files` archives."""
    path = os.path.abspath(os.path.expanduser(str(log_path or "")))
    if not path or not os.path.isfile(path) or os.path.islink(path):
        return False
    try:
        size = os.lstat(path).st_size
    except OSError:
        return False
    if size < max(1024, int(max_bytes)):
        return False

    keep = max(1, int(keep_files))
    for idx in range(keep, 1, -1):
        older = f"{path}.{idx}"
        prev = f"{path}.{idx - 1}"
        if os.path.exists(prev):
            try:
                os.replace(prev, older)
            except OSError:
                pass
    try:
        os.replace(path, f"{path}.1")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        os.close(fd)
        return True
    except OSError:
        return False
