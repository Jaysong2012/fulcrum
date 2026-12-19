"""On-demand multi-repository Git worktree isolation manager."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from typing import Dict, Tuple


class WorktreeManager:
    """Creates isolated `<worktrees_root>/<task_id>/<repo_name>` worktrees without touching main checkouts."""

    def __init__(self, workspace_root: str, worktrees_root: str) -> None:
        self.workspace_root = os.path.abspath(os.path.expanduser(workspace_root))
        self.worktrees_root = os.path.abspath(os.path.expanduser(worktrees_root))

    def resolve_repo(self, repo_arg: str) -> str:
        if os.path.isabs(repo_arg) and os.path.exists(os.path.join(repo_arg, ".git")):
            return os.path.abspath(repo_arg)
        cand = os.path.join(self.workspace_root, repo_arg)
        if os.path.exists(os.path.join(cand, ".git")):
            return cand
        # One level nested search under workspace_root
        if os.path.isdir(self.workspace_root):
            for entry in sorted(os.listdir(self.workspace_root)):
                sub = os.path.join(self.workspace_root, entry, repo_arg)
                if os.path.exists(os.path.join(sub, ".git")):
                    return sub
        raise FileNotFoundError(f"Git repository not found: {repo_arg} (under {self.workspace_root})")

    PROTECTED_BRANCHES = frozenset({"main", "master", "head"})

    def prepare(self, task_id: str, repo_arg: str, branch_name: str = "") -> Tuple[str, str, str]:
        repo_path = self.resolve_repo(repo_arg)
        repo_name = os.path.basename(os.path.normpath(repo_path))
        branch = (branch_name or f"feat/{task_id}-{time.strftime('%Y%m%d')}").strip()
        if branch.lower() in self.PROTECTED_BRANCHES:
            raise ValueError(
                f"L3 guardrail blocked worktree creation directly on protected branch '{branch}'. "
                "Use an isolated feature branch such as 'feat/...'."
            )

        task_root = os.path.join(self.worktrees_root, task_id)
        os.makedirs(task_root, mode=0o700, exist_ok=True)
        wt_path = os.path.join(task_root, repo_name)
        if os.path.exists(os.path.join(wt_path, ".git")):
            return repo_path, wt_path, branch

        base_ref = self._detect_default_base_ref(repo_path)
        br_exists = (
            subprocess.run(
                ["git", "-C", repo_path, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}"]
            ).returncode
            == 0
        )
        if br_exists:
            cmd = ["git", "-C", repo_path, "worktree", "add", wt_path, branch]
        else:
            cmd = ["git", "-C", repo_path, "worktree", "add", "-b", branch, wt_path, base_ref]

        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        if res.returncode != 0:
            raise RuntimeError(f"git worktree add failed: {res.stderr.strip() or res.stdout.strip()}")
        return repo_path, wt_path, branch

    def _detect_default_base_ref(self, repo_path: str) -> str:
        remotes = subprocess.run(
            ["git", "-C", repo_path, "remote"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        has_origin = remotes.returncode == 0 and "origin" in (remotes.stdout or "").splitlines()
        if has_origin:
            for remote_branch in ("origin/main", "origin/master"):
                try:
                    subprocess.run(
                        ["git", "-C", repo_path, "fetch", "origin", remote_branch.split("/", 1)[1]],
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                except subprocess.TimeoutExpired:
                    pass
                chk = subprocess.run(
                    ["git", "-C", repo_path, "rev-parse", "--verify", remote_branch],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                if chk.returncode == 0:
                    return remote_branch
        return "HEAD"

    def list_worktrees(self) -> list:
        """Lists active task worktrees currently present on disk under `worktrees_root`."""
        items = []
        if not os.path.isdir(self.worktrees_root):
            return items
        for tid in sorted(os.listdir(self.worktrees_root)):
            tdir = os.path.join(self.worktrees_root, tid)
            if not os.path.isdir(tdir):
                continue
            for rname in sorted(os.listdir(tdir)):
                wdir = os.path.join(tdir, rname)
                if not os.path.isdir(wdir) or not os.path.exists(os.path.join(wdir, ".git")):
                    continue
                branch = ""
                try:
                    br = subprocess.run(
                        ["git", "-C", wdir, "rev-parse", "--abbrev-ref", "HEAD"],
                        capture_output=True,
                        text=True,
                        timeout=4,
                    )
                    if br.returncode == 0:
                        branch = (br.stdout or "").strip()
                except Exception:
                    pass
                items.append({"task_id": tid, "repo": rname, "worktree_path": wdir, "branch": branch})
        return items

    def cleanup(self, task_id: str, worktrees: Dict[str, Dict[str, str]], force: bool = False) -> None:
        for info in (worktrees or {}).values():
            repo_path = info.get("repo_path") or ""
            wt_path = info.get("worktree_path") or ""
            if wt_path and os.path.exists(wt_path):
                if repo_path and os.path.exists(repo_path) and os.path.exists(os.path.join(wt_path, ".git")):
                    cmd = ["git", "-C", repo_path, "worktree", "remove"]
                    if force:
                        cmd.append("--force")
                    cmd.append(wt_path)
                    res = subprocess.run(cmd, capture_output=True, text=True)
                    if res.returncode != 0:
                        raise RuntimeError(f"Failed removing worktree {wt_path}: {res.stderr.strip()}")
                elif force:
                    shutil.rmtree(wt_path, ignore_errors=True)

        parent = os.path.join(self.worktrees_root, task_id)
        if os.path.isdir(parent) and not os.listdir(parent):
            try:
                os.rmdir(parent)
            except OSError:
                pass
