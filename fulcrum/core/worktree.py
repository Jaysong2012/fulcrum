"""On-demand multi-repository Git worktree isolation manager."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import tempfile
import time
from typing import Dict, List, Optional, Tuple


def _git_env() -> Dict[str, str]:
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


class WorktreeManager:
    """Creates isolated `<worktrees_root>/<task_id>/<repo_name>` worktrees without touching main checkouts."""

    PROTECTED_BRANCHES = frozenset({"main", "master", "head"})

    def __init__(
        self,
        workspace_root: str,
        worktrees_root: str,
        *,
        project_roots: Optional[Dict[str, List[str]]] = None,
    ) -> None:
        self.workspace_root = os.path.abspath(os.path.expanduser(workspace_root))
        self.worktrees_root = os.path.abspath(os.path.expanduser(worktrees_root))
        self.project_roots: Dict[str, List[str]] = dict(project_roots or {})

    def set_project_roots(self, project_roots: Optional[Dict[str, List[str]]]) -> None:
        self.project_roots = dict(project_roots or {})

    def resolve_repo(self, repo_arg: str) -> str:
        arg = (repo_arg or "").strip()
        if not arg:
            raise FileNotFoundError("Repository name is empty")
        expanded = os.path.abspath(os.path.expanduser(arg))
        if (os.path.isabs(arg) or arg.startswith("~")) and os.path.exists(os.path.join(expanded, ".git")):
            return expanded
        # Check registered Fulcrum project aliases / workspace paths first
        lowered = arg.lower()
        for candidate in self.project_roots.get(lowered, []):
            cp = os.path.abspath(os.path.expanduser(candidate))
            if os.path.exists(os.path.join(cp, ".git")):
                return cp
        for candidates in self.project_roots.values():
            for root in candidates:
                sub = os.path.abspath(os.path.join(os.path.expanduser(root), arg))
                if os.path.exists(os.path.join(sub, ".git")):
                    return sub
        cand = os.path.abspath(os.path.join(self.workspace_root, arg))
        if os.path.exists(os.path.join(cand, ".git")):
            return cand
        if arg == os.path.basename(self.workspace_root) and os.path.exists(os.path.join(self.workspace_root, ".git")):
            return self.workspace_root
        if os.path.isdir(self.workspace_root):
            for entry in sorted(os.listdir(self.workspace_root)):
                sub = os.path.join(self.workspace_root, entry, arg)
                if os.path.exists(os.path.join(sub, ".git")):
                    return os.path.abspath(sub)
        raise FileNotFoundError(f"Git repository not found: {repo_arg} (under {self.workspace_root} or registered projects)")

    def _task_root(self, task_id: str) -> str:
        if task_id in ("", ".", "..") or task_id != os.path.basename(task_id):
            raise ValueError("Invalid worktree task ID")
        return os.path.join(self.worktrees_root, task_id)

    @staticmethod
    def _current_branch(repo_or_wt_path: str) -> str:
        try:
            res = subprocess.run(
                ["git", "-C", repo_or_wt_path, "rev-parse", "--abbrev-ref", "HEAD"],
                capture_output=True,
                text=True,
                env=_git_env(),
                timeout=4,
            )
            if res.returncode == 0:
                return (res.stdout or "").strip()
        except Exception:
            pass
        return ""

    @staticmethod
    def observed_revision(path):
        result = subprocess.run(["git", "-C", path, "rev-parse", "--verify", "HEAD"], text=True,
                                capture_output=True, timeout=5)
        return result.stdout.strip() if result.returncode == 0 else ""

    @staticmethod
    def _resolve_base_ref(repo_path: str, base_ref: str = "") -> str:
        cand = (base_ref or "").strip()
        if cand:
            chk = subprocess.run(
                ["git", "-C", repo_path, "rev-parse", "--verify", "--quiet", cand],
                capture_output=True,
                text=True,
                env=_git_env(),
                timeout=5,
            )
            if chk.returncode == 0:
                return cand
        return "HEAD"

    def prepare(
        self, task_id: str, repo_arg: str, branch_name: str = "", base_ref: str = "", *, subdir: str = ""
    ) -> Tuple[str, str, str]:
        repo_path = self.resolve_repo(repo_arg)
        repo_name = os.path.basename(os.path.normpath(repo_path))
        clean_sub = str(subdir or "").strip()
        if clean_sub and (clean_sub in (".", "..") or clean_sub != os.path.basename(clean_sub)):
            raise ValueError(f"Invalid worktree subdir: {subdir!r}")
        dir_name = clean_sub or repo_name
        branch = (branch_name or f"feat/{task_id}-{time.strftime('%Y%m%d')}").strip()
        if branch.lower() in self.PROTECTED_BRANCHES:
            raise ValueError(
                f"L3 guardrail blocked worktree creation directly on protected branch '{branch}'. "
                "Use an isolated feature branch such as 'feat/...'."
            )

        task_root = self._task_root(task_id)
        os.makedirs(task_root, mode=0o700, exist_ok=True)
        wt_path = os.path.join(task_root, dir_name)
        if os.path.exists(os.path.join(wt_path, ".git")):
            def common_dir(path):
                common = os.fsdecode(self._git(path, "rev-parse", "--git-common-dir").rstrip(b"\n"))
                return os.path.realpath(os.path.join(path, common))

            if common_dir(wt_path) != common_dir(repo_path):
                raise ValueError(f"Worktree already belongs to a different repository: {wt_path}")
            actual_br = self._current_branch(wt_path)
            if not actual_br or actual_br.lower() in self.PROTECTED_BRANCHES or (branch_name and actual_br != branch):
                raise ValueError(f"Unexpected branch in existing worktree: {actual_br or wt_path}")
            return repo_path, wt_path, actual_br

        resolved_base = self._resolve_base_ref(repo_path, base_ref)
        br_exists = (
            subprocess.run(
                ["git", "-C", repo_path, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}"],
                env=_git_env(),
                timeout=5,
            ).returncode
            == 0
        )
        if br_exists:
            cmd = ["git", "-C", repo_path, "worktree", "add", wt_path, branch]
        else:
            cmd = ["git", "-C", repo_path, "worktree", "add", "-b", branch, wt_path, resolved_base]

        res = subprocess.run(cmd, capture_output=True, text=True, env=_git_env(), timeout=30)
        if res.returncode != 0:
            raise RuntimeError(f"git worktree add failed: {res.stderr.strip() or res.stdout.strip()}")
        return repo_path, wt_path, branch

    @staticmethod
    def _git(path: str, *args: str, env=None, data=None, stdin=None, stdout=subprocess.PIPE, timeout=60) -> bytes:
        res = subprocess.run(["git", "-C", path, *args], env=env or _git_env(), input=data,
                             stdin=stdin, stdout=stdout, stderr=subprocess.PIPE, timeout=timeout)
        if res.returncode:
            raise RuntimeError(res.stderr.decode(errors="replace").strip() or f"git {args[0]} failed")
        return res.stdout

    @staticmethod
    def _snapshot_refs(path):
        key = hashlib.sha256(os.fsencode(os.path.realpath(path))).hexdigest()
        return f"refs/fulcrum/snapshots/{key}/"

    def snapshot(self, path: str) -> Tuple[str, str]:
        """Capture the visible files, including untracked additions, without changing the real index."""
        head = self._git(path, "rev-parse", "HEAD").decode().strip()
        with tempfile.TemporaryDirectory() as tmp:
            index = os.path.join(tmp, "index")
            original = os.fsdecode(self._git(path, "rev-parse", "--git-path", "index").rstrip(b"\n"))
            src = os.path.join(path, original)
            if os.path.isfile(src):
                shutil.copyfile(src, index)
            env = dict(_git_env(), GIT_INDEX_FILE=index)
            # Refuse an oversized working delta before writing its blobs into the object store.
            changed = self._git(path, "ls-files", "-z", "--modified", "--others", "--exclude-standard", env=env)
            size = 0
            for name in set(changed.split(b"\0")) - {b""}:
                try:
                    size += os.lstat(os.path.join(path, os.fsdecode(name))).st_size
                except FileNotFoundError:
                    continue
                if size > 256 * 1024 * 1024:
                    raise ValueError("Parallel snapshot exceeds 256 MiB of changed files. "
                                     "Commit intended changes or ignore generated artifacts before retrying.")
            self._git(path, "add", "-A", "--", ".", env=env, timeout=600)
            tree = self._git(path, "write-tree", env=env).decode().strip()
        # Use shared refs: older Git versions prune objects referenced only by linked-worktree refs.
        for oid in {head, tree}:
            self._git(path, "update-ref", self._snapshot_refs(path) + oid, oid)
        return head, tree

    def integrate_snapshot(self, child: dict, head: str, tree: str) -> None:
        parent = child["parent_worktree"]
        base = child["fork_tree"]
        # Keep worker commits when the parent is still at the exact clean fork.
        fork = child.get("fork_head")
        if (fork and fork != head and self._git(parent, "rev-parse", "HEAD").decode().strip() == fork
                and self._git(parent, "rev-parse", "HEAD^{tree}").decode().strip() == base
                and not self._git(parent, "status", "--porcelain")
                and not self._git(child["worktree_path"], "status", "--porcelain")
                and self._git(parent, "merge-base", fork, head).decode().strip() == fork):
            self._git(parent, "merge", "--ff-only", head)
        else:
            self.apply_tree_delta(parent, base, tree)

    def apply_tree_delta(self, path: str, base: str, result: str) -> None:
        with tempfile.TemporaryFile() as patch:
            self._git(path, "diff", "--binary", "--full-index", "--no-ext-diff", "--no-textconv",
                      "--no-renames", "--src-prefix=a/", "--dst-prefix=b/", base, result, "--",
                      stdout=patch, timeout=600)
            if patch.tell():
                patch.seek(0)
                self._git(path, "apply", "--whitespace=nowarn", "-", stdin=patch, timeout=600)

    def restore_collected(self, info, collected):
        path = info["worktree_path"]
        if path in collected and not os.path.exists(path):
            branch = info["branch"]
            self._git(info["repo_path"], "show-ref", "--verify", "refs/heads/" + branch)
            tid = os.path.basename(os.path.dirname(path))
            self.prepare(tid, info["repo_path"], branch)

    def list_worktrees(self) -> List[Dict[str, str]]:
        """Lists active task worktrees currently present on disk under `worktrees_root`."""
        items: List[Dict[str, str]] = []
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
                branch = self._current_branch(wdir)
                items.append({"task_id": tid, "repo": rname, "worktree_path": wdir, "branch": branch})
        return items

    def cleanup(self, task_id: str, worktrees: Dict[str, Dict[str, str]], force: bool = False) -> None:
        parent: Optional[str] = None
        try:
            parent = self._task_root(task_id)
        except ValueError:
            parent = None
        for info in (worktrees or {}).values():
            wt_path = info.get("worktree_path") or ""
            repo_path = info.get("repo_path") or ""
            if wt_path and os.path.exists(wt_path):
                git_dir = repo_path if (repo_path and os.path.isdir(repo_path)) else wt_path
                common = os.fsdecode(self._git(wt_path, "rev-parse", "--git-common-dir").rstrip(b"\n"))
                common = os.path.abspath(os.path.join(wt_path, common))
                refs = self._snapshot_refs(wt_path)
                cmd = ["git", "-C", git_dir, "worktree", "remove"]
                if force:
                    cmd.append("--force")
                res = subprocess.run([*cmd, wt_path], capture_output=True, text=True, env=_git_env(), timeout=20)
                if res.returncode != 0:
                    raise RuntimeError(f"Failed removing worktree {wt_path}: {res.stderr.strip()}")
                deletes = self._git(common, "for-each-ref", "--format=delete %(refname)", refs)
                if deletes:
                    self._git(common, "update-ref", "--stdin", data=deletes)
                wt_parent = os.path.dirname(os.path.abspath(wt_path))
                if os.path.isdir(wt_parent) and not os.listdir(wt_parent):
                    try:
                        os.rmdir(wt_parent)
                    except OSError:
                        pass

        if parent and os.path.isdir(parent) and not os.listdir(parent):
            try:
                os.rmdir(parent)
            except OSError:
                pass
