"""Tests for first-class Projects & Multi-Workspace Registry, multi-repo Git worktree isolation, CLI, Web API & security."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

from fulcrum.adapters.web.server import WebCockpitAdapter
from fulcrum.cli import main as cli_main
from fulcrum.config import load_config
from fulcrum.core.guardrails import check_tool_invocation
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.projects import (
    format_projects_markdown,
    normalize_project_id,
    validate_project_path,
)
from fulcrum.core.types import InboundMessage


def _write_exec(path: str, code: str) -> str:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(code)
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _init_git_repo(path: str, *, branch: str = "master", filename: str = "README.md") -> str:
    os.makedirs(path, exist_ok=True)
    subprocess.run(["git", "-C", path, "init", "-b", branch], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["git", "-C", path, "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", path, "config", "user.name", "Test User"], check=True)
    with open(os.path.join(path, filename), "w", encoding="utf-8") as fh:
        fh.write(f"# {os.path.basename(path)}\n")
    subprocess.run(["git", "-C", path, "add", "."], check=True)
    subprocess.run(["git", "-C", path, "commit", "-m", "initial"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return path


def _http_json(url: str, *, method: str = "GET", body: dict | None = None, headers: dict | None = None):
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=raw, headers=hdrs, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as he:
        return he.code, json.loads(he.read().decode("utf-8"))


class TestProjectsValidationUnit(unittest.TestCase):
    def test_project_id_and_protected_path_guards(self) -> None:
        self.assertEqual(normalize_project_id("My_Proj 01"), "my_proj-01")
        with self.assertRaises(ValueError):
            normalize_project_id("!!!")
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "fulcrum_data")
            os.makedirs(data_dir)
            home_parent = os.path.dirname(os.path.realpath(os.path.expanduser("~")))
            for bad in ("/", "~", home_parent, "~/.ssh", "~/.fulcrum", data_dir):
                with self.assertRaises(ValueError, msg=f"Should reject {bad}"):
                    validate_project_path(bad, data_dir=data_dir)
            ok_dir = os.path.join(tmp, "good_repo")
            os.makedirs(ok_dir)
            self.assertEqual(validate_project_path(ok_dir, data_dir=data_dir, require_exists=True), os.path.abspath(ok_dir))
            with self.assertRaises(ValueError):
                validate_project_path(os.path.join(tmp, "missing_dir"), data_dir=data_dir, require_exists=True)

            # L3 hard guardrail blocks file-write tools targeting read-only workspace roots
            ro_dir = os.path.join(tmp, "ro_docs")
            os.makedirs(ro_dir)
            hit_w = check_tool_invocation(
                "Write",
                {"file_path": os.path.join(ro_dir, "spec.md"), "content": "hack"},
                readonly_dirs=[ro_dir],
            )
            self.assertIsNotNone(hit_w)
            self.assertEqual(hit_w[0], "readonly_workspace_write_blocked")
            # Reading a read-only workspace or writing to a writable sibling MUST remain allowed
            self.assertIsNone(
                check_tool_invocation("Read", {"file_path": os.path.join(ro_dir, "spec.md")}, readonly_dirs=[ro_dir])
            )
            self.assertIsNone(
                check_tool_invocation("Write", {"file_path": os.path.join(ok_dir, "ok.py")}, readonly_dirs=[ro_dir])
            )


class TestProjectsMultiWorkspaceE2E(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = self._tmp.name
        self.ws = os.path.join(self.root, "default_ws")
        self.data_dir = os.path.join(self.root, "data")
        self.wt_root = os.path.join(self.root, "worktrees")
        os.makedirs(self.ws, exist_ok=True)
        os.makedirs(self.data_dir, exist_ok=True)

        # Create external repos OUTSIDE default workspace_root to test Orca-style multi-location projects!
        self.repo_a = _init_git_repo(os.path.join(self.root, "external_code", "repo_a"), branch="master")
        self.repo_b = _init_git_repo(os.path.join(self.root, "other_code", "repo_b"), branch="main")
        self.ref_docs = os.path.join(self.root, "docs_vault")
        os.makedirs(self.ref_docs, exist_ok=True)
        with open(os.path.join(self.ref_docs, "spec.md"), "w", encoding="utf-8") as fh:
            fh.write("# Reference Spec\n")

        self.invocations_log = os.path.join(self.root, "cli_invocations.jsonl")
        self.claude_bin = _write_exec(
            os.path.join(self.root, "mock_claude.py"),
            f"""#!{sys.executable}
import json, os, sys
raw_in = sys.stdin.readline()
msg = json.loads(raw_in) if raw_in.strip() else {{}}
prompt = str(((msg.get("message") or {{}}).get("content") or ""))
with open({self.invocations_log!r}, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"bin": "claude", "argv": sys.argv[1:], "cwd": os.getcwd(), "prompt": prompt}}) + "\\n")
print(json.dumps({{"type": "system", "subtype": "init", "model": "mock-claude"}}), flush=True)
print(json.dumps({{"type": "assistant", "message": {{"id": "m1", "content": [{{"type": "text", "text": "CLAUDE_PROJECT_OK"}}]}} }}), flush=True)
print(json.dumps({{"type": "result", "subtype": "success", "is_error": False, "result": "CLAUDE_PROJECT_OK"}}), flush=True)
""",
        )
        self.codex_bin = _write_exec(
            os.path.join(self.root, "mock_codex.py"),
            f"""#!{sys.executable}
import json, os, sys
prompt = sys.stdin.read()
with open({self.invocations_log!r}, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"bin": "codex", "argv": sys.argv[1:], "cwd": os.getcwd(), "prompt": prompt}}) + "\\n")
print(json.dumps({{"type": "thread.started", "thread_id": "th_proj_1"}}), flush=True)
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "CODEX_PROJECT_OK"}}}}), flush=True)
print(json.dumps({{"type": "turn.completed"}}), flush=True)
""",
        )

        self.cfg_path = os.path.join(self.root, "config.json")
        cfg_data = {
            "node_name": "proj-test",
            "workspace_root": self.ws,
            "worktrees_root": self.wt_root,
            "data_dir": self.data_dir,
            "runtime": {
                "provider": "claude-code",
                "claude_bin": self.claude_bin,
                "codex_bin": self.codex_bin,
                "idle_warm_sec": 0,
                "timeout_sec": 30,
            },
            "gateways": {
                "pool": [
                    {
                        "id": "gw-claude",
                        "label": "Claude",
                        "model": "claude-sonnet-4-5",
                        "base_url": "https://claude.example.com",
                        "api_key": "fixture-claude",
                    },
                    {
                        "id": "gw-codex",
                        "label": "Codex",
                        "model": "gpt-5-codex",
                        "base_url": "https://codex.example.com/v1",
                        "api_key": "fixture-codex",
                    },
                ]
            },
            "execution": {
                "default_agent": "claude",
                "max_concurrent_workers": 4,
                "max_write_workers": 4,
                "detached_workers": False,
                "multi_identity_enabled": True,
            },
            "agents": {
                "claude": {"bin": self.claude_bin, "enabled": True},
                "codex": {"bin": self.codex_bin, "enabled": True},
            },
            "projects": {
                "alpha": {
                    "name": "Alpha Service",
                    "description": "Primary backend repository",
                    "notes": "Always keep API backwards compatible",
                    "domains": ["python"],
                    "default_checks": ["@python-syntax-hygiene"],
                    "workspaces": [
                        {"path": self.repo_a, "label": "repo-a", "primary": True, "access": "read_write", "default_branch": "master"},
                        {"path": self.ref_docs, "label": "docs", "primary": False, "access": "read_only"},
                    ],
                },
                "beta": {
                    "name": "Beta Client",
                    "description": "Client SDK repository",
                    "workspaces": [
                        {"path": self.repo_b, "label": "repo-b", "primary": True, "access": "read_write", "default_branch": "main"},
                    ],
                },
                "ro-vault": {
                    "name": "Readonly Vault",
                    "workspaces": [
                        {"path": self.ref_docs, "label": "vault", "primary": True, "access": "read_only"},
                    ],
                },
            },
            "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0}},
        }
        with open(self.cfg_path, "w", encoding="utf-8") as fh:
            json.dump(cfg_data, fh)

        self.cfg = load_config(self.cfg_path)
        self.kernel = FulcrumKernel(self.cfg)
        self.web = WebCockpitAdapter(self.kernel, {"host": "127.0.0.1", "port": 0})
        self.kernel.register_adapter(self.web)
        self.web.start(self.kernel.handle_inbound)
        bound_port = self.web._httpd.server_address[1]
        self.base_url = f"http://127.0.0.1:{bound_port}"
        self.cfg.web_adapter["port"] = bound_port
        self.cfg.stored_raw.setdefault("adapters", {}).setdefault("web", {})["port"] = bound_port
        cfg_data["adapters"]["web"]["port"] = bound_port
        with open(self.cfg_path, "w", encoding="utf-8") as fh:
            json.dump(cfg_data, fh)

    def tearDown(self) -> None:
        self.web.stop()
        self.kernel.stop()
        self._tmp.cleanup()

    def _read_invocations(self):
        if not os.path.exists(self.invocations_log):
            return []
        with open(self.invocations_log, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    def _wait_until(self, pred, timeout: float = 8.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            v = pred()
            if v:
                return v
            time.sleep(0.06)
        return None

    def test_single_worker_multi_repo_git_worktree_isolation_claude_and_codex(self) -> None:
        # 1) Claude coding worker spanning BOTH `alpha` (repo_a rw + ref_docs ro) and linked `beta` (repo_b rw)
        code, res = _http_json(
            f"{self.base_url}/api/dispatch",
            method="POST",
            body={
                "title": "Sync API and SDK",
                "prompt": "Update contract in repo_a and mirror in repo_b",
                "agent": "claude",
                "worker_role": "coding",
                "project_id": "alpha",
                "linked_projects": ["beta"],
                "callback_chief": False,
            },
        )
        self.assertEqual(code, 200, res)
        self.assertTrue(res["ok"])
        self.assertEqual(res["project_id"], "alpha")
        self.assertEqual(res["linked_projects"], ["beta"])
        tid_c = res["task_id"]

        done_c = self._wait_until(lambda: self.kernel.store.get_session(tid_c) if (self.kernel.store.get_session(tid_c) or object()).status == "done" else None)
        self.assertIsNotNone(done_c)
        # Both Git repos MUST have isolated worktrees (NOT main checkouts!)
        self.assertEqual(set(done_c.worktrees.keys()), {"repo_a", "repo_b"})
        wt_a = done_c.worktrees["repo_a"]["worktree_path"]
        wt_b = done_c.worktrees["repo_b"]["worktree_path"]
        self.assertNotEqual(os.path.realpath(wt_a), os.path.realpath(self.repo_a))
        self.assertNotEqual(os.path.realpath(wt_b), os.path.realpath(self.repo_b))
        self.assertTrue(os.path.isdir(wt_a))
        self.assertTrue(os.path.isdir(wt_b))
        # Verify Claude received --add-dir for wt_a, wt_b, AND ref_docs, plus project notes
        c_call = next(c for c in self._read_invocations() if c["bin"] == "claude")
        add_dirs = [c_call["argv"][i + 1] for i, tok in enumerate(c_call["argv"]) if tok == "--add-dir" and i + 1 < len(c_call["argv"])]
        add_dirs_real = {os.path.realpath(p) for p in add_dirs}
        self.assertIn(os.path.realpath(wt_a), add_dirs_real)
        self.assertIn(os.path.realpath(wt_b), add_dirs_real)
        self.assertIn(os.path.realpath(self.ref_docs), add_dirs_real)
        self.assertIn("Always keep API backwards compatible", c_call["prompt"])
        self.assertIn(wt_b, c_call["prompt"])

        # 2) Codex coding worker spanning `alpha` + linked `beta`:
        #    MUST isolate both repos, pass `--add-dir <wt_b>` for writable worktree, and NEVER pass `--add-dir <ref_docs>`!
        code2, res2 = _http_json(
            f"{self.base_url}/api/dispatch",
            method="POST",
            body={
                "title": "Codex Multi Repo Edit",
                "prompt": "Adjust both repos",
                "agent": "codex",
                "worker_role": "coding",
                "project_id": "alpha",
                "linked_projects": ["beta"],
                "callback_chief": False,
            },
        )
        self.assertEqual(code2, 200, res2)
        tid_x = res2["task_id"]
        done_x = self._wait_until(lambda: self.kernel.store.get_session(tid_x) if (self.kernel.store.get_session(tid_x) or object()).status == "done" else None)
        self.assertIsNotNone(done_x)
        self.assertEqual(set(done_x.worktrees.keys()), {"repo_a", "repo_b"})
        wt_x_b = done_x.worktrees["repo_b"]["worktree_path"]
        x_call = next(c for c in self._read_invocations() if c["bin"] == "codex")
        x_add_dirs = {
            os.path.realpath(x_call["argv"][i + 1])
            for i, tok in enumerate(x_call["argv"])
            if tok == "--add-dir" and i + 1 < len(x_call["argv"])
        }
        self.assertIn(os.path.realpath(wt_x_b), x_add_dirs)
        self.assertNotIn(os.path.realpath(self.ref_docs), x_add_dirs)

        # Instance list filter `?project=beta` finds linked workers!
        _, inst_res = _http_json(f"{self.base_url}/api/instances?project=beta")
        found_tids = {x["task_id"] for x in inst_res["instances"]}
        self.assertIn(tid_c, found_tids)
        self.assertIn(tid_x, found_tids)

    def test_project_leader_shard_readonly_guards_and_crud_api_cli(self) -> None:
        # 1) Global Chief live digest sees registered projects
        digest = self.kernel._format_chief_live_digest()
        self.assertIn("Registered Projects", digest)
        self.assertIn("alpha", digest)
        self.assertIn("beta", digest)

        # 2) WorktreeManager resolves registered project outside workspace_root
        self.assertEqual(
            os.path.realpath(self.kernel.worktrees.resolve_repo("beta")),
            os.path.realpath(self.repo_b),
        )

        # 3) Write dispatch targeting read-only project returns 409 project_readonly
        code_ro, res_ro = _http_json(
            f"{self.base_url}/api/dispatch",
            method="POST",
            body={
                "title": "Illegal Write",
                "prompt": "edit vault",
                "project_id": "ro-vault",
                "exec_mode": "write",
                "callback_chief": False,
            },
        )
        self.assertEqual(code_ro, 409, res_ro)
        self.assertEqual(res_ro["error"], "project_readonly")

        # 4) external_readonly hard-denied on GET/POST /api/projects, dispatch with project_id, and /projects slash cmd
        c1, _ = _http_json(f"{self.base_url}/api/projects?session_scope=external_readonly")
        self.assertEqual(c1, 403)
        c2, _ = _http_json(
            f"{self.base_url}/api/projects",
            method="POST",
            body={"id": "hack", "path": self.repo_a, "session_scope": "external_readonly"},
        )
        self.assertEqual(c2, 403)
        c3, _ = _http_json(
            f"{self.base_url}/api/dispatch",
            method="POST",
            body={"title": "Sneak", "prompt": "read", "project_id": "alpha", "exec_mode": "read", "session_scope": "external_readonly"},
        )
        self.assertEqual(c3, 403)
        ro_cmd = self.kernel.handle_inbound(
            InboundMessage(source="feishu", channel_id="feishu:ext", text="/projects", is_owner=False, session_scope="external_readonly")
        )
        self.assertEqual(ro_cmd.get("error"), "readonly_scope_forbidden")

        # Owner /projects works 0-Token
        md = format_projects_markdown(self.kernel.config.projects)
        self.assertIn("alpha", md)
        self.assertIn("beta", md)

        # 5) Project-scoped chat routes to `owner:project:alpha` and injects Active Project Context
        c_chat, res_chat = _http_json(
            f"{self.base_url}/api/chat",
            method="POST",
            body={"seat_id": "chief", "project_id": "alpha", "text": "介绍一下这个项目"},
        )
        self.assertEqual(c_chat, 200, res_chat)
        self.assertEqual(res_chat.get("leader_key"), "owner:project:alpha")
        self.assertEqual(res_chat.get("channel_id"), "web:chief:project:alpha")
        got_call = self._wait_until(lambda: any("Active Project Context: Alpha Service" in " ".join(c["argv"]) for c in self._read_invocations()))
        self.assertTrue(got_call)

        # 6) Project CRUD over HTTP API + config.json 0600 persistence + CLI project subcommands
        extra_dir = os.path.join(self.root, "gamma_dir")
        os.makedirs(extra_dir, exist_ok=True)
        c_add, r_add = _http_json(
            f"{self.base_url}/api/projects",
            method="POST",
            body={"id": "gamma", "name": "Gamma", "path": extra_dir, "description": "Extra workspace"},
        )
        self.assertEqual(c_add, 201, r_add)
        self.assertEqual(r_add["project"]["id"], "gamma")

        # Persist verified on reload from config.json
        reloaded = load_config(self.cfg_path)
        self.assertIn("gamma", reloaded.projects)
        self.assertEqual(stat.S_IMODE(os.stat(self.cfg_path).st_mode), 0o600)

        # Add second dir via CLI `fulcrum project add-dir`, list, show, rm-dir, rm
        with redirect_stdout(io.StringIO()):
            self.assertEqual(cli_main(["--config", self.cfg_path, "project", "add-dir", "gamma", self.ref_docs, "--readonly", "--label", "refs"]), 0)
            self.assertEqual(cli_main(["--config", self.cfg_path, "project", "list", "--json"]), 0)
            self.assertEqual(cli_main(["--config", self.cfg_path, "project", "show", "gamma"]), 0)
            self.assertEqual(cli_main(["--config", self.cfg_path, "project", "rm-dir", "gamma", "refs"]), 0)
            self.assertEqual(cli_main(["--config", self.cfg_path, "project", "rm", "gamma"]), 0)
        self.assertNotIn("gamma", self.kernel.config.projects)

        # 7) 1-click path-only registration (`POST /api/projects` with only `path`), toggle access, and fs/browse guards
        one_click_dir = os.path.join(self.root, "one_click_app")
        os.makedirs(one_click_dir, exist_ok=True)
        c_oc, r_oc = _http_json(f"{self.base_url}/api/projects", method="POST", body={"path": one_click_dir})
        self.assertEqual(c_oc, 201, r_oc)
        self.assertEqual(r_oc["project"]["id"], "one_click_app")
        # Idempotent re-adding the same folder returns the same project without duplicating
        c_oc2, r_oc2 = _http_json(f"{self.base_url}/api/projects", method="POST", body={"path": one_click_dir})
        self.assertEqual(c_oc2, 201, r_oc2)
        self.assertEqual(r_oc2["project"]["id"], "one_click_app")
        # 1-click read_write <-> read_only toggle on workspace chip
        c_tog, r_tog = _http_json(
            f"{self.base_url}/api/projects/one_click_app/toggle-workspace",
            method="POST",
            body={"target": one_click_dir},
        )
        self.assertEqual(c_tog, 200, r_tog)
        self.assertEqual(r_tog["project"]["workspaces"][0]["access"], "read_only")
        # /api/fs/browse works for owner and returns 403 for external_readonly
        c_br, r_br = _http_json(f"{self.base_url}/api/fs/browse?path={urllib.parse.quote(self.root, safe='')}")
        self.assertEqual(c_br, 200, r_br)
        self.assertTrue(any(d["name"] == "one_click_app" for d in r_br["dirs"]))
        c_br_ro, _ = _http_json(f"{self.base_url}/api/fs/browse?session_scope=external_readonly")
        self.assertEqual(c_br_ro, 403)
        c_pick_ro, _ = _http_json(
            f"{self.base_url}/api/fs/pick-directory",
            method="POST",
            body={"session_scope": "external_readonly"},
        )
        self.assertEqual(c_pick_ro, 403)

        # Web HTML contains Orca-style sidebar projects & dedicated #view-project workspace
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"{self.base_url}/", timeout=5.0) as resp:
            html = resp.read().decode("utf-8")
        self.assertIn('id="sidebar-projects-list"', html)
        self.assertIn('id="view-project"', html)
        self.assertIn('id="folder-browser-dialog"', html)

        # 8) Project chat persists sessions.workspace; invalid project queries return clean 400/404
        proj_sessions = self.kernel.store.list_sessions(limit=20, project_id="alpha")
        chat_sess = next((s for s in proj_sessions if s.leader_key == "owner:project:alpha"), None)
        self.assertIsNotNone(chat_sess)
        self.assertEqual(os.path.realpath(chat_sess.workspace), os.path.realpath(self.repo_a))

        c_bad_inst, _ = _http_json(f"{self.base_url}/api/instances?project=!!!")
        self.assertEqual(c_bad_inst, 400)
        c_bad_br, _ = _http_json(f"{self.base_url}/api/fs/browse?path={urllib.parse.quote(os.path.expanduser('~/.ssh'), safe='')}")
        self.assertEqual(c_bad_br, 400)
        c_bad_chat, _ = _http_json(
            f"{self.base_url}/api/chat",
            method="POST",
            body={"seat_id": "chief", "project_id": "nonexistent-proj", "text": "hello"},
        )
        self.assertEqual(c_bad_chat, 404)

    def test_same_basename_two_repos_worktree_no_collision(self) -> None:
        r1 = _init_git_repo(os.path.join(self.root, "org1", "service"), branch="master")
        r2 = _init_git_repo(os.path.join(self.root, "org2", "service"), branch="main")
        c1, _ = _http_json(f"{self.base_url}/api/projects", method="POST", body={"id": "svc-1", "path": r1})
        self.assertEqual(c1, 201)
        c2, _ = _http_json(f"{self.base_url}/api/projects", method="POST", body={"id": "svc-2", "path": r2})
        self.assertEqual(c2, 201)
        code, res = _http_json(
            f"{self.base_url}/api/dispatch",
            method="POST",
            body={
                "title": "Dual Service Refactor",
                "prompt": "Update both service repos",
                "agent": "claude",
                "worker_role": "coding",
                "project_id": "svc-1",
                "linked_projects": ["svc-2"],
                "callback_chief": False,
            },
        )
        self.assertEqual(code, 200, res)
        tid = res["task_id"]
        done = self._wait_until(
            lambda: self.kernel.store.get_session(tid) if (self.kernel.store.get_session(tid) or object()).status == "done" else None
        )
        self.assertIsNotNone(done)
        self.assertEqual(len(done.worktrees), 2)
        wt_paths = [os.path.realpath(v["worktree_path"]) for v in done.worktrees.values()]
        self.assertEqual(len(set(wt_paths)), 2)
        for p in wt_paths:
            self.assertTrue(os.path.isdir(p))


if __name__ == "__main__":
    unittest.main()
