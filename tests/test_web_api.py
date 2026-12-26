"""Integration tests for the built-in zero-dependency Web Cockpit HTTP & Auth API."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from types import SimpleNamespace
from unittest.mock import patch

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, run_preflight_checks, write_json_secure
from fulcrum.cli import _api_request, cmd_worktree
from fulcrum.core.config_changes import prepare_changes
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.types import StreamEvent
from tests.test_orchestrator import FakeRuntime


class TestWebCockpitAPI(unittest.TestCase):
    def setUp(self) -> None:
        gateway_env = patch.dict(os.environ, {"ANTHROPIC_API_KEY": ""})
        gateway_env.start()
        self.addCleanup(gateway_env.stop)
        self._tmp = tempfile.TemporaryDirectory()
        cfg_path = os.path.join(self._tmp.name, "config.json")
        self.token = "secret-test-token-123"
        write_json_secure(
            cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
                "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
                "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": self.token}},
            },
        )
        self.cfg = load_config(cfg_path)
        self.kernel = FulcrumKernel(self.cfg, runtime=FakeRuntime())
        self.web = WebCockpitAdapter(self.kernel, self.cfg.web_adapter)
        self.kernel.register_adapter(self.web)
        self.kernel.start()
        self.base = f"http://127.0.0.1:{self.web.bound_port}"
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def tearDown(self) -> None:
        self.kernel.stop()
        self._tmp.cleanup()

    def _req(self, method: str, path: str, body=None, auth: bool = True):
        headers = {"Content-Type": "application/json"}
        if auth:
            headers["Authorization"] = f"Bearer {self.token}"
        raw = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(f"{self.base}{path}", data=raw, headers=headers, method=method)
        with self.opener.open(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_online_cli_worktree_binding_survives_live_updates(self):
        repo = os.path.join(self._tmp.name, "project")
        subprocess.run(["git", "init", "-q", repo], check=True)
        subprocess.run(["git", "-C", repo, "-c", "user.name=Test", "-c", "user.email=test@example.org",
                        "commit", "-q", "--allow-empty", "-m", "fixture"], check=True)
        with patch.object(self.kernel.runtime, "submit", return_value="spawn") as submit:
            result = self.kernel.submit_to_seat(seat_id="A", prompt="prepare repository")
            turn = submit.call_args.kwargs
        self.cfg.web_adapter["port"] = self.web.bound_port
        tid = result["task_id"]
        args = SimpleNamespace(config=self.cfg.config_path, task_id=tid, repo=repo, branch="feat/test")
        with patch("fulcrum.cli.load_config", return_value=self.cfg), patch("builtins.print"):
            self.assertEqual(cmd_worktree(args), 0)
        turn["on_event"](StreamEvent("A", "Engineer A", tid, "text", "progress"))
        self.assertEqual(self._req("GET", "/api/worktrees")[1]["worktrees"][0]["active_task_id"], tid)
        turn["session"].status = "done"
        turn["on_complete"](turn["session"], "finished", False)
        binding = self.kernel.store.get_session(tid).worktrees["project"]
        self.assertEqual(binding["branch"], "feat/test")
        self.assertTrue(os.path.isfile(os.path.join(binding["worktree_path"], ".git")))
        other = os.path.join(self._tmp.name, "another", "project")
        subprocess.run(["git", "init", "-q", other], check=True)
        with self.assertRaises(urllib.error.HTTPError) as conflict:
            self._req("POST", "/api/worktrees/" + tid, {"repo": other})
        self.assertEqual(conflict.exception.code, 400)
        self.assertEqual(self.kernel.store.get_session(tid).worktrees["project"], binding)

    def test_extra_route_segments_never_mutate_a_valid_resource(self):
        for method, path in (("DELETE", "/api/gateways/primary/extra"), ("DELETE", "/api/gateways/primary%2Fextra"),
                             ("POST", "/api/seats/chief/extra/stop"), ("POST", "/api/goals/id/nested/pause")):
            with self.subTest(path=path), self.assertRaises(urllib.error.HTTPError) as response:
                self._req(method, path, {} if method == "POST" else None)
            self.assertEqual(response.exception.code, 404)
        self.assertIn("primary", self.kernel.config.gateways)

    def test_auth_and_full_cockpit_flow(self):
        # Health endpoint is public
        st, h = self._req("GET", "/api/health", auth=False)
        self.assertEqual(st, 200)
        self.assertTrue(h["ok"])

        # Protected endpoint rejects missing token
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._req("GET", "/api/overview", auth=False)
        self.assertEqual(ctx.exception.code, 401)

        # Static index.html serves cleanly
        with self.opener.open(f"{self.base}/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            self.assertEqual(resp.status, 200)
            self.assertIn("Fulcrum", html)

        # Chat + Messages
        st, chat_res = self._req("POST", "/api/chat", {"seat_id": "A", "text": "Hello Engineer A"})
        self.assertEqual(st, 200)
        self.assertTrue(chat_res["ok"])

        _, msgs = self._req("GET", "/api/messages?seat_id=A")
        self.assertEqual(len(msgs["messages"]), 2)
        self.assertIn("Echo: Hello Engineer A", msgs["messages"][1]["text"])

        # Create L2 decision -> verify count -> resolve via API -> verify count returns to 0
        st, dec = self._req(
            "POST",
            "/api/decisions",
            {"title": "Ship release", "question": "Deploy now?", "recommend": "Yes, deploy canary"},
        )
        self.assertEqual(st, 201)
        did = dec["decision"]["decision_id"]

        _, ov = self._req("GET", "/api/overview")
        self.assertEqual(ov["fleet"]["pending_decisions_count"], 1)

        st, res = self._req(
            "POST",
            f"/api/decisions/{did}/resolve",
            {"resolution": "Approved canary", "notify_chief": False},
        )
        self.assertEqual(st, 200)
        self.assertEqual(res["decision"]["status"], "resolved")

        _, ov2 = self._req("GET", "/api/overview")
        self.assertEqual(ov2["fleet"]["pending_decisions_count"], 0)

    def test_conversation_pages_are_stable_and_scoped_to_the_web_channel(self):
        for mid, source, channel in [("a", "web", "web:chief"), ("b", "web", "web:chief"),
                                     ("c", "web", "web:chief"), ("d", "web", "elsewhere"), ("e", "im", "web:chief")]:
            self.kernel.store.append_message(message_id=mid, source=source, channel_id=channel,
                direction="out", seat_id="chief", text=mid, sender_name="assistant", created_at=10)
        url = "/api/messages?seat_id=chief&channel_id=web:chief&source=web&limit=2"
        _, page = self._req("GET", url)
        self.assertEqual([m["message_id"] for m in page["messages"]], ["b", "c"])
        self.assertTrue(page["has_more"])
        _, older = self._req("GET", url + "&before=b")
        self.assertEqual([m["message_id"] for m in older["messages"]], ["a"])
        self.assertFalse(older["has_more"])

    def test_local_only_policy_applies_before_bind_and_config_approval(self):
        for host in ("0.0.0.0", "::", "192.0.2.1", "gateway.example"):
            for token in ("", self.token):
                with self.subTest(host=host, token_set=bool(token)), patch.object(socket.socket, "bind") as bind:
                    with self.assertRaisesRegex(ValueError, "adapters.web.host"):
                        WebCockpitAdapter(self.kernel, {"host": host, "port": 0, "auth_token": token}).start(self.kernel.handle_inbound)
                    bind.assert_not_called()
            with self.assertRaisesRegex(ValueError, "adapters.web.host"):
                prepare_changes(self.cfg, {"adapters.web.host": host})
        self.cfg.web_adapter["host"] = "0.0.0.0"
        self.assertIn("web_host", run_preflight_checks(self.cfg)["missing"])

    def test_serve_rejects_nonlocal_override_before_creating_config(self):
        path = os.path.join(self._tmp.name, "new-config.json")
        result = subprocess.run([sys.executable, "-m", "fulcrum", "--config", path, "serve", "--host", "0.0.0.0"],
                                capture_output=True, text=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("adapters.web.host", result.stderr)
        self.assertFalse(os.path.exists(path))

    def test_localhost_and_ipv6_allow_local_chat_without_credentials(self):
        for host in ("localhost", "::1"):
            with self.subTest(host=host):
                if host == "::1" and not socket.has_ipv6:
                    continue
                adapter = WebCockpitAdapter(self.kernel, {"host": host, "port": 0})
                adapter.start(self.kernel.handle_inbound)
                try:
                    cfg = load_config(self.cfg.config_path)
                    cfg.web_adapter.update(host=host, port=adapter.bound_port, auth_token="")
                    self.assertTrue(_api_request(cfg, "POST", "/api/chat", {"text":"你好"})["ok"])
                finally:
                    adapter.stop()

    def test_browser_requests_use_the_local_origin_including_port(self):
        for path, method in (("/", "GET"), ("/api/overview", "GET"), ("/api/chat", "POST"), ("/api/worktrees/example", "DELETE")):
            req = urllib.request.Request(self.base + path, method=method, headers={
                "Authorization": f"Bearer {self.token}", "Content-Type": "application/json", "Origin": "http://localhost:1",
            })
            with self.subTest(path=path), self.assertRaises(urllib.error.HTTPError) as denied:
                self.opener.open(req, timeout=3)
            self.assertEqual(denied.exception.code, 403)
        req = urllib.request.Request(self.base + "/api/health", headers={"Origin": self.base})
        with self.opener.open(req, timeout=3) as response:
            self.assertTrue(json.load(response)["ok"])

    def test_invalid_history_pagination_returns_json_error(self):
        for path in ("messages", "audits", "stream", "goals"):
            with self.subTest(path=path):
                with self.assertRaises(urllib.error.HTTPError) as err:
                    self._req("GET", f"/api/{path}?limit=invalid")
                self.assertEqual(err.exception.code, 400)
                self.assertIn("error", json.load(err.exception))

    def test_gateway_edits_scope_saved_credentials_to_the_same_destination(self):
        original = dict(id="primary", base_url="https://one.example/v1", api_key="fixture-one")
        self._req("POST", "/api/gateways", original)
        existing = self.cfg.gateways["primary"]
        existing.extra_env = {"ANTHROPIC_CUSTOM_HEADERS": "X-Fixture: first"}
        with patch("fulcrum.adapters.web.server.probe_endpoint", return_value=(True, "ok", 0)) as probe:
            self._req("POST", "/api/gateways/test", {"id": "primary"})
            self.assertEqual(probe.call_args.args[1], original["api_key"])
            self.assertEqual(probe.call_args.kwargs["extra_env"], existing.extra_env)
            probe.reset_mock()
            for change in ({"base_url": "https://two.example/v1"}, {"proxy": "http://proxy.example"}):
                candidate = {**original, **change, "api_key": ""}
                for endpoint in ("/api/gateways/test", "/api/gateways"):
                    with self.subTest(endpoint=endpoint, change=change):
                        with self.assertRaises(urllib.error.HTTPError) as err:
                            self._req("POST", endpoint, candidate)
                        self.assertEqual(err.exception.code, 400)
                self.assertEqual(load_config(self.cfg.config_path).gateways["primary"].api_key, original["api_key"])
            probe.assert_not_called()
            candidate = dict(id="primary", base_url="https://two.example/v1", api_key="fixture-two")
            self._req("POST", "/api/gateways/test", candidate)
            self.assertEqual(probe.call_args.args, (candidate["base_url"], candidate["api_key"]))
            self.assertFalse(probe.call_args.kwargs["extra_env"])
            self._req("POST", "/api/gateways", candidate)
            saved = load_config(self.cfg.config_path).gateways["primary"]
            self.assertEqual(saved.api_key, candidate["api_key"])
            self.assertEqual(saved.extra_env, {})

    def test_preflight_settings_solo_chief_and_gateway_crud(self):
        # Preflight reports missing LLM gateway initially (default placeholder key is empty)
        st, pf = self._req("GET", "/api/preflight")
        self.assertEqual(st, 200)
        self.assertIn("llm_gateway", pf["missing"])

        # Add two gateways via Web API & verify reordering and deletion
        st, g1 = self._req(
            "POST",
            "/api/gateways",
            {
                "id": "primary",
                "label": "Main Proxy",
                "base_url": "https://api.example.com",
                "api_key": "sk-test-main-000111",
                "model": "claude-sonnet-4-5",
            },
        )
        self.assertEqual(st, 200)
        self.assertNotIn("llm_gateway", g1["preflight"]["missing"])

        st, g2 = self._req(
            "POST",
            "/api/gateways",
            {
                "label": "Backup Proxy",
                "base_url": "https://backup.example.com",
                "api_key": "sk-test-backup-222333",
                "model": "gpt-5-codex",
            },
        )
        self.assertEqual(st, 200)
        gw2_id = g2["gateway_id"]
        self.assertEqual(len(g2["gateway"]["pool"]), 2)

        st, reordered = self._req("POST", "/api/gateways/reorder", {"order": [gw2_id, "primary"]})
        self.assertEqual(st, 200)
        self.assertEqual(reordered["gateway"]["pool"][0]["id"], gw2_id)

        st, deleted = self._req("DELETE", f"/api/gateways/{gw2_id}")
        self.assertEqual(st, 200)
        self.assertEqual(len(deleted["gateway"]["pool"]), 1)

        # Switch to 0 workers (Solo Chief Mode) + Codex runtime + auto-create workspace dir
        new_ws = os.path.join(self._tmp.name, "new-workspace")
        st, res = self._req(
            "POST",
            "/api/settings",
            {
                "runtime_provider": "codex",
                "worker_count": 0,
                "workspace_root": new_ws,
                "create_workspace_dir": True,
                "chief_name": "Solo Commander",
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(os.path.isdir(new_ws))
        self.assertEqual(res["preflight"]["settings"]["runtime_provider"], "codex")
        self.assertEqual(res["preflight"]["settings"]["worker_count"], 0)
        self.assertEqual(len(res["fleet"]["seats"]), 1)
        self.assertEqual(res["fleet"]["seats"][0]["name"], "Solo Commander")

        # Solo Chief prompt adapts & dispatch returns no_workers_configured cleanly
        chief_prompt = self.kernel.build_system_prompt(self.cfg.chief, "solo-task-1")
        self.assertIn("Solo Autonomous Mode", chief_prompt)
        st, disp = self._req("POST", "/api/dispatch", {"title": "Test", "prompt": "Do work"})
        self.assertEqual(st, 200)
        self.assertFalse(disp["ok"])
        self.assertEqual(disp["error"], "no_workers_configured")

        # Scale up to 5 workers dynamically
        st, res5 = self._req("POST", "/api/settings", {"worker_count": 5, "runtime_provider": "claude-code"})
        self.assertEqual(st, 200)
        self.assertEqual(len(res5["fleet"]["seats"]), 6)  # 1 Chief + 5 Workers (A..E)
        self.assertEqual([s["id"] for s in res5["fleet"]["seats"]], ["chief", "A", "B", "C", "D", "E"])

    def test_bootstrap_script_non_interactive_end_to_end(self):
        import subprocess

        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        script = os.path.join(repo_root, "scripts", "bootstrap.sh")
        cfg_out = os.path.join(self._tmp.name, "bootstrapped_config.json")
        ws_out = os.path.join(self._tmp.name, "bootstrapped_ws")
        write_json_secure(cfg_out, {"data_dir": self._tmp.name, "runtime": {"permission_mode": "safe"}})
        proc = subprocess.run(
            [
                "bash",
                script,
                "--runtime",
                "codex",
                "--workers",
                "0",
                "--workspace",
                ws_out,
                "--config",
                cfg_out,
                "--gateway-url",
                "https://api.example.com/v1",
                "--gateway-key",
                "sk-boot-test-999999",
                "--model",
                "gpt-5-codex",
                "--skip-install",
                "--non-interactive",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
        self.assertTrue(os.path.isdir(ws_out))
        self.assertTrue(os.path.isfile(cfg_out))
        self.assertEqual(os.stat(cfg_out).st_mode & 0o777, 0o600)
        loaded = load_config(cfg_out)
        self.assertEqual(loaded.runtime["provider"], "codex")
        self.assertEqual(len(loaded.workers), 0)
        self.assertEqual(loaded.gateway_pool[0].base_url, "https://api.example.com/v1")
        self.assertEqual(loaded.gateway_pool[0].api_key, "sk-boot-test-999999")

    @unittest.skipIf(sys.platform.startswith("linux") and os.geteuid() == 0, "fresh setup runs as a service user on Linux root")
    def test_bootstrap_both_protocols_without_home_and_persisted_permissions(self):
        from fulcrum.core.runtime import build_claude_permission_flags, effective_permission_mode

        script = os.path.join(os.path.dirname(os.path.dirname(__file__)), "scripts", "bootstrap.sh")
        path = os.path.join(self._tmp.name, "both.json")
        write_json_secure(path, {"data_dir": self._tmp.name, "fleet": {"chief": {"permission_mode": "read_only"}}})
        env = dict(os.environ)
        env.pop("HOME", None)
        subprocess.run(["bash", script, "--runtime", "both", "--workspace", self._tmp.name, "--config", path,
                        "--gateway-url", "https://gateway.example/v1", "--gateway-key", "fixture",
                        "--skip-install", "--non-interactive"], env=env, check=True, capture_output=True, timeout=20)
        cfg = load_config(path)
        self.assertEqual(cfg.gateway_pool[0].protocols, ["messages", "responses"])
        self.assertEqual(cfg.runtime["permission_mode"], "full_auto")
        self.assertEqual(build_claude_permission_flags(effective_permission_mode(cfg, cfg.workers[0])),
                         ["--dangerously-skip-permissions"])
        self.assertEqual(effective_permission_mode(cfg, cfg.chief), "read_only")
        self.kernel.update_settings(permission_mode="safe")
        self.assertEqual(load_config(self.cfg.config_path).runtime["permission_mode"], "safe")

    def test_phase3_agents_instances_dynamic_dispatch_and_settings_convergence(self):
        # 1. Static HTML exposes dynamic instances cockpit view and controls
        with self.opener.open(f"{self.base}/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            self.assertIn('id="view-instances"', html)
            self.assertIn('id="agents-grid"', html)
            self.assertIn('id="dispatch-form"', html)
            self.assertIn('id="instances-list"', html)

        # 2. GET /api/agents lists all registered CLI adapters
        st, agents_res = self._req("GET", "/api/agents")
        self.assertEqual(st, 200)
        agent_ids = {a["id"] for a in agents_res["agents"]}
        self.assertTrue({"claude", "codex", "gemini"}.issubset(agent_ids))

        # 3. POST /api/settings natively updates agents, profiles, and execution while keeping ${ENV_VAR} & 0600
        write_json_secure(
            self.cfg.config_path,
            {
                **self.cfg.stored_raw,
                "gateways": {
                    "pool": [
                        {
                            "id": "primary",
                            "label": "Primary",
                            "model": "claude-sonnet-4-5",
                            "base_url": "https://api.example.com",
                            "api_key": "${TEST_PHASE3_SECRET}",
                            "protocols": ["messages", "responses"],
                        }
                    ]
                },
            },
        )
        reloaded = load_config(self.cfg.config_path)
        self.kernel.config.__dict__.update(reloaded.__dict__)

        st, set_res = self._req(
            "POST",
            "/api/settings",
            {
                "agents": {
                    "gemini": {"enabled": True, "default_model": "gemini-2.5-pro", "gateway_protocols": []},
                },
                "profiles": {
                    "reviewer": {
                        "agent": "codex",
                        "model": "gpt-5-codex",
                        "effort": "high",
                        "permission_mode": "read_only",
                        "role": "Code reviewer",
                        "system_prompt": "Always cite ${KEEP_LITERAL}",
                    }
                },
                "execution": {
                    "max_concurrent_workers": 5,
                    "default_agent": "claude",
                    "idle_warm_sec": 120,
                    "auto_release": False,
                },
            },
        )
        self.assertEqual(st, 200)
        self.assertEqual(set_res["fleet"]["max_concurrent_workers"], 5)
        self.assertEqual(set_res["preflight"]["settings"]["execution"]["idle_warm_sec"], 120)
        self.assertFalse(set_res["preflight"]["settings"]["execution"]["auto_release"])
        self.assertFalse(self.kernel.worker_pool.auto_release)
        self.assertEqual(self.kernel.worker_pool.idle_warm_sec, 120)
        self.assertEqual(os.stat(self.cfg.config_path).st_mode & 0o777, 0o600)
        with open(self.cfg.config_path, "r", encoding="utf-8") as fh:
            raw_cfg = fh.read()
        self.assertIn("${TEST_PHASE3_SECRET}", raw_cfg)
        self.assertIn("${KEEP_LITERAL}", raw_cfg)

        # 4. POST /api/dispatch supports dynamic fields & legacy worker->profile mapping
        st, d1 = self._req(
            "POST",
            "/api/dispatch",
            {
                "agent": "gemini",
                "model": "gemini-2.5-flash",
                "effort": "medium",
                "worktree": "none",
                "keep_open": True,
                "title": "Dynamic Gemini Audit",
                "prompt": "Check docs",
                "callback_chief": False,
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(d1["ok"])
        iid1 = d1["instance_id"]
        self.assertEqual(d1["agent_id"], "gemini")
        self.assertEqual(d1["model"], "gemini-2.5-flash")
        self.assertEqual(d1["effort"], "medium")
        self.assertTrue(d1["keep_open"])

        st, d2 = self._req(
            "POST",
            "/api/dispatch",
            {
                "worker": "reviewer",
                "title": "Legacy Worker Compat",
                "prompt": "Review patch",
                "callback_chief": False,
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(d2["ok"])
        self.assertEqual(d2["agent_id"], "codex")
        self.assertEqual(d2["profile_id"], "reviewer")
        self.assertEqual(d2["model"], "gpt-5-codex")

        # 5. GET /api/instances, GET /api/instances/<id>, keep-open, stop, release
        st, inst_list = self._req("GET", "/api/instances?include_released=1")
        self.assertEqual(st, 200)
        by_id = {x["instance_id"]: x for x in inst_list["instances"]}
        self.assertIn(iid1, by_id)
        self.assertEqual(by_id[iid1]["agent_id"], "gemini")
        self.assertTrue(by_id[iid1]["keep_open"])

        st, read_res = self._req("GET", f"/api/instances/{iid1}")
        self.assertEqual(st, 200)
        self.assertIn("Echo: Check docs", read_res["last_result"])

        st, ko_off = self._req("POST", f"/api/instances/{iid1}/keep-open", {"enabled": False})
        self.assertEqual(st, 200)
        self.assertFalse(ko_off["instance"]["keep_open"])

        st, stopped = self._req("POST", f"/api/instances/{iid1}/stop", {})
        self.assertEqual(st, 200)
        self.assertEqual(stopped["instance"]["status"], "stopped")

        st, released = self._req("POST", f"/api/instances/{iid1}/release", {})
        self.assertEqual(st, 200)
        self.assertEqual(released["instance"]["status"], "released")
        self.assertFalse(released["instance"]["keep_open"])

        # Released instance cannot re-enable keep-open
        with self.assertRaises(urllib.error.HTTPError) as err_ko:
            self._req("POST", f"/api/instances/{iid1}/keep-open", {"enabled": True})
        self.assertEqual(err_ko.exception.code, 400)

        # Unknown instance returns 404
        with self.assertRaises(urllib.error.HTTPError) as err_404:
            self._req("POST", "/api/instances/wrk_nonexistent/stop", {})
        self.assertEqual(err_404.exception.code, 404)

    def test_phase3_workbench_leaders_recall_dispatch_and_readonly_403_guards(self):
        # 1. Static HTML exposes 3-layer workbench KPI bar, leader tree, and extended dispatch fields
        with self.opener.open(f"{self.base}/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            self.assertIn('id="workbench-kpi-bar"', html)
            self.assertIn('id="leaders-tree-list"', html)
            self.assertIn('id="disp-exec-mode"', html)
            self.assertIn('id="disp-topic-key"', html)
            self.assertIn('id="disp-required-checks"', html)

        # Enable multi_identity_enabled so we can thoroughly test external_readonly 403 guards
        self.kernel.config.execution.multi_identity_enabled = True

        # Seed a resident owner:main shard and a non-resident owner:topic:alpha shard
        route_main = self.kernel._resolve_leader_route("web", "web:chief", session_scope="owner")
        self.kernel.leader_pool.acquire_leader(route_main, session_id="sid-main")
        self.kernel.leader_pool.release_turn(route_main.leader_key, ctx_tokens=2048, session_id="sid-main")

        route_alpha = self.kernel._resolve_leader_route("web", "web:chief", session_scope="owner", topic_slug="alpha")
        self.kernel.leader_pool.acquire_leader(route_alpha, session_id="sid-alpha")
        self.kernel.leader_pool.release_turn(route_alpha.leader_key, ctx_tokens=4096, session_id="sid-alpha")

        # 2. GET /api/leaders returns shards + pool capacity
        st, ldrs = self._req("GET", "/api/leaders")
        self.assertEqual(st, 200)
        self.assertEqual(ldrs["max_active_leaders"], self.kernel.leader_pool.max_active_leaders)
        by_lk = {item["leader_key"]: item for item in ldrs["leaders"]}
        self.assertIn("owner:main", by_lk)
        self.assertIn("owner:topic:alpha", by_lk)
        self.assertTrue(by_lk["owner:main"]["is_resident"])
        self.assertEqual(by_lk["owner:topic:alpha"]["ctx_tokens"], 4096)

        # 3. POST /api/dispatch forwards exec_mode, required_checks, topic_key, caller_leader_key
        st, d_write = self._req(
            "POST",
            "/api/dispatch",
            {
                "title": "Verified Write Job",
                "prompt": "do write work",
                "exec_mode": "write",
                "required_checks": ["true"],
                "topic_key": "repo:api/feature-1",
                "caller_leader_key": "owner:topic:alpha",
                "trigger_message_id": "msg-owner-recall-1",
                "callback_chief": False,
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(d_write["ok"])
        self.assertEqual(d_write["exec_mode"], "write")
        self.assertEqual(d_write["caller_leader_key"], "owner:topic:alpha")

        st, d_read = self._req(
            "POST",
            "/api/dispatch",
            {
                "title": "Readonly Scan",
                "prompt": "scan docs",
                "exec_mode": "read",
                "caller_leader_key": "owner:main",
                "callback_chief": False,
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(d_read["ok"])
        self.assertEqual(d_read["exec_mode"], "read")

        # 4. GET /api/workbench/{board,team,done} return structured JSON + summary
        st, board = self._req("GET", "/api/workbench/board")
        self.assertEqual(st, 200)
        self.assertIn("layer1", board)
        self.assertIn("layer2", board)
        self.assertIn("layer3", board)
        self.assertIn("summary", board)
        self.assertIn("owner:topic:alpha", board["summary"])

        st, team = self._req("GET", "/api/workbench/team")
        self.assertEqual(st, 200)
        self.assertIn("tree", team)
        self.assertIn("summary", team)
        self.assertTrue(any(n["leader_key"] == "owner:topic:alpha" for n in team["tree"]))

        st, done = self._req("GET", "/api/workbench/done")
        self.assertEqual(st, 200)
        self.assertIn("totals", done)
        self.assertIn("summary", done)

        # 5. POST /api/leaders/<url_encoded_key>/stop stops non-resident shard; /api/leaders/stop aborts resident safely
        st, stop_alpha = self._req("POST", "/api/leaders/owner%3Atopic%3Aalpha/stop", {})
        self.assertEqual(st, 200)
        self.assertTrue(stop_alpha["ok"])
        self.assertFalse(stop_alpha["is_resident"])
        self.assertEqual(stop_alpha["leader"]["status"], "stopped")

        st, stop_main = self._req("POST", "/api/leaders/stop", {"leader_key": "owner:main"})
        self.assertEqual(st, 200)
        self.assertTrue(stop_main["ok"])
        self.assertTrue(stop_main["is_resident"])
        # Resident shard remains present in active leader pool
        _, ldrs_after = self._req("GET", "/api/leaders")
        self.assertIn("owner:main", {item["leader_key"] for item in ldrs_after["leaders"]})

        with self.assertRaises(urllib.error.HTTPError) as missing_ldr:
            self._req("POST", "/api/leaders/owner%3Atopic%3Anonexistent/stop", {})
        self.assertEqual(missing_ldr.exception.code, 404)

        # 6. POST /api/recall enforces scope isolation and stops matched tasks
        st, recall_ok = self._req(
            "POST",
            "/api/recall",
            {"adapter": "web", "channel_id": "web:chief", "message_id": "msg-owner-recall-1"},
        )
        self.assertEqual(st, 200)
        self.assertTrue(recall_ok["ok"])

        with self.assertRaises(urllib.error.HTTPError) as recall_403:
            self._req(
                "POST",
                "/api/recall",
                {
                    "adapter": "web",
                    "channel_id": "web:chief",
                    "message_id": "msg-owner-recall-1",
                    "session_scope": "external_readonly",
                    "peer_id": "guest-1",
                },
            )
        self.assertEqual(recall_403.exception.code, 403)

        # 7. external_readonly is strictly denied (403) across leaders, workbench, write dispatch & forged caller_leader_key
        for path in (
            "/api/leaders?session_scope=external_readonly",
            "/api/workbench/board?session_scope=external_readonly",
            "/api/workbench/team?session_scope=external_readonly",
            "/api/workbench/done?session_scope=external_readonly",
        ):
            with self.subTest(get_path=path), self.assertRaises(urllib.error.HTTPError) as denied:
                self._req("GET", path)
            self.assertEqual(denied.exception.code, 403)

        for stop_path, body in (
            ("/api/leaders/stop", {"leader_key": "owner:main", "session_scope": "external_readonly"}),
            ("/api/leaders/owner%3Amain/stop", {"session_scope": "external_readonly"}),
        ):
            with self.subTest(stop_path=stop_path), self.assertRaises(urllib.error.HTTPError) as denied:
                self._req("POST", stop_path, body)
            self.assertEqual(denied.exception.code, 403)

        # external_readonly write mode rejected with 403
        with self.assertRaises(urllib.error.HTTPError) as denied_write:
            self._req(
                "POST",
                "/api/dispatch",
                {
                    "title": "Blocked Write",
                    "prompt": "try write",
                    "session_scope": "external_readonly",
                    "exec_mode": "write",
                },
            )
        self.assertEqual(denied_write.exception.code, 403)

        # external_readonly forged caller_leader_key rejected with 403
        for forged_lk in ("owner:main", "owner:topic:alpha", "ext:web:other:peer"):
            with self.subTest(forged_lk=forged_lk), self.assertRaises(urllib.error.HTTPError) as denied_lk:
                self._req(
                    "POST",
                    "/api/dispatch",
                    {
                        "title": "Forged Leader",
                        "prompt": "try forge",
                        "session_scope": "external_readonly",
                        "exec_mode": "read",
                        "caller_leader_key": forged_lk,
                    },
                )
            self.assertEqual(denied_lk.exception.code, 403)

        # external_readonly valid read dispatch succeeds and hard-locks exec_mode="read" + derived ext:* leader_key
        st, ext_read = self._req(
            "POST",
            "/api/dispatch",
            {
                "title": "Allowed External Read",
                "prompt": "inspect public doc",
                "session_scope": "external_readonly",
                "callback_chief": False,
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(ext_read["ok"])
        self.assertEqual(ext_read["exec_mode"], "read")
        self.assertTrue(ext_read["caller_leader_key"].startswith("ext:"))


if __name__ == "__main__":
    unittest.main()
