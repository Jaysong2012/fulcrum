"""Integration tests for the built-in zero-dependency Web Cockpit HTTP & Auth API."""

import json
import os
import tempfile
import unittest
import urllib.error
import urllib.request

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from tests.test_orchestrator import FakeRuntime


class TestWebCockpitAPI(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        cfg_path = os.path.join(self._tmp.name, "config.json")
        self.token = "secret-test-token-123"
        write_json_secure(
            cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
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

    def test_remote_listener_requires_token(self):
        adapter = WebCockpitAdapter(self.kernel, {"host": "0.0.0.0", "port": 0, "auth_token": ""})
        self.addCleanup(adapter.stop)
        with self.assertRaisesRegex(ValueError, "adapters.web.auth_token"):
            adapter.start(self.kernel.handle_inbound)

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


if __name__ == "__main__":
    unittest.main()
