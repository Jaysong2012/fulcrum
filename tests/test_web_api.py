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


if __name__ == "__main__":
    unittest.main()
