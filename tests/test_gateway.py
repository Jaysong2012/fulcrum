"""Unit tests for dual-gateway HA failover, synthetic-200 detection, and smart cooldown."""

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
import tempfile
import unittest
from unittest.mock import patch

from fulcrum.config import load_config, persist_config, write_json_secure
from fulcrum.core.gateway import (
    GatewayManager,
    compute_smart_cooldown_until,
    is_gateway_failover_error,
    probe_endpoint,
)


class TestGatewayFailover(unittest.TestCase):
    def test_seat_credentials_use_selected_gateway_and_stay_with_the_runtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {
                "data_dir": tmp,
                "gateways": {"pool": [
                    {"id": "one", "base_url": "https://one.example", "api_key": "first-fixture-key"},
                    {"id": "two", "provider": "both", "base_url": "https://two.example/v1", "api_key": "second-fixture-key"},
                ]},
            })
            manager = GatewayManager(load_config(path))
            with patch.dict(os.environ, {"CODEX_API_KEY": "old-login", "OPENAI_API_KEY": "old-key",
                                         "FULCRUM_FEISHU_APP_SECRET": "org-fixture"}):
                slot, _, settings, env = manager.materialize_runtime(tmp, preferred_slot="two", provider="codex")
                self.assertNotIn("FULCRUM_FEISHU_APP_SECRET", env)
                self.assertEqual(slot, "two")
                self.assertEqual(env["OPENAI_API_KEY"], "second-fixture-key")
                self.assertEqual(env["CODEX_API_KEY"], env["OPENAI_API_KEY"])
                self.assertEqual(env["OPENAI_BASE_URL"], "https://two.example/v1")
                self.assertNotIn("ANTHROPIC_API_KEY", env)
                self.assertFalse(settings)
                self.assertFalse(os.path.exists(os.path.join(tmp, ".claude")))

                manager.config.gateways["two"].extra_env["OPENAI_API_KEY"] = "legacy-gateway-key"
                _, _, _, env = manager.materialize_runtime(tmp, preferred_slot="two", provider="codex")
                self.assertEqual(env["CODEX_API_KEY"], "legacy-gateway-key")
                _, _, settings, env = manager.materialize_runtime(tmp, preferred_slot="two")
                with open(settings, encoding="utf-8") as fh:
                    configured = json.load(fh)["env"]
                for payload in (env, configured):
                    self.assertEqual(payload["ANTHROPIC_BASE_URL"], "https://two.example")
                    self.assertEqual(payload["ANTHROPIC_API_KEY"], "second-fixture-key")
                    self.assertNotIn("CODEX_API_KEY", payload)
                    self.assertNotIn("OPENAI_API_KEY", payload)

            persist_config(manager.config)
            reloaded = load_config(path)
            self.assertEqual(reloaded.gateways["two"].protocols, ["messages", "responses"])
            with open(path, encoding="utf-8") as fh:
                stored = json.load(fh)["gateways"]["pool"][1]
            self.assertNotIn("provider", stored)
            self.assertEqual(stored["protocols"], ["messages", "responses"])

    def test_failover_filters_protocol_and_recovers_without_a_model_listing(self):
        class Proxy(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(404)
                self.end_headers()
            def log_message(self, *args):
                pass
        server = HTTPServer(("127.0.0.1", 0), Proxy)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}"
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            pool = [dict(id=gid, provider=p, api_key="fixture-key", base_url=url)
                    for gid, p in (("a","claude-code"), ("x","codex"), ("b","claude-code"))]
            write_json_secure(path, {"data_dir":tmp, "gateways":{"pool":pool}})
            gw = GatewayManager(load_config(path))
            self.assertEqual(gw.record_failure("a", "timeout", provider="claude-code")[0], "b")
            self.assertEqual(gw.materialize_runtime(tmp, preferred_slot="a")[0], "b")
            self.assertEqual(gw.materialize_runtime(tmp, provider="codex")[0], "x")
            ok, desc, _ = probe_endpoint(url, "fixture")
            self.assertTrue(ok)
            self.assertIn("404", desc)
            gw._state["cooldowns"]["a"] = 1
            self.assertEqual(gw.select_active(provider="claude-code")[0], "a")
            gw.config.gateways["x"].enabled = False
            with self.assertRaisesRegex(ValueError, "supports codex"):
                gw.materialize_runtime(tmp, provider="codex")

    def test_synthetic_200_quota_msg_id(self):
        ev = {
            "type": "result",
            "subtype": "success",
            "is_error": False,
            "result": "当前小时请求过于频繁，请下个整点重试",
        }
        ok, rsn = is_gateway_failover_error(ev, "", assistant_msg_id="cost-quota-1797562460947")
        self.assertTrue(ok)
        self.assertIn("cost-quota", rsn)

    def test_short_fake_200_banner_without_special_id(self):
        ev = {"is_error": False, "result": "Hourly quota exceeded, please retry next hour"}
        ok, rsn = is_gateway_failover_error(ev, "", assistant_msg_id="msg_regular")
        self.assertTrue(ok)
        self.assertIn("fake_200_quota", rsn)

    def test_no_false_positive_on_long_engineering_report(self):
        ev = {
            "is_error": False,
            "result": (
                "Root cause analysis completed: the upstream gateway returned 'Hourly quota exceeded' "
                "inside an HTTP 200 response with 429 semantics. We patched the detector and verified "
                "all 42 unit tests pass across every module."
            )
            * 3,
        }
        ok, _ = is_gateway_failover_error(ev, "", assistant_msg_id="msg_regular")
        self.assertFalse(ok)

    def test_excludes_prompt_too_long(self):
        ev = {"is_error": True, "result": "API Error: prompt is too long (210000 tokens)"}
        ok, _ = is_gateway_failover_error(ev, "")
        self.assertFalse(ok)

    def test_smart_hourly_cooldown(self):
        # 10:15:00 UTC -> should cool down until 11:00:15 UTC (2715 seconds)
        t_1015 = 3600 * 100 + 15 * 60
        until = compute_smart_cooldown_until(t_1015, 600, "fake_200_quota(hourly quota)")
        self.assertEqual(int(until - t_1015), 45 * 60 + 15)

    def test_gateway_manager_failover_and_manual_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(tmp, "data"),
                    "workspace_root": tmp,
                    "gateways": {
                        "primary": {
                            "label": "Primary",
                            "model": "model-a",
                            "base_url": "https://primary.example.com",
                            "api_key": "sk-primary-123456",
                        },
                        "backup": {
                            "label": "Backup",
                            "model": "model-b",
                            "base_url": "https://backup.example.com",
                            "api_key": "sk-backup-654321",
                        },
                    },
                },
            )
            cfg = load_config(cfg_path)
            mgr = GatewayManager(cfg)
            slot, prof, _ = mgr.select_active(allow_probe=False)
            self.assertEqual(slot, "primary")
            self.assertEqual(prof.model, "model-a")

            next_slot, next_prof, flipped = mgr.record_failure("primary", "504 gateway timeout")
            self.assertTrue(flipped)
            self.assertEqual(next_slot, "backup")
            self.assertEqual(next_prof.model, "model-b")

            # Subsequent selection stays on backup during cooldown
            slot2, _, _ = mgr.select_active(allow_probe=False)
            self.assertEqual(slot2, "backup")

            # Manual override to primary
            st = mgr.set_mode("primary")
            self.assertEqual(st["mode"], "pin:primary")
            self.assertEqual(st["active_slot"], "primary")

    def test_n_gateway_pool_cascade_crud_and_reorder(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(tmp, "data"),
                    "workspace_root": tmp,
                    "gateways": {
                        "pool": [
                            {
                                "id": "gw-1",
                                "label": "Primary",
                                "model": "m-1",
                                "base_url": "https://one.example.com",
                                "api_key": "sk-key-one-111111",
                            },
                            {
                                "id": "gw-2",
                                "label": "Backup",
                                "model": "m-2",
                                "base_url": "https://two.example.com",
                                "api_key": "sk-key-two-222222",
                            },
                        ]
                    },
                },
            )
            cfg = load_config(cfg_path)
            mgr = GatewayManager(cfg)

            # Add 3rd gateway dynamically & verify 0600 persistence
            p3 = mgr.upsert_gateway(
                gateway_id="gw-3",
                label="Tertiary",
                base_url="https://three.example.com",
                api_key="sk-key-three-333333",
                model="m-3",
            )
            self.assertEqual(p3.id, "gw-3")
            self.assertEqual(len(cfg.gateway_pool), 3)
            self.assertEqual(os.stat(cfg_path).st_mode & 0o777, 0o600)

            # Cascade gw-1 -> gw-2 -> gw-3
            s1, _, f1 = mgr.record_failure("gw-1", "502 bad gateway")
            self.assertTrue(f1)
            self.assertEqual(s1, "gw-2")
            s2, _, f2 = mgr.record_failure("gw-2", "429 rate limit")
            self.assertTrue(f2)
            self.assertEqual(s2, "gw-3")

            # Reorder priority to put gw-3 first, then delete gw-2
            mgr.reorder_gateways(["gw-3", "gw-1", "gw-2"])
            self.assertEqual([g.id for g in cfg.gateway_pool], ["gw-3", "gw-1", "gw-2"])
            mgr.delete_gateway("gw-2")
            self.assertEqual([g.id for g in cfg.gateway_pool], ["gw-3", "gw-1"])

            # Edit gw-3 without passing api_key -> preserves existing secret
            mgr.upsert_gateway(
                gateway_id="gw-3",
                label="Tertiary Renamed",
                base_url="https://three.example.com/",
                api_key="",
                model="m-3-new",
            )
            reloaded = load_config(cfg_path)
            self.assertEqual(reloaded.gateways["gw-3"].api_key, "sk-key-three-333333")
            self.assertEqual(reloaded.gateways["gw-3"].label, "Tertiary Renamed")

    def test_delete_gateway_resets_stale_pin_and_provider_active_slot(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(tmp, "data"),
                    "gateways": {
                        "pool": [
                            {
                                "id": "gw-1",
                                "label": "One",
                                "model": "claude-sonnet-4-5",
                                "base_url": "https://one.example.com",
                                "api_key": "fixture-credential-one",
                                "protocols": ["messages"],
                            },
                            {
                                "id": "gw-2",
                                "label": "Two",
                                "model": "gpt-5-codex",
                                "base_url": "https://two.example.com",
                                "api_key": "fixture-credential-two",
                                "protocols": ["responses"],
                            },
                        ]
                    },
                },
            )
            cfg = load_config(cfg_path)
            mgr = GatewayManager(cfg)
            mgr.set_mode("pin:gw-2")
            mgr.select_active(allow_probe=False, provider="codex")
            # A single-protocol pin leaves the other runtime in automatic mode.
            mgr.select_active(allow_probe=False, provider="claude-code")
            self.assertEqual(mgr.status_dict()["mode"], "pin:gw-2")
            self.assertEqual(mgr.status_dict()["active_slot"], "gw-1")

            mgr.select_active(allow_probe=False, provider="codex")
            self.assertEqual(mgr.status_dict()["routes"], {
                "codex": {"slot": "gw-2", "mode": "pinned"}, "claude-code": {"slot": "gw-1", "mode": "auto"}})
            self.assertEqual(mgr.status_dict()["active_slot"], "gw-1")
            mgr.delete_gateway("gw-2")
            st = mgr.status_dict()
            self.assertEqual(st["mode"], "auto")
            self.assertNotIn("codex", mgr._state.get("active_by_provider") or {})


if __name__ == "__main__":
    unittest.main()
