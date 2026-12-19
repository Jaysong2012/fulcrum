"""Unit tests for dual-gateway HA failover, synthetic-200 detection, and smart cooldown."""

import json
import os
import tempfile
import unittest

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.gateway import (
    GatewayManager,
    compute_smart_cooldown_until,
    is_gateway_failover_error,
)


class TestGatewayFailover(unittest.TestCase):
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
                base_url="https://three-v2.example.com",
                api_key="",
                model="m-3-new",
            )
            reloaded = load_config(cfg_path)
            self.assertEqual(reloaded.gateways["gw-3"].api_key, "sk-key-three-333333")
            self.assertEqual(reloaded.gateways["gw-3"].label, "Tertiary Renamed")


if __name__ == "__main__":
    unittest.main()
