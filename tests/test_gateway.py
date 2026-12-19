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
            self.assertEqual(st["mode"], "force_primary")
            self.assertEqual(st["active_slot"], "primary")


if __name__ == "__main__":
    unittest.main()
