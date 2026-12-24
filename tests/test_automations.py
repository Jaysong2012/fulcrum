"""Tests for Phase 2A/2B: Automations (5-field cron, interval, 0-token precheck, signed webhooks, CLI) & Items 4-state triage."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.automations import (
    cron_matches,
    next_cron_time,
    normalize_secret_env_spec,
    parse_cron_expr,
    parse_interval_seconds,
)
from fulcrum.core.items import ItemVersionConflictError
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.types import InboundMessage


class _RecordingRuntime(BaseAgentRuntime):
    """Fake runtime that records every LLM turn call so we can assert strict 0-token paths."""

    def __init__(self) -> None:
        self.calls = []

    def submit(self, *, seat, session, prompt, system_prompt, work_dir, on_event, on_complete):
        self.calls.append({"seat_id": seat.id, "task_id": session.task_id, "prompt": prompt})
        session.initialized = True
        session.turn_count += 1
        session.status = "done"
        on_complete(session, json.dumps({"action": "complete", "result": "done"}), False)
        return "spawn"

    def stop_seat(self, seat_id: str) -> bool:
        return False

    def is_seat_busy(self, seat_id: str) -> bool:
        return False

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        return


def _http_request(url: str, *, method: str = "GET", body: bytes | None = None, headers: dict | None = None):
    req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=5.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            data = json.loads(raw)
        except ValueError:
            data = {"raw": raw}
        return exc.code, data


class CronAndIntervalTests(unittest.TestCase):
    def test_5_field_cron_matching_and_next_time(self):
        sched = parse_cron_expr("*/15 9-17 * * 1-5")
        # Monday 2026-01-05 09:30 -> matches
        self.assertTrue(cron_matches(sched, datetime.datetime(2026, 1, 5, 9, 30)))
        # Monday 2026-01-05 09:10 -> minute doesn't match
        self.assertFalse(cron_matches(sched, datetime.datetime(2026, 1, 5, 9, 10)))
        # Sunday 2026-01-04 09:30 -> dow 0 (Sunday) doesn't match 1-5
        self.assertFalse(cron_matches(sched, datetime.datetime(2026, 1, 4, 9, 30)))

        # Both 0 and 7 represent Sunday
        sun_sched = parse_cron_expr("0 8 * * 7")
        self.assertTrue(cron_matches(sun_sched, datetime.datetime(2026, 1, 4, 8, 0)))

        # next_cron_time advances accurately
        base = datetime.datetime(2026, 1, 5, 9, 16, 10).timestamp()
        nxt = datetime.datetime.fromtimestamp(next_cron_time(sched, base))
        self.assertEqual((nxt.year, nxt.month, nxt.day, nxt.hour, nxt.minute), (2026, 1, 5, 9, 30))

        # Invalid cron rejected
        with self.assertRaises(ValueError):
            parse_cron_expr("* * * *")
        with self.assertRaises(ValueError):
            parse_cron_expr("60 * * * *")

    def test_interval_parsing_and_secret_env_validation(self):
        self.assertEqual(parse_interval_seconds("45"), 45.0)
        self.assertEqual(parse_interval_seconds("5m"), 300.0)
        self.assertEqual(parse_interval_seconds("2h"), 7200.0)
        with self.assertRaises(ValueError):
            parse_interval_seconds("0s")

        self.assertEqual(normalize_secret_env_spec("HOOK_SECRET"), "HOOK_SECRET")
        self.assertEqual(normalize_secret_env_spec("${HOOK_SECRET}"), "${HOOK_SECRET}")
        with self.assertRaises(ValueError):
            normalize_secret_env_spec("plaintext-secret-value-123!")


class AutomationEngineAndWebhookTests(unittest.TestCase):
    def _make_kernel(self, tmp: str, *, auth_token: str = ""):
        cfg_path = os.path.join(tmp, "config.json")
        write_json_secure(
            cfg_path,
            {
                "data_dir": os.path.join(tmp, "data"),
                "workspace_root": tmp,
                "adapters": {"web": {"host": "127.0.0.1", "port": 0, "auth_token": auth_token}},
            },
        )
        cfg = load_config(cfg_path)
        rt = _RecordingRuntime()
        kernel = FulcrumKernel(cfg, runtime=rt)
        web = WebCockpitAdapter(kernel, cfg.web_adapter)
        kernel.register_adapter(web)
        kernel.start()
        self.addCleanup(kernel.stop)
        return kernel, web, rt, cfg_path

    def test_precheck_nonzero_skips_with_zero_llm_calls_and_zero_triggers_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            kernel, _web, rt, _ = self._make_kernel(tmp)
            # Pause wall-clock background loop so deterministic synthetic timestamps drive tick()
            kernel.automations.stop()
            triggered = []
            kernel.automations._trigger_handler = lambda auto, prompt, payload: (
                triggered.append({"id": auto["automation_id"], "prompt": prompt, "payload": payload}) or {"dispatched": True}
            )

            # Create a waiting item bound to this automation
            item = kernel.items.create_item(title="Wait for CI green", status="in_progress")
            auto = kernel.automations.create_automation(
                name="ci-poller",
                trigger_type="interval",
                schedule_expr="60s",
                precheck_cmd="exit 1",
                prompt="CI turned green, proceed with release.",
                item_id=item["item_id"],
                now=1000.0,
            )
            item = kernel.items.update_item(
                item["item_id"],
                expected_version=item["version"],
                status="waiting",
                waiting_note="Waiting on CI",
                automation_id=auto["automation_id"],
            )

            # 1. Tick before due time -> nothing runs
            self.assertEqual(kernel.automations.tick(now=1050.0), [])
            self.assertEqual(len(triggered), 0)
            self.assertEqual(len(rt.calls), 0)

            # 2. Tick at due time -> precheck exits 1 -> skipped_precheck, 0 LLM calls, item stays waiting
            runs = kernel.automations.tick(now=1061.0)
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["status"], "skipped_precheck")
            self.assertEqual(runs[0]["exit_code"], 1)
            self.assertEqual(len(triggered), 0)
            self.assertEqual(len(rt.calls), 0)
            self.assertEqual(kernel.items.get_item(item["item_id"])["status"], "waiting")

            # 3. Manual run_now(bypass_precheck=True) bypasses failing precheck, wakes waiting item,
            # and preserves the scheduled next_run_at cadence.
            before_next_run = kernel.automations.get_automation(auto["automation_id"])["next_run_at"]
            forced = kernel.automations.run_now(auto["automation_id"], bypass_precheck=True)
            self.assertEqual(forced["status"], "succeeded")
            self.assertEqual(len(triggered), 1)
            self.assertEqual(kernel.items.get_item(item["item_id"])["status"], "in_progress")
            self.assertEqual(kernel.automations.get_automation(auto["automation_id"])["next_run_at"], before_next_run)

            # 4. Automation with exit 0 precheck fires cleanly on scheduled tick
            ok_auto = kernel.automations.create_automation(
                name="ok-poller",
                trigger_type="interval",
                schedule_expr="10s",
                precheck_cmd="printf 'changed=1'",
                prompt="Process detected changes",
                now=2000.0,
            )
            ok_runs = kernel.automations.tick(now=2011.0)
            ok_run = next((r for r in ok_runs if r["automation_id"] == ok_auto["automation_id"]), None)
            self.assertIsNotNone(ok_run)
            self.assertEqual(ok_run["status"], "succeeded")
            self.assertIn("changed=1", triggered[-1]["prompt"])

    def test_webhook_token_and_hmac_verification_and_crud_api(self):
        env_key = "FULCRUM_TEST_WEBHOOK_SECRET_P2"
        os.environ.pop(env_key, None)
        self.addCleanup(lambda: os.environ.pop(env_key, None))

        with tempfile.TemporaryDirectory() as tmp:
            kernel, web, rt, _ = self._make_kernel(tmp, auth_token="web-admin-tok")
            triggered = []
            kernel.automations._trigger_handler = lambda auto, prompt, payload: (
                triggered.append({"id": auto["automation_id"], "payload": payload}) or {"ok": True}
            )
            base = f"http://127.0.0.1:{web.bound_port}"
            admin_hdrs = {"Authorization": "Bearer web-admin-tok", "Content-Type": "application/json"}

            # Unauthorized management call rejected
            code, _ = _http_request(f"{base}/api/automations")
            self.assertEqual(code, 401)

            # Create webhook automation via API with ${ENV_VAR} placeholder (never plaintext secret)
            create_body = json.dumps(
                {
                    "name": "github-release",
                    "trigger_type": "webhook",
                    "webhook_secret_env": f"${{{env_key}}}",
                    "prompt": "Handle inbound release webhook",
                }
            ).encode("utf-8")
            code, data = _http_request(f"{base}/api/automations", method="POST", body=create_body, headers=admin_hdrs)
            self.assertEqual(code, 201)
            aid = data["automation"]["automation_id"]
            self.assertEqual(data["automation"]["webhook_secret_env"], f"${{{env_key}}}")

            hook_url = f"{base}/api/webhooks/{aid}"
            payload_bytes = json.dumps({"event": "push", "ref": "refs/heads/main"}).encode("utf-8")

            # 1. Secret env unset -> 403
            code, resp = _http_request(hook_url, method="POST", body=payload_bytes, headers={"X-Fulcrum-Token": "any"})
            self.assertEqual(code, 403)
            self.assertEqual(resp["error"], "webhook_secret_not_configured")

            # Configure secret in process env
            secret = "s3cr3t-hmac-key-phase2"
            os.environ[env_key] = secret

            # 2. Missing auth headers -> 401
            code, resp = _http_request(hook_url, method="POST", body=payload_bytes)
            self.assertEqual(code, 401)

            # 3. Wrong token -> 403
            code, resp = _http_request(hook_url, method="POST", body=payload_bytes, headers={"X-Fulcrum-Token": "wrong"})
            self.assertEqual(code, 403)

            # 4. Wrong HMAC signature -> 403
            code, resp = _http_request(
                hook_url,
                method="POST",
                body=payload_bytes,
                headers={"X-Fulcrum-Signature": "sha256=0000deadbeef"},
            )
            self.assertEqual(code, 403)
            self.assertEqual(len(triggered), 0)

            # 5. Valid X-Fulcrum-Token -> 200
            code, resp = _http_request(
                hook_url,
                method="POST",
                body=payload_bytes,
                headers={"X-Fulcrum-Token": secret, "Content-Type": "application/json"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(resp["run"]["status"], "succeeded")
            self.assertEqual(len(triggered), 1)
            self.assertEqual(triggered[0]["payload"]["ref"], "refs/heads/main")

            # 6. Valid HMAC-SHA256 X-Fulcrum-Signature -> 200
            sig = hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).hexdigest()
            code, resp = _http_request(
                hook_url,
                method="POST",
                body=payload_bytes,
                headers={"X-Fulcrum-Signature": f"sha256={sig}", "Content-Type": "application/json"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(len(triggered), 2)

            # 7. Inspect runs & delete automation via REST API
            code, runs_resp = _http_request(f"{base}/api/automations/{aid}/runs", headers=admin_hdrs)
            self.assertEqual(code, 200)
            self.assertEqual(len(runs_resp["runs"]), 2)

            code, del_resp = _http_request(f"{base}/api/automations/{aid}", method="DELETE", headers=admin_hdrs)
            self.assertEqual(code, 200)
            self.assertTrue(del_resp["ok"])
            self.assertEqual(len(rt.calls), 0)

    def test_cli_automation_subcommands(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(tmp, "data"),
                    "workspace_root": tmp,
                    "adapters": {"web": {"enabled": False}},
                },
            )
            base_cmd = [sys.executable, "-m", "fulcrum", "--config", cfg_path, "automation"]

            add_proc = subprocess.run(
                base_cmd
                + [
                    "add",
                    "--name",
                    "nightly-check",
                    "--trigger",
                    "cron:0 2 * * *",
                    "--precheck",
                    "test -f READY",
                    "--prompt",
                    "Run nightly verification",
                    "--item",
                    "itm_123",
                    "--json",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            created = json.loads(add_proc.stdout)["automation"]
            aid = created["automation_id"]
            self.assertEqual(created["trigger_type"], "cron")
            self.assertEqual(created["schedule_expr"], "0 2 * * *")
            self.assertEqual(created["precheck_cmd"], "test -f READY")
            self.assertEqual(created["item_id"], "itm_123")

            list_proc = subprocess.run(base_cmd + ["list", "--json"], capture_output=True, text=True, check=True)
            autos = json.loads(list_proc.stdout)["automations"]
            self.assertEqual([a["automation_id"] for a in autos], [aid])

            runs_proc = subprocess.run(base_cmd + ["runs", aid, "--json"], capture_output=True, text=True, check=True)
            self.assertEqual(json.loads(runs_proc.stdout)["runs"], [])

            rm_proc = subprocess.run(base_cmd + ["rm", aid, "--json"], capture_output=True, text=True, check=True)
            self.assertTrue(json.loads(rm_proc.stdout)["ok"])


class ItemsFourStateTriageTests(unittest.TestCase):
    def test_items_four_states_optimistic_lock_and_decision_coupling(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(tmp, "data"),
                    "workspace_root": tmp,
                    "adapters": {"web": {"host": "127.0.0.1", "port": 0}},
                },
            )
            cfg = load_config(cfg_path)
            rt = _RecordingRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            web = WebCockpitAdapter(kernel, cfg.web_adapter)
            kernel.register_adapter(web)
            kernel.start()
            self.addCleanup(kernel.stop)
            base = f"http://127.0.0.1:{web.bound_port}"
            hdrs = {"Content-Type": "application/json"}

            # 1. Create item via API -> in_progress, version=1
            code, created = _http_request(
                f"{base}/api/items",
                method="POST",
                body=json.dumps({"title": "Migrate billing worker", "done_means": "All tests green"}).encode("utf-8"),
                headers=hdrs,
            )
            self.assertEqual(code, 201)
            item = created["item"]
            iid = item["item_id"]
            self.assertEqual(item["status"], "in_progress")
            self.assertEqual(item["version"], 1)
            self.assertEqual(item["number"], 1)

            # 2. Routine progress CANNOT pollute `needs_you` without a pending L2 decision
            code, bad = _http_request(
                f"{base}/api/items/{iid}",
                method="POST",
                body=json.dumps({"status": "needs_you", "expected_version": 1}).encode("utf-8"),
                headers=hdrs,
            )
            self.assertEqual(code, 400)
            self.assertIn("needs_you", bad["error"])

            # 3. Transition to waiting with waiting_note + automation_id increments version to 2
            code, waiting = _http_request(
                f"{base}/api/items/{iid}",
                method="POST",
                body=json.dumps(
                    {
                        "status": "waiting",
                        "waiting_note": "Waiting for staging deploy webhook",
                        "automation_id": "auto_deploy",
                        "expected_version": 1,
                    }
                ).encode("utf-8"),
                headers=hdrs,
            )
            self.assertEqual(code, 200)
            self.assertEqual(waiting["item"]["version"], 2)
            self.assertEqual(waiting["item"]["status"], "waiting")
            self.assertEqual(waiting["item"]["waiting_note"], "Waiting for staging deploy webhook")

            # 4. Stale expected_version=1 MUST be rejected with 409 version_conflict
            code, conflict = _http_request(
                f"{base}/api/items/{iid}",
                method="POST",
                body=json.dumps({"status": "done", "expected_version": 1}).encode("utf-8"),
                headers=hdrs,
            )
            self.assertEqual(code, 409)
            self.assertEqual(conflict["error"], "version_conflict")
            self.assertEqual(conflict["expected_version"], 1)
            self.assertEqual(conflict["actual_version"], 2)

            # Direct Python API also raises ItemVersionConflictError
            with self.assertRaises(ItemVersionConflictError):
                kernel.items.update_item(iid, expected_version=1, status="done")

            # 5. Creating an L2 decision linked to the item automatically promotes it to `needs_you`
            dec = kernel.decisions.ask_l2(
                title="Approve prod rollout",
                question="Proceed with 100% traffic cutover?",
                recommend="Yes, cut over now",
                alternatives="Keep 10% canary",
                links=[{"item_id": iid}],
            )
            promoted = kernel.items.get_item(iid)
            self.assertEqual(promoted["status"], "needs_you")
            self.assertEqual(promoted["decision_id"], dec.decision_id)

            # Filter GET /api/items?status=needs_you
            code, filt = _http_request(f"{base}/api/items?status=needs_you")
            self.assertEqual(code, 200)
            self.assertEqual([x["item_id"] for x in filt["items"]], [iid])

            # IM `/items` 0-token command displays the triage board without calling LLM
            res = kernel.handle_inbound(
                InboundMessage(source="web", channel_id="web:chief", text="/items")
            )
            self.assertEqual(res["mode"], "command")
            self.assertEqual(len(rt.calls), 0)
            msgs = kernel.store.list_messages(channel_id="web:chief", limit=5)
            self.assertIn("Migrate billing worker", msgs[-1]["text"])
            self.assertIn("needs_you", msgs[-1]["text"])

            # 6. Resolving the L2 decision moves the item out of `needs_you` back to `in_progress`
            kernel.resolve_decision(dec.decision_id, resolution="Yes, cut over now", status="resolved")
            resumed = kernel.items.get_item(iid)
            self.assertEqual(resumed["status"], "in_progress")

            # 7. Final transition to done with matching version
            done_item = kernel.items.update_item(iid, expected_version=resumed["version"], status="done")
            self.assertEqual(done_item["status"], "done")
            self.assertEqual(done_item["version"], resumed["version"] + 1)


if __name__ == "__main__":
    unittest.main()
