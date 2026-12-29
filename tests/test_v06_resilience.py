"""Comprehensive unit & integration tests for Fulcrum v0.6 resilience, precision verification, GC, routing & projection."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.request
from unittest.mock import patch

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.cli import build_parser, cmd_gc, cmd_waves
from fulcrum.config import load_config, resolve_model_routing, write_json_secure
from fulcrum.core.artifact_gc import (
    gc_stale_artifacts,
    gc_stale_worktrees,
    guard_prod_data_dir,
    is_test_runtime,
    rotate_log_file,
)
from fulcrum.core.cli_adapters.claude import ClaudeCodeAdapter
from fulcrum.core.gateway import (
    FORBIDDEN_COOLDOWN_SEC,
    GatewayManager,
    compute_smart_cooldown_until,
    is_model_not_found_error,
)
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.projection import (
    WorkspaceProjector,
    collect_pool_activity_summary,
    normalize_projection_relpath,
    truncate_utf8_bytes,
)
from fulcrum.core.role_prompts import compose_role_prompt_section, normalize_triad_stem
from fulcrum.core.session_guard import (
    extract_compact_boundary_post_tokens,
    read_accurate_jsonl_ctx_tokens,
    rollback_zero_progress_jsonl,
    snapshot_session_jsonl,
)
from fulcrum.core.sleep_gate import DarkWakeGateTracker, SleepJumpDetector
from fulcrum.core.store import StateStore
from fulcrum.core.types import InboundMessage, SessionRecord
from fulcrum.core.verification import (
    capture_git_check_snapshot,
    detect_default_check_presets,
    extract_failure_summary,
    format_required_checks_evidence,
    run_java_diff_hygiene,
    run_python_syntax_hygiene,
    run_verification_suite,
)
from fulcrum.core.waterline import build_dual_layer_handoff, extract_usage_from_event, fold_handoff_memo_by_priority
from tests.test_orchestrator import FakeRuntime


def _git(repo: str, *args: str) -> None:
    subprocess.run(
        ["git", "-C", repo, "-c", "user.name=Test", "-c", "user.email=test@example.org", *args],
        check=True,
        capture_output=True,
        text=True,
    )


class TestWave1PromptsAndVerification(unittest.TestCase):
    def test_universal_role_upgrades_and_slim_t0_templates(self) -> None:
        arch_t0 = compose_role_prompt_section(worker_role="architect", tier="t0")
        arch_t2 = compose_role_prompt_section(worker_role="architect", tier="t2")
        self.assertIn("前置硬门禁", arch_t2)
        self.assertIn("假设证伪", arch_t2)
        self.assertLess(len(arch_t0), len(arch_t2) * 0.65)

        code_t0 = compose_role_prompt_section(worker_role="coding", tier="t0")
        code_t1 = compose_role_prompt_section(worker_role="coding", tier="t1")
        self.assertIn("不可变制品", code_t1)
        self.assertIn("设计契约与真实代码", code_t1)
        self.assertLess(len(code_t0), len(code_t1) * 0.65)

        cr_t0 = compose_role_prompt_section(worker_role="review", tier="t0", cr_round=1)
        cr_t1 = compose_role_prompt_section(worker_role="review", tier="t1", cr_round=1)
        self.assertIn("依赖可构建性", cr_t1)
        self.assertLess(len(cr_t0), len(cr_t1) * 0.65)

        # Triad stem normalization across role prefixes & suffixes
        self.assertEqual(normalize_triad_stem("arch-auth-flow"), "auth-flow")
        self.assertEqual(normalize_triad_stem("coding-auth-flow"), "auth-flow")
        self.assertEqual(normalize_triad_stem("cr1-auth-flow"), "auth-flow")
        self.assertEqual(normalize_triad_stem("auth-flow-cr2"), "auth-flow")

    def test_verification_git_sha_presets_and_failure_summary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _git(tmp, "init", "-q")
            py_file = os.path.join(tmp, "app.py")
            with open(py_file, "w", encoding="utf-8") as fh:
                fh.write("x = 1\n")
            _git(tmp, "add", "app.py")
            _git(tmp, "commit", "-q", "-m", "init")

            snap_clean = capture_git_check_snapshot(tmp)
            self.assertTrue(snap_clean.is_git_repo)
            self.assertEqual(len(snap_clean.commit_sha), 40)
            self.assertTrue(snap_clean.worktree_clean)
            self.assertIn("@python-syntax-hygiene", detect_default_check_presets(tmp))

            # Introduce real syntax error -> @python-syntax-hygiene fails!
            with open(py_file, "w", encoding="utf-8") as fh:
                fh.write("def broken(:\n")
            bad = run_python_syntax_hygiene(tmp)
            self.assertFalse(bad.passed)
            self.assertIn("app.py", bad.output_tail)

            # Fix syntax -> suite passes & captures 40-char SHA evidence
            with open(py_file, "w", encoding="utf-8") as fh:
                fh.write("def ok():\n    return 42\n")
            _git(tmp, "add", "app.py")
            _git(tmp, "commit", "-q", "-m", "fix")
            ev = run_verification_suite(["python3 -B -c 'import app; assert app.ok() == 42'"], tmp, auto_presets=True)
            self.assertTrue(ev.all_passed)
            self.assertTrue(ev.worktree_clean)
            self.assertTrue(ev.head_stable)
            self.assertEqual(len(ev.commit_sha), 40)
            ev_txt = format_required_checks_evidence(ev)
            self.assertIn(f"HEAD={ev.commit_sha}", ev_txt)
            self.assertIn("worktree_clean=true", ev_txt)

            # Java diff hygiene: ignores comments, catches real System.out.println & wildcard import
            java_file = os.path.join(tmp, "Demo.java")
            with open(java_file, "w", encoding="utf-8") as fh:
                fh.write("public class Demo {}\n")
            _git(tmp, "add", "Demo.java")
            _git(tmp, "commit", "-q", "-m", "add java")
            with open(java_file, "w", encoding="utf-8") as fh:
                fh.write(
                    "import java.util.*;\n"
                    "public class Demo {\n"
                    "  // System.out.println(\"comment ignored\");\n"
                    "  void f() { System.out.println(\"bad\"); }\n"
                    "}\n"
                )
            jres = run_java_diff_hygiene(tmp)
            self.assertFalse(jres.passed)
            self.assertIn("wildcard import", jres.output_tail)
            self.assertIn("System.out/err", jres.output_tail)
            self.assertNotIn("comment ignored", jres.output_tail)

        # Precise failure summary extraction from noisy log
        noisy = "\n".join([f"INFO building step {i}" for i in range(120)])
        noisy += "\nTraceback (most recent call last):\n  File 'a.py', line 9\nAssertionError: 1 != 2\n"
        noisy += "\n".join([f"INFO teardown {i}" for i in range(50)])
        noisy += "\nFAILED (failures=1)\n"
        summary = extract_failure_summary(noisy, max_lines=15, max_chars=800)
        self.assertIn("AssertionError: 1 != 2", summary)
        self.assertIn("FAILED (failures=1)", summary)
        self.assertNotIn("INFO building step 5", summary)


class TestWave2SessionGuardSleepGateAndGC(unittest.TestCase):
    def test_jsonl_snapshot_rollback_and_compact_boundary_watermark(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "sess.jsonl")
            line1 = json.dumps({"type": "assistant", "message": {"usage": {"input_tokens": 180000, "cache_read_input_tokens": 5000}}}) + "\n"
            with open(p, "w", encoding="utf-8") as fh:
                fh.write(line1)

            snap = snapshot_session_jsonl(p)
            self.assertTrue(snap.existed)
            self.assertEqual(snap.size_bytes, len(line1.encode("utf-8")))

            # Simulate 0-progress failed turn appending garbage
            with open(p, "a", encoding="utf-8") as fh:
                fh.write('{"type":"error","detail":"429"}\n')
            ok, reason = rollback_zero_progress_jsonl(snap)
            self.assertTrue(ok, reason)
            self.assertEqual(os.path.getsize(p), snap.size_bytes)

            # Fail-Safe check: if file lacks trailing newline, rollback refuses
            p2 = os.path.join(tmp, "nonl.jsonl")
            with open(p2, "wb") as fh:
                fh.write(b'{"partial":true}')
            snap2 = snapshot_session_jsonl(p2)
            with open(p2, "ab") as fh:
                fh.write(b"extra")
            ok2, reason2 = rollback_zero_progress_jsonl(snap2)
            self.assertFalse(ok2)
            self.assertEqual(reason2, "missing_newline_boundary")

            # compact_boundary accurate watermark stops reverse scan before old 185K usage!
            with open(p, "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"type": "system", "subtype": "compact_boundary", "compactMetadata": {"postTokens": 22000}}) + "\n")
            self.assertEqual(read_accurate_jsonl_ctx_tokens(p), 22000)

            # Adapter & waterline extract_usage_from_event honor compact_boundary
            ev_raw = {"type": "system", "subtype": "compact_boundary", "compactMetadata": {"postTokens": 19500}}
            self.assertEqual(extract_compact_boundary_post_tokens(ev_raw), 19500)
            usage = extract_usage_from_event(ev_raw)
            self.assertIsNotNone(usage)
            self.assertEqual(usage.ctx_tokens, 19500)

            parsed = ClaudeCodeAdapter().parse_stream_line(
                json.dumps(ev_raw), seat_id="chief", seat_name="Chief", task_id="t1"
            )
            self.assertEqual(len(parsed), 1)
            self.assertTrue(parsed[0].detail.get("compact_boundary"))
            self.assertEqual(parsed[0].detail.get("post_tokens"), 19500)

    def test_darkwake_sleep_gate_and_gateway_hardening(self) -> None:
        clock = {"wall": 1000.0, "awake": 100.0}
        det = SleepJumpDetector(
            threshold_sec=15.0,
            wall_clock=lambda: clock["wall"],
            awake_clock=lambda: clock["awake"],
        )
        clock["wall"] += 5.0
        clock["awake"] += 5.0
        self.assertEqual(det.check_jump(), 0.0)

        # Simulate 60s laptop sleep (wall advances 60s, awake clock paused!)
        clock["wall"] += 60.0
        self.assertGreaterEqual(det.check_jump(), 59.0)

        tracker = DarkWakeGateTracker(
            threshold_sec=15.0,
            required_ok=3,
            probe_interval_sec=0.01,
            wall_clock=lambda: clock["wall"],
            awake_clock=lambda: clock["awake"],
            clamshell_fn=lambda: False,
        )
        clock["wall"] += 30.0
        self.assertTrue(tracker.observe())
        self.assertTrue(tracker.is_gated)
        self.assertTrue(tracker.recently_woke(window_sec=45.0))

        # Requires 3 consecutive OK probes (fail resets streak)
        seq = iter([True, False, True, True, True])
        self.assertTrue(tracker.wait_until_network_ready(lambda: next(seq), max_wait_sec=2.0))
        self.assertFalse(tracker.is_gated)

        # GatewayManager: single-model 404 isolation, 403 long cooldown, progressive backoff, wake suppression
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(tmp, "data"),
                    "workspace_root": tmp,
                    "gateways": {
                        "pool": [
                            {"id": "primary", "label": "P", "model": "claude-sonnet-4-5", "base_url": "https://p.example.com", "api_key": "k1", "protocols": ["messages"]},
                            {"id": "backup", "label": "B", "model": "claude-sonnet-4-5", "base_url": "https://b.example.com", "api_key": "k2", "protocols": ["messages"]},
                        ]
                    },
                },
            )
            gm = GatewayManager(load_config(cfg_path))
            is404, _ = is_model_not_found_error({"is_error": True, "result": "HTTP 404 not_found_error: model foo not found"})
            self.assertTrue(is404)
            gm.report_model_not_found("primary", "foo")
            self.assertTrue(gm.is_model_cooled_down("primary", "foo"))
            self.assertFalse(gm.is_cooling_down("primary"))  # Gateway itself NOT poisoned!

            # 403 long cooldown >= 1800s
            cd403 = compute_smart_cooldown_until(1000.0, 600, "HTTP 403 forbidden")
            self.assertGreaterEqual(cd403 - 1000.0, FORBIDDEN_COOLDOWN_SEC)

            # Progressive backoff
            self.assertEqual([gm.next_all_down_backoff_sec() for _ in range(5)], [15, 30, 60, 120, 300])
            self.assertEqual(gm.next_all_down_backoff_sec(reset=True), 0)

            # Suppress false cooldown on transient net error right after sleep wake
            gm.sleep_gate = tracker
            slot, _, switched = gm.record_failure("primary", "ECONNREFUSED upstream", provider="claude-code")
            self.assertFalse(switched)
            self.assertEqual(slot, "primary")

    def test_prod_guard_i12_worktree_gc_artifact_gc_and_log_rotation(self) -> None:
        self.assertTrue(is_test_runtime())
        # Invariant I-12: real ~/.fulcrum MUST be blocked in tests unless dry_run=True
        with self.assertRaises(RuntimeError):
            guard_prod_data_dir(os.path.expanduser("~/.fulcrum/fulcrum.db"), dry_run=False)
        guard_prod_data_dir(os.path.expanduser("~/.fulcrum/fulcrum.db"), dry_run=True)

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            wt_root = os.path.join(tmp, "worktrees")
            repo = os.path.join(tmp, "repo")
            os.makedirs(wt_root, exist_ok=True)
            _git(tmp, "init", "-q", repo)
            with open(os.path.join(repo, "README.md"), "w", encoding="utf-8") as fh:
                fh.write("hello\n")
            _git(repo, "add", "README.md")
            _git(repo, "commit", "-q", "-m", "init")

            # Create 3 worktrees: active (protected), dirty (protected), merged-clean (removable!)
            wt_active = os.path.join(wt_root, "t-active", "repo")
            wt_dirty = os.path.join(wt_root, "t-dirty", "repo")
            wt_clean = os.path.join(wt_root, "t-clean", "repo")
            for wp, br in ((wt_active, "b-active"), (wt_dirty, "b-dirty"), (wt_clean, "b-clean")):
                os.makedirs(os.path.dirname(wp), exist_ok=True)
                _git(repo, "worktree", "add", "-q", "-b", br, wp)
            with open(os.path.join(wt_dirty, "dirty.txt"), "w", encoding="utf-8") as fh:
                fh.write("uncommitted")

            store = StateStore(os.path.join(data_dir, "fulcrum.db"))
            try:
                store.upsert_session(
                    SessionRecord(
                        task_id="t-active",
                        seat_id="A",
                        seat_name="A",
                        session_id="s1",
                        title="active",
                        status="running",
                        worktrees={"repo": {"worktree_path": wt_active, "branch": "b-active"}},
                    )
                )
                gc_res = gc_stale_worktrees(wt_root, store=store, max_age_hours=72.0, dry_run=False)
                self.assertEqual(gc_res["scanned"], 3)
                self.assertEqual([r["path"] for r in gc_res["removed"]], [wt_clean])
                self.assertTrue(os.path.isdir(wt_active))
                self.assertTrue(os.path.isdir(wt_dirty))
                self.assertFalse(os.path.exists(wt_clean))

                # Tiered artifact GC: removes old events.jsonl, preserves meta.json & active run
                old_run = os.path.join(data_dir, "runs", "wrk_old")
                os.makedirs(old_run, exist_ok=True)
                ev_fp = os.path.join(old_run, "events.jsonl")
                meta_fp = os.path.join(old_run, "meta.json")
                with open(ev_fp, "w", encoding="utf-8") as fh:
                    fh.write('{"k":1}\n')
                with open(meta_fp, "w", encoding="utf-8") as fh:
                    fh.write("{}")
                old_ts = time.time() - 5 * 86400
                os.utime(ev_fp, (old_ts, old_ts))

                art_res = gc_stale_artifacts(data_dir, store=store, stream_max_age_days=3.0, dry_run=False)
                self.assertEqual(art_res["removed_count"], 1)
                self.assertFalse(os.path.exists(ev_fp))
                self.assertTrue(os.path.isfile(meta_fp))
            finally:
                store.close()

            # Atomic log rotation
            log_fp = os.path.join(tmp, "daemon.log")
            with open(log_fp, "wb") as fh:
                fh.write(b"x" * 4096)
            self.assertTrue(rotate_log_file(log_fp, max_bytes=2048, keep_files=2))
            self.assertTrue(os.path.isfile(log_fp + ".1"))
            self.assertEqual(os.path.getsize(log_fp), 0)
            self.assertEqual(stat.S_IMODE(os.stat(log_fp).st_mode), 0o600)


class TestWave3RoutingHandoffWavesProjectionAndApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.proj_dir = os.path.join(self._tmp.name, "obsidian")
        self.cfg_path = os.path.join(self._tmp.name, "config.json")
        write_json_secure(
            self.cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
                "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
                "execution": {
                    "multi_identity_enabled": True,
                    "projection_dir": self.proj_dir,
                    "model_routing": {
                        "architect:t2": {"model": "claude-opus-4-6", "effort": "high"},
                        "coding:t0": {"model": "claude-sonnet-4-5", "effort": "low"},
                    },
                },
                "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0}},
            },
        )
        self.cfg = load_config(self.cfg_path)
        self.kernel = FulcrumKernel(self.cfg, runtime=FakeRuntime())
        self.web = WebCockpitAdapter(self.kernel, self.cfg.web_adapter)
        self.kernel.register_adapter(self.web)
        self.kernel.start()
        self.cfg.web_adapter["port"] = self.web.bound_port

    def tearDown(self) -> None:
        self.kernel.stop()
        self._tmp.cleanup()

    def test_role_tier_model_routing_triad_advisory_and_digest_dedup(self) -> None:
        self.assertEqual(
            resolve_model_routing(self.cfg.execution.model_routing, worker_role="architect", tier="t2"),
            {"model": "claude-opus-4-6", "effort": "high"},
        )
        _, spec_arch = self.kernel.resolve_dynamic_target(worker_role="architect", tier="t2")
        self.assertEqual(spec_arch["model"], "claude-opus-4-6")
        self.assertEqual(spec_arch["effort"], "high")

        # Explicit model overrides routing cleanly
        _, spec_ov = self.kernel.resolve_dynamic_target(worker_role="architect", tier="t2", model="custom-m")
        self.assertEqual(spec_ov["model"], "custom-m")

        # Triad advisory logs non-blocking L1 trace when T2 coding skips architect
        res = self.kernel.dispatch_dynamic(
            task_id="coding-billing-v2",
            title="Implement billing",
            prompt="edit billing",
            worker_role="coding",
            tier="t2",
            callback_chief=False,
        )
        self.assertTrue(res["ok"])
        audits = self.kernel.decisions.list_audits(limit=20)
        self.assertTrue(any("triad_advisory" in a.title for a in audits))

        # Live digest SHA-1 dedup: turn 0 full, turn 1 unchanged, turn 2 full after wave added!
        d0 = self.kernel._format_chief_live_digest(session_id="s-dedup", turn_count=0)
        d1 = self.kernel._format_chief_live_digest(session_id="s-dedup", turn_count=1)
        self.assertIn("no goals or pending decisions", d0)
        self.assertIn("unchanged", d1)

        self.kernel.store.upsert_project_wave(
            project_id="fulcrum", wave_id="w1", repo="core", title="Resilience", status="in_progress"
        )
        d2 = self.kernel._format_chief_live_digest(session_id="s-dedup", turn_count=2)
        self.assertIn("fulcrum/w1", d2)

    def test_dual_layer_handoff_waves_events_and_api(self) -> None:
        self.kernel.store.upsert_project_wave(
            project_id="proj-a", wave_id="wave-1", repo="api", title="Auth rollout", status="in_progress", branch="feat/auth"
        )
        self.kernel.decisions.ask_l2(
            title="Release Gate", question="Ship wave-1?", recommend="Yes", alternatives="Wait"
        )
        self.kernel.store.append_team_event("Deployed wave-1 preview", slot="wrk_1", task_id="t1")

        # Dual-layer handoff preserves Layer 1 machine truth & folds Layer 2 narrative by priority
        long_narrative = (
            "## Background Notes\n" + ("background filler " * 120)
            + "\n\n## Pending Blockers\n- Must confirm DB migration window\n"
        )
        folded = fold_handoff_memo_by_priority(long_narrative, max_chars=240)
        self.assertIn("Must confirm DB migration window", folded)

        dl_owner = build_dual_layer_handoff(
            self.kernel.store, self.cfg, narrative_memo=long_narrative, scope_key="owner:main", session_scope="owner"
        )
        self.assertIn("Layer 1", dl_owner)
        self.assertIn("proj-a/wave-1", dl_owner)
        self.assertIn("#1", dl_owner)

        # external_readonly MUST NOT receive Layer 1 owner machine truth
        dl_ext = build_dual_layer_handoff(
            self.kernel.store, self.cfg, narrative_memo="public note", scope_key="ext:1", session_scope="external_readonly"
        )
        self.assertNotIn("proj-a/wave-1", dl_ext)
        self.assertNotIn("Release Gate", dl_ext)

        # 0-Token /waves and /events commands work for owner & blocked for external_readonly
        r_w = self.kernel.handle_inbound(InboundMessage(source="web", channel_id="web:chief", text="/waves", is_owner=True))
        self.assertTrue(r_w["ok"])
        r_e = self.kernel.handle_inbound(InboundMessage(source="web", channel_id="web:chief", text="/events", is_owner=True))
        self.assertTrue(r_e["ok"])
        r_ext = self.kernel.handle_inbound(
            InboundMessage(source="web", channel_id="web:ext", text="/waves", is_owner=False, session_scope="external_readonly")
        )
        self.assertFalse(r_ext["ok"])
        self.assertEqual(r_ext["error"], "readonly_scope_forbidden")

        # HTTP APIs: /api/waves, /api/events/timeline, /api/activity
        base = f"http://127.0.0.1:{self.web.bound_port}"
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"{base}/api/waves", timeout=5) as resp:
            wdata = json.loads(resp.read().decode("utf-8"))
        self.assertEqual(len(wdata["waves"]), 1)
        with opener.open(f"{base}/api/events/timeline", timeout=5) as resp:
            edata = json.loads(resp.read().decode("utf-8"))
        self.assertTrue(any("wave-1 preview" in e["summary"] for e in edata["events"]))
        with opener.open(f"{base}/api/activity", timeout=5) as resp:
            act = json.loads(resp.read().decode("utf-8"))
        self.assertEqual(act["active_waves"], 1)
        self.assertEqual(act["pending_decisions"], 1)

        # CLI wiring: fulcrum gc --dry-run & fulcrum waves done
        parser = build_parser()
        with patch("fulcrum.cli.load_config", return_value=self.cfg), patch("builtins.print"):
            self.assertEqual(cmd_gc(parser.parse_args(["--config", self.cfg_path, "gc", "--dry-run", "--json"])), 0)
            self.assertEqual(cmd_waves(parser.parse_args(["--config", self.cfg_path, "waves", "done", "--project", "proj-a", "--wave", "wave-1"])), 0)
        self.assertEqual(self.kernel.store.list_project_waves(include_done=False), [])

    def test_workspace_projector_invariants_and_desensitized_activity(self) -> None:
        proj = WorkspaceProjector(self.proj_dir)
        self.assertEqual(normalize_projection_relpath("../escape.md"), "")
        self.assertEqual(normalize_projection_relpath("/abs.md"), "")
        self.assertEqual(normalize_projection_relpath("reports/2026/a.md"), "reports/2026/a.md")

        # Blocks PEM private key
        blk = proj.project_document("secret.md", "-----BEGIN RSA PRIVATE KEY-----\nabc")
        self.assertFalse(blk["ok"])
        self.assertEqual(blk["reason"], "sensitive_private_key_blocked")

        # Writes redacted content & skips identical SHA-256 on second write
        r1 = proj.project_document("dashboard/today.md", "token=sk-ant-1234567890abcdefghijklmnop")
        self.assertTrue(r1["ok"] and not r1["skipped"])
        with open(r1["path"], "r", encoding="utf-8") as fh:
            body = fh.read()
        self.assertNotIn("sk-ant-1234567890", body)

        r2 = proj.project_document("dashboard/today.md", "token=sk-ant-1234567890abcdefghijklmnop")
        self.assertTrue(r2["ok"] and r2["skipped"])
        self.assertEqual(r2["reason"], "unchanged_sha256")

        # UTF-8 byte-safe truncation never corrupts multi-byte CJK
        cjk = "中文测试" * 400
        cut, was_cut = truncate_utf8_bytes(cjk, max_bytes=256)
        self.assertTrue(was_cut)
        self.assertLessEqual(len(cut.encode("utf-8")), 256)

        # Desensitized activity summary never leaks external peer info
        act = collect_pool_activity_summary(
            leaders=[
                {"leader_key": "owner:main", "scope": "owner", "active_turns": 1},
                {"leader_key": "ext:feishu:g1:secret_peer_bob", "scope": "external_readonly", "active_turns": 1},
            ],
            active_workers=[
                {"instance_id": "wrk_owner_1", "session_scope": "owner", "exec_mode": "write"},
                {"instance_id": "wrk_ext_secret", "session_scope": "external_readonly", "exec_mode": "read"},
            ],
        )
        blob = json.dumps(act)
        self.assertNotIn("secret_peer_bob", blob)
        self.assertNotIn("wrk_ext_secret", blob)
        self.assertEqual(act["external_running_leaders"], 1)
        self.assertEqual(act["external_active_workers"], 1)
        self.assertEqual(act["owner_active_write_workers"], 1)


if __name__ == "__main__":
    unittest.main()
