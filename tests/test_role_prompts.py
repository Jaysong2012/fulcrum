"""Tests for role-based layered Worker Prompt routing, Tier governance, CR circuit-breaker & security boundaries."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.role_prompts import (
    DOMAIN_MICRO_CHECKLISTS,
    TIER_DEFAULTS,
    compose_role_prompt_section,
    format_cr_verdict_callback_guidance,
    normalize_domains,
    normalize_tier,
    normalize_worker_role,
    parse_cr_verdict,
    render_worker_system_prompt,
    resolve_effective_execution,
    resolve_max_cr_rounds,
)
from fulcrum.core.store import StateStore
from fulcrum.core.types import DispatchSpec, SessionRecord

MOCK_ROLE_CLI = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
line = sys.stdin.readline().strip()
prompt = str((json.loads(line).get("message") or {}).get("content") or "") if line else ""

sys_prompt = ""
if "--append-system-prompt" in args:
    idx = args.index("--append-system-prompt")
    if idx + 1 < len(args):
        sys_prompt = args[idx + 1]

log_path = os.environ.get("MOCK_ROLE_LOG", "")
if log_path:
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"prompt": prompt, "system_prompt": sys_prompt, "args": args}, ensure_ascii=False) + "\\n")

if "EMIT_LGTM_NITS" in prompt:
    reply = "### 最终裁决：LGTM_WITH_NITS（阻塞项 0 / 非阻塞 Nit 2 / Pre-existing 0）\\n\\n仅含轻微命名建议，不阻塞合入。"
elif "EMIT_REQUEST_CHANGES" in prompt:
    reply = "### 最终裁决：REQUEST_CHANGES（阻塞项 1 / 非阻塞 Nit 0）\\n\\n[P0 | deadlock] core.py:12 锁序反转。"
else:
    reply = "ok-completed"

print(json.dumps({"type": "result", "is_error": False, "session_id": f"sess-{os.getpid()}", "result": reply}), flush=True)
"""


def _wait_until(pred, timeout=8.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return bool(pred())


class RolePromptsUnitTest(unittest.TestCase):
    def test_backward_compatible_empty_role_returns_base_only(self):
        base = "BASE_PROMPT_ONLY"
        self.assertEqual(compose_role_prompt_section(), "")
        self.assertEqual(render_worker_system_prompt(base), base)

    def test_readonly_research_and_normal_read_have_zero_coding_or_cr_noise(self):
        for role, mode in (("research", ""), ("research", "read"), ("normal", "read")):
            rendered = render_worker_system_prompt("BASE", worker_role=role, exec_mode=mode)
            self.assertIn("只读调研与证据核查约定", rendered)
            self.assertNotIn("编码工程标准", rendered)
            self.assertNotIn("独立对抗式 Code Review 标准", rendered)

    def test_coding_role_and_normal_write_inject_full_coding_standard(self):
        for kwargs in (
            {"worker_role": "coding", "tier": "t0"},
            {"worker_role": "normal", "exec_mode": "write", "tier": "t1"},
            {"worker_role": "normal", "exec_mode": "auto", "has_repo": True, "tier": "t2"},
        ):
            rendered = render_worker_system_prompt("BASE", **kwargs)
            self.assertIn("编码工程标准", rendered)
            self.assertIn("反熵增与最小变更契约", rendered)
            self.assertIn("严禁双轨特判", rendered)
            self.assertIn("Stop Rule", rendered)
            self.assertIn("交付前语义 Self-Diff 自检", rendered)
            self.assertIn("交付报告必填结构", rendered)
            self.assertNotIn("独立对抗式 Code Review 标准", rendered)

    def test_tier_rules_t0_t1_t2_coding_and_cr(self):
        t0_code = compose_role_prompt_section(worker_role="coding", tier="t0")
        t1_code = compose_role_prompt_section(worker_role="coding", tier="t1")
        t2_code = compose_role_prompt_section(worker_role="coding", tier="t2")
        self.assertIn("<= 150 行", t0_code)
        self.assertIn("DDL", t0_code)
        self.assertIn("<= 400 行", t1_code)
        self.assertIn("<= 1 页极简方案", t2_code)
        self.assertIn("故障注入单测", t2_code)

        t0_cr = compose_role_prompt_section(worker_role="review", tier="t0", cr_round=1)
        t1_cr = compose_role_prompt_section(worker_role="cr", tier="t1", cr_round=1)
        t2_cr = compose_role_prompt_section(worker_role="review", tier="t2", cr_round=1)
        self.assertIn("第 1/2 轮", t0_cr)
        self.assertIn("<= 3 条", t0_cr)
        self.assertIn("第 1/2 轮", t1_cr)
        self.assertIn("<= 5 条", t1_cr)
        self.assertIn("第 1/3 轮", t2_cr)

    def test_cr_prompt_anti_noise_five_cuts_and_convergence(self):
        sec = compose_role_prompt_section(
            worker_role="review",
            tier="t2",
            cr_round=2,
            base_ref="origin/main",
            prior_review_summary="P0: AB-BA lock inversion in orchestrator.py:1120",
        )
        self.assertIn("第 2/3 轮", sec)
        self.assertIn("origin/main", sec)
        self.assertIn("上轮阻塞项摘要（第 1 轮）", sec)
        self.assertIn("AB-BA lock inversion", sec)
        self.assertIn("第 0 刀", sec)
        self.assertIn("仅以下 3 种客观事实允许标 `P1`「过度工程化」", sec)
        self.assertIn("实锤验证器", sec)
        self.assertIn("git rev-parse HEAD", sec)
        self.assertIn("git status --porcelain", sec)
        self.assertIn("LGTM_WITH_NITS", sec)

    def test_audit_role_prompt(self):
        sec = compose_role_prompt_section(worker_role="audit")
        self.assertIn("独立只读审计约定", sec)
        self.assertNotIn("编码工程标准", sec)

    def test_domain_micro_checklists_and_aliases(self):
        doms = normalize_domains(["python", "db-tx, security-auth", "java-concurrency", "go", "frontend", "python"], strict=True)
        self.assertEqual(doms, ["python", "database", "security", "java", "go", "frontend"])
        sec = compose_role_prompt_section(worker_role="coding", domains=doms)
        for key in DOMAIN_MICRO_CHECKLISTS:
            self.assertIn(f"[Domain: {key}]", sec)
        with self.assertRaises(ValueError):
            normalize_domains(["unknown-domain"], strict=True)

    def test_custom_prompts_config_append_replace_custom_role_and_domain(self):
        custom_cfg = {
            "roles": {
                "coding": "### 团队追加约束\n所有公开函数必须带类型注解。",
                "review": {"mode": "replace", "content": "## Custom Reviewer {tier} R{cr_round}/{max_cr_rounds}"},
                "release_guard": {"content": "## Release Guard ({tier})", "requires_write": True},
            },
            "domains": {
                "rust": "### [Domain: rust] Rust 安全与生命周期微清单\n- 严禁未经审查的 `unsafe` 块。",
            },
            "tiers": {
                "t1": {"max_cr_rounds": 4, "nit_cap": 2},
            },
        }
        # Built-in coding with string defaults to append
        c_sec = compose_role_prompt_section(worker_role="coding", domains=["rust"], prompts_config=custom_cfg)
        self.assertIn("编码工程标准", c_sec)
        self.assertIn("团队追加约束", c_sec)
        self.assertIn("[Domain: rust]", c_sec)

        # Built-in review with mode=replace overrides template & picks up tier override
        r_sec = compose_role_prompt_section(worker_role="review", tier="t1", cr_round=2, prompts_config=custom_cfg)
        self.assertEqual(r_sec, "## Custom Reviewer T1 R2/4")
        self.assertEqual(resolve_max_cr_rounds("t1", prompts_config=custom_cfg), 4)

        # Custom role works for owner and is blocked for external_readonly due to requires_write=True
        rg_sec = compose_role_prompt_section(worker_role="release_guard", tier="t2", prompts_config=custom_cfg)
        self.assertIn("Release Guard (T2)", rg_sec)
        ext_plan = resolve_effective_execution(
            worker_role="release_guard",
            session_scope="external_readonly",
            prompts_config=custom_cfg,
            strict=True,
        )
        self.assertTrue(ext_plan["blocked"])
        self.assertEqual(ext_plan["error"], "readonly_scope_cannot_write")

    def test_role_exec_mode_conflict_and_validation(self):
        with self.assertRaises(ValueError):
            resolve_effective_execution(worker_role="review", exec_mode="write", strict=True)
        with self.assertRaises(ValueError):
            resolve_effective_execution(worker_role="coding", exec_mode="read", strict=True)
        with self.assertRaises(ValueError):
            resolve_effective_execution(worker_role="nonexistent", strict=True)
        with self.assertRaises(ValueError):
            resolve_effective_execution(tier="t9", strict=True)
        with self.assertRaises(ValueError):
            resolve_effective_execution(cr_round=0, strict=True)
        with self.assertRaises(ValueError):
            resolve_effective_execution(cr_round=True, strict=True)
        self.assertEqual(normalize_worker_role("cr"), "review")
        self.assertEqual(normalize_tier("T2"), "t2")
        self.assertEqual(TIER_DEFAULTS["t0"]["max_cr_rounds"], 2)

    def test_parse_cr_verdict_and_callback_guidance(self):
        # Explicit heading with emoji & counts; prose mentions REQUEST_CHANGES as rule text (must NOT false match!)
        report = (
            "审查说明：若存在 P0 则裁决 REQUEST_CHANGES。\n\n"
            "### 最终裁决：✅ `LGTM_WITH_NITS`（阻塞项 0 / 非阻塞 Nit 2 / Pre-existing 1）\n"
            "其他备注：无阻塞。"
        )
        parsed = parse_cr_verdict(report)
        self.assertEqual(parsed["verdict"], "LGTM_WITH_NITS")
        self.assertEqual(parsed["blocking_count"], 0)
        self.assertEqual(parsed["nit_count"], 2)
        self.assertEqual(parsed["pre_existing_count"], 1)

        g_nits = format_cr_verdict_callback_guidance(parsed, tier="t1", cr_round=1, max_cr_rounds=2)
        self.assertIn("LGTM_WITH_NITS", g_nits)
        self.assertIn("严禁因 Nit 新开返工轮", g_nits)

        req_chg = parse_cr_verdict("**Verdict**: REQUEST-CHANGES\n阻塞项: 2, Nit: 1")
        self.assertEqual(req_chg["verdict"], "REQUEST_CHANGES")
        self.assertEqual(req_chg["blocking_count"], 2)
        g_next = format_cr_verdict_callback_guidance(req_chg, tier="t1", cr_round=1, max_cr_rounds=2)
        self.assertIn("第 2/2 轮复审", g_next)
        g_stop = format_cr_verdict_callback_guidance(req_chg, tier="t1", cr_round=2, max_cr_rounds=2)
        self.assertIn("触发分级止停熔断", g_stop)
        self.assertIn("DecisionCenter", g_stop)

        self.assertEqual(parse_cr_verdict("standalone\n\nLGTM\n")["verdict"], "LGTM")
        self.assertEqual(parse_cr_verdict("")["verdict"], "UNKNOWN")

    def test_open_source_sanitization_of_role_prompts_module(self):
        src = Path(__file__).resolve().parents[1] / "fulcrum" / "core" / "role_prompts.py"
        text = src.read_text(encoding="utf-8")
        # Ensure no personal filesystem paths or internal corporate domains/emails leak into generic templates.
        private_path_re = re.compile(r"/(?:Users|home)/[A-Za-z0-9._-]+|C:\\\\Users\\\\")
        self.assertEqual(private_path_re.findall(text), [])
        # Ensure all built-in domain checklists remain generic open-source engineering standards.
        self.assertEqual(set(DOMAIN_MICRO_CHECKLISTS.keys()), {"python", "java", "go", "frontend", "database", "security"})


class RolePromptsKernelIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.data_dir = self.root / "data"
        self.data_dir.mkdir()
        self.log_file = self.root / "mock_cli.jsonl"

        self.cli_bin = self.root / "claude"
        self.cli_bin.write_text(MOCK_ROLE_CLI, encoding="utf-8")
        self.cli_bin.chmod(self.cli_bin.stat().st_mode | stat.S_IXUSR)

        self.custom_role_file = self.ws / "custom_perf_role.md"
        self.custom_role_file.write_text("## Performance Audit Role\nMeasure p99 latency.", encoding="utf-8")

        self.cfg_path = self.root / "config.json"
        raw = {
            "node_name": "role-test-node",
            "data_dir": str(self.data_dir),
            "workspace_root": str(self.ws),
            "worktrees_root": str(self.root / "worktrees"),
            "runtime": {
                "provider": "claude-code",
                "claude_bin": str(self.cli_bin),
                "permission_mode": "full_auto",
                "extra_env": {"MOCK_ROLE_LOG": str(self.log_file)},
            },
            "agents": {
                "claude": {"enabled": True, "bin": str(self.cli_bin), "gateway_protocols": ["messages"]},
            },
            "execution": {
                "max_concurrent_workers": 4,
                "default_agent": "claude",
                "detached_workers": False,
                "multi_identity_enabled": True,
            },
            "profiles": {
                "reviewer": {
                    "agent": "claude",
                    "permission_mode": "read_only",
                    "worker_role": "review",
                    "tier": "t1",
                    "domains": ["python", "security"],
                },
            },
            "prompts": {
                "roles": {
                    "perf_file": {"file": str(self.custom_role_file)},
                    "bad_secret_file": {"file": str(self.cfg_path)},
                    "secret_writer": {"content": "Write secret ops", "requires_write": True},
                },
                "domains": {
                    "custom_dom": "### [Domain: custom_dom] Custom Domain Check",
                },
            },
            "fleet": {
                "chief": {"id": "chief", "name": "Chief", "role": "Coordinator"},
                "workers": [],
            },
            "gateways": {
                "pool": [
                    {
                        "id": "primary",
                        "label": "Primary",
                        "protocols": ["messages"],
                        "model": "claude-sonnet-4-5",
                        "base_url": "https://api.anthropic.com",
                        "api_key": "sk-test-dummy-key",
                        "enabled": True,
                    }
                ]
            },
            "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0}},
        }
        write_json_secure(str(self.cfg_path), raw, overwrite=True)
        self.cfg = load_config(str(self.cfg_path))
        self.kernel = FulcrumKernel(self.cfg)

    def tearDown(self):
        self.kernel.stop()
        self.tmp.cleanup()

    def _read_cli_calls(self):
        if not self.log_file.exists():
            return []
        return [json.loads(ln) for ln in self.log_file.read_text(encoding="utf-8").splitlines() if ln.strip()]

    def test_dispatch_coding_injects_tier_and_domains_into_cli_system_prompt(self):
        res = self.kernel.dispatch_spec(
            DispatchSpec(
                title="Implement lock-safe pool",
                prompt="Implement the feature",
                worker_role="coding",
                tier="t2",
                domains=["python", "database", "custom_dom"],
                callback_chief=False,
            )
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["worker_role"], "coding")
        self.assertEqual(res["exec_mode"], "write")
        self.assertEqual(res["tier"], "t2")
        self.assertEqual(res["domains"], ["python", "database", "custom_dom"])
        self.assertTrue(_wait_until(lambda: len(self._read_cli_calls()) >= 1))

        calls = self._read_cli_calls()
        sp = calls[-1]["system_prompt"]
        self.assertIn("编码工程标准（当前任务分级：T2）", sp)
        self.assertIn("<= 1 页极简方案", sp)
        self.assertIn("Stop Rule", sp)
        self.assertIn("[Domain: python]", sp)
        self.assertIn("[Domain: database]", sp)
        self.assertIn("[Domain: custom_dom]", sp)

        # Persisted in StateStore
        rec = self.kernel.store.get_session(res["task_id"])
        self.assertIsNotNone(rec)
        self.assertEqual(rec.worker_role, "coding")
        self.assertEqual(rec.tier, "t2")
        self.assertEqual(rec.domains, ["python", "database", "custom_dom"])

    def test_dispatch_review_verdict_parsing_profile_inheritance_and_chief_callback(self):
        res = self.kernel.dispatch_dynamic(
            title="Review PR #42",
            prompt="EMIT_LGTM_NITS please review",
            profile="reviewer",
            cr_round=2,
            base_ref="origin/master",
            prior_review_summary="P1: missing timeout on subprocess call",
            callback_chief=True,
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["worker_role"], "review")
        self.assertEqual(res["exec_mode"], "read")
        self.assertEqual(res["tier"], "t1")
        self.assertEqual(res["cr_round"], 2)
        self.assertEqual(res["max_cr_rounds"], 2)
        self.assertEqual(res["domains"], ["python", "security"])

        # Wait for both the CR worker and the Chief callback turn
        self.assertTrue(
            _wait_until(
                lambda: (self.kernel.store.get_session(res["task_id"]).cr_verdict == "LGTM_WITH_NITS")
                and len(self._read_cli_calls()) >= 2
            )
        )
        calls = self._read_cli_calls()
        cr_call = calls[0]
        self.assertIn("独立对抗式 Code Review 标准（当前分级：T1 · 第 2/2 轮）", cr_call["system_prompt"])
        self.assertIn("origin/master", cr_call["system_prompt"])
        self.assertIn("missing timeout on subprocess call", cr_call["system_prompt"])
        self.assertIn("[Domain: python]", cr_call["system_prompt"])
        self.assertIn("[Domain: security]", cr_call["system_prompt"])

        # Chief callback includes structured CR verdict stop-rule guidance
        cb_call = calls[1]
        self.assertIn("LGTM_WITH_NITS", cb_call["prompt"])
        self.assertIn("严禁因 Nit 新开返工轮", cb_call["prompt"])

    def test_cr_round_ceiling_circuit_breaker_creates_l2_decision_without_spawning_worker(self):
        before_sessions = len(self.kernel.store.list_sessions(limit=100))
        res = self.kernel.dispatch_dynamic(
            title="Excessive CR round",
            prompt="Review again",
            worker_role="cr",
            tier="t1",
            cr_round=3,  # T1 default max_cr_rounds = 2
            callback_chief=False,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["error"], "cr_round_limit_reached")
        self.assertEqual(res["worker_role"], "review")
        self.assertEqual(res["tier"], "t1")
        self.assertEqual(res["cr_round"], 3)
        self.assertEqual(res["max_cr_rounds"], 2)
        self.assertTrue(res["decision_id"])
        self.assertGreater(res["short_no"], 0)
        self.assertIn("硬熔断", res["hint"])

        # Must NOT spawn worker or create session
        self.assertEqual(len(self.kernel.store.list_sessions(limit=100)), before_sessions)
        self.assertEqual(self._read_cli_calls(), [])

        # L2 DecisionCard is persisted in DecisionCenter
        dec = self.kernel.store.get_decision(res["decision_id"])
        self.assertIsNotNone(dec)
        self.assertEqual(dec.status, "pending")
        self.assertEqual(dec.scope, "task")
        self.assertIn("CR 轮次超限熔断", dec.title)

        # T2 allows cr_round=3, blocks cr_round=4
        res_t2_block = self.kernel.dispatch_dynamic(
            title="T2 excessive CR",
            prompt="Review round 4",
            worker_role="review",
            tier="t2",
            cr_round=4,
            callback_chief=False,
        )
        self.assertFalse(res_t2_block["ok"])
        self.assertEqual(res_t2_block["error"], "cr_round_limit_reached")
        self.assertEqual(res_t2_block["max_cr_rounds"], 3)

    def test_external_readonly_cannot_elevate_to_coding_or_write_role(self):
        for kwargs in (
            {"worker_role": "coding"},
            {"worker_role": "normal", "exec_mode": "write"},
            {"exec_mode": "write"},
            {"worker_role": "secret_writer"},
        ):
            res = self.kernel.dispatch_dynamic(
                title="External write attempt",
                prompt="Mutate repo",
                session_scope="external_readonly",
                callback_chief=False,
                **kwargs,
            )
            self.assertFalse(res["ok"], f"Expected rejection for {kwargs}")
            self.assertEqual(res["error"], "readonly_scope_cannot_write")
        self.assertEqual(self._read_cli_calls(), [])

        # Read-only research/review IS allowed under external_readonly, locked to read_only
        ok_res = self.kernel.dispatch_dynamic(
            title="External read research",
            prompt="Inspect public docs",
            session_scope="external_readonly",
            worker_role="research",
            callback_chief=False,
        )
        self.assertTrue(ok_res["ok"])
        self.assertEqual(ok_res["worker_role"], "research")
        self.assertEqual(ok_res["exec_mode"], "read")
        self.assertTrue(_wait_until(lambda: len(self._read_cli_calls()) >= 1))
        sp = self._read_cli_calls()[-1]["system_prompt"]
        self.assertIn("[SessionScope: external_readonly]", sp)
        self.assertIn("只读调研与证据核查约定", sp)
        self.assertNotIn("编码工程标准", sp)

    def test_custom_role_file_loading_and_protected_file_blocking(self):
        seat = self.kernel.resolve_dynamic_target(worker_role="perf_file")[0]
        sp = self.kernel.build_system_prompt(seat, "t-perf", worker_role="perf_file")
        self.assertIn("Performance Audit Role", sp)

        # Protected config.json MUST NOT be readable via custom role file
        bad_seat = self.kernel.resolve_dynamic_target(worker_role="bad_secret_file")[0]
        with self.assertRaises(ValueError):
            self.kernel.build_system_prompt(bad_seat, "t-bad", worker_role="bad_secret_file")

    def test_web_api_dispatch_passes_role_tier_domains_and_circuit_breaker(self):
        web = WebCockpitAdapter(self.kernel, {"host": "127.0.0.1", "port": 0, "auth_token": ""})
        web.start(self.kernel.handle_inbound)
        try:
            port = web._httpd.server_address[1]
            url = f"http://127.0.0.1:{port}/api/dispatch"

            def _post(body):
                req = urllib.request.Request(
                    url,
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))
                except urllib.error.HTTPError as err:
                    return err.code, json.loads(err.read().decode("utf-8"))

            st, data = _post(
                {
                    "title": "API Coding Task",
                    "prompt": "Write clean code",
                    "worker_role": "coding",
                    "tier": "t0",
                    "domains": "python,security",
                    "callback_chief": False,
                }
            )
            self.assertEqual(st, 200)
            self.assertTrue(data["ok"])
            self.assertEqual(data["worker_role"], "coding")
            self.assertEqual(data["tier"], "t0")
            self.assertEqual(data["domains"], ["python", "security"])

            # CR round limit over HTTP
            st2, data2 = _post(
                {
                    "title": "API CR Limit",
                    "prompt": "Review round 3",
                    "role": "cr",
                    "tier": "t0",
                    "cr_round": 3,
                    "callback_chief": False,
                }
            )
            self.assertEqual(st2, 200)
            self.assertFalse(data2["ok"])
            self.assertEqual(data2["error"], "cr_round_limit_reached")
            self.assertTrue(data2["decision_id"])

            # Invalid role returns 400
            st3, _ = _post(
                {
                    "title": "Bad Role",
                    "prompt": "test",
                    "worker_role": "unknown_role_xyz",
                }
            )
            self.assertEqual(st3, 400)
        finally:
            web.stop()

    def test_legacy_sqlite_migration_adds_role_columns_idempotently(self):
        legacy_db = self.root / "legacy.db"
        conn = sqlite3.connect(str(legacy_db))
        conn.execute(
            """
            CREATE TABLE sessions (
                task_id TEXT PRIMARY KEY,
                seat_id TEXT NOT NULL,
                seat_name TEXT NOT NULL,
                session_id TEXT NOT NULL,
                title TEXT NOT NULL,
                source_adapter TEXT NOT NULL DEFAULT 'web',
                channel_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'idle',
                conversational INTEGER NOT NULL DEFAULT 1,
                callback_chief INTEGER NOT NULL DEFAULT 0,
                initialized INTEGER NOT NULL DEFAULT 0,
                sticky_closed INTEGER NOT NULL DEFAULT 0,
                turn_count INTEGER NOT NULL DEFAULT 0,
                worktrees_json TEXT NOT NULL DEFAULT '{}',
                last_step TEXT NOT NULL DEFAULT '',
                last_result_preview TEXT NOT NULL DEFAULT '',
                gateway_slot TEXT NOT NULL DEFAULT 'primary',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.commit()
        conn.close()

        store = StateStore(str(legacy_db))
        try:
            rec = SessionRecord(
                task_id="mig-role-1",
                seat_id="claude",
                seat_name="Worker (claude)",
                session_id="s-1",
                title="Migrated Review",
                worker_role="review",
                exec_mode="read",
                tier="t2",
                cr_round=2,
                max_cr_rounds=3,
                domains=["python", "database"],
                cr_verdict="LGTM",
            )
            store.upsert_session(rec)
            loaded = store.get_session("mig-role-1")
            self.assertIsNotNone(loaded)
            self.assertEqual(loaded.worker_role, "review")
            self.assertEqual(loaded.exec_mode, "read")
            self.assertEqual(loaded.tier, "t2")
            self.assertEqual(loaded.cr_round, 2)
            self.assertEqual(loaded.max_cr_rounds, 3)
            self.assertEqual(loaded.domains, ["python", "database"])
            self.assertEqual(loaded.cr_verdict, "LGTM")
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
