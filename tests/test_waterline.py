"""Unit tests for 3-state ctx_tokens waterline, usage extraction, 0-token cold rollover, and HANDOFF_MEMO."""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.cli_adapters import ClaudeCodeAdapter, CodexAdapter, GeminiCliAdapter
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.store import StateStore
from fulcrum.core.types import InboundMessage, SessionRecord
from fulcrum.core.waterline import (
    HOT_COMPACT_PROMPT,
    HOT_ROLLOVER_PROMPT,
    TokenWaterlineConfig,
    build_handoff_scope_key,
    build_zero_token_handoff_memo,
    evaluate_waterline,
    extract_usage_from_event,
    extract_usage_from_events,
    handoff_memo_path,
    read_handoff_memo,
    write_handoff_memo,
)


class RecordingRuntime(BaseAgentRuntime):
    def __init__(self) -> None:
        self.calls = []
        self.reply_fn = None

    def submit(self, *, seat, session, prompt, system_prompt, work_dir, on_event, on_complete):
        self.calls.append(
            {
                "seat_id": seat.id,
                "task_id": session.task_id,
                "session_id": session.session_id,
                "prompt": prompt,
                "initialized": session.initialized,
            }
        )
        session.initialized = True
        session.turn_count += 1
        session.status = "done"
        reply = self.reply_fn(session, prompt) if callable(self.reply_fn) else f"reply:{session.task_id}"
        on_complete(session, reply, False)
        return "spawn"

    def stop_seat(self, seat_id: str) -> bool:
        return False

    def is_seat_busy(self, seat_id: str) -> bool:
        return False

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        pass


class TestTokenWaterlineAndHandoff(unittest.TestCase):
    def test_evaluate_waterline_three_state_boundaries(self):
        cfg = TokenWaterlineConfig()

        # 1. Hot & below soft thresholds -> noop
        d_noop = evaluate_waterline(
            ctx_tokens=80_000,
            turn_count=10,
            compact_count=0,
            session_size_mb=1.2,
            idle_sec=60,
            config=cfg,
        )
        self.assertEqual(d_noop.action, "noop")
        self.assertTrue(d_noop.cache_is_hot)

        # 2. Hot & >= 160k tokens (or >= 45 turns) with compact_count < 2 -> hot_compact
        d_compact_tok = evaluate_waterline(
            ctx_tokens=160_000,
            turn_count=12,
            compact_count=0,
            session_size_mb=2.0,
            idle_sec=120,
            config=cfg,
        )
        self.assertEqual(d_compact_tok.action, "hot_compact")
        self.assertTrue(d_compact_tok.cache_is_hot)

        d_compact_turn = evaluate_waterline(
            ctx_tokens=50_000,
            turn_count=45,
            compact_count=1,
            session_size_mb=2.0,
            idle_sec=270,  # Exact boundary of cache_hot_window_sec
            config=cfg,
        )
        self.assertEqual(d_compact_turn.action, "hot_compact")
        self.assertTrue(d_compact_turn.cache_is_hot)

        # 3. Exceeding max_hot_compacts (compact_count >= 2) escalates hot_compact -> hot_rollover
        d_escalate = evaluate_waterline(
            ctx_tokens=165_000,
            turn_count=20,
            compact_count=2,
            session_size_mb=3.0,
            idle_sec=100,
            config=cfg,
        )
        self.assertEqual(d_escalate.action, "hot_rollover")
        self.assertIn("max_hot_compacts", d_escalate.reason)

        # 4. Hot hard ceilings (tokens >= 260k | turns >= 80 | size >= 15MB) -> hot_rollover
        for kw in (
            dict(ctx_tokens=260_000, turn_count=10, session_size_mb=1.0),
            dict(ctx_tokens=50_000, turn_count=80, session_size_mb=1.0),
            dict(ctx_tokens=50_000, turn_count=10, session_size_mb=15.0),
        ):
            d_hard = evaluate_waterline(compact_count=0, idle_sec=30, config=cfg, **kw)
            self.assertEqual(d_hard.action, "hot_rollover")

        # 5. Cold cache (idle > 270s):
        # 5a. 45m idle (2700s) with < 140k tokens -> noop (no unnecessary rollover)
        d_cold_low = evaluate_waterline(
            ctx_tokens=100_000,
            turn_count=10,
            compact_count=0,
            session_size_mb=1.0,
            idle_sec=2700,
            config=cfg,
        )
        self.assertEqual(d_cold_low.action, "noop")
        self.assertFalse(d_cold_low.cache_is_hot)

        # 5b. 45m idle (2700s) with >= 140k tokens -> cold_zero_token_rollover
        d_cold_high = evaluate_waterline(
            ctx_tokens=140_000,
            turn_count=10,
            compact_count=0,
            session_size_mb=1.0,
            idle_sec=2700,
            config=cfg,
        )
        self.assertEqual(d_cold_high.action, "cold_zero_token_rollover")
        self.assertFalse(d_cold_high.cache_is_hot)

        # 5c. 4h overnight idle (14400s) -> cold_zero_token_rollover
        d_overnight = evaluate_waterline(
            ctx_tokens=12_000,
            turn_count=3,
            compact_count=0,
            session_size_mb=0.5,
            idle_sec=14400,
            config=cfg,
        )
        self.assertEqual(d_overnight.action, "cold_zero_token_rollover")
        self.assertIn("overnight_idle", d_overnight.reason)

        # 5d. Cold cache at hard ceiling (>= 260k) -> MUST choose cold_zero_token_rollover, never wake LLM!
        d_cold_hard = evaluate_waterline(
            ctx_tokens=280_000,
            turn_count=20,
            compact_count=0,
            session_size_mb=2.0,
            idle_sec=400,
            config=cfg,
        )
        self.assertEqual(d_cold_hard.action, "cold_zero_token_rollover")

    def test_usage_extraction_across_adapters_and_fallback_estimation(self):
        # Claude Code: input_tokens + cache_read_input_tokens + cache_creation_input_tokens
        claude = ClaudeCodeAdapter()
        claude_events = claude.parse_stream_line(
            '{"type":"result","is_error":false,"session_id":"c1","result":"done",'
            '"usage":{"input_tokens":1200,"cache_read_input_tokens":150000,"cache_creation_input_tokens":8800,"output_tokens":450}}'
        )
        claude_out = claude.extract_result(claude_events)
        self.assertEqual(claude_out.usage["ctx_tokens"], 160_000)
        self.assertFalse(claude_out.usage["estimated"])

        # Claude modelUsage fallback
        u_model = extract_usage_from_event(
            {
                "type": "result",
                "modelUsage": {
                    "claude-sonnet": {
                        "inputTokens": 2000,
                        "cacheReadInputTokens": 40000,
                        "cacheCreationInputTokens": 3000,
                        "outputTokens": 500,
                    }
                },
            }
        )
        self.assertIsNotNone(u_model)
        self.assertEqual(u_model.ctx_tokens, 45_000)

        # Codex: turn.completed usage
        codex = CodexAdapter()
        cx_events = codex.parse_stream_line('{"type":"item.completed","item":{"type":"agent_message","text":"ok"}}')
        cx_events += codex.parse_stream_line(
            '{"type":"turn.completed","usage":{"input_tokens":92000,"cached_input_tokens":70000,"output_tokens":600}}'
        )
        cx_out = codex.extract_result(cx_events)
        self.assertEqual(cx_out.usage["ctx_tokens"], 92_000)
        self.assertFalse(cx_out.usage["estimated"])

        # Gemini: result usageMetadata
        gemini = GeminiCliAdapter()
        gm_events = gemini.parse_stream_line('{"type":"message","role":"assistant","content":"hi"}')
        gm_events += gemini.parse_stream_line(
            '{"type":"result","status":"success","session_id":"g1","usageMetadata":{"promptTokenCount":34500,"candidatesTokenCount":210}}'
        )
        gm_out = gemini.extract_result(gm_events)
        self.assertEqual(gm_out.usage["ctx_tokens"], 34_500)
        self.assertFalse(gm_out.usage["estimated"])

        # Fallback character estimation when no usage payload is present
        est = extract_usage_from_events([], fallback_text="这是一段中文测试文本 with some English words", prior_ctx_tokens=100)
        self.assertTrue(est.estimated)
        self.assertGreater(est.ctx_tokens, 100)

    def test_sqlite_schema_idempotent_migration_adds_ctx_tokens_and_compact_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "legacy.db")
            # Seed a legacy sessions table without ctx_tokens or compact_count
            conn = sqlite3.connect(db_path)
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

            store = StateStore(db_path)
            self.addCleanup(store.close)
            rec = SessionRecord(
                task_id="t-waterline-1",
                seat_id="chief",
                seat_name="Assistant",
                session_id="s-1",
                title="Waterline Test",
                ctx_tokens=175_000,
                compact_count=2,
            )
            store.upsert_session(rec)
            loaded = store.get_session("t-waterline-1")
            self.assertIsNotNone(loaded)
            self.assertEqual(loaded.ctx_tokens, 175_000)
            self.assertEqual(loaded.compact_count, 2)

    def test_zero_token_cold_rollover_memo_redaction_0600_and_scoped_auto_injection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_path = root / "config.json"
            gw_secret = "custom-gw-secret-value-99887766"
            write_json_secure(
                str(cfg_path),
                {
                    "data_dir": str(root / "data"),
                    "workspace_root": str(root),
                    "gateways": {
                        "pool": [
                            {
                                "id": "primary",
                                "label": "Primary",
                                "model": "claude-sonnet-4-5",
                                "base_url": "https://api.anthropic.com",
                                "api_key": gw_secret,
                            }
                        ]
                    },
                },
            )
            rt = RecordingRuntime()
            kernel = FulcrumKernel(load_config(str(cfg_path)), runtime=rt)
            self.addCleanup(kernel.stop)

            # Seed conversation containing sensitive tokens, a completed goal, and a pending decision
            leaked_ant = "sk-ant-api03-secretvalue1234567890"
            kernel.store.append_message(
                message_id="m-in-1",
                direction="in",
                source="web",
                channel_id="web:chief",
                seat_id="chief",
                sender_name="Owner",
                text=f"Please deploy with key {leaked_ant} and {gw_secret}",
            )
            kernel.store.append_message(
                message_id="m-out-1",
                direction="out",
                source="web",
                channel_id="web:chief",
                seat_id="chief",
                sender_name="Assistant",
                text="Prepared release branch feat/v2",
            )
            g = kernel.goals.create("Ship Fulcrum v2 Phase 1", source="web", channel_id="web:chief")
            g["status"] = "completed"
            g["result"] = "Phase 1 merged"
            kernel.store.save_goal(g)
            kernel.decisions.ask_l2(
                title="Approve rollout",
                question="Enable detached workers by default?",
                recommend="Yes",
            )

            # Seed a cold high-token session (> 45m idle and >= 140k tokens)
            old_ts = time.time() - 3600.0
            old_rec = SessionRecord(
                task_id="chat-old-cold",
                seat_id="chief",
                seat_name="Assistant",
                session_id="sess-old-cold",
                title="Old Session",
                source_adapter="web",
                channel_id="web:chief",
                status="done",
                conversational=True,
                initialized=True,
                turn_count=12,
                ctx_tokens=155_000,
                created_at=old_ts - 600,
                updated_at=old_ts,
            )
            kernel.store.upsert_session(old_rec)

            # Send new owner message -> MUST trigger 0-Token cold rollover (only 1 runtime call for the new session!)
            kernel.handle_inbound(InboundMessage(source="web", channel_id="web:chief", text="Morning status?"))
            self.assertEqual(len(rt.calls), 1, "Cold rollover MUST NOT wake the old LLM session")
            self.assertNotEqual(rt.calls[0]["task_id"], "chat-old-cold")
            self.assertTrue(kernel.store.get_session("chat-old-cold").sticky_closed)

            # Verify HANDOFF_MEMO file permissions (0600), redaction, and <=1500 char density
            scope_key = build_handoff_scope_key("chief", "web", "web:chief")
            memo_file = handoff_memo_path(kernel.config.data_dir, scope_key)
            self.assertTrue(os.path.isfile(memo_file))
            self.assertEqual(os.stat(memo_file).st_mode & 0o777, 0o600)
            memo_text = read_handoff_memo(kernel.config.data_dir, scope_key)
            self.assertLessEqual(len(memo_text), 1500)
            self.assertNotIn(leaked_ant, memo_text)
            self.assertNotIn(gw_secret, memo_text)
            self.assertIn("[REDACTED:L3_", memo_text)
            self.assertIn("feat/v2", memo_text)
            self.assertIn("Ship Fulcrum v2 Phase 1", memo_text)
            self.assertIn("Enable detached workers by default?", memo_text)

            # Verify automatic injection into the fresh Coordinator session prompt
            new_prompt = rt.calls[0]["prompt"]
            self.assertIn("[HANDOFF_MEMO", new_prompt)
            self.assertIn("feat/v2", new_prompt)
            self.assertIn("Morning status?", new_prompt)

            # Verify scope isolation: another channel or readonly external scope MUST NOT receive web:chief's memo
            kernel.handle_inbound(InboundMessage(source="feishu", channel_id="ou_other", text="Hello from Feishu"))
            self.assertNotIn("feat/v2", rt.calls[-1]["prompt"])
            self.assertNotIn("[HANDOFF_MEMO", rt.calls[-1]["prompt"])

            kernel.handle_inbound(InboundMessage(source="readonly_ext", channel_id="web:chief", text="Readonly probe"))
            self.assertNotIn("[HANDOFF_MEMO", rt.calls[-1]["prompt"])

    def test_hot_compact_and_hot_rollover_end_to_end_in_kernel(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_path = root / "config.json"
            write_json_secure(
                str(cfg_path),
                {
                    "data_dir": str(root / "data"),
                    "workspace_root": str(root),
                },
            )
            rt = RecordingRuntime()
            rt.reply_fn = lambda sess, prompt: (
                "## Hot Handoff\n- Key decision: use detached runner\n- Secret check: sk-ant-api03-abcdefghijklmnopqrstuv"
                if HOT_ROLLOVER_PROMPT in prompt
                else "Normal reply"
            )
            kernel = FulcrumKernel(load_config(str(cfg_path)), runtime=rt)
            self.addCleanup(kernel.stop)

            # 1. Seed hot session at 170k tokens, compact_count=1 -> triggers hot_compact (reuses same session)
            now = time.time()
            hot_rec = SessionRecord(
                task_id="chat-hot-1",
                seat_id="chief",
                seat_name="Assistant",
                session_id="sess-hot-1",
                title="Hot Session",
                source_adapter="web",
                channel_id="web:chief",
                status="done",
                conversational=True,
                initialized=True,
                turn_count=20,
                ctx_tokens=170_000,
                compact_count=1,
                created_at=now - 300,
                updated_at=now - 20,
            )
            kernel.store.upsert_session(hot_rec)

            kernel.handle_inbound(InboundMessage(source="web", channel_id="web:chief", text="Continue task"))
            self.assertEqual(len(rt.calls), 1)
            self.assertEqual(rt.calls[0]["task_id"], "chat-hot-1")
            self.assertIn(HOT_COMPACT_PROMPT, rt.calls[0]["prompt"])
            self.assertEqual(kernel.store.get_session("chat-hot-1").compact_count, 2)

            # 2. Next turn still hot & 170k tokens, now compact_count == 2 (max_hot_compacts) -> escalates to hot_rollover!
            hot_after = kernel.store.get_session("chat-hot-1")
            hot_after.ctx_tokens = 175_000
            hot_after.updated_at = time.time() - 10
            kernel.store.upsert_session(hot_after)

            kernel.handle_inbound(InboundMessage(source="web", channel_id="web:chief", text="Next milestone"))
            # Expect 2 calls: first hot handoff prompt on old session, then fresh session with injected HANDOFF_MEMO
            self.assertEqual(len(rt.calls), 3)
            self.assertEqual(rt.calls[1]["task_id"], "chat-hot-1")
            self.assertIn(HOT_ROLLOVER_PROMPT, rt.calls[1]["prompt"])
            self.assertNotEqual(rt.calls[2]["task_id"], "chat-hot-1")
            self.assertIn("[HANDOFF_MEMO", rt.calls[2]["prompt"])
            self.assertIn("use detached runner", rt.calls[2]["prompt"])
            self.assertNotIn("sk-ant-api03-abcdefghijklmnopqrstuv", rt.calls[2]["prompt"])

            scope_key = build_handoff_scope_key("chief", "web", "web:chief")
            memo_file = handoff_memo_path(kernel.config.data_dir, scope_key)
            self.assertEqual(os.stat(memo_file).st_mode & 0o777, 0o600)
            self.assertNotIn("sk-ant-api03-abcdefghijklmnopqrstuv", read_handoff_memo(kernel.config.data_dir, scope_key))


if __name__ == "__main__":
    unittest.main()
