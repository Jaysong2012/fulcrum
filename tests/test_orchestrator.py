"""End-to-end tests for FulcrumKernel orchestration, 0-token commands, sticky sessions, and plugin loading."""

import json
import os
import sqlite3
import subprocess
import sys
import threading
from unittest import mock
import urllib.request
import tempfile
import time
import unittest
from typing import Callable, Dict, List

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import AgentSeatConfig, load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.plugin_loader import load_adapter_class
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.types import InboundMessage, OutboundMessage, SessionRecord, StreamEvent


class FakeRuntime(BaseAgentRuntime):
    def __init__(self) -> None:
        self.calls: List[Dict] = []
        self.busy: Dict[str, bool] = {}

    def submit(
        self,
        *,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
    ) -> str:
        self.calls.append({"seat_id": seat.id, "task_id": session.task_id, "prompt": prompt})
        on_event(StreamEvent(seat_id=seat.id, seat_name=seat.name, task_id=session.task_id, kind="tool_use", summary="Fake tool"))
        session.initialized = True
        session.turn_count += 1
        session.status = "done"
        on_complete(session, f"[{seat.id}] Echo: {prompt}", False)
        return "spawn" if session.turn_count == 1 else "resume"

    def stop_seat(self, seat_id: str) -> bool:
        was = self.busy.pop(seat_id, False)
        return was

    def is_seat_busy(self, seat_id: str) -> bool:
        return bool(self.busy.get(seat_id))

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        self.busy.clear()


class MemoryAdapter(ChannelAdapter):
    name = "memory"

    def __init__(self, kernel, settings):
        super().__init__(kernel, settings)
        self.sent: List[OutboundMessage] = []

    def start(self, on_message):
        self.on_message = on_message

    def stop(self):
        pass

    def send_message(self, msg: OutboundMessage):
        self.sent.append(msg)


class TestOrchestrator(unittest.TestCase):
    def test_slash_commands_and_sticky_session_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(cfg_path, {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp})
            cfg = load_config(cfg_path)
            rt = FakeRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            adapter = MemoryAdapter(kernel, {})
            kernel.register_adapter(adapter)
            kernel.start()

            # 0-token /status command should NOT invoke runtime
            res = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="dm-1", target_seat="chief", text="/status")
            )
            self.assertEqual(res["mode"], "command")
            self.assertEqual(len(rt.calls), 0)
            self.assertEqual(len(adapter.sent), 1)
            self.assertIn("Fulcrum Multi-Agent OS", adapter.sent[-1].text)

            # Two consecutive messages to Engineer A on same channel reuse the SAME task_id
            r1 = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="dm-a", target_seat="A", text="Inspect module X")
            )
            r2 = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="dm-a", target_seat="A", text="Now add tests")
            )
            self.assertEqual(r1["task_id"], r2["task_id"])

            # /new seals the old session -> next message gets a brand-new task_id
            kernel.handle_inbound(InboundMessage(source="memory", channel_id="dm-a", target_seat="A", text="/new"))
            r3 = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="dm-a", target_seat="A", text="Start unrelated topic")
            )
            self.assertNotEqual(r1["task_id"], r3["task_id"])

            # Non-conversational Chief work order triggers callback to Chief automatically
            d_res = kernel.dispatch_worker_task(
                worker="B", title="Fix bug", prompt="Fix auth check", source_adapter="memory", channel_id="dm-1"
            )
            self.assertTrue(d_res["ok"])
            self.assertTrue(any(c["seat_id"] == "chief" and "Worker Completed Callback" in c["prompt"] for c in rt.calls))

            kernel.stop()

    def test_standalone_decision_returns_to_origin_once_after_busy_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            settings = {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp,
                        "adapters": {"web": {"host": "127.0.0.1", "port": 0}}}
            write_json_secure(path, settings)
            cfg = load_config(path)
            rt = FakeRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            web = WebCockpitAdapter(kernel, cfg.web_adapter)
            kernel.register_adapter(web)
            kernel.start()
            self.addCleanup(kernel.stop)
            seat = cfg.chief.id
            origin = kernel.submit_to_seat(seat_id=seat, prompt="prepare change", source_adapter="memory",
                                           channel_id="original")
            kernel.submit_to_seat(seat_id=seat, prompt="another topic", source_adapter="web", channel_id="other")
            rt.busy[seat] = True
            settings["adapters"]["web"]["port"] = web.bound_port
            write_json_secure(path, settings)
            cli = subprocess.run(
                [sys.executable, "-m", "fulcrum", "decision", "ask-l2", "--title", "Release", "--question",
                 "Ship version 2?", "--recommend", "Release version 2", "--context", "staging only"],
                env=dict(os.environ, FULCRUM_CONFIG=path, FULCRUM_TASK_ID=origin["task_id"]),
                capture_output=True, text=True, check=True,
            )
            did = json.loads(cli.stdout)["decision"]["decision_id"]
            msg = InboundMessage(source="web", channel_id="other", text=f"/reject {did} Defer until Monday")
            kernel.handle_inbound(msg)
            kernel.handle_inbound(msg)
            self.assertEqual([d.decision_id for d in kernel.store.pending_continuations()], [did])
            self.assertEqual(len(rt.calls), 2)
            kernel.stop()
            rt = FakeRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            self.addCleanup(kernel.stop)
            adapter = MemoryAdapter(kernel, {})
            kernel.register_adapter(adapter)
            kernel.start()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not adapter.sent:
                time.sleep(.01)
            self.assertEqual(len(rt.calls), 1)
            self.assertEqual(rt.calls[0]["task_id"], origin["task_id"])
            for field in ("Ship version 2?", "Release version 2", "staging only", "rejected", "Defer until Monday"):
                self.assertIn(field, rt.calls[0]["prompt"])
            self.assertEqual(adapter.sent[-1].channel_id, "original")
            self.assertEqual(kernel.store.pending_continuations(), [])
            self.assertEqual(len(kernel.store.list_audits()), 1)

    def test_web_signoff_of_legacy_card_and_notification_opt_out(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp,
                                     "adapters": {"web": {"port": 0}}})
            cfg = load_config(path)
            old = FulcrumKernel(cfg, runtime=FakeRuntime())
            ids = [old.decisions.ask_l2(title=t, question=t, recommend="later").decision_id for t in ("one", "two")]
            old.store.close()
            with sqlite3.connect(cfg.db_path) as db:
                db.execute("DROP TABLE decision_continuations")
            rt = FakeRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            self.addCleanup(kernel.stop)
            web = WebCockpitAdapter(kernel, cfg.web_adapter)
            kernel.register_adapter(web)
            kernel.start()
            for did, notify in zip(ids, (False, True)):
                req = urllib.request.Request(f"http://127.0.0.1:{web.bound_port}/api/decisions/{did}/resolve",
                    data=json.dumps({"resolution":"approved", "notify_chief":notify}).encode(),
                    headers={"Content-Type":"application/json"})
                with urllib.request.urlopen(req, timeout=5) as response:
                    self.assertTrue(json.load(response)["ok"])
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not rt.calls:
                time.sleep(.01)
            self.assertEqual(len(rt.calls), 1)
            self.assertIn(ids[1], rt.calls[0]["prompt"])
            session = kernel.store.get_session(rt.calls[0]["task_id"])
            self.assertEqual((session.source_adapter, session.channel_id), ("web", "web:" + cfg.chief.id))

    def test_dispatch_preparation_failure_releases_queued_chat(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp})
            rt = FakeRuntime()
            kernel = FulcrumKernel(load_config(path), runtime=rt)
            kernel.start()
            self.addCleanup(kernel.stop)
            preparing, release = threading.Event(), threading.Event()
            def fail(*_args):
                preparing.set()
                release.wait(4)
                raise ValueError("missing repository")
            manager = mock.Mock()
            manager.prepare.side_effect = fail
            errors = []
            def dispatch():
                try:
                    kernel.dispatch_worker_task(worker="A", title="order", prompt="check", repo="missing")
                except ValueError as exc:
                    errors.append(str(exc))
            with mock.patch.object(kernel, "worktrees_for", return_value=manager):
                thread = threading.Thread(target=dispatch)
                thread.start()
                try:
                    self.assertTrue(preparing.wait(4))
                    self.assertEqual(kernel.submit_to_seat(seat_id="A", channel_id="separate", prompt="chat")["mode"], "queued")
                finally:
                    release.set()
                    thread.join(4)
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline and not rt.calls:
                time.sleep(.01)
            self.assertEqual(errors, ["missing repository"])
            self.assertEqual([c["prompt"] for c in rt.calls], ["chat"])

    def test_rotated_assistant_only_carries_recent_messages_from_the_same_conversation(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp, "runtime": {"max_turns": 1}})
            rt = FakeRuntime()
            kernel = FulcrumKernel(load_config(path), runtime=rt)
            self.addCleanup(kernel.stop)
            for source, text in [("web", "first request"), ("other", "separate conversation"), ("web", "follow up")]:
                kernel.handle_inbound(InboundMessage(source=source, channel_id="same-name", text=text))
            prompt = rt.calls[-1]["prompt"]
            self.assertIn("first request", prompt)
            self.assertNotIn("separate conversation", prompt)
            self.assertEqual(prompt.count("follow up"), 1)

    def test_chat_followups_use_the_owners_words_and_cannot_sign_an_authorization(self):
        class FollowupRuntime(FakeRuntime):
            action = {}
            def submit(self, **turn):
                session = turn["session"]
                session.status = "done"
                turn["on_complete"](session, json.dumps(self.action), False)
                return "spawn"

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            rt = FollowupRuntime()
            kernel = FulcrumKernel(load_config(path), runtime=rt)
            self.addCleanup(kernel.stop)
            goal = kernel.goals.create("准备发布", source="web", channel_id="web:chief")
            def say(text, channel="web:chief"):
                kernel.handle_inbound(InboundMessage(source="web", channel_id=channel, text=text))

            rt.action = {"action": "note_goal", "goal_id": goal["id"]}
            say("另一个会话", "web:elsewhere")
            say("先测试移动端")
            self.assertEqual([n["text"] for n in kernel.store.get_goal(goal["id"])["notes"]], ["先测试移动端"])
            for kind in ("authorization", "decision"):
                item = kernel.decisions.ask_l2(title=kind, question="选择平台", recommend="桌面端",
                    links=[{"kind": kind, "goal_id": goal["id"]}])
                rt.action = {"action": "answer_decision", "id": item.decision_id}
                say("先做手机端")
                saved = kernel.store.get_decision(item.decision_id)
                if kind == "authorization":
                    self.assertEqual(saved.status, "pending")
                else:
                    self.assertEqual((saved.status, saved.resolution), ("resolved", "先做手机端"))

    def test_non_owner_chat_output_cannot_create_goal(self):
        class DelegateRuntime(FakeRuntime):
            def submit(self, **turn):
                session = turn["session"]
                session.status = "done"
                turn["on_complete"](session, '{"action":"delegate"}', False)
                return "spawn"

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir":tmp, "workspace_root":tmp})
            kernel = FulcrumKernel(load_config(path), runtime=DelegateRuntime())
            self.addCleanup(kernel.stop)
            kernel.handle_inbound(InboundMessage(source="memory", channel_id="thread", text="work", is_owner=False))
            self.assertEqual(kernel.store.list_goals(), [])

    def test_pause_cancels_unstarted_orders_before_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir":tmp, "workspace_root":tmp})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            self.addCleanup(kernel.stop)
            goal = kernel.goals.create("two orders")
            goal.update(status="working", tasks=[dict(id="one", status="running"), dict(id="two", status="queued")])
            kernel.store.save_goal(goal)
            paused = kernel.goals.pause(goal["id"])
            self.assertEqual([j["status"] for j in paused["tasks"]], ["interrupted", "cancelled"])
            self.assertEqual(kernel.goals.resume(goal["id"])["tasks"][1]["status"], "cancelled")

    def test_plugin_loader_from_file(self):
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        example_path = os.path.join(repo_root, "examples", "custom_adapter_example.py")
        cls = load_adapter_class(f"{example_path}:ExampleCustomIMAdapter")
        self.assertTrue(issubclass(cls, ChannelAdapter))

    def test_im_channel_goal_lifecycle_slash_signoff_and_chief_progress_digest(self):
        class GoalAwareFakeRuntime(FakeRuntime):
            def submit(self, *, seat, session, prompt, system_prompt, work_dir, on_event, on_complete) -> str:
                self.calls.append({"seat_id": seat.id, "task_id": session.task_id, "prompt": prompt, "system": system_prompt})
                session.initialized = True
                session.turn_count += 1
                session.status = "done"
                if "following JSON interface" in system_prompt:
                    ctx = json.loads(prompt)
                    if not ctx["tasks"]:
                        out = json.dumps({"action": "dispatch", "tasks": [{"worker": "A", "title": "Audit", "prompt": "check logs"}]})
                    elif not ctx["decisions"]:
                        out = json.dumps({"action": "authorization", "question": "Deploy v2?", "recommend": "Deploy v2 now"})
                    else:
                        out = json.dumps({
                            "action": "complete",
                            "result": f"Shipped after: {ctx['decisions'][-1]['resolution']}",
                            "evidence": "smoke tests green",
                        })
                    on_complete(session, out, False)
                    return "spawn"
                on_complete(session, f"[{seat.id}] Finished {prompt[:40]}", False)
                return "spawn"

        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(cfg_path, {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp})
            cfg = load_config(cfg_path)
            rt = GoalAwareFakeRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            im = MemoryAdapter(kernel, {})
            im.name = "feishu"
            kernel.register_adapter(im)
            kernel.start()
            try:
                # 1. Delegate a goal from an IM chat channel via /goal
                res = kernel.handle_inbound(
                    InboundMessage(
                        source="feishu",
                        channel_id="ou_mobile_1",
                        target_seat="chief",
                        text="/goal Check compatibility and deploy | Ask before deploy",
                        is_owner=True,
                    )
                )
                self.assertEqual(res["mode"], "command")

                # Wait until goal pauses on waiting authorization
                deadline = time.monotonic() + 5.0
                waiting_goal = None
                while time.monotonic() < deadline:
                    goals = kernel.store.list_goals()
                    if goals and goals[0]["status"] == "waiting":
                        waiting_goal = goals[0]
                        break
                    time.sleep(0.03)
                self.assertIsNotNone(waiting_goal)
                req_id = waiting_goal["decisions"][0]["id"]

                # IM channel received: (a) delegation ack, (b) ONE deduplicated authorization card (no worker spam!)
                decision_cards = [m for m in im.sent if m.kind == "decision"]
                self.assertEqual(len(decision_cards), 1)
                self.assertIn(req_id, decision_cards[0].text)

                # Conversational Chief prompt includes live digest of delegated goals & pending L2
                chief_chat_sys = kernel._format_chief_live_digest()
                self.assertIn(waiting_goal["id"], chief_chat_sys)
                self.assertIn(req_id, chief_chat_sys)

                # 2. Owner signs off directly from IM chat via /approve <id>
                sign = kernel.handle_inbound(
                    InboundMessage(
                        source="feishu",
                        channel_id="ou_mobile_1",
                        target_seat="chief",
                        text=f"/approve {req_id} Approved from phone",
                        is_owner=True,
                    )
                )
                self.assertEqual(sign["mode"], "command")

                # Wait for final delivery back to the originating IM channel
                done_goal = None
                while time.monotonic() < deadline:
                    g = kernel.store.get_goal(waiting_goal["id"])
                    if g["status"] == "completed":
                        done_goal = g
                        break
                    time.sleep(0.03)
                self.assertIsNotNone(done_goal)
                self.assertTrue(any("Shipped after: Approved from phone" in m.text for m in im.sent))
            finally:
                kernel.stop()


if __name__ == "__main__":
    unittest.main()
