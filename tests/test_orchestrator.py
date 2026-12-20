"""End-to-end tests for FulcrumKernel orchestration, 0-token commands, sticky sessions, and plugin loading."""

import json
import os
import queue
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
            kernel._deliveries["memory"].queue.join()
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

    def test_chat_resume_survives_other_channels_and_missing_bound_worktree(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            runtime = FakeRuntime()
            kernel = FulcrumKernel(load_config(path), runtime=runtime)
            try:
                def chat(channel, **kwargs):
                    return kernel.submit_to_seat(seat_id="A", channel_id=channel, prompt="follow up", **kwargs)
                first = chat("original")["task_id"]
                for i in range(12):
                    chat(f"other-{i}")
                self.assertEqual(chat("original")["task_id"], first)
                self.assertNotEqual(chat("original", conversational=False)["task_id"], first)
                session = kernel.store.get_session(first)
                session.worktrees["repo"] = {"worktree_path": os.path.join(tmp, "missing")}
                kernel.store.upsert_session(session)
                n = len(runtime.calls)
                self.assertFalse(chat("original")["ok"])
                self.assertEqual(len(runtime.calls), n)
                self.assertEqual(kernel.store.get_session(first).status, "failed")
                self.assertTrue(kernel.seat_available("A"))
            finally:
                kernel.stop()

    def test_queued_handoff_respects_stop_and_new_arrivals(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            try:
                with mock.patch.object(kernel.runtime, "submit", return_value="spawn") as launch:
                    kernel.submit_to_seat(seat_id="A", prompt="work", channel_id="one")
                    turn = launch.call_args.kwargs
                self.assertEqual(kernel.submit_to_seat(seat_id="A", channel_id="two", prompt="queued")["mode"], "queued")
                # Hold the handoff thread until a new message and /stop have both arrived.
                with mock.patch("fulcrum.core.orchestrator.threading.Thread") as handoff:
                    turn["session"].status = "done"
                    turn["on_complete"](turn["session"], "done", False)
                    drain = handoff.call_args.kwargs
                self.assertFalse(kernel.seat_available("A"))
                third = kernel.submit_to_seat(seat_id="A", channel_id="three", prompt="third")
                self.assertEqual(third["queue_position"], 2)
                kernel.stop_seat("A")
                drain["target"](**drain["kwargs"])
                self.assertFalse(kernel.runtime.calls)
                self.assertTrue(kernel.seat_available("A"))
            finally:
                kernel.stop()

    def test_reset_and_duplicate_inbound_are_scoped_to_the_conversation(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            try:
                def say(source, text):
                    return kernel.handle_inbound(InboundMessage(source, "shared", text, target_seat="A"))
                a = say("one", "first")["task_id"]
                b = say("two", "second")["task_id"]
                say("one", "/new")
                self.assertEqual(say("two", "continue")["task_id"], b)
                self.assertNotEqual(say("one", "fresh")["task_id"], a)
                msg = InboundMessage("one", "shared", "/goal Review project")
                kernel.handle_inbound(msg)
                self.assertEqual(kernel.handle_inbound(msg)["mode"], "duplicate")
                self.assertEqual(len(kernel.store.list_goals()), 1)
            finally:
                kernel.stop()

    def test_slow_channel_delivery_does_not_block_seat_scheduling(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir":tmp, "workspace_root":tmp})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            adapter = MemoryAdapter(kernel, {})
            entered, release, timed_out = threading.Event(), threading.Event(), threading.Event()
            def stalled_send(msg):
                entered.set()
                if not release.wait(3):
                    timed_out.set()
            adapter.send_message = stalled_send
            kernel.register_adapter(adapter)
            try:
                kernel.handle_inbound(InboundMessage(source="memory", channel_id="dm", text="/status"))
                self.assertTrue(entered.wait(1))
                self.assertFalse(timed_out.is_set())
                result = kernel.handle_inbound(InboundMessage(source="web", channel_id="web:A", target_seat="A", text="hello"))
                self.assertTrue(result["ok"])
                self.assertTrue(kernel.seat_available("A"))
            finally:
                release.set()
                kernel.stop()

    def test_native_permission_cards_follow_the_origin_and_expire_with_the_request(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            memory = MemoryAdapter(kernel, {})
            kernel.register_adapter(memory)
            goal = kernel.goals.create("review", source="memory", channel_id="original")
            session = kernel.reserve_goal_turn(kernel.config.workers[0], "work", goal["id"], "review", lambda *_: None)
            reply = mock.Mock(return_value=True)
            kernel.tool_permissions.request("tool_one", session, tmp, "Read", {"file_path": "notes"}, reply)
            kernel._deliveries["memory"].queue.join()
            card = memory.sent[-1]
            self.assertEqual((card.channel_id, card.seat_id, card.metadata["decision_id"]), ("original", "chief", "tool_one"))
            with self.assertRaises(ValueError):
                kernel.decisions.resolve_l2("tool_one", resolution="offline")
            kernel.tool_permissions.expire("tool_one")
            self.assertEqual(kernel.store.get_decision("tool_one").status, "rejected")
            with self.assertRaises(ValueError):
                kernel.resolve_decision("tool_one", resolution="late")
            reply.assert_not_called()
            self.assertEqual(kernel.store.pending_continuations(), [])
            kernel.decisions.ask_l2(decision_id="stale", title="Read", question="stale process", recommend="Allow",
                                    links=[{"kind": "tool_permission", "task_id": "previous"}])
            kernel.stop()
            restarted = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            restarted.start()
            try:
                self.assertEqual(restarted.store.get_decision("stale").status, "rejected")
                self.assertEqual(restarted.store.pending_continuations(), [])
            finally:
                restarted.stop()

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
            while time.monotonic() < deadline and not any("Owner answer (rejected)" in m.text for m in adapter.sent):
                time.sleep(.01)
            cards = [m for m in adapter.sent if m.kind == "decision"]
            self.assertEqual([(m.channel_id, m.metadata["decision_id"]) for m in cards], [("original", did)])
            self.assertIn("/approve " + did, cards[0].text)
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
                kernel._deliveries[im.name].queue.join()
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
                kernel._deliveries[im.name].queue.join()
                self.assertTrue(any("Shipped after: Approved from phone" in m.text for m in im.sent))
            finally:
                kernel.stop()

    def test_only_standalone_chat_actions_execute(self):
        from fulcrum.core.goals import extract_action_object

        self.assertEqual(
            extract_action_object('[分析] 检查完毕。\n{"action":"complete","result":"ok","evidence":"tests"}')["action"],
            "complete",
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            rt = FakeRuntime()
            rt.submit = mock.Mock(return_value="spawn")
            kernel = FulcrumKernel(load_config(path), runtime=rt)
            adapter = MemoryAdapter(kernel, {})
            kernel.register_adapter(adapter)
            self.addCleanup(kernel.stop)

            def chat(message, output):
                request = InboundMessage(source="memory", channel_id="dm-1", text=message)
                self.assertEqual(kernel.handle_inbound(request)["mode"], "spawn")
                turn = rt.submit.call_args.kwargs
                turn["session"].status = "done"
                turn["on_complete"](turn["session"], output, False)

            action = '{"action":"delegate"}'
            fenced = f"```json\n{action}\n```"
            settings = '{"action":"update_settings","changes":{"fleet.chief.name":"Example"}}'
            original_name = kernel.config.chief.name
            for output in (f"例如：\n{fenced}", f"{settings}\n这是配置示例。", action + "\n" + action,
                           '{"action":[]}', '{"action":{}}', '{"example":' + action + '}'):
                with self.subTest(output=output):
                    chat("请举例说明动作格式", output)
                    kernel._deliveries["memory"].queue.join()
                    self.assertEqual(adapter.sent[-1].text, output)
                    self.assertEqual(kernel.store.list_goals(), [])
                    self.assertEqual(kernel.config.chief.name, original_name)
            for output in (action, fenced):
                chat("帮我重构日志模块", output)
                kernel._deliveries["memory"].queue.join()
                self.assertNotIn(action, adapter.sent[-1].text)
            self.assertEqual([g["brief"] for g in kernel.store.list_goals()], ["帮我重构日志模块"] * 2)

    def test_chat_action_failure_releases_the_seat_and_drains_queued_message(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp})
            rt = FakeRuntime()
            turns = queue.Queue()

            def submit(**turn):
                turns.put(turn)
                return "spawn"

            rt.submit = submit
            kernel = FulcrumKernel(load_config(path), runtime=rt)
            adapter = MemoryAdapter(kernel, {})
            kernel.register_adapter(adapter)
            self.addCleanup(kernel.stop)

            def say(text):
                return kernel.handle_inbound(InboundMessage(source="memory", channel_id="same", text=text))

            self.assertEqual(say("帮我整理日志")["mode"], "spawn")
            turn = turns.get(timeout=2)
            self.assertEqual(say("还有进展吗？")["mode"], "queued")
            with mock.patch.object(kernel.goals, "create", side_effect=RuntimeError("storage unavailable")):
                turn["on_complete"](turn["session"], '{"action":"delegate"}', False)
            self.assertEqual(kernel.store.get_session(turn["session"].task_id).status, "failed")
            kernel._deliveries["memory"].queue.join()
            self.assertEqual(adapter.sent[-1].kind, "error")
            following = turns.get(timeout=2)
            self.assertIn("还有进展吗？", following["prompt"])
            following["session"].status = "done"
            following["on_complete"](following["session"], "可以继续。", False)
            kernel._deliveries["memory"].queue.join()
            self.assertEqual(adapter.sent[-1].text, "可以继续。")

    def test_deleting_gateway_clears_affected_seats_in_same_save(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {
                "data_dir": tmp, "workspace_root": tmp,
                "gateways": {"pool": [{"id": gid, "base_url": f"https://{gid}.example", "api_key": "fixture"}
                                      for gid in ("first", "second")]},
                "fleet": {"chief": {"gateway_id": "first"},
                          "workers": [{"id": "A", "gateway_id": "first"}, {"id": "B", "gateway_id": "second"}]},
            })
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            self.addCleanup(kernel.stop)
            with mock.patch("fulcrum.core.gateway.persist_config", side_effect=OSError("save failed")):
                with self.assertRaises(OSError):
                    kernel.delete_gateway("first")
            self.assertIn("first", kernel.config.gateways)
            self.assertEqual(kernel.config.chief.gateway_id, "first")
            kernel.delete_gateway("first")
            with open(path, encoding="utf-8") as fh:
                fleet = json.load(fh)["fleet"]
            self.assertEqual([s["gateway_id"] for s in [fleet["chief"], *fleet["workers"]]], ["", "", "second"])
            for cfg in (kernel.config, load_config(path)):
                self.assertEqual(list(cfg.gateways), ["second"])
                self.assertEqual([s.gateway_id for s in cfg.all_seats()], ["", "", "second"])
            kernel.update_settings(chief_name="Renamed")
            self.assertEqual(load_config(path).chief.name, "Renamed")

    def test_legacy_deleted_gateway_bindings_allow_settings_saves(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": tmp, "workspace_root": tmp, "fleet": {
                "chief": {"gateway_id": "gone"}, "workers": [{"id": "A", "gateway_id": "gone"}]}})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            self.addCleanup(kernel.stop)
            with open(path, encoding="utf-8") as fh:
                self.assertEqual(json.load(fh)["fleet"]["chief"]["gateway_id"], "gone")
            with self.assertRaises(ValueError):
                kernel.update_settings(chief={"gateway_id": "unknown"})
            kernel.apply_config_changes({"fleet.chief.name": "Renamed"})
            with open(path, encoding="utf-8") as fh:
                fleet = json.load(fh)["fleet"]
            self.assertEqual((fleet["chief"]["name"], fleet["chief"]["gateway_id"], fleet["workers"][0]["gateway_id"]),
                             ("Renamed", "", ""))

    def test_update_settings_enforces_worker_removal_guard_l3_prompt_and_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp})
            kernel = FulcrumKernel(load_config(path), runtime=FakeRuntime())
            self.addCleanup(kernel.stop)

            # Protected config.json cannot be set as system_prompt_file via /api/settings path
            with self.assertRaises(ValueError):
                kernel.update_settings(chief={"system_prompt_file": path})

            # Removing a worker with queued goal work orders is rejected
            goal = kernel.goals.create("pending worker task")
            goal.update(status="working", tasks=[dict(id="job-c", worker="C", status="queued", title="t", prompt="p")])
            kernel.store.save_goal(goal)
            with self.assertRaises(ValueError):
                kernel.update_settings(worker_count=2)

            # Valid update writes an L1 audit entry
            goal["status"] = "completed"
            kernel.store.save_goal(goal)
            kernel.update_settings(worker_count=2)
            self.assertEqual(len(kernel.config.workers), 2)
            self.assertTrue(any(a.title == "更新内核配置" for a in kernel.store.list_audits()))

    def test_goal_engine_launches_do_not_block_other_goals(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            write_json_secure(path, {"data_dir": os.path.join(tmp, "data"), "workspace_root": tmp})
            rt = FakeRuntime()
            kernel = FulcrumKernel(load_config(path), runtime=rt)
            kernel.update_settings(worker_count=5)
            preparing, release = threading.Event(), threading.Event()
            worker_started, planner_started = threading.Event(), threading.Event()

            def slow_prepare(*args):
                preparing.set()
                release.wait()
                raise ValueError("simulated unavailable repository")

            def submit(**turn):
                if turn["seat"].id == "E":
                    worker_started.set()
                elif turn["seat"].is_chief:
                    planner_started.set()
                return "spawn"

            def worker_goal(worker, repo):
                with kernel._dispatch_lock:
                    goal = kernel.goals.create("work on " + worker)
                    goal.update(status="working", tasks=[dict(id="job-" + worker, worker=worker, title="check",
                                                              prompt="check", status="queued", result="", repo=repo)])
                    kernel.store.save_goal(goal)

            rt.submit = submit
            for worker in "ABCD":
                worker_goal(worker, "repo-a")
            with mock.patch.object(kernel.goals, "_prepare_goal_worktree", side_effect=slow_prepare):
                kernel.start()
                try:
                    self.assertTrue(preparing.wait(3))
                    deadline = time.monotonic() + 3
                    while any(kernel.seat_available(w) for w in "ABCD"):
                        self.assertLess(time.monotonic(), deadline, "repository jobs were not reserved")
                        time.sleep(.01)
                    worker_goal("E", "")
                    kernel.goals.create("ordinary planning")
                    self.assertTrue(worker_started.wait(3), "repository-free worker waited for Git")
                    self.assertTrue(planner_started.wait(3), "planner waited for unrelated Git")
                finally:
                    release.set()
                    kernel.stop()


if __name__ == "__main__":
    unittest.main()
