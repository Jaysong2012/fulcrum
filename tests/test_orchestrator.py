"""End-to-end tests for FulcrumKernel orchestration, 0-token commands, sticky sessions, and plugin loading."""

import os
import tempfile
import unittest
from typing import Callable, Dict, List

from fulcrum.adapters.base import ChannelAdapter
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

    def test_plugin_loader_from_file(self):
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        example_path = os.path.join(repo_root, "examples", "custom_adapter_example.py")
        cls = load_adapter_class(f"{example_path}:ExampleCustomIMAdapter")
        self.assertTrue(issubclass(cls, ChannelAdapter))


if __name__ == "__main__":
    unittest.main()
