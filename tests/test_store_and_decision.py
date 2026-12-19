"""Unit tests for SQLite WAL StateStore and L1/L2 DecisionCenter."""

import os
import tempfile
import unittest

from fulcrum.core.decision import DecisionCenter
from fulcrum.core.event_bus import EventBus
from fulcrum.core.store import StateStore
from fulcrum.core.types import SessionRecord


class TestStoreAndDecisionCenter(unittest.TestCase):
    def test_l1_and_l2_lifecycle(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = os.path.join(tmp, "fulcrum.db")
            store = StateStore(db)
            bus = EventBus()
            events = []
            bus.subscribe_callback("*", lambda e: events.append(e["topic"]))
            dc = DecisionCenter(store, bus)

            # L1 autonomous log
            a1 = dc.log_l1(
                title="Merged staging conflict",
                action="Resolved pom.xml conflict and pushed branch",
                reason="Unit tests 100% green, zero logic ambiguity",
                seat_id="B",
            )
            self.assertEqual(a1.level, "L1")
            self.assertEqual(len(dc.list_audits()), 1)
            self.assertIn("audit.created", events)

            # L2 escalation
            d1 = dc.ask_l2(
                decision_id="prod-release-v2",
                title="Deploy v2.0 to Production",
                question="Proceed with 10% canary rollout?",
                recommend="Approve 10% canary now",
                alternatives="Defer until Monday morning",
                context="All staging checks green.",
            )
            self.assertEqual(d1.status, "pending")
            self.assertEqual(len(dc.list_decisions(status="pending")), 1)
            self.assertIn("prod-release-v2", dc.format_todo_markdown())

            # Resolve L2 -> Inbox Zero
            resolved = dc.resolve_l2("prod-release-v2", resolution="Approved 10% canary", actor="owner")
            self.assertEqual(resolved.status, "resolved")
            self.assertEqual(len(dc.list_decisions(status="pending")), 0)
            self.assertIn("0 pending decisions", dc.format_todo_markdown())
            self.assertEqual(len(dc.list_audits()), 2)

            store.close()

    def test_session_recovery_after_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = os.path.join(tmp, "fulcrum.db")
            store = StateStore(db)
            rec = SessionRecord(
                task_id="task-1",
                seat_id="A",
                seat_name="Engineer A",
                session_id="sid-1",
                title="Test task",
                status="running",
            )
            store.upsert_session(rec)
            recovered = store.recover_interrupted_sessions()
            self.assertEqual(recovered, 1)
            loaded = store.get_session("task-1")
            self.assertIsNotNone(loaded)
            self.assertEqual(loaded.status, "interrupted")
            store.close()


if __name__ == "__main__":
    unittest.main()
