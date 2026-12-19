"""Unit tests for SQLite WAL StateStore and L1/L2 DecisionCenter."""

import os
import sqlite3
import tempfile
import unittest

from fulcrum.core.decision import DecisionCenter
from fulcrum.core.event_bus import EventBus
from fulcrum.core.store import StateStore
from fulcrum.core.types import DecisionItem, OutboundMessage, SessionRecord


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
            self.assertIn("没有需要你答复", dc.format_todo_markdown())
            self.assertEqual(len(dc.list_audits()), 2)

            store.close()

    def test_goal_and_decision_roll_back_if_chat_receipt_cannot_be_saved(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "db"))
            self.addCleanup(store.close)
            goal = {"id": "goal", "status": "working"}
            store.save_goal(goal)
            message = OutboundMessage("web", "web:chief", "chief", "assistant", "finished")
            goal["status"] = "completed"
            # Exercise a failure in the second write, after the state row has been updated.
            with store._conn:
                store._conn.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON messages "
                                    "BEGIN SELECT RAISE(ABORT, 'disk fixture'); END")
            with self.assertRaises(sqlite3.IntegrityError):
                store.save_goal(goal, message=message)
            self.assertEqual(store.get_goal("goal")["status"], "working")
            item = DecisionItem("decision", "choice", "proceed?", "yes")
            with self.assertRaises(sqlite3.IntegrityError):
                store.upsert_decision(item, create_only=True, message=message)
            self.assertIsNone(store.get_decision("decision"))

    def test_pending_count_exceeds_display_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "db"))
            self.addCleanup(store.close)
            for i in range(105):
                store.upsert_decision(DecisionItem(str(i), "choose", "proceed?", "yes"))
            self.assertEqual(store.pending_decision_count(), 105)
            self.assertEqual(len(store.list_decisions(status="pending")), 100)
            self.assertIn("105 项", DecisionCenter(store, EventBus()).format_todo_markdown())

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
