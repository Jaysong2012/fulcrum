"""SQLite WAL single-source-of-truth store for sessions, chats, decisions, audits, and telemetry."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from fulcrum.core.types import AuditLogEntry, DecisionItem, OutboundMessage, SessionRecord, StreamEvent

_SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

CREATE TABLE IF NOT EXISTS sessions (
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
);
CREATE INDEX IF NOT EXISTS idx_sessions_seat_updated ON sessions(seat_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_sessions_conversation ON sessions(
    seat_id, source_adapter, channel_id, conversational, updated_at DESC
);

CREATE TABLE IF NOT EXISTS goals (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    updated_at REAL NOT NULL,
    document TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_goals_status ON goals(status, updated_at);

CREATE INDEX IF NOT EXISTS idx_goals_updated ON goals(updated_at DESC, id);

CREATE TABLE IF NOT EXISTS messages (
    message_id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    seat_id TEXT NOT NULL,
    sender_name TEXT NOT NULL,
    text TEXT NOT NULL,
    task_id TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'reply',
    reply_to TEXT NOT NULL DEFAULT '',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_seat_created ON messages(seat_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_messages_channel_created ON messages(channel_id, created_at DESC);

CREATE TABLE IF NOT EXISTS execution_checks (
    id INTEGER PRIMARY KEY, goal_id TEXT NOT NULL, task_id TEXT NOT NULL, document TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_execution_checks_goal ON execution_checks(goal_id, id);

CREATE TABLE IF NOT EXISTS pending_chats (
    message_id TEXT PRIMARY KEY, document TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_outbox (
    message_id TEXT PRIMARY KEY REFERENCES messages(message_id), adapter TEXT NOT NULL, document TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS decisions (
    decision_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    question TEXT NOT NULL,
    recommend TEXT NOT NULL,
    alternatives TEXT NOT NULL DEFAULT '',
    context TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending',
    resolution TEXT NOT NULL DEFAULT '',
    source_seat TEXT NOT NULL DEFAULT 'chief',
    links_json TEXT NOT NULL DEFAULT '[]',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_decisions_status_updated ON decisions(status, updated_at DESC);

CREATE TABLE IF NOT EXISTS decision_continuations (
    decision_id TEXT PRIMARY KEY REFERENCES decisions(decision_id)
);

CREATE TABLE IF NOT EXISTS audit_logs (
    audit_id TEXT PRIMARY KEY,
    level TEXT NOT NULL,
    title TEXT NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    seat_id TEXT NOT NULL DEFAULT 'chief',
    decision_id TEXT NOT NULL DEFAULT '',
    links_json TEXT NOT NULL DEFAULT '[]',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_created ON audit_logs(created_at DESC);

CREATE TABLE IF NOT EXISTS stream_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    seat_id TEXT NOT NULL,
    seat_name TEXT NOT NULL,
    task_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    summary TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}',
    timestamp REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_stream_events_seat_id ON stream_events(seat_id, id DESC);
"""


class StateStore:
    """Thread-safe SQLite WAL repository backing the entire Fulcrum Kernel."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), mode=0o700, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False, timeout=15.0)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(_SCHEMA_SQL)
            self._migrate_schema_locked()
            self._conn.commit()
        try:
            os.chmod(db_path, 0o600)
        except OSError:
            pass

    def _migrate_schema_locked(self) -> None:
        """Idempotently upgrades legacy SQLite tables via ALTER TABLE ADD COLUMN without data loss."""
        session_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(sessions)").fetchall()}
        session_additions = (
            ("instance_id", "TEXT NOT NULL DEFAULT ''"),
            ("agent_id", "TEXT NOT NULL DEFAULT ''"),
            ("model", "TEXT NOT NULL DEFAULT ''"),
            ("effort", "TEXT NOT NULL DEFAULT ''"),
            ("keep_open", "INTEGER NOT NULL DEFAULT 0"),
            ("profile_id", "TEXT NOT NULL DEFAULT ''"),
            ("ctx_tokens", "INTEGER NOT NULL DEFAULT 0"),
            ("compact_count", "INTEGER NOT NULL DEFAULT 0"),
        )
        for col, ddl in session_additions:
            if col not in session_cols:
                self._conn.execute(f"ALTER TABLE sessions ADD COLUMN {col} {ddl}")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_instance_id ON sessions(instance_id, updated_at DESC)"
        )

        decision_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(decisions)").fetchall()}
        decision_additions = (
            ("scope", "TEXT NOT NULL DEFAULT 'goal'"),
            ("dispatch_id", "TEXT NOT NULL DEFAULT ''"),
        )
        for col, ddl in decision_additions:
            if col not in decision_cols:
                self._conn.execute(f"ALTER TABLE decisions ADD COLUMN {col} {ddl}")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_decisions_dispatch_id ON decisions(dispatch_id, status)"
        )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def save_goal(self, goal: Dict[str, Any], *, message: Optional[OutboundMessage] = None, touch=True) -> None:
        if touch:
            goal["updated_at"] = time.time()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO goals (id, status, updated_at, document) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET status=excluded.status, "
                "updated_at=excluded.updated_at, document=excluded.document",
                (goal["id"], goal["status"], goal["updated_at"], json.dumps(goal, ensure_ascii=False)),
            )

            if message:
                self._insert_outbound(message)

    def migrate_goal_reports(self, compact: Callable) -> None:
        """Shrink pre-0.4 records at startup, preserving their order and in-flight state."""
        with self._lock:
            if self._conn.execute("PRAGMA user_version").fetchone()[0] >= 1:
                return
            ids = self._conn.execute("SELECT id FROM goals WHERE length(document) > 4000").fetchall()
            complete = True
            for row in ids:
                goal = self.get_goal(row[0])
                changed, archived = compact(goal)
                if changed:
                    with self._conn:
                        self._conn.execute("UPDATE goals SET document=? WHERE id=?",
                                           (json.dumps(goal, ensure_ascii=False), goal["id"]))
                complete = complete and archived
            if complete:
                with self._conn:
                    self._conn.execute("PRAGMA user_version=1")

    def goal_counts(self, *, active_only: bool = False) -> Dict[str, int]:
        where = " WHERE status IN ('queued','running','working','waiting')" if active_only else ""
        with self._lock:
            return dict(self._conn.execute("SELECT status, COUNT(*) FROM goals" + where + " GROUP BY status").fetchall())

    def get_goal(self, goal_id: str) -> Dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT document FROM goals WHERE id=?", (goal_id,)).fetchone()
        if not row:
            raise KeyError(goal_id)
        return json.loads(row[0])

    def list_goals(self, statuses: tuple = (), *, limit: int = -1, offset: int = 0) -> List[Dict[str, Any]]:
        sql = "SELECT document FROM goals"
        if statuses:
            sql += " WHERE status IN (" + ",".join("?" for _ in statuses) + ")"
        with self._lock:
            rows = self._conn.execute(sql + " ORDER BY updated_at DESC, id LIMIT ? OFFSET ?",
                                      (*statuses, limit, offset)).fetchall()
        return [json.loads(row[0]) for row in rows]

    def old_completed_goals(self, cutoff):
        with self._lock:
            return [row[0] for row in self._conn.execute(
                "SELECT id FROM goals WHERE status='completed' AND updated_at<?", (cutoff,))]

    def schedulable_goal_ids(self) -> List[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM goals WHERE status IN ('queued','working','waiting') ORDER BY updated_at, id DESC"
            ).fetchall()
        return [row[0] for row in rows]

    # ── Sessions ──────────────────────────────────────────────────────────────

    def upsert_session(self, rec: SessionRecord, *, continuation_id: str = "", pending_chat: str = "") -> None:
        with self._lock, self._conn:
            if pending_chat:
                self._conn.execute("DELETE FROM pending_chats WHERE message_id=?", (pending_chat,))
            if continuation_id:
                claimed = self._conn.execute(
                    "DELETE FROM decision_continuations WHERE decision_id=?", (continuation_id,)
                ).rowcount
                if not claimed:
                    raise ValueError("Decision continuation already dispatched")
            self._conn.execute(
                """
                INSERT INTO sessions (
                    task_id, seat_id, seat_name, session_id, title, source_adapter, channel_id,
                    status, conversational, callback_chief, initialized, sticky_closed,
                    turn_count, worktrees_json, last_step, last_result_preview, gateway_slot,
                    instance_id, agent_id, model, effort, keep_open, profile_id,
                    ctx_tokens, compact_count,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    seat_id=excluded.seat_id,
                    seat_name=excluded.seat_name,
                    session_id=excluded.session_id,
                    title=excluded.title,
                    source_adapter=excluded.source_adapter,
                    channel_id=excluded.channel_id,
                    status=excluded.status,
                    conversational=excluded.conversational,
                    callback_chief=excluded.callback_chief,
                    initialized=excluded.initialized,
                    sticky_closed=excluded.sticky_closed,
                    turn_count=excluded.turn_count,
                    worktrees_json=excluded.worktrees_json,
                    last_step=excluded.last_step,
                    last_result_preview=excluded.last_result_preview,
                    gateway_slot=excluded.gateway_slot,
                    instance_id=excluded.instance_id,
                    agent_id=excluded.agent_id,
                    model=excluded.model,
                    effort=excluded.effort,
                    keep_open=excluded.keep_open,
                    profile_id=excluded.profile_id,
                    ctx_tokens=excluded.ctx_tokens,
                    compact_count=excluded.compact_count,
                    updated_at=excluded.updated_at
                """,
                (
                    rec.task_id,
                    rec.seat_id,
                    rec.seat_name,
                    rec.session_id,
                    rec.title,
                    rec.source_adapter,
                    rec.channel_id,
                    rec.status,
                    int(rec.conversational),
                    int(rec.callback_chief),
                    int(rec.initialized),
                    int(rec.sticky_closed),
                    int(rec.turn_count),
                    json.dumps(rec.worktrees, ensure_ascii=False),
                    rec.last_step,
                    rec.last_result_preview,
                    rec.gateway_slot,
                    rec.instance_id,
                    rec.agent_id,
                    rec.model,
                    rec.effort,
                    int(rec.keep_open),
                    rec.profile_id,
                    int(rec.ctx_tokens or 0),
                    int(rec.compact_count or 0),
                    rec.created_at,
                    rec.updated_at,
                ),
            )

    def _row_to_session(self, row: sqlite3.Row) -> SessionRecord:
        keys = set(row.keys())
        return SessionRecord(
            task_id=row["task_id"],
            seat_id=row["seat_id"],
            seat_name=row["seat_name"],
            session_id=row["session_id"],
            title=row["title"],
            source_adapter=row["source_adapter"],
            channel_id=row["channel_id"],
            status=row["status"],
            conversational=bool(row["conversational"]),
            callback_chief=bool(row["callback_chief"]),
            initialized=bool(row["initialized"]),
            sticky_closed=bool(row["sticky_closed"]),
            turn_count=int(row["turn_count"]),
            worktrees=json.loads(row["worktrees_json"] or "{}"),
            last_step=row["last_step"],
            last_result_preview=row["last_result_preview"],
            gateway_slot=row["gateway_slot"],
            instance_id=row["instance_id"] if "instance_id" in keys else "",
            agent_id=row["agent_id"] if "agent_id" in keys else "",
            model=row["model"] if "model" in keys else "",
            effort=row["effort"] if "effort" in keys else "",
            keep_open=bool(row["keep_open"]) if "keep_open" in keys else False,
            profile_id=row["profile_id"] if "profile_id" in keys else "",
            ctx_tokens=int(row["ctx_tokens"]) if "ctx_tokens" in keys else 0,
            compact_count=int(row["compact_count"]) if "compact_count" in keys else 0,
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

    def get_session(self, task_id: str) -> Optional[SessionRecord]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM sessions WHERE task_id = ?", (task_id,)).fetchone()
            return self._row_to_session(row) if row else None

    def get_session_by_instance(self, instance_id: str) -> Optional[SessionRecord]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE instance_id = ? ORDER BY updated_at DESC LIMIT 1",
                (instance_id,),
            ).fetchone()
            return self._row_to_session(row) if row else None

    def list_sessions_by_instance(self, instance_id: str, limit: int = 20) -> List[SessionRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions WHERE instance_id = ? ORDER BY updated_at DESC LIMIT ?",
                (instance_id, limit),
            ).fetchall()
            return [self._row_to_session(r) for r in rows]

    def latest_channel_session(self, seat_id: str, source: str, channel_id: str, conversational: bool) -> Optional[SessionRecord]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE seat_id=? AND source_adapter=? AND channel_id=? AND conversational=? "
                "ORDER BY updated_at DESC, rowid DESC LIMIT 1", (seat_id, source, channel_id, conversational)
            ).fetchone()
            return self._row_to_session(row) if row else None

    def list_sessions(self, seat_id: Optional[str] = None, limit: int = 50, *, include_planners: bool = True) -> List[SessionRecord]:
        filters, args = [], []
        if seat_id:
            filters.append("seat_id = ?")
            args.append(seat_id)
        if not include_planners:
            # Planner turns have their own execution slot even when they share the chief seat.
            filters.append("NOT (source_adapter = 'kernel' AND task_id = 'assistant-' || channel_id)")
        where = " WHERE " + " AND ".join(filters) if filters else ""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions" + where + " ORDER BY updated_at DESC LIMIT ?", (*args, limit)
            ).fetchall()
            return [self._row_to_session(r) for r in rows]

    def active_sessions(self) -> List[SessionRecord]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM sessions WHERE status IN ('starting','running')").fetchall()
            return [self._row_to_session(row) for row in rows]

    def mark_seat_sessions_closed(self, seat_id: str, channel_id: str = "", *, source: str = "") -> None:
        query = "UPDATE sessions SET sticky_closed=1 WHERE seat_id=? AND sticky_closed=0"
        args = [seat_id]
        if channel_id:
            query += " AND channel_id=?"
            args.append(channel_id)
        if source:
            query += " AND source_adapter=? AND conversational=1"
            args.append(source)
        with self._lock, self._conn:
            self._conn.execute(query, args)

    def recover_interrupted_sessions(self, *, exclude_task_ids: Optional[Any] = None) -> int:
        excluded = [str(tid) for tid in (exclude_task_ids or ()) if str(tid)]
        with self._lock:
            if excluded:
                placeholders = ",".join("?" for _ in excluded)
                cur = self._conn.execute(
                    f"""
                    UPDATE sessions
                    SET status = CASE status WHEN 'warm_standby' THEN 'done' ELSE 'interrupted' END,
                        last_step = CASE status WHEN 'warm_standby' THEN 'Idle process released on restart'
                                    ELSE 'Interrupted by kernel restart; verify progress before resuming' END,
                        updated_at = ?
                    WHERE status IN ('starting', 'running', 'warm_standby')
                      AND task_id NOT IN ({placeholders})
                    """,
                    (time.time(), *excluded),
                )
            else:
                cur = self._conn.execute(
                    """
                    UPDATE sessions
                    SET status = CASE status WHEN 'warm_standby' THEN 'done' ELSE 'interrupted' END,
                        last_step = CASE status WHEN 'warm_standby' THEN 'Idle process released on restart'
                                    ELSE 'Interrupted by kernel restart; verify progress before resuming' END,
                        updated_at = ?
                    WHERE status IN ('starting', 'running', 'warm_standby')
                    """,
                    (time.time(),),
                )
            self._conn.commit()
            return cur.rowcount

    # ── Messages ──────────────────────────────────────────────────────────────

    def _insert_message(
        self,
        *,
        message_id: str,
        direction: str,
        source: str,
        channel_id: str,
        seat_id: str,
        sender_name: str,
        text: str,
        task_id: str = "",
        kind: str = "reply",
        reply_to: str = "",
        metadata: Optional[Dict[str, Any]] = None,
        created_at: Optional[float] = None,
    ) -> bool:
        inserted = self._conn.execute(
            """
            INSERT INTO messages (
                message_id, direction, source, channel_id, seat_id, sender_name,
                text, task_id, kind, reply_to, metadata_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(message_id) DO NOTHING
            """,
            (
                message_id,
                direction,
                source,
                channel_id,
                seat_id,
                sender_name,
                text,
                task_id,
                kind,
                reply_to,
                json.dumps(metadata or {}, ensure_ascii=False),
                float(created_at or time.time()),
            ),
        )
        return bool(inserted.rowcount)

    def pending_chats(self):
        with self._lock:
            rows = self._conn.execute("SELECT document FROM pending_chats ORDER BY rowid").fetchall()
            return [json.loads(row[0]) for row in rows]

    def discard_chats(self, ids):
        with self._lock, self._conn:
            self._conn.executemany("DELETE FROM pending_chats WHERE message_id=?", ((key,) for key in ids))

    def save_pending_chat(self, chat):
        with self._lock, self._conn:
            self._enqueue_chat(chat)

    def _enqueue_chat(self, chat):
        self._conn.execute("INSERT OR IGNORE INTO pending_chats VALUES (?,?)",
                           (chat["pending_id"], json.dumps(chat, ensure_ascii=False)))

    def append_message(self, *, pending_chat=None, **fields) -> bool:
        with self._lock, self._conn:
            inserted = self._insert_message(**fields)
            if inserted and pending_chat:
                self._enqueue_chat(pending_chat)
            return inserted

    def _insert_outbound(self, msg: OutboundMessage, *, deliver=True) -> bool:
        inserted = self._insert_message(
            message_id=msg.message_id, direction="out", source=msg.target_adapter,
            channel_id=msg.channel_id, seat_id=msg.seat_id, sender_name=msg.seat_name,
            text=msg.text, task_id=msg.task_id, kind=msg.kind, reply_to=msg.reply_to,
            metadata=msg.metadata, created_at=msg.created_at,
        )

        if inserted and deliver and msg.target_adapter not in ("web", "internal", "kernel"):
            self._conn.execute("INSERT INTO delivery_outbox VALUES (?,?,?)", (
                msg.message_id, msg.target_adapter, json.dumps(msg.to_dict(), ensure_ascii=False)))
        return inserted

    def next_delivery(self, adapter):
        with self._lock:
            row = self._conn.execute("SELECT document FROM delivery_outbox WHERE adapter=? ORDER BY rowid LIMIT 1",
                                     (adapter,)).fetchone()
            return OutboundMessage(**json.loads(row[0])) if row else None

    def acknowledge_delivery(self, message_id):
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM delivery_outbox WHERE message_id=?", (message_id,))

    def append_outbound(self, msg: OutboundMessage, *, deliver=True) -> bool:
        with self._lock, self._conn:
            return self._insert_outbound(msg, deliver=deliver)

    def list_messages(self, seat_id: Optional[str] = None, channel_id: Optional[str] = None, limit: int = 100,
                      include_internal: bool = True, *, source: str = "", before: str = "") -> List[Dict[str, Any]]:
        with self._lock:
            clauses = []
            params: List[Any] = []
            if not include_internal:
                clauses.append("source != 'internal'")
            if seat_id:
                clauses.append("seat_id = ?")
                params.append(seat_id)
            if channel_id:
                clauses.append("channel_id = ?")
                params.append(channel_id)
            if source:
                clauses.append("source = ?")
                params.append(source)
            if before:
                clauses.append("(created_at, message_id) < (SELECT created_at, message_id FROM messages WHERE message_id = ?)")
                params.append(before)
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            rows = self._conn.execute(
                f"SELECT * FROM messages {where} ORDER BY created_at DESC, message_id DESC LIMIT ?",
                params,
            ).fetchall()
            items = [
                {
                    "message_id": r["message_id"],
                    "direction": r["direction"],
                    "source": r["source"],
                    "channel_id": r["channel_id"],
                    "seat_id": r["seat_id"],
                    "sender_name": r["sender_name"],
                    "text": r["text"],
                    "task_id": r["task_id"],
                    "kind": r["kind"],
                    "reply_to": r["reply_to"],
                    "metadata": json.loads(r["metadata_json"] or "{}"),
                    "created_at": float(r["created_at"]),
                }
                for r in rows
            ]
            items.reverse()
            return items

    # ── Decisions (L2 Inbox Zero) ─────────────────────────────────────────────

    def upsert_decision(self, item: DecisionItem, *, create_only: bool = False,
                        message: Optional[OutboundMessage] = None) -> bool:
        with self._lock, self._conn:
            changed = self._conn.execute(
                """
                INSERT INTO decisions (
                    decision_id, title, question, recommend, alternatives, context,
                    status, resolution, source_seat, links_json, scope, dispatch_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(decision_id) DO UPDATE SET
                    title=excluded.title, question=excluded.question, recommend=excluded.recommend,
                    alternatives=excluded.alternatives, context=excluded.context, status=excluded.status,
                    resolution=excluded.resolution, source_seat=excluded.source_seat,
                    links_json=excluded.links_json, scope=excluded.scope, dispatch_id=excluded.dispatch_id,
                    updated_at=excluded.updated_at
                WHERE ? = 0
                """,
                (
                    item.decision_id,
                    item.title,
                    item.question,
                    item.recommend,
                    item.alternatives,
                    item.context,
                    item.status,
                    item.resolution,
                    item.source_seat,
                    json.dumps(item.links, ensure_ascii=False),
                    item.scope or "goal",
                    item.dispatch_id or "",
                    item.created_at,
                    item.updated_at,
                    int(create_only),
                ),
            )
            if changed.rowcount and message:
                self._insert_outbound(message)
            return bool(changed.rowcount)

    def _row_to_decision(self, row: sqlite3.Row) -> DecisionItem:
        keys = set(row.keys())
        return DecisionItem(
            decision_id=row["decision_id"],
            title=row["title"],
            question=row["question"],
            recommend=row["recommend"],
            alternatives=row["alternatives"],
            context=row["context"],
            status=row["status"],
            resolution=row["resolution"],
            source_seat=row["source_seat"],
            links=json.loads(row["links_json"] or "[]"),
            scope=row["scope"] if "scope" in keys else "goal",
            dispatch_id=row["dispatch_id"] if "dispatch_id" in keys else "",
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

    def get_decision(self, decision_id: str) -> Optional[DecisionItem]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM decisions WHERE decision_id = ?", (decision_id,)
            ).fetchone()
            return self._row_to_decision(row) if row else None

    def pending_decision_count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT count(*) FROM decisions WHERE status='pending'").fetchone()[0]

    def list_decisions(
        self,
        status: Optional[str] = None,
        limit: int = 100,
        *,
        scope: Optional[str] = None,
        dispatch_id: Optional[str] = None,
    ) -> List[DecisionItem]:
        with self._lock:
            clauses: List[str] = []
            params: List[Any] = []
            if status:
                clauses.append("status = ?")
                params.append(status)
            if scope:
                clauses.append("scope = ?")
                params.append(scope)
            if dispatch_id:
                clauses.append("dispatch_id = ?")
                params.append(dispatch_id)
            where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
            order = "ORDER BY updated_at DESC" if status else "ORDER BY CASE status WHEN 'pending' THEN 0 ELSE 1 END, updated_at DESC"
            params.append(limit)
            rows = self._conn.execute(
                f"SELECT * FROM decisions {where}{order} LIMIT ?",
                params,
            ).fetchall()
            return [self._row_to_decision(r) for r in rows]

    # ── L1 Audit Logs ─────────────────────────────────────────────────────────

    def finish_decision(self, item: DecisionItem, audit: AuditLogEntry, *, notify: bool) -> bool:
        with self._lock, self._conn:
            changed = self._conn.execute(
                "UPDATE decisions SET status=?, resolution=?, updated_at=? WHERE decision_id=? AND status='pending'",
                (item.status, item.resolution, item.updated_at, item.decision_id),
            ).rowcount
            if changed:
                self._insert_audit(audit)
                if notify:
                    self._conn.execute("INSERT INTO decision_continuations VALUES (?)", (item.decision_id,))
            return bool(changed)

    def pending_continuations(self) -> List[DecisionItem]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT d.* FROM decision_continuations c JOIN decisions d USING(decision_id) ORDER BY c.rowid"
            ).fetchall()
            return [self._row_to_decision(row) for row in rows]

    def append_audit(self, entry: AuditLogEntry) -> None:
        with self._lock, self._conn:
            self._insert_audit(entry)

    def _insert_audit(self, entry: AuditLogEntry) -> None:
        self._conn.execute(
            """
            INSERT INTO audit_logs (
                audit_id, level, title, action, reason, seat_id, decision_id, links_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                entry.audit_id,
                entry.level,
                entry.title,
                entry.action,
                entry.reason,
                entry.seat_id,
                entry.decision_id,
                json.dumps(entry.links, ensure_ascii=False),
                entry.created_at,
            ),
        )

    def list_audits(self, limit: int = 100) -> List[AuditLogEntry]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM audit_logs ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [
                AuditLogEntry(
                    audit_id=r["audit_id"],
                    level=r["level"],
                    title=r["title"],
                    action=r["action"],
                    reason=r["reason"],
                    seat_id=r["seat_id"],
                    decision_id=r["decision_id"],
                    links=json.loads(r["links_json"] or "[]"),
                    created_at=float(r["created_at"]),
                )
                for r in rows
            ]

    # ── Live Telemetry Stream ─────────────────────────────────────────────────

    def append_stream_event(self, ev: StreamEvent, *, checkpoint=False, goal_id="") -> None:
        detail = json.dumps(ev.detail, ensure_ascii=False)
        if len(detail) > 2000:
            detail = json.dumps({"truncated": True, "preview": detail[:1500]}, ensure_ascii=False)
        with self._lock, self._conn:
            cur = self._conn.execute(
                """
                INSERT INTO stream_events (seat_id, seat_name, task_id, kind, summary, detail_json, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ev.seat_id,
                    ev.seat_name,
                    ev.task_id,
                    ev.kind,
                    ev.summary[:400],
                    detail,
                    ev.timestamp,
                ),
            )
            if goal_id and ev.kind == "tool_result":
                self._conn.execute("INSERT INTO execution_checks(goal_id, task_id, document) VALUES(?,?,?)",
                                   (goal_id, ev.task_id, json.dumps(ev.detail, ensure_ascii=False)))
            if checkpoint:
                self._conn.execute("UPDATE sessions SET last_step=?, updated_at=? WHERE task_id=? "
                                   "AND status='running' AND updated_at <= ?",
                                   (ev.summary[:100], ev.timestamp, ev.task_id, ev.timestamp))
            last_id = cur.lastrowid or 0
            if last_id % 100 == 0 and last_id > 3000:
                self._conn.execute("DELETE FROM stream_events WHERE id <= ?", (last_id - 3000,))

    def goal_checks(self, gid, limit=-1):
        with self._lock:
            rows = self._conn.execute("SELECT task_id, document FROM execution_checks WHERE goal_id=? ORDER BY id DESC LIMIT ?",
                                      (gid, limit)).fetchall()
            return [dict(json.loads(row["document"]), task_id=row["task_id"]) for row in reversed(rows)]

    def list_stream_events(
        self,
        seat_id: Optional[str] = None,
        limit: int = 80,
        *,
        task_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        with self._lock:
            clauses: List[str] = []
            params: List[Any] = []
            if seat_id:
                clauses.append("seat_id = ?")
                params.append(seat_id)
            if task_id:
                clauses.append("task_id = ?")
                params.append(task_id)
            where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
            params.append(limit)
            rows = self._conn.execute(
                f"SELECT * FROM stream_events {where}ORDER BY id DESC LIMIT ?",
                params,
            ).fetchall()
            items = [
                {
                    "id": r["id"],
                    "seat_id": r["seat_id"],
                    "seat_name": r["seat_name"],
                    "task_id": r["task_id"],
                    "kind": r["kind"],
                    "summary": r["summary"],
                    "detail": json.loads(r["detail_json"] or "{}"),
                    "timestamp": float(r["timestamp"]),
                }
                for r in rows
            ]
            items.reverse()
            return items
