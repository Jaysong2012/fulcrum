"""SQLite WAL single-source-of-truth store for sessions, chats, decisions, audits, and telemetry."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

from fulcrum.core.types import AuditLogEntry, DecisionItem, SessionRecord, StreamEvent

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
            self._conn.commit()
        try:
            os.chmod(db_path, 0o600)
        except OSError:
            pass

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ── Sessions ──────────────────────────────────────────────────────────────

    def upsert_session(self, rec: SessionRecord) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO sessions (
                    task_id, seat_id, seat_name, session_id, title, source_adapter, channel_id,
                    status, conversational, callback_chief, initialized, sticky_closed,
                    turn_count, worktrees_json, last_step, last_result_preview, gateway_slot,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    rec.created_at,
                    rec.updated_at,
                ),
            )
            self._conn.commit()

    def _row_to_session(self, row: sqlite3.Row) -> SessionRecord:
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
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

    def get_session(self, task_id: str) -> Optional[SessionRecord]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM sessions WHERE task_id = ?", (task_id,)).fetchone()
            return self._row_to_session(row) if row else None

    def list_sessions(self, seat_id: Optional[str] = None, limit: int = 50) -> List[SessionRecord]:
        with self._lock:
            if seat_id:
                rows = self._conn.execute(
                    "SELECT * FROM sessions WHERE seat_id = ? ORDER BY updated_at DESC LIMIT ?",
                    (seat_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM sessions ORDER BY updated_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [self._row_to_session(r) for r in rows]

    def mark_seat_sessions_closed(self, seat_id: str, channel_id: str = "") -> None:
        with self._lock:
            if channel_id:
                self._conn.execute(
                    "UPDATE sessions SET sticky_closed = 1, updated_at = ? WHERE seat_id = ? AND channel_id = ?",
                    (time.time(), seat_id, channel_id),
                )
            else:
                self._conn.execute(
                    "UPDATE sessions SET sticky_closed = 1, updated_at = ? WHERE seat_id = ?",
                    (time.time(), seat_id),
                )
            self._conn.commit()

    def recover_interrupted_sessions(self) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE sessions
                SET status = 'done', last_step = 'Recovered after kernel restart', updated_at = ?
                WHERE status IN ('starting', 'running', 'warm_standby')
                """,
                (time.time(),),
            )
            self._conn.commit()
            return cur.rowcount

    # ── Messages ──────────────────────────────────────────────────────────────

    def append_message(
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
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO messages (
                    message_id, direction, source, channel_id, seat_id, sender_name,
                    text, task_id, kind, reply_to, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
            self._conn.commit()

    def list_messages(self, seat_id: Optional[str] = None, channel_id: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            clauses = []
            params: List[Any] = []
            if seat_id:
                clauses.append("seat_id = ?")
                params.append(seat_id)
            if channel_id:
                clauses.append("channel_id = ?")
                params.append(channel_id)
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            rows = self._conn.execute(
                f"SELECT * FROM messages {where} ORDER BY created_at DESC LIMIT ?",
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

    def upsert_decision(self, item: DecisionItem) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO decisions (
                    decision_id, title, question, recommend, alternatives, context,
                    status, resolution, source_seat, links_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(decision_id) DO UPDATE SET
                    title=excluded.title,
                    question=excluded.question,
                    recommend=excluded.recommend,
                    alternatives=excluded.alternatives,
                    context=excluded.context,
                    status=excluded.status,
                    resolution=excluded.resolution,
                    source_seat=excluded.source_seat,
                    links_json=excluded.links_json,
                    updated_at=excluded.updated_at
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
                    item.created_at,
                    item.updated_at,
                ),
            )
            self._conn.commit()

    def _row_to_decision(self, row: sqlite3.Row) -> DecisionItem:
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
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

    def get_decision(self, decision_id: str) -> Optional[DecisionItem]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM decisions WHERE decision_id = ?", (decision_id,)
            ).fetchone()
            return self._row_to_decision(row) if row else None

    def list_decisions(self, status: Optional[str] = None, limit: int = 100) -> List[DecisionItem]:
        with self._lock:
            if status:
                rows = self._conn.execute(
                    "SELECT * FROM decisions WHERE status = ? ORDER BY updated_at DESC LIMIT ?",
                    (status, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM decisions ORDER BY CASE status WHEN 'pending' THEN 0 ELSE 1 END, updated_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [self._row_to_decision(r) for r in rows]

    # ── L1 Audit Logs ─────────────────────────────────────────────────────────

    def append_audit(self, entry: AuditLogEntry) -> None:
        with self._lock:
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
            self._conn.commit()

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

    def append_stream_event(self, ev: StreamEvent) -> None:
        with self._lock:
            self._conn.execute(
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
                    json.dumps(ev.detail, ensure_ascii=False)[:2000],
                    ev.timestamp,
                ),
            )
            # Keep table bounded (~3000 latest events)
            self._conn.execute(
                "DELETE FROM stream_events WHERE id NOT IN (SELECT id FROM stream_events ORDER BY id DESC LIMIT 3000)"
            )
            self._conn.commit()

    def list_stream_events(self, seat_id: Optional[str] = None, limit: int = 80) -> List[Dict[str, Any]]:
        with self._lock:
            if seat_id:
                rows = self._conn.execute(
                    "SELECT * FROM stream_events WHERE seat_id = ? ORDER BY id DESC LIMIT ?",
                    (seat_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM stream_events ORDER BY id DESC LIMIT ?",
                    (limit,),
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
