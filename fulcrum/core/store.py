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

CREATE TABLE IF NOT EXISTS automations (
    automation_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    trigger_type TEXT NOT NULL DEFAULT 'interval',
    schedule_expr TEXT NOT NULL DEFAULT '',
    webhook_secret_env TEXT NOT NULL DEFAULT '',
    precheck_cmd TEXT NOT NULL DEFAULT '',
    precheck_timeout_sec INTEGER NOT NULL DEFAULT 60,
    prompt TEXT NOT NULL DEFAULT '',
    agent_id TEXT NOT NULL DEFAULT '',
    profile_id TEXT NOT NULL DEFAULT '',
    item_id TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1,
    last_run_at REAL NOT NULL DEFAULT 0,
    next_run_at REAL NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_automations_enabled_next ON automations(enabled, next_run_at);

CREATE TABLE IF NOT EXISTS automation_runs (
    run_id TEXT PRIMARY KEY,
    automation_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'running',
    exit_code INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT '',
    started_at REAL NOT NULL,
    finished_at REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_automation_runs_auto_started ON automation_runs(automation_id, started_at DESC);

CREATE TABLE IF NOT EXISTS items (
    item_id TEXT PRIMARY KEY,
    number INTEGER NOT NULL UNIQUE,
    title TEXT NOT NULL,
    done_means TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'in_progress',
    version INTEGER NOT NULL DEFAULT 1,
    waiting_note TEXT NOT NULL DEFAULT '',
    automation_id TEXT NOT NULL DEFAULT '',
    decision_id TEXT NOT NULL DEFAULT '',
    links_json TEXT NOT NULL DEFAULT '[]',
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_items_status_updated ON items(status, updated_at DESC);

CREATE TABLE IF NOT EXISTS topics (
    topic_key TEXT PRIMARY KEY,
    mode TEXT NOT NULL DEFAULT 'settled',
    holder_instance_id TEXT NOT NULL DEFAULT '',
    repo_branch_key TEXT NOT NULL DEFAULT '',
    public_summary TEXT NOT NULL DEFAULT '',
    session_scope TEXT NOT NULL DEFAULT 'owner',
    is_public INTEGER NOT NULL DEFAULT 0,
    expires_at REAL NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_topics_mode_updated ON topics(mode, updated_at DESC);

CREATE TABLE IF NOT EXISTS topic_subscribers (
    topic_key TEXT NOT NULL,
    subscriber_key TEXT NOT NULL,
    channel_id TEXT NOT NULL DEFAULT '',
    adapter_name TEXT NOT NULL DEFAULT '',
    subscribed_at REAL NOT NULL,
    PRIMARY KEY (topic_key, subscriber_key)
);
CREATE INDEX IF NOT EXISTS idx_topic_subscribers_topic ON topic_subscribers(topic_key, subscribed_at ASC);

CREATE TABLE IF NOT EXISTS leaders (
    leader_key TEXT PRIMARY KEY,
    scope TEXT NOT NULL DEFAULT 'owner',
    label TEXT NOT NULL DEFAULT '',
    adapter TEXT NOT NULL DEFAULT '',
    channel_id TEXT NOT NULL DEFAULT '',
    workspace_dir TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'idle',
    session_id TEXT NOT NULL DEFAULT '',
    ctx_tokens INTEGER NOT NULL DEFAULT 0,
    is_resident INTEGER NOT NULL DEFAULT 0,
    last_active_at REAL NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_leaders_status_active ON leaders(status, last_active_at DESC);

CREATE TABLE IF NOT EXISTS project_waves (
    project_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    repo TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'planned',
    branch TEXT NOT NULL DEFAULT '',
    pr_url TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (project_id, wave_id, repo)
);
CREATE INDEX IF NOT EXISTS idx_project_waves_status ON project_waves(status, updated_at DESC);

CREATE TABLE IF NOT EXISTS team_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    slot TEXT NOT NULL DEFAULT '',
    task_id TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_team_events_ts ON team_events(ts DESC, id DESC);
"""


class StateStore:
    """Thread-safe SQLite WAL repository backing the entire Fulcrum Kernel."""

    def __init__(self, db_path: str) -> None:
        from fulcrum.core.artifact_gc import guard_prod_data_dir

        guard_prod_data_dir(db_path, dry_run=False)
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
            ("session_scope", "TEXT NOT NULL DEFAULT 'owner'"),
            ("leader_key", "TEXT NOT NULL DEFAULT 'owner:main'"),
            ("caller_leader_key", "TEXT NOT NULL DEFAULT ''"),
            ("exec_mode", "TEXT NOT NULL DEFAULT ''"),
            ("trigger_message_id", "TEXT NOT NULL DEFAULT ''"),
            ("worker_role", "TEXT NOT NULL DEFAULT ''"),
            ("tier", "TEXT NOT NULL DEFAULT ''"),
            ("cr_round", "INTEGER NOT NULL DEFAULT 1"),
            ("max_cr_rounds", "INTEGER NOT NULL DEFAULT 0"),
            ("cr_scope", "TEXT NOT NULL DEFAULT ''"),
            ("domains_json", "TEXT NOT NULL DEFAULT '[]'"),
            ("cr_verdict", "TEXT NOT NULL DEFAULT ''"),
            ("architect_status", "TEXT NOT NULL DEFAULT ''"),
            ("workspace", "TEXT NOT NULL DEFAULT ''"),
            ("required_checks_json", "TEXT NOT NULL DEFAULT '[]'"),
            ("project_id", "TEXT NOT NULL DEFAULT ''"),
            ("linked_projects_json", "TEXT NOT NULL DEFAULT '[]'"),
        )
        for col, ddl in session_additions:
            if col not in session_cols:
                self._conn.execute(f"ALTER TABLE sessions ADD COLUMN {col} {ddl}")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_instance_id ON sessions(instance_id, updated_at DESC)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_leader_key ON sessions(leader_key, updated_at DESC)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_trigger_message_id ON sessions(trigger_message_id)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_project_id ON sessions(project_id, updated_at DESC)"
        )

        decision_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(decisions)").fetchall()}
        decision_additions = (
            ("scope", "TEXT NOT NULL DEFAULT 'goal'"),
            ("dispatch_id", "TEXT NOT NULL DEFAULT ''"),
            ("short_no", "INTEGER NOT NULL DEFAULT 0"),
            ("initiator", "TEXT NOT NULL DEFAULT ''"),
            ("source_channel", "TEXT NOT NULL DEFAULT ''"),
            ("origin_quote", "TEXT NOT NULL DEFAULT ''"),
            ("impact_summary", "TEXT NOT NULL DEFAULT ''"),
        )
        for col, ddl in decision_additions:
            if col not in decision_cols:
                self._conn.execute(f"ALTER TABLE decisions ADD COLUMN {col} {ddl}")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_decisions_dispatch_id ON decisions(dispatch_id, status)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_decisions_short_no ON decisions(short_no)"
        )

        topic_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(topics)").fetchall()}
        topic_additions = (
            ("session_scope", "TEXT NOT NULL DEFAULT 'owner'"),
            ("is_public", "INTEGER NOT NULL DEFAULT 0"),
        )
        for col, ddl in topic_additions:
            if col not in topic_cols:
                self._conn.execute(f"ALTER TABLE topics ADD COLUMN {col} {ddl}")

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
                    ctx_tokens, compact_count, session_scope, leader_key, caller_leader_key,
                    exec_mode, trigger_message_id,
                    worker_role, tier, cr_round, max_cr_rounds, cr_scope, domains_json, cr_verdict, architect_status,
                    workspace, required_checks_json, project_id, linked_projects_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    session_scope=excluded.session_scope,
                    leader_key=excluded.leader_key,
                    caller_leader_key=excluded.caller_leader_key,
                    exec_mode=excluded.exec_mode,
                    trigger_message_id=excluded.trigger_message_id,
                    worker_role=excluded.worker_role,
                    tier=excluded.tier,
                    cr_round=excluded.cr_round,
                    max_cr_rounds=excluded.max_cr_rounds,
                    cr_scope=excluded.cr_scope,
                    domains_json=excluded.domains_json,
                    cr_verdict=excluded.cr_verdict,
                    architect_status=excluded.architect_status,
                    workspace=excluded.workspace,
                    required_checks_json=excluded.required_checks_json,
                    project_id=excluded.project_id,
                    linked_projects_json=excluded.linked_projects_json,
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
                    rec.session_scope or "owner",
                    rec.leader_key or "owner:main",
                    rec.caller_leader_key or "",
                    rec.exec_mode or "",
                    rec.trigger_message_id or "",
                    rec.worker_role or "",
                    rec.tier or "",
                    max(1, int(rec.cr_round or 1)),
                    max(0, int(rec.max_cr_rounds or 0)),
                    rec.cr_scope or "",
                    json.dumps(list(rec.domains or []), ensure_ascii=False),
                    rec.cr_verdict or "",
                    rec.architect_status or "",
                    rec.workspace or "",
                    json.dumps(list(rec.required_checks or []), ensure_ascii=False),
                    rec.project_id or "",
                    json.dumps(list(rec.linked_projects or []), ensure_ascii=False),
                    rec.created_at,
                    rec.updated_at,
                ),
            )

    def _row_to_session(self, row: sqlite3.Row) -> SessionRecord:
        keys = set(row.keys())
        raw_domains = row["domains_json"] if "domains_json" in keys else "[]"
        try:
            parsed_domains = json.loads(raw_domains or "[]")
            if not isinstance(parsed_domains, list):
                parsed_domains = []
        except (ValueError, TypeError):
            parsed_domains = []
        raw_checks = row["required_checks_json"] if "required_checks_json" in keys else "[]"
        try:
            parsed_checks = json.loads(raw_checks or "[]")
            if not isinstance(parsed_checks, list):
                parsed_checks = []
        except (ValueError, TypeError):
            parsed_checks = []
        raw_linked = row["linked_projects_json"] if "linked_projects_json" in keys else "[]"
        try:
            parsed_linked = json.loads(raw_linked or "[]")
            if not isinstance(parsed_linked, list):
                parsed_linked = []
        except (ValueError, TypeError):
            parsed_linked = []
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
            session_scope=(row["session_scope"] or "owner") if "session_scope" in keys else "owner",
            leader_key=(row["leader_key"] or "owner:main") if "leader_key" in keys else "owner:main",
            caller_leader_key=(row["caller_leader_key"] or "") if "caller_leader_key" in keys else "",
            exec_mode=(row["exec_mode"] or "") if "exec_mode" in keys else "",
            trigger_message_id=(row["trigger_message_id"] or "") if "trigger_message_id" in keys else "",
            worker_role=(row["worker_role"] or "") if "worker_role" in keys else "",
            tier=(row["tier"] or "") if "tier" in keys else "",
            cr_round=int(row["cr_round"] or 1) if "cr_round" in keys else 1,
            max_cr_rounds=int(row["max_cr_rounds"] or 0) if "max_cr_rounds" in keys else 0,
            cr_scope=(row["cr_scope"] or "") if "cr_scope" in keys else "",
            domains=[str(d) for d in parsed_domains if str(d).strip()],
            cr_verdict=(row["cr_verdict"] or "") if "cr_verdict" in keys else "",
            architect_status=(row["architect_status"] or "") if "architect_status" in keys else "",
            workspace=(row["workspace"] or "") if "workspace" in keys else "",
            required_checks=[str(c) for c in parsed_checks if str(c).strip()],
            project_id=(row["project_id"] or "") if "project_id" in keys else "",
            linked_projects=[str(p) for p in parsed_linked if str(p).strip()],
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

    def latest_channel_session(
        self,
        seat_id: str,
        source: str,
        channel_id: str,
        conversational: bool,
        *,
        session_scope: Optional[str] = None,
        leader_key: Optional[str] = None,
    ) -> Optional[SessionRecord]:
        clauses = ["seat_id=?", "source_adapter=?", "channel_id=?", "conversational=?"]
        params: List[Any] = [seat_id, source, channel_id, conversational]
        if session_scope:
            clauses.append("session_scope=?")
            params.append(session_scope)
        if leader_key:
            clauses.append("leader_key=?")
            params.append(leader_key)
        where = " AND ".join(clauses)
        with self._lock:
            row = self._conn.execute(
                f"SELECT * FROM sessions WHERE {where} ORDER BY updated_at DESC, rowid DESC LIMIT 1",
                params,
            ).fetchone()
            return self._row_to_session(row) if row else None

    def list_sessions_by_trigger_message(self, trigger_message_id: str, limit: int = 50) -> List[SessionRecord]:
        mid = str(trigger_message_id or "").strip()
        if not mid:
            return []
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions WHERE trigger_message_id = ? ORDER BY updated_at DESC LIMIT ?",
                (mid, max(1, int(limit))),
            ).fetchall()
            return [self._row_to_session(r) for r in rows]

    def list_sessions(
        self,
        seat_id: Optional[str] = None,
        limit: int = 50,
        *,
        include_planners: bool = True,
        project_id: Optional[str] = None,
    ) -> List[SessionRecord]:
        filters, args = [], []
        if seat_id:
            filters.append("seat_id = ?")
            args.append(seat_id)
        if not include_planners:
            # Planner turns have their own execution slot even when they share the chief seat.
            filters.append("NOT (source_adapter = 'kernel' AND task_id = 'assistant-' || channel_id)")
        if project_id:
            filters.append("(project_id = ? OR linked_projects_json LIKE ?)")
            args.append(project_id)
            args.append(f'%"{project_id}"%')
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

        if inserted and deliver and msg.target_adapter not in ("web", "cli", "internal", "kernel"):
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

    def get_message(self, message_id: str) -> Optional[Dict[str, Any]]:
        if not message_id:
            return None
        with self._lock:
            r = self._conn.execute("SELECT * FROM messages WHERE message_id = ?", (message_id,)).fetchone()
            if not r:
                return None
            return {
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

    def update_message_text(
        self,
        message_id: str,
        text: str,
        *,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> bool:
        if not message_id:
            return False
        with self._lock, self._conn:
            if metadata is not None:
                row = self._conn.execute(
                    "SELECT metadata_json FROM messages WHERE message_id = ?", (message_id,)
                ).fetchone()
                if not row:
                    return False
                merged = json.loads(row["metadata_json"] or "{}")
                merged.update(metadata)
                cur = self._conn.execute(
                    "UPDATE messages SET text = ?, metadata_json = ? WHERE message_id = ?",
                    (text, json.dumps(merged, ensure_ascii=False), message_id),
                )
            else:
                cur = self._conn.execute(
                    "UPDATE messages SET text = ? WHERE message_id = ?",
                    (text, message_id),
                )
            return bool(cur.rowcount)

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

    def upsert_decision(
        self,
        item: DecisionItem,
        *,
        create_only: bool = False,
        message: Optional[OutboundMessage] = None,
        message_factory: Optional[Callable[[DecisionItem], Optional[OutboundMessage]]] = None,
    ) -> bool:
        with self._lock, self._conn:
            existing_row = self._conn.execute(
                "SELECT short_no FROM decisions WHERE decision_id = ?", (item.decision_id,)
            ).fetchone()
            if existing_row is not None:
                if create_only:
                    return False
                if item.short_no <= 0:
                    item.short_no = int(existing_row["short_no"] or 0)
            if item.short_no <= 0:
                max_row = self._conn.execute("SELECT COALESCE(MAX(short_no), 0) FROM decisions").fetchone()
                item.short_no = int(max_row[0] or 0) + 1

            changed = self._conn.execute(
                """
                INSERT INTO decisions (
                    decision_id, title, question, recommend, alternatives, context,
                    status, resolution, source_seat, links_json, scope, dispatch_id,
                    short_no, initiator, source_channel, origin_quote, impact_summary,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(decision_id) DO UPDATE SET
                    title=excluded.title, question=excluded.question, recommend=excluded.recommend,
                    alternatives=excluded.alternatives, context=excluded.context, status=excluded.status,
                    resolution=excluded.resolution, source_seat=excluded.source_seat,
                    links_json=excluded.links_json, scope=excluded.scope, dispatch_id=excluded.dispatch_id,
                    short_no=CASE WHEN decisions.short_no > 0 THEN decisions.short_no ELSE excluded.short_no END,
                    initiator=excluded.initiator, source_channel=excluded.source_channel,
                    origin_quote=excluded.origin_quote, impact_summary=excluded.impact_summary,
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
                    int(item.short_no),
                    item.initiator or "",
                    item.source_channel or "",
                    item.origin_quote or "",
                    item.impact_summary or "",
                    item.created_at,
                    item.updated_at,
                    int(create_only),
                ),
            )
            if changed.rowcount:
                final_msg = message_factory(item) if message_factory is not None else message
                if final_msg:
                    self._insert_outbound(final_msg)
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
            short_no=int(row["short_no"] or 0) if "short_no" in keys else 0,
            initiator=row["initiator"] if "initiator" in keys else "",
            source_channel=row["source_channel"] if "source_channel" in keys else "",
            origin_quote=row["origin_quote"] if "origin_quote" in keys else "",
            impact_summary=row["impact_summary"] if "impact_summary" in keys else "",
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

    def get_decision(self, decision_id: str) -> Optional[DecisionItem]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM decisions WHERE decision_id = ?", (decision_id,)
            ).fetchone()
            return self._row_to_decision(row) if row else None

    def get_decision_by_short_no(self, short_no: int) -> Optional[DecisionItem]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM decisions WHERE short_no = ? ORDER BY created_at DESC LIMIT 1",
                (int(short_no),),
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

    def append_stream_event(self, ev: StreamEvent, *, checkpoint=False, goal_id="") -> int:
        raw_detail = dict(ev.detail or {})
        detail = json.dumps(raw_detail, ensure_ascii=False)
        if len(detail) > 2000:
            compact: Dict[str, Any] = {"truncated": True}
            for key in (
                "tool",
                "command",
                "file_path",
                "pattern",
                "exit_code",
                "success",
                "mode",
                "method",
                "sender",
                "instance_id",
                "instruction",
                "output_preview",
                "text",
                "thinking",
            ):
                if key in raw_detail and raw_detail[key] not in (None, ""):
                    val = raw_detail[key]
                    compact[key] = val[:240] if isinstance(val, str) else val
            compact["preview"] = detail[:1200]
            detail = json.dumps(compact, ensure_ascii=False)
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
            last_id = int(cur.lastrowid or 0)
            if last_id % 100 == 0 and last_id > 3000:
                self._conn.execute("DELETE FROM stream_events WHERE id <= ?", (last_id - 3000,))
            return last_id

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
        after_id: int = 0,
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
            use_after = bool(after_id and int(after_id) > 0)
            if use_after:
                clauses.append("id > ?")
                params.append(int(after_id))
            where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
            params.append(limit)
            order = "ORDER BY id ASC" if use_after else "ORDER BY id DESC"
            rows = self._conn.execute(
                f"SELECT * FROM stream_events {where}{order} LIMIT ?",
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
            if not use_after:
                items.reverse()
            return items

    # ── Automations & Runs ────────────────────────────────────────────────────

    @staticmethod
    def _row_to_automation(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "automation_id": row["automation_id"],
            "name": row["name"],
            "trigger_type": row["trigger_type"],
            "schedule_expr": row["schedule_expr"],
            "webhook_secret_env": row["webhook_secret_env"],
            "precheck_cmd": row["precheck_cmd"],
            "precheck_timeout_sec": int(row["precheck_timeout_sec"]),
            "prompt": row["prompt"],
            "agent_id": row["agent_id"],
            "profile_id": row["profile_id"],
            "item_id": row["item_id"],
            "enabled": bool(row["enabled"]),
            "last_run_at": float(row["last_run_at"]),
            "next_run_at": float(row["next_run_at"]),
            "created_at": float(row["created_at"]),
        }

    def upsert_automation(self, auto: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO automations (
                    automation_id, name, trigger_type, schedule_expr, webhook_secret_env,
                    precheck_cmd, precheck_timeout_sec, prompt, agent_id, profile_id,
                    item_id, enabled, last_run_at, next_run_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(automation_id) DO UPDATE SET
                    name=excluded.name,
                    trigger_type=excluded.trigger_type,
                    schedule_expr=excluded.schedule_expr,
                    webhook_secret_env=excluded.webhook_secret_env,
                    precheck_cmd=excluded.precheck_cmd,
                    precheck_timeout_sec=excluded.precheck_timeout_sec,
                    prompt=excluded.prompt,
                    agent_id=excluded.agent_id,
                    profile_id=excluded.profile_id,
                    item_id=excluded.item_id,
                    enabled=excluded.enabled,
                    last_run_at=excluded.last_run_at,
                    next_run_at=excluded.next_run_at
                """,
                (
                    auto["automation_id"],
                    auto["name"],
                    auto["trigger_type"],
                    auto.get("schedule_expr", ""),
                    auto.get("webhook_secret_env", ""),
                    auto.get("precheck_cmd", ""),
                    int(auto.get("precheck_timeout_sec", 60)),
                    auto.get("prompt", ""),
                    auto.get("agent_id", ""),
                    auto.get("profile_id", ""),
                    auto.get("item_id", ""),
                    int(bool(auto.get("enabled", True))),
                    float(auto.get("last_run_at", 0.0)),
                    float(auto.get("next_run_at", 0.0)),
                    float(auto.get("created_at", time.time())),
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM automations WHERE automation_id = ?", (auto["automation_id"],)
            ).fetchone()
            return self._row_to_automation(row)

    def get_automation(self, automation_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM automations WHERE automation_id = ?", (automation_id,)
            ).fetchone()
            return self._row_to_automation(row) if row else None

    def list_automations(self, *, enabled_only: bool = False) -> List[Dict[str, Any]]:
        with self._lock:
            sql = "SELECT * FROM automations"
            if enabled_only:
                sql += " WHERE enabled = 1"
            sql += " ORDER BY created_at DESC, automation_id"
            rows = self._conn.execute(sql).fetchall()
            return [self._row_to_automation(r) for r in rows]

    def list_due_automations(self, now: float) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM automations
                WHERE enabled = 1
                  AND trigger_type IN ('interval', 'cron')
                  AND next_run_at > 0
                  AND next_run_at <= ?
                ORDER BY next_run_at ASC
                """,
                (float(now),),
            ).fetchall()
            return [self._row_to_automation(r) for r in rows]

    def update_automation_schedule(self, automation_id: str, *, last_run_at: float, next_run_at: float) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE automations SET last_run_at = ?, next_run_at = ? WHERE automation_id = ?",
                (float(last_run_at), float(next_run_at), automation_id),
            )

    def delete_automation(self, automation_id: str) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM automations WHERE automation_id = ?", (automation_id,))
            self._conn.execute("DELETE FROM automation_runs WHERE automation_id = ?", (automation_id,))
            return bool(cur.rowcount)

    @staticmethod
    def _row_to_automation_run(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "run_id": row["run_id"],
            "automation_id": row["automation_id"],
            "status": row["status"],
            "exit_code": int(row["exit_code"]),
            "summary": row["summary"],
            "started_at": float(row["started_at"]),
            "finished_at": float(row["finished_at"]),
        }

    def upsert_automation_run(self, run: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO automation_runs (
                    run_id, automation_id, status, exit_code, summary, started_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    status=excluded.status,
                    exit_code=excluded.exit_code,
                    summary=excluded.summary,
                    finished_at=excluded.finished_at
                """,
                (
                    run["run_id"],
                    run["automation_id"],
                    run["status"],
                    int(run.get("exit_code", 0)),
                    str(run.get("summary", ""))[:2000],
                    float(run.get("started_at", time.time())),
                    float(run.get("finished_at", 0.0)),
                ),
            )
            row = self._conn.execute("SELECT * FROM automation_runs WHERE run_id = ?", (run["run_id"],)).fetchone()
            return self._row_to_automation_run(row)

    def list_automation_runs(self, automation_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM automation_runs WHERE automation_id = ? ORDER BY started_at DESC, run_id DESC LIMIT ?",
                (automation_id, max(1, int(limit))),
            ).fetchall()
            return [self._row_to_automation_run(r) for r in rows]

    # ── Items (4-State Decision Triage) ───────────────────────────────────────

    @staticmethod
    def _row_to_item(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "item_id": row["item_id"],
            "number": int(row["number"]),
            "title": row["title"],
            "done_means": row["done_means"],
            "status": row["status"],
            "version": int(row["version"]),
            "waiting_note": row["waiting_note"],
            "automation_id": row["automation_id"],
            "decision_id": row["decision_id"],
            "links": json.loads(row["links_json"] or "[]"),
            "note": row["note"],
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
        }

    def create_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        now = float(item.get("created_at") or time.time())
        with self._lock, self._conn:
            max_no = self._conn.execute("SELECT COALESCE(MAX(number), 0) FROM items").fetchone()[0]
            number = int(item.get("number") or 0) or (int(max_no or 0) + 1)
            self._conn.execute(
                """
                INSERT INTO items (
                    item_id, number, title, done_means, status, version,
                    waiting_note, automation_id, decision_id, links_json, note,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item["item_id"],
                    number,
                    item["title"],
                    item.get("done_means", ""),
                    item.get("status", "in_progress"),
                    int(item.get("version", 1)),
                    item.get("waiting_note", ""),
                    item.get("automation_id", ""),
                    item.get("decision_id", ""),
                    json.dumps(item.get("links") or [], ensure_ascii=False),
                    item.get("note", ""),
                    now,
                    float(item.get("updated_at") or now),
                ),
            )
            row = self._conn.execute("SELECT * FROM items WHERE item_id = ?", (item["item_id"],)).fetchone()
            return self._row_to_item(row)

    def get_item(self, item_ref: str) -> Optional[Dict[str, Any]]:
        ref = str(item_ref or "").strip()
        if not ref:
            return None
        with self._lock:
            row = self._conn.execute("SELECT * FROM items WHERE item_id = ?", (ref,)).fetchone()
            if not row:
                num_str = ref[1:] if ref.startswith("#") else ref
                if num_str.isdigit():
                    row = self._conn.execute("SELECT * FROM items WHERE number = ?", (int(num_str),)).fetchone()
            return self._row_to_item(row) if row else None

    def list_items(
        self,
        *,
        status: Optional[str] = None,
        decision_id: Optional[str] = None,
        automation_id: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if decision_id:
            clauses.append("decision_id = ?")
            params.append(decision_id)
        if automation_id:
            clauses.append("automation_id = ?")
            params.append(automation_id)
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        params.append(max(1, int(limit)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM items {where}ORDER BY "
                "CASE status WHEN 'needs_you' THEN 0 WHEN 'in_progress' THEN 1 WHEN 'waiting' THEN 2 WHEN 'done' THEN 3 ELSE 4 END, "
                "updated_at DESC, number DESC LIMIT ?",
                params,
            ).fetchall()
            return [self._row_to_item(r) for r in rows]

    def update_item_cas(
        self,
        item_id: str,
        *,
        expected_version: Optional[int],
        fields: Dict[str, Any],
    ) -> tuple[Optional[Dict[str, Any]], Optional[int]]:
        """Atomic compare-and-swap item update. Returns (updated_item, None) or (None, actual_version)."""
        with self._lock, self._conn:
            row = self._conn.execute("SELECT * FROM items WHERE item_id = ?", (item_id,)).fetchone()
            if not row:
                raise KeyError(f"Item not found: {item_id}")
            current = self._row_to_item(row)
            if expected_version is not None and current["version"] != int(expected_version):
                return None, current["version"]
            new_version = current["version"] + 1
            merged = dict(current)
            merged.update(fields)
            merged["version"] = new_version
            merged["updated_at"] = time.time()
            cur = self._conn.execute(
                """
                UPDATE items
                SET title = ?, done_means = ?, status = ?, version = ?,
                    waiting_note = ?, automation_id = ?, decision_id = ?,
                    links_json = ?, note = ?, updated_at = ?
                WHERE item_id = ? AND version = ?
                """,
                (
                    merged["title"],
                    merged["done_means"],
                    merged["status"],
                    new_version,
                    merged["waiting_note"],
                    merged["automation_id"],
                    merged["decision_id"],
                    json.dumps(merged.get("links") or [], ensure_ascii=False),
                    merged["note"],
                    merged["updated_at"],
                    item_id,
                    current["version"],
                ),
            )
            if cur.rowcount == 0:
                latest = self._conn.execute("SELECT version FROM items WHERE item_id = ?", (item_id,)).fetchone()
                return None, int(latest["version"]) if latest else current["version"]
            updated = self._conn.execute("SELECT * FROM items WHERE item_id = ?", (item_id,)).fetchone()
            return self._row_to_item(updated), None

    # ── Topics & Subscribers (TopicCoordinator) ───────────────────────────────

    @staticmethod
    def _row_to_topic(row: sqlite3.Row) -> Dict[str, Any]:
        keys = set(row.keys())
        return {
            "topic_key": row["topic_key"],
            "mode": row["mode"],
            "holder_instance_id": row["holder_instance_id"],
            "repo_branch_key": row["repo_branch_key"],
            "public_summary": row["public_summary"],
            "session_scope": row["session_scope"] if "session_scope" in keys else "owner",
            "is_public": bool(row["is_public"]) if "is_public" in keys else False,
            "expires_at": float(row["expires_at"]),
            "updated_at": float(row["updated_at"]),
        }

    @staticmethod
    def _row_to_topic_subscriber(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "topic_key": row["topic_key"],
            "subscriber_key": row["subscriber_key"],
            "channel_id": row["channel_id"],
            "adapter_name": row["adapter_name"],
            "subscribed_at": float(row["subscribed_at"]),
        }

    def upsert_topic(self, topic: Dict[str, Any]) -> Dict[str, Any]:
        now = float(topic.get("updated_at") or time.time())
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO topics (
                    topic_key, mode, holder_instance_id, repo_branch_key,
                    public_summary, session_scope, is_public, expires_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(topic_key) DO UPDATE SET
                    mode=excluded.mode,
                    holder_instance_id=excluded.holder_instance_id,
                    repo_branch_key=excluded.repo_branch_key,
                    public_summary=excluded.public_summary,
                    session_scope=excluded.session_scope,
                    is_public=excluded.is_public,
                    expires_at=excluded.expires_at,
                    updated_at=excluded.updated_at
                """,
                (
                    topic["topic_key"],
                    topic.get("mode", "settled"),
                    topic.get("holder_instance_id", ""),
                    topic.get("repo_branch_key", ""),
                    topic.get("public_summary", ""),
                    str(topic.get("session_scope") or "owner"),
                    int(bool(topic.get("is_public", False))),
                    float(topic.get("expires_at", 0.0)),
                    now,
                ),
            )
            row = self._conn.execute("SELECT * FROM topics WHERE topic_key = ?", (topic["topic_key"],)).fetchone()
            return self._row_to_topic(row)

    def get_topic(self, topic_key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM topics WHERE topic_key = ?", (topic_key,)).fetchone()
            return self._row_to_topic(row) if row else None

    def list_topics(
        self,
        *,
        mode: Optional[str] = None,
        holder_instance_id: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if mode:
            clauses.append("mode = ?")
            params.append(mode)
        if holder_instance_id:
            clauses.append("holder_instance_id = ?")
            params.append(holder_instance_id)
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        params.append(max(1, int(limit)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM topics {where}ORDER BY updated_at DESC, topic_key ASC LIMIT ?",
                params,
            ).fetchall()
            return [self._row_to_topic(r) for r in rows]

    def delete_topic(self, topic_key: str) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM topics WHERE topic_key = ?", (topic_key,))
            self._conn.execute("DELETE FROM topic_subscribers WHERE topic_key = ?", (topic_key,))
            return bool(cur.rowcount)

    def add_topic_subscriber(
        self,
        topic_key: str,
        subscriber_key: str,
        *,
        channel_id: str = "",
        adapter_name: str = "",
        subscribed_at: Optional[float] = None,
    ) -> Dict[str, Any]:
        ts = float(subscribed_at or time.time())
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO topic_subscribers (
                    topic_key, subscriber_key, channel_id, adapter_name, subscribed_at
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(topic_key, subscriber_key) DO UPDATE SET
                    channel_id=excluded.channel_id,
                    adapter_name=excluded.adapter_name,
                    subscribed_at=excluded.subscribed_at
                """,
                (topic_key, subscriber_key, channel_id, adapter_name, ts),
            )
            row = self._conn.execute(
                "SELECT * FROM topic_subscribers WHERE topic_key = ? AND subscriber_key = ?",
                (topic_key, subscriber_key),
            ).fetchone()
            return self._row_to_topic_subscriber(row)

    def list_topic_subscribers(self, topic_key: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM topic_subscribers WHERE topic_key = ? ORDER BY subscribed_at ASC",
                (topic_key,),
            ).fetchall()
            return [self._row_to_topic_subscriber(r) for r in rows]

    def clear_topic_subscribers(self, topic_key: str) -> List[Dict[str, Any]]:
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT * FROM topic_subscribers WHERE topic_key = ? ORDER BY subscribed_at ASC",
                (topic_key,),
            ).fetchall()
            subs = [self._row_to_topic_subscriber(r) for r in rows]
            if subs:
                self._conn.execute("DELETE FROM topic_subscribers WHERE topic_key = ?", (topic_key,))
            return subs

    # ── Leaders (Layer 2 Multi-Instance LeaderPool) ───────────────────────────

    @staticmethod
    def _row_to_leader(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "leader_key": row["leader_key"],
            "scope": row["scope"],
            "label": row["label"],
            "adapter": row["adapter"],
            "channel_id": row["channel_id"],
            "workspace_dir": row["workspace_dir"],
            "status": row["status"],
            "session_id": row["session_id"],
            "ctx_tokens": int(row["ctx_tokens"] or 0),
            "is_resident": bool(row["is_resident"]),
            "last_active_at": float(row["last_active_at"]),
            "created_at": float(row["created_at"]),
        }

    def upsert_leader(self, leader: Dict[str, Any]) -> Dict[str, Any]:
        now = float(leader.get("last_active_at") or time.time())
        created = float(leader.get("created_at") or now)
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO leaders (
                    leader_key, scope, label, adapter, channel_id, workspace_dir,
                    status, session_id, ctx_tokens, is_resident, last_active_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(leader_key) DO UPDATE SET
                    scope=excluded.scope,
                    label=excluded.label,
                    adapter=excluded.adapter,
                    channel_id=excluded.channel_id,
                    workspace_dir=excluded.workspace_dir,
                    status=excluded.status,
                    session_id=excluded.session_id,
                    ctx_tokens=excluded.ctx_tokens,
                    is_resident=excluded.is_resident,
                    last_active_at=excluded.last_active_at
                """,
                (
                    str(leader["leader_key"]),
                    str(leader.get("scope") or "owner"),
                    str(leader.get("label") or ""),
                    str(leader.get("adapter") or ""),
                    str(leader.get("channel_id") or ""),
                    str(leader.get("workspace_dir") or ""),
                    str(leader.get("status") or "idle"),
                    str(leader.get("session_id") or ""),
                    int(leader.get("ctx_tokens") or 0),
                    int(bool(leader.get("is_resident", False))),
                    now,
                    created,
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM leaders WHERE leader_key = ?", (str(leader["leader_key"]),)
            ).fetchone()
            return self._row_to_leader(row)

    def get_leader(self, leader_key: str) -> Optional[Dict[str, Any]]:
        if not leader_key:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM leaders WHERE leader_key = ?", (str(leader_key),)
            ).fetchone()
            return self._row_to_leader(row) if row else None

    def list_leaders(
        self,
        *,
        status: Optional[str] = None,
        scope: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if scope:
            clauses.append("scope = ?")
            params.append(scope)
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        params.append(max(1, int(limit)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM leaders {where}ORDER BY is_resident DESC, last_active_at DESC, leader_key ASC LIMIT ?",
                params,
            ).fetchall()
            return [self._row_to_leader(r) for r in rows]

    def delete_leader(self, leader_key: str) -> bool:
        if not leader_key:
            return False
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM leaders WHERE leader_key = ?", (str(leader_key),))
            return bool(cur.rowcount)

    def list_sessions_by_leader(self, leader_key: str, limit: int = 50) -> List[SessionRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions WHERE leader_key = ? ORDER BY updated_at DESC LIMIT ?",
                (str(leader_key), max(1, int(limit))),
            ).fetchall()
            return [self._row_to_session(r) for r in rows]

    def today_done_summary(self, since_ts: float, *, limit: int = 20) -> Dict[str, Any]:
        """Aggregates completed Goals, finished Worker Sessions, L1 audits & resolved L2 decisions since `since_ts`."""
        ts = float(since_ts)
        lim = max(1, int(limit))
        with self._lock:
            goal_rows = self._conn.execute(
                "SELECT document FROM goals WHERE status = 'completed' AND updated_at >= ? "
                "ORDER BY updated_at DESC LIMIT ?",
                (ts, lim),
            ).fetchall()
            goal_total = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM goals WHERE status = 'completed' AND updated_at >= ?",
                    (ts,),
                ).fetchone()[0]
            )
            sess_rows = self._conn.execute(
                "SELECT * FROM sessions WHERE conversational = 0 AND status = 'done' AND updated_at >= ? "
                "ORDER BY updated_at DESC LIMIT ?",
                (ts, lim),
            ).fetchall()
            sess_total = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM sessions WHERE conversational = 0 AND status = 'done' AND updated_at >= ?",
                    (ts,),
                ).fetchone()[0]
            )
            audit_rows = self._conn.execute(
                "SELECT * FROM audit_logs WHERE level = 'L1' AND created_at >= ? "
                "ORDER BY created_at DESC LIMIT ?",
                (ts, lim),
            ).fetchall()
            audit_total = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM audit_logs WHERE level = 'L1' AND created_at >= ?",
                    (ts,),
                ).fetchone()[0]
            )
            dec_rows = self._conn.execute(
                "SELECT * FROM decisions WHERE status IN ('resolved', 'rejected') AND updated_at >= ? "
                "ORDER BY updated_at DESC LIMIT ?",
                (ts, lim),
            ).fetchall()
            dec_total = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM decisions WHERE status IN ('resolved', 'rejected') AND updated_at >= ?",
                    (ts,),
                ).fetchone()[0]
            )
        return {
            "goals_total": goal_total,
            "goals": [json.loads(r["document"]) for r in goal_rows],
            "sessions_total": sess_total,
            "sessions": [self._row_to_session(r) for r in sess_rows],
            "l1_total": audit_total,
            "l1_audits": [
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
                for r in audit_rows
            ],
            "l2_total": dec_total,
            "l2_decisions": [self._row_to_decision(r) for r in dec_rows],
        }

    # ── Multi-Repo Project Waves Ledger & 7-Day Team Events Timeline ─────────

    def upsert_project_wave(
        self,
        *,
        project_id: str,
        wave_id: str,
        repo: str = "",
        title: str = "",
        status: str = "in_progress",
        branch: str = "",
        pr_url: str = "",
        note: str = "",
    ) -> Dict[str, Any]:
        pid = str(project_id or "").strip()
        wid = str(wave_id or "").strip()
        rep = str(repo or "").strip()
        if not pid or not wid:
            raise ValueError("project_id and wave_id are required")
        st = str(status or "in_progress").strip().lower()
        if st not in ("planned", "in_progress", "blocked", "done", "cancelled"):
            raise ValueError(f"Invalid wave status: {status!r}")
        now = time.time()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO project_waves (
                    project_id, wave_id, repo, title, status, branch, pr_url, note, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(project_id, wave_id, repo) DO UPDATE SET
                    title=CASE WHEN excluded.title != '' THEN excluded.title ELSE project_waves.title END,
                    status=excluded.status,
                    branch=CASE WHEN excluded.branch != '' THEN excluded.branch ELSE project_waves.branch END,
                    pr_url=CASE WHEN excluded.pr_url != '' THEN excluded.pr_url ELSE project_waves.pr_url END,
                    note=CASE WHEN excluded.note != '' THEN excluded.note ELSE project_waves.note END,
                    updated_at=excluded.updated_at
                """,
                (pid, wid, rep, str(title or "").strip(), st, str(branch or "").strip(), str(pr_url or "").strip(), str(note or "").strip(), now, now),
            )
            row = self._conn.execute(
                "SELECT * FROM project_waves WHERE project_id=? AND wave_id=? AND repo=?",
                (pid, wid, rep),
            ).fetchone()
        return dict(row) if row else {}

    def list_project_waves(
        self,
        *,
        project_id: Optional[str] = None,
        status: Optional[str] = None,
        include_done: bool = False,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if project_id:
            clauses.append("project_id = ?")
            params.append(str(project_id).strip())
        if status:
            clauses.append("status = ?")
            params.append(str(status).strip().lower())
        elif not include_done:
            clauses.append("status NOT IN ('done', 'cancelled')")
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        lim = max(1, min(500, int(limit)))
        params.append(lim)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM project_waves {where} ORDER BY updated_at DESC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [dict(r) for r in rows]

    def mark_project_wave_done(
        self,
        project_id: str,
        wave_id: str,
        *,
        repo: Optional[str] = None,
        note: str = "",
    ) -> int:
        pid = str(project_id or "").strip()
        wid = str(wave_id or "").strip()
        if not pid or not wid:
            raise ValueError("project_id and wave_id are required")
        now = time.time()
        with self._lock, self._conn:
            if repo is not None:
                cur = self._conn.execute(
                    "UPDATE project_waves SET status='done', note=CASE WHEN ?!='' THEN ? ELSE note END, updated_at=? "
                    "WHERE project_id=? AND wave_id=? AND repo=?",
                    (note, note, now, pid, wid, str(repo).strip()),
                )
            else:
                cur = self._conn.execute(
                    "UPDATE project_waves SET status='done', note=CASE WHEN ?!='' THEN ? ELSE note END, updated_at=? "
                    "WHERE project_id=? AND wave_id=?",
                    (note, note, now, pid, wid),
                )
            return int(cur.rowcount)

    def append_team_event(self, summary: str, *, slot: str = "", task_id: str = "", ts: Optional[float] = None) -> int:
        clean = str(summary or "").strip()
        if not clean:
            return 0
        now = time.time() if ts is None else float(ts)
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO team_events (ts, slot, task_id, summary) VALUES (?, ?, ?, ?)",
                (now, str(slot or "").strip(), str(task_id or "").strip(), clean[:600]),
            )
            return int(cur.lastrowid or 0)

    def list_team_events(
        self,
        *,
        limit: int = 30,
        since_epoch: Optional[float] = None,
        slot: Optional[str] = None,
        task_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if since_epoch is not None:
            clauses.append("ts >= ?")
            params.append(float(since_epoch))
        if slot:
            clauses.append("slot = ?")
            params.append(str(slot).strip())
        if task_id:
            clauses.append("task_id = ?")
            params.append(str(task_id).strip())
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        params.append(max(1, min(500, int(limit))))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT id, ts, slot, task_id, summary FROM team_events {where} ORDER BY ts DESC, id DESC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [dict(r) for r in rows]

    def prune_team_events(self, *, retention_days: float = 7.0, now: Optional[float] = None) -> int:
        cutoff = (time.time() if now is None else float(now)) - max(0.0, float(retention_days)) * 86400.0
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM team_events WHERE ts < ?", (cutoff,))
            return int(cur.rowcount)
