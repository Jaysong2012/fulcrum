"""Layer 2 Multi-Instance LeaderPool: concurrency semaphore, isolated shard workspaces, and lifecycle hygiene."""

from __future__ import annotations

import copy
from dataclasses import asdict, dataclass, field
import os
import tempfile
import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Tuple, TYPE_CHECKING

from fulcrum.core.guardrails import collect_runtime_secrets, normalize_session_scope, redact_secrets
from fulcrum.core.leader_routing import LeaderRoute, is_safe_workspace_slug, make_workspace_slug
from fulcrum.core.waterline import TokenWaterlineConfig, WaterlineDecision, evaluate_waterline

if TYPE_CHECKING:
    from fulcrum.config import FulcrumConfig
    from fulcrum.core.store import StateStore

DEFAULT_MAX_ACTIVE_LEADERS = 6
DEFAULT_LEADER_IDLE_SEC = 300
DEFAULT_LEADER_RESUME_WINDOW_SEC = 5400  # 90 minutes --resume window


@dataclass
class LeaderInstance:
    """In-memory and persisted state of a Layer 2 Leader shard."""

    leader_key: str
    scope: str  # owner | external_readonly
    label: str
    workspace_dir: str
    status: str = "idle"  # idle | running | warm | stopped
    session_id: str = ""
    ctx_tokens: int = 0
    active_turns: int = 0
    last_active_at: float = field(default_factory=time.time)
    created_at: float = field(default_factory=time.time)
    is_resident: bool = False
    adapter: str = ""
    channel_id: str = ""
    workspace_slug: str = ""
    compact_count: int = 0
    turn_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def to_store_dict(self) -> Dict[str, Any]:
        return {
            "leader_key": self.leader_key,
            "scope": self.scope,
            "label": self.label,
            "adapter": self.adapter,
            "channel_id": self.channel_id,
            "workspace_dir": self.workspace_dir,
            "status": self.status,
            "session_id": self.session_id,
            "ctx_tokens": int(self.ctx_tokens or 0),
            "is_resident": bool(self.is_resident),
            "last_active_at": float(self.last_active_at),
            "created_at": float(self.created_at),
        }

    @classmethod
    def from_store_dict(cls, row: Dict[str, Any]) -> "LeaderInstance":
        leader_key = str(row["leader_key"])
        workspace_dir = str(row.get("workspace_dir") or "")
        slug = os.path.basename(workspace_dir.rstrip(os.sep)) if workspace_dir else make_workspace_slug(leader_key)
        return cls(
            leader_key=leader_key,
            scope=normalize_session_scope(row.get("scope")),
            label=str(row.get("label") or leader_key),
            workspace_dir=workspace_dir,
            status=str(row.get("status") or "idle"),
            session_id=str(row.get("session_id") or ""),
            ctx_tokens=int(row.get("ctx_tokens") or 0),
            active_turns=0,
            last_active_at=float(row.get("last_active_at") or time.time()),
            created_at=float(row.get("created_at") or time.time()),
            is_resident=bool(row.get("is_resident", False)),
            adapter=str(row.get("adapter") or ""),
            channel_id=str(row.get("channel_id") or ""),
            workspace_slug=slug,
        )


def format_leader_role_prompt(route: LeaderRoute, *, group_context: str = "") -> str:
    """
    Builds the Layer 2 Leader role prompt enforcing clear 3-layer separation and scope boundaries:
    - Layer 2 Leaders decompose objectives, dispatch Layer 3 Workers, govern L1/L2 decisions, and verify results
      rather than writing large business code edits inline.
    - External readonly Leaders are strictly restricted to read-only investigation + `ask-l2` escalation.
    """
    norm_scope = normalize_session_scope(route.scope)
    if norm_scope == "external_readonly":
        lines = [
            f"[Fulcrum Layer 2 Leader — External Readonly Shard `{route.leader_key}`]",
            f"Label: {route.label}",
            "Scope: external_readonly (STRICT READ-ONLY)",
            "",
            "Role & 3-Layer Boundaries:",
            "1. You operate strictly in Layer 2 as a read-only collaborator assistant.",
            "2. Permitted actions: read-only code/doc inspection, factual verification, and answering public questions.",
            "3. Prohibited actions: NEVER modify files, code, git state, or Fulcrum settings; NEVER execute mutating commands; "
            "NEVER approve or resolve L2 decisions; NEVER access owner private sessions, owner goals, or any `owner:*` HANDOFF_MEMO.",
            "4. Escalation rule: whenever a request requires code edits, privileged execution, configuration changes, "
            "or owner judgment, summarize the verified facts and escalate via `ask-l2` for owner review.",
        ]
    else:
        resident_note = "resident chief coordinator (`owner:main`)" if route.is_resident else f"isolated owner shard (`{route.leader_key}`)"
        lines = [
            f"[Fulcrum Layer 2 Leader — {resident_note}]",
            f"Label: {route.label}",
            "Scope: owner",
            "",
            "Role & 3-Layer Boundaries:",
            "1. You are a Layer 2 Coordinator responsible for objective decomposition, task dispatch to Layer 3 Workers (`WorkerPool`), "
            "progress tracking, L1/L2 governance, and final acceptance verification.",
            "2. Do NOT directly perform large business code modifications inline; delegate implementation, refactoring, and heavy "
            "verification tasks to isolated Layer 3 Workers in dedicated worktrees.",
            "3. Governance: execute routine L1 decisions autonomously within established facts and owner criteria; "
            "surface trade-offs, unaccepted risks, or reserved approvals as L2 decision cards; immediately stop on any L3 guardrail.",
        ]

    ctx = str(group_context or "").strip()
    if ctx:
        lines.extend(["", ctx])
    return "\n".join(lines)


class LeaderPool:
    """
    Manages concurrent Layer 2 Leader shards with:
    - Bounded active concurrency (`max_active_leaders`) via condition-variable semaphore;
    - Per-shard physical isolation directory `<data_dir>/leaders/<workspace_slug>/` (0700) and scoped HANDOFF_MEMO;
    - Resident `owner:main` with waterline hygiene vs. warm-cached non-resident shards reaped after `leader_idle_sec`
      while preserving `session_id` in SQLite for `resume_window_sec` (90 min) `--resume`.

    Locking discipline:
    `self._lock` protects ONLY pure in-memory dictionary/counter state and condition waits.
    All filesystem I/O and SQLite persistence execute strictly OUTSIDE `self._lock`.
    """

    def __init__(
        self,
        data_dir: str,
        *,
        store: Optional["StateStore"] = None,
        max_active_leaders: int = DEFAULT_MAX_ACTIVE_LEADERS,
        leader_idle_sec: int = DEFAULT_LEADER_IDLE_SEC,
        resume_window_sec: int = DEFAULT_LEADER_RESUME_WINDOW_SEC,
        waterline_config: Optional[TokenWaterlineConfig] = None,
        extra_secrets: Iterable[str] = (),
    ) -> None:
        self.data_dir = os.path.abspath(os.path.expanduser(data_dir))
        self.leaders_root = os.path.join(self.data_dir, "leaders")
        self._store = store
        self.max_active_leaders = max(1, int(max_active_leaders))
        self.leader_idle_sec = max(0, int(leader_idle_sec))
        self.resume_window_sec = max(0, int(resume_window_sec))
        self.waterline_config = waterline_config or TokenWaterlineConfig()
        self._extra_secrets: Tuple[str, ...] = tuple(str(s) for s in extra_secrets if str(s or "").strip())

        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._leaders: Dict[str, LeaderInstance] = {}

    @classmethod
    def from_config(
        cls,
        config: "FulcrumConfig",
        *,
        store: Optional["StateStore"] = None,
    ) -> "LeaderPool":
        exec_cfg = config.execution
        sticky_sec = int(config.runtime.get("sticky_window_sec", DEFAULT_LEADER_RESUME_WINDOW_SEC))
        return cls(
            config.data_dir,
            store=store,
            max_active_leaders=exec_cfg.max_active_leaders,
            leader_idle_sec=exec_cfg.leader_idle_sec,
            resume_window_sec=sticky_sec,
            waterline_config=exec_cfg.waterline,
            extra_secrets=collect_runtime_secrets(config),
        )

    def _ensure_workspace_dir(self, workspace_slug: str) -> str:
        """Creates and verifies `<data_dir>/leaders/<workspace_slug>/` (0700) strictly inside `leaders_root`."""
        if not is_safe_workspace_slug(workspace_slug):
            raise ValueError(f"Unsafe leader workspace_slug: {workspace_slug!r}")
        os.makedirs(self.leaders_root, mode=0o700, exist_ok=True)
        try:
            os.chmod(self.leaders_root, 0o700)
        except OSError:
            pass
        root_real = os.path.realpath(self.leaders_root)
        target = os.path.abspath(os.path.join(self.leaders_root, workspace_slug))
        os.makedirs(target, mode=0o700, exist_ok=True)
        try:
            os.chmod(target, 0o700)
        except OSError:
            pass
        target_real = os.path.realpath(target)
        if target_real == root_real or not target_real.startswith(root_real + os.sep):
            raise ValueError(f"Leader workspace escapes leaders_root: {workspace_slug!r}")
        return target

    def _active_leader_count_locked(self) -> int:
        return sum(1 for inst in self._leaders.values() if inst.active_turns > 0)

    def _persist_snapshot(self, inst: LeaderInstance) -> None:
        if self._store is not None:
            self._store.upsert_leader(inst.to_store_dict())

    def acquire_leader(
        self,
        route: LeaderRoute,
        *,
        session_id: str = "",
        timeout: Optional[float] = None,
        now: Optional[float] = None,
    ) -> LeaderInstance:
        """
        Acquires an execution turn slot for `route`, blocking when `max_active_leaders` distinct
        shards are already running until a turn is released or `timeout` expires.
        """
        workspace_dir = self._ensure_workspace_dir(route.workspace_slug)

        # Pre-load persisted metadata outside self._lock if shard is not currently resident in memory.
        with self._lock:
            in_mem = route.leader_key in self._leaders
        stored_row: Optional[Dict[str, Any]] = None
        db_checked = False
        if not in_mem and self._store is not None:
            stored_row = self._store.get_leader(route.leader_key)
            db_checked = True

        deadline = (time.monotonic() + float(timeout)) if timeout is not None else None
        ts = float(now if now is not None else time.time())

        inst: Optional[LeaderInstance] = None
        created_new = False
        prev_status: Optional[str] = None
        prev_last_active_at: Optional[float] = None
        prev_session_id: Optional[str] = None
        prev_ctx_tokens: Optional[int] = None

        while True:
            need_db_lookup = False
            with self._cond:
                while True:
                    existing = self._leaders.get(route.leader_key)
                    already_running = existing is not None and existing.active_turns > 0
                    if already_running or self._active_leader_count_locked() < self.max_active_leaders:
                        break
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError(
                                f"Timed out waiting for leader slot (max_active_leaders={self.max_active_leaders})"
                            )
                        self._cond.wait(timeout=remaining)
                    else:
                        self._cond.wait()

                # Refresh timestamp after any wait when caller did not pin `now`.
                if now is None:
                    ts = time.time()

                inst = self._leaders.get(route.leader_key)
                if inst is None and not db_checked and self._store is not None:
                    # Shard was concurrently reaped/stopped between pre-check and lock acquisition;
                    # release self._cond to fetch persisted session_id/ctx_tokens outside the lock.
                    need_db_lookup = True
                elif inst is None:
                    created_new = True
                    resumed_sid = ""
                    created_at = ts
                    prior_tokens = 0
                    if stored_row is not None:
                        created_at = float(stored_row.get("created_at") or ts)
                        prior_active = float(stored_row.get("last_active_at") or 0.0)
                        stored_sid = str(stored_row.get("session_id") or "")
                        if stored_sid and (ts - prior_active) <= float(self.resume_window_sec):
                            resumed_sid = stored_sid
                            prior_tokens = int(stored_row.get("ctx_tokens") or 0)
                    inst = LeaderInstance(
                        leader_key=route.leader_key,
                        scope=normalize_session_scope(route.scope),
                        label=route.label,
                        workspace_dir=workspace_dir,
                        status="running",
                        session_id=session_id or resumed_sid,
                        ctx_tokens=prior_tokens,
                        active_turns=1,
                        last_active_at=ts,
                        created_at=created_at,
                        is_resident=bool(route.is_resident),
                        adapter=route.adapter,
                        channel_id=route.channel_id,
                        workspace_slug=route.workspace_slug,
                        turn_count=1,
                    )
                    self._leaders[route.leader_key] = inst
                    snapshot = copy.deepcopy(inst)
                    break
                else:
                    created_new = False
                    prev_status = inst.status
                    prev_last_active_at = inst.last_active_at
                    prev_session_id = inst.session_id
                    prev_ctx_tokens = inst.ctx_tokens
                    if inst.active_turns == 0 and inst.session_id and not inst.is_resident:
                        if (ts - inst.last_active_at) > float(self.resume_window_sec):
                            inst.session_id = ""
                            inst.ctx_tokens = 0
                    if session_id:
                        inst.session_id = session_id
                    inst.scope = normalize_session_scope(route.scope)
                    inst.label = route.label
                    inst.workspace_dir = workspace_dir
                    inst.workspace_slug = route.workspace_slug
                    inst.adapter = route.adapter or inst.adapter
                    inst.channel_id = route.channel_id or inst.channel_id
                    inst.is_resident = bool(route.is_resident)
                    inst.status = "running"
                    inst.active_turns += 1
                    inst.turn_count += 1
                    inst.last_active_at = ts
                    snapshot = copy.deepcopy(inst)
                    break

            if need_db_lookup and self._store is not None:
                stored_row = self._store.get_leader(route.leader_key)
                db_checked = True

        try:
            self._persist_snapshot(snapshot)
        except Exception:
            with self._cond:
                cur = self._leaders.get(route.leader_key)
                if cur is inst:
                    cur.active_turns = max(0, cur.active_turns - 1)
                    cur.turn_count = max(0, cur.turn_count - 1)
                    if created_new and cur.active_turns == 0:
                        self._leaders.pop(route.leader_key, None)
                    elif cur.active_turns == 0:
                        cur.status = (
                            prev_status
                            if prev_status in ("idle", "warm", "stopped")
                            else ("idle" if cur.is_resident else "warm")
                        )
                        if prev_last_active_at is not None:
                            cur.last_active_at = prev_last_active_at
                        if prev_session_id is not None:
                            cur.session_id = prev_session_id
                        if prev_ctx_tokens is not None:
                            cur.ctx_tokens = prev_ctx_tokens
                    self._cond.notify_all()
            raise
        return snapshot

    def update_limits(
        self,
        *,
        max_active_leaders: Optional[int] = None,
        leader_idle_sec: Optional[int] = None,
    ) -> None:
        """Thread-safely updates pool limits and wakes blocked acquisitions when concurrency cap increases."""
        with self._cond:
            raised = False
            if max_active_leaders is not None:
                new_max = max(1, int(max_active_leaders))
                if new_max > self.max_active_leaders:
                    raised = True
                self.max_active_leaders = new_max
            if leader_idle_sec is not None:
                self.leader_idle_sec = max(0, int(leader_idle_sec))
            if raised:
                self._cond.notify_all()

    def release_turn(
        self,
        leader_key: str,
        *,
        ctx_tokens: Optional[int] = None,
        session_id: Optional[str] = None,
        compact_count: Optional[int] = None,
        now: Optional[float] = None,
    ) -> Optional[LeaderInstance]:
        """Releases an active turn on `leader_key`, updating token metrics and waking queued acquisitions."""
        ts = float(now if now is not None else time.time())
        snapshot: Optional[LeaderInstance] = None
        with self._cond:
            inst = self._leaders.get(leader_key)
            if inst is None:
                return None
            if ctx_tokens is not None:
                inst.ctx_tokens = max(0, int(ctx_tokens))
            if session_id is not None:
                inst.session_id = str(session_id)
            if compact_count is not None:
                inst.compact_count = max(0, int(compact_count))
            inst.last_active_at = ts
            inst.active_turns = max(0, inst.active_turns - 1)
            if inst.active_turns == 0:
                inst.status = "idle" if inst.is_resident else "warm"
                self._cond.notify_all()
            snapshot = copy.deepcopy(inst)

        if snapshot is not None:
            self._persist_snapshot(snapshot)
        return snapshot

    def get_leader(self, leader_key: str) -> Optional[LeaderInstance]:
        """Returns a snapshot of `leader_key` from memory, falling back to SQLite for reaped/stopped shards."""
        if not leader_key:
            return None
        with self._lock:
            inst = self._leaders.get(leader_key)
            if inst is not None:
                return copy.deepcopy(inst)
        if self._store is not None:
            row = self._store.get_leader(leader_key)
            if row is not None:
                return LeaderInstance.from_store_dict(row)
        return None

    def list_leaders(self, *, include_stopped: bool = False) -> List[LeaderInstance]:
        """Lists active/warm leaders in memory, optionally merging stopped shards from SQLite."""
        with self._lock:
            by_key: Dict[str, LeaderInstance] = {
                k: copy.deepcopy(v) for k, v in self._leaders.items()
            }
        if include_stopped and self._store is not None:
            for row in self._store.list_leaders():
                key = str(row["leader_key"])
                if key not in by_key:
                    by_key[key] = LeaderInstance.from_store_dict(row)
        items = list(by_key.values())
        if not include_stopped:
            items = [i for i in items if i.status != "stopped"]
        items.sort(key=lambda i: (not i.is_resident, -i.last_active_at, i.leader_key))
        return items

    def stop_leader(self, leader_key: str, *, now: Optional[float] = None) -> Optional[LeaderInstance]:
        """Stops a leader shard, frees its concurrency slot, and retains `session_id` in SQLite."""
        ts = float(now if now is not None else time.time())
        snapshot: Optional[LeaderInstance] = None
        with self._cond:
            inst = self._leaders.get(leader_key)
            if inst is None:
                return None
            was_running = inst.active_turns > 0
            inst.active_turns = 0
            inst.status = "stopped"
            inst.last_active_at = ts
            snapshot = copy.deepcopy(inst)
            if not inst.is_resident:
                self._leaders.pop(leader_key, None)
            if was_running:
                self._cond.notify_all()

        if snapshot is not None:
            self._persist_snapshot(snapshot)
        return snapshot

    def stop_leader_if_idle(self, leader_key: str, *, now: Optional[float] = None) -> Optional[LeaderInstance]:
        """Stops a non-resident leader shard ONLY when `active_turns == 0`, preserving concurrent turns."""
        ts = float(now if now is not None else time.time())
        snapshot: Optional[LeaderInstance] = None
        with self._cond:
            inst = self._leaders.get(leader_key)
            if inst is None or inst.is_resident or inst.active_turns > 0:
                return None
            inst.status = "stopped"
            inst.last_active_at = ts
            snapshot = copy.deepcopy(inst)
            self._leaders.pop(leader_key, None)

        if snapshot is not None:
            self._persist_snapshot(snapshot)
        return snapshot

    def reap_idle_leaders(self, now: Optional[float] = None) -> List[str]:
        """
        Reaps non-resident shards that have been idle for at least `leader_idle_sec`.
        Resident shards (`owner:main`) are permanently immune; reaped shards keep their `session_id`
        persisted in SQLite so they can `--resume` within `resume_window_sec`.
        """
        ts = float(now if now is not None else time.time())
        reaped_snapshots: List[LeaderInstance] = []
        with self._cond:
            for key in list(self._leaders.keys()):
                inst = self._leaders[key]
                if inst.is_resident:
                    continue
                if inst.active_turns > 0:
                    continue
                if inst.status not in ("warm", "idle"):
                    continue
                if (ts - inst.last_active_at) < float(self.leader_idle_sec):
                    continue
                inst.status = "stopped"
                reaped_snapshots.append(copy.deepcopy(inst))
                self._leaders.pop(key, None)

        for snap in reaped_snapshots:
            self._persist_snapshot(snap)
        return [snap.leader_key for snap in reaped_snapshots]

    def evaluate_leader_waterline(
        self,
        leader_key: str,
        *,
        session_size_mb: float = 0.0,
        now: Optional[float] = None,
    ) -> Optional[WaterlineDecision]:
        """Evaluates 3-state waterline hygiene for a shard (especially resident `owner:main`)."""
        inst = self.get_leader(leader_key)
        if inst is None:
            return None
        ts = float(now if now is not None else time.time())
        idle_sec = max(0.0, ts - inst.last_active_at)
        return evaluate_waterline(
            ctx_tokens=inst.ctx_tokens,
            turn_count=inst.turn_count,
            compact_count=inst.compact_count,
            session_size_mb=session_size_mb,
            idle_sec=idle_sec,
            config=self.waterline_config,
        )

    # ── Scoped Per-Leader HANDOFF_MEMO Isolation ──────────────────────────────

    def _verified_handoff_path(self, leader_key: str, *, create_parent: bool = False) -> Tuple[str, str]:
        """
        Resolves and strictly verifies `(parent_dir, handoff_file_path)` inside `leaders_root`,
        rejecting symlinks and any realpath escape outside `<data_dir>/leaders/`.
        """
        if create_parent:
            os.makedirs(self.leaders_root, mode=0o700, exist_ok=True)
            try:
                os.chmod(self.leaders_root, 0o700)
            except OSError:
                pass
        root_real = os.path.realpath(self.leaders_root)

        inst = self.get_leader(leader_key)
        if inst is not None and inst.workspace_dir:
            ws_dir = os.path.abspath(inst.workspace_dir)
        else:
            slug = make_workspace_slug(leader_key)
            if create_parent:
                ws_dir = self._ensure_workspace_dir(slug)
            else:
                ws_dir = os.path.abspath(os.path.join(self.leaders_root, slug))

        if os.path.islink(ws_dir):
            raise PermissionError(f"Leader workspace must not be a symlink: {leader_key!r}")
        ws_real = os.path.realpath(ws_dir)
        if ws_real == root_real or not ws_real.startswith(root_real + os.sep):
            raise PermissionError(f"Leader workspace escapes leaders_root: {leader_key!r}")

        parent = os.path.join(ws_dir, "handoff")
        if os.path.islink(parent):
            raise PermissionError(f"HANDOFF_MEMO directory must not be a symlink: {leader_key!r}")
        if create_parent:
            os.makedirs(parent, mode=0o700, exist_ok=True)
            try:
                os.chmod(parent, 0o700)
            except OSError:
                pass
        parent_real = os.path.realpath(parent)
        if parent_real == root_real or not parent_real.startswith(root_real + os.sep):
            raise PermissionError(f"HANDOFF_MEMO directory escapes leaders_root: {leader_key!r}")

        target = os.path.join(parent, "HANDOFF_MEMO.md")
        if os.path.islink(target):
            raise PermissionError(f"HANDOFF_MEMO target must not be a symlink: {leader_key!r}")
        target_real = os.path.realpath(target)
        if target_real == root_real or not target_real.startswith(root_real + os.sep):
            raise PermissionError(f"HANDOFF_MEMO path escapes leaders_root: {leader_key!r}")
        return parent, target

    def _handoff_path_for(self, leader_key: str) -> str:
        _, target = self._verified_handoff_path(leader_key, create_parent=False)
        return target

    def _assert_handoff_access(
        self,
        target_leader_key: str,
        *,
        caller_scope: str,
        caller_leader_key: str = "",
    ) -> None:
        norm_caller = normalize_session_scope(caller_scope)
        norm_caller_lk = str(caller_leader_key or "").strip()
        norm_target_lk = str(target_leader_key or "").strip()
        is_ext_caller = (
            norm_caller == "external_readonly"
            or norm_caller_lk.startswith("ext:")
        )
        if not is_ext_caller:
            return
        # Physical isolation rule: external_readonly shards are strictly forbidden from reading owner:* or other shards' memos.
        if norm_target_lk.startswith("owner:") or not norm_target_lk.startswith("ext:"):
            raise PermissionError(
                f"external_readonly leader is forbidden from accessing HANDOFF_MEMO of `{norm_target_lk}`"
            )
        if not norm_caller_lk or norm_caller_lk != norm_target_lk:
            raise PermissionError(
                f"external_readonly leader `{norm_caller_lk or '<empty>'}` cannot access cross-shard HANDOFF_MEMO `{norm_target_lk}`"
            )

    def write_leader_handoff(
        self,
        leader_key: str,
        content: str,
        *,
        caller_scope: str = "owner",
        caller_leader_key: str = "",
        max_chars: int = 1500,
    ) -> str:
        """Atomically writes a secret-redacted HANDOFF_MEMO inside `leader_key`'s isolated directory (0600)."""
        self._assert_handoff_access(
            leader_key,
            caller_scope=caller_scope,
            caller_leader_key=caller_leader_key,
        )
        parent, target = self._verified_handoff_path(leader_key, create_parent=True)

        safe_content = redact_secrets(str(content or "").strip(), self._extra_secrets)
        if max_chars > 0 and len(safe_content) > max_chars:
            safe_content = safe_content[: max(0, max_chars - 16)].rstrip() + "\n...(truncated)"
        if safe_content and not safe_content.endswith("\n"):
            safe_content += "\n"

        fd, tmp_path = tempfile.mkstemp(prefix=".leader_handoff.", suffix=".tmp", dir=parent)
        try:
            os.chmod(tmp_path, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(safe_content)
            os.replace(tmp_path, target)
            os.chmod(target, 0o600)
        except Exception:
            if os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            raise
        return target

    def read_leader_handoff(
        self,
        leader_key: str,
        *,
        caller_scope: str = "owner",
        caller_leader_key: str = "",
    ) -> str:
        """Reads a shard's isolated HANDOFF_MEMO while enforcing strict external_readonly isolation."""
        self._assert_handoff_access(
            leader_key,
            caller_scope=caller_scope,
            caller_leader_key=caller_leader_key,
        )
        _, target = self._verified_handoff_path(leader_key, create_parent=False)
        if not os.path.isfile(target):
            return ""
        try:
            with open(target, "r", encoding="utf-8") as fh:
                return fh.read().strip()
        except OSError:
            return ""

    @staticmethod
    def format_leader_role_prompt(route: LeaderRoute, *, group_context: str = "") -> str:
        return format_leader_role_prompt(route, group_context=group_context)
