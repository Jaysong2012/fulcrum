"""First-class Project & Multi-Workspace Registry for Fulcrum.

A Project groups one or more local directories / Git repositories together with
project-level instructions, default verification checks, domains, and access
controls, mirroring an Orca-style workspace container:

- Fulcrum keeps its global runtime (`data_dir`, `workspace_root`, `owner:main`);
- Each Project gets its own Leader shard (`owner:project:<project_id>`), isolated
  `HANDOFF_MEMO.md`, and multi-repo worktree isolation when a single Worker edits
  multiple linked Git repositories simultaneously.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
import re
import shutil
import subprocess
import sys
import threading
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from fulcrum.core.guardrails import check_protected_file_path

VALID_WORKSPACE_ACCESS = ("read_write", "read_only")
_PROJECT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_PICKER_LOCK = threading.Lock()


def normalize_project_id(raw: str) -> str:
    """Normalizes and validates a project slug (lowercase `[a-z0-9][a-z0-9_-]{0,63}`)."""
    slug = re.sub(r"[^a-z0-9_-]+", "-", str(raw or "").strip().lower()).strip("-_")
    if not slug or not _PROJECT_ID_RE.fullmatch(slug):
        raise ValueError(
            f"Invalid project id {raw!r}: expected 1-64 characters matching [a-z0-9][a-z0-9_-]*"
        )
    return slug


def normalize_workspace_access(raw: str) -> str:
    val = str(raw or "read_write").strip().lower()
    if val in ("rw", "write", "read_write", "readwrite", ""):
        return "read_write"
    if val in ("ro", "read", "readonly", "read_only"):
        return "read_only"
    raise ValueError(f"Invalid workspace access {raw!r}: expected 'read_write' or 'read_only'")


def _forbidden_system_roots(data_dir: str = "") -> List[str]:
    home_real = os.path.realpath(os.path.expanduser("~"))
    roots = [
        "/",
        home_real,
        os.path.realpath(os.path.expanduser("~/.fulcrum")),
        os.path.realpath(os.path.expanduser("~/.ssh")),
        os.path.realpath(os.path.expanduser("~/.aws")),
        os.path.realpath(os.path.expanduser("~/.gnupg")),
        os.path.realpath(os.path.expanduser("~/.claude")),
        os.path.realpath(os.path.expanduser("~/.codex")),
        "/etc",
        "/private/etc",
        "/usr",
        "/bin",
        "/sbin",
        "/System",
        "/Library",
        "/private/var/db",
        "/private/var/root",
        "/private/var/log",
        "/private/var/run",
        "/var/db",
        "/var/root",
        "/var/log",
    ]
    if data_dir:
        roots.append(os.path.realpath(os.path.abspath(os.path.expanduser(data_dir))))
    return [r for r in dict.fromkeys(roots) if r]


def _is_ancestor_of(candidate_ancestor: str, target: str) -> bool:
    try:
        return os.path.commonpath([candidate_ancestor, target]) == candidate_ancestor
    except ValueError:
        return False


def validate_project_path(
    raw_path: str,
    *,
    data_dir: str = "",
    protected_paths: Iterable[str] = (),
    require_exists: bool = False,
) -> str:
    """Validates a project workspace directory against system, ancestor, & L3 protected-path guardrails."""
    cleaned = str(raw_path or "").strip()
    if not cleaned:
        raise ValueError("Project workspace path must not be empty")
    expanded = os.path.abspath(os.path.expanduser(cleaned))
    real_p = os.path.realpath(expanded)
    home_real = os.path.realpath(os.path.expanduser("~"))

    # Block bare container roots (`/`, `/Users`, `/home`, `/private`, `/private/var`, `~`, etc.)
    exact_forbidden = {
        "/",
        home_real,
        os.path.dirname(home_real),
        "/private",
        "/private/var",
        "/var",
    }
    if real_p in exact_forbidden:
        raise ValueError(f"Refused unsafe system or root directory as project workspace: {cleaned}")

    forbidden = _forbidden_system_roots(data_dir)
    for bad in forbidden:
        if bad in ("/", home_real):
            continue
        if _is_ancestor_of(bad, real_p):
            raise ValueError(f"Refused protected directory as project workspace: {cleaned}")
        if _is_ancestor_of(real_p, bad):
            raise ValueError(f"Refused ancestor of protected directory as project workspace: {cleaned}")

    # Also block any ancestor of home_real (e.g. `/Users`) or any explicitly protected file path
    if _is_ancestor_of(real_p, home_real):
        raise ValueError(f"Refused ancestor of home directory as project workspace: {cleaned}")

    prot_list = [os.path.realpath(os.path.abspath(os.path.expanduser(p))) for p in protected_paths if p]
    for pp in prot_list:
        if _is_ancestor_of(real_p, pp):
            raise ValueError(f"Refused ancestor of protected Fulcrum path as project workspace: {cleaned}")

    hit = check_protected_file_path(real_p, protected_paths)
    if hit:
        raise ValueError(f"Protected path blocked by L3 guardrail ({hit[0]}): {cleaned}")

    if require_exists and not os.path.isdir(real_p):
        raise ValueError(f"Project workspace directory does not exist: {cleaned}")
    return expanded


def detect_git_toplevel(path: str) -> str:
    """Returns the realpath of the enclosing Git repository root, or '' if not a Git repo."""
    if not path or not os.path.isdir(path):
        return ""
    try:
        proc = subprocess.run(
            ["git", "-C", path, "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=3.0,
        )
        if proc.returncode == 0:
            top = (proc.stdout or "").strip()
            if top and os.path.isdir(top):
                return os.path.realpath(top)
    except Exception:
        pass
    return ""


def inspect_workspace_git(path: str) -> Dict[str, Any]:
    """Probes local directory existence, Git root, and active branch (fast, read-only)."""
    expanded = os.path.abspath(os.path.expanduser(path)) if path else ""
    exists = bool(expanded and os.path.isdir(expanded))
    if not exists:
        return {"path": expanded, "exists": False, "is_git": False, "git_root": "", "branch": ""}
    git_root = detect_git_toplevel(expanded)
    branch = ""
    if git_root:
        try:
            proc = subprocess.run(
                ["git", "-C", expanded, "rev-parse", "--abbrev-ref", "HEAD"],
                capture_output=True,
                text=True,
                timeout=3.0,
            )
            if proc.returncode == 0:
                branch = (proc.stdout or "").strip()
        except Exception:
            branch = ""
    return {
        "path": expanded,
        "exists": True,
        "is_git": bool(git_root),
        "git_root": git_root,
        "branch": branch,
    }


@dataclass
class ProjectWorkspaceConfig:
    """A single local directory or Git repository bound to a Fulcrum Project."""

    path: str
    label: str = ""
    primary: bool = False
    access: str = "read_write"  # read_write | read_only
    default_branch: str = ""

    @property
    def resolved_path(self) -> str:
        return os.path.abspath(os.path.expanduser(self.path))

    @property
    def display_label(self) -> str:
        return self.label or os.path.basename(os.path.normpath(self.resolved_path)) or self.path

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "path": self.path,
            "label": self.label,
            "primary": bool(self.primary),
            "access": self.access,
        }
        if self.default_branch:
            out["default_branch"] = self.default_branch
        return out


@dataclass
class ProjectConfig:
    """First-class Fulcrum Project grouping one or more related workspaces & conventions."""

    id: str
    name: str = ""
    description: str = ""
    notes: str = ""
    workspaces: List[ProjectWorkspaceConfig] = field(default_factory=list)
    default_agent: str = ""
    default_checks: List[str] = field(default_factory=list)
    domains: List[str] = field(default_factory=list)
    enabled: bool = True

    @property
    def display_name(self) -> str:
        return self.name or self.id

    @property
    def primary_workspace(self) -> Optional[ProjectWorkspaceConfig]:
        for ws in self.workspaces:
            if ws.primary:
                return ws
        return self.workspaces[0] if self.workspaces else None

    @property
    def has_writable_workspace(self) -> bool:
        return any(ws.access == "read_write" for ws in self.workspaces)

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "name": self.name or self.id,
            "description": self.description,
            "notes": self.notes,
            "workspaces": [ws.to_dict() for ws in self.workspaces],
            "default_agent": self.default_agent,
            "default_checks": list(self.default_checks),
            "domains": list(self.domains),
            "enabled": bool(self.enabled),
        }
        return out

    def to_api_dict(self, *, inspect_git: bool = False) -> Dict[str, Any]:
        ws_list: List[Dict[str, Any]] = []
        for ws in self.workspaces:
            row = ws.to_dict()
            row["resolved_path"] = ws.resolved_path
            row["display_label"] = ws.display_label
            if inspect_git:
                info = inspect_workspace_git(ws.resolved_path)
                row["exists"] = info["exists"]
                row["is_git"] = info["is_git"]
                row["git_root"] = info["git_root"]
                row["branch"] = info["branch"]
            ws_list.append(row)
        return {
            "id": self.id,
            "name": self.display_name,
            "description": self.description,
            "notes": self.notes,
            "workspaces": ws_list,
            "primary_path": self.primary_workspace.resolved_path if self.primary_workspace else "",
            "has_writable": self.has_writable_workspace,
            "default_agent": self.default_agent,
            "default_checks": list(self.default_checks),
            "domains": list(self.domains),
            "enabled": bool(self.enabled),
        }


def parse_projects_dict(
    raw: Any,
    *,
    data_dir: str = "",
    protected_paths: Iterable[str] = (),
    strict_paths: bool = False,
) -> Dict[str, ProjectConfig]:
    """Parses `config['projects']` cleanly (supporting both `workspaces: [...]` and shorthand `path: '...'`)."""
    if not raw:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("config.projects must be an object mapping project_id -> project definition")

    out: Dict[str, ProjectConfig] = {}
    for raw_pid, val in raw.items():
        if not isinstance(val, dict):
            continue
        pid = normalize_project_id(raw_pid)
        raw_ws_list = val.get("workspaces")
        ws_items: List[ProjectWorkspaceConfig] = []
        if isinstance(raw_ws_list, list):
            for entry in raw_ws_list:
                if isinstance(entry, str) and entry.strip():
                    entry = {"path": entry.strip()}
                if not isinstance(entry, dict):
                    continue
                p_raw = str(entry.get("path") or "").strip()
                if not p_raw:
                    continue
                if strict_paths:
                    validate_project_path(
                        p_raw,
                        data_dir=data_dir,
                        protected_paths=protected_paths,
                        require_exists=False,
                    )
                ws_items.append(
                    ProjectWorkspaceConfig(
                        path=p_raw,
                        label=str(entry.get("label") or "").strip(),
                        primary=bool(entry.get("primary", False)),
                        access=normalize_workspace_access(str(entry.get("access") or "read_write")),
                        default_branch=str(entry.get("default_branch") or "").strip(),
                    )
                )
        elif val.get("path"):
            p_raw = str(val.get("path") or "").strip()
            if p_raw:
                if strict_paths:
                    validate_project_path(
                        p_raw,
                        data_dir=data_dir,
                        protected_paths=protected_paths,
                        require_exists=False,
                    )
                ws_items.append(
                    ProjectWorkspaceConfig(
                        path=p_raw,
                        label=str(val.get("label") or pid).strip(),
                        primary=True,
                        access=normalize_workspace_access(str(val.get("access") or "read_write")),
                        default_branch=str(val.get("default_branch") or "").strip(),
                    )
                )

        # Deduplicate workspaces by realpath and guarantee exactly one primary when non-empty
        deduped: List[ProjectWorkspaceConfig] = []
        seen_real: set[str] = set()
        for ws in ws_items:
            rp = os.path.realpath(ws.resolved_path)
            if rp in seen_real:
                continue
            seen_real.add(rp)
            deduped.append(ws)
        if deduped:
            primaries = [w for w in deduped if w.primary]
            if not primaries:
                deduped[0].primary = True
            elif len(primaries) > 1:
                for extra in primaries[1:]:
                    extra.primary = False

        raw_checks = val.get("default_checks") or []
        checks = [str(c).strip() for c in raw_checks if str(c).strip()] if isinstance(raw_checks, list) else []
        raw_domains = val.get("domains") or []
        if isinstance(raw_domains, str):
            domains = [d.strip() for d in raw_domains.split(",") if d.strip()]
        elif isinstance(raw_domains, list):
            domains = [str(d).strip() for d in raw_domains if str(d).strip()]
        else:
            domains = []

        out[pid] = ProjectConfig(
            id=pid,
            name=str(val.get("name") or pid).strip(),
            description=str(val.get("description") or "").strip(),
            notes=str(val.get("notes") or "").strip(),
            workspaces=deduped,
            default_agent=str(val.get("default_agent") or "").strip().lower(),
            default_checks=checks,
            domains=domains,
            enabled=bool(val.get("enabled", True)),
        )
    return out


def collect_project_repo_lookup(
    projects: Dict[str, ProjectConfig],
    *,
    include_readonly: bool = False,
) -> Dict[str, List[str]]:
    """Builds a lookup map (`project_id`/`label`/`basename` -> candidate directory paths) for WorktreeManager."""
    mapping: Dict[str, List[str]] = {}
    for pid, proj in (projects or {}).items():
        if not proj.enabled:
            continue
        for ws in proj.workspaces:
            if not include_readonly and ws.access == "read_only":
                continue
            rp = ws.resolved_path
            keys = [pid, proj.name.strip().lower(), ws.label.strip().lower(), os.path.basename(os.path.normpath(rp)).lower()]
            for k in keys:
                if not k:
                    continue
                bucket = mapping.setdefault(k, [])
                if rp not in bucket:
                    bucket.append(rp)
    return mapping


def is_path_within_projects(
    path: str,
    projects: Dict[str, ProjectConfig],
    *,
    require_writable: bool = False,
) -> bool:
    """Returns True if `path` equals or sits inside an enabled registered project workspace."""
    if not path or not projects:
        return False
    target = os.path.realpath(os.path.abspath(os.path.expanduser(path)))
    for proj in projects.values():
        if not proj.enabled:
            continue
        for ws in proj.workspaces:
            if require_writable and ws.access == "read_only":
                continue
            root = os.path.realpath(ws.resolved_path)
            try:
                if os.path.commonpath([root, target]) == root:
                    return True
            except ValueError:
                continue
    return False


def is_path_in_readonly_project(path: str, projects: Dict[str, ProjectConfig]) -> bool:
    """Returns True if `path` belongs to any registered `read_only` project workspace (and not a writable one)."""
    if not path or not projects:
        return False
    target = os.path.realpath(os.path.abspath(os.path.expanduser(path)))
    in_ro = False
    for proj in projects.values():
        if not proj.enabled:
            continue
        for ws in proj.workspaces:
            root = os.path.realpath(ws.resolved_path)
            try:
                matched = os.path.commonpath([root, target]) == root
            except ValueError:
                matched = False
            if matched:
                if ws.access == "read_write":
                    return False
                in_ro = True
    return in_ro


def resolve_project_execution_plan(
    projects: Dict[str, ProjectConfig],
    *,
    project_id: str = "",
    linked_projects: Sequence[str] = (),
    is_write_task: bool = True,
    data_dir: str = "",
    protected_paths: Iterable[str] = (),
) -> Dict[str, Any]:
    """Resolves target workspaces, multi-repo Git isolation targets, and inherited defaults for a dispatch."""
    ordered_ids: List[str] = []
    if project_id:
        pid = normalize_project_id(project_id)
        if pid not in projects or not projects[pid].enabled:
            raise KeyError(f"Unknown or disabled project: {project_id}")
        ordered_ids.append(pid)
    for raw_lp in linked_projects or ():
        if not str(raw_lp or "").strip():
            continue
        lp = normalize_project_id(raw_lp)
        if lp not in projects or not projects[lp].enabled:
            raise KeyError(f"Unknown or disabled linked project: {raw_lp}")
        if lp not in ordered_ids:
            ordered_ids.append(lp)

    if not ordered_ids:
        return {
            "project_id": "",
            "linked_projects": [],
            "primary_path": "",
            "writable_git_repos": [],
            "writable_plain_dirs": [],
            "readonly_dirs": [],
            "default_agent": "",
            "default_checks": [],
            "domains": [],
            "notes_sections": [],
            "all_readonly": False,
        }

    primary_proj = projects[ordered_ids[0]]
    primary_ws = primary_proj.primary_workspace
    primary_path = primary_ws.resolved_path if primary_ws else ""

    writable_git_repos: List[Tuple[str, str, str]] = []  # (git_root, default_branch, label)
    writable_plain_dirs: List[Tuple[str, str]] = []      # (dir_path, label)
    readonly_dirs: List[Tuple[str, str]] = []            # (dir_path, label)
    seen_git_roots: set[str] = set()
    seen_dirs: set[str] = set()
    merged_checks: List[str] = []
    merged_domains: List[str] = []
    notes_sections: List[str] = []

    for idx, pid in enumerate(ordered_ids):
        proj = projects[pid]
        role_tag = "主项目" if idx == 0 else "关联项目"
        if proj.notes or proj.description:
            header = f"[{role_tag}: {proj.display_name} (`{pid}`)]"
            body_parts = [p for p in (proj.description, proj.notes) if p]
            notes_sections.append(f"{header}\n" + "\n".join(body_parts))
        for d in proj.domains:
            if d not in merged_domains:
                merged_domains.append(d)
        if idx == 0:
            for c in proj.default_checks:
                if c not in merged_checks:
                    merged_checks.append(c)

        for ws in proj.workspaces:
            validate_project_path(
                ws.resolved_path,
                data_dir=data_dir,
                protected_paths=protected_paths,
                require_exists=True,
            )
            rp = os.path.realpath(ws.resolved_path)
            lbl = f"{pid}/{ws.display_label}"
            if not is_write_task or ws.access == "read_only":
                if rp not in seen_dirs:
                    seen_dirs.add(rp)
                    readonly_dirs.append((ws.resolved_path, lbl))
                continue
            # Writable workspace during a write task: isolate every Git repository in its own Worktree!
            git_root = detect_git_toplevel(ws.resolved_path)
            if git_root:
                if git_root not in seen_git_roots:
                    seen_git_roots.add(git_root)
                    writable_git_repos.append((git_root, ws.default_branch, lbl))
            else:
                if rp not in seen_dirs:
                    seen_dirs.add(rp)
                    writable_plain_dirs.append((ws.resolved_path, lbl))

    all_readonly = is_write_task and not writable_git_repos and not writable_plain_dirs and bool(readonly_dirs)
    return {
        "project_id": ordered_ids[0],
        "linked_projects": ordered_ids[1:],
        "primary_path": primary_path,
        "writable_git_repos": writable_git_repos,
        "writable_plain_dirs": writable_plain_dirs,
        "readonly_dirs": readonly_dirs,
        "default_agent": primary_proj.default_agent,
        "default_checks": merged_checks,
        "domains": merged_domains,
        "notes_sections": notes_sections,
        "all_readonly": all_readonly,
    }


def format_projects_catalog_for_chief(projects: Dict[str, ProjectConfig]) -> str:
    """Compact registered-projects catalog injected into Chief's SHA-1-deduped live digest."""
    enabled = [p for p in (projects or {}).values() if p.enabled]
    if not enabled:
        return ""
    lines = ["Registered Projects (use `project` / `linked_projects` when dispatching):"]
    for proj in enabled[:20]:
        ws_parts: List[str] = []
        for ws in proj.workspaces[:6]:
            acc = "ro" if ws.access == "read_only" else "rw"
            star = "*" if ws.primary else ""
            ws_parts.append(f"{ws.display_label}{star}={ws.resolved_path}[{acc}]")
        desc = f" — {proj.description[:90]}" if proj.description else ""
        chk = f" (checks: {', '.join(proj.default_checks[:2])})" if proj.default_checks else ""
        lines.append(f"- Project `{proj.id}` ({proj.display_name}){desc}: " + "; ".join(ws_parts) + chk)
    return "\n".join(lines)


def format_project_leader_charter_block(project: ProjectConfig) -> str:
    """Context block injected into a dedicated `owner:project:<id>` Leader shard."""
    lines = [
        f"\n\n[Active Project Context: {project.display_name} (`{project.id}`)]",
        "You are operating inside this project's dedicated Leader workspace.",
    ]
    if project.description:
        lines.append(f"- Description: {project.description}")
    if project.workspaces:
        lines.append("- Bound Workspaces:")
        for ws in project.workspaces:
            acc = "read-only" if ws.access == "read_only" else "read-write"
            star = " (primary)" if ws.primary else ""
            br = f" · base={ws.default_branch}" if ws.default_branch else ""
            lines.append(f"  - `{ws.display_label}`{star}: `{ws.resolved_path}` [{acc}{br}]")
    if project.default_agent:
        lines.append(f"- Default Agent: `{project.default_agent}`")
    if project.domains:
        lines.append(f"- Domains: `{', '.join(project.domains)}`")
    if project.default_checks:
        lines.append(f"- Default Required Checks: `{'; '.join(project.default_checks)}`")
    if project.notes:
        lines.append(f"- Project Notes:\n{project.notes[:1200]}")
    lines.append(
        f'When directly dispatching work for this project, include `"project":"{project.id}"` '
        '(and optional `"linked_projects":["..."]` when the task spans multiple registered projects).'
    )
    return "\n".join(lines)


def format_worker_project_block(
    plan: Dict[str, Any],
    *,
    worktrees: Optional[Dict[str, Dict[str, str]]] = None,
) -> str:
    """Context block prepended to a Worker prompt when executing with project/multi-workspace targets."""
    if not plan or not plan.get("project_id"):
        return ""
    lines = [f"[Project Scope: `{plan['project_id']}`" + (
        f" + linked `{', '.join(plan['linked_projects'])}`" if plan.get("linked_projects") else ""
    ) + "]"]
    wt_map = worktrees or {}
    if wt_map:
        lines.append("Isolated Git Worktrees (edit ONLY inside these worktree paths; never touch main/master checkouts):")
        for rname, info in wt_map.items():
            lines.append(
                f"- `{rname}`: worktree=`{info.get('worktree_path', '')}` · branch=`{info.get('branch', '')}` "
                f"(source repo: `{info.get('repo_path', '')}`)"
            )
    if plan.get("writable_plain_dirs"):
        lines.append("Writable Non-Git Directories:")
        for dpath, lbl in plan["writable_plain_dirs"]:
            lines.append(f"- `{lbl}`: `{dpath}`")
    if plan.get("readonly_dirs"):
        lines.append("Read-Only Reference Workspaces (DO NOT modify files inside these paths):")
        for dpath, lbl in plan["readonly_dirs"]:
            lines.append(f"- `{lbl}`: `{dpath}`")
    if plan.get("notes_sections"):
        lines.append("\nProject Guidelines:")
        lines.extend(plan["notes_sections"])
    return "\n".join(lines)


def pick_native_directory(
    *,
    prompt: str = "选择项目目录",
    initial_dir: str = "",
    timeout: float = 120.0,
) -> Dict[str, Any]:
    """Opens the OS-native folder chooser dialog (macOS Finder / Linux zenity|kdialog), single-flight protected."""
    if not _PICKER_LOCK.acquire(blocking=False):
        return {"ok": False, "busy": True, "error": "目录选择窗口已打开"}
    try:
        start = os.path.abspath(os.path.expanduser(initial_dir)) if initial_dir else ""
        if start and not os.path.isdir(start):
            start = ""

        if sys.platform == "darwin":
            osa = shutil.which("osascript")
            if not osa:
                return {"ok": False, "unsupported": True, "error": "osascript unavailable"}
            if start:
                script = (
                    "on run argv\n"
                    "  return POSIX path of (choose folder with prompt (item 1 of argv) default location (POSIX file (item 2 of argv)))\n"
                    "end run"
                )
                cmd = [osa, "-e", script, "--", prompt, start]
            else:
                script = (
                    "on run argv\n"
                    "  return POSIX path of (choose folder with prompt (item 1 of argv))\n"
                    "end run"
                )
                cmd = [osa, "-e", script, "--", prompt]
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired:
                return {"ok": False, "cancelled": True, "error": "timeout"}
            except OSError as exc:
                return {"ok": False, "unsupported": True, "error": str(exc)}
            if proc.returncode == 0:
                chosen = (proc.stdout or "").strip().rstrip("/") or "/"
                return {"ok": True, "path": chosen}
            err = (proc.stderr or "").strip()
            if "-128" in err or "User canceled" in err or "用户已取消" in err:
                return {"ok": False, "cancelled": True}
            return {"ok": False, "unsupported": True, "error": err or f"osascript exit {proc.returncode}"}

        zenity = shutil.which("zenity")
        if zenity and (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
            cmd = [zenity, "--file-selection", "--directory", f"--title={prompt}"]
            if start:
                cmd.append(f"--filename={start.rstrip('/')}/")
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired:
                return {"ok": False, "cancelled": True, "error": "timeout"}
            if proc.returncode == 0 and (proc.stdout or "").strip():
                return {"ok": True, "path": proc.stdout.strip()}
            if proc.returncode == 1:
                return {"ok": False, "cancelled": True}
            return {"ok": False, "unsupported": True, "error": (proc.stderr or "").strip()}

        kdialog = shutil.which("kdialog")
        if kdialog and (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
            cmd = [kdialog, "--getexistingdirectory", start or os.path.expanduser("~"), "--title", prompt]
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired:
                return {"ok": False, "cancelled": True, "error": "timeout"}
            if proc.returncode == 0 and (proc.stdout or "").strip():
                return {"ok": True, "path": proc.stdout.strip()}
            return {"ok": False, "cancelled": True}

        return {"ok": False, "unsupported": True, "error": "no_native_picker"}
    finally:
        _PICKER_LOCK.release()


def browse_local_directories(
    raw_path: str = "",
    *,
    fallback_root: str = "",
    data_dir: str = "",
    protected_paths: Iterable[str] = (),
) -> Dict[str, Any]:
    """Lists immediate subdirectories for the fallback picker while blocking protected/sensitive directories."""
    notice = ""
    home_real = os.path.realpath(os.path.expanduser("~"))
    forbidden_sub = [r for r in _forbidden_system_roots(data_dir) if r not in ("/", home_real)]

    if (raw_path or "").strip():
        candidate = os.path.abspath(os.path.expanduser(raw_path.strip()))
        if not os.path.isdir(candidate):
            notice = f"目录不存在：{raw_path.strip()}，已回到默认目录"
            target = os.path.abspath(os.path.expanduser(fallback_root)) if fallback_root else home_real
        else:
            cand_real = os.path.realpath(candidate)
            if any(_is_ancestor_of(bad, cand_real) for bad in forbidden_sub) or check_protected_file_path(cand_real, protected_paths):
                raise ValueError(f"禁止浏览受保护目录：{raw_path.strip()}")
            target = candidate
    else:
        target = os.path.abspath(os.path.expanduser(fallback_root)) if fallback_root else home_real

    if not os.path.isdir(target):
        target = home_real
    real_t = os.path.realpath(target)
    parent = os.path.dirname(real_t) if real_t not in ("/", home_real) else ""
    dirs: List[Dict[str, Any]] = []
    try:
        entries = sorted(os.listdir(real_t), key=lambda s: s.lower())
    except OSError:
        entries = []
    for name in entries:
        if name.startswith("."):
            continue
        full = os.path.join(real_t, name)
        if not os.path.isdir(full):
            continue
        full_real = os.path.realpath(full)
        if any(_is_ancestor_of(bad, full_real) for bad in forbidden_sub):
            continue
        dirs.append(
            {
                "name": name,
                "path": full,
                "is_git": os.path.exists(os.path.join(full, ".git")),
            }
        )
        if len(dirs) >= 200:
            break
    return {
        "path": real_t,
        "parent": parent,
        "is_git": bool(detect_git_toplevel(real_t)),
        "notice": notice,
        "dirs": dirs,
    }


def derive_unique_project_id(raw_path: str, existing_ids: Iterable[str]) -> str:
    """Derives a clean, collision-free project slug from a directory basename."""
    base_name = os.path.basename(os.path.normpath(os.path.abspath(os.path.expanduser(raw_path))))
    try:
        stem = normalize_project_id(base_name)
    except ValueError:
        stem = "project"
    taken = {str(x).lower() for x in existing_ids}
    if stem not in taken:
        return stem
    idx = 2
    while f"{stem}-{idx}" in taken:
        idx += 1
    return f"{stem}-{idx}"


def format_projects_markdown(projects: Dict[str, ProjectConfig]) -> str:
    """Formats a 0-Token `/projects` Markdown summary for chat & IM."""
    if not projects:
        return (
            "### 📁 已注册项目（0）\n"
            "- 当前尚未注册项目工作区。\n"
            "- 可在 Web 左侧 **「📁 项目 → ＋ 新建项目」** 添加，或在终端执行：`fulcrum project add <id> <本地路径>`。"
        )
    lines = [f"### 📁 已注册项目（{len(projects)}）"]
    for pid, proj in projects.items():
        st = "" if proj.enabled else "（已停用）"
        desc = f" — {proj.description}" if proj.description else ""
        lines.append(f"- **`{pid}`** · {proj.display_name}{st}{desc}")
        for ws in proj.workspaces:
            info = inspect_workspace_git(ws.resolved_path)
            git_tag = f"git:{info['branch'] or 'HEAD'}" if info["is_git"] else ("dir" if info["exists"] else "missing")
            acc = "只读" if ws.access == "read_only" else "读写"
            star = "★ " if ws.primary else ""
            lines.append(f"  - {star}`{ws.display_label}` (`{ws.resolved_path}`) [{git_tag} · {acc}]")
        if proj.default_checks:
            lines.append(f"  - 默认验收：`{'; '.join(proj.default_checks)}`")
    lines.append("\n💡 直接在对话里提项目名即可指派，或用 `fulcrum chat --project <id>` 进入该项目专属工作空间。")
    return "\n".join(lines)
