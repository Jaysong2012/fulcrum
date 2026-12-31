"""Layer 3 Write-Task Machine Verification Gate (`required_checks`), hygiene presets, SHA evidence & failure extraction."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import os
import re
import subprocess
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from fulcrum.core.guardrails import check_dangerous_command, redact_secrets
from fulcrum.core.runtime import kill_process_group

DEFAULT_CHECK_TIMEOUT_SEC = 120.0
MAX_CHECK_REPAIR_ROUNDS = 2
MAX_TAIL_CHARS = 1500
_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")

CHECK_PRESETS = ("@python-syntax-hygiene", "@java-diff-hygiene")

_SENSITIVE_ENV_KEY_RE = re.compile(
    r"(?:API[_-]?KEY|SECRET|TOKEN|PASSWORD|PASSWD|CREDENTIAL|AUTH|PRIVATE[_-]?KEY|COOKIE|SESSION[_-]?KEY|BEARER|WEBHOOK)",
    re.IGNORECASE,
)
_SENSITIVE_ENV_PREFIXES = (
    "ANTHROPIC_",
    "OPENAI_",
    "GEMINI_",
    "GOOGLE_API_",
    "AWS_SECRET",
    "AWS_SESSION",
    "AWS_ACCESS_KEY",
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GITLAB_TOKEN",
    "FULCRUM_WEB_TOKEN",
)

_FAILURE_SIGNAL_RE = re.compile(
    r"(?:Traceback \(most recent call last\)|^\s*FAIL:|^\s*ERROR:|^\s*FAILED\b|AssertionError|TypeError|ValueError|"
    r"SyntaxError|ImportError|ModuleNotFoundError|AttributeError|KeyError|RuntimeError|\[ERROR\]|"
    r"Tests run:.*Failures:\s*[1-9]|Tests run:.*Errors:\s*[1-9]|compilation failure|exit code [1-9]|"
    r"Timed out after|Cancelled by emergency stop|Hygiene violations)",
    re.IGNORECASE,
)

_JAVA_HYGIENE_RULES: Tuple[Tuple[str, re.Pattern], ...] = (
    ("System.out/err debug print", re.compile(r"\bSystem\.(?:out|err)\.(?:print|println|printf)\s*\(")),
    ("printStackTrace() call", re.compile(r"\.printStackTrace\s*\(\s*\)")),
    ("wildcard import", re.compile(r"^\s*import\s+(?:static\s+)?[A-Za-z0-9_.]+\.\*\s*;")),
    ("empty catch block", re.compile(r"\bcatch\s*\([^)]+\)\s*\{\s*\}")),
)


@dataclass(frozen=True)
class CheckResult:
    """Result of executing a single `required_checks` shell or built-in hygiene command."""

    command: str
    exit_code: int
    passed: bool
    timed_out: bool
    output_tail: str
    duration_sec: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class GitCheckSnapshot:
    """Fail-Closed Git repository snapshot capturing 40-char HEAD SHA and clean worktree status."""

    is_git_repo: bool
    commit_sha: str
    worktree_clean: bool
    dirty_lines: Tuple[str, ...] = ()
    error: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "is_git_repo": self.is_git_repo,
            "commit_sha": self.commit_sha,
            "worktree_clean": self.worktree_clean,
            "dirty_count": len(self.dirty_lines),
            "error": self.error,
        }


@dataclass(frozen=True)
class VerificationEvidence:
    """Full machine verification outcome with pre/post Git SHA stability & formatted CR evidence."""

    all_passed: bool
    results: List[CheckResult] = field(default_factory=list)
    pre_snapshot: Optional[GitCheckSnapshot] = None
    post_snapshot: Optional[GitCheckSnapshot] = None
    presets_applied: List[str] = field(default_factory=list)

    @property
    def commit_sha(self) -> str:
        if self.post_snapshot and _COMMIT_SHA_RE.fullmatch(self.post_snapshot.commit_sha):
            return self.post_snapshot.commit_sha
        return ""

    @property
    def worktree_clean(self) -> bool:
        return bool(self.post_snapshot and self.post_snapshot.is_git_repo and self.post_snapshot.worktree_clean)

    @property
    def head_stable(self) -> bool:
        if not (self.pre_snapshot and self.post_snapshot):
            return False
        return bool(
            _COMMIT_SHA_RE.fullmatch(self.pre_snapshot.commit_sha)
            and self.pre_snapshot.commit_sha == self.post_snapshot.commit_sha
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "all_passed": self.all_passed,
            "commit_sha": self.commit_sha,
            "worktree_clean": self.worktree_clean,
            "head_stable": self.head_stable,
            "presets_applied": list(self.presets_applied),
            "results": [r.to_dict() for r in self.results],
            "pre_snapshot": self.pre_snapshot.to_dict() if self.pre_snapshot else None,
            "post_snapshot": self.post_snapshot.to_dict() if self.post_snapshot else None,
        }


def normalize_required_checks(raw: Any) -> List[str]:
    """Validates and normalizes an optional `required_checks` list into non-empty command strings."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError("required_checks must be a list of nonempty command strings")
    out: List[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise ValueError("required_checks must contain nonempty command strings")
        out.append(item.strip())
    return out


def detect_default_check_presets(repo_path: str) -> List[str]:
    """Auto-detects lightweight (~1-2s) static hygiene presets matching a repository's language stack."""
    if not repo_path or not os.path.isdir(repo_path):
        return []
    presets: List[str] = []
    has_java = any(
        os.path.isfile(os.path.join(repo_path, marker))
        for marker in ("pom.xml", "build.gradle", "build.gradle.kts", "settings.gradle", "settings.gradle.kts")
    )
    has_python = any(
        os.path.isfile(os.path.join(repo_path, marker))
        for marker in ("pyproject.toml", "setup.py", "setup.cfg", "requirements.txt")
    )
    if not has_python:
        try:
            has_python = any(fn.endswith(".py") for fn in os.listdir(repo_path))
        except OSError:
            has_python = False
    if has_python:
        presets.append("@python-syntax-hygiene")
    if has_java:
        presets.append("@java-diff-hygiene")
    return presets


def expand_check_presets(
    commands: Optional[Sequence[str]] = None,
    presets: Optional[Sequence[str]] = None,
) -> List[str]:
    """Combines optional presets + explicit commands in stable deduplicated order (presets first for fail-fast)."""
    ordered: List[str] = []
    seen = set()
    for group in (presets or (), commands or ()):
        for item in group:
            s = str(item or "").strip()
            if s and s not in seen:
                seen.add(s)
                ordered.append(s)
    return ordered


def build_sanitized_check_env(
    extra_secrets: Iterable[str] = (),
    *,
    base_env: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """
    Copies environment variables while stripping sensitive credential keys/values
    so verification commands run without leaking API keys, tokens, or passwords.
    """
    src = dict(os.environ if base_env is None else base_env)
    secret_vals = [str(s) for s in extra_secrets if str(s or "").strip() and len(str(s)) >= 6]
    safe: Dict[str, str] = {}
    for k, v in src.items():
        ku = k.upper()
        if _SENSITIVE_ENV_KEY_RE.search(k):
            continue
        if any(ku.startswith(prefix) for prefix in _SENSITIVE_ENV_PREFIXES):
            continue
        if secret_vals and any(sec in v for sec in secret_vals):
            continue
        safe[k] = v
    return safe


def _tail_text(text: str, *, max_chars: int = MAX_TAIL_CHARS, extra_secrets: Iterable[str] = ()) -> str:
    clean = redact_secrets(str(text or "").strip(), extra_secrets)
    if len(clean) <= max_chars:
        return clean
    return "...(truncated)\n" + clean[-(max_chars - 16) :]


def extract_failure_summary(
    raw_output: str,
    *,
    max_lines: int = 30,
    max_chars: int = 2200,
    extra_secrets: Iterable[str] = (),
) -> str:
    """Extracts high-signal failure lines (tracebacks, assertions, failed test names) instead of raw tail dumps."""
    clean = redact_secrets(str(raw_output or "").strip(), extra_secrets)
    if not clean:
        return ""
    lines = clean.splitlines()
    if len(lines) <= max_lines and len(clean) <= max_chars:
        return clean

    picked_indices = set()
    for idx, line in enumerate(lines):
        if _FAILURE_SIGNAL_RE.search(line):
            start = max(0, idx - 1)
            end = min(len(lines), idx + 5)
            for j in range(start, end):
                picked_indices.add(j)

    if not picked_indices:
        # Fallback to trailing lines when no known signature matched.
        selected = lines[-max_lines:]
    else:
        ordered = sorted(picked_indices)
        # Always include final 3 summary lines (e.g. "FAILED (failures=2)")
        for j in range(max(0, len(lines) - 3), len(lines)):
            if j not in picked_indices:
                ordered.append(j)
        selected = [lines[i] for i in ordered[:max_lines]]

    joined = "\n".join(selected).strip()
    if len(joined) > max_chars:
        joined = "...(truncated)\n" + joined[-(max_chars - 16) :]
    return joined


def _git_quick(cwd: str, *args: str, timeout: float = 10.0) -> Tuple[int, str, str]:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=timeout,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
            check=False,
        )
        return int(proc.returncode), proc.stdout or "", proc.stderr or ""
    except (OSError, subprocess.TimeoutExpired) as exc:
        return -1, "", str(exc)


def capture_git_check_snapshot(cwd: str, *, timeout: float = 10.0) -> GitCheckSnapshot:
    """Captures a Fail-Closed 40-char HEAD commit SHA and clean worktree check for `cwd`."""
    if not cwd or not os.path.isdir(cwd):
        return GitCheckSnapshot(is_git_repo=False, commit_sha="", worktree_clean=False, error="invalid_cwd")
    rc_top, out_top, err_top = _git_quick(cwd, "rev-parse", "--is-inside-work-tree", timeout=timeout)
    if rc_top != 0 or out_top.strip().lower() != "true":
        return GitCheckSnapshot(is_git_repo=False, commit_sha="", worktree_clean=False, error=err_top.strip() or "not_a_git_repo")
    rc_sha, out_sha, err_sha = _git_quick(cwd, "rev-parse", "HEAD", timeout=timeout)
    sha = out_sha.strip().lower()
    if rc_sha != 0 or not _COMMIT_SHA_RE.fullmatch(sha):
        return GitCheckSnapshot(is_git_repo=True, commit_sha="", worktree_clean=False, error=err_sha.strip() or "invalid_head_sha")
    rc_st, out_st, err_st = _git_quick(cwd, "status", "--porcelain", timeout=timeout)
    if rc_st != 0:
        return GitCheckSnapshot(is_git_repo=True, commit_sha=sha, worktree_clean=False, error=err_st.strip() or "git_status_failed")
    dirty = tuple(ln for ln in out_st.splitlines() if ln.strip())
    return GitCheckSnapshot(is_git_repo=True, commit_sha=sha, worktree_clean=(len(dirty) == 0), dirty_lines=dirty)


def _strip_java_comments(line: str, in_block: bool) -> Tuple[str, bool]:
    """Strips // and /* */ comments while preserving string literals to avoid false positives."""
    out: List[str] = []
    i = 0
    n = len(line)
    in_str = False
    while i < n:
        ch = line[i]
        nxt = line[i + 1] if i + 1 < n else ""
        if in_block:
            if ch == "*" and nxt == "/":
                in_block = False
                i += 2
            else:
                i += 1
            continue
        if in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and nxt == "/":
            break
        if ch == "/" and nxt == "*":
            in_block = True
            i += 2
            continue
        out.append(ch)
        i += 1
    return "".join(out), in_block


def run_python_syntax_hygiene(work_dir: str) -> CheckResult:
    """Fast built-in preset `@python-syntax-hygiene`: compiles modified/untracked .py files via py_compile."""
    started = time.monotonic()
    py_files: List[str] = []
    seen = set()
    rc, out, _ = _git_quick(work_dir, "status", "--porcelain", "--untracked-files=all")
    if rc == 0:
        for line in out.splitlines():
            if len(line) < 4:
                continue
            status_code = line[:2]
            if "D" in status_code:
                continue
            rel = line[3:].strip()
            if " -> " in rel:
                rel = rel.split(" -> ", 1)[1].strip()
            rel = rel.strip('"')
            if rel.endswith(".py"):
                full = os.path.join(work_dir, rel)
                if os.path.isfile(full) and full not in seen:
                    seen.add(full)
                    py_files.append(full)
    else:
        for root, dirs, files in os.walk(work_dir):
            dirs[:] = [d for d in dirs if d not in (".git", ".venv", "venv", "__pycache__", "node_modules")]
            for fn in files:
                if fn.endswith(".py"):
                    full = os.path.join(root, fn)
                    if full not in seen:
                        seen.add(full)
                        py_files.append(full)

    errors: List[str] = []
    for fp in sorted(py_files):
        try:
            with open(fp, "rb") as fh:
                src = fh.read()
            compile(src, fp, "exec")
        except SyntaxError as exc:
            rel = os.path.relpath(fp, work_dir)
            errors.append(f"{rel}:{exc.lineno or 0}: {exc.msg}")
        except OSError as exc:
            rel = os.path.relpath(fp, work_dir)
            errors.append(f"{rel}: {exc}")

    dur = round(max(0.0, time.monotonic() - started), 3)
    if errors:
        return CheckResult(
            command="@python-syntax-hygiene",
            exit_code=1,
            passed=False,
            timed_out=False,
            output_tail="Hygiene violations (Python syntax):\n" + "\n".join(errors[:25]),
            duration_sec=dur,
        )
    return CheckResult(
        command="@python-syntax-hygiene",
        exit_code=0,
        passed=True,
        timed_out=False,
        output_tail=f"OK: compiled {len(py_files)} modified Python file(s) with 0 syntax errors.",
        duration_sec=dur,
    )


def run_java_diff_hygiene(work_dir: str) -> CheckResult:
    """Fast built-in preset `@java-diff-hygiene`: checks added Java lines for debug prints, wildcard imports & empty catches."""
    started = time.monotonic()
    rc, diff_out, diff_err = _git_quick(work_dir, "diff", "--unified=0", "HEAD", "--", "*.java")
    if rc != 0:
        # Fallback to unstaged diff when repo has no commits yet
        rc, diff_out, diff_err = _git_quick(work_dir, "diff", "--unified=0", "--", "*.java")
    violations: List[str] = []
    cur_file = ""
    cur_line = 0
    in_block = False
    if rc == 0:
        for raw in diff_out.splitlines():
            if raw.startswith("+++ b/"):
                cur_file = raw[6:].strip()
                in_block = False
                continue
            if raw.startswith("@@ "):
                m = re.search(r"\+(\d+)", raw)
                cur_line = int(m.group(1)) if m else 0
                in_block = False
                continue
            if raw.startswith("+") and not raw.startswith("+++"):
                code_line, in_block = _strip_java_comments(raw[1:], in_block)
                for label, pat in _JAVA_HYGIENE_RULES:
                    if pat.search(code_line):
                        violations.append(f"{cur_file}:{cur_line}: {label} -> {raw[1:].strip()[:100]}")
                cur_line += 1
    dur = round(max(0.0, time.monotonic() - started), 3)
    if rc != 0 and not diff_out:
        return CheckResult(
            command="@java-diff-hygiene",
            exit_code=0,
            passed=True,
            timed_out=False,
            output_tail=f"Skipped (not a git repo or no diff: {diff_err.strip()[:120]})",
            duration_sec=dur,
        )
    if violations:
        return CheckResult(
            command="@java-diff-hygiene",
            exit_code=1,
            passed=False,
            timed_out=False,
            output_tail="Hygiene violations (Java diff):\n" + "\n".join(violations[:25]),
            duration_sec=dur,
        )
    return CheckResult(
        command="@java-diff-hygiene",
        exit_code=0,
        passed=True,
        timed_out=False,
        output_tail="OK: Java diff hygiene passed with 0 violations.",
        duration_sec=dur,
    )


def _run_builtin_preset(cmd: str, work_dir: str) -> Optional[CheckResult]:
    if cmd == "@python-syntax-hygiene":
        return run_python_syntax_hygiene(work_dir)
    if cmd == "@java-diff-hygiene":
        return run_java_diff_hygiene(work_dir)
    return None


def run_required_checks(
    commands: List[str],
    work_dir: str,
    *,
    timeout_sec: float = DEFAULT_CHECK_TIMEOUT_SEC,
    extra_secrets: Iterable[str] = (),
    cancel_event: Optional[threading.Event] = None,
    on_proc_start: Optional[Callable[[subprocess.Popen], None]] = None,
    on_proc_end: Optional[Callable[[subprocess.Popen], None]] = None,
) -> Tuple[bool, List[CheckResult]]:
    """
    Executes each command (or built-in `@*-hygiene` preset) in `work_dir` inside an isolated process group,
    enforces per-command timeout with `kill_process_group`, strips sensitive env vars, redacts outputs,
    and responds immediately to `cancel_event` / subprocess registration callbacks for emergency stops.
    """
    cmds = normalize_required_checks(commands)
    if not cmds:
        return True, []
    secrets_tuple = tuple(str(s) for s in extra_secrets if str(s or "").strip())
    safe_env = build_sanitized_check_env(secrets_tuple)
    per_cmd_timeout = max(0.05, float(timeout_sec or DEFAULT_CHECK_TIMEOUT_SEC))
    results: List[CheckResult] = []
    all_passed = True

    for cmd in cmds:
        if cancel_event is not None and cancel_event.is_set():
            all_passed = False
            results.append(
                CheckResult(
                    command=cmd,
                    exit_code=-1,
                    passed=False,
                    timed_out=False,
                    output_tail="[Cancelled by emergency stop]",
                    duration_sec=0.0,
                )
            )
            break

        preset_res = _run_builtin_preset(cmd, work_dir)
        if preset_res is not None:
            if not preset_res.passed:
                all_passed = False
            results.append(preset_res)
            continue

        # Defense-in-depth L3 guardrail on shell verification commands before spawning /bin/sh -c
        l3_hit = check_dangerous_command(cmd, cwd=work_dir)
        if l3_hit is not None:
            rule_id, snippet = l3_hit
            all_passed = False
            results.append(
                CheckResult(
                    command=cmd,
                    exit_code=-1,
                    passed=False,
                    timed_out=False,
                    output_tail=f"[L3 Guardrail Blocked: {rule_id}] {snippet}",
                    duration_sec=0.0,
                )
            )
            continue

        started = time.monotonic()
        timed_out = False
        cancelled = False
        exit_code = -1
        raw_output = ""
        proc: Optional[subprocess.Popen] = None
        try:
            proc = subprocess.Popen(
                ["/bin/sh", "-c", cmd],
                cwd=work_dir,
                env=safe_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
                start_new_session=True,
            )
            if on_proc_start is not None:
                try:
                    on_proc_start(proc)
                except Exception:
                    pass
            if cancel_event is not None and cancel_event.is_set():
                cancelled = True
                kill_process_group(proc.pid)
            try:
                stdout_data, _ = proc.communicate(timeout=per_cmd_timeout)
                raw_output = stdout_data or ""
                exit_code = int(proc.returncode if proc.returncode is not None else -1)
                if cancel_event is not None and cancel_event.is_set():
                    cancelled = True
                    exit_code = -1
                    raw_output = f"{raw_output}\n[Cancelled by emergency stop]".strip()
            except subprocess.TimeoutExpired as exc:
                timed_out = True
                exit_code = -1
                kill_process_group(proc.pid)
                try:
                    rem_out, _ = proc.communicate(timeout=1.5)
                except Exception:
                    rem_out = ""
                partial = exc.output or ""
                if isinstance(partial, bytes):
                    partial = partial.decode("utf-8", errors="replace")
                raw_output = f"{partial}{rem_out}\n[Timed out after {per_cmd_timeout:.1f}s; process group killed]".strip()
        except OSError as exc:
            raw_output = f"[Check launch error: {exc}]"
            exit_code = -1
        finally:
            if proc is not None:
                if proc.poll() is None:
                    kill_process_group(proc.pid)
                    try:
                        proc.wait(timeout=1.0)
                    except Exception:
                        pass
                if on_proc_end is not None:
                    try:
                        on_proc_end(proc)
                    except Exception:
                        pass

        duration = max(0.0, time.monotonic() - started)
        passed = (not timed_out) and (not cancelled) and (exit_code == 0)
        if not passed:
            all_passed = False
        summary_out = (
            _tail_text(raw_output, extra_secrets=secrets_tuple)
            if passed
            else extract_failure_summary(raw_output, max_chars=MAX_TAIL_CHARS, extra_secrets=secrets_tuple)
        )
        results.append(
            CheckResult(
                command=cmd,
                exit_code=exit_code,
                passed=passed,
                timed_out=timed_out,
                output_tail=summary_out,
                duration_sec=round(duration, 3),
            )
        )
        if cancelled:
            break

    return all_passed, results


def run_verification_suite(
    commands: List[str],
    work_dir: str,
    *,
    auto_presets: bool = False,
    timeout_sec: float = DEFAULT_CHECK_TIMEOUT_SEC,
    extra_secrets: Iterable[str] = (),
    cancel_event: Optional[threading.Event] = None,
    on_proc_start: Optional[Callable[[subprocess.Popen], None]] = None,
    on_proc_end: Optional[Callable[[subprocess.Popen], None]] = None,
) -> VerificationEvidence:
    """Runs pre-snapshot -> required_checks (+ optional auto hygiene presets) -> post-snapshot Fail-Closed evidence."""
    presets = detect_default_check_presets(work_dir) if auto_presets else []
    expanded = expand_check_presets(commands, presets)
    pre_snap = capture_git_check_snapshot(work_dir)
    passed, results = run_required_checks(
        expanded,
        work_dir,
        timeout_sec=timeout_sec,
        extra_secrets=extra_secrets,
        cancel_event=cancel_event,
        on_proc_start=on_proc_start,
        on_proc_end=on_proc_end,
    )
    post_snap = capture_git_check_snapshot(work_dir)
    return VerificationEvidence(
        all_passed=passed,
        results=results,
        pre_snapshot=pre_snap,
        post_snapshot=post_snap,
        presets_applied=presets,
    )


def format_required_checks_evidence(evidence: VerificationEvidence) -> str:
    """Formats compact SHA/cleanliness/checks evidence suitable for injection into downstream read-only CR workers."""
    parts: List[str] = []
    if evidence.commit_sha:
        parts.append(f"HEAD={evidence.commit_sha}")
    if evidence.post_snapshot and evidence.post_snapshot.is_git_repo:
        parts.append(f"worktree_clean={'true' if evidence.worktree_clean else 'false'}")
        parts.append(f"head_stable={'true' if evidence.head_stable else 'false'}")
    passed_n = sum(1 for r in evidence.results if r.passed)
    total_n = len(evidence.results)
    parts.append(f"checks={passed_n}/{total_n} ({'PASS' if evidence.all_passed else 'FAIL'})")
    header = " · ".join(parts)
    details = [
        f"- `{r.command}` -> {'PASS' if r.passed else ('TIMEOUT' if r.timed_out else 'FAIL')} (exit={r.exit_code}, {r.duration_sec:.2f}s)"
        for r in evidence.results
    ]
    return "\n".join([header, *details]) if details else header


def format_checks_report(
    results: List[CheckResult],
    *,
    evidence: Optional[VerificationEvidence] = None,
) -> str:
    """Formats verification check results (with optional Git SHA/cleanliness header) for final delivery reports."""
    if not results and evidence is None:
        return ""
    lines = ["### Machine Verification (`required_checks`)"]
    if evidence is not None and (evidence.commit_sha or (evidence.post_snapshot and evidence.post_snapshot.is_git_repo)):
        sha_str = evidence.commit_sha or "(unavailable)"
        lines.append(
            f"- Git Evidence: `HEAD={sha_str}` · `worktree_clean={'true' if evidence.worktree_clean else 'false'}`"
            + ("" if evidence.head_stable or not evidence.commit_sha else " · `head_changed_during_checks=true`")
        )
    for res in results:
        badge = "PASS" if res.passed else ("TIMEOUT" if res.timed_out else "FAIL")
        lines.append(f"- `{res.command}` -> **{badge}** (exit={res.exit_code}, {res.duration_sec:.2f}s)")
        if res.output_tail:
            lines.append(f"  ```text\n  {res.output_tail.replace(chr(10), chr(10) + '  ')}\n  ```")
    return "\n".join(lines)


def format_repair_prompt(
    results: List[CheckResult],
    repair_round: int,
    max_rounds: int = MAX_CHECK_REPAIR_ROUNDS,
) -> str:
    """Builds the same-session repair prompt injected when `required_checks` fails."""
    failed = [r for r in results if not r.passed]
    lines = [
        f"[Machine Verification Gate Failed — Auto-Repair Round {repair_round}/{max_rounds}]",
        "One or more `required_checks` commands failed in the target worktree. "
        "Inspect the extracted failure summary below, fix the root cause in place, and verify before replying:",
    ]
    for res in failed:
        status = "TIMEOUT" if res.timed_out else f"exit={res.exit_code}"
        lines.append(f"\n- Command: `{res.command}` ({status}, {res.duration_sec:.2f}s)")
        if res.output_tail:
            lines.append(f"  Failure summary:\n  ```text\n  {res.output_tail}\n  ```")
    return "\n".join(lines)


def format_circuit_breaker_context(
    results: List[CheckResult],
    max_rounds: int = MAX_CHECK_REPAIR_ROUNDS,
) -> str:
    """Formats the failure context surfaced in the task-scoped L2 Gate after exhausting repair rounds."""
    failed = [r for r in results if not r.passed]
    lines = [
        f"Write worker failed `required_checks` after {max_rounds} automatic repair rounds; circuit breaker tripped.",
    ]
    for res in failed:
        status = "TIMEOUT" if res.timed_out else f"exit={res.exit_code}"
        lines.append(f"- `{res.command}` ({status}): {res.output_tail[:400]}")
    return "\n".join(lines)
