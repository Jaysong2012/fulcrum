"""Layer 3 Write-Task Machine Verification Gate (`required_checks`) with process-group timeout & secret stripping."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import os
import re
import subprocess
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from fulcrum.core.guardrails import redact_secrets
from fulcrum.core.runtime import kill_process_group

DEFAULT_CHECK_TIMEOUT_SEC = 120.0
MAX_CHECK_REPAIR_ROUNDS = 2
MAX_TAIL_CHARS = 1500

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


@dataclass(frozen=True)
class CheckResult:
    """Result of executing a single `required_checks` shell verification command."""

    command: str
    exit_code: int
    passed: bool
    timed_out: bool
    output_tail: str
    duration_sec: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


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
    Executes each command in `work_dir` inside an isolated process group (`start_new_session=True`),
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
        results.append(
            CheckResult(
                command=cmd,
                exit_code=exit_code,
                passed=passed,
                timed_out=timed_out,
                output_tail=_tail_text(raw_output, extra_secrets=secrets_tuple),
                duration_sec=round(duration, 3),
            )
        )
        if cancelled:
            break

    return all_passed, results


def format_checks_report(results: List[CheckResult]) -> str:
    """Formats verification check results to append to a worker's final delivery report."""
    if not results:
        return ""
    lines = ["### Machine Verification (`required_checks`)"]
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
        "Inspect the failure summary below, fix the root cause in place, and verify before replying:",
    ]
    for res in failed:
        status = "TIMEOUT" if res.timed_out else f"exit={res.exit_code}"
        lines.append(f"\n- Command: `{res.command}` ({status}, {res.duration_sec:.2f}s)")
        if res.output_tail:
            lines.append(f"  Output tail:\n  ```text\n  {res.output_tail}\n  ```")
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
