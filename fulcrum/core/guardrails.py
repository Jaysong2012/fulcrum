"""Programmatic L3 Guardrails: secret redaction, file-tool protection & synchronous PreToolUse hooks."""

from __future__ import annotations

import json
import os
import re
import shlex
import stat
from typing import Any, Dict, Iterable, List, Optional, Tuple

# High-confidence secret token patterns redacted across all outbound text & telemetry streams
_SECRET_PATTERNS: Tuple[Tuple[str, re.Pattern], ...] = (
    ("anthropic_key", re.compile(r"\bsk-ant-[A-Za-z0-9_-]{16,}\b")),
    ("openai_key", re.compile(r"\bsk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{20,}\b")),
    ("github_pat", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b")),
    ("aws_access_key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("private_key_pem", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]{10,}?-----END [A-Z0-9 ]*PRIVATE KEY-----")),
)

# High-risk shell operations blocked programmatically under L3 guardrails
_DANGEROUS_CMD_RULES: Tuple[Tuple[str, re.Pattern], ...] = (
    (
        "force_push_protected_branch",
        re.compile(r"\bgit\s+push\b[^\n]*(?:--force(?:-with-lease)?|\s-f\b)[^\n]*\b(?:main|master)\b", re.I),
    ),
    (
        "destructive_root_or_home_rm",
        re.compile(r"\brm\s+-[a-zA-Z]*r[a-zA-Z]*f[a-zA-Z]*\s+(?:/(?:\s|$)|~(?:/|\s|$)|\$HOME(?:/|\s|$))"),
    ),
    (
        "read_fulcrum_secrets_file",
        re.compile(
            r"(?:cat|head|tail|less|more|grep|rg|python3?|node|awk|sed|cp|scp|curl)\s+[^\n]*"
            r"(?:\.fulcrum/(?:config|gateway_state)\.json|\.ssh/id_(?:rsa|ed25519|ecdsa|dsa))",
            re.I,
        ),
    ),
    (
        "pipe_remote_script_to_shell",
        re.compile(r"\b(?:curl|wget)\b[^\n|]*\|\s*(?:ba|z)?sh\b", re.I),
    ),
)

_SENSITIVE_FILE_SUFFIXES = (
    "/.claude/runtime_gateway_settings.json",
    "/.fulcrum/config.json",
    "/.fulcrum/gateway_state.json",
    "/.ssh/id_rsa",
    "/.ssh/id_ed25519",
    "/.ssh/id_ecdsa",
    "/.ssh/id_dsa",
)

VALID_PERMISSION_MODES = ("safe", "read_only", "full_auto")


def normalize_permission_mode(mode: Optional[str], default: str = "safe") -> str:
    m = (mode or "").strip().lower()
    if m in VALID_PERMISSION_MODES:
        return m
    return default


def redact_secrets(text: str, extra_secrets: Iterable[str] = ()) -> str:
    """
    Scrub recognized token formats and literal configured keys from outgoing text and logs.
    """
    if not text:
        return text
    out = text
    for secret in extra_secrets:
        s = str(secret or "").strip()
        if len(s) >= 8 and s in out:
            out = out.replace(s, "[REDACTED:L3_CONFIG_SECRET]")
    for label, pat in _SECRET_PATTERNS:
        out = pat.sub(f"[REDACTED:L3_{label.upper()}]", out)
    return out


# Only literal shell words are eligible for the global --config exception.
_LITERAL_WORD = r"""(?:[\w./:@%+=,~-]+|'[^'\n\r]*'|"[^"\\$`\n\r]*")"""
_LITERAL_COMMAND = re.compile(rf"[ \t]*{_LITERAL_WORD}(?:[ \t]+{_LITERAL_WORD})*[ \t]*")
_CLI_COMMANDS = {"status", "todo", "doctor", "goal", "decision", "dispatch", "worktree", "worktree-clean", "gateway"}


def _without_cli_config(command: str, config_path: str) -> str:
    if not config_path or not _LITERAL_COMMAND.fullmatch(command):
        return command
    words = shlex.split(command)
    if words[:3] in (["python", "-m", "fulcrum"], ["python3", "-m", "fulcrum"]):
        prefix = 3
    elif words[:1] == ["fulcrum"]:
        prefix = 1
    else:
        return command
    if len(words) < prefix + 3 or words[prefix] != "--config" or words[prefix + 2] not in _CLI_COMMANDS:
        return command
    if os.path.abspath(os.path.expanduser(words[prefix + 1])) != config_path:
        return command
    return " ".join(words[:prefix] + words[prefix + 2:])


def check_dangerous_command(
    command_text: str, protected_paths: Iterable[str] = (), *, cwd: str = ""
) -> Optional[Tuple[str, str]]:
    if not command_text:
        return None
    paths = list(protected_paths)
    # collect_protected_paths puts the configured CLI config first.
    inspected = _without_cli_config(command_text, paths[0] if paths else "")
    for rule_id, pat in _DANGEROUS_CMD_RULES:
        match = pat.search(inspected if rule_id == "read_fulcrum_secrets_file" else command_text)
        if match:
            return rule_id, match.group(0)[:140]
    if any(path and os.path.abspath(os.path.expanduser(path)) in inspected for path in paths):
        return "read_fulcrum_secrets_file", inspected.strip()[:140]
    if any(suffix in inspected for suffix in _SENSITIVE_FILE_SUFFIXES):
        return "read_fulcrum_secrets_file", inspected.strip()[:140]
    try:
        words = shlex.split(inspected)
    except ValueError:
        words = []
    if words:
        program = os.path.basename(words[0])
        args = words[1:]
        flags = "".join(a[1:] for a in args if a.startswith("-") and not a.startswith("--"))
        recursive = "r" in flags.lower() or "--recursive" in args
        forced = "f" in flags or "--force" in args
        destructive = (program == "rm" and recursive and forced) or (program == "find" and "-delete" in args)
        for arg in args:
            if not arg or arg.startswith("-"):
                continue
            path = os.path.join(cwd, os.path.expanduser(arg))
            if destructive and (arg.rstrip("/") in ("$HOME", "${HOME}") or
                                os.path.realpath(path) in ("/", os.path.realpath(os.path.expanduser("~")))):
                return "destructive_root_or_home_delete", inspected[:140]
            if ("/" in arg or os.path.lexists(path)) and check_protected_file_path(path, paths):
                return "read_fulcrum_secrets_file", inspected[:140]
    return None


def check_protected_file_path(
    candidate_path: str, protected_paths: Iterable[str] = ()
) -> Optional[Tuple[str, str]]:
    """Blocks direct file-tool access (Read/Edit/Write/file_change) to Fulcrum config & SSH private keys."""
    raw = str(candidate_path or "").strip()
    if not raw:
        return None
    expanded = os.path.abspath(os.path.expanduser(raw))
    actual = os.path.realpath(os.path.expanduser(raw))
    for path in (expanded, actual):
        if path.replace("\\", "/").endswith(_SENSITIVE_FILE_SUFFIXES):
            return "read_fulcrum_secrets_file", raw[:140]
    for protected in protected_paths:
        if protected and actual == os.path.realpath(os.path.expanduser(protected)):
            return "read_fulcrum_secrets_file", raw[:140]
    return None


def check_tool_invocation(
    tool_name: str,
    tool_input: Optional[Dict[str, Any]],
    protected_paths: Iterable[str] = (),
    *, cwd: str = "",
) -> Optional[Tuple[str, str]]:
    """Inspects both shell commands AND structured file-tool inputs against L3 guardrails."""
    inp = tool_input if isinstance(tool_input, dict) else {}
    cmd_str = str(inp.get("command") or inp.get("cmd") or "")
    if cmd_str:
        hit = check_dangerous_command(cmd_str, protected_paths=protected_paths, cwd=cwd)
        if hit:
            return hit

    for key in ("file_path", "path", "notebook_path", "target_file"):
        val = inp.get(key)
        if isinstance(val, str) and val.strip():
            hit = check_protected_file_path(os.path.join(cwd, os.path.expanduser(val)), protected_paths)
            if hit:
                return hit

    changes = inp.get("changes")
    if isinstance(changes, list):
        for ch in changes:
            if isinstance(ch, dict) and isinstance(ch.get("path"), str):
                hit = check_protected_file_path(os.path.join(cwd, os.path.expanduser(ch["path"])), protected_paths)
                if hit:
                    return hit
    return None


def collect_protected_paths(config: Any) -> List[str]:
    """Returns absolute paths of sensitive local Fulcrum files that agents must never read or overwrite."""
    paths: List[str] = []
    cfg_path = getattr(config, "config_path", "") or ""
    if cfg_path:
        paths.append(os.path.abspath(os.path.expanduser(cfg_path)))
    data_dir = getattr(config, "data_dir", "") or ""
    if data_dir:
        paths.append(os.path.abspath(os.path.join(os.path.expanduser(data_dir), "gateway_state.json")))
        paths.append(os.path.abspath(os.path.join(os.path.expanduser(data_dir), "config.json")))
    return list(dict.fromkeys(paths))


def write_claude_pretool_hook(claude_dir: str, protected_paths: Iterable[str] = ()) -> str:
    """
    Writes a self-contained stdlib Python PreToolUse hook into `<run_dir>/.claude/l3_pretool_hook.py`.
    Claude Code invokes this synchronously BEFORE executing any tool; exit code 2 blocks execution
    with zero race window.
    """
    os.makedirs(claude_dir, mode=0o700, exist_ok=True)
    hook_path = os.path.join(claude_dir, "l3_pretool_hook.py")
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    protected_json = json.dumps(list(protected_paths), ensure_ascii=False)
    script = (
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        f"sys.path.insert(0, {json.dumps(repo_root)})\n"
        "from fulcrum.core.guardrails import check_tool_invocation\n"
        "try:\n"
        "    payload = json.load(sys.stdin)\n"
        "except Exception:\n"
        "    sys.exit(0)\n"
        "if not isinstance(payload, dict):\n"
        "    sys.exit(0)\n"
        "tname = str(payload.get('tool_name') or '')\n"
        "tinput = payload.get('tool_input') if isinstance(payload.get('tool_input'), dict) else {}\n"
        f"hit = check_tool_invocation(tname, tinput, protected_paths={protected_json}, cwd=payload.get('cwd') or os.getcwd())\n"
        "if hit:\n"
        "    sys.stderr.write(f'L3 guardrail blocked {hit[0]}: {hit[1]}\\n')\n"
        "    sys.exit(2)\n"
        "sys.exit(0)\n"
    )
    with open(hook_path, "w", encoding="utf-8") as fh:
        fh.write(script)
    os.chmod(hook_path, stat.S_IRWXU)
    return hook_path


def collect_runtime_secrets(config: Any) -> List[str]:
    """Extracts live secrets from FulcrumConfig to feed into output redaction."""
    vals: List[str] = []
    for g in getattr(config, "gateway_pool", []) or []:
        if getattr(g, "api_key", ""):
            vals.append(g.api_key)
        for key in ("CODEX_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"):
            if g.extra_env.get(key):
                vals.append(g.extra_env[key])
    tok = (getattr(config, "web_adapter", {}) or {}).get("auth_token") or ""
    if tok:
        vals.append(str(tok))
    return vals
