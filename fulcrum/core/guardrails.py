"""Programmatic L3 Guardrails: secret redaction & dangerous tool-call interception."""

from __future__ import annotations

import re
from typing import Iterable, List, Optional, Tuple

# High-confidence secret token patterns redacted across all outbound text & telemetry streams
_SECRET_PATTERNS: Tuple[Tuple[str, re.Pattern], ...] = (
    ("anthropic_key", re.compile(r"\bsk-ant-[A-Za-z0-9_-]{16,}\b")),
    ("openai_key", re.compile(r"\bsk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{20,}\b")),
    ("github_pat", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b")),
    ("aws_access_key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("private_key_pem", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]{10,}?-----END [A-Z0-9 ]*PRIVATE KEY-----")),
)

# High-risk shell operations blocked programmatically under L3 guardrails (unless explicitly exempted)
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
        re.compile(r"(?:cat|head|tail|less|more|grep|python|node|awk|sed)\s+[^\n]*\.fulcrum/config\.json", re.I),
    ),
    (
        "pipe_remote_script_to_shell",
        re.compile(r"\b(?:curl|wget)\b[^\n|]*\|\s*(?:ba)?sh\b", re.I),
    ),
)

VALID_PERMISSION_MODES = ("safe", "read_only", "full_auto")


def normalize_permission_mode(mode: Optional[str], default: str = "safe") -> str:
    m = (mode or "").strip().lower()
    if m in VALID_PERMISSION_MODES:
        return m
    return default


def redact_secrets(text: str, extra_secrets: Iterable[str] = ()) -> str:
    """
    Programmatically scrubs both known secret token formats AND exact configured runtime keys
    so an agent can never leak credentials into chat messages, telemetry streams, or logs.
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


def check_dangerous_command(command_text: str) -> Optional[Tuple[str, str]]:
    """
    Inspects a tool command string against hard-enforced L3 guardrail rules.
    Returns `(rule_id, matched_snippet)` if blocked, otherwise `None`.
    """
    if not command_text:
        return None
    for rule_id, pat in _DANGEROUS_CMD_RULES:
        m = pat.search(command_text)
        if m:
            return rule_id, m.group(0)[:140]
    return None


def collect_runtime_secrets(config) -> List[str]:
    """Extracts live secrets from FulcrumConfig to feed into output redaction."""
    vals: List[str] = []
    for g in getattr(config, "gateway_pool", []) or []:
        if getattr(g, "api_key", ""):
            vals.append(g.api_key)
    tok = (getattr(config, "web_adapter", {}) or {}).get("auth_token") or ""
    if tok:
        vals.append(str(tok))
    return vals
