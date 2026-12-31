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
    "/.env",
    "/.aws/credentials",
    "/.ssh/id_rsa",
    "/.ssh/id_ed25519",
    "/.ssh/id_ecdsa",
    "/.ssh/id_dsa",
)

VALID_PERMISSION_MODES = ("safe", "read_only", "full_auto", "managed")
VALID_SESSION_SCOPES = ("owner", "external_readonly")

_READONLY_BLOCKED_TOOLS = frozenset({
    "edit",
    "write",
    "notebookedit",
    "multiedit",
    "file_change",
    "apply_patch",
    "patch",
    "write_file",
    "edit_file",
    "create_file",
    "delete_file",
    "replace_file_content",
    "multi_replace_file_content",
})

_READONLY_MUTATING_PROGRAMS = frozenset({
    "rm",
    "rmdir",
    "mv",
    "cp",
    "touch",
    "mkdir",
    "chmod",
    "chown",
    "chgrp",
    "ln",
    "dd",
    "truncate",
    "install",
    "patch",
    "mktemp",
    "shred",
    "unlink",
    "tee",
    "kill",
    "pkill",
    "killall",
    "reboot",
    "shutdown",
    "sudo",
    "su",
    "doas",
    "scp",
    "rsync",
    "ssh",
    "wget",
    "npm",
    "yarn",
    "pnpm",
    "pip",
    "pip3",
    "uv",
    "brew",
    "apt",
    "apt-get",
    "yum",
    "dnf",
    "docker",
    "kubectl",
    # Wrapper / shell / env-leak / arbitrary-exec programs blocked under external_readonly
    "env",
    "printenv",
    "export",
    "set",
    "xargs",
    "command",
    "builtin",
    "exec",
    "eval",
    "nohup",
    "timeout",
    "nice",
    "ionice",
    "time",
    "watch",
    "strace",
    "ltrace",
    "caffeinate",
    "setsid",
    "script",
    "sh",
    "bash",
    "zsh",
    "dash",
    "ksh",
    "csh",
    "tcsh",
    "fish",
    "osascript",
    "open",
    "pbcopy",
    "pbpaste",
    # Script interpreters blocked in external_readonly to prevent os.open/pathlib/fs/os.environ bypasses
    "python",
    "python2",
    "python3",
    "pypy",
    "pypy3",
    "node",
    "nodejs",
    "deno",
    "bun",
    "perl",
    "ruby",
    "php",
    "lua",
    "awk",
    "gawk",
    "nawk",
    "mawk",
})

_READONLY_GIT_WRITE_SUBCOMMANDS = frozenset({
    "add",
    "am",
    "apply",
    "checkout",
    "cherry-pick",
    "clean",
    "clone",
    "commit",
    "config",
    "fetch",
    "init",
    "merge",
    "mv",
    "pull",
    "push",
    "rebase",
    "reset",
    "restore",
    "revert",
    "rm",
    "switch",
})

_READONLY_GIT_ALLOWED_SUBCOMMANDS = frozenset({
    "status",
    "log",
    "diff",
    "show",
    "rev-parse",
    "ls-files",
    "ls-tree",
    "cat-file",
    "blame",
    "describe",
    "shortlog",
    "grep",
    "rev-list",
    "merge-base",
    "name-rev",
    "for-each-ref",
    "branch",
    "tag",
    "worktree",
    "remote",
    "stash",
})

_GIT_GLOBAL_OPTS_WITH_VALUE = frozenset({
    "-c",
    "-C",
    "--git-dir",
    "--work-tree",
    "--namespace",
    "--super-prefix",
    "--config-env",
    "--exec-path",
    "--list-cmds",
})

_READONLY_REDIRECT_RE = re.compile(r"(?:^|[^0-9])(?:>>?|[12]>>?|&>>?|>\|?|<>)\s*(?!/dev/null(?:\s|$|;|&|\|))[^\s;&|]+")
_READONLY_SUBSHELL_RE = re.compile(r"\$\(|`|<\(|>\(")
_READONLY_INPUT_REDIR_RE = re.compile(r"(?:^|[^<])<\s*([^\s;&|<>'\"]+|'[^']*'|\"[^\"]*\")")
_READONLY_SENSITIVE_PATH_RE = re.compile(
    r"(?:^|/)(?:\.env(?:\.[^/\s]+)?|config\.json|gateway_state\.json|fulcrum\.db(?:-wal|-shm|-journal)?|"
    r"credentials(?:\.[^/\s]+)?|secrets?(?:\.[^/\s]+)?|id_(?:rsa|ed25519|ecdsa|dsa)(?:\.pub)?|"
    r"[^/\s]+\.(?:pem|key|p12|pfx|kdbx)|\.credentials\.json|auth\.json|\.secrets\.tmp\.json)$|"
    r"(?:^|/)(?:\.fulcrum|\.ssh|\.aws|\.gnupg|\.codex|\.claude)/(?:handoff|channels|reports|runs|tasks|state|config\.json|gateway_state\.json|credentials|auth\.json)(?:/|$)",
    re.I,
)
_READONLY_SENSITIVE_SEARCH_RE = re.compile(
    r"\b(?:ANTHROPIC_API_KEY|OPENAI_API_KEY|CODEX_API_KEY|AUTH_TOKEN|API_KEY|PRIVATE_KEY|SECRET|PASSWORD|AWS_SECRET|sk-ant-|ghp_|AKIA)\b",
    re.I,
)


def normalize_permission_mode(mode: Optional[str], default: str = "safe") -> str:
    m = (mode or "").strip().lower()
    if m in VALID_PERMISSION_MODES:
        return m
    return default


def normalize_session_scope(scope: Optional[str], default: str = "owner") -> str:
    s = (scope or "").strip().lower()
    if s in VALID_SESSION_SCOPES:
        return s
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


def _shell_commands(command: str):
    """Inspect simple command segments and literal shell -c arguments without executing them."""
    pending = [command]
    while pending:
        lexer = shlex.shlex(pending.pop(), posix=True, punctuation_chars=";&|()<>" + "\n")
        lexer.whitespace = " \t\r"
        lexer.whitespace_split = True
        lexer.commenters = ""
        words = []
        try:
            for token in lexer:
                if token and all(c in ";&|()<>\n" for c in token):
                    if words:
                        yield words
                    words = []
                elif words or not re.fullmatch(r"[A-Za-z_]\w*=.*", token, re.DOTALL):
                    words.append(token)
                    if (len(words) >= 3 and os.path.basename(words[0]) in ("sh", "bash", "zsh", "dash")
                            and words[-2].startswith("-") and "c" in words[-2][1:]):
                        pending.append(token)
            if words:
                yield words
        except ValueError:
            continue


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
    for words in _shell_commands(inspected):
        program = os.path.basename(words[0])
        args = words[1:]
        if program == "git" and "push" in args:
            push = args[args.index("push") + 1:]
            forced = any(a == "-f" or a == "--force" or a.startswith("--force-with-lease") for a in push)
            refs = [a for a in push if not a.startswith("-")][1:]
            for ref in refs:
                destination = ref.lstrip("+").split(":")[-1].removeprefix("refs/heads/")
                if (forced or ref.startswith("+")) and destination in ("main", "master"):
                    return "force_push_protected_branch", inspected[:140]
            if forced and (not refs or "--all" in push or "--mirror" in push):
                return "force_push_protected_branch", inspected[:140]
        flags = "".join(a[1:] for a in args if a.startswith("-") and not a.startswith("--"))
        recursive = "r" in flags.lower() or "--recursive" in args
        forced = "f" in flags or "--force" in args
        destructive = (program == "rm" and recursive and forced) or (program == "find" and "-delete" in args)
        for arg in words:
            if not arg or arg.startswith("-"):
                continue
            path = os.path.join(cwd, os.path.expanduser(arg))
            if destructive and (arg.rstrip("/") in ("$HOME", "${HOME}") or
                                os.path.realpath(path) in ("/", os.path.realpath(os.path.expanduser("~")))):
                return "destructive_root_or_home_delete", inspected[:140]
            if check_protected_file_path(path, paths):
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
        if not protected:
            continue
        target = os.path.realpath(os.path.expanduser(protected))
        if actual == target or actual.startswith(target + os.sep):
            return "read_fulcrum_secrets_file", raw[:140]
    return None


def _check_readonly_sensitive_path(
    candidate_path: str, protected_paths: Iterable[str] = ()
) -> Optional[Tuple[str, str]]:
    """Extra read-only scope file check blocking configs, secrets, keys, and owner private runtime/handoff/channel dirs."""
    hit = check_protected_file_path(candidate_path, protected_paths)
    if hit:
        return "readonly_sensitive_file_blocked", hit[1]
    raw = str(candidate_path or "").strip()
    if not raw:
        return None
    expanded = os.path.abspath(os.path.expanduser(raw)).replace("\\", "/")
    actual = os.path.realpath(os.path.expanduser(raw)).replace("\\", "/")
    for path in (expanded, actual):
        if _READONLY_SENSITIVE_PATH_RE.search(path):
            return "readonly_sensitive_file_blocked", raw[:140]
        if any(
            seg in path or path.endswith(seg.rstrip("/"))
            for seg in (
                "/handoff/",
                "/.fulcrum/handoff",
                "/channels/",
                "/.fulcrum/channels",
                "/.fulcrum/runs",
                "/.fulcrum/tasks",
                "/.fulcrum/state",
                "/.fulcrum/reports",
            )
        ):
            return "readonly_sensitive_file_blocked", raw[:140]
    return None


def _extract_git_subcommand(args: List[str]) -> Tuple[str, List[str], List[str]]:
    """
    Parses git global flags (including value-taking flags like `-C <dir>`, `-c k=v`, `--git-dir <dir>`)
    and returns `(subcommand, global_flags, subcommand_args)`.
    """
    global_flags: List[str] = []
    idx = 0
    n = len(args)
    while idx < n:
        tok = args[idx]
        if tok == "--":
            idx += 1
            break
        if not tok.startswith("-"):
            return tok.lower(), global_flags, args[idx + 1:]
        global_flags.append(tok)
        if tok in _GIT_GLOBAL_OPTS_WITH_VALUE:
            if idx + 1 < n:
                global_flags.append(args[idx + 1])
                idx += 2
                continue
            idx += 1
            continue
        # Handle glued short options like -C/path or -cfoo=bar
        if (tok.startswith("-C") or tok.startswith("-c")) and len(tok) > 2:
            idx += 1
            continue
        idx += 1
    if idx < n:
        return args[idx].lower(), global_flags, args[idx + 1:]
    return "", global_flags, []


def _readonly_curl_is_mutating(args: List[str]) -> bool:
    """Detects any curl flag that writes files or sends non-GET/mutating requests (including glued short & --opt=val)."""
    idx = 0
    n = len(args)
    while idx < n:
        a = args[idx]
        low = a.lower()
        # Exact flags or glued short flags (-d..., -F..., -T..., -o..., -K..., -D..., -c...)
        if (
            a in ("-d", "-F", "-T", "-o", "-O", "-K", "-D", "-c")
            or (len(a) > 2 and a[:2] in ("-d", "-F", "-T", "-o", "-K", "-D", "-c"))
        ):
            return True
        if low in (
            "--data",
            "--data-raw",
            "--data-binary",
            "--data-urlencode",
            "--data-ascii",
            "--json",
            "--form",
            "--form-string",
            "--upload-file",
            "--output",
            "--remote-name",
            "--remote-name-all",
            "--dump-header",
            "--config",
            "--cookie-jar",
        ) or any(
            low.startswith(prefix)
            for prefix in (
                "--data=",
                "--data-raw=",
                "--data-binary=",
                "--data-urlencode=",
                "--data-ascii=",
                "--json=",
                "--form=",
                "--form-string=",
                "--upload-file=",
                "--output=",
                "--dump-header=",
                "--config=",
                "--cookie-jar=",
            )
        ):
            return True
        if a in ("-X", "--request"):
            if idx + 1 >= n or args[idx + 1].upper() not in ("GET", "HEAD"):
                return True
            idx += 2
            continue
        if a.startswith("-X") and len(a) > 2:
            if a[2:].upper() not in ("GET", "HEAD"):
                return True
        if low.startswith("--request="):
            if low.split("=", 1)[1].upper() not in ("GET", "HEAD"):
                return True
        idx += 1
    return False


def _readonly_sed_is_mutating(args: List[str]) -> bool:
    """Detects in-place editing, write-to-file (`w`), execute (`e`), or external script files (`-f`) in sed."""
    for a in args:
        if (
            a == "-i"
            or a.startswith("-i")
            or a == "--in-place"
            or a.startswith("--in-place=")
            or a in ("-f", "--file")
            or a.startswith("--file=")
        ):
            return True
        if not a.startswith("-"):
            # Block sed `w <file>` write command (including `s/.../.../w file` or `1w file`) and `e` command execution
            if re.search(r"(?:^|[;\s0-9$,!/{}])w\s+\S+", a) or re.search(r"(?:^|[;\s0-9$,!])e(?:\s|$|;)", a):
                return True
    return False


def _check_readonly_command(
    command_text: str, protected_paths: Iterable[str] = (), *, cwd: str = ""
) -> Optional[Tuple[str, str]]:
    """Blocks mutating/destructive shell commands, wrappers/interpreters, and secret/config reads under `external_readonly`."""
    if not command_text:
        return None
    stripped = command_text.strip()[:140]
    if _READONLY_REDIRECT_RE.search(command_text) or _READONLY_SUBSHELL_RE.search(command_text):
        return "readonly_write_command_blocked", stripped

    # Inspect explicit input redirection targets (`cmd < .env`)
    for m in _READONLY_INPUT_REDIR_RE.finditer(command_text):
        target = m.group(1).strip("'\"")
        if target:
            hit = _check_readonly_sensitive_path(os.path.join(cwd, os.path.expanduser(target)), protected_paths)
            if hit:
                return hit

    # Fail closed on malformed/unbalanced shell syntax under external_readonly
    try:
        shlex.split(command_text)
    except ValueError:
        return "readonly_write_command_blocked", stripped

    for words in _shell_commands(command_text):
        if not words:
            continue
        program = os.path.basename(words[0]).lower()
        args = words[1:]
        if program in _READONLY_MUTATING_PROGRAMS:
            return "readonly_write_command_blocked", stripped
        if program == "git":
            sub, global_flags, sub_args = _extract_git_subcommand(args)
            # Block git config/exec override flags that can run arbitrary hooks/aliases
            for gf in global_flags:
                if (
                    gf == "-c"
                    or (gf.startswith("-c") and len(gf) > 2)
                    or gf in ("--config-env", "--exec-path", "--upload-pack")
                    or gf.startswith(("--config-env=", "--exec-path=", "--upload-pack="))
                ):
                    return "readonly_write_command_blocked", stripped
            if not sub or sub in _READONLY_GIT_WRITE_SUBCOMMANDS or sub not in _READONLY_GIT_ALLOWED_SUBCOMMANDS:
                return "readonly_write_command_blocked", stripped
            if sub == "branch":
                if any(
                    a in ("-d", "-D", "-m", "-M", "-c", "-C", "-f", "-u", "--delete", "--move", "--copy", "--force", "--set-upstream-to", "--unset-upstream")
                    or a.startswith("--set-upstream-to=")
                    for a in sub_args
                ):
                    return "readonly_write_command_blocked", stripped
                # Creating a branch via positional name (without --list/-l)
                pos = [a for a in sub_args if not a.startswith("-")]
                if pos and not any(a in ("-l", "--list") for a in sub_args):
                    return "readonly_write_command_blocked", stripped
            if sub == "tag":
                if any(a in ("-d", "-a", "-s", "-f", "-m", "--delete", "--annotate", "--sign", "--force") for a in sub_args):
                    return "readonly_write_command_blocked", stripped
                pos = [a for a in sub_args if not a.startswith("-")]
                if pos and not any(a in ("-l", "--list") for a in sub_args):
                    return "readonly_write_command_blocked", stripped
            if sub == "worktree":
                wt_sub = next((a.lower() for a in sub_args if not a.startswith("-")), "")
                if wt_sub and wt_sub != "list":
                    return "readonly_write_command_blocked", stripped
            if sub == "remote":
                rm_sub = next((a.lower() for a in sub_args if not a.startswith("-")), "")
                if rm_sub and rm_sub not in ("show", "get-url"):
                    return "readonly_write_command_blocked", stripped
            if sub == "stash":
                st_sub = next((a.lower() for a in sub_args if not a.startswith("-")), "")
                if st_sub not in ("list", "show"):
                    return "readonly_write_command_blocked", stripped
        if program in ("sed", "gsed") and _readonly_sed_is_mutating(args):
            return "readonly_write_command_blocked", stripped
        if program == "curl" and _readonly_curl_is_mutating(args):
            return "readonly_write_command_blocked", stripped
        if program == "find" and any(
            a in ("-delete", "-exec", "-execdir", "-ok", "-okdir", "-fls", "-fprint", "-fprint0", "-fprintf")
            for a in args
        ):
            return "readonly_write_command_blocked", stripped

        # Inspect EVERY token (including words[0] for redirection segments like `cat < .env` and `--opt=path`)
        for token in words:
            if not token:
                continue
            candidates = [token]
            if token.startswith("-") and "=" in token:
                candidates = [token.split("=", 1)[1]]
            elif token.startswith("-"):
                continue
            for cand in candidates:
                if not cand:
                    continue
                path = os.path.join(cwd, os.path.expanduser(cand))
                hit = _check_readonly_sensitive_path(path, protected_paths)
                if hit:
                    return hit
    return None


def check_readonly_tool_invocation(
    tool_name: str,
    tool_input: Optional[Dict[str, Any]],
    protected_paths: Iterable[str] = (),
    *,
    cwd: str = "",
) -> Optional[Tuple[str, str]]:
    """
    Strict read-only policy for `external_readonly` sessions:
    - Denies Edit/Write/NotebookEdit/file_change tools upfront;
    - Denies mutating/destructive/wrapper/interpreter Bash commands;
    - Denies reading or grepping sensitive config, credential, key, or owner private runtime/handoff/channel files.
    """
    norm_tool = str(tool_name or "").strip().lower()
    if norm_tool in _READONLY_BLOCKED_TOOLS:
        return "readonly_write_tool_blocked", f"Tool `{tool_name}` is blocked in external_readonly scope"

    inp = tool_input if isinstance(tool_input, dict) else {}
    cmd_str = str(inp.get("command") or inp.get("cmd") or "")
    if cmd_str:
        hit = _check_readonly_command(cmd_str, protected_paths=protected_paths, cwd=cwd)
        if hit:
            return hit

    for key in ("file_path", "path", "notebook_path", "target_file", "pattern", "glob"):
        val = inp.get(key)
        if isinstance(val, str) and val.strip():
            if key in ("file_path", "path", "notebook_path", "target_file"):
                hit = _check_readonly_sensitive_path(os.path.join(cwd, os.path.expanduser(val)), protected_paths)
                if hit:
                    return hit
            elif _READONLY_SENSITIVE_PATH_RE.search(val.replace("\\", "/")):
                return "readonly_sensitive_file_blocked", val[:140]

    # Guard broad Grep/search queries probing for secret/credential keys across directories (e.g. Grep(pattern="SECRET", path="."))
    if norm_tool in ("grep", "search"):
        pat_val = str(inp.get("pattern") or "")
        target_path = str(inp.get("path") or inp.get("file_path") or cwd or "")
        is_single_file = bool(target_path and os.path.isfile(os.path.join(cwd, os.path.expanduser(target_path))))
        if pat_val and _READONLY_SENSITIVE_SEARCH_RE.search(pat_val) and not is_single_file:
            return "readonly_sensitive_file_blocked", f"Secret-pattern search `{pat_val[:80]}` is blocked in external_readonly scope"

    changes = inp.get("changes")
    if isinstance(changes, list) and changes:
        return "readonly_write_tool_blocked", "File changes are blocked in external_readonly scope"
    return None


def check_tool_invocation(
    tool_name: str,
    tool_input: Optional[Dict[str, Any]],
    protected_paths: Iterable[str] = (),
    *,
    cwd: str = "",
    readable_reports: str = "",
    session_scope: str = "owner",
    read_only: bool = False,
    readonly_dirs: Iterable[str] = (),
) -> Optional[Tuple[str, str]]:
    """Inspects both shell commands AND structured file-tool inputs against L3 guardrails & optional readonly policy."""
    is_readonly_scope = bool(read_only) or normalize_session_scope(session_scope) == "external_readonly"
    if is_readonly_scope:
        # Never allow external_readonly to read owner report archives or execute write tools.
        readable_reports = ""
        ro_hit = check_readonly_tool_invocation(tool_name, tool_input, protected_paths=protected_paths, cwd=cwd)
        if ro_hit:
            return ro_hit

    inp = tool_input if isinstance(tool_input, dict) else {}
    ro_roots = [os.path.realpath(os.path.abspath(os.path.expanduser(d))) for d in readonly_dirs if d]
    if ro_roots and str(tool_name or "").strip().lower() in {
        "write", "edit", "multiedit", "notebookedit", "file_change", "apply_patch", "create_file", "edit_file"
    }:
        for key in ("file_path", "path", "notebook_path", "target_file"):
            val = inp.get(key)
            if isinstance(val, str) and val.strip():
                resolved_target = os.path.realpath(os.path.join(cwd, os.path.expanduser(val)))
                for r_root in ro_roots:
                    try:
                        if os.path.commonpath([r_root, resolved_target]) == r_root:
                            return ("readonly_workspace_write_blocked", f"{tool_name}: {val}")
                    except ValueError:
                        pass
        changes = inp.get("changes")
        if isinstance(changes, list):
            for ch in changes:
                if isinstance(ch, dict) and isinstance(ch.get("path"), str):
                    resolved_target = os.path.realpath(os.path.join(cwd, os.path.expanduser(ch["path"])))
                    for r_root in ro_roots:
                        try:
                            if os.path.commonpath([r_root, resolved_target]) == r_root:
                                return ("readonly_workspace_write_blocked", f"{tool_name}: {ch['path']}")
                        except ValueError:
                            pass
    cmd_str = str(inp.get("command") or inp.get("cmd") or "")
    if readable_reports:
        read_command = cmd_str
        if cmd_str:
            try:
                wrapped = shlex.split(cmd_str)
            except ValueError:
                wrapped = []
            if len(wrapped) == 3 and os.path.basename(wrapped[0]) in ("bash", "sh", "zsh") and wrapped[1] in ("-c", "-lc"):
                read_command = wrapped[2]
        if tool_name == "Read" or (_LITERAL_COMMAND.fullmatch(read_command)
                                   and shlex.split(read_command)[:1] in (["cat"], ["head"], ["tail"], ["wc"])):
            protected_paths = [p for p in protected_paths if p != readable_reports]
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
        for name in ("gateway_state.json", "config.json", "fulcrum.db", "fulcrum.db-wal",
                     "fulcrum.db-shm", "fulcrum.db-journal", "reports", "channels",
                     "runs", "tasks", "handoff", "state"):
            paths.append(os.path.abspath(os.path.join(os.path.expanduser(data_dir), name)))
    if getattr(config, "native_providers", []):
        extra = config.runtime.get("extra_env") or {}
        for variable, default, names in (("CODEX_HOME", "~/.codex", ("auth.json", "config.toml")),
                                         ("CLAUDE_CONFIG_DIR", "~/.claude", (".credentials.json", "settings.json"))):
            directory = os.path.expanduser(extra.get(variable) or os.environ.get(variable) or default)
            paths.extend(os.path.abspath(os.path.join(directory, name)) for name in names)
    return list(dict.fromkeys(paths))


def write_claude_pretool_hook(
    claude_dir: str,
    protected_paths: Iterable[str] = (),
    *,
    readable_reports: str = "",
    session_scope: str = "owner",
    read_only: bool = False,
) -> str:
    """
    Writes a self-contained stdlib Python PreToolUse hook into `<run_dir>/.claude/l3_pretool_hook.py`.
    Claude Code invokes this synchronously BEFORE executing any tool; exit code 2 blocks execution
    with zero race window.
    """
    os.makedirs(claude_dir, mode=0o700, exist_ok=True)
    hook_path = os.path.join(claude_dir, "l3_pretool_hook.py")
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    norm_scope = normalize_session_scope(session_scope)
    eff_readonly = bool(read_only) or norm_scope == "external_readonly"
    eff_readable_reports = "" if eff_readonly else readable_reports
    protected_json = json.dumps(list(protected_paths), ensure_ascii=False)
    script = (
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        f"sys.path.insert(0, {json.dumps(repo_root)})\n"
        "try:\n"
        "    from fulcrum.core.guardrails import check_tool_invocation\n"
        "    payload = json.load(sys.stdin)\n"
        "    name, inputs = payload['tool_name'], payload['tool_input']\n"
        "    if not isinstance(name, str) or not name or not isinstance(inputs, dict):\n"
        "        raise ValueError('invalid tool request')\n"
        f"    hit = check_tool_invocation(name, inputs, protected_paths={protected_json}, "
        f"cwd=payload.get('cwd') or os.getcwd(), readable_reports={eff_readable_reports!r}, "
        f"session_scope={norm_scope!r}, read_only={eff_readonly!r})\n"
        "except Exception:\n"
        "    sys.stderr.write('L3 guardrail could not validate this tool request.\\n')\n"
        "    sys.exit(2)\n"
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
    if getattr(config, "native_providers", []):
        extra = config.runtime.get("extra_env") or {}
        for key in ("CODEX_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN",
                    "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_CUSTOM_HEADERS"):
            vals.extend(v for v in (os.environ.get(key), extra.get(key)) if v)
    tok = (getattr(config, "web_adapter", {}) or {}).get("auth_token") or ""
    if tok:
        vals.append(str(tok))
    return vals
