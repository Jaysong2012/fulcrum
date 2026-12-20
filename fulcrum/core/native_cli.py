"""Check a user's existing CLI connection without importing its credentials or model settings."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
import signal
import subprocess
import tempfile

from fulcrum.config import detect_cli_binary

PROBE_REPLY = "FULCRUM_OK"
PROBE_PROMPT = "Reply with exactly FULCRUM_OK. Do not use tools or inspect files."


def native_environment(provider, extra_env):
    env = {**os.environ, **extra_env}
    # A seat only inherits credentials intended for its own CLI.
    excluded = (("OPENAI_API_KEY", "CODEX_API_KEY") if provider == "claude-code" else
                ("ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY", "ANTHROPIC_CUSTOM_HEADERS", "CLAUDE_CODE_OAUTH_TOKEN"))
    for key in (*excluded, "FULCRUM_FEISHU_APP_SECRET"):
        env.pop(key, None)
    return env


def _probe(provider, binary, extra_env):
    if provider == "claude-code":
        args = ["-p", "--output-format", "json", "--tools", "", "--no-session-persistence", PROBE_PROMPT]
    else:
        args = ["exec", "--json", "--ephemeral", "--sandbox", "read-only", "--skip-git-repo-check", PROBE_PROMPT]
    try:
        with tempfile.TemporaryDirectory() as cwd, tempfile.TemporaryFile() as output:
            with subprocess.Popen([binary, *args], cwd=cwd, env=native_environment(provider, extra_env),
                                  stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.DEVNULL,
                                  start_new_session=True) as proc:
                try:
                    rc = proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    return False
            if rc or output.tell() > 1024 * 1024:
                return False
            output.seek(0)
            if provider == "claude-code":
                event = json.load(output)
                return (isinstance(event, dict) and event.get("type") == "result" and not event.get("is_error")
                        and PROBE_REPLY in str(event.get("result") or ""))
            replied = completed = False
            for line in output:
                if not line.lstrip().startswith(b"{"):
                    continue
                event = json.loads(line)
                kind = event.get("type")
                if kind in ("turn.failed", "error"):
                    return False
                if kind == "item.completed":
                    item = event.get("item") or {}
                    if item.get("type") == "agent_message" and PROBE_REPLY in str(item.get("text") or ""):
                        replied = True
                if kind == "turn.completed":
                    completed = True
            return replied and completed
    except (OSError, ValueError, AttributeError):
        return False


def discover_native_clis(runtime, providers=("claude-code", "codex")):
    """Return verified provider/binary pairs in preference order. Do not run this on Web reads."""
    with ThreadPoolExecutor(max_workers=2) as pool:
        probes = []
        for provider in providers:
            name = "claude" if provider == "claude-code" else "codex"
            binary = detect_cli_binary(name, runtime.get(name + "_bin", name))
            if binary:
                probes.append((provider, binary, pool.submit(_probe, provider, binary, runtime.get("extra_env", {}))))
        return {provider: binary for provider, binary, result in probes if result.result()}


def apply_native_clis(runtime, verified):
    runtime["native_cli"] = list(verified)
    if verified and runtime.get("provider") not in verified:
        runtime["provider"] = next(iter(verified))
    for engine, path in verified.items():
        runtime["claude_bin" if engine == "claude-code" else "codex_bin"] = path
