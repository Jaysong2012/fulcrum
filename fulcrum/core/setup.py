"""Prepare the default fleet from gateway credentials using the existing local CLI runtimes."""

import os
import shutil
import subprocess
import urllib.parse

from fulcrum.config import PROTOCOL_RUNTIMES, detect_cli_binary, provider_for_protocols
from fulcrum.core.config_changes import config_document, revision


def _ensure_cli(config, engine):
    name, package = ("claude", "@anthropic-ai/claude-code") if engine == "claude-code" else ("codex", "@openai/codex")
    prefix = os.path.join(config.data_dir, "cli")
    managed = os.path.join(prefix, "bin", name)
    existing = detect_cli_binary(name, config.runtime.get(name + "_bin", "")) or detect_cli_binary(name, managed)
    if existing:
        return existing
    npm = shutil.which("npm")
    if not npm:
        raise ValueError("服务器缺少 npm。请安装 Node.js 18+ 和 npm，或安装执行 CLI，然后重试。")
    os.makedirs(prefix, mode=0o700, exist_ok=True)
    try:
        installed = subprocess.run([npm, "install", "--global", "--prefix", prefix, "--no-audit", "--no-fund", package],
                                   cwd=prefix, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180)
    except subprocess.TimeoutExpired:
        raise ValueError("安装执行 CLI 超时，请检查服务器到 npm 仓库的连接后重试。") from None
    if installed.returncode or not os.access(managed, os.X_OK):
        raise ValueError(f"安装 {package} 失败，请检查 Node.js 版本和 npm 仓库连接后重试。")
    return managed


def prepare_gateway_runtimes(config, protocols):
    provider_for_protocols(protocols)
    paths = {}
    for protocol, engine in PROTOCOL_RUNTIMES.items():
        if protocol in protocols:
            field = "claude_bin" if engine == "claude-code" else "codex_bin"
            paths[field] = _ensure_cli(config, engine)
    return paths


def quick_gateway(config):
    engine = config.chief.runtime_provider or config.runtime.get("provider", "claude-code")
    compatible = [g for g in config.gateway_pool if g.enabled and g.supports(engine)]
    return (next((g for g in compatible if g.id == config.chief.gateway_id), None)
            or next((g for g in compatible if g.configured), None)
            or next(iter(compatible), None)
            or next((g for g in config.gateway_pool if g.configured), None))


def configure_quick_start(kernel, base_url, api_key, model, protocols=None):
    base = base_url.strip().rstrip("/")
    url = urllib.parse.urlsplit(base)
    if url.scheme not in ("http", "https") or not url.hostname or url.username is not None or url.query or url.fragment:
        raise ValueError("请输入完整的 HTTP(S) Base URL，密钥请填在 API Key 栏。")
    key = api_key.strip()
    cfg = kernel.config
    with kernel._dispatch_lock, kernel.gateway._lock:
        expected = revision(config_document(cfg))
        target = quick_gateway(cfg)
    same_url = bool(target and target.base_url.rstrip("/") == base)
    if not key and not (same_url and target.configured):
        raise ValueError("首次连接或更换 Base URL 时需要填写 API Key。")
    model = model.strip()
    if not model or len(model) > 200 or any(c.isspace() for c in model):
        raise ValueError("请填写网关提供的模型 ID。")
    if protocols is None:
        # Older Web/CLI clients did not send a selection. Keep an existing gateway's capabilities.
        if target and target.configured and same_url:
            protocols = target.protocols
        elif not cfg.chief.runtime_provider and (url.hostname == "api.openai.com" or (
                url.path.rstrip("/").endswith("/v1") and model.lower().startswith(("gpt-", "codex-", "o1", "o3", "o4")))):
            protocols = ["responses"]
        else:
            engine = cfg.chief.runtime_provider or cfg.runtime["provider"]
            protocols = [p for p, runtime in PROTOCOL_RUNTIMES.items() if runtime == engine]
    provider = provider_for_protocols(protocols)
    if provider == "codex" and url.hostname == "api.openai.com" and not url.path.strip("/"):
        base += "/v1"
    os.makedirs(cfg.workspace_root, mode=0o700, exist_ok=True)
    default_engine = cfg.runtime["provider"] if provider == "both" else provider
    kernel.save_gateway(
        gateway_id=target.id if target else "", label=target.label if target else "Primary",
        base_url=base, api_key=key, model=model, protocols=protocols, proxy=target.proxy if target else "",
        default_engine=default_engine, expected=expected,
    )
    return kernel.preflight()
