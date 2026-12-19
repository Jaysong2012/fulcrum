"""Prepare the default fleet from gateway credentials using the existing local CLI runtimes."""

import os
import shutil
import subprocess
import urllib.parse

from fulcrum.config import detect_cli_binary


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


def quick_gateway(config):
    engine = config.chief.runtime_provider or config.runtime.get("provider", "claude-code")
    compatible = [g for g in config.gateway_pool if g.enabled and g.supports(engine)]
    return (next((g for g in compatible if g.id == config.chief.gateway_id), None)
            or next((g for g in compatible if g.configured), None)
            or next(iter(compatible), None))


def configure_quick_start(kernel, base_url, api_key, model):
    base = base_url.strip().rstrip("/")
    url = urllib.parse.urlsplit(base)
    if url.scheme not in ("http", "https") or not url.hostname or url.username is not None or url.query or url.fragment:
        raise ValueError("请输入完整的 HTTP(S) Base URL，密钥请填在 API Key 栏。")
    key = api_key.strip()
    cfg = kernel.config
    target = quick_gateway(cfg)
    same_url = bool(target and target.base_url.rstrip("/") == base)
    if not key and not (same_url and target.configured):
        raise ValueError("首次连接或更换 Base URL 时需要填写 API Key。")
    engine = cfg.chief.runtime_provider or cfg.runtime.get("provider", "claude-code")
    protocol = target.provider if target else engine
    model = model.strip()
    if not model or len(model) > 200 or any(c.isspace() for c in model):
        raise ValueError("请填写网关提供的模型 ID。")
    if not cfg.chief.runtime_provider and (url.hostname == "api.openai.com" or
            (url.path.rstrip("/").endswith("/v1") and model.lower().startswith(("gpt-", "codex-", "o1", "o3", "o4")))):
        engine = protocol = "codex"
        if not url.path.strip("/"):
            base += "/v1"

    # Finish slow prerequisites before persisting anything. Failed setup can be retried with the same form.
    binary = _ensure_cli(cfg, engine)
    os.makedirs(cfg.workspace_root, mode=0o700, exist_ok=True)
    with kernel._dispatch_lock:
        if not (same_url and target.configured and not key and target.model == model and target.provider == protocol):
            kernel.gateway.upsert_gateway(gateway_id=target.id if target else "", label=target.label if target else "Primary",
                base_url=base, api_key=key, model=model, provider=protocol, proxy=target.proxy if target else "")
        runtime = {"claude_bin" if engine == "claude-code" else "codex_bin": binary}
        if not cfg.chief.runtime_provider:
            runtime["runtime_provider"] = engine
        return kernel.update_settings(**runtime)
