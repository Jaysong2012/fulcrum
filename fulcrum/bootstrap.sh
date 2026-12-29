#!/usr/bin/env bash
# Fulcrum Super Agent Workbench — One-Command Environment Bootstrapper (macOS / Linux / WSL2)
# Installs chosen coding agent CLI (Claude Code / OpenAI Codex / Gemini CLI), configures
# dynamic execution pool & optional N-Gateway failover pool into local 0600 ~/.fulcrum/config.json,
# and optionally installs an OS-native background daemon (launchd / systemd --user).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# ── Defaults & CLI Flags ─────────────────────────────────────────────────────
RUNTIME_CHOICE=""
WORKER_COUNT=""
WORKSPACE_DIR=""
CONFIG_PATH="${FULCRUM_CONFIG:-}"
NODE_NAME=""
SKIP_INSTALL=0
NON_INTERACTIVE=0
AUTO_START=0
INSTALL_SERVICE=0
CLI_GW_URL=""
CLI_GW_KEY=""
CLI_GW_MODEL=""
CLI_GW_PROXY=""

usage() {
  cat <<'EOF'
Usage: fulcrum setup [options]  (or: bash scripts/bootstrap.sh [options])

Supported Platforms: macOS, Linux, Windows WSL2 (native Windows is not supported).

Options:
  --runtime <claude|codex|gemini|both|all|skip>  Agent CLI runtime to install & activate
  --workers <0..8>                               Max concurrent dynamic workers (0 = Solo Chief, default: 3)
  --workspace <path>                             Local git workspace root (default: ~/workspace)
  --config <path>                                Config output path (default: ~/.fulcrum/config.json)
  --node-name <name>                             Friendly workstation name
  --gateway-url <url>                            Primary LLM gateway base URL
  --gateway-key <key>                            Primary LLM gateway API key
  --model <name>                                 Default model name
  --proxy <url>                                  Optional HTTP/HTTPS proxy for the gateway
  --skip-install                                 Do not run npm install (configure only)
  --non-interactive                              Accept defaults without prompting
  --install-service                              Install & start OS background service (launchd / systemd --user)
  --start                                        Launch `fulcrum serve` in foreground immediately after setup
  -h, --help                                     Show this help message
EOF
}

bootstrap_args=("$@")
while [[ $# -gt 0 ]]; do
  case "$1" in
    --runtime) RUNTIME_CHOICE="${2:-}"; shift 2 ;;
    --workers) WORKER_COUNT="${2:-}"; shift 2 ;;
    --workspace) WORKSPACE_DIR="${2:-}"; shift 2 ;;
    --config) CONFIG_PATH="${2:-}"; shift 2 ;;
    --node-name) NODE_NAME="${2:-}"; shift 2 ;;
    --gateway-url) CLI_GW_URL="${2:-}"; shift 2 ;;
    --gateway-key) CLI_GW_KEY="${2:-}"; shift 2 ;;
    --model) CLI_GW_MODEL="${2:-}"; shift 2 ;;
    --proxy) CLI_GW_PROXY="${2:-}"; shift 2 ;;
    --skip-install) SKIP_INSTALL=1; shift ;;
    --non-interactive) NON_INTERACTIVE=1; shift ;;
    --install-service) INSTALL_SERVICE=1; shift ;;
    --start) AUTO_START=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage; exit 1 ;;
  esac
done

# ── Formatting Helpers ───────────────────────────────────────────────────────
BOLD='\033[1m'
DIM='\033[2m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
RED='\033[0;31m'
CYAN='\033[0;36m'
NC='\033[0m'

info()  { printf "${CYAN}ℹ${NC} %s\n" "$*"; }
ok()    { printf "${GREEN}✓${NC} %s\n" "$*"; }
warn()  { printf "${YELLOW}⚠${NC} %s\n" "$*"; }
err()   { printf "${RED}✗${NC} %s\n" "$*" >&2; }
title() { printf "\n${BOLD}==> %s${NC}\n" "$*"; }

prompt_default() {
  local prompt_text="$1"
  local def_val="$2"
  local out=""
  if [[ "$NON_INTERACTIVE" -eq 1 ]]; then
    printf "%s" "$def_val"
    return
  fi
  read -r -p "${prompt_text} [${def_val}]: " out || true
  printf "%s" "${out:-$def_val}"
}

printf "${BOLD}⚡ Fulcrum — Super Agent Workbench Bootstrapper${NC}\n"
printf "${DIM}Native CLI credentials stay with the CLI. Managed gateway settings are saved locally (chmod 0600).${NC}\n"

# ── Step 1: Verify Base Prerequisites (Python 3.9+, Git) ─────────────────────
title "Step 1/5 — Checking Base Dependencies"

PYTHON_BIN=""
for py in "${FULCRUM_BOOTSTRAP_PYTHON:-python3}" python; do
  if command -v "$py" >/dev/null 2>&1; then
    if "$py" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)' 2>/dev/null; then
      PYTHON_BIN="$(command -v "$py")"
      break
    fi
  fi
done
if [[ -z "$PYTHON_BIN" ]]; then
  err "Python 3.9+ is required. Please install Python 3.9+ first (e.g. brew install python3 / apt install python3)."
  exit 1
fi
if [[ "$EUID" -eq 0 && "$(uname -s)" == "Linux" && "$0" != fulcrum-bootstrap ]]; then
  exec env PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" -m fulcrum.service_account \
    "$CONFIG_PATH" "${BASH_SOURCE[0]}" "${bootstrap_args[@]}"
fi
bootstrap_home="${HOME:-}"
if [[ -z "$bootstrap_home" ]]; then
  bootstrap_home="$("$PYTHON_BIN" -c 'import os, pwd; print(pwd.getpwuid(os.getuid()).pw_dir)')"
fi
CONFIG_PATH="${CONFIG_PATH:-${bootstrap_home}/.fulcrum/config.json}"
ok "Python: $("$PYTHON_BIN" --version) (${PYTHON_BIN})"

if command -v git >/dev/null 2>&1; then
  ok "Git: $(git --version)"
else
  warn "Git not found. Multi-repo worktree isolation requires Git (optional for chat-only mode)."
fi

# ── Step 2: Choose & Install Coding Agent Runtime CLI ────────────────────────
title "Step 2/5 — Choose Coding Agent Runtime CLI"

REQUESTED_RUNTIME="$RUNTIME_CHOICE"
if [[ -z "$RUNTIME_CHOICE" && -z "$CLI_GW_URL$CLI_GW_KEY$CLI_GW_MODEL$CLI_GW_PROXY" ]]; then
  RUNTIME_CHOICE="$(PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" - "$CONFIG_PATH" <<'PYEOF'
import os, sys
from fulcrum.config import default_config_dict, detect_cli_binary, load_config
cfg = load_config(sys.argv[1]) if os.path.isfile(sys.argv[1]) else None
runtime = cfg.runtime if cfg else default_config_dict()["runtime"]
available = [name for name in ("claude", "codex") if detect_cli_binary(name, runtime[name + "_bin"])]
if cfg and any(g.configured for g in cfg.gateway_pool):
    print("codex" if runtime["provider"] == "codex" else "claude")
else:
    print("both" if len(available) == 2 else next(iter(available), ""))
PYEOF
)"
fi

if [[ -z "$RUNTIME_CHOICE" ]]; then
  if [[ "$NON_INTERACTIVE" -eq 1 ]]; then
    RUNTIME_CHOICE="claude"
  else
    printf "  [1] Claude Code CLI       (@anthropic-ai/claude-code — stream-json + Warm Standby + PreToolUse Hook)\n"
    printf "  [2] OpenAI Codex CLI      (@openai/codex — codex exec --json + OS Sandbox)\n"
    printf "  [3] Google Gemini CLI     (@google/gemini-cli — stream-json)\n"
    printf "  [4] Claude + Codex        (Install both; default active: Claude Code)\n"
    printf "  [5] All three             (Install Claude Code + Codex + Gemini CLI)\n"
    printf "  [6] Skip installation     (Already installed or configure binary path later)\n"
    read -r -p "Select runtime [1]: " choice || true
    case "${choice:-1}" in
      1) RUNTIME_CHOICE="claude" ;;
      2) RUNTIME_CHOICE="codex" ;;
      3) RUNTIME_CHOICE="gemini" ;;
      4) RUNTIME_CHOICE="both" ;;
      5) RUNTIME_CHOICE="all" ;;
      6) RUNTIME_CHOICE="skip" ;;
      *) RUNTIME_CHOICE="claude" ;;
    esac
  fi
fi

ACTIVE_PROVIDER="claude-code"
DEFAULT_AGENT="claude"
GW_PROVIDER="claude-code"
if [[ "$RUNTIME_CHOICE" == "codex" ]]; then
  ACTIVE_PROVIDER="codex"
  DEFAULT_AGENT="codex"
  GW_PROVIDER="codex"
elif [[ "$RUNTIME_CHOICE" == "gemini" ]]; then
  ACTIVE_PROVIDER="claude-code"
  DEFAULT_AGENT="gemini"
  GW_PROVIDER="claude-code"
elif [[ "$RUNTIME_CHOICE" == "both" || "$RUNTIME_CHOICE" == "all" ]]; then
  GW_PROVIDER="both"
fi

ensure_node_npm() {
  if command -v node >/dev/null 2>&1 && command -v npm >/dev/null 2>&1; then
    local major
    major="$(node -p 'parseInt(process.versions.node.split(".")[0], 10)' 2>/dev/null || echo 0)"
    if [[ "$major" -ge 18 ]]; then
      ok "Node.js: $(node -v) / npm $(npm -v)"
      return 0
    fi
    warn "Node.js $(node -v) detected, but Node 18+ is recommended for Agent CLIs."
  else
    warn "Node.js / npm not found (required to install Agent CLIs via npm)."
  fi

  if [[ "$(uname -s)" == "Darwin" ]] && command -v brew >/dev/null 2>&1; then
    local ans="y"
    if [[ "$NON_INTERACTIVE" -eq 0 ]]; then
      read -r -p "Install Node.js LTS via Homebrew now? [Y/n]: " ans || true
    fi
    if [[ "${ans:-Y}" =~ ^[Yy]$ ]]; then
      brew install node
      ok "Node.js installed: $(node -v)"
      return 0
    fi
  fi
  err "Please install Node.js 18+ (https://nodejs.org or nvm) and re-run this script."
  return 1
}

CLI_INSTALL_FAILED=0
install_npm_cli() {
  local bin_name="$1"
  local pkg_name="$2"
  if command -v "$bin_name" >/dev/null 2>&1; then
    ok "${bin_name} already installed: $(command -v "$bin_name")"
    return 0
  fi
  local installed_bin
  installed_bin="$(PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" - "$bin_name" "$CONFIG_PATH" <<'PYEOF'
import os, sys
from fulcrum.config import detect_cli_binary, load_config
name, path = sys.argv[1:]
cfg = load_config(path) if os.path.isfile(path) else None
hint = ""
if cfg:
    ag = (cfg.agents or {}).get(name)
    hint = (ag.bin if ag else "") or cfg.runtime.get(name + "_bin", "")
print(detect_cli_binary(name, hint) or "")
PYEOF
)"
  if [[ -n "$installed_bin" ]]; then
    ok "${bin_name} already installed: ${installed_bin}"
    return 0
  fi
  if [[ "$SKIP_INSTALL" -eq 1 ]]; then
    warn "Skipping npm install of ${pkg_name} (--skip-install)."
    return 0
  fi
  ensure_node_npm || return 1
  info "Installing ${pkg_name} into ${bootstrap_home}/.local via npm (no sudo required)..."
  mkdir -p "${bootstrap_home}/.local"
  if ! npm install -g --prefix "${bootstrap_home}/.local" --no-audit --no-fund "$pkg_name"; then
    err "npm install failed for ${pkg_name}. Check your network/proxy or install it manually: npm install -g ${pkg_name}"
    return 1
  fi
  hash -r 2>/dev/null || true
  if [[ -x "${bootstrap_home}/.local/bin/${bin_name}" ]]; then
    ok "${bin_name} installed successfully at ${bootstrap_home}/.local/bin/${bin_name}"
  elif command -v "$bin_name" >/dev/null 2>&1; then
    ok "${bin_name} installed successfully at $(command -v "$bin_name")"
  else
    warn "${pkg_name} installed, but '${bin_name}' was not found in ${bootstrap_home}/.local/bin. Check 'npm prefix -g'/bin."
    return 1
  fi
}

case "$RUNTIME_CHOICE" in
  claude)
    install_npm_cli "claude" "@anthropic-ai/claude-code" || CLI_INSTALL_FAILED=1
    ;;
  codex)
    install_npm_cli "codex" "@openai/codex" || CLI_INSTALL_FAILED=1
    ;;
  gemini)
    install_npm_cli "gemini" "@google/gemini-cli" || CLI_INSTALL_FAILED=1
    ;;
  both)
    install_npm_cli "claude" "@anthropic-ai/claude-code" || CLI_INSTALL_FAILED=1
    install_npm_cli "codex" "@openai/codex" || CLI_INSTALL_FAILED=1
    ;;
  all)
    install_npm_cli "claude" "@anthropic-ai/claude-code" || CLI_INSTALL_FAILED=1
    install_npm_cli "codex" "@openai/codex" || CLI_INSTALL_FAILED=1
    install_npm_cli "gemini" "@google/gemini-cli" || CLI_INSTALL_FAILED=1
    ;;
  skip)
    info "Skipped CLI installation."
    ;;
  *)
    warn "Unrecognized runtime '${RUNTIME_CHOICE}', defaulting to claude-code."
    ;;
esac

LOCAL_CONNECTION=""
if [[ -z "$CLI_GW_URL$CLI_GW_KEY$CLI_GW_MODEL$CLI_GW_PROXY" ]]; then
  info "检测当前账号的 CLI 模型连接…"
  LOCAL_CONNECTION="$(PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" - "$CONFIG_PATH" "$RUNTIME_CHOICE" <<'PYEOF'
import json, os, sys
from fulcrum.config import default_config_dict, load_config
from fulcrum.core.native_cli import discover_native_clis
cfg = load_config(sys.argv[1]) if os.path.isfile(sys.argv[1]) else None
if cfg and any(g.configured for g in cfg.gateway_pool):
    print("managed")
elif cfg is None or cfg.can_detect_native:
    providers = {"claude": ("claude-code",), "codex": ("codex",)}.get(sys.argv[2], ("claude-code", "codex"))
    verified = discover_native_clis(cfg.runtime if cfg else default_config_dict()["runtime"], providers)
    print(json.dumps(verified))
PYEOF
)"
fi

# ── Step 3: Dynamic Pool Budget & Workspace ──────────────────────────────────
title "Step 3/5 — Dynamic Worker Pool & Local Workspace"

if [[ -z "$LOCAL_CONNECTION" || "$LOCAL_CONNECTION" == "{}" ]]; then
  NODE_NAME="${NODE_NAME:-$(prompt_default "Workstation node name" "$(hostname -s 2>/dev/null || echo local-workstation)")}"
  WORKER_COUNT="${WORKER_COUNT:-$(prompt_default "Max concurrent dynamic workers (0-8, 0 = Solo Chief)" "3")}"
  WORKSPACE_DIR="${WORKSPACE_DIR:-$(prompt_default "Workspace root directory (your git repos)" "${bootstrap_home}/workspace")}"
fi
if [[ -n "$WORKER_COUNT" && ! "$WORKER_COUNT" =~ ^[0-8]$ ]]; then
  warn "Invalid worker count '${WORKER_COUNT}'; using 3."
  WORKER_COUNT="3"
fi

# ── Step 4: Configure 1..N LLM Gateways (Stored Locally 0600) ────────────────
title "Step 4/5 — LLM Gateway Failover Pool"

DEFAULT_URL="https://api.anthropic.com"
DEFAULT_MODEL="claude-sonnet-4-5"
if [[ "$ACTIVE_PROVIDER" == "codex" ]]; then
  DEFAULT_URL="https://api.openai.com/v1"
  DEFAULT_MODEL="gpt-5-codex"
fi

GW_JSON_LINES=""
append_gateway_json() {
  local label="$1" url="$2" key="$3" model="$4" proxy="$5"
  local line
  line="$(GW_L="$label" GW_U="$url" GW_K="$key" GW_M="$model" GW_P="$proxy" "$PYTHON_BIN" -c '
import json, os
print(json.dumps({
    "label": os.environ["GW_L"],
    "base_url": os.environ["GW_U"].rstrip("/"),
    "api_key": os.environ["GW_K"].strip(),
    "model": os.environ["GW_M"].strip(),
    "proxy": os.environ["GW_P"].strip(),
    "enabled": True,
}, ensure_ascii=False))
')"
  if [[ -z "$GW_JSON_LINES" ]]; then
    GW_JSON_LINES="$line"
  else
    GW_JSON_LINES="${GW_JSON_LINES}"$'\n'"${line}"
  fi
}

if [[ -n "$CLI_GW_URL" || -n "$CLI_GW_KEY" ]]; then
  append_gateway_json "Primary Gateway" "${CLI_GW_URL:-$DEFAULT_URL}" "${CLI_GW_KEY}" "${CLI_GW_MODEL:-$DEFAULT_MODEL}" "${CLI_GW_PROXY}"
elif [[ -n "$LOCAL_CONNECTION" && "$LOCAL_CONNECTION" != "{}" ]]; then
  ok "沿用现有模型连接。"
elif [[ "$NON_INTERACTIVE" -eq 0 ]]; then
  printf "${DIM}Press Enter on API Key to skip for now — you can also add/test gateways anytime in the Web Cockpit.${NC}\n"
  gw_idx=1
  while true; do
    def_label="Primary Gateway"
    [[ "$gw_idx" -gt 1 ]] && def_label="Backup Gateway $((gw_idx - 1))"
    gw_label="$(prompt_default "Gateway #${gw_idx} label" "$def_label")"
    gw_url="$(prompt_default "Gateway #${gw_idx} Base URL" "$DEFAULT_URL")"
    gw_model="$(prompt_default "Gateway #${gw_idx} Model" "$DEFAULT_MODEL")"
    printf "Gateway #%d API Key (hidden, Enter to skip): " "$gw_idx"
    read -rs gw_key || true
    printf "\n"
    if [[ -z "$gw_key" ]]; then
      [[ "$gw_idx" -eq 1 ]] && info "Skipped API key for now; Web UI Setup Wizard will guide you on first open."
      break
    fi
    gw_proxy="$(prompt_default "Gateway #${gw_idx} HTTP Proxy (optional, Enter for none)" "")"
    append_gateway_json "$gw_label" "$gw_url" "$gw_key" "$gw_model" "$gw_proxy"
    ok "Queued Gateway #${gw_idx}: ${gw_label} (${gw_url})"
    read -r -p "Add another backup failover gateway? [y/N]: " add_more || true
    [[ "${add_more:-N}" =~ ^[Yy]$ ]] || break
    gw_idx=$((gw_idx + 1))
  done
fi

# ── Step 5: Write Secure Local Config (0600) & Run Preflight Doctor ──────────
title "Step 5/5 — Writing Local Config & Running Readiness Check"

CONFIG_PATH="${CONFIG_PATH/#\~/$bootstrap_home}"

PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" \
FULCRUM_BS_CFG="$CONFIG_PATH" \
FULCRUM_BS_NODE="$NODE_NAME" \
FULCRUM_BS_WS="$WORKSPACE_DIR" \
FULCRUM_BS_PROVIDER="$ACTIVE_PROVIDER" \
FULCRUM_BS_DEFAULT_AGENT="$DEFAULT_AGENT" \
FULCRUM_BS_REQUESTED_RUNTIME="$REQUESTED_RUNTIME" \
FULCRUM_BS_GW_PROVIDER="$GW_PROVIDER" \
FULCRUM_BS_WORKERS="$WORKER_COUNT" \
FULCRUM_BS_NATIVE="$LOCAL_CONNECTION" \
FULCRUM_BS_GWS="$GW_JSON_LINES" \
"$PYTHON_BIN" - <<'PYEOF'
import os, json
from fulcrum.config import (
    build_workers_by_count,
    detect_cli_binary,
    detect_claude_binary,
    detect_codex_binary,
    GatewayProfile,
    init_config_file,
    load_config,
    persist_config,
)

cfg_path = os.environ["FULCRUM_BS_CFG"]
if not os.path.exists(cfg_path):
    init_config_file(cfg_path, force=False, with_token=False, discover_native=False)

cfg = load_config(cfg_path)
cfg.node_name = os.environ["FULCRUM_BS_NODE"] or cfg.node_name
if os.environ["FULCRUM_BS_WS"]:
    cfg.workspace_root = os.path.abspath(os.path.expanduser(os.environ["FULCRUM_BS_WS"]))
os.makedirs(cfg.workspace_root, mode=0o700, exist_ok=True)
if os.environ["FULCRUM_BS_REQUESTED_RUNTIME"] or os.environ["FULCRUM_BS_NATIVE"] in ("", "{}"):
    cfg.runtime["provider"] = os.environ["FULCRUM_BS_PROVIDER"]
    if os.environ.get("FULCRUM_BS_DEFAULT_AGENT"):
        cfg.execution.default_agent = os.environ["FULCRUM_BS_DEFAULT_AGENT"]
cfg.runtime["claude_bin"] = detect_claude_binary(cfg.runtime.get("claude_bin", "claude")) or "claude"
cfg.runtime["codex_bin"] = detect_codex_binary(cfg.runtime.get("codex_bin", "codex")) or "codex"
if "claude" in cfg.agents:
    cfg.agents["claude"].bin = cfg.runtime["claude_bin"]
if "codex" in cfg.agents:
    cfg.agents["codex"].bin = cfg.runtime["codex_bin"]
if "gemini" in cfg.agents:
    cfg.agents["gemini"].bin = detect_cli_binary("gemini", cfg.agents["gemini"].bin) or "gemini"
if os.environ["FULCRUM_BS_WORKERS"]:
    n_workers = int(os.environ["FULCRUM_BS_WORKERS"])
    cfg.workers = build_workers_by_count(n_workers, cfg.workers)
    cfg.execution.max_concurrent_workers = max(1, n_workers)
    cfg.execution.max_write_workers = max(1, min(cfg.execution.max_write_workers, cfg.execution.max_concurrent_workers))

raw_lines = [ln.strip() for ln in os.environ.get("FULCRUM_BS_GWS", "").splitlines() if ln.strip()]
if raw_lines:
    pool = []
    for idx, ln in enumerate(raw_lines):
        d = json.loads(ln)
        gid = "primary" if idx == 0 else ("backup" if idx == 1 else f"backup-{idx}")
        pool.append(
            GatewayProfile(
                id=gid,
                label=d["label"],
                model=d["model"],
                provider=os.environ.get("FULCRUM_BS_GW_PROVIDER") or cfg.runtime["provider"],
                base_url=d["base_url"],
                api_key=d["api_key"],
                proxy=d.get("proxy", ""),
                enabled=bool(d.get("enabled", True)),
            )
        )
    cfg.gateway_pool = pool

native = os.environ["FULCRUM_BS_NATIVE"]
if native and native != "managed" and not raw_lines:
    from fulcrum.core.native_cli import apply_native_clis
    verified = json.loads(native)
    if verified:
        for gateway in cfg.gateway_pool:
            gateway.raw_api_key = ""
    apply_native_clis(cfg.runtime, verified)

persist_config(cfg)
print(f"Saved secure local config to: {cfg.config_path} (mode 0600)")
PYEOF

echo ""
PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" -m fulcrum --config "$CONFIG_PATH" doctor || true

echo ""
if [[ "$CLI_INSTALL_FAILED" -eq 1 ]]; then
  warn "Configuration saved. CLI installation is incomplete. Retry installation from Web settings."
  if [[ "$NON_INTERACTIVE" -eq 1 && "$AUTO_START" -eq 0 && "$INSTALL_SERVICE" -eq 0 ]]; then exit 1; fi
else
  ok "Bootstrap complete!"
fi
printf "  Background daemon: ${BOLD}fulcrum --config \"%s\" service install${NC}\n" "$CONFIG_PATH"
printf "  Foreground serve : ${BOLD}python3 -m fulcrum --config \"%s\" serve${NC}\n" "$CONFIG_PATH"
printf "  Terminal chat    : ${BOLD}python3 -m fulcrum --config \"%s\" chat${NC}\n" "$CONFIG_PATH"
printf "  Web Cockpit      : ${BOLD}http://127.0.0.1:7788${NC}\n"

if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
  PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" -m fulcrum --config "$CONFIG_PATH" service install
elif [[ "$AUTO_START" -eq 1 ]]; then
  exec env PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" -m fulcrum --config "$CONFIG_PATH" serve
elif [[ "$NON_INTERACTIVE" -eq 0 ]]; then
  read -r -p "Install & start Fulcrum as a background service on login? [y/N]: " svc_now || true
  if [[ "${svc_now:-N}" =~ ^[Yy]$ ]]; then
    PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" -m fulcrum --config "$CONFIG_PATH" service install
  else
    read -r -p "Start Fulcrum Web Cockpit in foreground now? [Y/n]: " go_now || true
    if [[ "${go_now:-Y}" =~ ^[Yy]$ ]]; then
      exec env PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}" "$PYTHON_BIN" -m fulcrum --config "$CONFIG_PATH" serve
    fi
  fi
fi
