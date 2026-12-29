"""OS-native user background service management (macOS launchd & Linux systemd --user) for Fulcrum."""

from __future__ import annotations

import os
import plistlib
import re
import shlex
import subprocess
import sys
from typing import Any, Callable, Dict, List, Optional, Sequence

from fulcrum.config import FulcrumConfig, local_web_host, resolve_config_path


_SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,39}$")
_PROXY_ENV_KEYS = ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy")


def require_supported_platform(platform: Optional[str] = None) -> str:
    """Validates OS support (macOS / Linux); raises an actionable error on native Windows."""
    plat = (platform or sys.platform).lower()
    if plat.startswith("darwin"):
        return "darwin"
    if plat.startswith("linux"):
        return "linux"
    raise RuntimeError(
        "Fulcrum 暂不支持原生 Windows（缺少 POSIX fcntl 与进程组信号支持）。"
        "请在 macOS、Linux 或 Windows WSL2 (Ubuntu/Debian) 中安装运行。"
    )


def _normalize_service_name(name: str = "") -> str:
    raw = str(name or "").strip()
    if not raw:
        return ""
    if not _SAFE_NAME_RE.fullmatch(raw) or ".." in raw:
        raise ValueError("服务后缀 --name 仅支持字母、数字及 ._-（长度 1..40）。")
    return raw


def build_service_path(env_path: Optional[str] = None, home: Optional[str] = None) -> str:
    """Constructs a resilient PATH so launchd/systemd always locates claude, codex, gemini, node & git."""
    home_dir = os.path.abspath(os.path.expanduser(home or os.environ.get("HOME") or "~"))
    base = env_path if env_path is not None else os.environ.get("PATH", "")
    candidates = [p for p in base.split(os.pathsep) if p]
    extras = [
        os.path.join(home_dir, ".local", "bin"),
        "/opt/homebrew/bin",
        "/opt/homebrew/sbin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
        "/usr/sbin",
        "/sbin",
    ]
    seen = set()
    ordered: List[str] = []
    for item in candidates + extras:
        if item not in seen:
            seen.add(item)
            ordered.append(item)
    return os.pathsep.join(ordered)


def service_identifiers(
    *,
    platform: Optional[str] = None,
    home: Optional[str] = None,
    name: str = "",
) -> Dict[str, str]:
    """Returns canonical label/unit name and config file path for the target OS."""
    plat = require_supported_platform(platform)
    suffix = _normalize_service_name(name)
    home_dir = os.path.abspath(os.path.expanduser(home or os.environ.get("HOME") or "~"))
    if plat == "darwin":
        label = f"com.fulcrum.agent.{suffix}" if suffix else "com.fulcrum.agent"
        unit_path = os.path.join(home_dir, "Library", "LaunchAgents", f"{label}.plist")
        return {"platform": "darwin", "manager": "launchd", "label": label, "unit_path": unit_path}
    unit = f"fulcrum-{suffix}.service" if suffix else "fulcrum.service"
    unit_path = os.path.join(home_dir, ".config", "systemd", "user", unit)
    return {"platform": "linux", "manager": "systemd", "label": unit, "unit_path": unit_path}


def service_log_paths(cfg: FulcrumConfig, name: str = "") -> Dict[str, str]:
    """Returns dedicated 0700 log directory and stdout/stderr log paths under cfg.data_dir."""
    suffix = _normalize_service_name(name)
    log_dir = os.path.join(cfg.data_dir, "logs")
    prefix = f"fulcrum-{suffix}" if suffix else "fulcrum"
    return {
        "log_dir": log_dir,
        "stdout": os.path.join(log_dir, f"{prefix}.stdout.log"),
        "stderr": os.path.join(log_dir, f"{prefix}.stderr.log"),
    }


def _build_serve_argv(
    *,
    python_bin: str,
    config_path: str,
    host: Optional[str] = None,
    port: Optional[int] = None,
) -> List[str]:
    argv = [os.path.abspath(python_bin), "-m", "fulcrum", "--config", os.path.abspath(config_path), "serve"]
    if host is not None:
        argv.extend(["--host", local_web_host(host)])
    if port is not None:
        if not (1 <= int(port) <= 65535):
            raise ValueError(f"无效端口号：{port}")
        argv.extend(["--port", str(int(port))])
    return argv


def _collect_service_env(config_path: str, *, home: Optional[str] = None, env: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    src = env if env is not None else os.environ
    home_dir = os.path.abspath(os.path.expanduser(home or src.get("HOME") or "~"))
    out = {
        "PATH": build_service_path(src.get("PATH", ""), home=home_dir),
        "HOME": home_dir,
        "FULCRUM_CONFIG": os.path.abspath(config_path),
        "PYTHONUNBUFFERED": "1",
    }
    for key in ("LANG", "LC_ALL", "TERM", "TZ", *_PROXY_ENV_KEYS):
        val = str(src.get(key) or "").strip()
        if val:
            out[key] = val
    return out


def render_launchd_plist(
    *,
    label: str,
    argv: Sequence[str],
    working_dir: str,
    stdout_path: str,
    stderr_path: str,
    env_vars: Dict[str, str],
) -> bytes:
    payload = {
        "Label": label,
        "ProgramArguments": list(argv),
        "WorkingDirectory": working_dir,
        "EnvironmentVariables": dict(env_vars),
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "ThrottleInterval": 5,
        "StandardOutPath": stdout_path,
        "StandardErrorPath": stderr_path,
    }
    return plistlib.dumps(payload, fmt=plistlib.FMT_XML, sort_keys=True)


def render_systemd_unit(
    *,
    description: str,
    argv: Sequence[str],
    working_dir: str,
    stdout_path: str,
    stderr_path: str,
    env_vars: Dict[str, str],
) -> str:
    def _quote_systemd_env(k: str, v: str) -> str:
        clean_v = v.replace("\r", "").replace("\n", "")
        escaped = clean_v.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
        return f'Environment="{k}={escaped}"'

    safe_desc = " ".join(str(description or "Fulcrum").splitlines()).strip()
    safe_wd = working_dir.replace("\r", "").replace("\n", "").replace("%", "%%")
    safe_out = stdout_path.replace("\r", "").replace("\n", "").replace("%", "%%")
    safe_err = stderr_path.replace("\r", "").replace("\n", "").replace("%", "%%")
    exec_start = " ".join(shlex.quote(arg).replace("%", "%%") for arg in argv)
    env_lines = "\n".join(_quote_systemd_env(k, v) for k, v in sorted(env_vars.items()))
    return (
        "[Unit]\n"
        f"Description={safe_desc}\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n"
        "\n"
        "[Service]\n"
        "Type=simple\n"
        f"WorkingDirectory={safe_wd}\n"
        f"{env_lines}\n"
        f"ExecStart={exec_start}\n"
        "Restart=on-failure\n"
        "RestartSec=3\n"
        f"StandardOutput=append:{safe_out}\n"
        f"StandardError=append:{safe_err}\n"
        "\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )


def _write_secure_bytes(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _default_runner(cmd: Sequence[str]) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), capture_output=True, text=True, check=False)


def _launchd_domain(uid: Optional[int] = None) -> str:
    real_uid = os.getuid() if uid is None else int(uid)
    return f"gui/{real_uid}"


def install_service(
    cfg: FulcrumConfig,
    *,
    host: Optional[str] = None,
    port: Optional[int] = None,
    start_now: bool = True,
    name: str = "",
    python_bin: Optional[str] = None,
    platform: Optional[str] = None,
    home: Optional[str] = None,
    uid: Optional[int] = None,
    env: Optional[Dict[str, str]] = None,
    runner: Callable[[Sequence[str]], subprocess.CompletedProcess] = _default_runner,
) -> Dict[str, Any]:
    ident = service_identifiers(platform=platform, home=home, name=name)
    logs = service_log_paths(cfg, name=name)
    os.makedirs(logs["log_dir"], mode=0o700, exist_ok=True)
    os.chmod(logs["log_dir"], 0o700)

    config_path = resolve_config_path(cfg.config_path)
    home_dir = os.path.abspath(os.path.expanduser(home or os.environ.get("HOME") or "~"))
    work_dir = cfg.workspace_root if os.path.isdir(cfg.workspace_root) else home_dir
    argv = _build_serve_argv(
        python_bin=python_bin or sys.executable,
        config_path=config_path,
        host=host,
        port=port,
    )
    env_vars = _collect_service_env(config_path, home=home_dir, env=env)

    if ident["platform"] == "darwin":
        content = render_launchd_plist(
            label=ident["label"],
            argv=argv,
            working_dir=work_dir,
            stdout_path=logs["stdout"],
            stderr_path=logs["stderr"],
            env_vars=env_vars,
        )
        _write_secure_bytes(ident["unit_path"], content)
        domain = _launchd_domain(uid)
        target = f"{domain}/{ident['label']}"
        started = False
        if start_now:
            runner(["launchctl", "bootout", target])
            boot = runner(["launchctl", "bootstrap", domain, ident["unit_path"]])
            if boot.returncode != 0:
                detail = (boot.stderr or boot.stdout or "").strip()
                raise RuntimeError(f"launchctl bootstrap 失败（退出码 {boot.returncode}）：{detail}")
            kick = runner(["launchctl", "kickstart", "-k", target])
            if kick.returncode != 0:
                detail = (kick.stderr or kick.stdout or "").strip()
                raise RuntimeError(f"launchctl kickstart 失败（退出码 {kick.returncode}）：{detail}")
            started = True
        return {
            "ok": True,
            **ident,
            "config_path": config_path,
            "stdout_log": logs["stdout"],
            "stderr_log": logs["stderr"],
            "started": started,
            "argv": argv,
        }

    unit_text = render_systemd_unit(
        description=f"Fulcrum Super Agent Workbench ({cfg.node_name})",
        argv=argv,
        working_dir=work_dir,
        stdout_path=logs["stdout"],
        stderr_path=logs["stderr"],
        env_vars=env_vars,
    )
    _write_secure_bytes(ident["unit_path"], unit_text.encode("utf-8"))
    reload_res = runner(["systemctl", "--user", "daemon-reload"])
    if reload_res.returncode != 0:
        detail = (reload_res.stderr or reload_res.stdout or "").strip()
        raise RuntimeError(f"systemctl --user daemon-reload 失败：{detail}")
    enable_cmd = ["systemctl", "--user", "enable", "--now", ident["label"]] if start_now else ["systemctl", "--user", "enable", ident["label"]]
    en_res = runner(enable_cmd)
    if en_res.returncode != 0:
        detail = (en_res.stderr or en_res.stdout or "").strip()
        raise RuntimeError(f"{' '.join(enable_cmd)} 失败：{detail}")
    return {
        "ok": True,
        **ident,
        "config_path": config_path,
        "stdout_log": logs["stdout"],
        "stderr_log": logs["stderr"],
        "started": bool(start_now),
        "argv": argv,
    }


def control_service(
    action: str,
    *,
    name: str = "",
    platform: Optional[str] = None,
    home: Optional[str] = None,
    uid: Optional[int] = None,
    runner: Callable[[Sequence[str]], subprocess.CompletedProcess] = _default_runner,
) -> Dict[str, Any]:
    if action not in ("start", "stop", "restart", "uninstall"):
        raise ValueError(f"不支持的服务操作：{action}")
    ident = service_identifiers(platform=platform, home=home, name=name)
    installed = os.path.isfile(ident["unit_path"])
    if action != "uninstall" and not installed:
        raise RuntimeError(f"尚未安装后台服务（未找到 {ident['unit_path']}）。请先运行 `fulcrum service install`。")

    if ident["platform"] == "darwin":
        domain = _launchd_domain(uid)
        target = f"{domain}/{ident['label']}"
        if action == "start":
            # Bootstrap if not yet loaded, then kickstart.
            check = runner(["launchctl", "print", target])
            if check.returncode != 0:
                boot = runner(["launchctl", "bootstrap", domain, ident["unit_path"]])
                if boot.returncode != 0:
                    raise RuntimeError(f"启动服务失败：{(boot.stderr or boot.stdout or '').strip()}")
            kick = runner(["launchctl", "kickstart", "-k", target])
            if kick.returncode != 0:
                raise RuntimeError(f"启动服务失败：{(kick.stderr or kick.stdout or '').strip()}")
        elif action == "stop":
            runner(["launchctl", "bootout", target])
        elif action == "restart":
            runner(["launchctl", "bootout", target])
            boot = runner(["launchctl", "bootstrap", domain, ident["unit_path"]])
            if boot.returncode != 0:
                raise RuntimeError(f"重启服务失败：{(boot.stderr or boot.stdout or '').strip()}")
            kick = runner(["launchctl", "kickstart", "-k", target])
            if kick.returncode != 0:
                raise RuntimeError(f"重启服务失败：{(kick.stderr or kick.stdout or '').strip()}")
        elif action == "uninstall":
            runner(["launchctl", "bootout", target])
            if installed:
                os.unlink(ident["unit_path"])
        return {"ok": True, "action": action, **ident}

    # Linux systemd --user
    if action == "uninstall":
        runner(["systemctl", "--user", "disable", "--now", ident["label"]])
        if installed:
            os.unlink(ident["unit_path"])
        runner(["systemctl", "--user", "daemon-reload"])
        return {"ok": True, "action": action, **ident}

    res = runner(["systemctl", "--user", action, ident["label"]])
    if res.returncode != 0:
        raise RuntimeError(f"systemctl --user {action} 失败：{(res.stderr or res.stdout or '').strip()}")
    return {"ok": True, "action": action, **ident}


def service_status(
    cfg: FulcrumConfig,
    *,
    name: str = "",
    platform: Optional[str] = None,
    home: Optional[str] = None,
    uid: Optional[int] = None,
    runner: Callable[[Sequence[str]], subprocess.CompletedProcess] = _default_runner,
) -> Dict[str, Any]:
    ident = service_identifiers(platform=platform, home=home, name=name)
    logs = service_log_paths(cfg, name=name)
    installed = os.path.isfile(ident["unit_path"])
    running = False
    pid: Optional[int] = None
    state = "not_installed" if not installed else "stopped"

    if installed:
        if ident["platform"] == "darwin":
            target = f"{_launchd_domain(uid)}/{ident['label']}"
            res = runner(["launchctl", "print", target])
            out = res.stdout or ""
            if res.returncode == 0:
                m_pid = re.search(r"\bpid\s*=\s*(\d+)", out)
                if m_pid:
                    pid = int(m_pid.group(1))
                m_state = re.search(r"\bstate\s*=\s*([A-Za-z0-9_-]+)", out)
                raw_state = (m_state.group(1) if m_state else "").lower()
                running = (raw_state == "running") or (pid is not None and pid > 0)
                state = raw_state or ("running" if running else "loaded")
        else:
            res = runner(["systemctl", "--user", "show", "--property=MainPID,ActiveState,SubState", ident["label"]])
            props: Dict[str, str] = {}
            for line in (res.stdout or "").splitlines():
                if "=" in line:
                    k, v = line.split("=", 1)
                    props[k.strip()] = v.strip()
            active = props.get("ActiveState", "")
            sub = props.get("SubState", "")
            raw_pid = props.get("MainPID", "0")
            if raw_pid.isdigit() and int(raw_pid) > 0:
                pid = int(raw_pid)
            running = active == "active"
            state = f"{active} ({sub})" if active and sub else (active or "stopped")

    return {
        "ok": True,
        **ident,
        "installed": installed,
        "running": running,
        "state": state,
        "pid": pid,
        "stdout_log": logs["stdout"],
        "stderr_log": logs["stderr"],
    }


def read_service_logs(
    cfg: FulcrumConfig,
    *,
    name: str = "",
    lines: int = 80,
    stderr: bool = False,
) -> Dict[str, Any]:
    logs = service_log_paths(cfg, name=name)
    path = logs["stderr"] if stderr else logs["stdout"]
    max_lines = max(1, min(5000, int(lines)))
    if not os.path.isfile(path):
        return {"ok": True, "path": path, "exists": False, "content": ""}
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        all_lines = fh.readlines()
    tail = "".join(all_lines[-max_lines:])
    return {"ok": True, "path": path, "exists": True, "content": tail}
