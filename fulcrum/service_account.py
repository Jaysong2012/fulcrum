"""Run a fresh Linux installation under a dedicated, unprivileged OS identity."""
import json
import os
import pwd
import stat
import subprocess
import sys

from fulcrum.config import config_from_dict, resolve_config_path


def enter_service_account(config_path=None, *, initialize=False):
    if not sys.platform.startswith("linux") or os.geteuid() != 0:
        return

    path = resolve_config_path(config_path)
    if os.path.isfile(path) and os.stat(path).st_uid == 0:
        # An existing administrator-owned installation keeps its data, credentials and identity.
        # Never interpret configuration from a directory writable by another user as root.
        parent = os.path.abspath(path)
        while True:
            info = os.lstat(parent)
            sticky_dir = stat.S_ISDIR(info.st_mode) and info.st_mode & stat.S_ISVTX
            if info.st_uid != 0 or (info.st_mode & 0o022 and not sticky_dir):
                raise ValueError("现有 root 配置的路径可由其他用户修改，请使用服务账号自己的配置。")
            if parent == "/":
                break
            parent = os.path.dirname(parent)
        if not initialize:
            return
        with open(path, encoding="utf-8") as fh:
            config = config_from_dict(path, json.load(fh))
        if all((s.permission_mode or config.runtime["permission_mode"]) in ("safe", "read_only")
               for s in config.all_seats()):
            return
        # Switching identities cannot carry existing private state and credentials along implicitly.
        raise ValueError("已有 root 配置包含全自动席位。请迁移配置、数据和工作区给普通账号，"
                         "或用 --config /var/lib/fulcrum/.fulcrum/config.json 初始化独立实例。")

    try:
        account = pwd.getpwnam("fulcrum")
    except KeyError:
        if not initialize:
            raise ValueError("请先执行 fulcrum init 初始化服务账号，或以普通用户运行该命令。") from None
        useradd = "/usr/sbin/useradd"
        if not os.path.isfile(useradd):
            raise ValueError("请安装系统的 useradd，或使用已有普通账号初始化 Fulcrum。")
        result = subprocess.run([useradd, "--system", "--user-group", "--create-home",
                                 "--home-dir", "/var/lib/fulcrum", "--shell", "/usr/sbin/nologin",
                                 "fulcrum"], env={"PATH": os.defpath}, capture_output=True)
        try:
            account = pwd.getpwnam("fulcrum")
        except KeyError:
            raise ValueError(f"创建 fulcrum 服务账号失败（useradd 退出码 {result.returncode}）。") from None

    if account.pw_uid <= 0 or account.pw_gid <= 0 or not os.path.isabs(account.pw_dir):
        raise ValueError("fulcrum 账号需要普通 UID、GID 和独立主目录。")
    explicit = config_path or os.environ.get("FULCRUM_CONFIG")
    os.setgroups([])
    os.setgid(account.pw_gid)
    os.setuid(account.pw_uid)
    os.umask(0o077)
    # Start the daemon and all CLIs with the service user's home and no administrator credentials.
    env = {k: os.environ[k] for k in ("LANG", "LC_ALL", "TERM", "TZ") if k in os.environ}
    env.update(HOME=account.pw_dir, SHELL="/bin/bash", USER=account.pw_name, LOGNAME=account.pw_name,
               PATH=os.pathsep.join((os.path.join(account.pw_dir, ".local/bin"), "/usr/local/bin", os.defpath)))
    if explicit:
        env["FULCRUM_CONFIG"] = str(explicit)
    os.environ.clear()
    os.environ.update(env)
    if not os.access(account.pw_dir, os.W_OK | os.X_OK) or os.stat(account.pw_dir).st_uid != account.pw_uid:
        raise ValueError("fulcrum 账号需要自己拥有且可写的主目录。")
    if not os.access(__file__, os.R_OK) or not os.access(sys.executable, os.X_OK):
        raise ValueError("请将 Fulcrum 安装在服务账号可读的位置（例如 /opt/fulcrum），并使用该账号可执行的 Python。")
    if not os.access(os.getcwd(), os.X_OK):
        if explicit and not os.path.isabs(explicit) and not explicit.startswith("~"):
            raise ValueError("服务账号无法进入原工作目录，请使用可访问的绝对配置路径。")
        os.chdir(account.pw_dir)
    print(f"Fulcrum 使用普通账号 {account.pw_name}（UID {account.pw_uid}），主目录 {account.pw_dir}。", file=sys.stderr)


if __name__ == "__main__":
    # Direct invocation of scripts/bootstrap.sh takes the same path as the Python CLI.
    config, script, *args = sys.argv[1:]
    try:
        enter_service_account(config or None, initialize=True)
        os.environ["FULCRUM_BOOTSTRAP_PYTHON"] = sys.executable
        os.execv("/bin/bash", ["bash", "-c", 'source "$1" "${@:2}"', "fulcrum-bootstrap", script, *args])
    except (OSError, ValueError) as exc:
        sys.exit(str(exc))
