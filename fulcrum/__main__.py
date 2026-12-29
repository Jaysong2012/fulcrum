"""CLI entry point for `python3 -m fulcrum`."""

import sys

if sys.platform == "win32":
    sys.stderr.write(
        "Fulcrum 暂不支持原生 Windows（缺少 POSIX fcntl 与进程组信号支持）。\n"
        "请在 macOS、Linux 或 Windows WSL2 (Ubuntu/Debian) 中安装运行。\n"
    )
    raise SystemExit(1)

from fulcrum.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
