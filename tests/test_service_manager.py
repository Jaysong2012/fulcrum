"""Unit & CLI integration tests for OS-native background service management and packaging hygiene."""

from __future__ import annotations

import io
import json
import os
import plistlib
import stat
import subprocess
import tempfile
import unittest
from typing import Any, List, Sequence
from unittest.mock import patch

from fulcrum.cli import build_parser, cmd_service
from fulcrum.config import load_config, write_json_secure
from fulcrum.service_manager import (
    build_service_path,
    control_service,
    install_service,
    read_service_logs,
    require_supported_platform,
    service_identifiers,
    service_status,
)


def _ok_proc(stdout: str = "", stderr: str = "", code: int = 0) -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(args=[], returncode=code, stdout=stdout, stderr=stderr)


class TestServiceManager(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.home = os.path.join(self._tmp.name, "home")
        os.makedirs(self.home, exist_ok=True)
        self.cfg_path = os.path.join(self.home, ".fulcrum", "config.json")
        write_json_secure(
            self.cfg_path,
            {
                "node_name": "friend-mac",
                "data_dir": os.path.join(self.home, ".fulcrum", "data"),
                "workspace_root": os.path.join(self.home, "workspace"),
                "worktrees_root": os.path.join(self.home, ".fulcrum", "worktrees"),
            },
        )
        os.makedirs(os.path.join(self.home, "workspace"), exist_ok=True)
        self.cfg = load_config(self.cfg_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_windows_platform_rejected_with_wsl2_guidance(self) -> None:
        with self.assertRaises(RuntimeError) as ctx:
            require_supported_platform("win32")
        self.assertIn("WSL2", str(ctx.exception))
        self.assertEqual(require_supported_platform("darwin"), "darwin")
        self.assertEqual(require_supported_platform("linux"), "linux")

    def test_build_service_path_preserves_and_enriches_entries(self) -> None:
        out = build_service_path("/custom/nvm/bin:/usr/bin", home=self.home)
        parts = out.split(os.pathsep)
        self.assertEqual(parts[0], "/custom/nvm/bin")
        self.assertIn(os.path.join(self.home, ".local", "bin"), parts)
        self.assertIn("/opt/homebrew/bin", parts)
        # No duplicate entries
        self.assertEqual(len(parts), len(set(parts)))

    def test_macos_launchd_install_status_control_and_uninstall(self) -> None:
        cmds: List[List[str]] = []

        def fake_runner(cmd: Sequence[str]) -> subprocess.CompletedProcess:
            cmds.append(list(cmd))
            if cmd[:2] == ["launchctl", "print"]:
                return _ok_proc(stdout="gui/501/com.fulcrum.agent = {\n  state = running\n  pid = 4242\n}\n")
            return _ok_proc()

        res = install_service(
            self.cfg,
            host="127.0.0.1",
            port=7799,
            start_now=True,
            platform="darwin",
            home=self.home,
            uid=501,
            python_bin="/usr/bin/python3",
            env={"PATH": "/custom/bin", "HOME": self.home, "HTTPS_PROXY": "http://127.0.0.1:7890"},
            runner=fake_runner,
        )
        self.assertTrue(res["ok"])
        self.assertTrue(res["started"])
        self.assertEqual(res["label"], "com.fulcrum.agent")
        plist_path = res["unit_path"]
        self.assertTrue(os.path.isfile(plist_path))
        self.assertEqual(stat.S_IMODE(os.stat(plist_path).st_mode), 0o600)

        with open(plist_path, "rb") as fh:
            plist_data = plistlib.load(fh)
        self.assertEqual(plist_data["Label"], "com.fulcrum.agent")
        self.assertIn("--port", plist_data["ProgramArguments"])
        self.assertIn("7799", plist_data["ProgramArguments"])
        self.assertEqual(plist_data["EnvironmentVariables"]["HTTPS_PROXY"], "http://127.0.0.1:7890")
        self.assertIn("/custom/bin", plist_data["EnvironmentVariables"]["PATH"])
        self.assertTrue(plist_data["RunAtLoad"])

        # Status parses PID & running state
        st = service_status(self.cfg, platform="darwin", home=self.home, uid=501, runner=fake_runner)
        self.assertTrue(st["installed"])
        self.assertTrue(st["running"])
        self.assertEqual(st["pid"], 4242)

        # Restart & stop & uninstall
        control_service("restart", platform="darwin", home=self.home, uid=501, runner=fake_runner)
        control_service("stop", platform="darwin", home=self.home, uid=501, runner=fake_runner)
        control_service("uninstall", platform="darwin", home=self.home, uid=501, runner=fake_runner)
        self.assertFalse(os.path.isfile(plist_path))
        self.assertTrue(any(c[:2] == ["launchctl", "bootstrap"] for c in cmds))
        self.assertTrue(any(c[:2] == ["launchctl", "kickstart"] for c in cmds))
        self.assertTrue(any(c[:2] == ["launchctl", "bootout"] for c in cmds))

    def test_linux_systemd_install_status_and_uninstall(self) -> None:
        cmds: List[List[str]] = []

        def fake_runner(cmd: Sequence[str]) -> subprocess.CompletedProcess:
            cmds.append(list(cmd))
            if cmd[:3] == ["systemctl", "--user", "show"]:
                return _ok_proc(stdout="MainPID=9001\nActiveState=active\nSubState=running\n")
            return _ok_proc()

        res = install_service(
            self.cfg,
            start_now=True,
            name="work",
            platform="linux",
            home=self.home,
            python_bin="/usr/bin/python3",
            env={"PATH": "/usr/local/bin", "HOME": self.home},
            runner=fake_runner,
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["label"], "fulcrum-work.service")
        unit_path = res["unit_path"]
        self.assertTrue(os.path.isfile(unit_path))
        self.assertEqual(stat.S_IMODE(os.stat(unit_path).st_mode), 0o600)
        with open(unit_path, "r", encoding="utf-8") as fh:
            unit_text = fh.read()
        self.assertIn("ExecStart=", unit_text)
        self.assertIn("Restart=on-failure", unit_text)
        self.assertIn("FULCRUM_CONFIG=", unit_text)

        st = service_status(self.cfg, name="work", platform="linux", home=self.home, runner=fake_runner)
        self.assertTrue(st["running"])
        self.assertEqual(st["pid"], 9001)
        self.assertEqual(st["state"], "active (running)")

        control_service("uninstall", name="work", platform="linux", home=self.home, runner=fake_runner)
        self.assertFalse(os.path.isfile(unit_path))
        self.assertIn(["systemctl", "--user", "daemon-reload"], cmds)
        self.assertIn(["systemctl", "--user", "enable", "--now", "fulcrum-work.service"], cmds)

    def test_invalid_service_name_rejected(self) -> None:
        with self.assertRaises(ValueError):
            service_identifiers(platform="darwin", home=self.home, name="../escape")

    def test_read_service_logs_and_cli_wiring(self) -> None:
        log_dir = os.path.join(self.cfg.data_dir, "logs")
        os.makedirs(log_dir, mode=0o700, exist_ok=True)
        out_log = os.path.join(log_dir, "fulcrum.stdout.log")
        with open(out_log, "w", encoding="utf-8") as fh:
            fh.write("line1\nline2\nline3\n")
        res = read_service_logs(self.cfg, lines=2)
        self.assertTrue(res["exists"])
        self.assertEqual(res["content"], "line2\nline3\n")

        parser = build_parser()
        args = parser.parse_args(["--config", self.cfg_path, "service", "logs", "--lines", "2"])
        buf = io.StringIO()
        with patch("sys.stdout", buf):
            rc = cmd_service(args)
        self.assertEqual(rc, 0)
        self.assertEqual(buf.getvalue(), "line2\nline3\n")

    def test_packaged_bootstrap_script_is_real_executable_file_not_symlink(self) -> None:
        import fulcrum

        pkg_dir = os.path.dirname(os.path.abspath(fulcrum.__file__))
        bs_path = os.path.join(pkg_dir, "bootstrap.sh")
        self.assertTrue(os.path.isfile(bs_path))
        self.assertFalse(os.path.islink(bs_path), "fulcrum/bootstrap.sh must be a real file for clean wheel builds")
        self.assertTrue(os.access(bs_path, os.X_OK))


if __name__ == "__main__":
    unittest.main()
