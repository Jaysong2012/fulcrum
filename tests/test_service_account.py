"""Exercise Linux account selection without changing the test runner's identity."""
import os
import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import patch

from fulcrum import service_account


class TestServiceAccount(unittest.TestCase):
    def test_ordinary_user_keeps_identity_and_environment(self):
        before = dict(os.environ)
        with patch.object(os, "geteuid", return_value=1001), patch.object(service_account.pwd, "getpwnam") as lookup:
            service_account.enter_service_account(initialize=True)
        lookup.assert_not_called()
        self.assertEqual(dict(os.environ), before)

    def test_root_cli_requires_a_trusted_config_or_service_identity(self):
        with patch.object(service_account.sys, "platform", "linux"), patch.object(os, "geteuid", return_value=0), \
             patch.object(os.path, "isfile", return_value=False), patch.object(service_account.pwd, "getpwnam", side_effect=KeyError):
            with self.assertRaisesRegex(ValueError, "fulcrum init"):
                service_account.enter_service_account()

    def test_first_linux_start_creates_account_then_drops_all_privileges(self):
        account = SimpleNamespace(pw_name="fulcrum", pw_dir="/var/lib/fulcrum", pw_uid=999, pw_gid=998)
        with ExitStack() as stack:
            mock = stack.enter_context
            mock(patch("builtins.print"))
            mock(patch.object(service_account.sys, "platform", "linux"))
            mock(patch.object(os, "geteuid", return_value=0))
            mock(patch.object(service_account, "resolve_config_path", return_value="/new/config.json"))
            mock(patch.object(os.path, "isfile", side_effect=lambda p: p == "/usr/sbin/useradd"))
            mock(patch.object(service_account.pwd, "getpwnam", side_effect=[KeyError(), account, account]))
            create = mock(patch.object(service_account.subprocess, "run"))
            changes = []
            for operation in ("setuid", "setgid", "setgroups"):
                mock(patch.object(os, operation, side_effect=lambda val, op=operation: changes.append((op, val))))
            mock(patch.object(os, "umask"))
            mock(patch.object(os, "access", return_value=True))
            mock(patch.object(os, "stat", return_value=SimpleNamespace(st_uid=account.pw_uid)))
            mock(patch.dict(os.environ, {"HOME": "/root", "SSH_AUTH_SOCK": "admin-socket"}, clear=True))
            for attempt in range(2):
                service_account.enter_service_account(initialize=True)
                self.assertEqual(changes[attempt * 3:], [("setgroups", []), ("setgid", 998), ("setuid", 999)])
                self.assertEqual(os.environ["HOME"], account.pw_dir)
                self.assertNotIn("SSH_AUTH_SOCK", os.environ)
            create.assert_called_once()
            self.assertEqual(create.call_args.args[0][-1], "fulcrum")
