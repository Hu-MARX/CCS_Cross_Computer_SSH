"""Offline coverage of the public CLI SSH timeout, without invoking SSH."""

import io
import subprocess
import unittest
from contextlib import redirect_stderr
from unittest.mock import patch

from controller.gateway_cli import _parser, _worker_targets
from controller.remote import OpenSSHRunner


class GatewaySSHTimeoutTests(unittest.TestCase):
    def test_explicit_timeout_reaches_both_ssh_runners_and_preserves_hostkeys(self):
        calls = []

        def capture(argv, **kwargs):
            calls.append((argv, kwargs))
            return subprocess.CompletedProcess(argv, 0, '{}', '')

        def remote_factory(*args, **kwargs):
            return OpenSSHRunner(*args, command_runner=capture, **kwargs)

        args = _parser().parse_args([
            '--host', '198.51.100.34', '--user', 'ubuntu',
            '--known-hosts', 'trusted-known-hosts', '--identity-file', 'test-identity',
            '--ssh-connect-timeout', '60', 'request', '--file', '-',
        ])
        with patch('controller.gateway_cli.OpenSSHRunner', side_effect=remote_factory):
            remote, workspace, _, _ = _worker_targets(args)
        for runner in (remote, workspace):
            self.assertEqual(runner.connect_timeout, 60)
            runner._run(['health', '--json'])
        self.assertEqual(len(calls), 2)
        for argv, kwargs in calls:
            self.assertIn('ConnectTimeout=60', argv)
            self.assertIn('StrictHostKeyChecking=yes', argv)
            self.assertIn('UserKnownHostsFile=trusted-known-hosts', argv)
            self.assertIn('IdentitiesOnly=yes', argv)
            self.assertEqual(kwargs['timeout'], 90)

    def test_default_remains_ten_and_invalid_values_are_rejected_offline(self):
        self.assertEqual(_parser().parse_args(['describe']).ssh_connect_timeout, 10)
        for invalid in ('0', '-1', '601', '1.5'):
            with self.subTest(invalid=invalid), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    _parser().parse_args(['--ssh-connect-timeout', invalid, 'describe'])
                self.assertEqual(raised.exception.code, 2)

    def test_command_budget_is_independent_and_observation_bounded(self):
        calls = []

        def capture(argv, **kwargs):
            calls.append((argv, kwargs))
            return subprocess.CompletedProcess(argv, 0, '{}', '')

        def remote_factory(*args, **kwargs):
            return OpenSSHRunner(*args, command_runner=capture, **kwargs)

        args = _parser().parse_args([
            '--host', '198.51.100.34', '--ssh-connect-timeout', '60',
            '--ssh-command-timeout', '300', 'request', '--file', '-',
        ])
        with patch('controller.gateway_cli.OpenSSHRunner', side_effect=remote_factory):
            remote, workspace, _, _ = _worker_targets(args)
        for runner in (remote, workspace):
            self.assertEqual(runner.connect_timeout, 60)
            self.assertEqual(runner.command_timeout, 300)
            runner._run(['health', '--json'])
            self.assertEqual(calls[-1][1]['timeout'], 300)
            self.assertIn('ConnectTimeout=60', calls[-1][0])
            self.assertIn('StrictHostKeyChecking=yes', calls[-1][0])
            runner._run(['health', '--json'], timeout=9)
            self.assertEqual(calls[-1][1]['timeout'], 9)
            with runner.observation_budget(3):
                runner._run(['health', '--json'])
                self.assertGreater(calls[-1][1]['timeout'], 0)
                self.assertLessEqual(calls[-1][1]['timeout'], 3)
        self.assertIsNone(_parser().parse_args(['describe']).ssh_command_timeout)
        for invalid in ('0', '-1', '3601', '1.5'):
            with self.subTest(invalid=invalid), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    _parser().parse_args(['--ssh-command-timeout', invalid, 'describe'])
                self.assertEqual(raised.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
