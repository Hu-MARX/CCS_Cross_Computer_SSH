"""The dashboard uses the same long-handshake budget as the agent route."""
import unittest
from pathlib import Path
from dashboard.log_metrics import LogBridge


class DashboardSSHBudgetTests(unittest.TestCase):
    def test_bridge_passes_explicit60_without_mutation_retry(self):
        bridge = LogBridge(Path('nonexistent-test-dashboard-root'),
            {'run_id': 'run_' + '1' * 32}, Path('fleet.json'),
            Path('known_hosts'), Path('identity'))
        position = bridge.command.index('--ssh-connect-timeout')
        self.assertEqual(bridge.command[position + 1], '60')
        self.assertEqual(bridge.command[-3:], ['request', '--file', '-'])


if __name__ == '__main__':
    unittest.main()
