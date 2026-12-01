import base64
import copy
import json
from pathlib import Path
import threading
import unittest
from unittest.mock import patch

from dashboard import log_metrics
from controller.results import task_result
from dashboard.checkpoint_projection import binding_digest


class EvaluationMetricsTests(unittest.TestCase):
    run_id = 'run_' + '1' * 32
    source = 'run_' + '2' * 32
    at = '2026-11-02T00:00:00+00:00'

    def binding(self):
        return dict(format='evaluation_stage_v1', digest_key='evaluation_signature',
                    config_sha256='a' * 64, worker_id='ubuntu-second', max_steps=1490,
                    expected_frames=1490, source_run_id=self.source,
                    interaction_route='official_15m', checkpoint_sha256='b' * 64,
                    contract_sha256='c' * 64)

    def events(self):
        checkpoint = dict(sha256='b' * 64, contract_sha256='c' * 64)
        launch = dict(event='fixed_final_evaluation_resolved', source_run_id=self.source,
                      evaluation_signature='a' * 64, checkpoint=checkpoint,
                      interaction_route='official_15m', training=False, heldout_access=False)
        stage = dict(event='evaluation_stage', run_id=self.run_id, worker_id='ubuntu-second',
                     evaluation_signature='a' * 64, checkpoint=checkpoint,
                     training=False, validation_access=True, heldout_access=False,
                     optimizer_updates=0, completed_forwards=0, status='receiver_loading',
                     elapsed_seconds=3)
        return [launch, stage,
                {**stage, 'status': 'cooperative_inference', 'completed_forwards': 1,
                 'eta_seconds': 5000, 'elapsed_seconds': 10},
                {**stage, 'status': 'metrics_running', 'completed_forwards': 1490,
                 'eta_seconds': 0, 'elapsed_seconds': 6000},
                {**stage, 'status': 'completed_pqr_native_c0_official1490_validation',
                 'completed_forwards': 1490, 'eta_seconds': 0, 'elapsed_seconds': 6010}]

    def page(self, events, offset=0):
        raw = ''.join(json.dumps(e) + '\n' for e in events).encode()
        return dict(run_id=self.run_id, stream='stdout', offset=offset,
                    next_offset=offset + len(raw), data_base64=base64.b64encode(raw).decode())

    def test_eval_frames_eta_and_projection_without_training_loss(self):
        binding = self.binding()
        state = log_metrics.consume({}, self.page(self.events()), self.run_id,
                                    'a' * 64, 1490, self.at, binding)
        self.assertTrue(state['verified'])
        self.assertEqual([p['step'] for p in state['points']], [0, 1, 1490])
        self.assertEqual(state['points'][1]['metrics']['evaluation/eta_seconds'], 5000)
        self.assertEqual(state['points'][-1]['evaluation_stage'], self.events()[-1]['status'])
        for point in state['points']:
            self.assertEqual(point['phase'], 'validation')
            self.assertIsNone(point['loss'])
            self.assertNotIn('train/loss', point['metrics'])
        bridge = object.__new__(log_metrics.LogBridge)
        bridge.task = dict(run_id=self.run_id, worker='ubuntu-second')
        bridge.config_dir = 'unused'
        bridge.lock = threading.Lock()
        bridge.state = dict(state, config_sha256='a' * 64)
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)):
            result = bridge.supplement(dict(run_id=self.run_id,
                task=dict(kind='data'), latest=dict(status='RUNNING'), connection='stale'))
        self.assertEqual(result['latest']['status'], 'RUNNING')
        self.assertEqual(result['latest']['phase'], 'validation')
        self.assertIsNone(result['latest']['updates'])
        self.assertIsNone(result['latest']['loss'])
        self.assertEqual(task_result(result)['progress']['completed'], 1490)
        self.assertEqual(task_result(result)['progress']['total'], 1490)
        self.assertEqual(result['log_metrics']['epoch_basis'], 'reported_evaluation')
        self.assertEqual(result['connection'], 'stale')

    def test_eval_identity_fails_closed_and_legacy_training_stays_unchanged(self):
        for key, value in [('worker_id', 'lab118'), ('run_id', self.source),
                           ('evaluation_signature', 'd' * 64), ('completed_forwards', 1491),
                           ('training', True)]:
            with self.subTest(key=key):
                events = self.events()[:2]
                events[-1][key] = value
                with self.assertRaises(ValueError):
                    log_metrics.consume({}, self.page(events), self.run_id, 'a' * 64,
                                        1490, self.at, self.binding())
        legacy = [dict(event='training_launch', config_sha256='a' * 64),
                  dict(event='training_progress', step=1, loss=4.2, lr=[0.01])]
        state = log_metrics.consume({}, self.page(legacy), self.run_id, 'a' * 64, 10, self.at)
        self.assertEqual(state['points'][0]['phase'], 'train')
        self.assertEqual(state['points'][0]['loss'], 4.2)

    def test_parser_revision_replays_old_unverified_eval_cursor_only(self):
        old = self.binding()
        revised = dict(old, parser_revision=1)
        bridge = object.__new__(log_metrics.LogBridge)
        bridge.task = dict(run_id=self.run_id, worker='ubuntu-second')
        bridge.config_dir = 'unused'
        bridge.cache = Path('unused')
        bridge.lock = threading.Lock()
        bridge.state = dict(config_sha256='a' * 64, binding_sha256=binding_digest(old),
                            offset=107432, points=[], pending='')
        offsets = []
        def query(action, payload):
            self.assertEqual(action, 'run.logs')
            offsets.append(payload['after_offset'])
            return self.page(self.events())
        bridge.query = query
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=revised)), patch.object(log_metrics, 'atomic_json'):
            bridge.poll()
        self.assertEqual(offsets, [0])
        self.assertTrue(bridge.state['verified'])
        self.assertEqual(bridge.state['binding_sha256'], binding_digest(revised))
        self.assertEqual(bridge.state['points'][-1]['step'], 1490)
        self.assertIsNone(bridge.state['points'][-1]['loss'])

    def test_cooptrack_trained_route_uses_same_verified_eval_parser(self):
        binding = self.binding()
        binding['interaction_route'] = 'native_trained_3p5m_partial_assignment'
        events = self.events()
        events[0]['interaction_route'] = binding['interaction_route']
        state = log_metrics.consume({}, self.page(events), self.run_id,
                                    'a' * 64, 1490, self.at, binding)
        self.assertTrue(state['verified'])
        self.assertEqual(state['points'][-1]['step'], 1490)
        self.assertIsNone(state['points'][-1]['loss'])


if __name__ == '__main__':
    unittest.main()
