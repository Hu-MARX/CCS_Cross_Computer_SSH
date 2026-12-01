"""Unsigned PQR3D launch binding is explicit; older digest gates stay strict."""
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from controller.configuration import spec_digest
from controller.results import task_result
from dashboard import log_metrics
from examples.mock_workflow import make_spec
from scripts import register_experiment_dashboard as registration


class PQR3DDashboardTests(unittest.TestCase):
    def events(self):
        return [dict(event='training_launch', model='PQR3D-R50-Griffin-vz',
                     worker_id='ubuntu-second', epochs=24, total_steps=16536,
                     updates_per_epoch=689, batch_size=8, micro_batch_size=1,
                     accumulation_steps=8, restored_updates=0, max_seconds=None),
                dict(event='training_progress', model='PQR3D-R50-Griffin-vz',
                     worker_id='ubuntu-second', step=20, optimizer_updates=20,
                     epoch=1, epoch_batch=20, epoch_batches=689, epochs=24,
                     total_steps=16536, batch_size=8, micro_batch_size=1,
                     accumulation_steps=8, loss=28.8, lr=[0.00002, 0.0001],
                     seconds=10.5, samples_per_second=8/10.5, wall_seconds=214.,
                     losses={'d0.loss_cls': 0.3, 'loss': 28.8})]

    @staticmethod
    def launch_digest(event):
        return hashlib.sha256(json.dumps(event, sort_keys=True, separators=(',', ':'),
            ensure_ascii=True, allow_nan=False).encode('utf-8')).hexdigest()

    def binding(self, launch=None):
        return dict(format='pqr3d_progress_v1', digest_key='scientific_signature',
                    config_sha256='a'*64, launch_sha256=self.launch_digest(launch or self.events()[0]),
                    worker_id='ubuntu-second', model='PQR3D-R50-Griffin-vz',
                    max_steps=16536, steps_per_epoch=689, epochs=24,
                    batch_size=8, micro_batch_size=1, accumulation_steps=8)

    @staticmethod
    def page(events):
        raw = ''.join(json.dumps(item)+'\n' for item in events).encode('utf-8')
        return dict(run_id='run_test', stream='stdout', offset=0,
                    next_offset=len(raw), data_base64=base64.b64encode(raw).decode())

    def consume(self, events=None, binding=None):
        return log_metrics.consume({}, self.page(events or self.events()), 'run_test',
                                   'a'*64, 16536, 'now', binding or self.binding())

    def test_real_unsigned_launch_and_total_loss_are_accepted_only_by_opt_in(self):
        state = self.consume()
        self.assertTrue(state['verified'])
        self.assertNotIn('scientific_signature', state['launch'])
        self.assertNotIn('config_sha256', state['launch'])
        point = state['points'][0]
        self.assertEqual((point['step'], point['epoch'], point['loss']), (20, 0, 28.8))
        self.assertEqual(point['metrics']['train/step_seconds'], 10.5)
        self.assertEqual(point['metrics']['train/loss'], 28.8)
        self.assertNotIn('train/d0.loss_cls', point['metrics'])

    def test_launch_hash_canonicalization_and_content_mismatch(self):
        events = self.events()
        events[0] = dict(reversed(list(events[0].items())))
        self.assertTrue(self.consume(events)['verified'])
        events[0]['restored_updates'] = 1
        with self.assertRaisesRegex(ValueError, 'content digest mismatch'):
            self.consume(events)

    def test_recomputed_hash_cannot_bypass_launch_worker_model_schedule_or_batch(self):
        for key, value in [('worker_id', 'lab118'), ('model', 'other'),
                           ('epochs', 23), ('total_steps', 100),
                           ('updates_per_epoch', 690), ('batch_size', 16),
                           ('micro_batch_size', True), ('accumulation_steps', 4)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                events = self.events()
                events[0][key] = value
                self.consume(events, self.binding(events[0]))

    def test_progress_worker_model_schedule_or_batch_mismatch_rejected(self):
        for key, value in [('worker_id', 'lab118'), ('model', 'other'),
                           ('optimizer_updates', 19), ('epoch', 2),
                           ('epoch_batch', 19), ('epoch_batches', 690),
                           ('epochs', 23), ('total_steps', 100), ('batch_size', 16),
                           ('micro_batch_size', True), ('accumulation_steps', 4)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                events = self.events()
                events[1][key] = value
                self.consume(events)

    def test_unsigned_launch_is_not_accepted_by_legacy_or_signed_format(self):
        for binding in (None, dict(digest_key='scientific_signature'),
                        dict(self.binding(), format='signature_progress_v1')):
            with self.subTest(binding=binding), self.assertRaises(ValueError):
                log_metrics.consume({}, self.page(self.events()), 'run_test',
                                    'a'*64, 16536, 'now', binding)

    def test_supplement_projects_actual_epoch_and_preserves_lifecycle(self):
        events = self.events()
        events[1].update(step=690, optimizer_updates=690, epoch=2, epoch_batch=1)
        binding = self.binding()
        bridge = object.__new__(log_metrics.LogBridge)
        bridge.task = dict(run_id='run_test', worker='ubuntu-second')
        bridge.config_dir = 'unused'
        bridge.lock = threading.Lock()
        bridge.state = self.consume(events)
        bridge.state['config_sha256'] = 'a'*64
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)):
            result = bridge.supplement(dict(run_id='run_test',
                latest=dict(status='RUNNING'), connection='stale'))
        self.assertEqual(result['epochs'], 24)
        self.assertEqual(result['latest']['epoch'], 1)
        self.assertEqual(result['latest']['status'], 'RUNNING')
        self.assertEqual(result['connection'], 'stale')
        self.assertEqual(result['log_metrics']['digest_kind'], 'scientific_signature')
        self.assertEqual(result['log_metrics']['epoch_basis'], 'reported_pqr3d')
        self.assertNotIn('advancing', result['latest'])

    def definition(self):
        return dict(run_id='run_'+'f'*32, worker_id='ubuntu-second',
                    log_bridge_format='pqr3d_progress_v1', scientific_signature='a'*64,
                    launch_sha256=self.binding()['launch_sha256'], max_steps=16536,
                    nominal_epochs=24, model='PQR3D-R50-Griffin-vz',
                    effective_batch=8, micro_batch_size=1, accumulation_steps=8)

    def register(self, definition, root):
        spec = make_spec('train').to_dict()
        source, request = root/'definition.json', root/'request.json'
        source.write_text(json.dumps(definition), encoding='utf-8')
        request.write_text(json.dumps(dict(payload=dict(worker_id='ubuntu-second', spec=spec))),
                           encoding='utf-8')
        task = dict(run_id=definition['run_id'], spec_sha256=spec_digest(spec), evidence=None)
        with patch.object(registration, 'ROOT', root), patch.object(
                registration.RunRepository, 'catalog', return_value=[task]):
            registration.register(source, request)

    def test_registration_persists_separate_recipe_and_launch_content_digests(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            definition = self.definition()
            self.register(definition, root)
            report = json.loads((root/'data/config-evidence'/definition['run_id']/'configuration.json').read_text())
            binding = report['log_bridge']
            self.assertEqual(binding, self.binding())
            self.assertIn('scientific_signature', {p['key'] for p in report['parameters']})
            self.assertNotIn('effective_config_sha256', {p['key'] for p in report['parameters']})

    def test_registration_rejects_invalid_launch_hash_or_model_batch(self):
        for key, value in [('launch_sha256', None), ('launch_sha256', 'b'*63),
                           ('launch_sha256', 'B'*64), ('model', 'other'),
                           ('effective_batch', True), ('micro_batch_size', 0),
                           ('accumulation_steps', 4)]:
            with self.subTest(key=key, value=value), tempfile.TemporaryDirectory() as temporary:
                definition = self.definition()
                definition[key] = value
                with self.assertRaises(ValueError):
                    self.register(definition, Path(temporary))

    def lifecycle_bridge(self, *, seconds_old=0):
        stamp = datetime.now(timezone.utc).isoformat()
        heartbeat = (datetime.now(timezone.utc)-timedelta(seconds=seconds_old)).isoformat()
        binding = self.binding()
        bridge = object.__new__(log_metrics.LogBridge)
        bridge.task = dict(run_id='run_test', worker='ubuntu-second')
        bridge.config_dir = 'unused'
        bridge.lock = threading.Lock()
        bridge.state = log_metrics.consume({}, self.page(self.events()), 'run_test',
            'a'*64, 16536, stamp, binding)
        bridge.state.update(config_sha256='a'*64,
            lifecycle=log_metrics.pqr3d_lifecycle(dict(run_id='run_test', worker_id='ubuntu-second',
                status='RUNNING', exit_code=None, heartbeat_at=heartbeat), binding, 'run_test', stamp))
        return bridge, binding

    def test_canonical_lifecycle_supplies_missing_sample_without_inventing_worker_telemetry(self):
        bridge, binding = self.lifecycle_bridge()
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)):
            result = bridge.supplement(dict(run_id='run_test', latest=None, connection='stale'))
        projection = task_result(result)
        self.assertEqual(result['latest']['status'], 'RUNNING')
        self.assertEqual(result['connection'], 'fresh')
        self.assertEqual(projection['observation']['state'], 'fresh')
        self.assertEqual(projection['observation']['source'],
                         'run_snapshot_and_bound_stdout_via_local_cache')
        self.assertEqual(result['lifecycle_observation']['source'], 'CCS run.snapshot')
        self.assertNotIn('monitor', result)
        self.assertNotIn('memory_bytes', result['latest'])

    def test_wrong_lifecycle_identity_or_status_fails_closed(self):
        stamp = datetime.now(timezone.utc).isoformat()
        snapshot = dict(run_id='run_test', worker_id='ubuntu-second', status='RUNNING',
                        exit_code=None, heartbeat_at=stamp)
        for key, value in [('run_id', 'other'), ('worker_id', 'lab118'),
                           ('status', 'invented'), ('heartbeat_at', 'not-a-time')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                log_metrics.pqr3d_lifecycle(dict(snapshot, **{key:value}),
                                           self.binding(), 'run_test', stamp)

    def test_old_heartbeat_stays_stale_and_native_lifecycle_stays_authoritative(self):
        bridge, binding = self.lifecycle_bridge(seconds_old=600)
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)):
            result = bridge.supplement(dict(run_id='run_test', latest=None, connection='stale'))
        self.assertEqual(result['latest']['status'], 'RUNNING')
        self.assertEqual(result['connection'], 'stale')
        self.assertEqual(task_result(result)['observation']['state'], 'stale')
        bridge, binding = self.lifecycle_bridge()
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)):
            native = bridge.supplement(dict(run_id='run_test',
                latest=dict(status='FAILED', at='native-time'), connection='stale'))
        self.assertEqual(native['latest']['status'], 'FAILED')
        self.assertEqual(native['latest']['at'], 'native-time')
        self.assertEqual(native['connection'], 'stale')
        self.assertNotIn('lifecycle_observation', native)

    def test_pqr_poll_uses_two_bounded_public_reads_without_workspace_inspection(self):
        bridge, binding = self.lifecycle_bridge()
        bridge.state = {}
        bridge.cache = Path('unused-cache.json')
        stamp = datetime.now(timezone.utc).isoformat()
        calls = []

        def query(action, payload):
            calls.append(action)
            if action == 'run.logs':
                return self.page(self.events())
            return dict(run_id='run_test', worker_id='ubuntu-second',
                        status='RUNNING', exit_code=None, heartbeat_at=stamp)

        bridge.query = query
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)), patch.object(log_metrics, 'atomic_json'):
            bridge.poll()
        self.assertCountEqual(calls, ['run.logs', 'run.snapshot'])
        self.assertTrue(bridge.state['verified'])
        self.assertEqual(bridge.state['lifecycle']['status'], 'RUNNING')
        self.assertNotIn('error', bridge.state)


if __name__ == '__main__':
    unittest.main()
