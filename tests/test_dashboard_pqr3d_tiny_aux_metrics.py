"""R0 tiny-supervision progress keeps its native model and policy identity."""
import base64
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dashboard import log_metrics
from controller.configuration import spec_digest
from examples.mock_workflow import make_spec
from scripts import register_experiment_dashboard as registration


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                    ensure_ascii=True, allow_nan=False).encode()).hexdigest()


class TinyAuxMetricsTests(unittest.TestCase):
    model = 'PQR3D-R50-Griffin-vz-R0-TinyAux'
    family = 'pqr3d-r0-tiny-aux-positive-v1'

    def events(self):
        shared = dict(model=self.model, worker_id='ubuntu-second', epochs=24,
                      total_steps=16536, batch_size=8, micro_batch_size=1, accumulation_steps=8)
        return [dict(shared, event='training_launch', updates_per_epoch=689,
                     restored_updates=0, max_seconds=None),
                dict(shared, event='training_progress', step=1, optimizer_updates=1,
                     epoch=1, epoch_batch=1, epoch_batches=689, loss=3.1,
                     lr=[.0002], wall_seconds=12., seconds=12.)]

    def binding(self):
        return dict(format='pqr3d_progress_v1', digest_key='scientific_signature',
                    config_sha256='a'*64, launch_sha256=digest(self.events()[0]),
                    model=self.model, worker_id='ubuntu-second', model_family=self.family,
                    variant='R0-TinyAux', tiny_aux_identity_sha256='b'*64,
                    max_steps=16536, steps_per_epoch=689, epochs=24,
                    batch_size=8, micro_batch_size=1, accumulation_steps=8)

    def consume(self, events=None, binding=None):
        raw = ''.join(json.dumps(e)+'\n' for e in (events or self.events())).encode()
        page = dict(run_id='run_test', stream='stdout', offset=0, next_offset=len(raw),
                    data_base64=base64.b64encode(raw).decode())
        return log_metrics.consume({}, page, 'run_test', 'a'*64, 16536, 'now',
                                   binding or self.binding())

    def test_real_token_projects_loss(self):
        state = self.consume()
        self.assertTrue(state['verified'])
        self.assertEqual(state['launch']['model'], self.model)
        self.assertEqual(state['points'][0]['loss'], 3.1)

    def test_wrong_identity_is_rejected(self):
        for key, value in [('worker_id', 'lab118'), ('model_family', 'R1'),
                           ('variant', 'R2'), ('tiny_aux_identity_sha256', 'x'*64)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.consume(binding=dict(self.binding(), **{key: value}))
        binding = self.binding()
        del binding['tiny_aux_identity_sha256']
        with self.assertRaises(ValueError):
            self.consume(binding=binding)

    def test_generic_token_cannot_be_relabelled(self):
        events = self.events()
        events[1]['model'] = 'PQR3D-R50-Griffin-vz'
        with self.assertRaisesRegex(ValueError, 'model/batch mismatch'):
            self.consume(events)

    def test_fixed_relay_transport_budget_only_for_bound_tinyaux(self):
        self.assertEqual(log_metrics.log_query_transport(self.binding()), (180, 600, 900))
        self.assertEqual(log_metrics.log_query_transport(dict(self.binding(),
            model='PQR3D-R50-Griffin-vz')), (60, None, 120))
        with self.assertRaises(ValueError):
            log_metrics.log_query_transport(dict(self.binding(), worker_id='lab118'))
        bridge = log_metrics.LogBridge(Path('nonexistent-test-dashboard-root'),
            dict(run_id='run_'+'1'*32, worker='ubuntu-second'), Path('fleet.json'),
            Path('known_hosts'), Path('identity'))
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=self.binding())), \
                patch.object(log_metrics.subprocess, 'run') as execute:
            execute.return_value.returncode = 0
            execute.return_value.stdout = b'{"ok":true,"data":{"result":{}}}'
            bridge.query('run.snapshot', dict(worker_id='ubuntu-second', run_id=bridge.task['run_id']))
            command = execute.call_args.args[0]
            self.assertEqual(command[command.index('--ssh-connect-timeout')+1], '180')
            self.assertEqual(command[command.index('--ssh-command-timeout')+1], '600')
            self.assertEqual(execute.call_args.kwargs['timeout'], 900)
            self.assertEqual(command[-3:], ['request', '--file', '-'])
            self.assertNotIn('--insecure', command)

    def test_registration_binds_policy_content(self):
        spec = make_spec('train').to_dict()
        run = 'run_'+'e'*32
        identity = dict(family=self.family, side='drone',
                        sampling='original_R0_BGT_weights_BTG_features')
        definition = dict(run_id=run, worker_id='ubuntu-second', model=self.model,
                          model_family=self.family, variant='R0-TinyAux',
                          tiny_aux_identity=identity, tiny_aux_identity_sha256=digest(identity),
                          log_bridge_format='pqr3d_progress_v1', scientific_signature='a'*64,
                          launch_sha256=digest(self.events()[0]), max_steps=16536,
                          nominal_epochs=24, effective_batch=8, micro_batch_size=1,
                          accumulation_steps=8)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, request = root/'definition.json', root/'request.json'
            source.write_text(json.dumps(definition), encoding='utf-8')
            request.write_text(json.dumps(dict(payload=dict(worker_id='ubuntu-second', spec=spec))),
                               encoding='utf-8')
            task = dict(run_id=run, spec_sha256=spec_digest(spec), evidence=None)
            with patch.object(registration, 'ROOT', root), \
                    patch.object(registration.RunRepository, 'catalog', return_value=[task]):
                registration.register(source, request)
                report = json.loads((root/'data/config-evidence'/run/'configuration.json').read_text())
                self.assertEqual(report['log_bridge']['tiny_aux_identity_sha256'], digest(identity))
                definition['tiny_aux_identity']['sampling'] = 'R1'
                source.write_text(json.dumps(definition), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, 'policy content digest'):
                    registration.register(source, request)


if __name__ == '__main__':
    unittest.main()
