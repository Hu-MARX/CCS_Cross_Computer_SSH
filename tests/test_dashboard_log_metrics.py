import base64
import json
import unittest
from unittest.mock import patch
import threading
from dashboard import log_metrics


class LogMetricsTests(unittest.TestCase):
    def page(self, raw, offset=0, run='run_test'):
        return dict(run_id=run, stream='stdout', offset=offset,
                    next_offset=offset+len(raw), data_base64=base64.b64encode(raw).decode())

    def test_partial_page_restart_and_idempotence(self):
        launch=json.dumps(dict(event='training_launch',config_sha256='a'*64)).encode()+b'\n'
        event=json.dumps(dict(event='training_progress',step=20,loss=4.2,lr=[0.0001,0.0002],wall_seconds=10)).encode()+b'\n'
        s=log_metrics.consume({},self.page(launch+event[:20]),'run_test','a'*64,100,'2026-09-09T00:00:00Z')
        self.assertEqual(len(s['points']),0)
        s=log_metrics.consume(s,self.page(event[20:],s['offset']),'run_test','a'*64,100,'2026-09-09T00:00:01Z')
        self.assertEqual(s['points'][0]['loss'],4.2)
        self.assertEqual(s['points'][0]['metrics']['lr/max'],0.0002)
        again=log_metrics.consume(s,self.page(b'',s['offset']),'run_test','a'*64,100,'2026-09-09T00:00:02Z')
        self.assertEqual(again['points'],s['points'])

    def test_wrong_run_and_config_fail_closed(self):
        with self.assertRaises(ValueError):
            log_metrics.consume({},self.page(b'',run='other'),'run_test','a'*64,100,'now')
        raw=json.dumps(dict(event='training_launch',config_sha256='b'*64)).encode()+b'\n'
        with self.assertRaises(ValueError):
            log_metrics.consume({},self.page(raw),'run_test','a'*64,100,'now')

    def test_nonfinite_loss_rejected(self):
        raw=b'{"event":"training_progress","step":1,"loss":NaN,"lr":[0.1]}\n'
        with self.assertRaises(ValueError):
            log_metrics.consume({'verified':True},self.page(raw),'run_test','a'*64,100,'now')

    def test_supplement_preserves_lifecycle_and_isolates_runs(self):
        bridge=object.__new__(log_metrics.LogBridge)
        bridge.task={'run_id':'run_test'}
        bridge.config_dir='unused'
        bridge.lock=threading.Lock()
        bridge.state=dict(verified=True,config_sha256='a'*64,points=[
            dict(at='2026-09-09T00:00:00Z',step=20,loss=4.2,metrics={'train/loss':4.2})])
        config=dict(state='available',log_bridge=dict(config_sha256='a'*64,steps_per_epoch=10,epochs=10))
        state=dict(run_id='run_test',latest=dict(status='FAILED',step=None),connection='stale')
        with patch.object(log_metrics,'read_configuration',return_value=config):
            result=bridge.supplement(state)
        self.assertEqual(result['latest']['status'],'FAILED')
        self.assertEqual(result['connection'],'stale')
        self.assertEqual(result['latest']['loss'],4.2)
        self.assertEqual(result['latest']['epoch'],2)
        self.assertEqual(bridge.supplement({'run_id':'other'}),{'run_id':'other'})

    def signature_binding(self):
        return dict(format='signature_progress_v1', digest_key='scientific_signature',
                    config_sha256='c'*64, worker_id='worker-test', max_steps=24768,
                    steps_per_epoch=344, epochs=72)

    def signature_events(self):
        # The real trainer does not print an effective-config-file hash.
        return [dict(event='training_launch', scientific_signature='c'*64,
                     total_steps=24768, epochs=72, batch_size=16,
                     micro_batch_size=2, accumulation_steps=8, restored_updates=0),
                dict(event='training_progress', worker_id='worker-test', step=20,
                     optimizer_updates=20, epoch=1, epoch_batch=20, epoch_batches=344,
                     epochs=72, total_steps=24768, total_batches=24768,
                     batch_size=16, micro_batch_size=2, accumulation_steps=8,
                     loss=4.2, lr=[0.0001, 0.0002], wall_seconds=1500,
                     seconds=60, samples_per_second=16/60, gradient_norm=12.5,
                     peak_gpu_bytes=8000000000,
                     loss_components=dict(loss_cls_0=1.2, loss_box_0=3., loss_cns_0=0.))]

    def signature_page(self, events):
        return self.page((''.join(json.dumps(item)+'\n' for item in events)).encode())

    def test_opt_in_signature_accepts_real_event_shape_without_faking_config_hash(self):
        binding = self.signature_binding()
        state = log_metrics.consume({}, self.signature_page(self.signature_events()),
                                    'run_test', 'c'*64, 24768, 'now', binding)
        point = state['points'][0]
        self.assertTrue(state['verified'])
        self.assertEqual(point['step'], 20)
        self.assertEqual(point['updates'], 20)
        self.assertEqual(point['epoch'], 0)
        self.assertEqual(point['metrics']['train/loss_cns_0'], 0.)
        self.assertEqual(point['metrics']['train/loss_box_0'], 3.)
        self.assertEqual(point['metrics']['train/samples_per_second'], 16/60)
        self.assertEqual(point['metrics']['train/step_seconds'], 60)
        self.assertNotIn('config_sha256', state['launch'])

    def test_signature_is_not_accepted_by_legacy_or_wrong_format(self):
        for binding in (None, dict(digest_key='scientific_signature'),
                        dict(format='training_progress_v1', digest_key='scientific_signature')):
            with self.subTest(binding=binding), self.assertRaises(ValueError):
                log_metrics.consume({}, self.signature_page(self.signature_events()),
                                    'run_test', 'c'*64, 24768, 'now', binding)

    def test_signature_run_worker_schedule_and_count_changes_fail_closed(self):
        cases = [('launch', 'scientific_signature', 'd'*64),
                 ('launch', 'total_steps', 24767), ('launch', 'epochs', 71),
                 ('progress', 'worker_id', 'other-worker'), ('progress', 'epoch', 2),
                 ('progress', 'epoch_batch', 21), ('progress', 'epoch_batches', 345),
                 ('progress', 'epochs', 71), ('progress', 'total_steps', 100),
                 ('progress', 'optimizer_updates', 19)]
        for part, key, value in cases:
            with self.subTest(part=part, key=key, value=value), self.assertRaises(ValueError):
                events = self.signature_events()
                events[0 if part == 'launch' else 1][key] = value
                log_metrics.consume({}, self.signature_page(events), 'run_test',
                                    'c'*64, 24768, 'now', self.signature_binding())

    def test_signature_requires_valid_explicit_binding(self):
        for key, value in [('worker_id', ''), ('epochs', True), ('steps_per_epoch', 345),
                           ('digest_key', 'config_sha256')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                binding = self.signature_binding()
                binding[key] = value
                log_metrics.consume({}, self.signature_page(self.signature_events()),
                                    'run_test', 'c'*64, 24768, 'now', binding)

    def test_signature_loss_components_reject_unsafe_or_nonfinite_values(self):
        for parts in ([], {'loss_box_0': float('nan')}, {'loss_cls_0': True},
                      {'loss/unsafe': 1.}, {'arbitrary_field': 5.}):
            with self.subTest(parts=parts), self.assertRaises(ValueError):
                events = self.signature_events()
                events[1]['loss_components'] = parts
                log_metrics.consume({}, self.signature_page(events), 'run_test',
                                    'c'*64, 24768, 'now', self.signature_binding())

    def test_signature_supplement_labels_recipe_digest_and_preserves_lifecycle(self):
        binding = self.signature_binding()
        bridge = object.__new__(log_metrics.LogBridge)
        bridge.task = dict(run_id='run_test', worker='worker-test')
        bridge.config_dir = 'unused'
        bridge.lock = threading.Lock()
        bridge.state = log_metrics.consume({}, self.signature_page(self.signature_events()),
            'run_test', 'c'*64, 24768, 'now', binding)
        bridge.state['config_sha256'] = 'c'*64
        with patch.object(log_metrics, 'read_configuration', return_value=dict(
                state='available', log_bridge=binding)):
            result = bridge.supplement(dict(run_id='run_test',
                latest=dict(status='RUNNING'), connection='stale'))
        self.assertEqual(result['latest']['status'], 'RUNNING')
        self.assertEqual(result['connection'], 'stale')
        self.assertEqual(result['log_metrics']['digest_kind'], 'scientific_signature')
        self.assertEqual(result['log_metrics']['epoch_basis'], 'reported_epoch')
        self.assertNotIn('advancing', result['latest'])
