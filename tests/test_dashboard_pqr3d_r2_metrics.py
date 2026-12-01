"""Explicit R2 opt-in; unsigned native progress must keep its real token."""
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
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=True).encode()).hexdigest()


class R2MetricsTests(unittest.TestCase):
    def events(self):
        shared=dict(model='PQR3D-R50-Griffin-vz-R2',worker_id='lab118',epochs=24,total_steps=16536,
                    batch_size=8,micro_batch_size=1,accumulation_steps=8)
        return [dict(shared,event='training_launch',updates_per_epoch=689,restored_updates=0,max_seconds=None),
                dict(shared,event='training_progress',step=1,optimizer_updates=1,epoch=1,epoch_batch=1,
                     epoch_batches=689,loss=3.1,lr=[.0002],wall_seconds=12.,seconds=12.)]

    def binding(self):
        return dict(format='pqr3d_progress_v1',digest_key='scientific_signature',config_sha256='a'*64,
                    launch_sha256=digest(self.events()[0]),model='PQR3D-R50-Griffin-vz-R2',worker_id='lab118',
                    model_family='pqr3d-drone-R2-train-v1',variant='R2',r2_repair_stack_sha256='b'*64,
                    max_steps=16536,steps_per_epoch=689,epochs=24,batch_size=8,micro_batch_size=1,accumulation_steps=8)

    def consume(self,events=None,binding=None):
        raw=(''.join(json.dumps(e)+'\n' for e in (events or self.events()))).encode()
        page=dict(run_id='run_test',stream='stdout',offset=0,next_offset=len(raw),data_base64=base64.b64encode(raw).decode())
        return log_metrics.consume({},page,'run_test','a'*64,16536,'now',binding or self.binding())

    def test_actual_r2_model_token_has_bound_unsigned_loss(self):
        state=self.consume()
        self.assertTrue(state['verified'])
        self.assertEqual(state['launch']['model'],'PQR3D-R50-Griffin-vz-R2')
        self.assertEqual(state['points'][0]['loss'],3.1)
        self.assertNotIn('scientific_signature',state['launch'])

    def test_r2_without_exact_worker_family_variant_stack_is_rejected(self):
        for key,value in [('worker_id','ubuntu-second'),('model_family','R1'),('variant','C0'),('r2_repair_stack_sha256','x'*64)]:
            with self.subTest(key=key),self.assertRaises(ValueError):
                self.consume(binding=dict(self.binding(),**{key:value}))
        binding=self.binding();binding.pop('r2_repair_stack_sha256')
        with self.assertRaises(ValueError):self.consume(binding=binding)

    def test_old_token_cannot_be_relabelled_as_r2_progress(self):
        events=self.events();events[1]['model']='PQR3D-R50-Griffin-vz'
        with self.assertRaisesRegex(ValueError,'model/batch mismatch'):self.consume(events)

    def test_r2_registration_persists_identity_and_checks_stack_content(self):
        spec=make_spec('train').to_dict();run='run_'+'f'*32
        stack=dict(model_family='pqr3d-drone-R2-train-v1',variant='R2')
        definition=dict(run_id=run,worker_id='lab118',model='PQR3D-R50-Griffin-vz-R2',
            model_family=stack['model_family'],variant='R2',r2_repair_stack=stack,r2_repair_stack_sha256=digest(stack),
            log_bridge_format='pqr3d_progress_v1',scientific_signature='a'*64,
            launch_sha256=digest(self.events()[0]),max_steps=16536,nominal_epochs=24,
            effective_batch=8,micro_batch_size=1,accumulation_steps=8)
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);source=root/'definition.json';request=root/'request.json'
            source.write_text(json.dumps(definition),encoding='utf-8')
            request.write_text(json.dumps(dict(payload=dict(worker_id='lab118',spec=spec))),encoding='utf-8')
            task=dict(run_id=run,spec_sha256=spec_digest(spec),evidence=None)
            with patch.object(registration,'ROOT',root),patch.object(registration.RunRepository,'catalog',return_value=[task]):
                registration.register(source,request)
                report=json.loads((root/'data/config-evidence'/run/'configuration.json').read_text())
                self.assertEqual(report['log_bridge']['model'],'PQR3D-R50-Griffin-vz-R2')
                self.assertEqual(report['log_bridge']['variant'],'R2')
                self.assertEqual(report['log_bridge']['r2_repair_stack_sha256'],digest(stack))
                definition['r2_repair_stack']['variant']='R1'
                source.write_text(json.dumps(definition),encoding='utf-8')
                with self.assertRaisesRegex(ValueError,'stack content digest'):registration.register(source,request)


if __name__=='__main__':unittest.main()
