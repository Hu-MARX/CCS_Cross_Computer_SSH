"""The new paired family retains a distinct budget and cannot be relabelled R2."""
import base64
import hashlib
import json
import unittest
from dashboard import log_metrics


class PilotBindingTests(unittest.TestCase):
    def test_two_epoch_progress_with_identity_and_loss(self):
        launch=dict(event='training_launch',model='PQR3D-R50-Griffin-vz-R0-IgnorePilot',worker_id='ubuntu-second',
            epochs=2,total_steps=1378,updates_per_epoch=689,batch_size=8,micro_batch_size=1,accumulation_steps=8,restored_updates=0,max_seconds=None)
        signature=hashlib.sha256(json.dumps(launch,sort_keys=True,separators=(',', ':')).encode()).hexdigest()
        binding=dict(format='pqr3d_progress_v1',digest_key='scientific_signature',config_sha256='a'*64,
            launch_sha256=signature,model=launch['model'],worker_id='ubuntu-second',model_family='pqr3d-r0-ignore-pilot-v1',
            variant='ignore-only',pilot_identity_sha256='b'*64,max_steps=1378,steps_per_epoch=689,epochs=2,
            batch_size=8,micro_batch_size=1,accumulation_steps=8)
        event=dict(launch,event='training_progress',step=690,optimizer_updates=690,epoch=2,epoch_batch=1,
            epoch_batches=689,loss=4.1,lr=[.0002],wall_seconds=100.,seconds=11.)
        raw=''.join(json.dumps(e)+'\n' for e in (launch,event)).encode()
        page=dict(run_id='run_test',stream='stdout',offset=0,next_offset=len(raw),data_base64=base64.b64encode(raw).decode())
        result=log_metrics.consume({},page,'run_test','a'*64,1378,'now',binding)
        self.assertTrue(result['verified']);self.assertEqual(result['points'][0]['step'],690)
        self.assertEqual(result['points'][0]['loss'],4.1)
        for k,v in (('worker_id','lab118'),('model_family','pqr3d-drone-R2-train-v1'),('variant','TinyAux'),('pilot_identity_sha256','')):
            with self.subTest(k=k),self.assertRaises(ValueError):
                log_metrics.validate_pqr3d_model_binding(dict(binding,**{k:v}))


if __name__=='__main__':unittest.main()
