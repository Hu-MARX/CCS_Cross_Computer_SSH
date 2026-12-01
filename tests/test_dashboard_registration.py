import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from controller.configuration import spec_digest
from examples.mock_workflow import make_spec
from scripts import register_experiment_dashboard as registration


class DashboardRegistrationTests(unittest.TestCase):
    def test_recipe_signature_is_explicit_and_not_an_effective_file_digest(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            run = 'run_' + 'd' * 32
            spec = make_spec('train').to_dict()
            task = dict(run_id=run, spec_sha256=spec_digest(spec), evidence=None)
            definition = dict(run_id=run, worker_id='worker_a', max_steps=72,
                              nominal_epochs=3, log_bridge_format='signature_progress_v1',
                              scientific_signature='a' * 64,
                              expected_metric_interval_seconds=150)
            source, request = root/'definition.json', root/'request.json'
            source.write_text(json.dumps(definition), encoding='utf-8')
            request.write_text(json.dumps(dict(payload=dict(worker_id='worker_a', spec=spec))), encoding='utf-8')
            with patch.object(registration, 'ROOT', root), patch.object(
                    registration.RunRepository, 'catalog', return_value=[task]):
                result = registration.register(source, request)
            report = json.loads((root/'data/config-evidence'/run/'configuration.json').read_text())
            self.assertEqual(result['state'], 'available')
            self.assertEqual(report['log_bridge']['digest_key'], 'scientific_signature')
            self.assertEqual(report['log_bridge']['format'], 'signature_progress_v1')
            self.assertEqual(report['log_bridge']['expected_metric_interval_seconds'], 150)
            self.assertNotIn('effective_config_sha256', {p['key'] for p in report['parameters']})
            self.assertIn('scientific_signature', {p['key'] for p in report['parameters']})

    def test_legacy_binding_still_requires_effective_config_digest(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            run = 'run_' + 'e' * 32
            spec = make_spec('train').to_dict()
            source, request = root/'definition.json', root/'request.json'
            source.write_text(json.dumps(dict(run_id=run, worker_id='worker_a',
                max_steps=72, nominal_epochs=3, scientific_signature='a'*64)), encoding='utf-8')
            request.write_text(json.dumps(dict(payload=dict(worker_id='worker_a', spec=spec))), encoding='utf-8')
            with patch.object(registration, 'ROOT', root), patch.object(
                    registration.RunRepository, 'catalog', return_value=[
                        dict(run_id=run, spec_sha256=spec_digest(spec), evidence=None)]):
                with self.assertRaises((KeyError, ValueError)):
                    registration.register(source, request)
