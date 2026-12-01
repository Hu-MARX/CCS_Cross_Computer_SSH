"""Opt-in projections of fixed-final validation logs; never infer training loss."""
import math
import re


def validate_binding(binding, expected_digest, max_steps):
    if (binding.get('format') != 'evaluation_stage_v1'
            or binding.get('digest_key') != 'evaluation_signature'
            or not re.fullmatch('[a-f0-9]{64}', str(expected_digest))
            or binding.get('config_sha256') != expected_digest
            or type(max_steps) is not int or max_steps != 1490
            or binding.get('max_steps') != max_steps
            or binding.get('expected_frames') != max_steps
            or binding.get('worker_id') != 'ubuntu-second'
            or not re.fullmatch('run_[a-f0-9]{32}', str(binding.get('source_run_id')))
            or binding.get('interaction_route') not in {'official_15m', 'matched_training_minus1',
                                                       'native_trained_3p5m_partial_assignment'}
            or any(not re.fullmatch('[a-f0-9]{64}', str(binding.get(key)))
                   for key in ('checkpoint_sha256', 'contract_sha256'))):
        raise ValueError('Invalid fixed-final evaluation progress binding')


def validate_launch(item, binding):
    checkpoint = item.get('checkpoint') or {}
    if (item.get('evaluation_signature') != binding['config_sha256']
            or item.get('source_run_id') != binding['source_run_id']
            or item.get('interaction_route') != binding['interaction_route']
            or item.get('training') is not False or item.get('heldout_access') is not False
            or checkpoint.get('sha256') != binding['checkpoint_sha256']
            or checkpoint.get('contract_sha256') != binding['contract_sha256']):
        raise ValueError('Fixed-final evaluation launch identity mismatch')


def progress_point(item, binding, run_id, collected_at):
    checkpoint = item.get('checkpoint') or {}
    step = item.get('completed_forwards')
    status = item.get('status')
    if (item.get('run_id') != run_id or item.get('worker_id') != binding['worker_id']
            or item.get('evaluation_signature') != binding['config_sha256']
            or checkpoint.get('sha256') != binding['checkpoint_sha256']
            or checkpoint.get('contract_sha256') != binding['contract_sha256']
            or item.get('training') is not False or item.get('validation_access') is not True
            or item.get('heldout_access') is not False or item.get('optimizer_updates') != 0
            or type(step) is not int or not 0 <= step <= binding['expected_frames']
            or not isinstance(status, str) or not 0 < len(status) <= 128):
        raise ValueError('Evaluation progress Run/worker/signature/frame mismatch')
    metrics = {'progress/completed': step, 'progress/total': binding['expected_frames'],
               'evaluation/completed_frames': step, 'evaluation/total_frames': binding['expected_frames']}
    for key in ('elapsed_seconds', 'eta_seconds'):
        value = item.get(key)
        if value is not None:
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                raise ValueError('Invalid evaluation timing value: ' + key)
            metrics['evaluation/' + key] = value
    return dict(at=collected_at, step=step, epoch=None, phase='validation', loss=None,
                val_loss=None, map=None, evaluation_stage=status, metrics=metrics)
