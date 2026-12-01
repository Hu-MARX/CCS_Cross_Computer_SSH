"""Opt-in, read-only CCS JSON log bridge; no training-process injection.

Timestamps are local collection times, not reconstructed training timestamps.
Lifecycle and worker health remain owned by the standard monitor.
"""
import base64
import copy
import json
import math
import os
import re
import subprocess
import sys
import threading
import hashlib
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from controller.configuration import read_configuration
from controller.domain import RunStatus
from .feed import atomic_json, now, age
from .checkpoint_projection import (
    ordinary_progress_point, training_snapshot, checkpoint_log_event, recovery_projection, binding_digest,
)
from . import evaluation_metrics


def metric_freshness_seconds(binding):
    """Collection freshness accommodates declared log cadence, not liveness."""
    expected = binding.get('expected_metric_interval_seconds')
    if expected is None:
        return 90
    if type(expected) not in (int, float) or not math.isfinite(expected) or not 1 <= expected <= 86400:
        raise ValueError('Invalid expected metric interval; require finite 1..86400 seconds')
    # Two expected output periods plus this bridge's 30-second polling interval.
    return max(90, 2 * expected + 30)


def validate_pqr3d_model_binding(binding):
    """Preserve the original model; derived variants require explicit identities."""
    if binding.get('model') == 'PQR3D-R50-Griffin-vz':
        return
    if binding.get('model') == 'PQR3D-R50-Griffin-vz-R0-IgnorePilot':
        if (binding.get('worker_id') != 'ubuntu-second'
                or binding.get('model_family') != 'pqr3d-r0-ignore-pilot-v1'
                or binding.get('variant') not in ('R0', 'ignore-only')
                or not re.fullmatch('[a-f0-9]{64}', str(binding.get('pilot_identity_sha256', '')))):
            raise ValueError('Invalid explicit paired R0/ignore-only pilot binding')
        return
    if binding.get('model') == 'PQR3D-R50-Griffin-vz-R0-TinyAux':
        if (binding.get('worker_id') != 'ubuntu-second'
                or binding.get('model_family') != 'pqr3d-r0-tiny-aux-positive-v1'
                or binding.get('variant') != 'R0-TinyAux'
                or not re.fullmatch('[a-f0-9]{64}', str(binding.get('tiny_aux_identity_sha256', '')))):
            raise ValueError('Invalid explicit R0-TinyAux model/family/policy binding')
        return
    if (binding.get('model') != 'PQR3D-R50-Griffin-vz-R2'
            or binding.get('worker_id') != 'lab118'
            or binding.get('model_family') != 'pqr3d-drone-R2-train-v1'
            or binding.get('variant') != 'R2'
            or not re.fullmatch('[a-f0-9]{64}', str(binding.get('r2_repair_stack_sha256', '')))):
        raise ValueError('Invalid explicit R2 model/family/repair-stack binding')


def log_query_transport(binding):
    """A fixed relay budget for the explicitly bound TinyAux experiment only."""
    if (binding.get('format') == 'pqr3d_progress_v1'
            and binding.get('model') in ('PQR3D-R50-Griffin-vz-R0-TinyAux',
                                         'PQR3D-R50-Griffin-vz-R0-IgnorePilot')):
        validate_pqr3d_model_binding(binding)
        return 180, 600, 900
    return 60, None, 120


def signature_progress_schedule(binding, expected_digest, max_steps):
    """Opt-in recipe-signature identity, never an effective-config-file hash."""
    epochs, per_epoch = binding.get('epochs'), binding.get('steps_per_epoch')
    if (binding.get('format') not in ('signature_progress_v1', 'pqr3d_progress_v1')
            or binding.get('digest_key') != 'scientific_signature'
            or not re.fullmatch('[a-f0-9]{64}', str(expected_digest))
            or binding.get('config_sha256') != expected_digest
            or type(max_steps) is not int or max_steps <= 0
            or binding.get('max_steps') != max_steps
            or type(epochs) is not int or epochs <= 0
            or type(per_epoch) is not int or per_epoch <= 0
            or epochs * per_epoch != max_steps
            or not isinstance(binding.get('worker_id'), str)
            or not 0 < len(binding['worker_id']) <= 128):
        raise ValueError('Invalid opt-in signature progress binding')
    if binding['format'] == 'pqr3d_progress_v1':
        validate_pqr3d_model_binding(binding)
        if (not re.fullmatch('[a-f0-9]{64}', str(binding.get('launch_sha256', '')))
                or any(type(binding.get(key)) is not int or binding[key] <= 0
                       for key in ('batch_size', 'micro_batch_size', 'accumulation_steps'))
                or binding['batch_size'] != binding['micro_batch_size'] * binding['accumulation_steps']):
            raise ValueError('Invalid PQR3D launch/model/batch binding')
    return epochs, per_epoch


def signature_progress_point(item, binding, max_steps, collected_at):
    """Project a declared optimizer-step event without changing run lifecycle."""
    epochs, per_epoch = signature_progress_schedule(binding, binding['config_sha256'], max_steps)
    point = ordinary_progress_point(item, max_steps, collected_at)
    step = point['step']
    epoch, offset = divmod(step - 1, per_epoch)
    if (item.get('worker_id') != binding['worker_id']
            or type(item.get('optimizer_updates')) is not int or item['optimizer_updates'] != step
            or type(item.get('epoch')) is not int or item['epoch'] != epoch + 1
            or type(item.get('epoch_batch')) is not int or item['epoch_batch'] != offset + 1
            or type(item.get('epoch_batches')) is not int or item['epoch_batches'] != per_epoch
            or type(item.get('epochs')) is not int or item['epochs'] != epochs
            or type(item.get('total_steps')) is not int or item['total_steps'] != max_steps):
        raise ValueError('Signature progress worker/schedule/update mismatch')
    if 'total_batches' in item and (type(item['total_batches']) is not int
                                   or item['total_batches'] != max_steps):
        raise ValueError('Signature progress total batch mismatch')
    if binding['format'] == 'pqr3d_progress_v1' and (
            item.get('model') != binding['model']
            or any(type(item.get(key)) is not int or item[key] != binding[key]
                   for key in ('batch_size', 'micro_batch_size', 'accumulation_steps'))):
        raise ValueError('PQR3D progress model/batch mismatch')
    point['epoch'] = epoch
    metrics = point['metrics']
    metrics.update({'train/completed_epochs': step // per_epoch,
                    'train/epoch_batch': offset + 1, 'train/epoch_batches': per_epoch})
    if 'loss_components' in item:
        parts = item['loss_components']
        if not isinstance(parts, dict) or len(parts) > 128:
            raise ValueError('Invalid signature progress loss components')
        for name, value in parts.items():
            if (not isinstance(name, str) or (name != 'loss' and not re.fullmatch(r'loss_[A-Za-z0-9_]{1,80}', name))
                    or type(value) not in (int, float) or not math.isfinite(value)):
                raise ValueError('Invalid signature progress loss component')
            if name == 'loss' and value != point['loss']:
                raise ValueError('Signature progress total loss disagrees with components')
            metrics['train/' + name] = value
    optional = {'seconds': 'step_seconds', 'samples_per_second': 'samples_per_second',
                'gradient_norm': 'gradient_norm', 'peak_gpu_bytes': 'peak_gpu_bytes',
                'batch_size': 'batch_size', 'micro_batch_size': 'micro_batch_size',
                'accumulation_steps': 'accumulation_steps'}
    for name, metric in optional.items():
        if name in item:
            value = item[name]
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                raise ValueError('Invalid signature progress optional value: ' + name)
            metrics['train/' + metric] = value
    return point


def pqr3d_lifecycle(snapshot, binding, run_id, collected_at):
    """Canonical Run lifecycle, independent of progress and absent native samples."""
    if (binding.get('format') != 'pqr3d_progress_v1'
            or not isinstance(snapshot, dict) or snapshot.get('run_id') != run_id
            or snapshot.get('worker_id') != binding['worker_id']
            or snapshot.get('status') not in {value.value for value in RunStatus}
            or (snapshot.get('exit_code') is not None and type(snapshot['exit_code']) is not int)):
        raise ValueError('PQR3D lifecycle Run/worker/status mismatch')
    heartbeat = snapshot.get('heartbeat_at')
    if heartbeat is not None:
        try:
            heartbeat_time = datetime.fromisoformat(heartbeat.replace('Z', '+00:00'))
            collected_time = datetime.fromisoformat(collected_at.replace('Z', '+00:00'))
            if (heartbeat_time.tzinfo is None or collected_time.tzinfo is None
                    or (heartbeat_time-collected_time).total_seconds() > 30):
                raise ValueError('Invalid lifecycle heartbeat')
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError('Invalid PQR3D lifecycle heartbeat') from exc
    return dict(source='CCS run.snapshot', format='pqr3d_progress_v1', run_id=run_id,
                worker_id=binding['worker_id'], status=snapshot['status'],
                exit_code=snapshot.get('exit_code'), heartbeat_at=heartbeat,
                collected_at=collected_at, binding_sha256=binding_digest(binding))


def consume(state, page, run_id, expected_config, max_steps, collected_at, binding=None):
    state = copy.deepcopy(state)
    evaluation_format = (binding or {}).get('format') == 'evaluation_stage_v1'
    if evaluation_format:
        evaluation_metrics.validate_binding(binding, expected_config, max_steps)
    signature_format = (binding or {}).get('format') in ('signature_progress_v1', 'pqr3d_progress_v1')
    pqr3d_format = (binding or {}).get('format') == 'pqr3d_progress_v1'
    if signature_format:
        signature_progress_schedule(binding, expected_config, max_steps)
    offset = state.get('offset', 0)
    if (page.get('run_id') != run_id or page.get('stream') != 'stdout'
            or page.get('offset') != offset):
        raise ValueError('Log page identity/cursor mismatch')
    raw = base64.b64decode(page['data_base64'], validate=True)
    if len(raw) > 262144 or page.get('next_offset') != offset + len(raw):
        raise ValueError('Log page byte extent mismatch')
    pending = base64.b64decode(state.get('pending', '')) + raw
    lines = pending.split(b'\n')
    if len(lines[-1]) > 262144:
        raise ValueError('Oversized incomplete log line')
    state.setdefault('points', [])
    for line in lines[:-1]:
        try:
            item = json.loads(line)
        except (ValueError, UnicodeDecodeError):
            continue  # Non-JSON training output is not a metric.
        if not isinstance(item, dict):
            continue
        if evaluation_format:
            if item.get('event') == 'fixed_final_evaluation_resolved':
                evaluation_metrics.validate_launch(item, binding)
                state.update(verified=True, launch=item)
            elif item.get('event') == 'evaluation_stage' and state.get('verified'):
                point = evaluation_metrics.progress_point(item, binding, run_id, collected_at)
                if state['points'] and point['step'] < state['points'][-1]['step']:
                    raise ValueError('Evaluation frame progress moved backwards')
                if state['points'] and point['step'] == state['points'][-1]['step']:
                    state['points'][-1] = point  # Metrics/completion stages share frame1490.
                else:
                    state['points'].append(point)
            continue  # A validation binding never consumes training-loss events.
        if item.get('event') == 'training_launch':
            if pqr3d_format:
                # This trainer's real launch has no recipe signature. Bind its
                # exact canonical JSON instead; never invent a signed launch.
                launch_sha256 = hashlib.sha256(json.dumps(item, sort_keys=True,
                    separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode('utf-8')).hexdigest()
                if launch_sha256 != binding['launch_sha256']:
                    raise ValueError('PQR3D training launch content digest mismatch')
                if (item.get('worker_id') != binding['worker_id']
                        or item.get('model') != binding['model']
                        or type(item.get('updates_per_epoch')) is not int
                        or item['updates_per_epoch'] != binding['steps_per_epoch']
                        or any(type(item.get(key)) is not int or item[key] != binding[key]
                               for key in ('batch_size', 'micro_batch_size', 'accumulation_steps'))):
                    raise ValueError('PQR3D training launch worker/model/schedule/batch mismatch')
            else:
                digest_key = (binding or {}).get('digest_key', 'config_sha256')
                allowed = ('scientific_signature',) if signature_format else ('config_sha256', 'training_signature')
                if digest_key not in allowed or item.get(digest_key) != expected_config:
                    raise ValueError('Training launch binding digest mismatch')
            if signature_format and (type(item.get('total_steps')) is not int
                    or item['total_steps'] != max_steps or type(item.get('epochs')) is not int
                    or item['epochs'] != binding['epochs']):
                raise ValueError('Signature training launch schedule mismatch')
            if binding and binding.get('format') == 'fullfit_v1':
                if item.get('total_batches') != max_steps or item.get('epochs') != binding['epochs']:
                    raise ValueError('Training launch schedule mismatch')
            state['verified'] = True
            state['launch'] = item
        if item.get('event') == 'checkpoint_committed' and state.get('verified'):
            point = state['points'][-1] if state['points'] else None
            checkpoint = checkpoint_log_event(item, binding, expected_config, point, collected_at)
            if checkpoint and checkpoint['step'] >= state.get('checkpoint', {}).get('step', 0):
                state['checkpoint'] = checkpoint
                state['checkpoint_binding_sha256'] = binding_digest(binding)
        if item.get('event') != 'training_progress' or not state.get('verified'):
            continue
        if binding and binding.get('format') == 'fullfit_v1':
            from .fullfit_metrics import progress_point
            point = progress_point(item, binding, collected_at)
            if not state['points'] or point['step'] > state['points'][-1]['step']:
                state['points'].append(point)
            continue
        point = (signature_progress_point(item, binding, max_steps, collected_at)
                 if signature_format else ordinary_progress_point(item, max_steps, collected_at))
        step = point['step']
        if state['points'] and step <= state['points'][-1]['step']:
            continue
        state['points'].append(point)
    while len(state['points']) > 6000:
        mid = len(state['points'])//2
        state['points'] = state['points'][:mid:2]+state['points'][mid:]
        state['downsampled'] = True
    state.update(offset=offset+len(raw),pending=base64.b64encode(lines[-1]).decode(),
                 collected_at=collected_at,has_more=bool(page.get('has_more')))
    return state


class LogBridge:
    def __init__(self, root, task, fleet, known_hosts, identity_file):
        self.root, self.task = Path(root), task
        self.cache = self.root/'data/dashboard'/('log-'+task['run_id']+'.json')
        self.config_dir = self.root/'data/config-evidence'
        self.lock = threading.Lock()
        self.state = {}
        if self.cache.exists() and self.cache.stat().st_size < 16*1024**2:
            self.state = json.loads(self.cache.read_text(encoding='utf-8'))
        self.command = [sys.executable, '-m', 'controller.gateway_cli',
                        '--fleet',str(fleet),'--db',str(self.root/'data/orchestrator.db'),
                        '--audit-db',str(self.root/'data/ccs-audit.db'),
                        '--known-hosts',str(known_hosts),'--identity-file',str(identity_file),
                        '--ssh-connect-timeout','60',
                        'request','--file','-']

    def query(self, action, payload):
        request = dict(schema_version=1, request_id='dashboard-'+action+'-'+self.task['run_id'],
            actor={'id':'ccs-dashboard','kind':'agent'}, action=action, dry_run=False, payload=payload)
        env = dict(os.environ, PYTHONPATH=str(self.root/'src'))
        config = read_configuration(self.config_dir, self.task)
        binding = (config.get('log_bridge') or {}) if config.get('state') == 'available' else {}
        if binding and binding.get('worker_id') != self.task.get('worker'):
            raise ValueError('Log bridge worker binding mismatch')
        connect_timeout, command_timeout, exchange_timeout = log_query_transport(binding)
        command = list(self.command)
        command[command.index('--ssh-connect-timeout') + 1] = str(connect_timeout)
        if command_timeout is not None:
            command[-3:-3] = ['--ssh-command-timeout', str(command_timeout)]
        try:
            response = subprocess.run(command, input=json.dumps(request).encode(), capture_output=True,
                timeout=exchange_timeout, env=env, creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        except subprocess.TimeoutExpired:
            raise ValueError('CCS read-only query timed out after %s seconds' % exchange_timeout) from None
        envelope = json.loads(response.stdout)
        if response.returncode or not envelope.get('ok'):
            raise ValueError('CCS read-only query failed')
        return envelope['data']['result']

    def poll(self):
        config = read_configuration(self.config_dir, self.task)
        binding = config.get('log_bridge')
        if config.get('state') != 'available' or not binding:
            return
        if binding.get('worker_id') != self.task['worker']:
            raise ValueError('Log bridge worker binding mismatch')
        metric_freshness_seconds(binding)
        with self.lock:
            state = copy.deepcopy(self.state)
        fingerprint = binding_digest(binding)
        if (state.get('config_sha256') != binding['config_sha256']
                or state.get('binding_sha256') != fingerprint):
            state = {'config_sha256':binding['config_sha256'], 'binding_sha256':fingerprint}
        errors = []
        # Only two bounded read-only requests; current progress does not wait for log history.
        pool = ThreadPoolExecutor(max_workers=2)
        log_future = pool.submit(self.query, 'run.logs', dict(run_id=self.task['run_id'],
            worker_id=self.task['worker'], stream='stdout', after_offset=state.get('offset', 0)))
        lifecycle_future = (pool.submit(self.query, 'run.snapshot', dict(
            run_id=self.task['run_id'], worker_id=self.task['worker']))
            if binding.get('format') == 'pqr3d_progress_v1' else None)
        if binding.get('format') in ('fullfit_v1', 'training_progress_v1') and binding.get('snapshot'):
            try:
                from .fullfit_metrics import report_snapshot
                target = binding['snapshot']
                result = self.query('workspace.execute', dict(worker_id=self.task['worker'], request=dict(
                    action='inspect', mode='read', project=target['project'], path=target['path'])))
                content = result['content'].encode()
                if (len(content) > 256*1024 or hashlib.sha256(content).hexdigest() != result['sha256']
                        or result.get('project') != target['project'] or result.get('path') != target['path']):
                    raise ValueError('Progress report readback mismatch')
                adapter = report_snapshot if binding.get('format') == 'fullfit_v1' else training_snapshot
                snapshot = adapter(json.loads(content), binding, now())
                if snapshot['point']['step'] < state.get('snapshot', {}).get('point', {}).get('step', 0):
                    raise ValueError('Progress snapshot moved backwards')
                state['snapshot'] = snapshot
                with self.lock:
                    self.state = copy.deepcopy(state)
            except Exception as exc:
                errors.append('snapshot: ' + str(exc)[:250])
        try:
            page = log_future.result()
            state = consume(state, page, self.task['run_id'], binding['config_sha256'],
                            binding['max_steps'], now(), binding=binding)
        except Exception as exc:
            errors.append('logs: ' + str(exc)[:250])
        if lifecycle_future is not None:
            try:
                state['lifecycle'] = pqr3d_lifecycle(lifecycle_future.result(), binding,
                                                    self.task['run_id'], now())
            except Exception as exc:
                # An old lifecycle observation remains visible only as stale.
                state.pop('lifecycle', None)
                errors.append('lifecycle: ' + str(exc)[:250])
        pool.shutdown(wait=True)
        if errors: state['error'] = '; '.join(errors)
        else: state.pop('error', None)
        atomic_json(self.cache,state)
        with self.lock:
            self.state = state

    def run(self, stop):
        while not stop.is_set():
            started = time.monotonic()
            self.poll_safe()
            stop.wait(max(1, 30 - (time.monotonic() - started)))

    def poll_safe(self):
        try:
            self.poll()
        except Exception as exc:
            with self.lock:
                self.state['error'] = str(exc)[:300]

    def supplement(self, result):
        if result['run_id'] != self.task['run_id']:
            return result
        latest = result.get('latest') or {}
        result['recovery'] = recovery_projection(latest)
        config = read_configuration(self.config_dir,self.task)
        if config.get('state') != 'available':
            return result
        result['configuration'] = config
        binding = config.get('log_bridge') or {}
        evaluation_format = binding.get('format') == 'evaluation_stage_v1'
        if self.task.get('worker') and binding.get('worker_id') != self.task['worker']:
            return result
        native_lifecycle = bool(result.get('latest'))
        with self.lock:
            s = copy.deepcopy(self.state)
        fingerprint = binding_digest(binding)
        if s.get('binding_sha256') is not None and s['binding_sha256'] != fingerprint:
            return result
        if (s.get('snapshot') or {}).get('binding_sha256') != fingerprint:
            s.pop('snapshot', None)
        if (((not s.get('verified') or not s.get('points')) and not s.get('snapshot'))
                or s.get('config_sha256') != config.get('log_bridge',{}).get('config_sha256')):
            return result
        points = list(s.get('points', [])) if s.get('verified') else []
        logged_step = points[-1]['step'] if points else None
        snapshot = s.get('snapshot')
        progress_source = ('CCS stdout evaluation_stage' if evaluation_format
                           else 'CCS stdout training_progress')
        if snapshot and (not points or snapshot['point']['step'] > points[-1]['step']):
            points.append(snapshot['point'])
            progress_source = 'bound trainer progress report'
        p = points[-1]
        reported_candidates = [(snapshot or {}).get('checkpoint'),
            s.get('checkpoint') if s.get('checkpoint_binding_sha256') == fingerprint else None]
        reported = max((item for item in reported_candidates if item),
                       key=lambda item: item['step'], default=None)
        # Keep native metrics authoritative, but never discard independent
        # checkpoint facts merely because a native progress step is available.
        result['recovery'] = recovery_projection(latest, logged_step=logged_step,
            reported=reported, reported_progress_step=p['step'], progress_source=progress_source)
        checkpoint = latest.get('checkpoint') or {}
        if reported and checkpoint.get('state') != 'committed' and checkpoint.get('safe_to_resume') is not False and checkpoint.get('state') != 'failed':
            latest['checkpoint'] = reported
        native_progress = latest.get('step') is not None
        if evaluation_format or not native_progress:
            result['points'] = points
            latest.update(step=p['step'],loss=p['loss'],phase=p.get('phase', 'train'),metrics=p['metrics'],
                          metrics_at=p['at'],updates=None if evaluation_format else p.get('updates', p['step']))
        if evaluation_format:
            latest.update(epoch=None, val_loss=None, map=p.get('map'))
            result['evaluation'] = dict(stage=p['evaluation_stage'], completed=p['step'],
                total=binding['expected_frames'], eta_seconds=p['metrics'].get('evaluation/eta_seconds'))
        if binding.get('format') in ('fullfit_v1', 'signature_progress_v1', 'pqr3d_progress_v1'):
            if not native_progress:
                latest['epoch'] = p['epoch']
            result['epochs'] = binding['epochs']
        elif binding.get('steps_per_epoch'):
            if not native_progress:
                latest['epoch'] = p['step']//binding['steps_per_epoch']
            result['epochs'] = binding['epochs']
        # Do not set status, lifecycle freshness, training-event time or advancing.
        result['latest'] = latest
        if evaluation_format or not native_progress:
            result['downsampled'] = s.get('downsampled',False)
        metric_error = s.get('error')
        try:
            freshness_seconds = metric_freshness_seconds(binding)
        except ValueError as exc:
            metric_error = '; '.join(value for value in (metric_error, str(exc)) if value)
            freshness_seconds = 90
        collected_age = age(p['at'])
        result['log_metrics'] = dict(source=progress_source,
            config_sha256=s['config_sha256'],collected_at=p['at'],
            digest_kind='scientific_signature' if binding.get('format') in ('signature_progress_v1', 'pqr3d_progress_v1') else binding.get('digest_key', 'config_sha256'),
            timestamp_basis=('local collection time; x-axis is completed validation frames' if evaluation_format
                             else 'local collection time; x-axis is logged global batch step'),
            epoch_basis=('reported_evaluation' if evaluation_format
                         else 'reported_fullfit' if binding.get('format') == 'fullfit_v1'
                         else 'reported_pqr3d' if binding.get('format') == 'pqr3d_progress_v1'
                         else 'reported_epoch' if binding.get('format') == 'signature_progress_v1' else 'nominal_steps'),
            error=metric_error,has_more=s.get('has_more'),
            freshness_threshold_seconds=freshness_seconds,
            expected_metric_interval_seconds=binding.get('expected_metric_interval_seconds'),
            freshness_basis='local collection age; not evidence of training advancement',
            fresh=not metric_error and collected_age is not None and collected_age < freshness_seconds)
        lifecycle = s.get('lifecycle') or {}
        if (binding.get('format') == 'pqr3d_progress_v1' and not native_lifecycle
                and lifecycle.get('binding_sha256') == fingerprint
                and lifecycle.get('run_id') == self.task['run_id']
                and lifecycle.get('worker_id') == self.task['worker']):
            # Do not rewrite a native sample, resource reading, or recorded task.
            # RUNNING comes only from run.snapshot, never from a loss value.
            result['lifecycle_observation'] = lifecycle
            latest.update(status=lifecycle['status'], exit_code=lifecycle['exit_code'],
                          at=lifecycle['heartbeat_at'], lifecycle_source='CCS run.snapshot')
            stamps = (age(lifecycle.get('collected_at')), age(lifecycle.get('heartbeat_at')))
            fresh = (not metric_error and result['log_metrics']['fresh']
                     and all(value is not None and value <= 90 for value in stamps))
            latest['observation_state'] = 'fresh' if fresh else 'stale'
            result.update(connection='fresh' if fresh else 'stale', sample_age_seconds=stamps[1])
        return result
