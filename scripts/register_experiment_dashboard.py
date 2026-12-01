"""Register hash-bound local experiment metadata for the read-only dashboard.

Does not execute source, contact workers, or mutate a training Run.
"""
import argparse
import hashlib
import json
import math
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
from controller.configuration import spec_digest, read_configuration
from controller.repository import RunRepository
from dashboard.feed import atomic_json, now
from dashboard.log_metrics import validate_pqr3d_model_binding


def register(definition_path, request_path):
    def bounded(path, *, maximum_bytes=256*1024):
        path = Path(path)
        if path.is_symlink() or path.stat().st_size > maximum_bytes:
            raise ValueError('Unsafe or oversized metadata')
        return json.loads(path.read_text(encoding='utf-8'))
    # Valid source-bundled CCS submissions may exceed the smaller experiment
    # metadata limit. Keep definitions at256KiB and requests bounded at1MiB;
    # the submitted worker/Run/spec digest checks below remain mandatory.
    definition, request = bounded(definition_path), bounded(request_path, maximum_bytes=1024*1024)
    run, worker = definition['run_id'], definition['worker_id']
    if not re.fullmatch(r'run_[a-f0-9]{32}', run):
        raise ValueError('Invalid Run ID')
    spec = request['payload']['spec']
    records = RunRepository.catalog(ROOT/'data/orchestrator.db', worker, limit=100)
    task = next((r for r in records if r['run_id'] == run), None)
    if (task is None or request['payload']['worker_id'] != worker
            or task['spec_sha256'] != spec_digest(spec)):
        raise ValueError('Registered Run/worker/spec mismatch')
    bridge_format = definition.get('log_bridge_format')
    if bridge_format not in (None, 'signature_progress_v1', 'pqr3d_progress_v1'):
        raise ValueError('Unsupported opt-in log format')
    signature_bound = bridge_format in ('signature_progress_v1', 'pqr3d_progress_v1')
    digest = definition['scientific_signature' if signature_bound else 'effective_config_sha256']
    steps = definition.get('max_steps', definition.get('stop_after_updates'))
    epochs = definition.get('nominal_epochs')
    if (not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest) or type(steps) is not int or steps <= 0
            or type(epochs) is not int or epochs <= 0 or steps % epochs):
        raise ValueError('Invalid configuration/progress binding')
    if bridge_format == 'pqr3d_progress_v1':
        validate_pqr3d_model_binding(definition)
        if not re.fullmatch('[a-f0-9]{64}', str(definition.get('launch_sha256', ''))):
            raise ValueError('Invalid PQR3D launch content digest')
        if (any(type(definition.get(key)) is not int or definition[key] <= 0
                       for key in ('effective_batch', 'micro_batch_size', 'accumulation_steps'))
                or definition['effective_batch'] != definition['micro_batch_size'] * definition['accumulation_steps']):
            raise ValueError('Invalid PQR3D model/batch binding')
        if definition.get('model') == 'PQR3D-R50-Griffin-vz-R2':
            stack = definition.get('r2_repair_stack')
            if (not isinstance(stack, dict) or hashlib.sha256(json.dumps(stack, sort_keys=True,
                    separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode()).hexdigest()
                    != definition['r2_repair_stack_sha256']):
                raise ValueError('R2 repair stack content digest mismatch')
        if definition.get('model') == 'PQR3D-R50-Griffin-vz-R0-TinyAux':
            identity = definition.get('tiny_aux_identity')
            if (not isinstance(identity, dict)
                    or identity.get('family') != definition['model_family']
                    or identity.get('side') != 'drone'
                    or identity.get('sampling') != 'original_R0_BGT_weights_BTG_features'
                    or hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(',', ':'),
                        ensure_ascii=True, allow_nan=False).encode()).hexdigest()
                    != definition['tiny_aux_identity_sha256']):
                raise ValueError('R0-TinyAux policy content digest mismatch')
        if definition.get('model') == 'PQR3D-R50-Griffin-vz-R0-IgnorePilot':
            identity = definition.get('pilot_identity')
            if (not isinstance(identity, dict) or identity.get('family') != definition['model_family']
                    or identity.get('arm') != definition['variant'] or identity.get('side') != 'drone'
                    or identity.get('sampling') != 'original_R0_BGT_weights_BTG_features'
                    or (identity.get('epochs'), identity.get('updates'), identity.get('lr_schedule_epochs')) != (2,1378,24)
                    or hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(',', ':'),
                        ensure_ascii=True, allow_nan=False).encode()).hexdigest() != definition['pilot_identity_sha256']):
                raise ValueError('Paired pilot identity content digest mismatch')
    interval = definition.get('expected_metric_interval_seconds')
    if interval is not None and (type(interval) not in (int, float) or not math.isfinite(interval)
                                 or not 1 <= interval <= 86400):
        raise ValueError('Invalid expected metric interval')
    out = ROOT/'data/config-evidence'/run
    source = out/'experiment-definition.json'
    atomic_json(source, definition)
    labels = {'experiment_id':'实验编号','worker_id':'服务器','model':'模型','dataset':'训练数据',
              'training_frames':'训练帧数','image_size':'输入分辨率',
              'batch_size':'每设备 batch','grad_accum':'梯度累积次数','effective_batch':'等效 batch',
              'lr':'基础学习率（配置）','precision':'精度',
              'micro_batch_size':'实际 micro batch','accumulation_steps':'梯度累积次数',
              'cameras':'相机数','nominal_epochs':'名义 epochs','stop_after_updates':'目标更新步数',
              'max_steps':'目标更新步数','optimizer':'优化器及参数','fp16':'混合精度',
              'lr_schedule':'学习率策略','seed':'随机种子','initialization':'初始化',
              'checkpoint_policy':'完整断点策略','scope':'实验范围',
              'model_family':'模型系列','variant':'实验版本','r2_repair_stack':'R2修复策略',
              'tiny_aux_identity':'R0小行人辅助监督策略',
              'effective_config_sha256':'有效配置文件摘要','scientific_signature':'训练配方摘要（非配置文件摘要）'}
    parameters = [dict(key=key,label=label,value=definition[key],group='实验配置',
                       basis='submitted',source_files=[source.name],note='来自已登记实验定义；匹配对应 Run 的启动摘要后接入指标，不代表运行时逐项核验')
                  for key,label in labels.items() if key in definition]
    report = dict(schema_version=1,run_id=run,spec_sha256=task['spec_sha256'],
                  evidence=task.get('evidence'),reviewed_at=now(),parameters=parameters,
                  sources=[dict(file=source.name,sha256=hashlib.sha256(source.read_bytes()).hexdigest())],
                  log_bridge=dict(worker_id=worker,config_sha256=digest,max_steps=steps,
                                  steps_per_epoch=steps//epochs,epochs=epochs))
    if signature_bound:
        report['log_bridge'].update(format=bridge_format, digest_key='scientific_signature')
    if bridge_format == 'pqr3d_progress_v1':
        report['log_bridge'].update(launch_sha256=definition['launch_sha256'],
            model=definition['model'], batch_size=definition['effective_batch'],
            micro_batch_size=definition['micro_batch_size'],
            accumulation_steps=definition['accumulation_steps'])
        if definition.get('model') == 'PQR3D-R50-Griffin-vz-R2':
            report['log_bridge'].update(model_family=definition['model_family'],
                variant=definition['variant'], r2_repair_stack_sha256=definition['r2_repair_stack_sha256'])
        if definition.get('model') == 'PQR3D-R50-Griffin-vz-R0-TinyAux':
            report['log_bridge'].update(model_family=definition['model_family'],
                variant=definition['variant'], tiny_aux_identity_sha256=definition['tiny_aux_identity_sha256'])
        if definition.get('model') == 'PQR3D-R50-Griffin-vz-R0-IgnorePilot':
            report['log_bridge'].update(model_family=definition['model_family'],
                variant=definition['variant'], pilot_identity_sha256=definition['pilot_identity_sha256'])
    if interval is not None:
        report['log_bridge']['expected_metric_interval_seconds'] = interval
    atomic_json(out/'configuration.json', report)
    assert read_configuration(out.parent,task)['state']=='available'
    return dict(run_id=run,parameters=len(parameters),state='available')


if __name__ == '__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--definition',required=True)
    p.add_argument('--request',required=True)
    a=p.parse_args()
    print(json.dumps(register(a.definition,a.request)))
