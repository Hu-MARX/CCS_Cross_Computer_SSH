# Experiment progress registration

The dashboard creates an independent, worker-bound log bridge for each discovered
Run. HTTP requests only read cached observations; remote polling stays in the
collector. Active Runs are polled each cycle, with at most one rotating history
Run in addition to the primary, to avoid history queries delaying live progress.

For a newly submitted research training Run, register its local metadata:

```powershell
python CCS/scripts/register_experiment_dashboard.py --definition research/config/<experiment>.json --request research/requests/<submit-request>.json
```

The definition must contain the registered Run ID, worker ID, effective config
SHA-256, positive target updates and nominal epochs. Registration checks the
submitted specification against the local Run repository and writes hash-bound
evidence under `CCS/data/config-evidence/<run_id>/`. This does not modify training.
The stdout bridge accepts progress only after a matching `training_launch`
configuration digest. Missing fields remain unrecorded, never guessed.

For trainers that emit a recipe `scientific_signature` instead of an effective
configuration **file** hash, opt in explicitly with
`log_bridge_format: "signature_progress_v1"` and `scientific_signature` (64 hex
characters). This registration path does not require or invent an
`effective_config_sha256`. It labels the recipe digest separately, verifies the
registered Run/worker/submitted specification as before, and requires the real
launch signature, target steps and epochs to match. Each progress event must
match the bound worker, optimizer-update count, schedule and epoch cursor.
Legacy formats do not accept this signature as a substitute for their digest.
The internal bridge/cache field `config_sha256` retains its historical name;
`digest_key`/`digest_kind: "scientific_signature"` identify its meaning in this
opt-in format. Configuration values are registered provenance, not a runtime
effective-config-file readback. No training stdout is injected or rewritten.

The current PQR3D trainer emits an unsigned `training_launch`. Its separate,
explicit opt-in format is `pqr3d_progress_v1`: registration requires the recipe
`scientific_signature` from the independently SHA-verified `progress.json`
readback, plus `launch_sha256` for the exact archived launch object. Compute the
latter with SHA-256 over UTF-8 `json.dumps(event, sort_keys=True,
separators=(',', ':'), ensure_ascii=True, allow_nan=False)`. The bridge verifies
this launch content hash, worker, model, schedule and batch sizes before accepting
progress. Definitions also require `model`, `effective_batch`, `micro_batch_size`
and `accumulation_steps`. The recipe signature is not asserted to have appeared
in stdout. Other formats still require their original launch digest; this adapter
does not change or restart the trainer, or claim checkpoint restore validation.
Where a general-command Run has no native monitor sample, this format also polls
the public `run.snapshot` alongside stdout. An exact Run/worker-bound lifecycle
observation can supply status; heartbeat and collection times must both be fresh
to mark the view fresh. Its source remains separately labelled and does not invent
worker telemetry or override any native sample. Loss never supplies lifecycle.

`expected_metric_interval_seconds` can declare the expected real log cadence
(finite 1..86400 seconds). Collection freshness allows two such periods plus
30 seconds; it is not evidence that the training process is advancing.

On first opening, the page prefers a freshly observed active Run rather than a
completed startup primary. Manual selections are retained in tab session storage
across reloads; this deliberately allows inspecting a completed Run. The selector,
overview and Loss curve all refer to the same selected Run. This prevents the
live summary updating while the detail silently defaults to an old experiment.
Regression coverage is in `tests/dashboard_ui.test.js` (run with `node --test`).

Select the Run in the dashboard for its configuration and Loss curve. Steps are
actual logged optimizer updates; timestamps are local collection times, not
reconstructed execution timestamps. Nominal epochs are update-based equivalents.
The display does not supply validation accuracy or scientific conclusions.
