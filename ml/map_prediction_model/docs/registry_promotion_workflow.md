# Registry Promotion and Rollback Workflow

This runbook covers manual model promotion (`Staging` -> `Production`) and rollback for map prediction models.

## Integration Contract (MLflow)

> **MLflow server.** Every command uses the remote MLflow server, whose URL exists only in the `MAP_MODEL_MLFLOW_TRACKING_URI` / `MAP_MODEL_MLFLOW_REGISTRY_URI` secrets; its backend store and artifact store are operator-managed and it proxies artifacts, so clients set no MinIO or S3 variables. No local MLflow server exists: the repository default `http://mlflow:5000` names no running server.

Canonical endpoint contract for runtime commands in this workflow:

1. MLflow tracking + registry endpoint: the remote server, set through `MAP_MODEL_MLFLOW_TRACKING_URI` and `MAP_MODEL_MLFLOW_REGISTRY_URI`.
2. MLflow artifact store: proxied by the MLflow server (`--serve-artifacts`), so clients set no artifact-store endpoint.
3. MLflow backend store: configured on the MLflow server (`--backend-store-uri`), never by model scripts.

Set runtime env vars before promotion/rollback commands:

- `MAP_MODEL_MLFLOW_TRACKING_URI`
- `MAP_MODEL_MLFLOW_REGISTRY_URI`
- `MLFLOW_S3_ENDPOINT_URL` and `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` only when the target server does not proxy artifacts

## Inference Resolution Policy

- Inference defaults to `--model-source registry`.
- Registry resolution uses:
  - `--mlflow-config` (default `map_prediction_model/config/mlflow.yaml`)
  - `--registry-stage` (default `Production`)
  - optional pins:
    - `--registry-version-team-pick-unordered-v2`
    - `--registry-version-team-pick-ordered-v2`
    - `--registry-version-leftover-v2`
- Safe fallback behavior:
  - `--registry-fallback-to-artifacts` (break-glass only; default disabled)
  - `--no-registry-fallback-to-artifacts` enforces strict registry-only loading (production default)

Current operational scope:

- v2 manual promotion is available only for `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`.
- legacy `occurrence`, `decider`, and `ordered_matrix` families are not eligible for this v2 promotion path.
- production inference continues to resolve the MLflow registry stage `Production`; operators may also move the `production` alias with the same approval so pinned clients can resolve the same version.

## Registry Dependency Expectations

- Registry mode requires runtime dependencies:
  - `mlflow`
  - `pyyaml`
- Validate dependency availability before promotion/rollback:

```bash
python map_prediction_model/scripts/validate_runtime_dependencies.py \
  --requirements map_prediction_model/requirements.txt \
  --profile registry-runtime
```

The dependency gate checks both importability and exact installed versions for registry runtime packages. Do not promote
or smoke v2 registry models from an environment whose installed `numpy`, `pandas`, `scikit-learn`, or `mlflow` versions
drift from the pinned `requirements.txt` runtime; retrain/re-register with the supported runtime or update the standard
runtime pins deliberately before promotion review.

Current local pre-promotion smoke references are intentionally Staging-pinned:

- `team_pick_unordered_v2`: version `4`
- `team_pick_ordered_v2`: version `2`
- `leftover_v2`: version `3`

Use those pins only for local smoke or release review. Production runtime should use the Production stage or a Production
alias after manual promotion, not stale Staging pins.

## Endpoint Preflight (Promotion + Inference)

```bash
curl "$MAP_MODEL_MLFLOW_TRACKING_URI/health"
python map_prediction_model/scripts/promote_v2_model.py --dry-run promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "connectivity preflight only"
python -c "import sys; from types import SimpleNamespace; sys.path.insert(0, 'map_prediction_model'); import predict_match_maps as pmm; args = SimpleNamespace(inference_mode='leftover_v2', mlflow_config='map_prediction_model/config/mlflow.yaml', registry_stage='Production', registry_version_leftover_v2=None, registry_alias_leftover_v2=None); print(pmm.check_registry_readiness(args))"
```

Expected preflight behavior:

1. Both `curl` probes return `200`.
2. v2 promotion dry-run validates the checked-in release bundle fields without mutating the registry. The checked-in
   bundles are currently the unregistered, `no_go` retraining output (see `v2_cutover_acceptance_demo.md`),
   so the dry-run refuses them with `gate_decision='no_go'` until a registered release regenerates them.
3. Inference readiness probe reaches MLflow registry API.
4. `RESOURCE_DOES_NOT_EXIST` is expected when registered models are not created yet; treat as model-state gap, not endpoint connectivity failure.

## v2 Manual Promotion (Staging -> Production)

Promotion is manual by design. Promote exactly one v2 target after a human reviewer approves the release bundle and records an approver note.

Required report fields in `reports/v2_release_bundles/<target>/report_bundle.json`:

- `target` equals the requested v2 target.
- `candidate_model.registered_model_name`, `candidate_model.registered_model_version`, `candidate_model.model_uri`, and `candidate_model.run_id` identify the candidate.
- `baseline_model.registered_model_version` identifies the rollback version that is currently production.
- `promotion_handoff` identifies whether the bundle is a promotable candidate or an already-current/no-op handoff.
- `promotion_summary.gate_decision` is `go`.
- `promotion_summary.recommendation` is not `do_not_promote`.
- `promotion_summary.failed_reasons` is empty.
- `promotion_summary.gate_status.data_quality`, `delayed_labels`, `calibration`, `slice` or `slices`, and `rolling_backtest` are all `true`.
- `data_quality_report.checks` includes passing input rows, label freshness, active map pool, target completeness, and delayed-label status for the target.

Dry-run one target:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "release review approved in <ticket-or-chat-link>"
```

Execute promotion:

```bash
python map_prediction_model/scripts/promote_v2_model.py promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "release review approved in <ticket-or-chat-link>"
```

Behavior:

- Rejects any target outside the active v2 set.
- Requires target, candidate version, previous version, release-bundle gate summary, and approver note.
- Refuses promotion when data quality, calibration, slice, or rolling-backtest gates are not all passing.
- Validates the candidate is in `Staging` and the previous version is current `Production` before mutation.
- Moves the `production` alias when the MLflow client supports aliases, then transitions the candidate to `Production` with `archive_existing_versions=True`.
- Writes auditable model-version tags:
  - `last_transition_action=promote_v2`
  - `promoted_at_utc`, `promoted_by`, `promoted_approver_note`
  - `promoted_from_stage`, `promoted_to_stage`, `promoted_alias`
  - `promotion_previous_version`, `promotion_gate_decision`, `promotion_gate_status_json`
  - demoted previous production tags (`demoted_*`)

Failure handling:

- If `gate_decision=no_go`, `recommendation=do_not_promote`, `failed_reasons` is non-empty, or any required gate is false, stop and leave the model in `Staging`.
- If the candidate is not in `Staging` or the previous version is not current `Production`, stop and reconcile the registry before retrying.
- If `team_pick_ordered_v2` still reports calibration failures, do not promote it; create or update the blocker with the failed release-bundle evidence.
- If alias movement is unsupported in the installed MLflow client, either upgrade MLflow or rerun with `--production-alias ""` after confirming all clients use the `Production` stage.

## Already-Current / No-Op Handoff

If `candidate_model.registered_model_version` equals `baseline_model.registered_model_version`, do not run `promote_v2_model.py promote` for that target. The promotion guardrail rejects identical candidate and previous versions by design.

Treat the target as already current only when the release bundle includes:

- `promotion_handoff.status=already_current_no_op`
- `promotion_handoff.action=do_not_run_promote_v2_model`
- `promotion_handoff.promote_command_allowed=false`
- passing release gates and an empty `promotion_summary.failed_reasons`

For `team_pick_ordered_v2` release `team-pick-ordered-v2-retain-v1-20260519`, version `1` is both the candidate reference and current production or rollback reference. Record the no-op handoff in the release log, skip promotion execution for this target, and continue with production readiness or smoke validation against the existing registry version.

## v2 Rollback (Production -> Previous Version)

Rollback is registry-driven and must not depend on committed artifacts. Use the version captured in the promotion audit output or model-version tags as the restore version.

Dry-run explicit restore:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run rollback \
  --target leftover_v2 \
  --current-version 3 \
  --restore-version 2 \
  --approver-note "incident rollback approved in <ticket-or-chat-link>"
```

Execute explicit restore version:

```bash
python map_prediction_model/scripts/promote_v2_model.py rollback \
  --target leftover_v2 \
  --current-version 3 \
  --restore-version 2 \
  --approver-note "incident rollback approved in <ticket-or-chat-link>"
```

Behavior:

- Rejects any target outside the active v2 set.
- Requires target, current production version, restore version, and approver note.
- Validates the current version is still in `Production`.
- Restores the explicit previous registry version to `Production` with `archive_existing_versions=True`.
- Moves the `production` alias to the restored version when configured.
- Writes auditable rollback tags:
  - `last_transition_action=rollback_v2`
  - `rolled_back_at_utc`, `rolled_back_by`, `rollback_approver_note`
  - `rollback_from_version`
  - `rollback_alias`
  - replaced production marker (`rollback_replaced_*`)

## Operator Checklist

1. Confirm the target is one of:
   - `team_pick_unordered_v2`
   - `team_pick_ordered_v2`
   - `leftover_v2`
2. Open the target release bundle and record:
   - candidate registered model name/version/URI/run ID
   - previous registered model version
   - promotion handoff status/action
   - gate decision and recommendation
   - gate status for data quality, calibration, slice/slices, and rolling backtest
   - failed reasons
2. Validate registry runtime dependencies:
   - `python map_prediction_model/scripts/validate_runtime_dependencies.py --requirements map_prediction_model/requirements.txt --profile registry-runtime`
3. Confirm the approver note points to the release decision record.
4. If the candidate and previous versions are identical, verify the already-current/no-op handoff and skip promotion execution for that target.
5. For distinct candidate and previous versions, run v2 promotion in `--dry-run`; verify target, candidate version, previous version, gate summary, and alias/stage plan.
6. Execute promotion and archive prior production.
7. Validate inference `/ready` and one smoke prediction for the promoted or already-current v2 endpoint.
8. If rollback is required, use the prior registry version from the action JSON or model-version tags; run rollback `--dry-run`, then execute.
9. Record promotion, no-op handoff, or rollback JSON output, approver note, MLflow model-version URLs, and smoke-test output in the incident/release log.
