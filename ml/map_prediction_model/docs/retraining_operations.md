# Retraining Operations and Report Schemas

## Scheduler and Cadence

- Scheduler platform: **local Apache Airflow** (the existing `CS_data_pipeline`
  Airflow instance — apache/airflow 3.0.2, CeleryExecutor, docker-compose).
- DAG: `map_prediction_retraining` (authored in CS_ML at
  `airflow/dags/map_prediction_retraining_dag.py`; mounted into Airflow — see
  `airflow/README.md`).
- Default cadence: every Monday at 08:00 UTC (`0 8 * * 1`), `catchup=False`,
  `max_active_runs=1`, per-task `execution_timeout=3h`.
- Blackout windows: none by default (`blackout_windows_utc: []` in config)
- Promotion mode: manual approval required (`auto_promotion_allowed: false`),
  enforced by the DAG's double-gated `promote` task (see "Airflow Path" below).

> **Retired:** the GitHub Actions workflow
> `.github/workflows/map_prediction_retraining.yml` no longer runs on a
> schedule. The `schedule:` trigger has been removed; it remains only as a
> manual `workflow_dispatch` break-glass path when local Airflow is unavailable.

Scheduler config source:

- `map_prediction_model/config/retraining.yaml`

## Airflow Path (active)

The DAG runs the retrain inside a CS_ML container (image
`cs-map-prediction:latest`, built from `map_prediction_model/Dockerfile`) via
`DockerOperator`, so the pinned scientific stack does not collide with Airflow's
own python. The container joins the shared `esports_default` docker network and
reaches Postgres by its in-network name (`esports-postgres-1`) — never localhost. MLflow is the remote
server named by the `map_model_mlflow_*` Airflow Variables (artifacts proxied by the server); their
default `http://mlflow:5000` names no running server, so set them. Endpoints/secrets come from
Airflow Variables, not from this repo.

Pipeline (5 tasks):

1. `validate_deps` (DockerOperator) — `validate_runtime_dependencies.py --profile registry-runtime`.
2. `retrain` (DockerOperator) — `retrain_job.py` with the 7 params templated.
   Logs MLflow runs, registers a new **Staging** version per target, writes the
   per-target `reports/v2_release_bundles/<target>/report_bundle.json`.
3. `parse_handoff` (`@task`) — reads each bundle's
   `promotion_handoff.promote_command_allowed` / `action` and
   `promotion_summary.gate_decision`; logs + XCom.
4. `promote_gate` + `promote` — promotion is **double-gated**: it runs only when
   `confirm_promote=true` AND `target` is a single v2 target AND
   `promote_command_allowed=true`. Scheduled runs leave `confirm_promote=false`,
   so they never auto-promote. The `promote` task runs `promote_v2_model.py`,
   which itself refuses on `gate_decision=no_go`.
5. `publish_reports` (`@task`, `ALL_DONE`) — best-effort mirror of the run's
   reports (`model_card.md`, `challenger_vs_prod.json`, `v2_release_bundles/`,
   `retraining_runs/`) to the OVH lake bucket (`s3://<OVH_S3_BUCKET>/map_prediction/retraining_runs/<run>`,
   client from `cs_platform_common.lake_access`, worker `OVH_S3_*` environment) for durability.

Trigger / params / promote workflow and the Airflow Variables/Connections (with
the exact docker-compose mount snippet to apply in CS_data_pipeline) are
documented in `airflow/README.md`. Manual triggers use the same 7 params as the
old GH `workflow_dispatch` (`target`, `trigger_reason`,
`backfill_window_start_utc`, `backfill_window_end_utc`, `map_pool_change_id`,
`incident_id`, `operator_note`) plus a new `confirm_promote` boolean.

## Runtime Integration Contract (MLflow/Postgres)

> **MLflow server.** Every command uses the remote MLflow server, whose URL exists only in the `MAP_MODEL_MLFLOW_TRACKING_URI` / `MAP_MODEL_MLFLOW_REGISTRY_URI` secrets; its backend store and artifact store are operator-managed and it proxies artifacts, so clients set no MinIO or S3 variables. No local MLflow server exists: the repository default `http://mlflow:5000` names no running server.

Retraining and follow-up promotion steps use this endpoint contract:

- `MAP_MODEL_MLFLOW_TRACKING_URI=<remote MLflow server URL>`
- `MAP_MODEL_MLFLOW_REGISTRY_URI=<remote MLflow server URL>`
- no artifact-store variable: the MLflow server proxies artifacts (`MLFLOW_S3_ENDPOINT_URL` and `AWS_*` only for a server that does not)
- MLflow server operator contract: the backend store and artifact destination are set at server startup by its operator

## Runbook

1. Confirm required runtime secrets are set:
   - `MAP_MODEL_TRAIN_DB_URL` (or configured train secret provider)
   - `MAP_MODEL_TRAIN_DB_ROLE`
   - `MAP_MODEL_ALLOW_LEGACY_DB_ENV=false`
   - confirm `MAP_MODEL_DATABASE_URL` / `DATABASE_URL` are not exported
   - `MAP_MODEL_MLFLOW_TRACKING_URI`
   - `MAP_MODEL_MLFLOW_REGISTRY_URI`
2. Confirm registry runtime dependencies are available:
   - `mlflow`
   - `pyyaml`
   - validate with:

```bash
python map_prediction_model/scripts/validate_runtime_dependencies.py \
  --requirements map_prediction_model/requirements.txt \
  --profile registry-runtime
```
3. Launch retraining:
   - scheduled via the Airflow DAG `map_prediction_retraining` (`0 8 * * 1`), or
     a manual DAG trigger with params (see `airflow/README.md`), or the GH
     `workflow_dispatch` break-glass, or directly on a host with the pinned env:
   - `python -m map_prediction_model.scripts.retrain_job --config map_prediction_model/config/retraining.yaml`
   - dry-run the active v2 command plan:
   - `python -m map_prediction_model.scripts.retrain_job --config map_prediction_model/config/retraining.yaml --dry-run`
   - manual one-target run:
   - `python -m map_prediction_model.scripts.retrain_job --config map_prediction_model/config/retraining.yaml --target team_pick_unordered_v2 --trigger-reason backfill --backfill-window-start-utc 2026-05-01T00:00:00Z --backfill-window-end-utc 2026-05-08T00:00:00Z`
   - experiment matrix sweep:
   - `python -m map_prediction_model.scripts.retrain_job --config map_prediction_model/config/retraining_experiment_matrix.yaml`
   - the format-transfer matrix config pins `MAP_MODEL_MLFLOW_EXPERIMENT_NAME=cs_map_prediction_format_transfer_experiments`
     and base lineage tags for `task_lineage`, `task_scope`, `source_train_view`, and the required/optional inference contract
4. Validate run artifacts:
   - `map_prediction_model/reports/model_card.md`
   - `map_prediction_model/reports/challenger_vs_prod.json`
   - `map_prediction_model/reports/v2_release_bundles/report_bundle_index.json`
   - `map_prediction_model/reports/experiment_matrix_summary.json` for multi-model / hyperparameter / feature-profile sweeps
   - `map_prediction_model/reports/format_transfer_decision_report.json` for pooled-format viability decisions by target
   - `map_prediction_model/reports/format_transfer_decision_report.md` for the human-readable format-transfer report
   - `map_prediction_model/reports/retraining_runs/<run_id>/...`
5. Review go/no-go fields in challenger report.
6. If `gate_decision=go`, run promotion workflow manually per:
   - `map_prediction_model/docs/registry_promotion_workflow.md`

Generated model binaries and training reports under `map_prediction_model/artifacts/` are local or CI outputs only and
are ignored by source control. The configured production baseline report path is
`map_prediction_model/reports/production_training_report.json`; provide that from the approved workflow artifact or an
operator-managed deployment bundle when comparing challengers.

## V2 Data Quality And Monitoring Gates

The v2 promotion report evaluates data quality independently for `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`; a pass for one target does not mask another target failure.

Thresholds:

- Input row counts: `promotion_gates.data_quality.min_input_row_count`, `min_train_row_count`, and `min_test_row_count` default to `1`. Any missing or zero-sized target split blocks promotion.
- Label freshness / delayed labels: `promotion_gates.data_quality.max_label_staleness_hours` is `168` hours. The latest label timestamp comes from `data_quality.global_metrics.freshness`; stale or missing freshness status marks `promotion_summary.gate_status.delayed_labels=false`.
- Active map pool: `data_quality.target_metrics.<target>.v2_active_pool` must be present for every v2 target. `max_unexpected_row_rate=0.0` and `max_legacy_row_rate=0.0` block train rows and rows from maps outside the configured v2 active pool.
- Target completeness: each target must report `target_completeness` or the equivalent target row/split counts. `leftover_v2` also honors `leftover_completeness`, and `team_pick_ordered_v2` honors starter coverage and group-label integrity diagnostics when present.
- Slice and calibration gates remain separate promotion blockers. A passing data-quality status does not override a failed `team_pick_ordered_v2` candidate; if the checked-in ordered-v2 bundle points at the current production version, handle it as an already-current/no-op handoff instead of invoking promotion with identical versions.

Escalation actions:

- Stale labels or missing recent matches: pause promotion, check delayed-label ingestion/backfill status, run the affected backfill with `--trigger-reason backfill`, and rerun all three v2 target reports before approval.
- Active map-pool mismatch: pause promotion, confirm the HLTV/Valve pool change, update `data_quality_thresholds.yaml` and SQL/view contracts together, then rerun with `--trigger-reason map_pool_change --map-pool-change-id <change-id>`.
- Target completeness failure: inspect the target-specific training view, row filters, and label generation for the failed target only; do not loosen thresholds to pass a release bundle.
- Incident-driven degradation: open or link an incident, rerun with `--trigger-reason incident --incident-id <ticket>`, and attach the per-target bundle plus `/ready` or registry evidence to the incident record.

## V2-Only Operations Notes

- Active production inference and retraining use only:
  - `POST /predict/team-pick/unordered-v2`
  - `POST /predict/team-pick/ordered-v2`
  - `POST /predict/leftover-v2`
- Retirement note: `occurrence`, `decider`, and `ordered_matrix` are historical compatibility families after v2 readiness. During the compatibility window, old HTTP/CLI surfaces return typed `model_family_retired` errors and replacement v2 guidance.
- V2 registry/artifact naming conventions:
  - `registered_models.team_pick_unordered_v2` -> `cs_map_prediction_team_pick_unordered_v2`
  - `registered_models.team_pick_ordered_v2` -> `cs_map_prediction_team_pick_ordered_v2`
  - `registered_models.leftover_v2` -> `cs_map_prediction_leftover_v2`
  - generated local best artifacts: `map_model_team_pick_unordered_v2_best.joblib`, `map_model_team_pick_ordered_v2_best.joblib`, `map_model_leftover_v2_best.joblib`
- V2 runtime controls:
  - `MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_UNORDERED_V2`
  - `MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_ORDERED_V2`
  - `MAP_MODEL_REGISTRY_VERSION_LEFTOVER_V2`
  - `MAP_MODEL_TEAM_PICK_UNORDERED_V2_MODEL`
  - `MAP_MODEL_TEAM_PICK_ORDERED_V2_MODEL`
  - `MAP_MODEL_LEFTOVER_V2_MODEL`
- Readiness implications in registry mode:
  - `/ready` probes active v2 registry targets.
  - Missing active v2 registry model/version surfaces `model_registry_unavailable` and readiness stays `503`.
- Active retraining scope defaults:
  - `scripts/retrain_job.py` defaults to the v2 retraining selector `all_v2`.
  - `all_v2` materializes one run for each active target: `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`.
  - Manual workflow dispatch can set `target` to `all_v2` or one v2 target.
  - Manual dispatch must set `trigger_reason` to `backfill`, `map_pool_change`, or `incident`.
  - Backfill metadata is passed with `backfill_window_start_utc` and `backfill_window_end_utc`; both values are optional, but when either is set both are required and must be UTC ISO-8601 timestamps.
  - Map-pool-change and incident runs can attach `map_pool_change_id`, `incident_id`, and `operator_note`; these are recorded in the config snapshot and MLflow run tags without changing committed retraining defaults.
  - `occurrence`, `decider`, and `ordered_matrix` are retired from active retraining defaults and are rejected by active retraining config validation.
  - Feature profiles default to full-contract behavior when `--feature-profile` is omitted.
  - Optional feature profile controls:
    - `--feature-profile` (`full`, `no_match_format`, `veto_only_core`)
    - `--include-features` (comma-separated, repeatable)
    - `--exclude-features` (comma-separated, repeatable)

- Train the pre-veto v2 family in dedicated target runs, for example:

```bash
  python map_prediction_model/train_map1_model.py \
    --output-dir map_prediction_model/artifacts \
    --reports-dir map_prediction_model/reports \
    --targets team_pick_unordered_v2 \
    --models logit,rf

  python map_prediction_model/train_map1_model.py \
    --output-dir map_prediction_model/artifacts \
    --reports-dir map_prediction_model/reports \
    --targets team_pick_ordered_v2 \
    --models logit,rf

  python map_prediction_model/train_map1_model.py \
    --output-dir map_prediction_model/artifacts \
    --reports-dir map_prediction_model/reports \
    --targets leftover_v2 \
    --models logit,rf
  ```

  Each pre-veto v2 target has its own default training view and scoring function, so they should be trained in separate runs unless you intentionally provide an explicit compatible `--train-view` override.

- Scope guard:
  - the documented v2 family is pre-veto only
  - do not treat these targets as prefix-conditioned or partial-veto inference

## MLflow Reachability Validation (Training Path)

Run before retraining to confirm endpoint reachability from project runtime:

```bash
curl "$MAP_MODEL_MLFLOW_TRACKING_URI/health"
python -c "import sys; sys.path.insert(0, 'map_prediction_model'); import mlflow; from mlflow_utils import load_mlflow_tracking_config; cfg = load_mlflow_tracking_config('map_prediction_model/config/mlflow.yaml'); mlflow.set_tracking_uri(cfg.tracking_uri); mlflow.set_registry_uri(cfg.registry_uri); client = mlflow.tracking.MlflowClient(tracking_uri=cfg.tracking_uri, registry_uri=cfg.registry_uri); print(client.search_experiments(max_results=1))"
```

Expected result:

1. MLflow health endpoint returns `200`.
2. Python probe returns a valid MLflow API response (no connection/auth error).

## Reproducibility Guarantee

Each run writes an immutable config snapshot:

- `map_prediction_model/reports/retraining_runs/<run_id>/config_snapshot.json`
- Includes:
  - full effective retraining config payload
  - snapshot SHA256 hash (`config_snapshot_sha256`)
  - source config path
  - generation timestamp

Experiment matrix runs also write:

- `map_prediction_model/reports/experiment_matrix_summary.json`
- `map_prediction_model/reports/format_transfer_decision_report.json`
- `map_prediction_model/reports/format_transfer_decision_report.md`
- per-combination artifacts under
  `map_prediction_model/reports/retraining_runs/<run_id>/matrix_runs/<index>_<combo_id>/...`
- MLflow run tags for `target`, `model`, `hparam_set`, `hparams`, and `feature_profile`
- format-transfer runs also carry `task_lineage`, `task_scope`, `source_train_view`, `source_inference_required`, and `source_inference_optional`
- champion-ready rankings grouped by target in `rankings_by_target` and `champions_by_target`

Format-transfer matrix runs also synthesize a decision-grade report that:

- states pooled-model viability per target (`viable`, `provisional`, or `not_viable`)
- compares BO1 / BO5 best_of slices against the BO3-dominated pooled baseline (`weighting_regime=uniform`)
- reports candidate-map slice diagnostics for the selected pooled champion
- summarizes calibration deltas and whether including `match_format` helps, hurts, or is neutral
- labels low-sample BO5 conclusions as low-confidence when the selected slice has insufficient held-out rows

## Model Card Schema (`reports/model_card.md`)

The generated model card includes:

1. Run metadata:
   - `run_id`
   - `generated_at_utc`
   - `trained_at_utc`
   - `config_snapshot_sha256`
   - `config_snapshot_path`
   - `train_command`
2. Data/evaluation context:
   - `train_view`
   - `total_row_count`
   - `evaluation_protocol`
3. Challenger-vs-production table:
   - target
   - primary metric name/value (challenger and production)
   - absolute delta
   - gate pass/fail flags (primary/calibration/slice)
4. Promotion recommendation summary:
   - `gate_decision` (`go` or `no_go`)
   - recommended action
   - manual/auto promotion policy fields

## Challenger Comparison Report Schema (`reports/challenger_vs_prod.json`)

Top-level fields:

- `generated_at_utc`
- `run_id`
- `config_snapshot`
  - `path`
  - `sha256`
- `scheduler`
- `challenger`
  - `trained_at_utc`
  - `mlflow_run_id`
- `production_baseline`
  - `available`
  - `training_report_path`
  - `trained_at_utc`
- `targets.<target>`
  - `metric_name`
  - `primary_metric`
    - `challenger`
    - `production`
    - `absolute_delta`
    - `required_relative_improvement`
    - `required_absolute_improvement`
    - `pass`
  - `calibration_ece`
    - `challenger`
    - `production`
    - `max_allowed_increase`
    - `pass`
  - `slice_guardrail`
    - `metric`
    - `critical_dimensions`
    - `max_metric_increase`
    - `max_regressed_slices`
    - `comparison`
      - `compared_slice_count`
      - `regressed_slice_count`
      - `regressions[]`
    - `pass`
  - `all_gates_pass`
- `go_no_go_fields`
  - `production_baseline_available`
  - `all_targets_data_quality_pass`
  - `all_targets_rolling_backtest_pass`
  - `all_targets_primary_metric_pass`
  - `all_targets_calibration_pass`
  - `all_targets_slice_guardrail_pass`
- `promotion_recommendation`
  - `gate_decision`
  - `all_targets_pass`
  - `auto_promotion_allowed`
  - `action`
  - `requires_manual_approval`
- `feature_profile`
  - `requested_profile`
  - `base_profile`
  - `include_features`
  - `exclude_features`
  - `resolved_feature_columns`
  - `feature_profile_hash`

## v2 Release Bundle Schema (`reports/v2_release_bundles/<target>/report_bundle.json`)

Each active v2 target (`team_pick_unordered_v2`, `team_pick_ordered_v2`, `leftover_v2`) gets a per-target machine-readable bundle plus a paired model card.

Top-level fields:

- `schema_version`: `map_prediction.v2_release_bundle.v1`
- `target`
- `candidate_model`
  - registered model name, registered model version, model URI, and run ID
- `baseline_model`
  - current production or baseline registered model name/version, model URI, and run ID when available
- `promotion_summary`
  - candidate registered model name, version, model URI, and run ID
  - `gate_decision`: `go` or `no_go`
  - `recommendation`: `manual_promotion_review_required`, `promote_automatically`, or `do_not_promote`
  - `gate_status`: explicit data quality, rolling backtest, primary metric, calibration, slice, and registry-reference booleans
  - `failed_reasons`: machine-readable reasons that block promotion
- `promotion_handoff`
  - `status`: `promotable_candidate`, `already_current_no_op`, or `not_promotable`
  - `action`: the manual promotion action or `do_not_run_promote_v2_model` for an already-current target
  - `promote_command_allowed`: `false` when the candidate and current production or rollback versions are identical
- `backtest_report`
  - best model, primary rolling-backtest metric, fold/window summary, baseline comparisons, and temporal stability diagnostics
- `calibration_report`
  - candidate/baseline calibration payloads and threshold checks
- `slice_report`
  - candidate/baseline slice metrics and slice-regression guardrail comparison
- `promotion_comparison`
  - candidate model version and current production or baseline version, plus the full target gate evaluation
  - the same `promotion_handoff` block used by the bundle-level handoff

The retraining job also writes split JSON files beside the bundle:

- `backtest_report.json`
- `calibration_report.json`
- `slice_report.json`
- `promotion_comparison.json`
- `model_card.md`

A failed data-quality, rolling-backtest, calibration, slice, primary-metric, or registry-reference gate yields `gate_decision=no_go` and `recommendation=do_not_promote` for the target.

## Format-Transfer Decision Report Schema (`reports/format_transfer_decision_report.json`)

Top-level fields:

- `generated_at_utc`
- `run_id`
- `config_snapshot`
- `source_experiment_matrix_summary`
- `methodology`
  - `evaluation_protocol`
  - `bo3_dominated_baseline_definition`
  - `match_format_assessment_definition`
- `targets.<target>`
  - `champion`
  - `bo3_dominated_baseline`
  - `decision`
    - `status`
    - `bo1_vs_bo3_dominated_baseline`
    - `bo5_vs_bo3_dominated_baseline`
    - `calibration_vs_bo3_dominated_baseline`
    - `match_format_effect`
    - `high_confidence_regressions`
    - `low_confidence_formats`
  - `best_of_slices`
    - `metric_name`
    - `required_formats`
    - `slices.<best_of>`
      - `status`
      - `confidence`
      - `champion.row_count`
      - `bo3_dominated_baseline.row_count`
      - `delta_vs_bo3_dominated_baseline`
  - `candidate_map_slices`
    - `metric_name`
    - `slices[]`
      - `candidate_map`
      - `binary_logloss`
      - `row_count`
  - `calibration_summary`
  - `match_format_effect`
  - `evaluation_context`

The paired markdown report mirrors the same conclusions in a human-readable handoff format and is intended to answer the PRD decision questions directly.
