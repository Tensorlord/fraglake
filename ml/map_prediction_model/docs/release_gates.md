# CI/CD Release Gates

This document defines quality and promotion gate policy for map prediction releases.

## Gate Sequence

1. CI quality gates (`.github/workflows/map_prediction_ci.yml`)
2. Promotion gates (`.github/workflows/map_prediction_release.yml`)
3. v2 registry promotion action (`promote_v2_model.py`)

Deploy and production promotion must not proceed when a required gate fails, unless emergency override is explicitly used and auditable.

## CI Quality Gates

The CI workflow blocks merges/deploy paths when any of these fail:

- Dependency gate: `python map_prediction_model/scripts/validate_runtime_dependencies.py --requirements map_prediction_model/requirements.txt --profile registry-runtime`
- Lint gate: `ruff check map_prediction_model tests`
- Schema gate: `pytest -q tests/test_feature_contract.py`
- Test gate: `python -m pytest map_prediction_model/tests -q`

Audit output:

- Artifact: `map-prediction-ci-gates`
- File: `.gate-results/ci_quality_gates.json`
- Contains gate statuses and generated timestamp.

## Promotion Gates

The release workflow runs `map_prediction_model/scripts/check_release_gates.py` before any promotion action.

Required checks:

- Registry dependency validation:
  - `python map_prediction_model/scripts/validate_runtime_dependencies.py --requirements map_prediction_model/requirements.txt --profile registry-runtime`
  - confirms `mlflow` and `pyyaml` are pinned and importable in the release runtime before promotion logic.
- Benchmark gate:
  - Compares each target's best model metric vs benchmark model metric.
  - Default benchmark model: `logit`
  - Default threshold: `best_metric - benchmark_metric <= 0.0`
- Drift gate:
  - Uses `training_report.json -> data_quality.target_metrics.<target>.category_drift`
  - Every checked column must satisfy both:
    - `total_variation_distance <= max_total_variation_distance`
    - `new_category_rate <= max_new_category_rate`
  - Gate fails if drift check was skipped.
- Temporal stability gate:
  - Uses `backtest_summary.json -> targets.<target>.temporal_stability`
  - Ignores sparse histories until `eligible_month_count >= temporal_min_eligible_months`
  - Fails when both conditions hold for the same target:
    - `row_binary_logloss_range > temporal_max_row_binary_logloss_range`
    - `max_adjacent_map_share_shift_tvd > temporal_max_adjacent_map_share_shift_tvd`
  - This is intended to catch aggregate gains that are unstable across short seasonal windows.
- Popularity baseline gate:
  - Uses `backtest_summary.json -> targets.<target>.baseline_comparisons.<popularity_key>`
  - Quantifies how much of the model's rolling-backtest performance is genuine
    team-specific signal versus raw global map popularity. Given thin per-team
    history (~3.3 months, median ~11 prior matches/team), this separates real
    lift from "everyone picks Mirage" effects.
  - Baselines, computed leakage-safe (history strictly precedes the scored fold,
    consistent with the rolling backtest):
    - `popularity_global`: per-map global pick frequency (team_pick_unordered_v2 / team_pick_ordered_v2).
    - `popularity_team_role`: per-(team_role, map) normalized pick frequency (team_pick targets).
    - `popularity_leftover`: per-map leftover frequency (leftover_v2).
  - The gate always records the `improvement_margin` (model primary metric vs
    popularity baseline primary metric) so a shortfall is surfaced, not hidden.
  - By default the gate does NOT fail on a shortfall: a below-baseline result is
    reported as `status=below_baseline` and added to `informational`.
  - `check_release_gates.py --require-beat-popularity-baseline` promotes the
    shortfall to a hard failure (status `fail`).
  - The training run mirrors this with `train_map1_model.py --require-beat-popularity-baseline`
    (default off); the model-vs-popularity delta is always emitted into the
    backtest summary regardless of the flag.

Current v2 gate target scope:

- `check_release_gates.py --v2-targets team_pick_unordered_v2,team_pick_ordered_v2,leftover_v2` evaluates all active v2 registry targets.
- The local release-gate coverage command is:
  - `python -m pytest map_prediction_model/tests/test_registry_loader.py map_prediction_model/tests/test_release_gate_checks.py map_prediction_model/tests/test_retrain_job.py map_prediction_model/tests/test_predict_match_maps_contract.py -q`
- Operational readiness for v2 rollout must also verify:
  - MLflow config includes `registered_models.team_pick_unordered_v2`, `registered_models.team_pick_ordered_v2`, and `registered_models.leftover_v2`.
  - Runtime registry pins or aliases, if used, point at the requested stage before inference readiness is considered production-ready.
  - Promotion summaries include the candidate registered model name, version, model URI, and run ID for every v2 target.
  - Per-target release bundles exist under `map_prediction_model/reports/v2_release_bundles/<target>/` for all three v2 targets.
  - Each bundle's `promotion_summary.gate_status` explicitly reports data quality, delayed-label, rolling backtest, calibration, slice, primary-metric, and registry-reference pass/fail state.
  - Each bundle's `data_quality_report.checks` includes input rows, label freshness, active map pool, target completeness, and delayed-label status for the target.
- Any failed bundle gate must set `promotion_summary.gate_decision=no_go`, `promotion_summary.recommendation=do_not_promote`, and a non-empty `failed_reasons` list.

Retirement note: `occurrence`, `decider`, and `ordered_matrix` are historical compatibility families after v2 readiness. They are not active release workflow targets; compatibility calls return typed `model_family_retired` errors during the retirement window.

Audit outputs:

- Artifact: `map-prediction-release-gates`
- File: `.gate-results/release_gate_results.json`
- Includes pass/fail status, failures, threshold context, and input paths.

Promotion action audit output:

- Artifact: `map-prediction-release-actions`
- File: `.gate-results/promotion_action.json`

## Failure Actions

- CI gate failure:
  - Block merge/deploy.
  - Fix code/tests/schema and rerun pipeline.
- Promotion gate failure:
  - Block promotion by default.
  - Investigate model metric regression, stale labels, map-pool mismatch, target completeness, and drift diagnostics.
  - For stale labels, run or verify the source backfill before retraining.
  - For map-pool mismatch, update the active-pool SQL/config contract and rerun with `trigger_reason=map_pool_change`.
  - Retrain or adjust data quality configuration only when the source contract intentionally changed.

## Emergency Override Process

Override is allowed only for urgent incidents and must be explicit:

1. Set workflow input `override_failed_gates=true`.
2. Provide non-empty `override_reason`.
3. Capture approver identity in workflow actor and artifact.
4. Archive override record (`.gate-results/release_override.json`) with release artifacts.

Recommended governance:

- Restrict workflow dispatch permissions to release maintainers.
- Protect `main` with required status checks for:
  - `Map Prediction CI / quality-gates`
- Require repository environment approval for non-dry-run release promotions.

## Inputs and Paths

Default release inputs:

- `training_report_path`: `map_prediction_model/reports/production_training_report.json`
- `backtest_summary_path`: `map_prediction_model/reports/backtest_summary.json`
- `benchmark_model`: `logit`
- `max_metric_delta`: `0.0`
- `temporal_min_eligible_months`: `3`
- `temporal_max_row_binary_logloss_range`: `0.20`
- `temporal_max_adjacent_map_share_shift_tvd`: `0.35`
- `require_beat_popularity_baseline`: `false` (report-only by default)

The default training report path is an operator/workflow-provided report, not a committed model artifact. If backtest
summary is missing, the temporal stability gate fails because release audit cannot confirm the monthly diagnostics.
