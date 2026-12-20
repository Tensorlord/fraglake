# Evaluation Protocol: Rolling Backtests, Slices, and Calibration

## Scope

This protocol defines how map prediction models are evaluated before promotion:

- Rolling time-window backtests replace single holdout evaluation.
- Slice metrics are reported for best-of format, venue type, map, and team-tier buckets.
- Calibration metrics and reliability artifacts are generated each run.
- Temporal stability diagnostics are generated from out-of-fold predictions with monthly map-share slices.

## Rolling Time-Window Backtest

Backtests are run per active v2 target (`team_pick_unordered_v2`, `team_pick_ordered_v2`, `leftover_v2`) and per candidate model.

Window parameters are configurable from `train_map1_model.py`:

- `--backtest-train-window-matches` (default `600`)
- `--backtest-test-window-matches` (default `120`)
- `--backtest-stride-matches` (default `120`)
- `--backtest-min-train-matches` (default `300`)
- `--backtest-min-test-matches` (default `60`)

Logic:

1. Sort distinct matches by `match_datetime`.
2. Build folds where each test window is strictly after the train window.
3. Advance by stride until data is exhausted.
4. Skip windows below minimum match floors.

Guardrails:

- No future rows are allowed in train for any fold.
- Fold creation fails fast if no valid windows are produced.

## Slice Metrics

Slice metrics are computed from out-of-fold predictions of the selected best model.

Dimensions:

- `best_of`: `Bo1`, `Bo3`, `Bo5` (plus `BoOther_*` when needed)
- `match_format`: `LAN`, `Online`, `Unknown`
- `candidate_map`: one bucket per map name
- `team_tier`: based on better team rank in a matchup

Team-tier bucket definition (using `min(x_rank_asof, y_rank_asof)`):

- `tier_s_top10`
- `tier_a_11_20`
- `tier_b_21_35`
- `tier_c_36_50`
- `tier_d_51_plus`
- `tier_unknown_unranked`

Small-slice policy:

- Buckets with rows `< --slice-min-samples` are omitted to reduce noise.

## Calibration

Calibration is computed on out-of-fold predictions with equal-width bins:

- `--calibration-bins` controls bin count (default `10`)
- Outputs include:
  - `expected_calibration_error`
  - `max_calibration_error`
  - `binary_logloss`
  - `row_brier`
  - per-bin reliability table

Artifacts written per run:

- `map_prediction_model/reports/backtest_summary.json`
- `map_prediction_model/reports/reliability_plot.json`
- `map_prediction_model/reports/reliability_plot.svg`

## Temporal Stability Diagnostics

`backtest_summary.json` now includes `targets.<target>.temporal_stability` for the selected best model.

Monthly diagnostics:

- bucket rows by calendar month using out-of-fold `match_datetime`
- omit sparse months with rows `< --slice-min-samples`
- record per-month row-level loss metrics
- record actual positive map-share and predicted positive map-share by candidate map
- record adjacent-month map-share total-variation-distance to expose short-window meta shifts

These diagnostics are intended for release-gate and model-card review, not for model selection by themselves.

## Promotion Decision Rule

Primary promotion metric remains target-specific backtest mean:

- `team_pick_unordered_v2`: `binary_logloss`
- `team_pick_ordered_v2`: `multiclass_logloss`
- `leftover_v2`: `multiclass_logloss`

Tie-break/guardrail interpretation:

1. Prefer lower primary metric.
2. Reject promotion if calibration materially worsens (higher ECE and worse logloss).
3. Reject promotion if critical business slices regress despite aggregate gains.

