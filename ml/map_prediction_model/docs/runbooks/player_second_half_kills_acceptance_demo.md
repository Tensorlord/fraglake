# player_second_half_kills_v1 GPU acceptance demo

This runbook validates the epic acceptance path for `player_second_half_kills_v1`.
It is GPU-first: a CPU-only run is not acceptance evidence unless a human explicitly
approves that downgrade.

## Scope

- Target: `player_second_half_kills_v1`.
- Grain: one row per `match_id`, `map_partition`, `player_steam_id`.
- Label: `future_kills_r13_plus`, the player's total kills from round 13 onward.
- Cutoff: only information available after round 12 is allowed.
- Exclusions: no `silver.player_states`, no continuous position occupancy, no
  automatic promotion, no map prediction v2 target behavior changes.

## Prerequisites

Dataset access (DuckDB over the OVH lake):

- The lake connection comes from the `OVH_S3_*` contract
  (`docs/development.md#configuration-and-secrets`); no Trino coordinator is involved. The gold
  tables `gold_player_round_stats`, `gold_team_round_stats`, `gold_weapon_usage`
  and `gold_utility_impact` and the silver tables `kill_events` and
  `damage_events` must exist under the configured prefixes.
- Python `duckdb`, `pandas` and `pyarrow` packages installed.
- Optional runtime environment or CLI overrides:
  `MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_GOLD_PREFIX`,
  `MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_SILVER_PREFIX`,
  `MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_MIN_ROW_COUNT`,
  `MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_ORDER_BY` and
  `MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_CACHE_PATH`.

GPU:

- NVIDIA RTX 5070 Ti, or the selected local NVIDIA GPU, visible to `nvidia-smi`.
- CUDA runtime compatible with the installed `xgboost` and `catboost` wheels.
- Python packages installed from the runtime requirements, including CUDA-capable
  `xgboost` and `catboost`.
- Select the GPU explicitly with `--gpu-id`; this runbook uses `--gpu-id 0`.

## Load and cache the dataset

The DuckDB loader (`player_second_half_kills_duckdb_loader.py`) computes the
training dataset on demand from the gold and silver Delta tables: the gold base,
contact-history rollups, contact features and rolling priors are inlined as CTEs
in one query, so there is no view or table to create or refresh beforehand. The
SQL files under `map_prediction_model/player_performance_features/` define the
dataset contract (`player_second_half_kills_training_dataset.sql` supplies the
required column list).

Load, validate and cache the dataset. Use `--order-by none` when the remote sort
is too heavy; the loader still applies the stable pandas sort after rows are
loaded:

```powershell
python map_prediction_model/scripts/load_player_second_half_kills_training_data.py `
  --order-by none `
  --cache-path map_prediction_model/artifacts/player_second_half_kills_v1_acceptance/player_second_half_kills_training_dataset.parquet `
  --min-row-count 1
```

Use `--limit` for a bounded smoke probe before a full export.

Record the loader JSON output: target name, gold/silver prefixes, row count,
column count, and cache path. The loader rejects a frame that is missing a
contract column, is empty or below `--min-row-count`, carries a foreign
`target_name` or `dataset_contract_version`, has unparseable `match_datetime`,
has duplicate rows at the final grain, or has map-level `future_round_count`
that disagrees across player rows.

## Run exposure-aware GPU-first training

Train or refresh the separate exposure artifact first. The player-kills command
then trains the existing `v1_no_economy` total-kill slate and an exposure-aware
kill-rate candidate on the same holdout rows:

```powershell
python map_prediction_model/scripts/train_player_second_half_exposure_model.py `
  --input-cache map_prediction_model/artifacts/player_second_half_kills_v1_acceptance/player_second_half_kills_training_dataset.parquet `
  --output-dir map_prediction_model/artifacts/player_second_half_exposure_v1_acceptance
```

The player acceptance command must require CUDA execution:

```powershell
python map_prediction_model/scripts/train_player_second_half_kills_model.py `
  --target-name player_second_half_kills_v1 `
  --device cuda `
  --gpu-id 0 `
  --require-gpu `
  --models xgb_poisson,xgb_squarederror,xgb_pseudohuber,catboost_poisson,catboost_rmse `
  --input-cache map_prediction_model/artifacts/player_second_half_kills_v1_acceptance/player_second_half_kills_training_dataset.parquet `
  --exposure-artifact map_prediction_model/artifacts/player_second_half_exposure_v1_acceptance `
  --output-dir map_prediction_model/artifacts/player_second_half_kills_v1_acceptance
```

Expected GPU challenger slate:

- DummyRegressor baseline, always CPU and used only for comparison.
- XGBoost `count:poisson`.
- XGBoost `reg:squarederror`.
- XGBoost `reg:pseudohubererror`.
- CatBoost GPU `Poisson`.
- CatBoost GPU `RMSE`.

`--require-gpu` must fail clearly if any required GPU challenger cannot initialize
CUDA. Do not rerun with `--allow-cpu-fallback` for acceptance evidence.

## Checklist

- `rg -n "player_states" map_prediction_model/player_performance_features`
  returns no SQL dependency in the player-kills feature path. Documentation may
  mention `player_states` only as an explicit exclusion/deferred limitation.
- Dataset row count and column count are recorded from the loader output.
- Dataset rows are at `match_id + map_partition + player_steam_id` grain.
- `target_name` is `player_second_half_kills_v1`.
- `future_kills_r13_plus` is non-null and computed only from round 13 onward.
- `prediction_cutoff_round` is 12, `first_half_player_rounds` is 12, halftime
  CT+T score totals 12, and train is excluded from the active v1 map pool.
- GPU training completes with `--device cuda --gpu-id 0 --require-gpu`.
- Best GPU challenger is compared with DummyRegressor on holdout MAE.
- Holdout MAE and RMSE are recorded for every trained model.
- The `exposure_aware_candidate` report compares the current `v1_no_economy`
  total-kill winner against `future_kills_per_future_round *
  exposure.expected_remaining_rounds` on the same holdout rows.
- Slice MAE is recorded by map, second-half side, score-diff bucket, and
  contact history-depth bucket.
- Tail metrics, long-map slices, and rolling backtests are recorded for both
  the total-kill baseline and exposure-aware candidate.
- Holdout sample predictions are non-negative.
- Generated artifacts are recorded:
  - `models/player_second_half_kills_v1_best.joblib`
  - `models/player_second_half_kills_v1_best.metadata.json`
  - `models/player_second_half_kills_v1_exposure_aware_rate_<model>.joblib`
  - `reports/player_second_half_kills_v1_training_report.json`
  - `reports/player_second_half_kills_v1_holdout_predictions.csv`
  - `reports/player_second_half_kills_v1_exposure_aware_holdout_predictions.csv`

## Metadata review

Inspect `player_second_half_kills_v1_best.metadata.json` and
`player_second_half_kills_v1_training_report.json`. They must include:

- target name and dataset contract version;
- feature columns and preprocessing contract hash;
- dataset source relation/cache;
- chronological split window;
- model parameters and objectives;
- package/library versions;
- runtime requested device, effective challenger device, GPU id, and
  `nvidia-smi` evidence;
- CPU fallback status and reasons;
- DummyRegressor comparison and winner rationale.
- `exposure_aware_candidate.exposure_artifact` with the exposure artifact path,
  target name, dataset contract version, best exposure regressor, trained time,
  preprocessing contract hash, bundle path, and exposure metrics.

## Economy readiness gate

`v1_no_economy` remains the safe baseline. The training report must keep
`economy_readiness.enabled_for_v1_no_economy` set to `false`, and the selected
`feature_columns` must exclude start-money, start-equipment, buy-count, and
economy-availability fields. Missing economy values are expected in older
windows and must remain null in dataset diagnostics rather than being converted
to zero-valued model signal.

Run
`player_performance_features/player_second_half_kills_economy_readiness_validation.sql`
or the materialized validation stage 04 economy section to report:

- source round null coverage for `start_money` and `start_equipment_value`;
- final dataset null row counts for `first_half_avg_start_money` and
  `first_half_avg_start_equipment_value`;
- complete-row counts for money/equipment coverage;
- Apr-May+ complete-row counts for `match_datetime >= TIMESTAMP '2026-04-01'`.

`v2_economy` may only be evaluated on economy-complete Apr-May+ windows, and
must be compared against `v1_no_economy` on the exact same rows. Economy
features stay disabled unless that same-window comparison proves value.

## Model-card notes for review

Feature groups are first-half gold player stats, halftime score and side context,
utility/weapon aggregates, player/team/opponent historical priors, and
silver-derived kill/damage contact overlap features. Economy values are retained
as readiness metadata only until the separate gate above passes. Contact overlap is
event-derived; true position occupancy remains deferred because v1 explicitly
does not use `silver.player_states` or continuous player-state windows.

Fallback policy is strict: CPU fallback is opt-in, must be labeled degraded in
metadata, and is not GPU-first acceptance evidence.
