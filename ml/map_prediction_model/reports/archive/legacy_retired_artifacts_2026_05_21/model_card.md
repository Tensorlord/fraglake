# Map Prediction Model Card

## Run Metadata
- `run_id`: `20260313T160542Z`
- `generated_at_utc`: `2026-03-13T16:05:42Z`
- `trained_at_utc`: `2026-03-13T16:05:43.759655+00:00`
- `config_snapshot_sha256`: `24c93aabb6174019c2a2994d16cd1eed8bef50df81ae934dff89f481a4a16b1a`
- `config_snapshot_path`: `C:\path\to\cs-platform\ml\map_prediction_model\reports\retraining_runs\20260313T160542Z\config_snapshot.json`
- `train_command`: `C:\path\to\cs-platform\ml\.venv\Scripts\python.exe C:\path\to\cs-platform\ml\map_prediction_model\train_map1_model.py --output-dir C:\path\to\cs-platform\ml\map_prediction_model\reports\retraining_runs\20260313T160542Z\training_artifacts --reports-dir C:\path\to\cs-platform\ml\map_prediction_model\reports\retraining_runs\20260313T160542Z\training_reports --backtest-min-test-matches 60 --backtest-min-train-matches 300 --backtest-stride-matches 120 --backtest-test-window-matches 120 --backtest-train-window-matches 600 --calibration-bins 10 --data-quality-config map_prediction_model/config/data_quality_thresholds.yaml --min-test-matches 100 --mlflow-config map_prediction_model/config/mlflow.yaml --models logit,rf --random-state 42 --slice-min-samples 50 --targets occurrence,decider --test-fraction 0.2 --train-view hltv_ml.v_map_prediction_training_features`
- `mlflow_run_id`: `f1b2a269694e4a95a7ebbcb732c684d5`
- `mlflow_run_name`: `map_prediction_train_20260313T160543Z`
- `mlflow_experiment_name`: `cs_map_prediction_training`
- `mlflow_tracking_uri`: `http://localhost:5200`
- `mlflow_registry_uri`: `http://localhost:5200`

## Data + Evaluation Context
- `train_view`: `hltv_ml.v_map_prediction_training_features`
- `total_row_count`: `16902`
- `evaluation_protocol`: `rolling_time_window_backtest`

## Challenger vs Production
| Target | Primary Metric | Challenger | Production | Delta (challenger-production) | Primary Gate | Calibration Gate | Slice Gate |
|---|---|---:|---:|---:|---|---|---|
| decider | multiclass_logloss | 1.754123511099334 | 1.7898343728373298 | -0.03571086173799576 | pass | fail | pass |
| occurrence | binary_logloss | 0.447129898824002 | 0.4662886074207748 | -0.019158708596772822 | pass | fail | pass |

## Promotion Recommendation
- `gate_decision`: `no_go`
- `action`: `do_not_promote`
- `auto_promotion_allowed`: `False`
- `production_baseline_available`: `True`
- `all_targets_primary_metric_pass`: `True`
- `all_targets_calibration_pass`: `False`
- `all_targets_slice_guardrail_pass`: `True`

## Notes
- This model card is generated automatically by `scripts/retrain_job.py`.
- Promotion remains gated by explicit go/no-go fields and registry workflow policy.
