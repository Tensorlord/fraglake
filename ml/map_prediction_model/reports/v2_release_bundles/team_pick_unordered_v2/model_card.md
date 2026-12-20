# Map Prediction v2 Model Card: team_pick_unordered_v2

## Release Decision
- `schema_version`: `map_prediction.v2_release_bundle.v1`
- `run_id`: `release-team-pick-unordered-v2`
- `generated_at_utc`: `2026-07-09T17:16:04Z`
- `gate_decision`: `no_go`
- `recommendation`: `do_not_promote`
- `failed_reasons`: `["production_or_baseline_report_missing", "primary_metric_gate_failed", "calibration_gate_failed", "slice_guardrail_gate_failed", "candidate_registry_reference_missing:registered_model_name,registered_model_version,model_uri,run_id"]`
- `delayed_label_status`: `{"latest_label_datetime_utc": "2026-07-09T10:30:00+00:00", "max_label_staleness_hours": 168.0, "observed_label_staleness_hours": 6.783021255555556, "pass": true, "status": "current"}`

## Model Versions
- `candidate_model_name`: `None`
- `candidate_model_version`: `None`
- `candidate_model_uri`: `None`
- `current_production_or_baseline_model_name`: `None`
- `current_production_or_baseline_version`: `None`
- `current_production_or_baseline_uri`: `None`

## Promotion Handoff
- `status`: `not_promotable`
- `action`: `do_not_promote`
- `promote_command_allowed`: `False`
- `candidate_matches_current`: `False`
- `reason`: `release gates did not pass`

## Gate Summary
- `data_quality`: `True`
- `delayed_labels`: `True`
- `rolling_backtest`: `True`
- `primary_metric`: `False`
- `calibration`: `False`
- `slices`: `False`
- `registry_reference`: `False`

## Backtest
- `best_model`: `gbt`
- `rolling_backtest_fold_count`: `38`
- `primary_metric`: `{"absolute_delta": null, "challenger": 0.32421137303671005, "pass": false, "production": null, "required_absolute_improvement": null, "required_relative_improvement": 0.0}`

## Calibration
- `gate`: `{"pass": false, "thresholds": {"max_ece": 0.05, "max_ece_increase": 0.005, "max_max_error": 0.2, "max_max_error_increase": null}}`
- `expected_calibration_error`: `{"absolute_check": {"comparison": "challenger_ece <= max_ece", "configured": true, "observed": 0.007736957855158483, "pass": true, "threshold": 0.05}, "challenger": 0.007736957855158483, "delta_check": {"configured": false, "pass": true}, "max_allowed_increase": 0.005, "max_allowed_value": 0.05, "pass": true, "production": null}`
- `max_calibration_error`: `{"absolute_check": {"comparison": "challenger_max_calibration_error <= max_max_error", "configured": true, "observed": 0.07100547928732681, "pass": true, "threshold": 0.2}, "challenger": 0.07100547928732681, "delta_check": {"configured": false, "pass": true}, "max_allowed_increase": null, "max_allowed_value": 0.2, "pass": true, "production": null}`

## Slice Guardrails
- `gate`: `{"comparison": {"compared_slice_count": 0, "regressed_slice_count": 0, "regressions": []}, "critical_dimensions": ["best_of", "match_format", "candidate_map", "team_tier"], "max_metric_increase": 0.01, "max_regressed_slices": 0, "metric": "binary_logloss", "pass": false}`

## Notes
- Legacy occurrence, decider, and ordered_matrix models are historical context only for this v2 release decision.
- Promotion remains manual unless registry workflow policy explicitly allows automation.
