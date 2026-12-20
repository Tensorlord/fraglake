# Monitoring Dashboard and Alert Playbook References

This service emits runtime monitoring data through `GET /metrics`. The payload is organized into:

- `service`: latency, request volume, error rate, error codes
- `data_quality`: missing-feature rate (global and per target)
- `model_behavior`: prediction-distribution drift and delayed-label performance
- `dependencies`: dependency probe reachability, latency, and failures (including MLflow registry)

Prometheus-native metrics are exposed through `GET /metrics/prometheus`.
Alert thresholds are defined in `monitoring/alerts.yaml`.

## Stack Integration

- Backend decision: **Prometheus + Grafana** (Datadog path removed for this service).
- Prometheus scrape target: `GET /metrics/prometheus`
- Metric naming prefix: `cs_map_prediction_*`
- Readiness dependency status: `GET /ready` returns `checks.mlflow_registry_dependency` and `dependencies.mlflow`.
- Routing:
  - Ticket: `slack://cs-ml-alerts`
  - Page: `pagerduty://cs-ml-primary`
- Escalation policy is declared in `monitoring/alerts.yaml`.

## Threshold Calibration (Week 1 Baseline)

- Baseline file: `monitoring/first_week_baseline.json`
- Calibration utility: `scripts/calibrate_monitoring_thresholds.py`
- Baseline window: `2026-03-01T00:00:00Z` to `2026-03-08T00:00:00Z`
- Calibrated thresholds:
  - `data_quality.missing_feature_rate`: `0.018`
  - `model_behavior.prediction_distribution_drift.p_occurrence.last`: `0.156`
  - `model_behavior.prediction_distribution_drift.p_decider.last`: `0.158`

## Dashboard Layout

### Service Health Panel

- **Request volume**: `service.requests_total`
- **Error rate**: `service.error_rate`
- **Error code split**: `service.errors_by_code`
- **Latency SLO panel**:
  - p50: `service.latency.p50_seconds`
  - p95: `service.latency.p95_seconds`
  - max: `service.latency.max_seconds`

Interpretation:

- Persistent p95 growth with stable volume usually indicates DB/model loading pressure.
- Error bursts with `database_unavailable` should trigger DB connectivity investigation.

### MLflow Registry Dependency Panel

- **Latest dependency reachability**: `dependencies.mlflow_registry.last_probe_success`
- **Consecutive probe failures**: `dependencies.mlflow_registry.consecutive_failures`
- **Dependency probe error rate**: `dependencies.mlflow_registry.error_rate`
- **Dependency probe latency**:
  - p50: `dependencies.mlflow_registry.latency.p50_seconds`
  - p95: `dependencies.mlflow_registry.latency.p95_seconds`
  - max: `dependencies.mlflow_registry.latency.max_seconds`
- **Probe failure reasons**: `dependencies.mlflow_registry.errors_by_code`

Interpretation:

- `checks.mlflow_registry_dependency = unavailable` means registry probe failed and `/ready` should be treated as hard-down.
- `checks.mlflow_registry_dependency = degraded` means probes still succeed, but latency/error envelope is outside threshold.
- Ignore brief startup blips; only escalate after alert durations in `monitoring/alerts.yaml` are met.

### Data Quality Panel

- **Global missing-feature rate**: `data_quality.missing_feature_rate`
- **Per-target missing-feature rate**:
  - `data_quality.by_target.occurrence.missing_feature_rate`
  - `data_quality.by_target.decider.missing_feature_rate`

Interpretation:

- A localized spike in one target suggests schema/feature drift in that model path.
- If both targets rise simultaneously, prioritize scoring-function and upstream ETL checks.

### Distribution Drift Panel

- **Occurrence drift (TV distance)**:
  - `model_behavior.prediction_distribution_drift.p_occurrence.last`
  - `model_behavior.prediction_distribution_drift.p_occurrence.max`
- **Decider drift (TV distance)**:
  - `model_behavior.prediction_distribution_drift.p_decider.last`
  - `model_behavior.prediction_distribution_drift.p_decider.max`

Interpretation:

- Drift uses total variation distance against the first production baseline histogram.
- A value near `0.0` means stable distributions; values approaching `1.0` indicate severe shift.
- Investigate source population shift before promoting threshold changes.

### Delayed-Label Performance Panel

Delayed labels are ingested with `POST /monitoring/labels`.

Required body:

```json
{
  "request": {
    "match_datetime": "2026-03-01 18:00:00",
    "best_of": 3,
    "match_format": "Online",
    "team_x_hltv_id": 6665,
    "team_y_hltv_id": 4608
  },
  "actual_map": "Ancient",
  "observed_at": "2026-03-03T18:00:00Z"
}
```

Displayed metrics:

- `model_behavior.delayed_label_performance.processed_total`
- `model_behavior.delayed_label_performance.top1_accuracy`
- `model_behavior.delayed_label_performance.brier_score_mean`
- `model_behavior.delayed_label_performance.average_label_lag_seconds`
- `model_behavior.delayed_label_performance.pending_predictions`

Lag handling and interpretation:

- Performance is intentionally delayed because labels arrive after matches complete.
- `average_label_lag_seconds` quantifies signal staleness; large lag means quality metrics react slowly to regressions.
- Use at least 100 delayed-label samples before escalating model-quality incidents.
- If lag grows but accuracy is stable, treat this as an observability freshness issue rather than immediate model degradation.

## Alert Playbook References

- Threshold and routing configuration: `monitoring/alerts.yaml`
- Rollback and registry promotion operations: `docs/registry_promotion_workflow.md`
- Incident response details for dependency failures: `docs/runbooks/incident.md#mlflow-registry-dependency-failures`
