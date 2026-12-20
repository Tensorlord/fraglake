# Incident Runbook (Map Prediction)

## Ownership

- Incident commander: ML platform on-call
- Service owner: `Tensorlord` (map prediction maintainer)
- Data dependency owner: data platform on-call

## Goal

Restore map prediction service reliability and model correctness quickly while preserving audit evidence.

## Severity Levels

- `SEV-1`: prediction API unavailable or clearly wrong output in production-critical path.
- `SEV-2`: degraded readiness/latency, partial prediction quality regression, or repeated alert breaches.
- `SEV-3`: non-critical drift or intermittent issue with no immediate user impact.

## Detection Inputs

- Prometheus alerts from `map_prediction_model/monitoring/alerts.yaml`
- `/ready` probe failures
- `/ready` dependency state (`checks.mlflow_registry_dependency`, `dependencies.mlflow`)
- data or model drift panels in `map_prediction_model/monitoring/dashboard_spec.md`
- user-reported inference failures

## Procedure

1. Declare incident:
- open incident channel/ticket
- assign incident commander and communications owner
- record start timestamp (UTC)

2. Triage blast radius:
- impacted endpoints (`/ready`, active v2 prediction routes, `/metrics`)
- target scope (`team_pick_unordered_v2`, `team_pick_ordered_v2`, `leftover_v2`, or all active v2 targets)
- data freshness and DB connectivity status
- MLflow dependency status (`ok`, `degraded`, `unavailable`) and latest probe latency/error-rate

3. Stabilize service:
- if registry/promotion regression suspected, run rollback dry-run:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run rollback \
  --target leftover_v2 \
  --current-version 3 \
  --restore-version 2 \
  --approver-note "incident mitigation"
```

- execute rollback if dry-run target is correct:

```bash
python map_prediction_model/scripts/promote_v2_model.py rollback \
  --target leftover_v2 \
  --current-version 3 \
  --restore-version 2 \
  --approver-note "incident mitigation"
```

4. Validate recovery:
- `curl http://localhost:8080/ready` returns `200`
- smoke the impacted active v2 prediction route
- key alert conditions clear or trend toward baseline

5. Communicate status:
- mitigation applied
- user impact window
- current risk level and follow-up actions

6. Close and review:
- document root cause hypothesis, confirmed cause, and preventive actions
- link rollback/promotion action JSON and monitoring evidence

## Required Evidence Bundle

- incident start/end UTC timestamps
- involved model names and versions
- command outputs (dry-run + executed action JSON)
- `/ready` and smoke prediction responses before/after mitigation
- relevant alert snapshots

## Escalation Rules

- Escalate immediately to data platform on-call for DB unavailability or schema issues.
- Escalate to release owner if rollback does not restore readiness within 15 minutes.

## MLflow Registry Dependency Failures

Trigger conditions:

- Alert: `mlflow-registry-unavailable` or `mlflow-registry-consecutive-failures`
- `/ready` reports `checks.mlflow_registry_dependency = unavailable`

Actions:

1. Verify registry endpoint/network quickly from service host:
- DNS, container/network route, and MLflow server process health.
2. Compare dependency metrics:
- `cs_map_prediction_dependency_up{dependency="mlflow_registry"}`
- `cs_map_prediction_dependency_consecutive_failures{dependency="mlflow_registry"}`
- `cs_map_prediction_dependency_latency_p95_seconds{dependency="mlflow_registry"}`
- `cs_map_prediction_dependency_error_rate{dependency="mlflow_registry"}`
3. If availability is down for more than one alert window:
- declare `SEV-1` and engage ML platform on-call immediately.
4. If dependency is degraded (high latency/error rate but still up):
- treat as `SEV-2`, pause promotion actions, and increase readiness check cadence until recovery.
5. After recovery:
- confirm `/ready` dependency status returns `ok`
- capture before/after metrics and include in evidence bundle.

## V2 Delayed-Label And Data-Quality Gate Breach

Triggers:

- `promotion_summary.gate_status.delayed_labels=false`
- `data_quality_report.checks.label_freshness.pass=false`
- `data_quality_report.checks.active_map_pool.pass=false`
- `data_quality_report.checks.target_completeness.pass=false`

Actions:

1. Treat as `SEV-2` while inference remains available; escalate to `SEV-1` if the same source issue also breaks `/ready` or live prediction.
2. Pause manual promotion for all v2 targets until every per-target release bundle has `promotion_summary.gate_decision=go`.
3. Identify the failed target and check `data_quality_report.checks`:
- stale labels: verify delayed-label ingestion, source match freshness, and any pending backfill
- active map pool: confirm whether the configured v2 pool or source rows changed
- target completeness: inspect the failed target training view and label-generation filters
4. Retrain with the matching trigger reason:
- backfill: `--trigger-reason backfill --backfill-window-start-utc <start> --backfill-window-end-utc <end>`
- map-pool change: `--trigger-reason map_pool_change --map-pool-change-id <change-id>`
- incident: `--trigger-reason incident --incident-id <ticket>`
5. Attach the regenerated `reports/v2_release_bundles/<target>/report_bundle.json`, model card, and incident command transcript before returning promotion to normal review.
