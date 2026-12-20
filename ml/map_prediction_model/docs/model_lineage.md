# Model Lineage Documentation

## Ownership

- Document owner: `Tensorlord` (map prediction maintainer)
- Update owner per release: release operator for map prediction

## Goal

Maintain a versioned, auditable lineage record for every production model transition.

Each lineage record must capture:
- data window
- feature and preprocessing contracts
- evaluation metrics
- registry/artifact identifiers

## Required Lineage Fields

1. Release metadata
- `release_id`
- `recorded_at_utc`
- `recorded_by`
- `change_type` (`train`, `promote`, `rollback`)
- linked incident/release ticket IDs
- `mlflow_backup_id` (paired backend+artifact snapshot ID used for recovery traceability)
- `restore_drill_reference` (path/link to most recent validated drill evidence)

2. Data provenance
- `training_data_window_start_utc`
- `training_data_window_end_utc`
- `training_row_count`
- source SQL/view revision identifiers

3. Feature provenance
- `feature_contract_hash`
- `preprocessing_contract_hash`
- `preprocessing_contract_version`
- feature set notes (added/removed/renamed features)

4. Model provenance (per active v2 target: `team_pick_unordered_v2`, `team_pick_ordered_v2`, `leftover_v2`)
- registered model name
- registry version
- MLflow `run_id`
- artifact URI (`runs:/...` or registry source URI)
- prior production version (when promote/rollback)

5. Evaluation and quality gates
- primary metrics (for example: log-loss, brier, calibration error)
- backtest summary reference
- gate decision (`pass`/`fail`) and approver

6. Deployment evidence
- promotion/rollback command JSON payload
- `/ready` and smoke prediction validation references

## Lineage Template

Use this template for each release entry:

```yaml
release_id: "map-prediction-YYYYMMDD-<n>"
recorded_at_utc: "2026-03-13T00:00:00Z"
recorded_by: "<operator>"
change_type: "promote"
tickets:
  - "<issue-id>"
data_provenance:
  training_data_window_start_utc: "<timestamp>"
  training_data_window_end_utc: "<timestamp>"
  training_row_count: 0
  source_revision: "<git-sha-or-sql-rev>"
feature_provenance:
  feature_contract_hash: "<hash>"
  preprocessing_contract_hash: "<hash>"
  preprocessing_contract_version: "<version>"
  feature_change_notes: "<notes>"
models:
  team_pick_unordered_v2:
    registered_model: "cs_map_prediction_team_pick_unordered_v2"
    registry_version: "<version>"
    run_id: "<mlflow-run-id>"
    artifact_uri: "runs:/<run_id>/registry_models/team_pick_unordered_v2"
    prior_production_version: "<version>"
  team_pick_ordered_v2:
    registered_model: "cs_map_prediction_team_pick_ordered_v2"
    registry_version: "<version>"
    run_id: "<mlflow-run-id>"
    artifact_uri: "runs:/<run_id>/registry_models/team_pick_ordered_v2"
    prior_production_version: "<version>"
  leftover_v2:
    registered_model: "cs_map_prediction_leftover_v2"
    registry_version: "<version>"
    run_id: "<mlflow-run-id>"
    artifact_uri: "runs:/<run_id>/registry_models/leftover_v2"
    prior_production_version: "<version>"
quality:
  metrics:
    team_pick_unordered_v2_log_loss: 0.0
    team_pick_ordered_v2_log_loss: 0.0
    leftover_v2_log_loss: 0.0
  backtest_summary_path: "map_prediction_model/reports/backtest_summary.json"
  gate_decision: "pass"
  approved_by: "<approver>"
deployment_evidence:
  action_payload_path: "<path-to-json>"
  ready_check_reference: "<path-or-link>"
  smoke_prediction_reference: "<path-or-link>"
durability_evidence:
  mlflow_backup_id: "<YYYYMMDDTHHMMSSZ>"
  backend_dump_path: "backups/mlflow_backend_<backup_id>.dump"
  artifact_snapshot_prefix: "minio-backup/mlflow/<backup_id>/"
  restore_drill_reference: "map_prediction_model/reports/recovery_drills/drill_<backup_id>.md"
```

## Historical Record Guidance

1. Store lineage records in-repo under:
- `map_prediction_model/reports/lineage/`
- file naming: `lineage_YYYYMMDD_<release_id>.yaml`

2. Keep one record per promotion/rollback action.
3. Do not overwrite historical files; append new records.
4. Cross-link each lineage file from the related incident/release notes.
5. Retention policy default: keep lineage artifacts for the full model lifecycle unless compliance policy requires longer retention.

## MLflow Durability Linkage

Each promote/rollback lineage entry must reference the MLflow durability artifacts used for that release window:

1. The `mlflow_backup_id` for coordinated Postgres+MinIO snapshot.
2. The backend dump and artifact snapshot locations.
3. The latest restore drill evidence proving promotion/inference validation on restored state.

Operational retention policy for MLflow durability artifacts:

- backend dumps: 35 days
- artifact snapshots: 35 days
- restore drill evidence: 90 days minimum
