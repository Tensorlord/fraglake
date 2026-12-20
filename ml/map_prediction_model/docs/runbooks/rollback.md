# Rollback Runbook (Map Prediction)

## Ownership

- Primary owner: ML platform on-call
- Approver: `Tensorlord` (map prediction maintainer) or delegated release owner

## Goal

Revert `Production` registry model versions to the last known good versions with complete audit traceability.

## Rollback Criteria

- post-deploy readiness regression
- sustained `SEV-1`/`SEV-2` model-quality alerts
- confirmed contract/version mismatch causing inference failure
- readiness or inference errors with:
  - `stale_model_report_deployment`
  - `inactive_candidate_map_detected`

## Preconditions

1. Incident ticket exists with rollback reason.
2. Operator identity is recorded (`--actor` if available).
3. Dry-run output is reviewed before mutating registry.

## Procedure

Rollback commands are v2-only. Use the same procedure for exactly one active target:

- `team_pick_unordered_v2`
- `team_pick_ordered_v2`
- `leftover_v2`

1. Run rollback dry-run:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run rollback \
  --target leftover_v2 \
  --current-version 3 \
  --restore-version 2 \
  --approver-note "incident mitigation"
```

2. Review dry-run JSON:
- selected `restore_version` per target is expected
- `current_production_version` captured for audit trail

3. Execute rollback:

```bash
python map_prediction_model/scripts/promote_v2_model.py rollback \
  --target leftover_v2 \
  --current-version 3 \
  --restore-version 2 \
  --approver-note "incident mitigation"
```

4. Verify production health:

```bash
curl http://localhost:8080/ready
curl -X POST http://localhost:8080/predict/team-pick/unordered-v2 \
  -H "content-type: application/json" \
  -d '{
    "match_datetime": "2026-03-01 18:00:00",
    "best_of": 3,
    "match_format": "Online",
    "team_x_hltv_id": 6665,
    "team_y_hltv_id": 4608
  }'
curl -X POST http://localhost:8080/predict/team-pick/ordered-v2 \
  -H "content-type: application/json" \
  -d '{
    "match_datetime": "2026-03-01 18:00:00",
    "best_of": 3,
    "match_format": "Online",
    "team_x_hltv_id": 6665,
    "team_y_hltv_id": 4608,
    "starting_team": "team_x"
  }'
curl -X POST http://localhost:8080/predict/leftover-v2 \
  -H "content-type: application/json" \
  -d '{
    "match_datetime": "2026-03-01 18:00:00",
    "best_of": 3,
    "match_format": "Online",
    "team_x_hltv_id": 6665,
    "team_y_hltv_id": 4608
  }'
```

5. Confirm rollback tags on restored model version:
- `last_transition_action=rollback_v2`
- `rolled_back_at_utc`
- `rolled_back_by`
- `rollback_reason`
- `rollback_from_version`

6. Update incident record and communicate recovery status.

## If Rollback Fails

1. Capture failure payload (`error.code`, `error.message`).
2. Escalate to release owner and data platform on-call.
3. Switch inference to artifact fallback only if approved by incident commander.
4. Keep incident open until readiness and prediction smoke checks pass.

## Restore Drill (Backend + Artifacts)

Objective: prove MLflow can be recovered from coordinated Postgres + MinIO backups and can serve promotion/inference workflows.

### Inputs

- `BACKUP_ID` (same timestamped ID for backend dump and artifact snapshot)
- backend dump: `backups/mlflow_backend_<BACKUP_ID>.dump`
- artifact snapshot: `minio-backup/mlflow/<BACKUP_ID>/`

### Procedure (Reproducible)

1. Stop MLflow writes for drill scope:
- no retraining registration jobs
- no promotion/rollback operations

2. Restore backend into drill database:

```bash
dropdb --if-exists mlflow_restore_drill
createdb mlflow_restore_drill
pg_restore --clean --if-exists \
  --dbname "postgresql://<user>:<secret>@localhost:5433/mlflow_restore_drill" \
  "backups/mlflow_backend_<BACKUP_ID>.dump"
```

3. Restore artifacts into drill prefix/bucket:

```bash
mc mirror --overwrite \
  "minio-backup/mlflow/<BACKUP_ID>/" \
  "minio-drill/mlflow/"
```

4. Start temporary MLflow server pointed at restored state:
- backend store URI: `postgresql://<user>:<secret>@localhost:5433/mlflow_restore_drill`
- artifact root: restored MinIO drill namespace

5. Run `Post-Restore State Validation` before ending drill.

6. Record drill evidence:
- command transcript
- `BACKUP_ID`
- validation outputs
- operator and timestamp

### Post-Restore State Validation

Use restored MLflow endpoint values for all commands below.

1. Endpoint and metadata reachability:

```bash
curl "$MAP_MODEL_MLFLOW_TRACKING_URI/health"
python -c "import sys; sys.path.insert(0, 'map_prediction_model'); import mlflow; from mlflow_utils import load_mlflow_tracking_config; cfg = load_mlflow_tracking_config('map_prediction_model/config/mlflow.yaml'); mlflow.set_tracking_uri(cfg.tracking_uri); mlflow.set_registry_uri(cfg.registry_uri); client = mlflow.tracking.MlflowClient(tracking_uri=cfg.tracking_uri, registry_uri=cfg.registry_uri); print(client.search_experiments(max_results=5))"
```

2. Promotion-path validation on restored registry:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "restore drill validation"
```

3. Inference-path validation on restored registry:

```bash
curl http://localhost:8080/ready
python -c "import sys; from types import SimpleNamespace; sys.path.insert(0, 'map_prediction_model'); import predict_match_maps as pmm; args = SimpleNamespace(inference_mode='leftover_v2', mlflow_config='map_prediction_model/config/mlflow.yaml', registry_stage='Production', registry_version_leftover_v2=None, registry_alias_leftover_v2=None); print(pmm.check_registry_readiness(args))"
```

Validation is successful when commands reach restored MLflow state and fail only on expected model-state gaps (for example `RESOURCE_DOES_NOT_EXIST`), not on connectivity/auth errors.

Scope guard:

- the v2 family is the active production rollback validation scope
- do not document or expect prefix-conditioned or partial-veto inference behavior as part of this rollback procedure
