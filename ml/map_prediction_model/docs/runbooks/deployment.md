# Deployment Runbook (Map Prediction)

## Ownership

- Primary owner: `Tensorlord` (map prediction maintainer)
- Secondary owner: ML platform on-call (service owner for runtime operations)
- Escalation: data platform on-call (DB and infrastructure dependencies)

## Goal

Deploy new registry model versions to `Production` with auditable promotion metadata and post-deploy validation.

## Integration Contract (MLflow)

> **MLflow server.** Every command uses the remote MLflow server, whose URL exists only in the `MAP_MODEL_MLFLOW_TRACKING_URI` / `MAP_MODEL_MLFLOW_REGISTRY_URI` secrets; its backend store and artifact store are operator-managed and it proxies artifacts, so clients set no MinIO or S3 variables. No local MLflow server exists: the repository default `http://mlflow:5000` names no running server. Sections below that back up or restore a Postgres backend and an S3 artifact store apply to a server run that way.

Canonical endpoints for this project runtime:

| Component | Value | Variables / notes |
| --- | --- | --- |
| MLflow tracking + registry API | the remote server URL | Set both `MAP_MODEL_MLFLOW_TRACKING_URI` and `MAP_MODEL_MLFLOW_REGISTRY_URI` to the same endpoint. |
| MLflow backend store | operator-managed | Configured on MLflow server startup (`--backend-store-uri`), never by clients. |
| MLflow artifact store | proxied by the server (`--serve-artifacts`) | Clients set no artifact-store variable; `MLFLOW_S3_ENDPOINT_URL` and `AWS_*` only for a server that does not proxy artifacts. |

## MLflow Data Durability and Recovery

### Consistency Rule

To avoid backend/artifact skew, take backups in a short maintenance window:

1. Pause writes that create or mutate MLflow state:
- retraining registration jobs
- promotion/rollback commands
2. Record a single `backup_id` in UTC and use it for both backend and artifact snapshots.
3. Capture backend dump first, then artifact snapshot immediately after.

### Backup Schedule and Retention Policy

| Asset | Command pattern | Frequency (UTC) | Retention | Validation |
| --- | --- | --- | --- | --- |
| MLflow backend (Postgres) | `pg_dump --format=custom --file backups/mlflow_backend_<backup_id>.dump <backend-uri>` | Daily at `02:15` | 35 days | `pg_restore --list` succeeds |
| MLflow artifacts (`s3://mlflow`) | `mc mirror --overwrite minio/mlflow minio-backup/mlflow/<backup_id>/` | Daily at `02:20` | 35 days | `mc ls minio-backup/mlflow/<backup_id>/` has run folders |
| Restore drill evidence | runbook evidence JSON + command transcript | Weekly (Friday) | 90 days | promotion/inference probes pass on restored state |

Retention enforcement:

- Delete backend dumps older than 35 days.
- Delete artifact snapshot prefixes older than 35 days.
- Keep at least the latest 4 weekly restore drill records.

### Backup Commands (Reference)

```bash
export BACKUP_ID="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p backups

# 1) Backend snapshot
pg_dump --format=custom \
  --file "backups/mlflow_backend_${BACKUP_ID}.dump" \
  "postgresql://<user>:<secret>@localhost:5433/<db>"
pg_restore --list "backups/mlflow_backend_${BACKUP_ID}.dump" > /dev/null

# 2) Artifact snapshot (MinIO alias names are operator-managed)
mc mirror --overwrite \
  minio/mlflow \
  "minio-backup/mlflow/${BACKUP_ID}/"
mc ls "minio-backup/mlflow/${BACKUP_ID}/"
```

If any validation command fails, mark backup state as unusable and rerun backup with a new `BACKUP_ID`.

## Runtime Policy

- Production inference is registry-only by default:
  - `MAP_MODEL_INFERENCE_MODEL_SOURCE=registry`
  - `MAP_MODEL_REGISTRY_STAGE=Production`
  - `MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS=false`
- Local artifact fallback is break-glass only during controlled incident response.
- Active route policy:
  - `/predict/team-pick/unordered-v2`, `/predict/team-pick/ordered-v2`, and `/predict/leftover-v2` are the production pre-veto v2 endpoints
  - retired compatibility routes return typed `model_family_retired` errors during the compatibility window

## Preconditions

1. Release gate checks are green (`map_prediction_model/docs/release_gates.md`).
2. Target versions in MLflow registry have required tags:
   - `feature_contract_hash`
   - `preprocessing_contract_hash`
3. Runtime dependencies are installed in the deployment environment:
   - `mlflow`
   - `pyyaml`
4. Validate runtime dependencies:

```bash
python map_prediction_model/scripts/validate_runtime_dependencies.py \
  --requirements map_prediction_model/requirements.txt \
  --profile registry-runtime
```

This gate validates exact installed package versions against `requirements.txt`, not only import presence. A deployment
or desktop smoke environment with package drift must be rebuilt from the standard requirements file before loading v2
registry models.

Before v2 candidates are manually promoted, desktop/service smoke can use Staging version pins for the reviewed release
candidates: `team_pick_unordered_v2=4`, `team_pick_ordered_v2=2`, and `leftover_v2=3`. Remove those pins after Production
promotion so the service resolves Production registry references normally.

Registry-backed active v2 inference uses the resolved MLflow model-version run as the source of report metadata when no
local generated `training_report.json` is configured. The run must contain `reports/training_report.json`; otherwise the
service fails with a `model_registry_unavailable` error naming the missing MLflow artifact.
5. Runtime endpoint env contract is exported:
   - `MAP_MODEL_MLFLOW_TRACKING_URI`
   - `MAP_MODEL_MLFLOW_REGISTRY_URI`
   - `MLFLOW_S3_ENDPOINT_URL` and `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`: only for a server that does not proxy artifacts (not needed when the server uses `--serve-artifacts`, see the endpoint table above)
   - `MAP_MODEL_MLFLOW_CONFIG_PATH` (optional override; defaults to in-repo config path)

## Procedure

1. Verify branch/release context and operator identity:

```bash
git rev-parse --abbrev-ref HEAD
git rev-parse HEAD
```

2. Run promotion dry-run:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "release gate passed"
```

3. Validate dry-run JSON output:
- `status=ok`
- expected targets present in `actions`
- expected source/target stages

4. Execute promotion:

```bash
python map_prediction_model/scripts/promote_v2_model.py promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "release gate passed"
```

5. Validate service after promotion:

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
```

6. Attach evidence to release record:
- promotion command output JSON
- `/ready` response
- smoke prediction response
- at least one active v2 smoke response

## Connectivity Preflight Gate

Run before promotion:

```bash
curl "$MAP_MODEL_MLFLOW_TRACKING_URI/health"
python -c "import sys; sys.path.insert(0, 'map_prediction_model'); import mlflow; from mlflow_utils import load_mlflow_tracking_config; cfg = load_mlflow_tracking_config('map_prediction_model/config/mlflow.yaml'); mlflow.set_tracking_uri(cfg.tracking_uri); mlflow.set_registry_uri(cfg.registry_uri); client = mlflow.tracking.MlflowClient(tracking_uri=cfg.tracking_uri, registry_uri=cfg.registry_uri); print(client.search_experiments(max_results=1))"
python map_prediction_model/scripts/promote_v2_model.py --dry-run promote --target leftover_v2 --candidate-version 3 --previous-version 2 --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json --approver-note "connectivity preflight"
```

Interpretation:

1. `curl` health checks must return `200`.
2. Training-path probe must return at least one successful MLflow API call.
3. Promotion dry-run may fail with `RESOURCE_DOES_NOT_EXIST` when no staged model versions exist yet; that still confirms endpoint reachability.

## Registry Unavailable Behavior

- `/ready` returns `503` with `errors[].code=model_registry_unavailable` when registry resolution fails.
- `/predict/team-pick/unordered-v2`, `/predict/team-pick/ordered-v2`, and `/predict/leftover-v2` use the same `model_registry_unavailable` error contract when registry loading fails.
- `/ready` returns `503` with `errors[].code=stale_model_report_deployment` when active v2 model candidate-map domain does not match `training_report` active map pool.
- If break-glass fallback is intentionally enabled (`MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS=true`), record the incident reason and rollback deadline.

## Rollback Trigger

If post-deploy checks fail or regression alerts fire, switch to the rollback runbook:
- `map_prediction_model/docs/runbooks/rollback.md`
- During recovery from restored MLflow state, run `Post-Restore State Validation` in rollback runbook before re-enabling write operations.

## Dry-Run Walkthrough Record

Date: `2026-03-13`  
Operator: `agent-2 session`  
Environment: `C:\path\to\cs-platform\ml_agent2` (local validation)

Command executed:

```bash
python map_prediction_model/scripts/promote_v2_model.py --dry-run promote \
  --target leftover_v2 \
  --candidate-version 3 \
  --previous-version 2 \
  --release-bundle map_prediction_model/reports/v2_release_bundles/leftover_v2/report_bundle.json \
  --approver-note "runbook validation"
```

Observed output (summary):
- `error.code=promotion_failed`
- message: `MLflow is required for registry operations. Install mlflow and retry.`

Findings:
1. Dry-run command path and CLI contract are valid.
2. Deployment environment must include `mlflow` and `pyyaml` before any registry operation.
3. Use the dependency gate command (`validate_runtime_dependencies.py`) in deployment checklist.

## Endpoint Validation Record

Date: `2026-03-13`
Environment: `C:\path\to\cs-platform\ml_agent1`
Runtime profile: host process -> dockerized MLflow/MinIO/Postgres endpoints

Observed checks:

1. `curl http://localhost:5200/health` -> `200`
2. `curl http://localhost:9000/minio/health/live` -> `200`
3. `Test-NetConnection localhost:5433` -> `TcpTestSucceeded=True`
4. Training-path MLflow probe -> `training_path_ok tracking=http://localhost:5200 registry=http://localhost:5200`
5. Promotion/inference registry probes reached MLflow endpoint and failed on `RESOURCE_DOES_NOT_EXIST` for missing registered model names, not on connection errors.
