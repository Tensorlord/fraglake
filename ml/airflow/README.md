# Map Prediction Retraining — Airflow DAG

> The Celery-based compose stack this guide wires the DAG into has been removed. The current Airflow layout
> ([deployment](../../docs/deployment.md)) loads `pipeline/dags` only, so treat the mount and worker steps below as a
> description of the earlier setup and adapt them to your own Airflow installation.

This directory holds the Airflow DAG that **replaces** the retired GitHub Actions
workflow `.github/workflows/map_prediction_retraining.yml`. The DAG runs the
weekly + on-demand v2 retraining on the **existing** Airflow instance that lives
in the separate `CS_data_pipeline` repo (apache/airflow 3.0.2, CeleryExecutor,
docker-compose).

- DAG file: `airflow/dags/map_prediction_retraining_dag.py`
- `dag_id`: `map_prediction_retraining`
- Schedule: `0 8 * * 1` (Mondays 08:00 UTC)
- `catchup=False`, `max_active_runs=1`, per-task `execution_timeout=3h`, 1 retry

The DAG is **authored and version-controlled here in CS_ML** (it wraps CS_ML's
`map_prediction_model/scripts/retrain_job.py`) and is surfaced to Airflow via a
docker-compose volume mount — mirroring CS_data_pipeline's existing cross-repo
`dags-supply` mount pattern. Nothing in `CS_data_pipeline` is edited by CS_ML;
the compose change below is an **operator step**.

---

## Architecture

The retrain's pinned scientific stack (`numpy==2.4.4`, `scikit-learn==1.5.2`,
`mlflow==3.10.1`, `xgboost`, `catboost`) would collide with Airflow 3.0.2's own
environment, so it **must not** run in the Airflow worker python. Instead:

| Task | Runtime | Purpose |
|------|---------|---------|
| `validate_deps` | DockerOperator (`cs-map-prediction:latest`) | `validate_runtime_dependencies.py --profile registry-runtime` |
| `retrain` | DockerOperator | `retrain_job.py` with the 7 templated params; logs MLflow runs, registers new Staging versions, writes report bundles |
| `parse_handoff` | `@task` (worker python) | Reads each target's `report_bundle.json` off the mounted reports dir; extracts `promote_command_allowed` / `action` / `gate_decision`; pushes XCom |
| `promote_gate` | `@task.short_circuit` (worker) | Double gate: `confirm_promote` **AND** a single promotable target |
| `promote` | DockerOperator | `promote_v2_model.py promote ...` — only runs if the gate is open |
| `publish_reports` | `@task` (`TriggerRule.ALL_DONE`) | Best-effort mirror of reports to the OVH lake bucket |

The retrain container joins the shared `esports_default` docker network and
reaches services by **in-network service names** (NOT localhost):
`esports-postgres-1:5432`. MLflow is the remote server named by the `map_model_mlflow_*`
Variables below; set them, because their default `http://mlflow:5000` names no running server (the
local compose `mlflow` service was removed). Clients need no artifact-store settings
(the server proxies artifacts, as for the GitHub workflow).
`publish_reports` writes to the OVH lake bucket through `cs_platform_common.lake_access`
(worker environment `OVH_S3_*`, see `docs/development.md#configuration-and-secrets`)

Inside the image the project lives at `/app` (the Dockerfile does
`COPY map_prediction_model/ /app/`), so container paths are `/app/scripts/...`,
`/app/config/...`, `/app/reports/...`.

**Promotion stays manual and double-gated.** Scheduled runs leave
`confirm_promote=false`, so they register Staging challengers and produce
go/no-go bundles but never promote to Production.

---

## 1. Build the retrain image

The DAG runs `cs-map-prediction:latest`. Build it from the **monorepo root**
(the Dockerfile validates registry deps at build time):

```bash
docker build -f ml/map_prediction_model/Dockerfile -t cs-map-prediction:latest .
```

> **Image freshness:** the DAG always runs `:latest`. A stale image means stale
> code. Rebuild whenever `map_prediction_model/` changes (or wire a CI/rebuild
> step). This is a documented operational requirement.

The image must be visible to the **same docker daemon** the Airflow workers talk
to via the mounted socket (`/var/run/docker.sock`). On this WSL2 host that is the
single shared daemon, so a host `docker build` is sufficient.

---

## 2. Mount the DAG into the CS_data_pipeline Airflow (operator step)

CS_data_pipeline's compose surfaces DAG bundles through
`AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST` plus volume mounts. Adding a new
bundle requires **two** edits (the volume + a bundle entry), applied to the
`x-airflow-common` block (it is inherited by scheduler, dag-processor, workers,
apiserver, triggerer). Because the workers list their volumes **explicitly**
(they do not inherit `x-airflow-common.volumes`), the volume must also be added
to `airflow-worker` and `airflow-worker-upload`.

### 2a. Add the volume (read-only) to `x-airflow-common.volumes`

```yaml
  volumes:
    - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
    # ... existing mounts ...
    # CS_ML retraining DAG (authored in the CS_ML repo, mounted read-only):
    - ../CS_ML/airflow/dags:/opt/airflow/dags-csml:ro
    # CS_ML reports dir, writable, so worker @task parse_handoff/publish_reports
    # can read the bundles the retrain container wrote into the same host dir:
    - ../CS_ML/map_prediction_model/reports:/opt/airflow/csml-reports
```

> Adjust `../CS_ML` if the repos are not siblings. On this host the CS_ML repo is
> `C:\path\to\cs-platform\ml` (sibling of `C:\path\to\cs-platform\pipeline`).

### 2b. Add the same two mounts to `airflow-worker` and `airflow-worker-upload`

Those two services re-declare `volumes:` explicitly. Append the identical two
lines (`dags-csml:ro` and `csml-reports`) to each service's `volumes:` list, or
the worker that runs `parse_handoff` / `publish_reports` will not see the reports.

### 2c. Register the new DAG bundle

Extend `AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST` (in `x-airflow-common.environment`)
with a third bundle pointing at the mount:

```yaml
    AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: >-
      [{"name":"cs-dags","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/opt/airflow/dags"}},
      {"name":"supply-dags","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/opt/supply"}},
      {"name":"csml-dags","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/opt/airflow/dags-csml"}}]
```

> `.airflowignore` note: the bundle path is a dedicated directory containing only
> this DAG, so no `.airflowignore` filtering is required. If you instead mount
> CS_ML's `airflow/dags` into a shared folder, add an `.airflowignore` so only
> `map_prediction_retraining_dag.py` is parsed.

### 2d. Set the compose-environment knobs the DAG reads (no Airflow Variables)

Three infra knobs are read from the **process environment** (`os.environ`), NOT
from Airflow Variables. Two of them (`MAP_RETRAIN_DOCKER_NETWORK`,
`MAP_RETRAIN_REPORTS_HOST_PATH`) are resolved at **DAG parse time** in the
**dag-processor** process, so they must be set in `x-airflow-common.environment`
(inherited by dag-processor AND workers) — setting them only on the worker, or as
Airflow Variables, is silently ignored and the DAG falls back to the defaults
below (correct only on this host):

```yaml
    # Parse-time (dag-processor) + worker; NOT Airflow Variables:
    MAP_RETRAIN_DOCKER_NETWORK: esports_default
    MAP_RETRAIN_REPORTS_HOST_PATH: C:/path/to/cs-platform/ml/map_prediction_model/reports
    # Worker @task (parse_handoff / publish_reports) read path, matching the 2a mount:
    MAP_RETRAIN_WORKER_REPORTS_DIR: /opt/airflow/csml-reports
```

- `MAP_RETRAIN_DOCKER_NETWORK` — docker network the retrain container joins
  (default `esports_default`).
- `MAP_RETRAIN_REPORTS_HOST_PATH` — the **host** path the docker daemon binds as
  the reports volume into the retrain container. The daemon (Docker Desktop on
  Windows) resolves **Windows** paths, NOT `/mnt/...`. **Required, no default**: the DAG
  fails to parse when it is unset. Must point at the same host
  dir the worker mounts at `/opt/airflow/csml-reports` (§2a).
- `MAP_RETRAIN_WORKER_REPORTS_DIR` — the in-worker reports dir the `parse_handoff`
  / `publish_reports` `@task`s read (default `/opt/airflow/csml-reports`, matching
  the 2a mount). If you mount elsewhere, change this to match.

### 2e. Restart Airflow

```bash
# from the CS_data_pipeline repo root
docker compose up -d --no-deps airflow-scheduler airflow-dag-processor airflow-worker airflow-worker-upload airflow-apiserver
```

Confirm parse: the DAG `map_prediction_retraining` appears in the UI / `airflow dags list`
with no import errors (check the dag-processor logs).

---

## 3. Airflow Variables and Connections (operator step — names only, no secrets)

Set these in the Airflow UI (Admin -> Variables / Connections) or via the CLI.
**No secret values are committed in CS_ML.** Defaults shown are the safe
in-network non-secret defaults the DAG falls back to.

The DAG's configuration is split across **three** mechanisms — do not confuse them:

- **(a) Airflow Variables** — secrets + the MLflow/DB endpoints, rendered at
  task runtime via Jinja `{{ var.value.* }}` (mask-eligible). These are the rows in the
  **Variables** table below. The report mirror reads no Variable: its bucket is `OVH_S3_BUCKET`
  and its key prefix is the DAG constant `REPORT_MIRROR_PREFIX`.
- **(b) compose `environment`** — `MAP_RETRAIN_DOCKER_NETWORK`,
  `MAP_RETRAIN_REPORTS_HOST_PATH` (read at parse time by the dag-processor) and
  `MAP_RETRAIN_WORKER_REPORTS_DIR` (read by the worker `@task`s). These are
  process env vars, **NOT** Airflow Variables — see §2d. No DB query is involved.
- **(c) Connections** — none. The DockerOperators talk
  to the local daemon via `docker_url=unix://var/run/docker.sock` (the mounted
  socket), **not** via a `docker_conn_id` — providers-docker treats a docker
  connection as a *registry login*, so `docker_default` (no username) would fail
  with "No Docker Registry username provided".

### Connections

None. `publish_reports` uses no Airflow connection (the former `minio_s3` connection and the
`map_retrain_minio_bucket` / `map_retrain_minio_prefix` / `map_retrain_minio_conn_id` Variables are
gone; leftover values in the Airflow metadata DB are ignored and can be deleted).

> The DockerOperators do **not** use a `docker_conn_id`; they set `docker_url`
> (default `unix://var/run/docker.sock`, overridable via the `MAP_RETRAIN_DOCKER_URL`
> env). The worker mounts `/var/run/docker.sock`, and the image is local, so no
> registry login is needed.

### Variables

| Variable | Meaning | Default (non-secret) |
|----------|---------|----------------------|
| `map_model_train_db_url` | **SECRET** — training Postgres SQLAlchemy URL, in-network host. e.g. `postgresql+psycopg2://cs_platform_owner:***@esports-postgres-1:5432/cs_platform` | (must set) |
| `map_model_train_db_role` | DB role for the retrain | `map_model_train_rw` |
| `map_model_mlflow_tracking_uri` | MLflow tracking URI of the remote server | `http://mlflow:5000` (names no running server: must set) |
| `map_model_mlflow_registry_uri` | MLflow registry URI of the remote server | `http://mlflow:5000` (names no running server: must set) |

CLI example (run inside an airflow container, secrets redacted):

```bash
airflow variables set map_model_train_db_url 'postgresql+psycopg2://cs_platform_owner:REDACTED@esports-postgres-1:5432/cs_platform'
airflow variables set map_model_mlflow_tracking_uri 'https://<remote-mlflow-host>'
airflow variables set map_model_mlflow_registry_uri 'https://<remote-mlflow-host>'
```

> The docker network and reports host path are **compose env vars**, not Variables
> (`MAP_RETRAIN_DOCKER_NETWORK` / `MAP_RETRAIN_REPORTS_HOST_PATH`, set in
> `x-airflow-common.environment`; see §2d). Do not set them with
> `airflow variables set` — the DAG does not read them as Variables.

> **Network reachability:** confirm `esports-postgres-1` is up and on `esports_default`
> and that the remote MLflow server in `map_model_mlflow_tracking_uri` is reachable from
> the retrain container before triggering, e.g. `docker network inspect esports_default`.

---

## 4. Trigger & params guide

Trigger from the Airflow UI ("Trigger DAG w/ config") or CLI. Params mirror the
7 old GH `workflow_dispatch` inputs plus a new `confirm_promote`:

| Param | Type | Default | Notes |
|-------|------|---------|-------|
| `target` | enum | `all_v2` | `all_v2` or one of `team_pick_unordered_v2` / `team_pick_ordered_v2` / `leftover_v2` |
| `trigger_reason` | enum | `scheduled` | `scheduled` / `backfill` / `map_pool_change` / `incident` |
| `backfill_window_start_utc` | str | `""` | UTC ISO-8601; if set, end is required |
| `backfill_window_end_utc` | str | `""` | UTC ISO-8601; if set, start is required |
| `map_pool_change_id` | str | `""` | for `trigger_reason=map_pool_change` |
| `incident_id` | str | `""` | for `trigger_reason=incident` |
| `operator_note` | str | `""` | recorded in run metadata / MLflow tags |
| `confirm_promote` | bool | `false` | **second promotion gate** (see below) |

### Promotion behavior (double-gated, never automatic)

The `promote` task runs **only** when **all** of:

1. `confirm_promote == true`, **and**
2. `target` is a single v2 target (not `all_v2` — `promote_v2_model.py` promotes
   one target at a time), **and**
3. that target's `report_bundle.json` reports `promote_command_allowed == true`
   (i.e. `gate_decision=go` and the candidate version differs from the current
   production/rollback version).

Otherwise `promote_gate` short-circuits and `promote` is skipped. A production
baseline now exists (v6/v4/v5 are in Production), so the gate stays closed unless
the challenger **beats the current Production baseline** (`gate_decision=go` and a
differing candidate version) **and** `confirm_promote=true`. The gate logic itself
is unchanged — promotion is never automatic.

To actually promote a passing challenger: rerun the DAG with a single `target`
and `confirm_promote=true` (a deliberate manual act).

---

## 5. End-to-end verification (operator, after the mount + Variables are applied)

> These steps require the compose mount + Variables + a scheduler restart, which
> are operator actions, so they are **VERIFY-PENDING** until applied.

1. Build the image (Section 1).
2. Apply the compose mount + bundle entry + worker mounts (Section 2) and set
   Variables/Connections (Section 3).
3. Restart scheduler / dag-processor / workers; confirm
   `airflow dags list | grep map_prediction_retraining` and no import errors in
   the dag-processor logs.
4. Dry-ish manual run: `target=leftover_v2` (fastest), `confirm_promote=false`.
   Expect: `validate_deps` + `retrain` succeed (container reaches MLflow/DB
   by service name), a new Staging version registers, `report_bundle.json` is
   produced, `parse_handoff` logs `promote_command_allowed`, `promote_gate`
   short-circuits (no confirm), `promote` skips, `publish_reports` mirrors to the OVH lake bucket
   (needs the worker `OVH_S3_*` environment).
   - **First Jinja render:** the container env values are runtime templates
     `{{ var.value.get('name', 'default') }}` — they are NOT exercised by the
     DagBag parse, so this run is their **first real render**. Watch the `retrain`
     task's resolved env first; if `var.value.get` errors, that's the accessor
     (the Variable-with-default getter) to check.
5. Confirm the weekly trigger is wired (`0 8 * * 1`, `catchup=False`).
6. Confirm the GH workflow no longer runs on schedule (the `schedule:` trigger is
   removed; it is `workflow_dispatch`-only break-glass).

### Reachability pre-check (bounded, optional)

```bash
docker run --rm --network esports_default cs-map-prediction:latest \
  python -c "import urllib.request; print(urllib.request.urlopen('<map_model_mlflow_tracking_uri>/health', timeout=5).status)"
```
