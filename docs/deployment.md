# Deployment

This page describes how the platform is run and what you need to run your own instance. It is deliberately
generic: host names, addresses and accounts are not part of the repository. The executable reference is the code of
`platform_release/` (delivery) and `lake_runs/` (batch runs) together with the host configuration (`deploy/hosts/home_server.example.json` holds placeholder values: copy it and
set your own).

The compose file of the Airflow stack is **not** part of the public repository; see
[the Airflow stack](#the-airflow-stack) for what yours has to provide.

## Shape of the deployment

The platform is built to run on **small, cost-conscious infrastructure**: one Linux server with Docker, a Postgres
17 server and an S3-compatible object store. There is no Kubernetes, no message broker and no managed warehouse;
compute is Docker containers, and the lake is Delta tables in a bucket.

```mermaid
flowchart TB
  WS["Workstation<br/>platform_release deliver"] -->|git archive over SSH| REL
  subgraph Host["Linux host (Docker)"]
    REL["Release tree of one commit<br/>+ images tagged with it"]
    AF["Airflow 3, LocalExecutor<br/>(apiserver, scheduler,<br/>dag-processor, triggerer)"]
    RUN["Lake run containers<br/>silver / gold / replay"]
    AG["Agent API (DuckDB profile)"]
    REL --> AF
    AF -->|lake_runs| RUN
  end
  PG[("Postgres 17<br/>Airflow metadata +<br/>platform database")]
  AF --- PG
  RUN --- PG
  OS[("S3-compatible object storage<br/>bronze / silver / gold Delta tables")]
  RUN <--> OS
  AF --> OS
  AG --> OS
  EXT["LLM provider"] -.-> AG
```

| Piece | Runs as | Notes |
|---|---|---|
| Orchestration | Airflow 3.0.2, LocalExecutor | Tasks run inside the scheduler; there are no worker or broker containers. The image ([`pipeline/docker/Dockerfile.airflow`](../pipeline/docker/Dockerfile.airflow)) holds only the pinned dependencies; DAGs and packages are mounted from the delivered release. DAGs are created paused and enabled explicitly. |
| Delivery | `python -m platform_release` | Run on the workstation: sends a commit over SSH, builds the silver, gold and Airflow images tagged with it, switches the `current` link and recreates the stack. |
| Silver and gold builds | One container per run | Rebuilt by date window (DuckDB, dbt-duckdb) by [`lake_runs`](#the-batch-supervisor), which starts detached, resumable runs with a status file. Up to `max_concurrent_runs` runs of one kind work at once, never two that write the same dates. |
| Demo parsing | Go binary run by the demo-processing DAG | The parser release workflow builds the binary and an image ([ci-cd.md](ci-cd.md)). Installing it on the host is not yet a release step (see [demo ingestion](#demo-ingestion-on-the-host)). |
| Databases | Postgres 17 | The Airflow metadata database and the platform database (HLTV metadata, identity, ratings). The server itself is provisioned outside the repository. |
| Lake | S3-compatible bucket, HTTPS only | Bronze, silver and gold Delta tables under fixed prefixes in one bucket. See [data-lakehouse](components/data-lakehouse.md). |
| Model tracking | MLflow | No server is defined in the repository; point the ML clients at your own. |
| Agent | One container, read-only root filesystem, non-root user | Reads gold tables straight from the lake through DuckDB (`httpfs` + `delta` extensions). A Trino profile is kept as a rollback. Needs an API key and an LLM provider. See [analytics agent](components/analytics-agent.md). |
| Dashboards | None deployed. The Evidence app is retired; Rill is the planned replacement and is not in the repository yet | The SQL serving views under `dashboards/sql/` are still loaded by the agent; see [`dashboards/`](../dashboards/README.md). |

## Scheduled and triggered work

The DAGs under [`pipeline/dags`](../pipeline/dags):

- **Lake chain.** `cs2_silver_duckdb` runs daily at 03:00 UTC, selects the dates that need building and builds them
  window by window, silver and then gold_v2 of each window in one `silver-gold` run. When it has written them live it
  emits the silver and gold_v2 Airflow Assets; the gold_v2 one triggers the two Delta maintenance DAGs.
  `cs2_gold_v2_pipeline` has no schedule: it is for gold-only runs, by hand or after a change of the gold code.
- **Demo processing** is event-driven: the processing DAG is triggered per batch by an external acquisition step
  (not part of the public repository).
- **Match winner** DAGs (daily and monthly) run the jobs with code from `ml/`, which a release holds, but the
  Airflow image holds none of their requirements. They run only where you provide a separate environment and name it
  in the Airflow Variables `match_winner_python` and `match_winner_ml_dir`
  ([`tasks/match_winner_tasks.py`](../pipeline/dags/tasks/match_winner_tasks.py)); otherwise run the jobs by hand
  ([machine learning](components/machine-learning.md)).
- **Manual** backfills and audits (split-demo reprocessing, bronze backfills).

The weekly map-prediction retraining DAG lives in `ml/airflow/dags` and is not part of this DAG folder. See
[ingestion](components/ingestion.md) for the ingestion side.

## The batch supervisor

`lake_runs` is how silver and gold are built against the real lake, by hand and from Airflow alike:

```bash
# on the host, from <base_dir>/current
python3 -m lake_runs --config <host-config.json> start silver --scratch NAME --window FROM:TO
python3 -m lake_runs --config <host-config.json> status
```

A run is pinned to the delivered commit's image, gets its memory cap and DuckDB limits from the host configuration,
reads its secrets from files mounted into the container, and writes its status and logs to the host. A `select` run
(which dates silver has to build) gets the lake and identity database secrets: with
`identity_resolution.defer_unresolved_matches` on it also selects the dates of
[matches released from deferral](../silver/README.md#deferred-matches). A `silver-gold`
run builds silver and then gold of each window in one container, and gold reads the silver window from a copy on
the host's disk that the silver step wrote; the container is the gold image, which carries the silver libraries
too. Writing a live
prefix has to be typed out (`--write-live`, and `--write-live-gold` for the gold of a `silver-gold` run); otherwise
the run writes under a scratch prefix. Procedure:
[windowed rebuild runbook](../silver/RUNBOOK_windowed_silver_gold_rebuild.md).

## Delivering a commit

```bash
python -m platform_release --config <host-config.json> deliver \
  --ssh-profile ssh-profile.json --commit origin/main [--prepare NAME=PATH ...] [--dry-run] [--force]
```

`ssh-profile.json` is a local file with an `ssh_arguments` list. The delivery sends `git archive` of the commit (the
host needs no access to your Git remote), builds the images, checks that no Airflow task or lake run is active,
switches `current`, writes the non-secret `airflow-host.env`, runs `docker compose up` for the Airflow stack and
prunes old releases. A failure before the switch leaves the old release running. `--dry-run` prints the remote
commands without sending anything; `--force` switches over active work. The commit needs the compose file of
[the Airflow stack](#the-airflow-stack), which this repository does not hold: a delivery without it is refused before
anything is sent.

### Prepare scripts

A release may need something on the host that is neither in an image nor in the sent files, such as a virtual
environment or a binary for a host service. `--prepare NAME=PATH` (repeatable) names a shell script that creates it:

```bash
python -m platform_release --config <host-config.json> deliver \
  --ssh-profile ssh-profile.json --commit origin/main \
  --layer extra=extra.tar --prepare runtime=extra/scripts/prepare_runtime.sh
```

- `PATH` is relative to the release directory and names a file of the delivered commit or of a layer; `NAME` is
  lower-case letters, digits, `_` and `-`, and labels the step (`step:NAME` in the `--dry-run` listing, which shows
  the exact remote command). A path that leaves the release, or a file the release will not hold, is refused before
  anything is sent.
- The scripts run over ssh as the delivering user, after the image builds and the registered release steps and before
  the active-work check and the switch, in the order given. `sh` runs them, so they need no executable bit; keep them
  POSIX shell with LF line endings. They get no standard input.
- Their environment has `RELEASE_DIR` (the new release), `BASE_DIR` (the host's base directory) and `AIRFLOW_IMAGE`
  (the Airflow image built for this release), besides what the ssh session has.
- A script that exits non-zero ends the delivery: `current` and the running stack stay as they were, and later scripts
  do not run.
- A script must be safe to run again. Delivering the same sources again reuses the release directory, with whatever
  an earlier run left in it (also a failed one), and that release may be the current one, in use.
- What a script writes into the release must be removable by the delivering user, or pruning that release fails.
- `activate` runs no script: it expects the release to hold what its delivery prepared. A release whose script failed
  stays on the host with its images built, so do not activate it; deliver it again.

## Resource discipline

Because several heavy jobs share one host, limits are explicit rather than assumed:

- **Bounded lake runs.** `lake_runs` holds a start lock per host and admits up to `max_concurrent_runs` runs at
  once (host configuration, 1 to 8), only of one kind, and never two that write the same prefix for a shared date.
  Each run takes the memory cap of its kind, so size the limit to the host's memory. In Airflow the lake DAG tasks
  share the pool `lake_runs`, which has `max_concurrent_runs` slots, and retry a refused start. The silver DAG runs
  one task per window, each taking one slot, so that many windows are built at once; every other lake task takes all
  slots and runs alone. The DAG files read the number when they are parsed, the pool gets it from the delivery: after
  changing it in the host configuration, deliver or activate a release at once. Until then the pool keeps the old
  number, so a lower value would let a task that must run alone start beside a window, and a higher one would keep
  it waiting.
- **Bounded memory.** DuckDB threads and `memory_limit` and the container memory cap per run kind, the memory limit
  of each Airflow service and the Airflow parallelism are all set in `deploy/hosts/<host>.json`.
- **Spill on a data disk.** Each run gets its own work directory, emptied when it ends.
- Free disk should be watched on the host, since image builds and DuckDB spill are the main consumers.
- Log retention for the agent is size-based (rotating container logs).

## The Airflow stack

`platform_release` runs `docker compose` on the compose file of the delivered release (`COMPOSE_FILE` in
`platform_release/stack_definition.py` is the default; `--stack-file` selects another file inside the release). The
repository holds no compose file for the stack, so add your own to your copy of the repository (it
has to be committed, because the delivery sends a commit). A delivery whose commit and layers lack a file of its stack
is refused before anything is sent. The code relies on the compose file for the following:

- Compose project `cs-platform-airflow` with a scheduler service named `airflow-scheduler` (the delivery's
  active-work check looks for both).
- LocalExecutor, the image `${AIRFLOW_IMAGE}`, and the other variables of
  [`platform_release/airflow_host_env.py`](../platform_release/airflow_host_env.py).
- The release mounted at the same path as on the host, its `pipeline/dags` as the DAG folder, and `pipeline/`, the
  release root and `common/src` on `PYTHONPATH`.
- For the scheduler: the Docker socket, the `docker` group, and `<base_dir>/lake-runs` and `<base_dir>/secrets` at
  their host paths, so that `lake_runs` can start containers.
- An Airflow pool `lake_runs` with `${AIRFLOW_LAKE_RUNS_POOL_SLOTS}` slots, set by the stack itself (for example
  `airflow pools set lake_runs "$AIRFLOW_LAKE_RUNS_POOL_SLOTS" "lake runs"` in its init service). A task that asks
  for more slots than the pool has never starts.
- For the DAG processor and the scheduler: `CS_PLATFORM_HOST_CONFIG` naming the host configuration file, mounted
  read-only. The lake DAG files read it when they are parsed and do not import without it.
- `PARSER_SAMPLING_RATE` in the environment of the DAG processor and the scheduler: the demo-processing DAGs have no
  default for it and do not import without it.
- On the host that writes bronze, the role file read by
  [`local_bronze_writer_gate.py`](../pipeline/cs_data_pipeline/config/local_bronze_writer_gate.py).

## Storage layout

One bucket holds the whole lake: `bronze`, `silver` and `warehouse/gold` prefixes (plus a separate gold_v2
prefix) with Delta tables partitioned by match date. Parser release binaries are published as GitHub release
assets. On the host, `<base_dir>` holds a `releases/<commit>` tree, the `current` link, `secrets/` (mode 600 files),
the run records and spill under `lake-runs/`, and the Airflow logs. There are no defaults for the bucket name or
endpoint; both come from the five-variable contract in
[development.md](development.md#configuration-and-secrets).

## What you need to deploy your own instance

1. **A Linux host with Docker** (Compose 2.17+ with BuildKit) reachable over SSH, 16 GiB RAM or more recommended
   for silver windows.
2. **An S3-compatible bucket** with HTTPS and path-style access, and an access key with read/write on it.
   The variable names say `OVH_S3_*` for historical reasons; any provider that satisfies the validation rules of
   the lake-access contract ([configuration and secrets](development.md#configuration-and-secrets)) works.
3. **Postgres** with a database for Airflow metadata and one for the platform. Incremental schema changes of the
   platform database are SQL files in `pipeline/migrations/`; there is no single script that creates the full schema
   from scratch (the reference instance was seeded from a database restore), so expect to derive the base tables
   from `silver/postgres_schema.sql`.
4. **Secrets in files on the host, not in the repository**, mode 600, under `<base_dir>/secrets/`: `ovh-s3.env`
   (the lake contract), `identity-resolution.env` and `gold-platform-pg.env` (platform database access of silver and
   gold) for `lake_runs`, plus whatever your Airflow compose file reads. Create them by hand or generate them from your secrets
   manager.
5. **A host configuration.** Copy `deploy/hosts/home_server.example.json` and edit it (base directory, Docker
   network, resources, Airflow address, port and user ids). Pass it to `lake_runs` and `platform_release` with
   `--config`; `lake_runs` falls back to the file that `CS_PLATFORM_HOST_CONFIG` names.
6. **Data you bring yourself**: a populated HLTV metadata schema and a source of demo files (HLTV metadata
   ingestion and demo acquisition are not part of the public repository; see [ingestion](components/ingestion.md)),
   and an LLM provider if you run the agent planner.
7. **Your Airflow compose file** ([above](#the-airflow-stack)), then **deliver a commit**
   ([above](#delivering-a-commit)).
8. **Run the batch layers** with `lake_runs` ([runbook](../silver/RUNBOOK_windowed_silver_gold_rebuild.md)):
   choose dates with `start select`, build silver windows, judge them with the read-only ground-truth replay, then
   build gold on top.
9. **Deploy the agent** (optional) from `agent/deploy/`: copy `.env.example` to `.env`, set the API key (at least
   32 random characters; the service rejects placeholders in non-local environments) and the lake variables, then
   `docker compose up -d`. The default profile is DuckDB; add `--profile trino` for the rollback profile. Put a
   reverse proxy with TLS in front if you expose it; the compose file binds to loopback by default. Rollback is
   redeploying a previously published image tag.

## Continuous deployment

There is none in this repository. The platform is delivered by hand with `platform_release`. For the
agent, build its image (Agent Release publishes it on a tag), copy `agent/deploy/.env.example` to the host, fill it
in, and run the compose profile described in [`agent/docs/deployment/`](../agent/docs/deployment/).

## Demo ingestion on the host

The deployment layout above is a single self-managed Linux server, with the lake in object storage. Demo ingestion on
that server (the parser install step and the acquisition loop) is not wired up by this repository, so new bronze data
does not arrive on the server by itself.

## Runbooks

- Windowed silver and gold rebuild: [`silver/RUNBOOK_windowed_silver_gold_rebuild.md`](../silver/RUNBOOK_windowed_silver_gold_rebuild.md)
- Silver ground-truth replay: [`silver/groundtruth_replay/`](../silver/groundtruth_replay/) (`python -m silver.groundtruth_replay --help`)
- Failure alerting: every DAG of `pipeline/dags` reports failed tasks and failed runs to Slack through [`pipeline/dags/tasks/shared/slack_alerts.py`](../pipeline/dags/tasks/shared/slack_alerts.py) (configured by the `SLACK_WEBHOOK_URL` and `SLACK_ALERT_MENTION` environment variables, documented in the module)
- Agent runtime and operations: [`agent/docs/deployment/`](../agent/docs/deployment/)
- Object-storage contract: [Configuration and secrets](development.md#configuration-and-secrets)
