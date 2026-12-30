# Testing

The test definitions of this repository are the GitHub Actions workflows in `.github/workflows/`. Each runs on
`ubuntu-latest` when a pull request or push changes one of its `paths`. There is no repository-wide test command;
`pytest` over a whole directory is not a check here (`silver/tests` as a whole hangs and holds red and PySpark-only
files, `pipeline/tests` pulls in Airflow and Databricks suites).

## Full check

Linux only. Run every job below; the full check passes when every job passes.

Each job runs in a fresh Linux environment with the Python version named and the `git` command installed, in a git
checkout of the commit under test at `$GITHUB_WORKSPACE`, with `$RUNNER_TEMP` an empty temporary directory.
`ubuntu-latest` and `apache/airflow:3.0.2` have `git`; the `python:3.1x-slim` images do not, so install it before the
job's steps (`apt-get update && apt-get install -y git`) or use the `python:3.1x` image. Before the steps,
`git -C "$GITHUB_WORKSPACE" rev-parse HEAD` must print the commit under test; when the checkout belongs to another
user (a mounted clone), run `git config --global --add safe.directory '*'` inside the environment first (the
`GIT_CONFIG_COUNT`/`GIT_CONFIG_KEY_0`/`GIT_CONFIG_VALUE_0` environment variables are not passed on to the
`git clone` of a local path, which fails with "dubious ownership" in the `apache/airflow:3.0.2` image, uid 50000).
Without `git` the tests that read the checkout's git history skip instead of running:
`platform_release/tests/test_release.py` (job 4) and `common/tests/test_weapon_prices_single_copy.py` (jobs 6, 7). Run the
steps in order from the working directory named; a job passes when every step exits 0 and its skips are exactly
those listed under "Expected skips". Jobs 1-7 and 11 are the workflows' own steps, copied from the workflow files; when a
workflow changes, the workflow wins and this list is updated. Jobs 8, 9 and 10 run test files that no workflow runs.

Scope: the workflows triggered by changes under `gold/` (models, tests, scripts, `gold/catalog/`), `silver/pipeline/`,
`pipeline/` (identity resolution, landing check, mapping UI), `lake_runs/` and `platform_release/`, plus the
match-winner tests under `ml/` (job 10). A change under `agent/`, `ml/`, `parser/` or `common/` triggers further
workflows (agent-ci, map_prediction_*, map_round_projection_ci, player_duel_rating_ci, bronze-quality-gates); their
commands are in their workflow files and are not part of this full check.
Job 11 (the public tree guard) runs on every change.

| Job | Workflow | Python | Triggered by |
|---|---|---|---|
| 1 | `gold-tests.yml` | 3.11 | `gold/**`, `common/**` |
| 2 | `gold-catalog-lint.yml` | 3.11 | `gold/catalog/**` |
| 3 | `silver-pipeline-tests.yml` | 3.12 | `silver/**`, `pipeline/**`, `common/**` |
| 4 | `lake-runs.yml` | 3.12 | `silver/pipeline/**`, `gold/models/marts/gold_v2/**`, `lake_runs/**`, `platform_release/**`, `deploy/hosts/**`, `common/**` |
| 5 | `identity-resolution-tests.yml` | 3.12 + Postgres 17 | `pipeline/cs_data_pipeline/identity_resolution/**`, its tests, the mapping UI query |
| 6, 7 | `common.yml` (matrix) | 3.11, 3.12 | `common/**`, `.github/workflows/common.yml`, `pipeline/docker/**`, `parser/**/*.go`, `silver/enum_mappings.py`, `silver/item_values.py`, env templates `**/.env`, `**/.env.*`, `**/*.env.example`, `**/*.example.env` |
| 8 | none: silver rejected-maps and DQ-gate tests | 3.12 (silver image libraries) | `silver/pipeline/**` |
| 9 | none: pipeline unit tests of landing, DAG tasks, identity | Airflow image (3.12) | `pipeline/**` |
| 10 | none: match-winner tests under `ml/` | 3.12 + Postgres 17 | `ml/**`, `pipeline/dags/tasks/match_winner_tasks.py`, `common/**`, `platform_release/**` |
| 11 | `public-tree-guard.yml` | 3.12 + Docker | every change |

### 1. gold-tests (Python 3.11, working directory `gold`)

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -r requirements-dbt.txt "pytest>=8.3,<9.0"
python -m pip install -e "$GITHUB_WORKSPACE/common"
python -m pytest tests -q
python -m pytest ../dashboards/tests/test_gold_powerbi_duckdb_port_lake_access.py -q
```

No `OVH_S3_*` variable is set: the tests inject their own values.

### 2. gold-catalog-lint (Python 3.11, working directory `gold/catalog`)

```bash
python -m pip install --upgrade pip
python -m pip install pyyaml
python lint.py
python -m unittest discover -s tests -p "test_*.py"
```

### 3. silver-pipeline-tests (Python 3.12, working directory: repository root)

```bash
python -m pip install --upgrade pip
python -m pip install \
  "pytest>=8.3,<10.0" \
  "pyarrow>=17.0,<24.0" \
  "deltalake>=0.18,<2.0" \
  "boto3>=1.34,<2.0" \
  "duckdb>=1.0,<2.0" \
  "pyyaml>=6.0,<7.0"
python -m pip install -e "$GITHUB_WORKSPACE/common"
python -m pytest -q --rootdir=. --override-ini=addopts= \
  --override-ini=filterwarnings= \
  silver/tests/test_delta_backend.py \
  silver/tests/test_silver_delta_maintenance_guards.py \
  silver/tests/test_delta_table_properties_manifest.py \
  pipeline/tests/unit/test_silver_delta_maintenance_tasks.py
```

The workflow also lists `pipeline/tests/unit/test_cs2_gold_v2_pipeline_dag.py`; this job leaves it out, because it
needs a real Airflow and job 9 runs it.

### 4. lake-runs (Python 3.12, working directory: repository root)

```bash
python -m pip install --upgrade pip
python -m pip install -e "$GITHUB_WORKSPACE/common[duckdb]"
python -m pip install "pytest>=8.3,<9.0" "pyyaml>=6.0,<7.0"
python -m pytest -q -rs \
  lake_runs/tests \
  platform_release/tests \
  silver/tests/test_run_silver_window_output_root.py \
  silver/tests/test_groundtruth_replay_hltv_export.py
```

### 5. identity-resolution-tests (Python 3.12, working directory `pipeline`)

Service: `postgres:17` with `POSTGRES_PASSWORD=identity-test-only`, port 5432 on 127.0.0.1, healthy when
`pg_isready -h 127.0.0.1 -U postgres` succeeds. Each test creates and drops its own database.

```bash
python -m pip install --upgrade pip
python -m pip install "pytest>=8.3,<9.0" "psycopg2-binary>=2.9,<3.0"
POSTGRES_TEST_DSN=postgresql://postgres:identity-test-only@127.0.0.1:5432/postgres \
python -m pytest -rs --junitxml="$RUNNER_TEMP/identity-tests.xml" \
  tests/integration/test_identity_recency_postgres.py \
  tests/integration/test_identity_dictionary_repair_postgres.py \
  tests/integration/test_identity_do_not_map_postgres.py \
  tests/integration/test_identity_resolve_many_postgres.py
python - "$RUNNER_TEMP/identity-tests.xml" <<'PY'
import sys
import xml.etree.ElementTree as ET

suites = list(ET.parse(sys.argv[1]).getroot().iter("testsuite"))
tests = sum(int(suite.get("tests")) for suite in suites)
skipped = sum(int(suite.get("skipped")) for suite in suites)
print(f"{tests} tests, {skipped} skipped")
if tests == 0 or skipped:
    sys.exit("Every test must run: none was collected or some were skipped.")
PY
```

### 6 and 7. common quality gates (Python 3.11, then 3.12, working directory `common`)

```bash
python -m pip install --upgrade pip
python -m pip install -e "$GITHUB_WORKSPACE/common[duckdb,boto3,deltalake]"
python -m pip install "mypy>=1.11,<2.0" "pytest>=8.3,<9.0" "ruff>=0.6,<1.0"
python -c "import cs_platform_common.lake_access, cs_platform_common.platform_pg, cs_platform_common.redaction"
python -m pytest -q -rs
python -m ruff check .
python -m mypy
python -m pip install build
python -m build --wheel --outdir "$RUNNER_TEMP/wheel" .
python -m venv "$RUNNER_TEMP/wheel-venv"
"$RUNNER_TEMP/wheel-venv/bin/python" -m pip install "$RUNNER_TEMP"/wheel/cs_platform_common-*.whl
cd "$RUNNER_TEMP"
"$RUNNER_TEMP/wheel-venv/bin/python" -I "$GITHUB_WORKSPACE/common/ci/check_installed_wheel.py"
```

### 8. Silver rejected-maps and DQ-gate tests (no workflow; image `python:3.12-slim`, working directory: repository root)

The files that build or read `dq_rejected_maps` (the SQL builder `build_dq_rejected_maps_select_sql`, the purge
list, the window refresh), the deferral of matches with unmapped players, the date selection (window coverage and
released matches), the boundary-row guard with its accepted maps, the non-player pre-pass read of
bronze days, the per-entity SteamID authority layers of one window run (the authority source built first),
the single read of the window's bronze tables into the run (`window_sources`), and the per-day computation of
`player_states`, `economy_events` and `player_event_states`; also the lookup of the pipeline package from a
checkout (team stamping, identity resolution, map name repair, local runner) and the flash events config; also the
run's registry preflight and the SteamID authority name lookups.
Libraries: the `pip install` line of `silver/docker/Dockerfile` (the silver run image),
plus pytest and `common`, which the image takes from the mounted source.

```bash
python -m pip install --no-cache-dir duckdb==1.5.5 deltalake==1.5.1 pyarrow==24.0.0 psycopg2-binary==2.9.12 \
  pyyaml==6.0.3 pyspark==3.5.1 delta-spark==3.2.0
python -m pip install "pytest>=8.3,<9.0"
python -m pip install -e "$GITHUB_WORKSPACE/common"
python -m pytest -q -rs \
  silver/tests/test_duplicate_recordings.py \
  silver/tests/test_dq_rejected_maps.py \
  silver/tests/test_manually_rejected_maps.py \
  silver/tests/test_map_partition_integrity.py \
  silver/tests/test_no_state_tables.py \
  silver/tests/test_overlapping_recordings.py \
  silver/tests/test_rejected_maps_purge.py \
  silver/tests/test_rejected_maps_single_scan.py \
  silver/tests/test_rejected_maps_window_refresh.py \
  silver/tests/test_boundary_row_guard.py \
  silver/tests/test_non_player_bronze_read.py \
  silver/tests/test_match_deferral.py \
  silver/tests/test_deferred_match_selection.py \
  silver/tests/test_silver_window_coverage.py \
  silver/tests/test_window_run_authority_layers.py \
  silver/tests/test_window_sources.py \
  silver/tests/test_day_chunk_batching.py \
  silver/tests/test_run_outputs.py \
  silver/tests/test_identity_package_path_resolver.py \
  silver/tests/test_identity_resolution_silver.py \
  silver/tests/test_map_name_repair.py \
  silver/tests/test_team_stamping.py \
  silver/tests/test_local_runner_readiness.py \
  silver/tests/test_flash_events.py \
  silver/tests/test_demo_team_names.py \
  silver/tests/test_clan_relabel.py \
  silver/tests/test_run_registry_preflight.py \
  silver/tests/test_steam_id_authority_lookups.py
```

### 9. Pipeline unit tests (no workflow; image `apache/airflow:3.0.2`, working directory `pipeline`)

The tests of the bronze landing check and the merge script, of the DAG task module that calls it
(`dags/tasks/parquet_conversion_tasks.py`), of the parser release installer
(`scripts/install_parser_release.py`), of the parser command line (the image wrapper and the DAG's bash command), of
the split DAG's task declarations, of the identity writer and of the identity mapping UI, and the DagBag load
of the whole `dags/` folder (zero import errors, exactly the expected DAG ids). The last step checks the
`cs2_silver_duckdb` and `cs2_gold_v2_pipeline` DAGs, each with an in-process DagBag import under real Airflow, and the
DAG tasks that start lake runs (`dags/tasks/lake_run_tasks.py`); it is its own pytest run because test files that
install fake `airflow` or `pendulum` modules at import time make these tests skip when collected in the same session.
Libraries: `pipeline/docker/airflow-requirements.txt` (the Airflow image's dependencies), plus pytest and `common`.
Run as the image's `airflow` user.

```bash
python -m pip install -r docker/airflow-requirements.txt
python -m pip install "pytest>=8.3,<9.0"
python -m pip install -e "$GITHUB_WORKSPACE/common"
python -m pytest -q -rs \
  tests/unit/test_duplicate_demo_check.py \
  tests/unit/test_merge_split_quarantine_to_bronze.py \
  tests/unit/test_dag_parser_failure_payload.py \
  tests/unit/test_parser_payload_contract.py \
  tests/unit/test_install_parser_release.py \
  tests/unit/test_demo_parquet_optimization.py \
  tests/unit/test_pipeline_s3_client_config.py \
  tests/unit/test_split_parquet_candidate_normalizer.py \
  tests/unit/test_split_strict_control_parquet_task.py \
  tests/unit/test_split_strict_orphan_part_detection.py \
  tests/unit/test_split_strict_parser_output_contract.py \
  tests/unit/test_split_strict_validate_merged.py \
  tests/unit/test_split_strict_validation_log_gate_source.py \
  tests/integration/test_main_dag_wiring.py \
  tests/integration/test_match_batch_slice10.py \
  tests/integration/test_split_strict_control_parquet_flow.py \
  tests/integration/test_split_strict_dag_wiring.py \
  tests/unit/test_identity_resolution.py \
  tests/unit/test_identity_resolution_postgres.py \
  tests/unit/test_identity_mapping_ui.py \
  tests/unit/test_identity_csv_lookup.py \
  tests/unit/test_identity_roster_selection.py \
  tests/unit/test_team_alias_normalization.py \
  tests/unit/test_dag_folder_imports.py \
  tests/unit/test_run_parser_invocation.py \
  tests/unit/test_dag_parser_bash_command.py \
  tests/test_split_strict_multiple_outputs.py
python -m pytest -q -rs \
  tests/unit/test_cs2_silver_duckdb_dag.py \
  tests/unit/test_cs2_gold_v2_pipeline_dag.py \
  tests/unit/test_lake_run_tasks.py
```

`pipeline/pytest.ini` applies here (verbose output, `--basetemp=.pytest_tmp`). The DAG tests run in their own
invocation: several files of the first one put an `airflow` stub into `sys.modules` when pytest imports them, and
under that stub the DAG tests cannot load the real Airflow (they skip or fail).

### 10. Match-winner ml/ tests (no workflow; image `python:3.12.4-slim`, working directory: repository root)

The tests of the pre-match features, team ratings, match-winner model, jobs, gates and publication, of the match
predictions API, and of the older `ml/` behaviour changed with them (the
player-strength publish retry). Libraries: first the pins of the run image of the
match-winner jobs (its Python 3.12.4, numeric libraries and CPU torch),
then the three requirements files below (the match-winner model's pins NumPy, SciPy and scikit-learn to the same
versions; pandas stays below 3, under which the pre-match features fail); plus pytest, `common`, `httpx` (FastAPI's
test client) and SQLAlchemy (player-strength publisher, at the pin of `ml/map_prediction_model/requirements.txt`).

Service: `postgres:17` with `POSTGRES_PASSWORD=match-winner-test-only` and
`POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256`, port 5432 on 127.0.0.1, healthy when
`pg_isready -h 127.0.0.1 -U postgres` succeeds. The second variable makes the server check passwords on loopback too
(the image trusts it by default, and a wrong-password test then fails). The database tests use it through
`POSTGRES_TEST_DSN`; they create and drop their own databases.

```bash
python -m pip install --upgrade pip
python -m pip install torch --index-url https://download.pytorch.org/whl/cpu
python -m pip install numpy==2.4.4 pandas==2.3.3 scipy==1.17.1 scikit-learn==1.5.2 pyarrow==23.0.1
python -m pip install \
  -r ml/prematch_features/requirements.txt \
  -r ml/match_winner_model/requirements.txt \
  -r ml/match_predictions_api/requirements.txt
python -m pip install "pytest>=8.3,<9.0" "httpx>=0.28,<1.0" "SQLAlchemy==2.0.38"
python -m pip install -e "$GITHUB_WORKSPACE/common"
POSTGRES_TEST_DSN=postgresql://postgres:match-winner-test-only@127.0.0.1:5432/postgres \
python -m pytest -q -rs \
  ml/tests/test_match_predictions_api_config.py \
  ml/tests/test_match_predictions_api_routes.py \
  ml/tests/test_match_winner_config.py \
  ml/tests/test_match_winner_dag_commands.py \
  ml/tests/test_match_winner_gates.py \
  ml/tests/test_match_winner_jobs.py \
  ml/tests/test_match_winner_jobs_postgres.py \
  ml/tests/test_match_winner_model_fit.py \
  ml/tests/test_match_winner_model_map_model.py \
  ml/tests/test_match_winner_model_series_model.py \
  ml/tests/test_match_winner_publication.py \
  ml/tests/test_match_winner_runtime.py \
  ml/tests/test_player_strength_publish_retry.py \
  ml/tests/test_prematch_features_asof_join.py \
  ml/tests/test_prematch_features_duel_strengths.py \
  ml/tests/test_prematch_features_map_features.py \
  ml/tests/test_prematch_features_sources.py \
  ml/tests/test_prematch_features_team_ratings.py \
  ml/tests/test_team_rating_bradley_terry.py \
  ml/tests/test_team_rating_elo.py \
  ml/tests/test_team_rating_map_offsets.py
```

### 11. public-tree-guard (Python 3.12 with Docker, working directory: repository root)

The guard's own tests, then the guard over the checkout. The `secrets` check runs gitleaks in a container
(`zricethezav/gitleaks`, the tag pinned in `public_tree_guard/secret_scan.py`), so the environment needs Docker and
a way to pull the image; the `registry-pin` check needs `pydantic` and `pyyaml`. Without `--extra-tokens` the
guard does not look for the names only the maintainers know; the maintainers' own runs pass that file.

The gitleaks container mounts the checkout and a temporary directory (under `TMPDIR`), so the Docker daemon must see
both at the paths the job sees. When the job itself runs in a container (for example on Docker Desktop), put the
checkout and `TMPDIR` on a path that is mounted identically into the job container and the daemon. A Windows bind
mount does not work for `TMPDIR`, because it does not support unlinked temporary files.

```bash
python -m pip install --upgrade pip
python -m pip install "pytest>=8.3,<9.0" "pydantic>=2.8,<3.0" "pyyaml>=6.0,<7.0"
python -m pytest -q -rs public_tree_guard/tests
python -m public_tree_guard check
```

The second command exits 0 and prints `PASSED`; exit 1 means findings (file and line, listed above the summary), exit
2 means a check could not run.

### Expected skips

These skips follow from the commands above and happen on `ubuntu-latest` as well. Any other skip, or a different
count, is a deviation: the job has not passed until the skip's cause is found and removed (job 5 already fails on any
skip). Jobs 1 and 3 run pytest without `-rs`; a runner may add `-rs` to any pytest command to print the skip reasons,
which changes no outcome.

| Job | Skips | Tests | Reason |
|---|---|---|---|
| 1 | 4 | `gold/tests/test_agent_team_rank_asof_bridge.py`, the `test_duckdb_*` live tests | no `OVH_S3_*` variable is set |
| 1 | 2 | `gold/tests/test_agent_team_rank_asof_bridge.py`, the `test_live_*` tests | `cs2_analytics_agent` is not importable: job 1 does not install `pydantic_settings` |
| 6, 7 | 1 | `common/tests/test_duckdb_connection.py::test_live_ovh_lists_a_prefix_through_the_builder` | opt-in: `CS_COMMON_LIVE_OVH` is not set |
| 6, 7 | 1 | `common/tests/test_platform_pg.py::test_real_duckdb_attach_failure_hides_the_password` | the DuckDB postgres extension is not installed and the tests never download it |
| 6, 7 | 4 | `common/tests/test_artifact_store_seaweedfs.py`, every test | opt-in: `CS_COMMON_LIVE_SEAWEEDFS` is not set |

Jobs 2, 3, 4, 5, 8, 9, 10 and 11 have no expected skip; in job 9 this holds for both pytest steps.

## Known failures

None recorded.

## Targeted tests

For feedback while working, on the workstation (Windows or Linux), run only the files you changed and their
neighbours. `cs_platform_common` must be importable: `pip install -e common` or `PYTHONPATH=<repo>/common/src`.

| Area | Command |
|---|---|
| gold (from `gold/`) | `python -m pytest tests/test_<name>.py -q` (needs `requirements-dbt.txt` for the dbt tests) |
| silver (repository root) | `python -m pytest -q silver/tests/test_<name>.py`, one file at a time, never the whole directory. The connection-reuse test of the marking command in `test_deferred_match_selection.py` needs the DuckDB version of job 8: an older one such as 1.4.3 has no `httpfs_connection_caching` setting |
| pipeline (from `pipeline/`) | `python -m pytest tests/unit/test_<name>.py` |
| identity Postgres (from `pipeline/`) | start `postgres:17` (`docker run -d --rm -e POSTGRES_PASSWORD=<pw> -p 127.0.0.1:<port>:5432 postgres:17`), set `POSTGRES_TEST_DSN=postgresql://postgres:<pw>@127.0.0.1:<port>/postgres`, run the test files of job 5; without the variable they skip |
| lake_runs, platform_release (repository root) | `python -m pytest -q -rs lake_runs/tests platform_release/tests` (the launcher and remote-shell tests skip on Windows) |
| delivery_sandbox (repository root) | `python -m pytest -q -rs delivery_sandbox/tests`; `test_live_delivery.py` needs Docker (privileged containers, `postgres:17` pulled inside) and skips without it, and 20 GB free on the drive of pytest's temporary directory (`--basetemp=<dir>` picks another drive). No workflow runs these files |
| common (from `common/`) | `python -m pytest -q -rs` |
| public tree guard (repository root) | `python -m pytest -q -rs public_tree_guard/tests` (the local-only tests need `git`; `test_repository.py` checks this repository's tree); `python -m public_tree_guard check --skip secrets` leaves out the gitleaks container, `--extra-tokens FILE` adds the maintainers' literals. Workflow: `public-tree-guard.yml` |
| artifact store against SeaweedFS (from `common/`) | needs Docker and `pip install -e "common[boto3]"`: `CS_COMMON_LIVE_SEAWEEDFS=1 python -m pytest -q -rs tests/test_artifact_store_seaweedfs.py`; it starts and removes a disposable container of the pinned `chrislusf/seaweedfs:4.55` image; without the variable its 4 tests skip |
| ml map prediction coach bench (repository root) | `python -m pytest -q -rs ml/map_prediction_model/tests/test_coach_bench_features.py`; needs `psycopg2-binary` and `POSTGRES_TEST_DSN` (a Postgres 15+ role that may create databases) and skips without it. `map_prediction_ci.yml` runs it against its service container |
| ml map prediction desktop app (from `ml/`) | `python -m pytest -q map_prediction_model/tests/test_desktop_app_presenter.py map_prediction_model/tests/test_desktop_app_traceback_logging.py`; needs `map_prediction_model/requirements.txt`. On Linux, PySide6 also needs the system libraries that the "Install Qt system libraries" step of `map_prediction_ci.yml` installs |
| ml team rating and prematch features (repository root) | `PYTHONPATH=common/src python -m pytest ml/tests/test_prematch_features_asof_join.py ml/tests/test_prematch_features_sources.py ml/tests/test_prematch_features_map_features.py ml/tests/test_prematch_features_team_ratings.py ml/tests/test_prematch_features_duel_strengths.py ml/tests/test_team_rating_bradley_terry.py ml/tests/test_team_rating_map_offsets.py ml/tests/test_team_rating_elo.py`; they need `ml/prematch_features/requirements.txt` (scipy, duckdb, torch for `player_duel_rating`). No workflow runs these files |
| ml match-winner publication (repository root) | `PYTHONPATH=common/src python -m pytest -q -rs ml/tests/test_match_winner_publication.py` (needs `psycopg[binary]`, `pyarrow`: `ml/match_winner_model/requirements.txt`). The database tests use `POSTGRES_TEST_DSN` (a superuser DSN) when set, else start and remove a disposable `postgres:17` container through Docker; without either they skip. No workflow runs this file |
| ml match winner model (repository root) | `python -m pytest ml/tests/test_match_winner_model_map_model.py ml/tests/test_match_winner_model_series_model.py ml/tests/test_match_winner_model_fit.py`; needs `ml/match_winner_model/requirements.txt` (numpy, pandas, scipy, scikit-learn). No workflow runs these files |
| ml match winner jobs, gates and config (repository root) | `PYTHONPATH=common/src python -m pytest -q -rs ml/tests/test_match_winner_jobs.py ml/tests/test_match_winner_gates.py ml/tests/test_match_winner_config.py ml/tests/test_match_winner_runtime.py ml/tests/test_match_winner_jobs_postgres.py`; needs `ml/match_winner_model/requirements.txt` (also torch and duckdb for the sibling feature packages). `test_match_winner_jobs_postgres.py` uses `POSTGRES_TEST_DSN` or a disposable `postgres:17` container like the publication tests and skips without either; the rest run in about 40 s on a synthetic history. No workflow runs these files |
| ml match predictions API (repository root) | `PYTHONPATH=common/src python -m pytest -q ml/tests/test_match_predictions_api_config.py ml/tests/test_match_predictions_api_routes.py`; needs `ml/match_predictions_api/requirements.txt`, `httpx` (FastAPI's test client) and `pyarrow` (the routes file creates the tables from `ml/match_winner_model/publication.py`, `ml/match_winner_model/requirements.txt`); the routes file uses `POSTGRES_TEST_DSN` or a disposable `postgres:17` container like the publication tests and skips without either. No workflow runs these files |

## Running the app

The data platform runs as lake runs on a Linux batch host with Docker (silver windows, the ground-truth replay gate,
gold_v2). `python -m platform_release --config deploy/hosts/<host>.json deliver` sends a commit to the host and builds
its images; `python3 -m lake_runs --config deploy/hosts/<host>.json` then starts and queries runs on the host:
`silver/RUNBOOK_windowed_silver_gold_rebuild.md`. `deploy/hosts/home_server.example.json` holds placeholder values; copy it and set your
own. The compose file of the Airflow stack is not part of this repository (`docs/deployment.md`): `deliver` refuses a commit
that lacks the file of its stack. The identity mapping
review UI is a local Streamlit app: `pipeline/tools/identity_mapping_ui/README.md` (needs
`IDENTITY_RESOLUTION_POSTGRES_DSN`; its "Deferred matches" tab also the `OVH_S3_*` lake settings). The read-only match
predictions API (`ml/match_predictions_api`, header `x-api-key`) is built from `ml/match_predictions_api/Dockerfile` (build context: the repository root); it reads its
database target from `match_predictions_api.yaml` in the directory named by `CS_PLATFORM_CONFIG_DIR` (example:
`ml/match_predictions_api/config/match_predictions_api.example.yaml`) and refuses to start without its API
key and reader password. The match-winner jobs run as `python -m match_winner_model` from `ml/`, with the job 10
libraries.
