# Map Prediction Model

Pre-veto map prediction for CS2 best-of series: before teams start vetoing, how likely is each team to pick each map,
and which map is likely to be left over? The package contains the SQL feature layer, the trainer with data-quality
gates and rolling backtests, a registry-backed inference path (CLI, HTTP service, desktop client), release gates and a
scheduled retraining pipeline. The narrative explanation (methodology, leakage prevention, feature parity, release
process, reported results) is in
[docs/components/machine-learning.md](../../docs/components/machine-learning.md); this README is the operating
reference.

Active targets (all pre-veto, seven-map pool):

| Target | Question |
|---|---|
| `team_pick_unordered_v2` | P(team picks map), no starter conditioning |
| `team_pick_ordered_v2` | P(team picks map) given which team starts the veto |
| `leftover_v2` | P(map is the final leftover) |

Models compared per target: `logit` (benchmark), `rf`, `gbt` (scikit-learn). Everything described below is v2 unless
marked as retired.

## SQL feature layer

Execution order:

1. `00_source_data_profile.sql`
2. `01_feature_helpers.sql`
3. `02_map1_training_features.sql`
4. `03_upcoming_match_scoring_function.sql`
5. `04_map_targets_training_features.sql`
6. `05_map_prediction_scoring_function_alias.sql`

The coach features of `02_map1_training_features.sql` (`*_active_coach_count_asof`, `*_coach_starts_180d`) leave
benched periods (`bridge_team_coaches.is_benched`) out: a benched coach is not the team's coach, and a bench is not a new
coach. On an existing database, apply `pipeline/migrations/2026-12-17_coach_bench_status.sql` before this file.

Output artifacts:

- `hltv_ml.v_map_prediction_map_universe`
- `hltv_ml.v_map_prediction_match_base`
- `hltv_ml.v_map_prediction_team_match_results`
- `hltv_ml.v_map_prediction_team_map_results`
- `hltv_ml.v_map_prediction_team_veto_events`
- `hltv_ml.v_map_prediction_map1_training_features`
- `hltv_ml.v_map_prediction_training_features`
- `hltv_ml.f_map1_scoring_features(...)`
- `hltv_ml.f_map_prediction_scoring_features(...)`

Training script:

- `train_map1_model.py` (non-notebook CLI trainer)
- active production training targets are v2-only:
  - `team_pick_unordered_v2`: pre-veto `P(team_role picks candidate_map)` without starter conditioning
  - `team_pick_ordered_v2`: pre-veto `P(team_role picks candidate_map)` conditioned on `starting_team`
  - `leftover_v2`: pre-veto `P(candidate_map becomes the final leftover map)` on the active seven-map pool
- default scheduled retraining materializes one run for each active v2 target
- retired family note: `occurrence`, `decider`, and `ordered_matrix` are historical compatibility families after v2 readiness; compatibility calls return typed `model_family_retired` errors during the retirement window and direct callers to the v2 modes/routes
- evaluates with rolling time-window backtests (no single holdout-only selection)
- saves artifacts, `training_report.json`, and evaluation reports under `reports/`
- logs run params/metrics/artifacts/schema hash to MLflow and registers each requested target best model
- supports configurable feature profiles via:
  - `--feature-profile` (`full`, `no_match_format`, `veto_only_core`)
  - `--include-features` (comma-separated, repeatable)
  - `--exclude-features` (comma-separated, repeatable)

Data quality gates:

- Gates run before any model `fit()` call.
- Training aborts when thresholds are violated.
- Gate classes:
  - freshness (`match_datetime` staleness vs now)
  - null rates (required columns)
  - category drift (reference train/test split used for drift checks)
  - veto-action vocabulary (raw `action_type` checks)
- Default thresholds live in:
  `map_prediction_model/config/data_quality_thresholds.yaml`
- Optional CLI override:
  `--data-quality-config /path/to/data_quality_thresholds.yaml`
- Diagnostics for every gate are saved in `training_report.json` under `data_quality`.

Prediction script:

- `predict_match_maps.py`
- takes 5 match inputs (datetime, Bo, format, team X id, team Y id)
- resolves models from MLflow registry by default (`Production` stage)
- production default is strict registry-only (`MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS=false`)
- optional local fallback for registry outage is break-glass only (`--registry-fallback-to-artifacts`)
- supports active v2 inference modes:
  - `team_pick_unordered_v2`: team-pick probabilities without `starting_team`
  - `team_pick_ordered_v2`: team-pick probabilities with required `starting_team`
  - `leftover_v2`: leftover-map probabilities over the active seven-map pool
- enforces model request/response contract at runtime (typed validation errors)

Contract documentation:

- `docs/model_io_contract.md`
- `docs/model_io_examples.json`

When `--output-json` is provided, output now follows the response contract object:
- `request`: normalized request payload
- `predictions`: validated row list
- `invariants`: normalization and ranking contract metadata
- enforces strict feature contract checks before scoring:
  - missing required feature -> hard failure
  - feature order mismatch -> hard failure
  - dtype-incompatible feature (against the SQL function schema) -> hard failure
  - extra columns beyond what the model was trained on are tolerated (since April 2026, so a scoring frame may be
    wider than a given model's feature list); the fetched SQL frame itself must still match the function schema

Quick run:

```bash
# 1) Fill .env (template: .env.example, at the ml/ repo root)
# 2) Run training; scripts auto-load .env
python map_prediction_model/train_map1_model.py \
  --output-dir map_prediction_model/artifacts \
  --data-quality-config map_prediction_model/config/data_quality_thresholds.yaml \
  --mlflow-config map_prediction_model/config/mlflow.yaml \
  --targets team_pick_unordered_v2 \
  --models logit,rf
```

Rolling evaluation controls:

- `--backtest-train-window-matches` (default `600`)
- `--backtest-test-window-matches` (default `120`)
- `--backtest-stride-matches` (default `120`)
- `--backtest-min-train-matches` (default `300`)
- `--backtest-min-test-matches` (default `60`)
- `--slice-min-samples` (default `50`)
- `--calibration-bins` (default `10`)
- `--reports-dir` (default `map_prediction_model/reports`)

Evaluation protocol doc:

- `docs/evaluation_protocol.md`

Generated evaluation artifacts:

- `reports/backtest_summary.json`
- `reports/reliability_plot.json`
- `reports/reliability_plot.svg`

## Scheduled Retraining Pipeline

- Retraining orchestrator: `map_prediction_model/scripts/retrain_job.py`
- Retraining config: `map_prediction_model/config/retraining.yaml`
- Scheduler: the Airflow DAG `ml/airflow/dags/map_prediction_retraining_dag.py` (Mondays 08:00 UTC; see `ml/airflow/README.md`).
  `.github/workflows/map_prediction_retraining.yml` is a manual break-glass path only (its schedule trigger was removed).
  Note: the `scheduler` block inside `config/retraining.yaml` still names GitHub Actions and is informational only.
- Generated outputs per run:
  - `map_prediction_model/reports/model_card.md`
  - `map_prediction_model/reports/challenger_vs_prod.json`
  - `map_prediction_model/reports/retraining_runs/<run_id>/...`
- `challenger_vs_prod.json` and `model_card.md` include challenger MLflow metadata
  (`run_id`, `run_name`, `experiment_name`, `tracking_uri`, `registry_uri`) pulled from
  the training report.

Required workflow secrets for remote MLflow server-backed runs:

- `MAP_MODEL_MLFLOW_TRACKING_URI`
- `MAP_MODEL_MLFLOW_REGISTRY_URI`

Manual run:

```bash
python -m map_prediction_model.scripts.retrain_job \
  --config map_prediction_model/config/retraining.yaml
```

Retraining operation guide + report schemas:

- `map_prediction_model/docs/retraining_operations.md`

## MLflow Tracking and Registry

Default config file:

- `map_prediction_model/config/mlflow.yaml`
- Defaults are server-oriented (`tracking_uri`/`registry_uri` -> `http://mlflow:5000`), not local SQLite paths.
- For GitHub Actions release/retraining workflows, set both
  `MAP_MODEL_MLFLOW_TRACKING_URI` and `MAP_MODEL_MLFLOW_REGISTRY_URI` secrets to the deployed MLflow server URI.
- No local MLflow server exists: local commands set the same two variables to the remote server, since the `http://mlflow:5000` default names no running server.

Run metadata tracked for each training run:

- Run params: `train_view`, split parameters, target/model lists, config paths.
- Run tags: target/model set, feature contract hash, feature profile metadata hash/base, training timestamp.
- Metrics: train/full metrics and rolling-backtest metrics for each `<target>.<model>` pair.
- Artifacts: candidate/best model files, metadata sidecars, reports, scoring SQL, configs, and `training_report.json`.

Registration behavior:

- One training run creates one registered model version per target:
  - `team_pick_unordered_v2` target -> `registered_models.team_pick_unordered_v2`
  - `team_pick_ordered_v2` target -> `registered_models.team_pick_ordered_v2`
  - `leftover_v2` target -> `registered_models.leftover_v2`
- Source lineage uses `runs:/<run_id>/registry_models/<target>`, so model-version-to-run artifact lineage is queryable.

Environment overrides:

- `MAP_MODEL_MLFLOW_ENABLED` (`true`/`false`)
- `MAP_MODEL_MLFLOW_TRACKING_URI`
- `MAP_MODEL_MLFLOW_REGISTRY_URI`
- `MAP_MODEL_MLFLOW_EXPERIMENT_NAME`
- `MAP_MODEL_MLFLOW_RUN_NAME_PREFIX`
- `MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_UNORDERED_V2`
- `MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_ORDERED_V2`
- `MAP_MODEL_MLFLOW_REGISTERED_MODEL_LEFTOVER_V2`
- `MAP_MODEL_MLFLOW_RUN_TAGS_JSON` (JSON object merged into tags)

Registry inference and operations:

- `MAP_MODEL_INFERENCE_MODEL_SOURCE` (`registry` or `artifacts`, default `registry`)
- `MAP_MODEL_MLFLOW_CONFIG_PATH`
- `MAP_MODEL_REGISTRY_STAGE` (default `Production`)
- `MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_UNORDERED_V2` (optional version pin)
- `MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_ORDERED_V2` (optional version pin)
- `MAP_MODEL_REGISTRY_VERSION_LEFTOVER_V2` (optional version pin)
- `MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS` (`true`/`false`, default `false`; break-glass only when `true`)
- `MAP_MODEL_TEAM_PICK_UNORDERED_V2_MODEL` (optional local artifact path override)
- `MAP_MODEL_TEAM_PICK_ORDERED_V2_MODEL` (optional local artifact path override)
- `MAP_MODEL_LEFTOVER_V2_MODEL` (optional local artifact path override)

Registry dependency expectations:

- Runtime packages must be installed from `map_prediction_model/requirements.txt`; the registry compatibility gate
  compares the active environment with MLflow model-version `package_version_*` tags before loading v2 models.
- The current v2 registry models were registered with the supported runtime pins in `requirements.txt`, including
  `numpy==2.4.4`, `pandas==2.3.3`, `scikit-learn==1.5.2`, and `mlflow==3.10.1`.
- Validate dependency contract with:

```bash
python map_prediction_model/scripts/validate_runtime_dependencies.py \
  --requirements map_prediction_model/requirements.txt \
  --profile registry-runtime
```

For desktop source/package launches, use the standard install path and validate the desktop profile:

```bash
python -m pip install -r map_prediction_model/requirements.txt
python map_prediction_model/scripts/validate_runtime_dependencies.py \
  --requirements map_prediction_model/requirements.txt \
  --profile desktop-runtime
```

Promotion/rollback runbook:

- `map_prediction_model/docs/registry_promotion_workflow.md`
- deployment runbook: `map_prediction_model/docs/runbooks/deployment.md`
- incident runbook: `map_prediction_model/docs/runbooks/incident.md`
- rollback runbook: `map_prediction_model/docs/runbooks/rollback.md`
- model lineage template and guidance: `map_prediction_model/docs/model_lineage.md`
- v2 promotion/rollback CLI: `map_prediction_model/scripts/promote_v2_model.py`
- CI + promotion gate policy: `map_prediction_model/docs/release_gates.md`
- CI workflow: `.github/workflows/map_prediction_ci.yml`
- release workflow: `.github/workflows/map_prediction_release.yml`
### Model Naming and Versioning Conventions

- Registered model names are stable per target and configured in `mlflow.yaml`.
- Version increments are managed by MLflow registry; each successful run publishes one new version for each target.
- Model version tags include:
  - `target`
  - `run_id`
  - `feature_contract_hash`
  - `feature_profile_hash`
  - `feature_profile_base`
  - `preprocessing_contract_hash`
  - `trained_at_utc`
- Sidecar metadata (`map_model_<target>_best.metadata.json`) records the corresponding MLflow registration payload.

Threshold configuration guide:

- `freshness.max_data_staleness_hours`: maximum age of latest match timestamp.
- `null_rates.columns.<column>`: max null fraction per required column.
- `category_drift.columns`: categorical columns to compare across train/test.
- `category_drift.max_total_variation_distance`: max TV distance per column.
- `category_drift.max_new_category_rate`: max share of unseen test categories.
- `veto_action_vocabulary.allowed_action_types`: accepted raw action strings.
- `veto_action_vocabulary.required_action_types`: required observed actions.
- `veto_action_vocabulary.max_unknown_action_type_rate`: max unknown share.

Example stricter freshness SLA:

```yaml
freshness:
  max_data_staleness_hours: 24
```

Example relaxed drift threshold for sparse event buckets:

```yaml
category_drift:
  max_total_variation_distance: 0.35
  max_new_category_rate: 0.10
```

Predict unordered team-pick probabilities:

```bash
python map_prediction_model/predict_match_maps.py \
  --artifacts-dir map_prediction_model/artifacts \
  --model-source registry \
  --mlflow-config map_prediction_model/config/mlflow.yaml \
  --registry-stage Production \
  --inference-mode team_pick_unordered_v2 \
  --match-datetime '2026-03-01 18:00:00' \
  --best-of 3 \
  --match-format Online \
  --team-x-hltv-id 6665 \
  --team-y-hltv-id 4608
```

Predict starter-conditioned team-pick probabilities:

```bash
python map_prediction_model/predict_match_maps.py \
  --artifacts-dir map_prediction_model/artifacts \
  --model-source registry \
  --mlflow-config map_prediction_model/config/mlflow.yaml \
  --registry-stage Production \
  --inference-mode team_pick_ordered_v2 \
  --match-datetime '2026-03-01 18:00:00' \
  --best-of 3 \
  --match-format Online \
  --team-x-hltv-id 6665 \
  --team-y-hltv-id 4608 \
  --starting-team team_x
```

Retirement and compatibility note:

- Active production inference is v2-only:
  - `--inference-mode team_pick_unordered_v2` and `POST /predict/team-pick/unordered-v2`
  - `--inference-mode team_pick_ordered_v2` and `POST /predict/team-pick/ordered-v2`
  - `--inference-mode leftover_v2` and `POST /predict/leftover-v2`
- `occurrence`, `decider`, and `ordered_matrix` are retired after v2 readiness. During the compatibility window, old HTTP/CLI surfaces return typed `model_family_retired` errors and point users to the v2 replacements.
- This v2 family is pre-veto only. It does not include prefix-conditioned or partial-veto inference.
- Low-latency v2 inference expects the materialized relations
  `hltv_ml.mv_map_prediction_v2_match_map_outcomes` and
  `hltv_ml.mv_map_prediction_v2_team_map_opportunities` plus periodic refreshes
  through `SELECT hltv_ml.f_refresh_v2_inference_materialized_views();`.

Model roles:

- Primary statistical baseline and release benchmark: `logit` (regularized logistic regression).
- Nonlinear alternatives: `rf` (random forest) and `gbt` (scikit-learn histogram gradient boosting).
- `xgboost` and `catboost` in `requirements.txt` are used only by the on-hold player second-half kills trainer.

Notes:

- Features are leakage-safe (`history < match_datetime`).
- `action_type='left_over'` is supported from source data.
- Order-aware veto features are included:
  `is_first_ban`, `is_second_ban`, `is_first_pick`,
  average ban/pick sequence, and derived order-rate features.
- `train` is explicitly excluded from model dataset/features as an old map-pool map.
- Map performance is based on **series winner proxy** when the map was played, because
  per-map winner is not present in `hltv_metadata_bronze.dim_matches`.

## Feature Parity Policy

- Source of truth for inference schema is SQL `RETURNS TABLE` contract in:
  - `05_map_prediction_scoring_function_alias.sql`
- Training now uses a derived feature contract from that SQL schema (excluding
  explicitly non-feature fields such as `match_datetime`).
- Inference validates fetched SQL frame against the same schema before prediction.
- Silent `NaN` backfill for missing required features is removed.

## Preprocessing Contract Versioning

- Shared preprocessing implementation now lives in `preprocessing.py`.
- Training and inference both rely on the same preprocessing contract shape and hash.
- Contract metadata is persisted in two places:
  - `training_report.json` under:
    - `targets.<target>.feature_info.<best_model>.preprocessing_contract`
    - `targets.<target>.feature_info.<best_model>.preprocessing_contract_hash`
    - `feature_profile` (run-level resolved profile metadata)
    - `targets.<target>.feature_profile` (target-scoped copy for parity checks)
  - model sidecar metadata files:
    - `map_model_<target>_<model>.metadata.json`
    - `map_model_<target>_best.metadata.json`
- Sidecar metadata fields used by inference:
  - `preprocessing_contract_version`
  - `preprocessing_contract_hash`
  - `preprocessing_contract`
  - `feature_contract_hash`
  - `feature_profile_hash`
  - `feature_profile_base`
  - `feature_profile`
- Compatibility rule is strict:
  - inference requires exact preprocessing contract hash equality between `training_report.json` and model sidecar metadata
  - inference requires exact feature profile hash parity between `training_report.json` and model metadata/registry tags
  - inference fails fast if version/hash/metadata is missing or mismatched

Legacy artifact note:

- Committed pre-v2 `.joblib` artifacts were removed during v2 cutover.
- `map_prediction_model/artifacts/` is for generated local or CI outputs only; production model resolution uses MLflow
  registry references.
- Historical metadata/report evidence from the retired `occurrence`, `decider`, and `ordered_matrix` artifacts is
  archived under `map_prediction_model/reports/archive/legacy_retired_artifacts_2026_05_21/`.

## Schema Check Procedure (Local + CI)

Run locally:

```bash
pytest -q tests/test_feature_contract.py
```

CI gate:

- GitHub Actions workflow `.github/workflows/map_prediction_feature_parity.yml`
  runs the same tests on pushes/PRs.

Source data profile validated on 2026-02-24 against the HLTV metadata database:

- `dim_matches`: 961 rows
- `fact_match_veto_process`: 6727 rows
- `action_type` values: `removed`, `picked`, `left_over`
- Veto rows per match: always 7
- Ranking as-of coverage for team-match rows: ~81.69%

## Inference Service (HTTP)

- Service entrypoint: `map_prediction_model/service_app.py`
- Endpoints:
  - `GET /health`: liveness probe only (process is up)
  - `GET /ready`: dependency readiness probe (runtime deps, schema/artifacts/report, DB connectivity)
  - `POST /predict/team-pick/unordered-v2`: active unordered team-pick v2 API
  - `POST /predict/team-pick/ordered-v2`: active ordered team-pick v2 API (requires `starting_team`)
  - `POST /predict/leftover-v2`: active leftover v2 API
  - `GET /metrics`: service/data/model monitoring snapshot for dashboards and alerts
  - `GET /metrics/prometheus`: Prometheus exposition for stack-native scrape/alerting
  - `POST /monitoring/labels`: delayed-label ingestion for post-hoc model performance tracking

Retired compatibility endpoints:

- `POST /predict` and `POST /predict/ordered` are not active production routes after v2 readiness.
- During the compatibility window they return typed `model_family_retired` responses and replacement-route guidance.

Monitoring references:

- Dashboard specification: `map_prediction_model/monitoring/dashboard_spec.md`
- Alert thresholds and routing template: `map_prediction_model/monitoring/alerts.yaml`
- Week-1 baseline used for threshold calibration: `map_prediction_model/monitoring/first_week_baseline.json`
- Calibration utility: `map_prediction_model/scripts/calibrate_monitoring_thresholds.py`

Example request (`/predict/team-pick/unordered-v2`):

```bash
curl -X POST http://localhost:8080/predict/team-pick/unordered-v2 \
  -H "content-type: application/json" \
  -d '{
    "match_datetime": "2026-03-01 18:00:00",
    "best_of": 3,
    "match_format": "Online",
    "team_x_hltv_id": 6665,
    "team_y_hltv_id": 4608
  }'
```

Example request (`/predict/team-pick/ordered-v2`):

```bash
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

Example request (`/predict/leftover-v2`):

```bash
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

## Container Build and Run

Dependencies are pinned in `map_prediction_model/requirements.txt` for reproducible builds.
The Docker image build validates registry runtime dependencies (`mlflow`, `pyyaml`) via
`scripts/validate_runtime_dependencies.py` to prevent manual package patching.

Build image from repo root:

```bash
docker build -f ml/map_prediction_model/Dockerfile -t cs-map-prediction-service .
```

Run container:

```bash
docker run --rm -p 8080:8080 \
  -e MAP_MODEL_INFER_DB_URL='postgresql+psycopg2://map_model_infer_ro:***@HOST:5432/cs_platform' \
  -e MAP_MODEL_INFER_DB_ROLE='map_model_infer_ro' \
  cs-map-prediction-service
```

Health/readiness checks:

```bash
curl http://localhost:8080/health
curl http://localhost:8080/ready
```

## Readiness and DB Retry Policy

`/ready` returns `503` until all checks pass:

- Python runtime dependencies are importable.
- Scoring SQL schema is parseable from `MAP_MODEL_SCORING_SQL_PATH` (or default SQL file).
- Active model source is healthy:
  - v2 routes resolve their own single-target registry entries when `model_source=registry`
  - local artifacts are break-glass/debug only and resolve explicit generated v2 target artifacts when enabled
- A generated `training_report.json` contract file is available through `MAP_MODEL_REPORT_PATH` or the configured
  artifact directory. For registry-backed active v2 inference, if no local report exists, the service downloads
  `reports/training_report.json` from the resolved MLflow model-version run and uses that report for feature and
  preprocessing contract validation.
- Database probe (`SELECT 1`) succeeds within timeout/retry policy.

DB retry behavior (used by both `/ready` probe and scoring query execution):

- Connection timeout via SQLAlchemy `connect_timeout`.
- Postgres statement timeout via `SET statement_timeout`.
- Bounded retry attempts with exponential backoff.
- On exhaustion, service returns explicit `database_unavailable`/`service_unavailable` error.

Request rules:

- `POST /predict/team-pick/unordered-v2` and `POST /predict/team-pick/ordered-v2` return typed `status=not_applicable` responses for `best_of=1`.
- `POST /predict/team-pick/ordered-v2` requires `starting_team`; `POST /predict/leftover-v2` does not.

Configurable environment variables:

- `MAP_MODEL_DB_CONNECT_TIMEOUT_SECONDS` (default `5`)
- `MAP_MODEL_DB_STATEMENT_TIMEOUT_MS` (default `15000`)
- `MAP_MODEL_DB_MAX_ATTEMPTS` (default `3`)
- `MAP_MODEL_DB_RETRY_BACKOFF_SECONDS` (default `1.0`)

## Secrets and Least-Privilege Roles

- Runtime env template: `map_prediction_model/config/runtime.example.env`
- Security runbook: `map_prediction_model/docs/security_secrets.md`
- Inference expects read-only role user (default `map_model_infer_ro`).
- Training expects training role user (default `cs_platform_owner`).

## Testing

- Test strategy, fixture policy, and probabilistic tolerance rationale:
  `map_prediction_model/docs/testing.md`
