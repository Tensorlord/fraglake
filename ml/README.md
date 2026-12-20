# Machine learning (`ml/`)

This directory holds every model and rating system built on top of the platform's data: pre-match map prediction, a
pre-match match- and map-winner model with a read-only API, a Kalman-style player rating, a duel-based player rating, a
second-half round projection and a tactics-pattern pipeline. They share one repository and the lake/Postgres access
helpers in [`common/`](../common) (the map-prediction models also share an MLflow tracking/registry setup), but they are
independent packages with different maturity.

For the narrative (problems, methodology, leakage prevention, feature parity, release process, results) read
[docs/components/machine-learning.md](../docs/components/machine-learning.md). This page is the map.

## Sub-projects and their honest status

| Sub-project | What it answers | Reads from | Status |
|---|---|---|---|
| [`map_prediction_model/`](map_prediction_model/README.md) | Before the veto: which maps will each team pick, and which map is left over? Three targets: `team_pick_unordered_v2`, `team_pick_ordered_v2`, `leftover_v2` | HLTV metadata tables in Postgres (matches, vetoes, rankings), through SQL feature views/functions | **Production pipeline.** Training, gates, registry, HTTP service, desktop client and scheduled retraining are implemented and tested. Promotion to `Production` is manual. See the note below on what the repository can and cannot prove about live serving. |
| [`player_strength_rating/`](player_strength_rating) | How good is each player, per skill component (combat, opening, trading, utility, clutch, sniping), with an uncertainty? | Legacy gold tables and silver rejected-map list in the lake (DuckDB), HLTV rankings in Postgres | **Production** (published as Postgres views; no consumer in this repository). Ordering validated against an external rating; predictive power is weak and known limitations are documented below. |
| [`match_winner_model/`](match_winner_model) | Before a match starts: how likely is each team to win the series, and each map of the active pool? Published next to rank-only and Elo-only reference predictors | HLTV metadata tables in Postgres (matches, vetoes, rankings, rosters, scheduled matches), gold_v2 decided map outcomes, duel strengths from `player_duel_rating` | **Implemented, with limited evidence.** Antisymmetric logistic map model, random-effect best-of-N series model, daily and monthly-fit jobs, fail-closed gates, a git-committed model registry (seven promoted models) and atomic publication of six Postgres tables. Seven monthly log-loss records are committed, but there is no held-out evaluation report and no record of live accuracy. Scheduled matches come from an ingestion step that is not in the public repository. |
| [`match_predictions_api/`](match_predictions_api) | Serves the published match-winner tables: upcoming matches, one match, prediction history, team rating | The published tables, read through a read-only database role | **Implemented.** Read-only FastAPI service with a mandatory API-key header, a Dockerfile and route tests. |
| [`player_duel_rating/`](player_duel_rating) | A combat-strength number per player fitted from individual kill duels, with context (equipment, armour, blindness, side) | Silver `kill_events`, damage/flash events, round and team tables (lake, DuckDB); HLTV team rankings | **Experimental.** Complete CLI (`run`, `grid`, `evaluate`, `publish`) and strict evaluation protocol. A first evaluation failed and led to a rebuild of the features; the final held-out verdict is not recorded in the repository. Not wired into dashboards; its strengths on a pinned configuration are an input of `match_winner_model`. |
| [`map_round_projection/`](map_round_projection) | At halftime: how many rounds remain, does the map go to overtime, who wins? | `gold_v2` `fact_map_outcome`, `fact_team_round`, `fact_player_round` (lake, DuckDB); duel-rating strengths | **Experimental.** Dataset builder, exact score process, round-win model, baselines, `evaluate` and `compare` are implemented; no evaluation result is committed and nothing serves it. |
| [`team_rating/`](team_rating) | How strong is each team on a given day, with an uncertainty? A time-decayed Bradley-Terry model on rounds won (optionally with team-by-map offsets), refit as of every requested day from games strictly before it, and an Elo history | A games table (day, teams, rounds won) passed in by the caller | **Building block, used by `match_winner_model`.** Library with tests (Newton solve, pinned rating level, cold-start reproducibility, map offsets, Elo). |
| [`prematch_features/`](prematch_features) | Which history features may a match see? A deterministic as-of join that copies the latest row of an earlier calendar day, never the same day; plus source frames, rating histories, duel strengths and the match- and map-level feature build | Postgres HLTV metadata, gold_v2 map outcomes, `player_duel_rating` runs, or frozen extracts and test frames | **Building block, used by `match_winner_model`.** Library with tests for the same-day rule, sources, rating histories, duel strengths and features. |
| [`cs2_tactics/`](cs2_tactics) | Tactical patterns per round and team: spatial occupancy, scenario clusters, role features, team profiles | CSV exports of silver/gold tables | **Experimental / exploratory.** A full local pipeline with a semantic contract and validation evidence; no downstream consumer in the repository. |
| [`experiments/`](experiments) | Research harness used to validate the player rating (walk-forward CV, write-once lockbox, paired bootstrap significance) | Same sources as the rating | **Research tooling** with committed reports. |
| `map_prediction_model/player_second_half_*` | Per-player kills in the second half of a map | Legacy gold (frozen) | **On hold.** Training code and SQL exist; acceptance was blocked, and the planned replacement is the round projection above. |

### Retired or superseded

- The first-generation map families `occurrence`, `decider` and `ordered_matrix` (v1). They are kept only for
  compatibility: the service answers their old routes with a typed `model_family_retired` error (HTTP 410) that
  points to the v2 replacement. The v1 promote/rollback scripts are deprecated in favour of the gated v2 path.
- The previous Databricks/Spark and Trino data stack. All ML code now reads the lake with DuckDB and Postgres
  directly.

### Production, as far as the repository can show

The map-prediction code, gates, release workflow and runbooks describe a manually promoted `Production` registry
stage. The committed evidence is a registry export from May 2026 in which all three v2 models sit in `Staging`, and
release bundles regenerated in July 2026 whose automatic verdict is `no_go` (see
[results](../docs/components/machine-learning.md#results-as-reported-in-the-repository)). Which version a live
deployment serves today is not something the repository can show.

## How the pieces connect

```mermaid
flowchart LR
  subgraph Sources
    HLTV[(HLTV metadata<br/>Postgres)]
    LAKE[(Silver / Gold<br/>lake, Delta)]
  end
  HLTV --> MPM[map_prediction_model<br/>SQL features + sklearn]
  HLTV --> PSR
  LAKE --> PSR[player_strength_rating<br/>Kalman components]
  LAKE --> PDR[player_duel_rating<br/>duel MAP fit]
  LAKE --> MRP[map_round_projection]
  PDR -. strengths .-> MRP
  PSR --> VIEWS[(Postgres rating views)]
  HLTV --> PMF[prematch_features<br/>as-of join, features]
  LAKE -->|decided map outcomes| PMF
  TR[team_rating<br/>Bradley-Terry, Elo] --> PMF
  PDR -->|duel strengths| PMF
  PMF --> MWM[match_winner_model<br/>daily + monthly jobs, gates]
  MWM --> ART[(Artifact store +<br/>git model registry)]
  MWM --> PUB[(Published prediction<br/>tables in Postgres)]
  PUB --> MPA[match_predictions_api<br/>read-only FastAPI]
  MPM --> MLF[(MLflow registry)]
  MLF --> SVC[FastAPI service<br/>and desktop client]
```

The player rating and the map-prediction models are independent of the match winner model; it uses the duel rating
(not the Kalman player rating) and its own team ratings.

## Layout

```
ml/
  map_prediction_model/   SQL feature layer, trainer, backtests, gates, registry, service, desktop client, retraining
  match_winner_model/     map and series win model, daily/monthly jobs, gates, registry/ (JSON), publication
  match_predictions_api/  read-only FastAPI service over the published prediction tables
  prematch_features/      as-of join, source frames, rating histories, match- and map-level features
  team_rating/            Bradley-Terry and Elo team ratings
  player_strength_rating/ observation SQL, expected-value models, Kalman engine, views, publisher
  player_duel_rating/     duel extraction, MAP fit, ranking, walk-forward/lockbox evaluation, publication
  map_round_projection/   halftime dataset, exact score process, round-win model, evaluation
  cs2_tactics/            extraction -> windows -> spatial -> marts -> features -> models -> acceptance
  experiments/eval/       validation harness and the committed validation reports
  airflow/                the weekly retraining DAG (see airflow/README.md)
  scripts/                full-history rating run (DuckDB), fixture builders
  tests/                  cross-package tests (rating, tactics, duel rating, projection, feature contract, match winner)
  RANKING_SYSTEM_*.md     design debate and the action plan for the player rating
```

## Running things

Prerequisites: Python 3.11 (CI and the Docker image use 3.11), the shared helpers installed from the repository
(`python -m pip install -e ../common`), and a `.env` copied from [`.env.example`](.env.example) with database and MLflow
settings. Everything is run from `ml/`.

```bash
# map prediction: install the pinned stack, run the schema/parity gate and the package tests
pip install -r map_prediction_model/requirements.txt
python -m pytest -q tests/test_feature_contract.py
python -m pytest -q map_prediction_model/tests

# train the three active targets (needs the feature views in Postgres and an MLflow server)
python map_prediction_model/train_map1_model.py \
  --mlflow-config map_prediction_model/config/mlflow.yaml \
  --targets team_pick_unordered_v2 --models logit,rf

# training and the registry tests take the MLflow tracking URI from configuration; the repository
# defines no MLflow server, so start your own or point them at an existing one

# player rating: rebuild from the lake and publish the Postgres views
python scripts/run_duckdb_fullhistory.py --window-end today

# duel rating and round projection (their own requirements files)
python -m player_duel_rating run --config <environment.yaml>
python -m map_round_projection build-dataset --config <environment.yaml>

# match winner model: jobs (need Postgres, lake and artifact-store settings and a populated upcoming_matches table),
# and the read-only API (needs an API key and a read-only database password in the environment)
pip install -r match_winner_model/requirements.txt
# <match_winner.yaml> is a copy of match_winner_model/config/match_winner.example.yaml with your settings
python -m match_winner_model daily --config <match_winner.yaml>
python -m match_winner_model fit-monthly --config <match_winner.yaml>
python -m match_predictions_api
python -m pytest -q tests -k "match_winner or prematch_features or team_rating or match_predictions_api"
```

Package test commands used by CI are in the workflows: `map_prediction_ci.yml`, `map_prediction_feature_parity.yml`,
`player_duel_rating_ci.yml` and `map_round_projection_ci.yml`. See the [development guide](../docs/development.md)
for the repository-wide setup.

> At the time of writing, `tests/test_feature_contract.py` has one failing test
> (`test_validate_required_feature_columns_detects_missing_extra_and_order`): the "unexpected extra features" check
> was deliberately relaxed in code to allow wider scoring frames, but the test and the older README text still
> expect it. See the component page for the exact contract.

## Design principles that run through all sub-projects

- **Config over code for behaviour.** Thresholds, map pool, rating weights and gate limits live in YAML and are
  hashed into the artifacts they produce (`config_hash`, `feature_contract_hash`, `preprocessing_contract_hash`).
- **No leakage by construction.** Every history feature is "strictly before the match"; evaluation is
  out-of-time; the final hold-out windows are touched once.
- **Reuse infrastructure, do not fork it.** `match_winner_model` builds on the shared building blocks
  `team_rating` and `prematch_features`, the `player_duel_rating` strengths and the artifact-store client in
  [`common/`](../common) instead of copying them.
- **Promotion is explicit and gated.** The map-prediction models go through MLflow (experiments, runs, registry
  versions and promotion); no model is promoted by renaming a file. The match winner model uses a content-addressed
  artifact store and a registry of JSON files committed to git; `promote` refuses a model without a passing gate
  report, and fail-closed gates stop a bad daily publication.
