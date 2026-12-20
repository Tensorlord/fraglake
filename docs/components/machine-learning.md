# Machine learning

The `ml/` directory contains the platform's predictive models and rating systems. This page explains what problems
they solve, where their features come from, how they are trained and evaluated, how leakage is kept out, how
training and serving stay consistent, how models are released, and what the repository's own reports say about the
results. For a one-screen inventory with status labels, see [`ml/README.md`](../../ml/README.md).

Upstream data is described elsewhere: parsing and bronze/silver in [ingestion](ingestion.md), silver/gold and the
marts the models read in [the data lakehouse](data-lakehouse.md) and the [data model](../data-model.md). The overall
picture is in the [architecture](../architecture.md) page.

## What is being predicted

CS2 professional matches follow a veto: teams alternately ban and pick maps from a seven-map pool, and one map is
left over. Several useful questions sit around that process and around the players.

| Problem | Project | Output |
|---|---|---|
| Before the veto, which maps will each team pick, and which map ends up as the leftover? | `map_prediction_model` | Three targets: `team_pick_unordered_v2` (P that a team picks a map), `team_pick_ordered_v2` (same, conditioned on which team starts the veto), `leftover_v2` (P that a map is the final leftover) |
| Before a match starts, who wins the series, and who wins each map of the active map pool? | `match_winner_model` (with `team_rating`, `prematch_features`, served by `match_predictions_api`) | Per scheduled match: series win probability and per-map win probabilities, each from the model and from two reference predictors (HLTV rank only, Elo only) |
| How good is each player in each skill component, and how sure are we? | `player_strength_rating` | Per player, component and match: mean, uncertainty, provisional flag, plus a dashboard-scale score |
| Can player strength be estimated directly from kill duels? | `player_duel_rating` | One strength per player and as-of date, from `P(A kills B)` |
| After the first half, how many rounds remain, does the map go to overtime, who wins? | `map_round_projection` | Exact joint distribution of remaining rounds and winner |
| What tactical patterns do teams play? | `cs2_tactics` | Scenario clusters, role features, team profiles |

The map-prediction problem is deliberately framed as probabilities over a small closed set (seven maps) rather than a
single "best guess". Probabilities can be calibrated, compared against simple baselines, and consumed by a
downstream analysis use case without hiding uncertainty.

```mermaid
flowchart TB
  subgraph Data
    HM[(HLTV metadata<br/>matches, vetoes, rankings<br/>Postgres)]
    SV[(Silver<br/>Delta lake)]
    GD[(Gold (legacy and gold_v2)<br/>Delta lake)]
  end
  HM -->|"SQL views and<br/>as-of functions"| MP[map_prediction_model]
  HM -->|rank snapshots| PS[player_strength_rating]
  GD -->|DuckDB| PS
  SV -->|DuckDB| PD[player_duel_rating]
  HM -->|team ranks| PD
  GD -->|DuckDB| RP[map_round_projection]
  PD -->|strength history| RP
  MP --> REG[(MLflow registry)]
  REG --> SRV[FastAPI service / desktop app]
  PS --> RV[(Rating views in Postgres)]
  HM -->|matches, vetoes, rankings,<br/>scheduled matches| MW[match_winner_model<br/>team_rating + prematch_features]
  GD -->|decided map outcomes| MW
  PD -->|duel strengths| MW
  MW --> PUB[(Published prediction<br/>tables in Postgres)]
  PUB --> API[match_predictions_api<br/>read-only FastAPI]
```

## Where the features come from

The projects read different layers, and it matters which:

- **Map prediction uses HLTV metadata from Postgres (ingested outside this repository), not parsed demos.** Its inputs are the tables
  `dim_matches`, `fact_match_veto_process` and `fact_team_rankings` in the HLTV metadata schema of a Postgres
  database. SQL views (`ml/map_prediction_model/01_feature_helpers.sql`) normalise them into a match base, team-match
  results, team-map results and veto events. A model-ready feature frame is then computed by SQL functions and
  materialised views (`03_…`, `04_…`, `05_…`, and the migrations under `migrations/`). Veto and match history reach
  back to the start of the ingested HLTV history (24 January 2026), see the
  [history constraint](#thin-history-is-a-first-class-modelling-constraint).
- **The player rating reads the gold layer.** Per-match, per-player metrics (kills, damage, opening duels, trades,
  utility, clutches, weapon usage) come from the gold tables (`gold_match_player_summary`, `gold_player_round_stats`,
  `gold_trades`, `gold_utility_impact`, `gold_clutch_events`, `gold_weapon_usage`), joined as-of to HLTV team
  rankings, and filtered by the silver layer's rejected-map list. DuckDB reads the Delta tables directly from object
  storage; no query engine server is involved. The component-specific SQL is in
  `ml/player_strength_rating/player_strength_metric_observations.sql.template`.
- **The duel rating reads silver.** Every kill with its round, damage and flash context is a training example
  (`kill_events`, `damage_events`, `flash_events`, `round_events`, `team_states`, `match_metadata`, and the
  rejected-map table).
- **The round projection reads `gold_v2`:** `fact_map_outcome`, `fact_team_round`, `fact_player_round`.
- **The match winner model reads HLTV metadata, one gold table and the duel rating.** Matches, vetoes, ranking
  snapshots, per-map player rows, confirmed player identities and team rosters come from the HLTV metadata schema of
  Postgres; the winner of a played map is taken from the gold_v2 `fact_map_outcome` table where a demo exists; player
  strengths come from a `player_duel_rating` run on a pinned configuration. Scheduled matches come from the
  `upcoming_matches` Postgres table, which is filled by an HLTV ingestion step that is not part of the public
  repository. Details are in [Match winner model](#match-winner-model).
- **`cs2_tactics` reads CSV exports** of silver/gold assets through a directory source, so it can be developed and
  tested without lake access.

### Map-prediction feature groups

The scoring function `hltv_ml.f_map_prediction_scoring_features` returns one row per candidate map with, for each team
(and mirrored for the opponent in the v2 team-role frames):

- **Veto behaviour**: ban, pick, first-ban, second-ban and first-pick rates; average ban and pick sequence position;
  over all history and over the last 90 days.
- **Map form**: series win rate when the map was played (all history, 180 days); overall win rate (30 and 90 days);
  days since last match.
- **Strength**: HLTV rank and points as of the match, and their difference.
- **Head to head**: match count, win rate, and the same restricted to the candidate map.
- **Interaction terms**: team pick rate minus opponent ban rate, "keep" rates (1 - ban), and similar differences.
- **v2 additions**: Bayesian-smoothed ban/pick/leftover rates (prior strength 5), opportunity counts, global priors
  per best-of format, and starter context for the ordered target.

`train` is excluded from the pool and the active v2 pool is the fixed seven maps (`ancient, anubis, dust, inferno,
mirage, nuke, overpass`), declared once in `v2_config.py` and in the YAML gates. Because HLTV records only a series
winner, "map performance" is a series-winner proxy when the map was played.

### Player rating components

`ml/player_strength_rating/config/player_strength_v1.yaml` defines six components and the metrics inside each, with
weights and minimum opportunity counts; five contribute to the overall score:

| Component | Weight in overall | Metrics |
|---|---|---|
| combat | 0.50 | kills per round, damage per round, survival rate |
| opening | 0.20 | opening kill rate, opening death rate |
| trading | 0.15 | trade-kill conversion, traded-death rate |
| clutch | 0.10 | clutch win rate, multikill conversion |
| utility | 0.05 | flash assists per round, utility damage per round |
| sniping | excluded | AWP kill share |

## How the rating works

The rating is built for the reality that a rounds-per-map statistic mostly reflects who you played and what the
situation was, not just skill:

1. **Context-adjusted observation.** For each metric, a ridge-regression "expected value" model predicts what a
   typical player would produce in that context (map, side, own and opponent team strength, buy type, role
   propensity, pistol follow-up, and so on; groups in `expected_models.py`). The observation fed to the rating is the
   standardised residual (`z`) between actual and expected, with a variance derived from the opportunity count.
2. **Per-component Kalman update.** Each player-component carries a mean and variance (initial `mu=25`,
   `sigma=8.333`). A match is a noisy observation; the update uses the standard gain
   `K = prior_var / (prior_var + observation_var)`. Inactive players drift: variance grows by a configured amount per
   day (capped), so a player who has not played carries honest uncertainty.
3. **Overall and presentation.** Component means are combined by weights into an overall rating, then displayed on a
   dashboard scale (`20 * (mu - 25) / 8.333 + 50`, so 50 is the starting mean). A conservative score subtracts a
   multiple of the uncertainty. A player is *provisional* until it has at least 15 matches and 200 observations, or
   when its rating has not been updated for more than 45 days.
4. **Reproducibility.** A hash of the canonical configuration (`config_hash`) is embedded in the SQL views, the
   published rows and downstream configs, so a consumer can pin the exact rating contract it was built on.

The engine is a deterministic, vectorised implementation; a regression test compares it against golden outputs
(`ml/tests/test_engine_vectorization_equality.py`), and a snapshot-key guard prevents one physical match from being
counted twice when a player's display name or team label differs between maps.

## Training and evaluation methodology

### Map prediction

- **Models.** Candidates are regularised logistic regression (`logit`), random forest (`rf`) and histogram gradient
  boosting (`gbt`), all scikit-learn, behind one preprocessing pipeline (median imputation with missing-indicator
  columns, standardisation, one-hot encoding of categoricals). `logit` is the benchmark: a model must not be worse
  than it to be released.
- **Targets and normalisation.** `team_pick_unordered_v2` is a binary problem per (match, team role, map).
  `team_pick_ordered_v2` and `leftover_v2` are grouped multiclass problems: predictions are normalised over the
  seven maps of each match group so they sum to one. Binary targets are wrapped in time-aware isotonic calibration.
- **Rolling backtest, not a single hold-out.** Matches are sorted by time. Folds use a 600-match training window,
  a 120-match test window and a stride of 120, with minimum sizes of 300 and 60. Every test window is strictly after
  its training window; fold creation fails if no valid window exists. The model is chosen on the mean backtest
  metric (`binary_logloss` for the unordered target, `multiclass_logloss` for the others), not on one split.
  The protocol is written down in `ml/map_prediction_model/docs/evaluation_protocol.md`.
- **Baselines.** Each target is compared with leakage-safe popularity baselines (global per-map pick frequency,
  per-team-role frequency, per-map leftover frequency), computed from history that strictly precedes each fold. This
  isolates genuine team-specific signal from "everyone picks Mirage".
- **Slices and calibration.** Out-of-fold predictions are reported by best-of, LAN/online, map and team tier (by the
  better team's rank bucket), with small slices dropped. Calibration reports expected and maximum calibration
  error, log loss, Brier score, and a reliability plot. Monthly temporal-stability diagnostics expose seasonal meta
  shifts.
- **Data-quality gates before `fit()`.** Training aborts on violated freshness, per-column null-rate, category-drift,
  veto-action vocabulary, active-pool, group-label-integrity, starter-coverage and leftover-completeness checks.
  Thresholds are in `config/data_quality_thresholds.yaml`; diagnostics are saved in `training_report.json`.

### Player rating

Validation is done outside the engine, in `ml/experiments/eval/`: a walk-forward cross-validation harness with
purging, a write-once **lockbox** (the most recent period is scored once per candidate, after the decision rule is
pre-registered), and paired bootstrap significance tests. A written debate between an advocate and a critic of the
rating (`ml/RANKING_SYSTEM_DEBATE.md`) produced a prioritised action plan
(`ml/RANKING_SYSTEM_ACTION_PLAN.md`) that records the rating's known weaknesses openly.

### Duel rating and round projection

Both were built evaluation-first. The duel rating fits `P(A kills B) = sigmoid(s_A - s_B + beta.x)` jointly for all
players by weighted MAP with an exponential time decay and a prior mean that depends on the team's HLTV rank at the
player's first match. It is evaluated walk-forward and then once on a lockbox, against a **context-only baseline**
(strengths fixed to zero), with the gain reported with a standard error clustered by map. Tuning variants are
selected by a rule fixed in advance. The round projection is an exact score process (first to 13, overtime in
six-round segments) driven by an antisymmetric ridge-logistic round-win model, compared with two baselines and a
paired match bootstrap; `compare` refuses to compare evaluations that did not score identical test maps.

## Leakage prevention

Leakage is treated as the main way these models could look good and be useless. The mechanisms, by layer:

| Layer | Mechanism | Where |
|---|---|---|
| Features | Every history aggregate uses data strictly before `match_datetime`; ranking snapshots are joined with `snapshot_date < match_date` | SQL in `ml/map_prediction_model/`, `player_strength_metric_observations.sql.template` |
| Features | Raw timestamps may not enter the model matrix; only approved transforms (`*_days_since_last_match`, `*_30d/90d/180d…` windows, `*_asof` snapshots) pass | `enforce_temporal_feature_policy` in `train_map1_model.py` |
| Evaluation | Rolling out-of-time folds; fold builder asserts no future rows in training | `docs/evaluation_protocol.md`, `train_map1_model.py` |
| Calibration | Calibration folds are match-aware, so no match straddles a calibration split | `build_match_aware_calibration_splits` |
| Scope | Pre-veto only: no feature uses the veto sequence of the match being predicted | v2 design (`v2_config.py`) |
| Rating | Expected-value models are fitted on data before the cut-off with a left-sided time search; the validation label is the *next* match's result | `expected_models.py`, `experiments/eval/` |
| Lockbox | The final window is scored once; a write-once guard fires on a second look; the decision rule is pre-registered | `experiments/eval/LOCKBOX_PREREGISTRATION_TEMPLATE.md` |
| Duel features | A context feature must be fixed before the duel's outcome and be antisymmetric between the two players; a swap test enforces it. This caught leaking features (armour and equipment read at the kill tick, "attacker blind" recorded only for the killer) | `player_duel_rating/duel_extraction.py`, `tests/test_player_duel_rating_extraction.py` |
| Duel evaluation | Without the lockbox flag the data is cut at the lockbox start before any work, so no lockbox row can reach a fit | `player_duel_rating/evaluation.py` |
| Projection | Nothing after round 12 enters a halftime feature; a test rewrites every later stamp and checks the halftime columns are unchanged | `map_round_projection/halftime_dataset.py` |
| Match winner features | Every history feature goes through one as-of join that only sees strictly earlier calendar days, so two matches on one day see the same team values; ranking snapshots are taken strictly before the day; the lineup is the *expected* one (the players of the team's most recent earlier match), never the realised lineup | `prematch_features/asof_join.py`, `prematch_features/map_features.py` |
| Match winner ratings | The Bradley-Terry and Elo fit for day D uses games with `day < D`; each day is fitted from a cold start on canonically ordered games, so the result does not depend on row order or on which other days are requested | `team_rating/bradley_terry.py`, `team_rating/elo.py` |
| Match winner strengths | A duel strength used for day D is the latest as-of date on or before D, and a fit at date T uses duels before T only | `prematch_features/duel_strengths.py` |
| Match winner history | A predicted past day uses the registered model with the latest fit cut on or before the first day of that day's month, so a model never scores days it was trained on; training rows are matches before the model's fit cut | `match_winner_model/versions.py`, `model.py` |

A mechanical point worth noting: where regular expressions appear (the temporal feature policy), they run over
column names defined by the SQL schema, a closed vocabulary, not over free text.

## Feature parity between training and serving

A model trained on one definition of a feature and served with another silently degrades. The map-prediction code
closes that gap in several independent ways.

```mermaid
flowchart LR
  SQL[SQL RETURNS TABLE contract<br/>f_map_prediction_scoring_features] --> FC[derived feature contract<br/>+ feature_contract_hash]
  SQL --> TV[training views<br/>join labels onto the same frame]
  SQL --> SF[scoring function<br/>called by the service]
  FC --> TR[trainer]
  PRE[preprocessing.py<br/>shared contract + hash] --> TR
  PRE --> INF[inference]
  TR --> META[sidecar metadata +<br/>MLflow version tags]
  META --> INF
  INF -->|"missing / reordered / mistyped / hash mismatch"| FAIL[hard failure]
```

1. **One feature definition.** The feature frame is computed by one SQL function family. The training views join their
   labels onto a materialised copy of that frame instead of recomputing it, and the migration that did this states
   that the emitted columns are byte-for-byte what the scoring wrappers emit.
2. **The SQL signature is the contract.** `feature_contract.py` parses the `RETURNS TABLE` clause of the scoring
   function; training derives its feature list from it, and inference validates the fetched frame against the same
   schema (column order and dtype compatibility). Silent `NaN` back-filling of missing required features was removed.
3. **A shared preprocessing contract** (`preprocessing.py`) is versioned and hashed. The hash, the feature-contract hash
   and the feature-profile hash are stored in the model's sidecar metadata and as MLflow model-version tags. Inference
   requires exact equality with the training report and fails fast on missing or mismatched metadata.
4. **Runtime package gate.** The registry loader compares the active Python environment with the package versions
   recorded as tags on the model version before loading it, so a model trained with one scikit-learn is not loaded
   under another.
5. **Numerical parity harnesses.** When feature SQL is rewritten for speed, SQL harnesses compare old and new
   formulations cell by cell on bounded samples (tolerance `1e-9` for numerics, exact for the rest), including
   negative controls. The header of the as-of global-priors harness records an exact match on 32 points and 182 rows
   in a run on 9 July 2026.
6. **CI.** `map_prediction_feature_parity.yml` runs `tests/test_feature_contract.py` on every change under `ml/`;
   `map_prediction_ci.yml` additionally runs the package tests, a remote-MLflow register/promote/load end-to-end test and
   a dependency gate.

One nuance, found while writing this page: since April 2026 the check for *unexpected extra* columns was deliberately
removed from `validate_required_feature_columns` ("allow wider scoring frames for inference"). A model must still find
every column it was trained on, in order, and the fetched SQL frame must still match the full function schema, but a
model no longer rejects additional columns. The README text and one test
(`test_validate_required_feature_columns_detects_missing_extra_and_order`) still describe the old strict behaviour and
fail today; the contract above is what the code enforces.

### Thin history is a first-class modelling constraint

The ingested match history spans roughly four to five months at the time the constraint was documented (about
4,900 matches, 24 January to 1 June 2026, around 38% of teams unranked; see
`ml/map_prediction_model/docs/data_history_constraints.md`). Consequently "all-time" features are only
medium-horizon, per-team rates are noisy, and cold start is common. The design answers with Bayesian smoothing toward
leakage-safe global priors, explicit missing-value indicators (so an unranked team is a signal, not an "average"
team), and a popularity-baseline comparison that quantifies how much the model improves on the prior.

## Model release and retraining

This section describes the map-prediction models and their MLflow registry. The match winner model has its own cadence,
gates and registry, described in [Match winner model](#match-winner-model).

```mermaid
flowchart LR
  A[Airflow DAG<br/>Mondays 08:00 UTC] --> B[validate dependencies<br/>in container]
  B --> C[retrain_job: one run per v2 target]
  C --> D[DQ gates, rolling backtest,<br/>calibration, slices, baselines]
  D --> E[register new version<br/>in Staging]
  E --> F[release bundle per target:<br/>go / no_go + reasons]
  F --> G{operator confirms<br/>and bundle says go?}
  G -- no --> H[stay in Staging]
  G -- yes --> I[promote_v2_model.py<br/>Staging to Production]
  I --> J[(rollback keeps previous version)]
  C --> K[mirror reports to object storage]
```

- **Schedule.** A weekly Apache Airflow DAG (`ml/airflow/dags/map_prediction_retraining_dag.py`) runs the retrain in a
  container built from `ml/map_prediction_model/Dockerfile`, so the pinned scientific stack never collides with
  Airflow's own Python. A GitHub Actions workflow remains only as a manual break-glass path. The platform's current
  Airflow stack loads `pipeline/dags` only and runs no MLflow server, so this DAG needs an Airflow installation that
  mounts it and an MLflow server of your own.
- **One run per target** registers one new registered-model version per target in MLflow, tagged with the contract
  hashes, run id and training time. Lineage is queryable through `runs:/<run_id>/…` sources.
- **Gates produce a go/no-go bundle** per target (`reports/v2_release_bundles/<target>/`): data quality, label
  freshness (at most 168 hours), rolling backtest, primary metric no worse than production, calibration
  (expected calibration error at most 0.05, maximum calibration error at most 0.2, and no more than a 0.005 increase
  versus production), slice guardrails (no critical slice may regress by more than 0.01 log loss), a drift gate on
  total-variation distance and new-category rate, a temporal-stability gate, a benchmark gate against `logit`, and an
  informational (optionally mandatory) popularity-baseline gate. A failed gate sets `gate_decision=no_go`.
- **Promotion is manual and double gated.** Scheduled runs never promote. Promotion needs an operator's explicit
  confirmation, a single target, and a bundle that allows it; the promote script itself refuses on `no_go`. The
  release workflow defaults to a dry run, and overriding failed gates requires a written reason that is archived.
  Rollback restores the previous registry version.
- **Serving.** `service_app.py` (FastAPI) exposes `/predict/team-pick/unordered-v2`, `/predict/team-pick/ordered-v2`,
  `/predict/leftover-v2`, plus `/health`, `/ready` (checks dependencies, schema, model source and a database probe),
  `/metrics`, a Prometheus endpoint and a delayed-label endpoint for post-hoc performance tracking. Models are
  resolved from the registry stage; local artifact fallback is a break-glass option off by default. Best-of-1
  requests receive a typed `not_applicable` response. A PySide6 desktop client uses the same service.
- **Least privilege.** Inference connects with a read-only database role; training uses a separate role; a
  retired-family route returns a typed error rather than a stale prediction.

## Match winner model

The match winner model answers a different question from the map-prediction models: not "which maps will be played"
but "who wins". For every scheduled match it produces the probability that team 1 wins the series and, for every map
of the active map pool, the probability that team 1 wins that map. The probabilities are made **before the veto**, so
they do not depend on which maps are eventually picked. Each probability is published for three predictors side by
side: `model`, and two deliberately simple references, `rank` (HLTV world rank only) and `elo` (Elo rating only).
The references make it possible to see what the model adds over information anyone can read off a ranking page.

It is built from four packages:

| Package | Role |
|---|---|
| `ml/team_rating/` | Time-decayed Bradley-Terry team rating on rounds won, refit as of every requested day from games strictly before it, optionally with team-by-map offsets; plus an Elo history |
| `ml/prematch_features/` | Source frames of a cut day, the strictly-before as-of join, map results, rating histories, duel strengths and the match- and map-level feature build |
| `ml/match_winner_model/` | The model, the daily and monthly jobs, the gates, the model registry and the publication of results |
| `ml/match_predictions_api/` | A read-only HTTP API over the published tables |

### Inputs and features

All features are differences between team 1 and team 2, computed as of a day D (for a scheduled match, the day the job
runs; for a past match, its own day):

- **Team rating.** The Bradley-Terry rating (`bt`) comes from a binomial model of rounds won with an exponential
  time decay (half-life 60 days) and a ridge prior. On a map, the team-by-map offset is added (`bt_map`). The level is
  pinned so that ratings sum to zero over the teams of a fit, which means "relative to the average team seen so far"
  and is not comparable across days. The rating variance enters as an interaction term (`x_var`), and the rating's
  effective number of maps (`n_eff`) feeds the sufficiency rule below.
- **Duel strengths of the expected lineup.** The expected lineup is the set of players on the first map of the team's
  most recent earlier match. The mean and the maximum of their [duel-rating](#duel-rating-and-round-projection)
  strengths are features (`duel_mean`, `duel_max`), with an indicator for a missing value (`duel_mean_na`). The
  published tables record the lineups and whether the lineup differs from the team's HLTV roster.
- **Map form and veto behaviour.** A smoothed map win rate (`mapwr`, prior of 2 wins in 4 maps) and smoothed ban and
  pick shares (`banshare`, `pickshare`, a small count prior) per team and map, from matches before D.
- **References only.** `lrd`, the log-rank difference with a fixed rank for unranked teams, and an "unranked" indicator
  for the rank reference; the Elo difference for the Elo reference.

The **active map pool** as of D is every map with at least 5% of all veto actions of the matches in the 30 days before
D.

### Model structure

1. **Map model.** An antisymmetric logistic regression: `P(team 1 wins) = sigmoid(w . x / scale)` with no intercept,
   each feature divided by its standard deviation on the training rows and not centred, an L2 penalty (`C = 1`), and
   every training row used in both orientations (`(x, y)` and `(-x, 1 - y)`). Swapping the teams therefore gives
   exactly `1 - p`, apart from rounding. The same code serves the map model, the pool and map-free models of the
   series model, and the two references; only the feature list differs. A row with a missing feature gets no
   prediction instead of an imputed one.
2. **Series model.** Maps of one series are not independent, so a series-level random effect is used:
   `logit P(team 1 wins a map | eps) = a * eta + eps`, with `eps ~ N(0, sigma^2)` shared by every map of the series.
   `eta` is the logit of the uniform mean, over the active-pool maps, of a pool map model's probability. The best-of-1,
   3 and 5 laws are applied given `eps` and integrated with 15-node Gauss-Hermite quadrature. `a` and `sigma` are
   fitted by maximum likelihood on earlier series whose every map winner is known from a demo. A match with no
   active-pool map falls back to a map-free model (rating and duel features only) and is flagged `series_fallback_b4`
   in the published row.
3. **References.** Rank-only and Elo-only logistic models, one per level (map and series), fitted on the same rows.

### When a match gets no prediction

A fixture is published with `status = no_prediction` and a reason instead of a guessed number. The reasons are
`unknown_team` (the feed gave no team id), `unknown_format` (best-of is not 1, 3 or 5; series level only),
`insufficient_team_history` (a team has no Bradley-Terry rating as of the day, or `n_eff` below 1) and
`insufficient_lineup_strength` (too few expected-lineup players with a duel strength). Two further reasons are decided
per predictor after scoring: `no_active_pool_and_no_fallback` (the series model has neither an active-pool map nor a
fallback probability) and `insufficient_team_history` for the Elo reference when a team has no Elo rating yet. The same
rule decides training rows: a row that fails it is neither trained on nor scored. The configured lineup-strength
threshold is 0, so `insufficient_lineup_strength` does not currently fire.

### Training cadence: daily job and monthly fit

| Job | Schedule (Airflow DAG) | What it does |
|---|---|---|
| `daily` | `match_winner_daily`, 06:00 every day, after the run that fills `upcoming_matches` has succeeded | Reads the sources before day D and the scheduled matches, recomputes ratings and features, predicts the scheduled matches with the production model, re-predicts the days since the last stored run (each past match as of its own day with the model of its month), runs the gates, stores the intermediate results in the artifact store and publishes the tables |
| `fit-monthly` | `match_winner_fit_monthly`, 07:00 on the first of the month | Fits a candidate on matches before the first day of the month, evaluates it and the production model on the same rows of the previous full month, applies the not-worse gate, stores the candidate and a gate report. It never promotes |
| `promote` | manual command | Makes a stored model the production model, but only if its stored gate report passed; writes a JSON file into the registry directory that is committed to git |
| `backfill`, `parity`, `gc` | manual commands | Daily computation over a date range with one publication at the end; the code-parity check; retention of the artifact store |

The DAG definitions are in `pipeline/dags/match_winner_daily.py` and `pipeline/dags/match_winner_fit_monthly.py`. Whether
they run on a schedule in any live deployment is not something the repository can show. The CLI is
`python -m match_winner_model <command>` from `ml/`; its exit codes are 0 (ok), 1 (the job could not run), 2 (invalid
configuration) and 3 (a gate failed, nothing published). It runs from a git checkout or from a delivered release tree,
and records the code's commit with the stored results: the checkout's `HEAD`, or the `commit` of the release's
`release.json`.

### Gates

Gates are fail-closed: a failure stores the gate report and publishes nothing, except staleness, which only withholds
the scheduled-match predictions. Thresholds are in the model configuration (`match_winner.yaml`; `ml/match_winner_model/config/match_winner.example.yaml`
is the example).

| Gate | Fails when | Effect |
|---|---|---|
| `staleness` | the latest played match in the inputs is more than 3 days before the as-of day | scheduled-match predictions are withheld; ratings and history are still published |
| `row_count_drop` | input matches, maps or veto rows are more than 1% fewer than in the previous stored run | nothing published, exit 3 |
| `missing_share` | more than 10% of scheduled matches have an unknown team, or more than 25% of expected-lineup players have no duel strength | nothing published, exit 3 |
| `sanity` | a probability is missing or outside [0, 1], `p(team 1) + p(team 2)` differs from 1 by more than `1e-12`, or a key is repeated | nothing published, exit 3 |
| `not_worse` | the candidate's log loss on the evaluation month is worse than production's by more than 0.002, at series or map level | the candidate cannot be promoted; `fit-monthly` exits 3 |
| `code_parity` | production code, run on a frozen slice of earlier data, differs from stored reference predictions by more than 0.001 in probability or 0.0001 in log loss, or scores different rows | exit 3; run on demand with `parity` |

`p(team 2)` is computed independently, as the same model on the swapped orientation, so the sanity gate also checks the
antisymmetry of what is published. The frozen slice and its reference predictions used by `code_parity` are kept
outside the repository.

### Registry and artifact store

Every job stores its outputs in a content-addressed, write-once artifact store on S3-compatible object storage
(`common/src/cs_platform_common/artifact_store/`): an input snapshot of the source frames, the rating history, the
feature set, the prediction set, each fitted model as a JSON file, and each gate report. A version's identifier is
derived from its content and its inputs, files are written reproducibly so a rerun on the same inputs gives the same
identifiers, and every pulled file is checked by size and SHA-256. Endpoint, bucket and keys come from configuration and
environment, not from code defaults.

The model registry is a set of small JSON files, one per promoted model, in the directory the model configuration names
(`registry_directory`) and committed to git: content id, SHA-256 digest of the model, release number, aliases (`production`), a reference to the passing gate
report, and the evaluation metrics. Promotion is therefore a reviewable commit, not a state change in a tracking
server. This is a different mechanism from the MLflow registry of the map-prediction models.

### Publication

The daily job publishes six tables into one Postgres schema, with `SELECT` granted to a read-only role:

| Table | Grain |
|---|---|
| `team_rating_history` | day by team: rating, variance, effective maps, rating configuration hash |
| `team_map_offset_history` | day by team by map: the team's map offset |
| `match_winner_predictions` | as-of day by match by predictor: series probability, status, reason, flags, lineups, outcome once played |
| `map_winner_predictions` | as-of day by match by map by predictor: map probability, whether the map was in the active pool, status, outcome once played |
| `match_winner_model_versions` | one row per promoted model: release, fit cut, metrics, aliases |
| `match_winner_publication` | one row per as-of day: data day, model release, publication time, gate results |

The six tables are replaced in a single transaction (built as staging tables, then swapped), so a reader sees the
previous publication or the new one, never a missing or half-filled table. Table constraints enforce that a
probability exists exactly when the status is `predicted`, that a reason exists exactly when it is not, that
probabilities lie in [0, 1], and that an outcome exists only for a played match. Transient database errors are retried;
any other failure rolls back and leaves the previous publication in place.

### Predictions API

`ml/match_predictions_api/` is a small FastAPI application that only reads the published tables. Every route is a `GET`
and requires an API key in the `x-api-key` header (the key is checked with a constant-time comparison, must be at least
32 characters, and is read from the environment); the generated documentation routes are switched off so nothing
answers without the key. The database is read through a read-only role in read-only transactions with a statement
timeout.

| Route | Returns |
|---|---|
| `/health` | The latest publication row, or 503 if nothing has been published |
| `/matches/upcoming` | Unplayed matches of the latest as-of day, with series and map rows for every predictor |
| `/matches/{hltv_match_id}` | The latest prediction of a match while it is unplayed, plus its rows from played days; 404 for an unknown match |
| `/predictions/history?from=...&to=...&predictor=...` | Rows of played matches whose as-of day lies in a range of at most 366 days, optionally one predictor; 422 for a bad range |
| `/teams/{team_hltv_id}/rating?date=...` | A team's rating on its latest day at or before the date (latest overall without a date) and that day's map offsets; 404 for an unknown team |

The service is packaged with a Dockerfile in the same directory.

## Results as reported in the repository

All figures below are quoted from committed reports; none were produced for this page. They are **offline,
out-of-time backtests or validation runs, not live performance**: the repository contains no record of live
prediction accuracy.

### Map prediction: rolling backtest versus a popularity baseline

Source: `ml/map_prediction_model/reports/v2_release_bundles/<target>/backtest_report.json` and `model_card.md`,
generated 9 July 2026 (rolling folds of 600 training / 120 test matches; training data starts 24 January 2026).
Lower is better for both log-loss columns.

| Target | Best model | Folds | Backtest mean log loss | Popularity baseline | Improvement | Expected calibration error | Max calibration error |
|---|---|---|---|---|---|---|---|
| `team_pick_unordered_v2` (binary) | `gbt` | 38 | 0.3242 | 0.4053 (global) / 0.4058 (per team role) | 0.0811 | 0.0077 | 0.0710 |
| `team_pick_ordered_v2` (multiclass) | `rf` | 38 | 1.3557 | 1.9031 (global) / 1.9061 (per team role) | 0.5474 | 0.0193 | 0.1819 |
| `leftover_v2` (multiclass) | `rf` | 41 | 1.6476 | 1.9162 (leftover frequency) | 0.2686 | 0.0010 | 0.1257 |

In the unordered target the positive rate is about 14% (one of seven maps), which is why the baseline's log loss is
low in absolute terms; the relevant comparison is the margin. In all three targets the model beats the baseline in
every bundle's own `beats_baseline` field, and calibration is inside the configured limits.

**The same bundles record a `no_go`.** The failing gates are the primary-metric, calibration (delta check),
slice and registry-reference gates, with the reason "production or baseline report missing": these bundles were
generated without a production comparison report and without a registered candidate version, so the
comparison-dependent gates cannot pass. They show the gate mechanics working as designed; they are not a verdict
that the models are poor. An earlier committed registry export
(`reports/v2_registry_evidence/registry_evidence.json`, 18 May 2026) lists versions 4, 1 and 3 of the three models in
`Staging` and cross-checks them against bundles whose decision was `go` with "manual promotion review required".

### Match winner: one evaluation month per promoted model

Source: the registry files of the seven promoted releases. Each records the series-level log loss
of the promoted model on one evaluation month (the full month before its fit cut), the same measure for the rank-only
and Elo-only references, and the production model of that time when there was one. All seven gate reports are recorded
as passed; release 1.6.0 carries the `production` alias. Lower is better; a coin flip scores 0.6931.

| Release | Evaluation month | Model | Previous production | Elo only | Rank only |
|---|---|---|---|---|---|
| 1.0.0 | 2026-02 | 0.6025 | none | 0.6454 | 0.6469 |
| 1.1.0 | 2026-03 | 0.6222 | 0.6332 | 0.6566 | 0.6493 |
| 1.2.0 | 2026-04 | 0.5789 | 0.5832 | 0.6208 | 0.6328 |
| 1.3.0 | 2026-05 | 0.6090 | 0.6094 | 0.6419 | 0.6568 |
| 1.4.0 | 2026-06 | 0.6428 | 0.6428 | 0.6580 | 0.6502 |
| 1.5.0 | 2026-07 | 0.6164 | 0.6171 | 0.6446 | 0.6559 |
| 1.6.0 | 2026-08 | 0.5769 | 0.5787 | 0.6097 | 0.6580 |

In every recorded month the model has a lower log loss than both references (by 0.015 to 0.043 against Elo and by
0.007 to 0.081 against rank). Read these numbers with the following limits:

- **The candidate has seen the month it is scored on.** The monthly fit trains on all matches before the first day of
  the current month, which includes the evaluation month, so the model and reference columns are in-sample for that
  month. The "previous production" column is the only out-of-sample score, and the model's margin over it is small
  (at most 0.011, and below 0.001 in three of the six months that have a comparison), which is what the not-worse gate (tolerance 0.002) is
  designed to allow. The gate protects against regressions; it is not evidence of accuracy.
- **Each model is judged on one month.** The registry holds no match counts, no confidence intervals, no calibration
  curve and no map-level scores, so the differences between months (0.58 to 0.64) cannot be separated from sampling
  noise on the evidence in the repository.
- **No live record.** The published tables keep the outcome of each played match next to its prediction, which would
  allow live scoring, but no such scoring is committed.

### Player rating: ordering validated, prediction weak

Source: `ml/experiments/eval/VALIDATION_ORDERING_HLTV3.md` (rating contract `550312aa`, as-of 3 June 2026) and
`ml/experiments/eval/RESULTS.md`.

- Rank correlation of established players' overall rating with a recomputed HLTV Rating 3.0: Spearman 0.727
  (1,079 players; 0.741 using a trailing 90-day window). The report's verdict is that the ordering tracks external
  truth.
- Predicting the player's *next-match* team win from their as-of rating: AUC 0.545 in cross-validation and 0.524 on
  the lockbox. That is a hard, noisy task (one player is a tenth of a team), and the report states it plainly rather
  than rounding it up.
- Team-level held-out backtest (rating difference of the five players into a logistic regression): AUC 0.5595,
  log loss 0.6861, Brier 0.2466 on 1,852 test maps.
- Negative result kept: a precision-weighted pooling of components was tested through the same harness and rejected
  (paired AUC change -0.0028, significant), so the simpler fixed weights stay
  (`precision_mu_harness_comparison_report.md`).
- The components are correlated: combat-opening 0.63, combat-trading 0.44, combat-clutch 0.41, utility roughly
  independent (`cross_component_correlation_report.md`), which is why the overall uncertainty uses a
  covariance-aware term rather than adding variances in quadrature.
- Documented weaknesses (`RANKING_SYSTEM_DEBATE.md`): a strength-of-schedule bias against top-tier players, a
  frozen window in early versions, and a leaderboard view that originally sorted on the mean instead of the
  conservative score.

### Duel rating and round projection

The planning specification (`docs/planning/duel_rating_verdict_round_projection_spec.md`) records the **first
evaluation of the duel rating as a failure**: duel log loss 0.645979 against 0.646006 for the context-only baseline,
i.e. no gain from player strengths, with calibration error 0.042 against a 0.02 limit. Two investigations traced it
to three context features that leaked the duel's outcome and to an over-flexible prior; the features were redefined
(antisymmetric, pre-duel) and the evaluation was rebuilt with clustered uncertainty. In the investigation the
repaired model reached a map-level AUC of about 0.66; that number is from the investigation notes quoted in the
specification, and the final selected-variant and lockbox verdict are not committed to the repository.
The round projection has no committed evaluation results.

## Caveats a reviewer should know

- **Evidence of live use is thin.** The code and reports prove a rigorous offline process; they do not prove a
  model currently serves traffic or how it performs against real outcomes.
- **History is short** (months, not years), which limits per-team features and makes backtests small and noisy.
- **Backtest folds are not independent.** Test windows of 120 matches are adjacent, but the 600-match training
  windows overlap heavily, so fold metrics are correlated; the mean is a fair summary, not an independent sample.
- **The match winner model has no held-out evaluation report in the repository.** Its evidence is the per-month
  registry metrics above (in-sample for the candidate, one month per model, series level only). Its duel-strength
  inputs inherit the open verdict of the duel rating, and the training history starts in mid-February 2026, so the
  rating and map-form features rest on a few months of games.
- **Scheduled matches depend on a feed outside the repository.** The model reads upcoming matches from the
  `upcoming_matches` table, filled by an HLTV ingestion step that is not part of the public repository, so the daily
  job cannot be run end to end from this repository alone. The match winner packages have tests under `ml/tests/`,
  but no dedicated CI workflow.
- **Expected, not announced, lineups.** A prediction uses the lineup of the team's previous match; when a team fields
  different players the prediction does not know it (the published row only flags a difference from the HLTV roster).
- **Some documentation is stale** relative to the code: for example the retraining config still names GitHub Actions
  as the scheduler although the Airflow DAG is the active one, and the top-level ML guide still says "three
  submodules" and calls the rating "TrueSkill-based" although it is a per-component Kalman filter.
