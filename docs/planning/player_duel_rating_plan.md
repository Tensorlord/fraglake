# Player duel rating — plan

Spec: `player_duel_rating_spec.md` (same directory). Status: draft for refinement (2026-11-01), amended 2026-11-02 after wave 1.
Research notes and measurements: kept outside the repository.

## Approach

A new package `ml/player_duel_rating/`, independent of `player_strength_v1`, built in layers that each own one
capability:

| Module (capability) | Owns |
|---|---|
| `config` | typed YAML schema with `version`, validation, configuration hash, grid expansion |
| `duel_extraction` | silver `kill_events` + `round_events` + `dq_rejected_maps` + team ranks (VPS Postgres `fact_team_rankings`) → compact cached duel table |
| `duel_strength_fit` | `fit(duels, config, as_of)`: weighted MAP logistic model, prior, Laplace uncertainty, CPU/GPU |
| `ranking` | eligibility, anchoring, conservative and display scores, ordered list with identity |
| `pipeline` | `run(config)`: as-of dates, warm start, parallel units, experiment outputs tagged with the hash |
| `evaluation` | `evaluate(config)`: walk-forward, lockbox, metrics, baselines, report |
| `publication` | writes a chosen run to Postgres `hltv_ml` under a new rating version, with views |
| `__main__` | CLI: `run`, `evaluate`, `publish`, grid expansion |

Configuration lives in a `duel_rating.yaml` file (`ml/player_duel_rating/config/duel_rating.example.yaml` is the example; version is a field, not part of the name).
Tests live in `ml/tests/test_player_duel_rating_*.py`.

Reused, not copied: the team-rank as-of join pattern from `player_strength_metric_observations.sql` and the identity
tables.

Implemented anew, because reuse would couple the new code to `player_strength_v1` internals and a shared module
was not extracted (two capabilities, each with a reason):

- **DuckDB lake access and S3 secret setup** (`duel_extraction.py`, not `ml/player_strength_rating/duckdb_access.py`).
  `duckdb_access.py` defaults the MinIO secret in code (a `getenv` of `MINIO_SECRET_KEY` with a literal fallback, with a default
  access key and Postgres password as well), which breaks the rule that code provides no secret fallback, and its S3
  secret is MinIO-only (`USE_SSL false`, path style, fixed region), while the duel rating also reads the OVH lake over
  HTTPS with credentials from the environment.
- **Staged-swap publisher** (`publication.py`, not `player_strength_rating/publish.py`). The existing publisher ties the
  swap to the player-strength history table and its published column list, drops the player-strength views of the
  schema on every swap (`CASCADE`), defaults the database credentials in code (`NEON_USER`/`NEON_PASSWORD`) and needs
  pandas and psycopg2, which this package does not carry. Its design (staging table, one-transaction swap, bounded
  retry of transient connection errors) is kept.

A possible follow-up, not part of this plan: extract a shared lake connector without secret fallbacks that both
`player_strength_rating` and `player_duel_rating` use.

Dependencies: PyTorch (CUDA build on the development machine, CPU wheel in CI), DuckDB, NumPy, PyArrow, PyYAML.
They are declared in a requirements file owned by the package. The RTX 5070 Ti needs a CUDA 12.8+ PyTorch build;
the system Python currently has `torch 2.12.0+cpu`.

## Performance budgets

Set from task 1's measurements (T1 note, section 11) and approved by the user. Every budget is checked in the smoke
scenarios.

| Budget | Value |
|---|---|
| Cold extraction of the full history (read silver, build the duel table) | 12 min; a cache hit takes under 10 s |
| Single as-of fit on GPU, converged, float64 only | ceiling 60 s, target 15 s |
| Full walk-forward evaluation of one configuration on GPU | 6 min at a 30-day step, 15 min at a weekly step |

The CPU path has no ceiling; its time is recorded only. The fit runs in float64 (T1 section 10: a float32 fit does
not reach an equivalent solution), so the budgets are float64 budgets.

## Waves and tasks

### Wave 1

**T1 — Investigation: data volume, coverage and runtime baseline** (no code in the repository)
- Objective: measure what the plan's budgets and the extraction design depend on.
- Scope:
  - kills per month after hygiene and exclusions, total duels, distinct players;
  - demo coverage dates (first and last match date, gaps);
  - team-rank coverage: share of player-maps whose team has an as-of HLTV rank;
  - how a player's team HLTV id is resolved per map from silver or identity tables, with null rates;
  - victim weapon availability from `victim_inventory_snapshot` (null and empty rates);
  - feasibility of the alive-count derivation from kill order (disconnects, rounds with more than 5 deaths per
    side);
  - read time of silver `kill_events` for the full history from the production bucket;
  - runtime of `player_strength_v1` (`run_duckdb_fullhistory.py`) on the same window;
  - a CUDA PyTorch build that runs on the available GPU, in a virtual environment outside the repository.
- Exclusions: no package code; no changes to silver or Gold.
- Acceptance: a research note under the artifacts root with every number above, the query used for each, the
  recommended team-id resolution, and proposed values for the performance budgets.
- How to test:
  - Implementer tests: none; every number carries the query or command that produced it, so it can be rerun.
  - Review focus: the team-id resolution choice and its null rate; whether the volume numbers make the budgets
    realistic.

**T2 — Configuration: schema, validation, hash, grid**
- Objective: the `config` module and the initial `duel_rating.yaml`.
- Scope:
  - typed schema with sections `data`, `model`, `optimizer`, `ranking`, `evaluation`, `output` and a `version`
    field, with the initial values from the spec;
  - validation before any work: missing field, unknown field, wrong type and out-of-range value are rejected with
    a message naming the field;
  - no defaults in code;
  - configuration hash over the canonical validated configuration;
  - grid expansion: a list in a marked field expands into variants, each with its own hash;
  - secrets are never part of the configuration; the lake credentials come from the secret store.
- Exclusions: no extraction, fit or CLI.
- Acceptance: loading the shipped configuration succeeds; each invalid case fails with the field named; equal
  configurations hash equally and any changed value changes the hash; a two-value grid yields two variants with
  distinct hashes.
- How to test:
  - Implementer tests: unit tests on the loader; a builder for a valid configuration and one parametrized row per
    invalid case; hash stability and sensitivity; grid expansion. No TDD needed beyond this.
  - Review focus: no default values hidden in code; the hash covers every field that changes results.

### Wave 2

**T3 — Duel extraction** (depends on T1, T2)
- Objective: the `duel_extraction` module.
- Scope:
  - one DuckDB pass over silver `kill_events` and `round_events`, with the duel extraction rule REC (below), the
    configured weapon exclusions and the `dq_rejected_maps` anti-join (`blank_clan_identity`, unwindowed). REC
    replaces "same as Gold v2 `int_kills_clean`" where they differ (Gold v2 has no reset handling, which is
    tracked separately):
    - rounds in silver `round_events` only (round scope; no warm-up round 0);
    - keep the final attempt of each round plus aborted attempts after live round 1; drop pre-live attempts;
    - cut everything up to the last restore burst (5 or more `World` suicides at one tick);
    - keep the last death per victim;
    - a kill must satisfy `tick >= round_start_tick`, with no upper window (silver `round_start_count` is NULL on
      99.8 % of rows, so it is not used);
    - post-round kills are kept and flagged `round_decided`, or dropped, as `data.post_round_kills` says;
    - evidence: REC matches HLTV player-map kills and deaths on 98.09 % of 8,645 maps (round scope alone 92.16 %,
      the earlier first-death rule 73.82 %); about 1.66 million duels, a valid alive count on 99.99+ % of them;
  - context features (equipment difference, armour and helmet difference, side × map, alive difference from kill
    order, `attacker_blind`, `is_bomb_planted`, `round_decided`), selected by configuration;
  - per player-map: team HLTV id (method from T1) and as-of team world rank, read from `fact_team_rankings` in the
    VPS Postgres through the configured `data.team_rankings` source (read-only; credentials from the secret store,
    no fallback in code); the latest snapshot strictly before the match date, and no rank from a later snapshot;
  - known gaps, tracked outside the epic and not solved here: rounds duplicated across demo parts that both start at
    tick 0, 83 maps; NULL `event_id` on about 904k kill rows, which makes the same-tick tie-break
    non-deterministic;
  - the round-reset facts (REC rule, `round_start_count` NULL, the demo-part gap) are added to the silver
    documentation, in the same change as the code;
  - output: a compact columnar duel table (integer player indices, `float32` features, integer day) plus a player
    table (SteamID, HLTV identity, name, first match date, as-of team rank at first match);
  - a cache keyed by data snapshot identity and the extraction part of the configuration hash.
- Exclusions: no fitting; no Gold v2 dependency.
- Acceptance:
  - on fixture silver, the duel table contains exactly the expected duels;
  - each excluded category (grenades, C4, Zeus, smoke, flashbang, unknown weapon, team kills, suicides, round-1 knife kills, rejected maps) is absent;
  - alive counts match a hand-computed round;
  - fixture rounds cover a backup-restore burst, a replayed round, a pre-live attempt, a post-round kill (kept and
    flagged `round_decided`, dropped under `post_round_kills: drop`) and the last-death rule;
  - a player whose team has no rank at their first match gets no rank (a later snapshot is not used);
  - every key operation includes `map_partition`;
  - a second call with the same snapshot and extraction settings reads the cache, not silver;
  - a changed fit-only setting still reads the cache.
- How to test:
  - Implementer tests: in-memory DuckDB fixtures in the style of
    `dashboards/tests/test_evidence_views_player_rank_asof.py`; one valid round builder and one negative case per
    exclusion; cache-hit test that fails if silver is read. TDD recommended: the filters are many small rules.
  - Review focus: single pass over silver; no Python per-row loops; correctness of REC, of the alive count and of
    the rejected-map anti-join; cache key covers exactly the extraction settings.

**T4 — Duel strength fitting** (depends on T2)
- Objective: the `duel_strength_fit` module.
- Scope:
  - `fit(duels, config, as_of)` returning strengths, uncertainties, context weights and prior parameters `a`, `b`,
    `u`;
  - weighted MAP logistic model with time-decay weights, a Gaussian prior per player whose mean is
    `a + b·log(team_rank)` (`u` when unranked), and a small ridge on context weights;
  - L-BFGS on a vectorised sparse formulation in PyTorch, with `device` and `dtype` from configuration; the fit runs
    in float64 as the default (T1 section 10: float32 does not give an equivalent solution);
  - a convergence rule that is rank-stable (T1 section 10: the ranking, not the last digit of the strengths, must
    stop changing), with the iteration count reported;
  - Laplace uncertainty from the Hessian diagonal;
  - warm start;
  - only duels strictly before `as_of`;
  - the package requirements file (PyTorch, DuckDB, NumPy, PyArrow, PyYAML).
- Exclusions: no data access; no ranking.
- Acceptance:
  - on synthetic duels from known strengths and context weights, recovered strengths correlate with the truth
    above a stated threshold and context weights fall within tolerance;
  - halving the half-life measurably lowers the influence of old duels;
  - the prior dominates only for low-duel players;
  - a refit after evidence that a player is weak lowers that player and the opponents credited for killing them;
  - CPU and GPU agree within tolerance (skipped without a GPU);
  - no duel on or after `as_of` affects the result.
- How to test:
  - Implementer tests: statistical recovery tests on generated data with a fixed seed; property tests for decay,
    prior and leakage. TDD warranted: this is the core numerical component.
  - Review focus: the hot path is fully vectorised; GPU memory stays bounded at the measured duel volume; the
    convergence criterion and warm start are correct; there is no silent CPU fallback when `cuda` is configured.

### Wave 3

**T5 — Ranking, `run` and CLI** (depends on T3, T4)
- Objective: the `ranking` and `pipeline` modules and the CLI `run` command, including grid runs.
- Scope:
  - eligibility rule, anchoring of eligible players' mean to 0, conservative score, display scale, ordered list
    with identity, duel and map counts and last-match date;
  - `run(config)` over the configured as-of dates, with warm start between consecutive dates and independent
    variants in parallel;
  - outputs written as Parquet to the configured experiment location, tagged with configuration hash and data
    snapshot;
  - a grid command producing one output per variant and a comparison table;
  - creates the duel-rating documentation page.
- Exclusions: no Postgres writes; no evaluation metrics.
- Acceptance:
  - on fixture silver with planted strengths, `run` lists players in the planted order;
  - only eligible players are listed;
  - outputs carry the hash;
  - an invalid configuration exits non-zero before reading data;
  - a two-variant grid yields two outputs and a comparison table.
- How to test:
  - Implementer tests: end-to-end through `run(config)` on in-memory fixtures (the top seam); eligibility edge
    cases as parametrized rows. No TDD needed; the pieces below are already tested.
  - Review focus: parallel units do not share mutable state; the GPU is fed without stalls; warm start is used
    across dates; nothing writes outside the experiment location.

### Wave 4

**T6 — Evaluation core** (depends on T5)
- Objective: the `evaluation` module and CLI `evaluate`.
- Scope:
  - walk-forward over as-of dates (step, horizon from configuration) on data before the explicit lockbox period
    (`evaluation.lockbox_start` to `lockbox_end`, 2026-05-01 to 2026-06-30), which is excluded unless explicitly
    requested;
  - duel log-loss and calibration bins;
  - map-outcome AUC and log-loss from team strength (mean of the five players);
  - the context-only baseline (strengths fixed at zero);
  - fitted context weights with signs;
  - a report (Markdown and JSON) tagged with the configuration hash;
  - acceptance thresholds read from configuration and reported as pass or fail.
- Exclusions: external baselines and ranking-quality reports (T8).
- Acceptance:
  - on synthetic data from the true model, calibration error is near zero and the rating beats the context-only
    baseline;
  - no fit for date D reads data on or after D;
  - the lockbox is excluded unless `--lockbox` is given, and scoring it is recorded in the report.
- How to test:
  - Implementer tests: synthetic known-model tests through `evaluate(config)`; a leakage test that plants a
    post-D signal and asserts it has no effect. TDD warranted for the leakage and lockbox rules.
  - Review focus: leakage boundaries; the lockbox cannot be scored by accident; the as-of loop reuses the cached
    duel table and warm starts.

**T7 — Publication** (depends on T5)
- Objective: the `publication` module and CLI `publish`.
- Scope:
  - writes a chosen run's history to `hltv_ml` under rating version `player_duel_rating`, through the staged-swap
    writer;
  - creates the views `v_player_duel_ratings_history`, `v_player_duel_ratings_current` and
    `v_player_duel_ratings_current_ranked` in the style of the existing player-strength views, filtered by
    configuration hash;
  - extends the concept page with the publication section.
- Exclusions: no change to `player_strength_v1` tables or views; no dashboard repointing.
- Acceptance:
  - publishing into a scratch schema creates the table and the three views;
  - `current_ranked` lists only eligible players in conservative order;
  - republishing the same run is idempotent;
  - `player_strength_v1` objects are untouched.
- How to test:
  - Implementer tests: against a disposable Postgres container (Docker allowed) or the existing test pattern of
    the player-strength publisher; idempotence and isolation tests.
  - Review focus: no destructive statement can reach `player_strength_v1` objects; credentials come only from the
    secret store.

### Wave 5

**T8 — Comparison baselines and ranking-quality reports** (depends on T6)
- Objective: extend `evaluate` with the external comparisons and the problem-specific checks.
- Scope:
  - baselines: `player_strength_v1` (as-of ratings from its history), a "higher HLTV-ranked team wins" map
    predictor, and HLTV Rating 3.0 weighted by opponent strength (from `player_map_performances`, used only as a
    baseline);
  - number of top-20 and top-50 players from top-30 teams in both systems;
  - the list of tier-2/3 players high in `player_strength_v1` with their new positions;
  - week-to-week rank movement of the top 50;
  - top-20 sensitivity across a configured grid of half-life and prior strength, and to the prior of players whose
    team has no rank at their first match (the constant `u` applies to about two thirds of players: only 35.5 % have
    a ranked team then);
  - the HLTV year-end Top 20 comparison is not applicable (usable coverage is 2026-01-24 to 2026-06-30); it is not
    built.
- Exclusions: no tuning decisions; no change to model behaviour.
- Acceptance: every listed comparison appears in the report on fixture data, with as-of semantics (no baseline
  uses information after D).
- How to test:
  - Implementer tests: fixture tests per comparison with hand-computed expected values; an as-of leakage test for
    each baseline.
  - Review focus: as-of correctness of the external baselines; the HLTV 3.0 baseline never feeds back into the
    model.

### After the epic (not in a wave)

The epic has one review, after the last wave and the smoke check. The expensive real-data run comes after that
review, so its results are not invalidated by review fixes. T9 is therefore a standalone task blocked by the epic.

**T9 — Evaluation run on real data** (`run` label; blocked by the released epic)
- Objective: produce the evaluation verdict.
- Scope and steps:
  1. Trial: one configuration, walk-forward on the real history excluding the lockbox. Record time per stage, GPU
     utilisation and first metrics. Report to the user.
  2. Full run, only after the user approves it on the trial's numbers: the tuning grid (half-life, prior strength,
     `k`), selection on walk-forward results, a review of the top-20 threshold with the user, then a single scoring
     of the lockbox with the chosen configuration.
- Output: reports and logs under the epic's run artifact directory (outside the repository); the verdict and the chosen
  configuration are recorded in the epic.
- Completion check: the lockbox report exists, is tagged with the chosen configuration hash, and states pass or
  fail per acceptance threshold.
- How to test:
  - Implementer tests: none new; the run uses the tested commands.
  - Review focus: the lockbox was scored once, after thresholds were fixed; the timings match the budgets.

## Smoke scenarios (run once, on the integration branch, before the epic review)

1. **Run on a recent month.** `run` with the shipped configuration restricted to one month of real silver, on
   `cuda`.
   - Expected: a non-empty ranking; every listed player meets eligibility; the duel table contains no excluded
     weapons; outputs carry the configuration hash.
   - Performance: extraction and the fit each within their budgets; the duel-table load from cache is shorter than
    the fit (it can hold only for a cache hit; a cold silver read takes minutes, a fit seconds).
2. **Cache reuse.** Rerun scenario 1 with only `half_life_days` changed.
   - Expected: silver is not read again (log and timing show a cache hit); a new output with a new hash.
   - Performance: the cache-hit overhead (data snapshot lookup plus cache read, interpreter startup excluded) is
     under 2 s on the full history (median of 5 warm runs) and always under the 10 s cache-hit budget; silver is not
     opened. (The earlier claim "total ≤ fit + 10%" cannot hold: a fit takes 4-5 s and interpreter startup ~3.8 s.)
3. **History with warm start.** `run` over 6 consecutive weekly as-of dates on the full history.
   - Expected: six rankings.
   - Performance: dates after the first need clearly fewer iterations than the first; the total stays within the
     budget.
4. **Grid.** A two-variant grid (half-life 60 and 120).
   - Expected: two outputs with distinct hashes and a comparison table.
   - Performance: variants run in parallel, so wall time is below twice the single-variant time.
5. **Evaluation.** `evaluate` with two walk-forward dates and no lockbox.
   - Expected: a report with duel log-loss, calibration, map AUC, all baselines and pass/fail per threshold.
   - Performance: within the evaluation budget, scaled to two dates.
6. **Publication.** `publish` a run into a scratch schema of the local Postgres (`127.0.0.1:5433`).
   - Expected: the three views return rows; `current_ranked` is ordered by conservative score; `player_strength_v1`
     tables are unchanged (row counts and max timestamps before and after).
7. **CPU path.** One as-of fit with `device: cpu`.
   - Expected: it completes and the results agree with the GPU run within tolerance.
   - Performance: the CPU time is recorded, to show whether a machine without a GPU is viable.
