# Duel rating verdict and second-half round projection — plan

Spec: `duel_rating_verdict_round_projection_spec.md` (same directory).
Status: refined with the user (2026-11-23).

Research and evidence: two investigations of 2026-11-22 and a Gold V2 profile.

## Approach

Three capability areas, each built on what exists:

| Module (capability) | New or changed | Owns |
|---|---|---|
| `cs_platform_common.match_format` | new (shared package) | CS2 competitive format: half and overtime lengths, rounds to win, side-swap rounds, side of a round, legal final score |
| silver `round_numbering` | changed | imports the shared format instead of private constants; identical output |
| `player_duel_rating.duel_extraction` | changed | pre-duel armour, two-sided blindness, best-gun equipment, helmet removed, reads `damage_events` and `flash_events`, rules version bump |
| `player_duel_rating.config` | changed | schema version 2, feature vocabulary, selection-rule section, new shipped dates and grid |
| `player_duel_rating.evaluation` | changed | clustered interval of the gain, interval rule, in-sample gain, context-only calibration, strength spread, grid evaluation with selection |
| `player_duel_rating.pipeline` | changed | writes the strength history of every run |
| `player_duel_rating.strength_history` | new | reads a run's strength history as of a day (owner of the file format) |
| `map_round_projection.config` | new package | strict versioned YAML, hash, no defaults |
| `map_round_projection.halftime_dataset` | new | Gold V2 → halftime map table, second-half round table, halftime rosters, exclusions, snapshot id |
| `map_round_projection.score_process` | new | exact distribution of remaining rounds, overtime and winner from halftime score and per-side round probabilities |
| `map_round_projection.round_win_model` | new | regularised antisymmetric logistic model of per-round win probability |
| `map_round_projection.evaluation` | new | split, baselines B0 and B1, metrics, report, paired comparison with match bootstrap |
| `map_round_projection.__main__` | new | CLI `evaluate`, `compare` |

**Reused, not copied:**
- the OVH lake access, the DuckDB connection builder and the weapon price table (`cs_platform_common`);
- the duel rating's configuration pattern (strict schema, `version`, hash, exit codes 2/1) and output pattern (atomic
  directory per hash, Parquet metadata);
- silver's round-numbering rules, moved to the shared module rather than copied.

**Second implementation of an existing capability, with its reason.** The map-prediction package's exposure model
already predicts remaining rounds. It is not reused because:
- it is computed from the player-grain dataset of the frozen legacy gold (ends 2026-05-27);
- it is coupled to the kills model's feature contract;
- it gives only a point estimate.

The projection is the planned replacement when the kills model moves to Gold V2 (later epic). Until then both exist,
and the projection's concept page says so.

## Performance budgets

| Budget | Value | Source |
|---|---|---|
| Duel cold extraction, full history, with `damage_events` and `flash_events` | 12 min (unchanged); cache hit < 10 s | the duel rating epic's budgets; investigation measured +8 s read and +15 s join on four months |
| One duel walk-forward evaluation, four dates plus ranking quality | 10 min on GPU | proposed; confirmed in the R1 trial |
| Duel grid evaluation | wall time below the sum of its variants' single evaluations (variants share the extraction and run in parallel) | proposed |
| Projection dataset build from Gold V2, full history, cold | 4 min (measured 2 min 55 s twice, 2026-11-24, 17,352 maps; the first design, reading each table in turn, took 5 min 30 s to 5 min 36 s) | measured in T6; budget is the measurement with headroom for network variance |
| Projection fit, scoring and report, full history | 2 min on CPU | proposed |
| `compare` with the configured bootstrap draws | 1 min | proposed |

## Waves and tasks

### Wave 1 — independent foundations

**T1 — Shared match format**
- Objective: one shared definition of the CS2 competitive format, used by silver.
- Scope:
  - New stdlib-only module in the shared package:
    - regulation half length 12, rounds to win 13;
    - overtime half 3, overtime segment 6 won at 4;
    - `is_side_swap_round`, the side a team plays in round n given its first-half side, and `legal_final_score`.
  - Silver's round numbering imports it and deletes its private copies.
  - Docs: the game-constants documentation gets a "Match format" section, including the gold YAML pair
    (`regulation_half_length_rounds`).
- Exclusions: no gold change; no other silver behaviour change.
- Acceptance: the shared tests pass; silver's four round-numbering test files pass unchanged; no private copy of the
  constants remains in silver.
- How to test:
  - Implementer tests: unit tests from the rules (swaps before 13, 28, 34, 40; sides in rounds 1, 12, 13, 25, 27,
    28, 34; legal scores 13-11, 16-14, 19-17 and illegal 13-12, 14-12, 12-10). TDD not needed: small, and the rules
    are the spec.
  - Review focus: silver output identical (a pure move); the module stays stdlib-only.

**T2 — Duel context features fixed before the outcome**
- Objective: remove the outcome leakage from the duel table.
- Scope:
  - Pre-duel armour (pair armour damage of the round instance up to the kill, added back, capped at 100).
  - `blindness_difference` from `flash_events` (killer minus victim; replaces `attacker_blind`).
  - Best-gun equipment for both players; `helmet_difference` removed.
  - Extraction reads `damage_events` and `flash_events` under the window and rejected-map rules, and they enter the
    snapshot id.
  - Bump the extraction rules version.
  - Configuration schema `version` 2: vocabulary change, rejection message naming replacements; shipped feature
    list updated.
  - Module docstring restates the orientation rule.
  - Docs: features, rule, versions, known limitations of the duel rating.
- Exclusions: no change to fit, ranking or evaluation; no fix of the small defects listed in the spec.
- Acceptance: spec criteria 1–4.
- How to test:
  - Implementer tests, TDD warranted (exact expected values, easy to get subtly wrong), at the extraction seam with
    fixture silver:
    - the swap test over all features;
    - armour 100 → 40 by the killer restores to 100, while armour lost to a third player stays lost;
    - blindness windows (flash ends before the kill → 0; victim blind → −1);
    - best gun on both sides;
    - vocabulary rejections;
    - cache invalidated by the version bump.
  - Review focus: the swap test really covers every feature; the damage join is scoped to the round instance;
    cold-extraction time on real silver within budget (measure once, record in the task).

**T3 — Duel evaluation report: gain with uncertainty**
- Objective: the report shows whether the strengths add anything, with uncertainty.
- Scope:
  - Map-clustered standard error and 95 % interval of the duel log-loss gain, per date and pooled.
  - `beats_context_only` by the interval rule.
  - In-sample gain per fit.
  - Context-only calibration error and bins.
  - Fitted-strength sd (players above a configured duel count) next to the prior sd.
  - New acceptance check `rating beats context-only`; `evaluation.min_top20_from_top30_teams` accepts `null`
    (report only, no gate); report version bump; Markdown sections.
  - Docs: evaluation section.
- Exclusions: grid evaluation (T5); dates (T5).
- Acceptance: spec criterion 5.
- How to test:
  - Implementer tests at the `evaluate` seam with synthetic duel tables: planted signal → interval above 0 and
    beats true; no signal → beats false; weak prior → in-sample gain above out-of-sample gain.
  - Hand-computed clustered SE on a three-map fixture.
  - `min_top20_from_top30_teams: null` reports the count without a pass/fail check; a number still gates.
  - Review focus: clustering key is the map (`match_id, map_partition`), not the duel; the lockbox flag is still
    respected by every new number.

**T4 — Strength history output and reader**
- Objective: downstream code can get any player's strength as of a day.
- Scope:
  - `run` (and every grid variant) writes the strength history: every fitted player, every as-of date, with
    uncertainty, duel count, unranked-prior flag, hash and snapshot.
  - The manifest lists the file.
  - New reader capability `strength_history` with these rules:
    - it returns values from the latest as-of date on or before the day;
    - it returns `u` of that date for unseen players;
    - it returns nothing before the first date;
    - it rejects a foreign hash.
  - Docs: outputs section.
- Exclusions: publication unchanged.
- Acceptance: spec criterion 7.
- How to test:
  - Implementer tests at the run seam (fixture duels, two dates) and reader tests: between dates, before first
    date, unseen player, foreign hash, tampered file.
  - Review focus: strengths in the history are on the same scale as the fit (not re-anchored per listed set); file
    size on the full history.

### Wave 2 — tuning machinery and projection foundations

**T5 — Duel grid evaluation, selection rule, new dates** (depends on T3)
- Objective: tuning is one reproducible command with a pre-declared choice.
- Scope:
  - `evaluate --grid`: all variants on the walk-forward dates, one extraction per distinct extraction setting,
    variants in parallel, never the lockbox.
  - Selection table (gain, interval, calibration, map AUC, top-20, hashes) and the chosen variant by the
    configured rule (calibration and map-AUC guardrails, then pooled duel log-loss, tie by hash).
  - Shipped configuration:
    - walk-forward `first_as_of` 2026-03-31, step and horizon 30 (dates 03-31, 04-30, 05-30, 06-29; horizons end
      at the lockbox start, no gap);
    - lockbox 2026-07-29 to 2026-09-27 (dates 07-29, 08-28);
    - ranking dates weekly 2026-03-31 to 2026-07-28 (`ranking.last_as_of`), 18 dates;
    - grid `prior_strength` {10, 30, 100} × `half_life_days` {90, 180};
    - `min_top20_from_top30_teams: null` (reported, not gating; user decision 2026-11-23).
  - Docs: running and evaluation sections.
- Exclusions: scoring the lockbox (run task R1).
- Acceptance: spec criterion 6; the shipped configuration validates and yields exactly the four walk-forward and two
  lockbox dates.
- How to test:
  - Implementer tests at the command seam on fixture data: selection follows the rule, including the guardrail
    drop and the tie-break; lockbox rows absent from every grid fit; date generation for the shipped configuration.
  - Review focus: no path from `--grid` to the lockbox; variants share one extraction.

**T6 — Projection package and halftime dataset** (depends on T1)
- Objective: a clean map-level halftime dataset from Gold V2.
- Scope:
  - Package skeleton: config schema with `version`, hash, exit codes; CI workflow with an explicit test list, like
    the duel rating's.
  - `halftime_dataset`:
    - read `fact_map_outcome`, `fact_team_round` and `fact_player_round` (rounds 1–12) through the shared lake
      access, Gold V2 prefix from configuration;
    - halftime score, A/B orientation by team key, second-half side, world-rank features, label `R`, second-half
      round rows with sides;
    - halftime rosters via the round's team slot;
    - the four exclusion rules with counts;
    - snapshot id (highest Delta commit per table).
  - Measure the cold build on the full history and amend the budget in this plan.
  - Docs: new concept page (data part).
- Exclusions: model, score process, evaluation.
- Acceptance: spec criterion 10; measured build time recorded.
- How to test:
  - Implementer tests at the dataset seam with fixture Gold V2 tables: one map per exclusion rule, an overtime map,
    a substitution after halftime (not in the roster), a team without a world rank; expected rows written by hand.
  - Review focus: nothing after round 12 enters a feature; orientation is deterministic.

**T7 — Score process** (depends on T1)
- Objective: exact, consistent outcome distributions from a halftime state.
- Scope:
  - A pure public function from the halftime score, A's second-half side and A's per-side round win probabilities
    to: the distribution of `R`, P(overtime) and P(A wins).
  - Regulation and overtime per the shared format; tail cut below 1e-9.
  - Vectorised over maps.
- Exclusions: fitting.
- Acceptance: spec criterion 9.
- How to test:
  - Implementer tests, TDD warranted, from closed forms:
    - 12-0 at p = 0.5;
    - 6-6 minimum 7;
    - symmetry under team exchange: swapping the halftime scores, the sides and the probabilities (each p → 1 − p)
      swaps the winner probability and keeps the `R` distribution;
    - mass sums to 1;
    - p = 1 gives a point mass;
    - overtime side order checked against the shared side rule.
  - Review focus: overtime side alternation; numerical stability near p = 0 or 1.

### Wave 3 — the projection model

**T8 — Round model, baselines, evaluation and comparison** (depends on T6, T7, T4)
- Objective: an evaluated projection with baselines and an A/B path.
- Scope:
  - `round_win_model`: antisymmetric regularised logistic regression on second-half rounds; feature vocabulary
    `map_side`, `halftime_score_difference`, `world_rank_difference` (log, with unranked flags),
    `duel_strength_difference` (mean of halftime roster via the T4 reader, with unrated shares); regularisation
    chosen on the validation window, then refit on train plus validation.
  - Baselines B0 (empirical per halftime score, mixed with B1 at a configured weight) and B1 (map × side only).
  - Metrics per the spec; the split from configuration, test window scored once per configuration.
  - Report JSON and Markdown; test-window predictions.
  - `compare` with paired match bootstrap, refusing mismatched splits or map sets.
  - Docs: concept page (model, evaluation, outputs).
- Exclusions: serving, MLflow, scheduling.
- Acceptance: spec criterion 11.
- How to test:
  - Implementer tests at the `evaluate` and `compare` seams with fixture Gold V2 and a fixture strength history:
    - report fields and baselines present;
    - a planted side advantage is recovered;
    - the duel-strength feature reads the latest earlier date;
    - `compare` refuses different splits;
    - the bootstrap interval covers a known difference on a fixture.
  - Review focus: no test-window row reaches fitting or regularisation choice; antisymmetry (P_A + P_B = 1).

## Run tasks (follow-ups blocked by the epic: after the epic review and merge; label `run`)

**R1 — Duel rating verdict** (re-scopes the earlier duel-rating follow-up; depends on T2, T3, T4, T5)
- Trial: one `evaluate` with the shipped configuration on the new dates (walk-forward only). Record:
  - time per stage and GPU use;
  - the gain and its interval, calibration (expected ≤ 0.02 after T2), in-sample gain, map AUC and top-20.

  Report to the user.
- Full run, only after the user approves it on the trial's numbers:
  1. `evaluate --grid`; the selection rule names the chosen variant.
  2. Score the lockbox once with `--lockbox` for the chosen hash.
  3. Record the verdict on the epic.
  4. If the verdict passes and a write account exists, `publish` (a separate user approval).
  5. Then `run` the chosen configuration with weekly as-of dates 2026-02-02 to 2026-09-28 for R2.
- Output: the duel-rating run's artifact directory (outside the repository).
- Completion check: one lockbox report tagged with the chosen hash, stating pass or fail per threshold.

**R2 — Round projection verdict** (depends on T8 and R1)
- Trial: `evaluate` with a configuration whose test window is the validation window (no real test window), to
  measure time and see first numbers against B0 and B1. Report to the user.
- Full run, after the user's approval:
  1. `evaluate` on the real split with the features without duel strength (M1).
  2. If R1 passed: `evaluate` with `duel_strength_difference` (M2) on R1's strength history.
  3. `compare` M2 against M1; the A/B rule decides.
  4. Record the verdict on the epic.
- Output: the round-projection run's artifact directory (outside the repository).
- Completion check: the test-window reports exist once per configuration, and the comparison report exists if M2
  ran.

## Smoke scenarios (run once on the integration branch, before the epic review)

No scenario reads data dated on or after 2026-07-29 (duel lockbox and projection test window).

1. **Duel evaluation on the repaired features.** `evaluate` (walk-forward, two dates, window ending 2026-05-31) on
   real silver, `cuda`.
   - Expected:
     - the extraction rebuilds once (new rules version) and contains the three new features and no
       `helmet_difference`;
     - the report has the gain interval, in-sample gain, context-only calibration and strength spread.
   - Performance: cold extraction within 12 min; evaluation within its budget scaled to two dates.
2. **Grid evaluation.** `evaluate --grid` with `prior_strength` {10, 30} on the same two dates.
   - Expected: one extraction (cache hit), a selection table with both hashes and the variant the rule names.
   - Performance: wall time below the sum of two single evaluations.
3. **Strength history.** `run` over four weekly dates ending before 2026-07-29.
   - Expected: the history holds every fitted player for each date; the reader returns strengths for the halftime
     roster of a real map from those dates and `u` for an unseen player.
4. **Projection evaluation.** `evaluate` on real Gold V2 with features `map_side`, `halftime_score_difference`,
   `world_rank_difference` and a split whose test window is 2026-05-29 to 2026-07-28.
   - Expected:
     - exclusion counts no higher than the full-history profile (23 maps without a clean first half, 18 with an
       illegal final score);
     - a report with model, B0 and B1 on every metric;
     - test-window predictions written.
   - Performance: dataset build and fit within their budgets.
5. **Projection A/B.** Repeat scenario 4 with `duel_strength_difference` from scenario 3's run (dates covering the
   smoke test window), then `compare`.
   - Expected: a paired comparison with intervals.
   - Performance: `compare` within 1 min.

T1 changes no behaviour (a pure move of silver's rules), so it has no smoke scenario; silver's round-numbering tests
are its check.

## Wave check and full check (user decision 2026-11-23; the repository has no `TESTING.md`)

- **Wave check:**
  - `ml`: the duel rating CI gate list (`GATE_TESTS` of `player_duel_rating_ci.yml`) plus the new projection gate
    list;
  - `common`: `python -m pytest -q`;
  - `silver`: the four `test_round_numbering*.py` files.
- **Full check:** the CI workflows `player_duel_rating_ci.yml`, `common.yml`, `silver-pipeline-tests.yml` and the new
  projection workflow, with ruff and mypy as configured there.
- A `TESTING.md` may be added by T6, with the user's approval of its sections.

## Risks

- **The repaired rating still does not beat context-only** after tuning. That is a result: R1 records a failing
  verdict, and R2 runs M1 only.
- **The independence assumption of the score process** may lose to B0 on the remaining-round distribution. That is
  also a result. The report shows it, and a later version can add state dependence (for example, the score
  difference within the second half).
- **Gold V2 `team_world_rank` coverage** (86.6 % of rows) makes the rank feature partly missing; the unranked flags
  carry it.
- **Parallel sessions** commit to `main` and epic branches. The orchestrator
  fetches and checks refs before merging.
