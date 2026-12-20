# Player duel rating — specification

Status: agreed (2026-11-01), amended 2026-11-02 after the wave 1 findings. Plan: `player_duel_rating_plan.md` next to this file.
Related: `ml/RANKING_SYSTEM_DEBATE.md` (strength-of-schedule bias of `player_strength_v1`), `ml/RANKING_SYSTEM_ACTION_PLAN.md`.

## Problem Statement

We need one number per player that says how strong that player is **in combat** on a given date, so that all
professional players can be ranked on a single list. The current ranking (`player_strength_v1`) puts very good
players from tier-2 and tier-3 teams near the top. Its expected-value model conditions on the player's own team
strength and on the opponent's team strength, so a player who dominates weak opposition is compared against a low
bar and is credited in full. The ranking therefore cannot tell a tier-1 player from a tier-3 player who farms weak
opponents.

HLTV Rating 3.0 does not solve this either: it rates a single map, adjusts only for the opponent's equipment, and
does not weigh the strength of the opposition. HLTV publishes no standing player ranking; its yearly Top 20 is an
editorial list.

The previous system was also slow to train, and its tuning constants were spread across code, which makes
experiments costly. The decisions below may change once evaluation results are in, so experimenting must be cheap.

## Solution

A new rating, **player duel rating**, built only from kills in the demos we have parsed:

- Every kill is a duel won by the killer against the victim. The model is
  `P(A kills B) = σ(s_A − s_B + β·x)`, where `σ` is the logistic function, `s_A` and `s_B` are the players'
  strengths and `β·x` is the **context**: duel circumstances that are not the player's merit (equipment, armour,
  side and map, numbers advantage, blindness, bomb state, kills after the round was already decided).
- The opponent's strength enters through `s_B`, at player level. Killing a strong player is worth more than killing
  a weak one, and this propagates through the whole player network, so tier-3 stars land below tier-1 players
  without any hand-set penalty.
- For a given **as-of date D**, all strengths are fitted **jointly** from all kills before D, with older kills
  down-weighted by a half-life. Every refit re-values old kills against current opponent estimates, so early
  misestimates do not persist in other players' ratings.
- A player with little data starts from a **prior** derived from the HLTV world rank of their team at their first
  match in the data: `prior_mean = a + b·log(team_rank)`, with one constant `u` for unranked teams. `a`, `b`, `u`
  are fitted from data; the prior's strength comes from configuration. Its influence fades as duels accumulate.
- The published list is ordered by a conservative score `s − k·uncertainty`, rescaled to a 0–100 display scale,
  and shows only players who meet the eligibility rule.
- Everything that may change after evaluation lives in one YAML configuration. An experiment is a configuration
  change and a rerun, never a code change.
- The pipeline is built for speed: one pass over silver into a cached compact duel table, a vectorised fit that runs
  on GPU (or CPU), and independent as-of dates and configuration variants run in parallel.
- The new rating runs **alongside** `player_strength_v1`. Replacing it is a later decision based on evaluation.

## User Stories

1. As an analyst, I want one combat-strength number per player for a chosen date, so that I can compare any two
   players on one scale.
2. As an analyst, I want killing a strong opponent to count more than killing a weak one, so that players who
   dominate weak opposition are not ranked above players who compete at the top.
3. As an analyst, I want tier-1, tier-2 and tier-3 players in one ranking, so that I do not maintain separate lists
   per tier.
4. As an analyst, I want the rating to measure combat only (kills and deaths in duels), so that utility usage,
   in-game leadership and grenade damage do not distort it.
5. As an analyst, I want grenade, molotov, incendiary, C4, Zeus, smoke, flashbang and unknown-weapon kills excluded, so
   that only aim duels count.
6. As an analyst, I want suicides, team kills, world deaths and round-1 knife kills excluded, and kills of restarted
   or aborted rounds handled by one explicit rule, so that the duel data contains only genuine duels.
7. As an analyst, I want maps quarantined in `dq_rejected_maps` or flagged `map_incomplete` excluded with the same
   policy Gold v2 uses, so that the rating and Gold v2 agree on which maps count.
8. As an analyst, I want a kill made with a rifle against a pistol to earn less than the reverse, so that eco frags
   do not inflate a rating.
9. As an analyst, I want numbers advantage, armour, side and map, blindness, bomb state and kills after the round
   was decided accounted for as context, so that the rating credits skill rather than circumstance.
10. As an analyst, I want the player's own team strength and the opponent team's rank kept out of the context, so
    that the model does not repeat the bias of `player_strength_v1`.
11. As an analyst, I want each death to lower the victim's strength as much as a kill raises the killer's, so that
    dying is accounted for symmetrically.
12. As an analyst, I want the ranking for date D computed only from kills before D, so that a historical ranking
    shows what was knowable at that date.
13. As an analyst, I want recent kills to weigh more than old ones through a configurable half-life, so that the
    rating follows current form.
14. As an analyst, I want a new player's starting strength to depend on the HLTV rank of their team, so that duels
    against newcomers are valued sensibly before data accumulates.
15. As an analyst, I want the starting strength's influence to fade as the player's duels accumulate, so that a
    weak player in a top team or a strong player in a weak team ends up where their results put them.
16. As an analyst, I want the prior's parameters fitted from data rather than set by hand, so that the team-rank
    mapping reflects real strength differences.
17. As an analyst, I want old kills re-valued whenever a player's strength estimate changes, so that a player who
    was over-rated at first does not leave inflated ratings among the opponents who killed them.
18. As an analyst, I want every strength reported with its uncertainty, so that I can tell a well-measured player
    from a barely observed one.
19. As an analyst, I want the list ordered by a conservative score, so that players with little data cannot top the
    list on a few good maps.
20. As an analyst, I want strengths on a 0–100 display scale, so that the numbers are easy to read.
21. As an analyst, I want only players with enough recent maps and a recent match on the published list, so that
    retired or barely seen players do not appear.
22. As an analyst, I want strengths computed for all players, eligible or not, so that every opponent's strength is
    known when valuing duels.
23. As an analyst, I want to see per player the number of duels, maps and the date of the last match behind the
    rating, so that I can judge the evidence.
24. As an analyst, I want a history of rankings at a regular interval, so that I can follow a player's trajectory.
25. As an analyst, I want players identified by SteamID and displayed with their HLTV identity and name, so that the
    list is readable and consistent with the identity rules of the platform.
26. As an ML engineer, I want every tunable value (half-life, prior strength, context features, excluded weapons,
    conservative factor, eligibility thresholds, evaluation windows, acceptance thresholds, data locations, device)
    in one YAML configuration, so that an experiment needs only a configuration change and a rerun.
27. As an ML engineer, I want the configuration validated before any computation, with no defaults in code, so that
    a missing or wrong field fails fast and loudly.
28. As an ML engineer, I want the configuration to carry a version field, so that its schema can evolve without
    renaming files.
29. As an ML engineer, I want every output tagged with a hash of the configuration that produced it, so that
    results from different variants never mix and each ranking is reproducible.
30. As an ML engineer, I want to run a grid of configuration variants with one command and get a comparison table,
    so that tuning does not need manual bookkeeping.
31. As an ML engineer, I want the silver read once into a cached duel table that is reused while the data and the
    context feature list are unchanged, so that changing the half-life or the prior does not re-read silver.
32. As an ML engineer, I want the fit to run on GPU when one is configured and on CPU otherwise, with the same
    results within a tolerance, so that I can use the fastest hardware available without changing code.
33. As an ML engineer, I want consecutive as-of dates warm-started from the previous fit, so that a history of
    rankings is cheap to compute.
34. As an ML engineer, I want independent as-of dates and configuration variants to run in parallel, so that a full
    evaluation finishes quickly.
35. As an ML engineer, I want experiments to write only to an experiment output location and never to the published
    tables, so that experiments do not block or disturb production.
36. As an ML engineer, I want a separate publish step that writes a chosen configuration's ranking to the rating
    store, so that publication is deliberate.
37. As an ML engineer, I want the published rating stored under its own rating version beside `player_strength_v1`,
    with `current`, `current_ranked` and `history` views in the same style, so that both systems can be compared
    and consumers can switch later.
38. As an ML engineer, I want performance budgets (preparation, single-date fit, full evaluation) written down from
    measured data and checked in smoke runs, so that the pipeline does not become slow again unnoticed.
39. As an ML engineer, I want the pipeline to read silver and the team rankings directly, so that it does not depend
    on Gold v2 landing on `main`.
40. As an evaluator, I want walk-forward evaluation: for each as-of date D at a configured step, fit on data before
    D and score what happens in a configured horizon after D, so that the rating is judged on the future it did
    not see.
41. As an evaluator, I want a lockbox period at the end of the data that no tuning ever touches and that is scored
    once, so that the final verdict is not overfitted.
42. As an evaluator, I want duel-level log-loss and calibration (predicted vs observed win rate per probability
    bin), so that I know the strengths are measured correctly.
43. As an evaluator, I want map-level outcome prediction (AUC, log-loss) from team strength built from the five
    players' strengths, so that I know the rating is useful beyond single duels.
44. As an evaluator, I want comparisons against a context-only model, `player_strength_v1`, a
    "higher HLTV-ranked team wins" predictor and HLTV Rating 3.0 weighted by opponent strength, so that I know
    whether the new rating adds value.
45. As an evaluator, I want to know how many of our top-20 players come from top-30 teams, under the old and the new
    system, so that I can see whether the tier-2/3 bias is gone.
46. As an evaluator, I want the tier-2/3 players who ranked high in the old system listed with their new positions,
    so that I can review the change case by case.
47. As an evaluator, I want week-to-week rank movement of the top 50 measured, so that I know the ranking is stable
    rather than noisy.
48. As an evaluator, I want sensitivity of the top 20 to the half-life and the prior strength reported, so that I
    know how much the result depends on those choices.
49. As an evaluator, I want the fitted context weights reported with their signs, so that I can check they make
    sense (rifle beats pistol, numbers advantage helps, a blind attacker loses more often).
50. As an evaluator, I want our year-end ranking compared with the HLTV Top 20 of that year when our demos cover the
    whole year, so that I have an external reference. With the current coverage (2026-01-24 to 2026-06-30) this
    comparison is not applicable.
51. As an evaluator, I want acceptance thresholds read from the configuration and fixed before the lockbox is
    scored, so that the verdict is pre-registered.
52. As an evaluator, I want a report per evaluation run tagged with the configuration hash, so that every verdict
    traces to its exact settings.

## Implementation Decisions

### Scope of data
- Source: silver `kill_events`, `round_events` (including `map_incomplete`) and `dq_rejected_maps`, read with DuckDB from the Delta lake. Production silver
  is on the OVH bucket; local MinIO is the development value. The bucket, prefix and endpoint come from
  configuration; credentials come from the secret store, with no fallback in code.
- Only maps we have demos for are used. HLTV Rating 3.0 never enters the model; it is used only as an evaluation
  baseline.
- Kill hygiene and the duel extraction rule (REC). It replaces "same as Gold v2 `int_kills_clean`" wherever the two
  differ; Gold v2 has no round-reset handling. The rule:
  - no suicides, no team kills, no `WORLD` weapon, no round-1 knife kills;
  - rounds in silver `round_events` only (round scope; no warm-up round 0);
  - of the attempts of a round, keep the final one and the aborted attempts after live round 1; drop the pre-live
    attempts;
  - cut everything up to the last restore burst (5 or more `World` suicides at one tick);
  - keep the last death per victim;
  - a kill must satisfy `tick >= round_start_tick`, with no upper window;
  - kills after the round outcome was decided (tick after round end) are kept and flagged `round_decided`;
    `data.post_round_kills` (`keep` or `drop`) decides whether they stay.
  On top of that, the weapons listed in configuration are excluded: C4, HE grenade, molotov, incendiary and inferno
  damage sources, plus the non-aim residue Zeus, smoke grenade, flashbang and the `Unknown` weapon. Matching is exact
  and case-insensitive on the silver `weapon` spelling (`HE Grenade`, `Molotov`, `Incendiary Grenade`, `C4`,
  `Zeus x27`, `Smoke Grenade`, `Flashbang`, `Unknown`); `inferno` is kept as a damage-source token although silver
  has no such row today.
  - Evidence: against HLTV player-map kills and deaths on 8,645 maps REC matches 98.09 % (round scope alone 92.16 %;
    the earlier first-death rule 73.82 %, which keeps the restore suicide while dropping the real duel). The duel
    count is about 1.66 million, with a valid alive count on 99.99+ % of duels.
  - The rule uses `round_start_tick`, not `round_start_count`, which is NULL on 99.8 % of silver rows.
- Rejected maps: the same exclusion Gold v2 applies (`gold_rejected_maps_keys`): every `dq_rejected_maps` row whatever
  its `rejection_reason` (unwindowed read; previously only `blank_clan_identity`), and every map with a
  `round_events` row where `map_incomplete` is true (previously these maps were kept).
- Keys follow the data-model invariants: every map- or round-grain operation keys on `match_id, map_partition`
  (plus `round_num`). Players are keyed by `player_steam_id`.
- Team HLTV world rank as of the match date comes from `fact_team_rankings` in the HLTV metadata store, read directly
  from the VPS Postgres (read-only; host, port, database, schema and table in `data.team_rankings`; credentials from
  the secret store, with no fallback in code). The snapshot rule is fixed, not configurable: the latest snapshot
  strictly before the match date. The prior of a player whose team has no rank at their first match is the
  constant `u`; a rank from a later snapshot is not used (no future information). Only 35.5 % of players have a
  ranked team at their first match, so `u` applies to about two thirds of the players; the sensitivity to it is
  reported in the comparison task (T8). How a player's team HLTV id is resolved per map from silver or identity tables is
  settled by the first investigation task; the existing rating's resolution logic is the starting point.

### Modules (named by capability)
- **Duel extraction**: reads silver once per data snapshot, applies hygiene, exclusions and rejected maps, derives
  context features and writes a compact columnar duel table (integer player indices, `float32` features, integer
  day) to a cache keyed by data snapshot and the extraction part of the configuration.
  - Numbers advantage is derived from kill order within each round (alive count per team before the kill).
  - `round_decided` marks a kill after the round outcome was decided (tick after round end).
  - The victim's equipment comes from the victim inventory snapshot (best weapon held), the killer's from the kill
    weapon; armour and helmet from both sides; `attacker_blind` and `is_bomb_planted` from the event.
- **Duel strength fitting**: given the duel table, a configuration and an as-of date, fits player strengths, context
  weights and prior parameters `a`, `b`, `u` jointly by weighted maximum a posteriori (logistic likelihood,
  time-decay weights `0.5^(age_days / half_life_days)`, Gaussian prior per player, small ridge on context weights).
  - Optimiser: L-BFGS on a vectorised sparse formulation in PyTorch; `device` (`cuda` or `cpu`) and `dtype`
    (`float32` or `float64`, shipped `float64`: a float32 fit does not reach an equivalent solution) from
    configuration.
  - Uncertainty: Laplace approximation using the diagonal of the Hessian (no matrix inversion).
  - Warm start from a previous fit is supported.
  - The scale is anchored so the mean strength of eligible players is 0; the display scale and the conservative
    factor `k` come from configuration.
- **Ranking**: applies the eligibility rule (minimum maps within a window, maximum days since the last match) and
  produces the ordered list with strength, uncertainty, conservative score, display score, duel and map counts,
  last-match date and identity.
- **Duel rating evaluation**: walk-forward over as-of dates, horizon and lockbox from configuration; computes the
  metrics and baselines listed in the user stories and writes a report tagged with the configuration hash.
- **Rating publication**: writes a selected configuration's history to the rating store (Postgres `hltv_ml`) under
  a new rating version and creates `current`, `current_ranked` and `history` views. It has its own staged-swap
  writer; the design of the `player_strength_rating` publisher is kept, its code is not reused (see the plan).
- **Entry point**: one command with `run`, `evaluate` and `publish` operations, plus grid expansion for
  experiments.
- Reused: the identity tables and the team-rank as-of logic. DuckDB lake access and the staged-swap publisher are
  implemented anew, for the reasons in the plan (secret fallbacks and MinIO-only defaults in `duckdb_access`; a
  publisher bound to the player-strength views and columns). `player_strength_v1` is not modified.

### Public interface (the test seam)
- `run(config) -> ranking history` (as-of dates from configuration).
- `fit(duels, config, as_of) -> strengths, uncertainties, context weights, prior parameters`.
- `evaluate(config) -> evaluation report`.
- Configuration: one YAML document with a `version` field, validated by a typed schema before any work. Sections:
  `data` (lake location, excluded weapons, window, `team_rankings` source with host, port, database, schema and
  table and no credentials, `post_round_kills` as `keep` or `drop`), `model` (half-life, context features including
  `round_decided`, prior source and strength), `optimizer` (device, `dtype`, iterations, tolerance), `ranking`
  (conservative `k`, display scale, eligibility), `evaluation` (step, horizon, explicit `lockbox_start` and
  `lockbox_end` dates, acceptance thresholds), `output` (absolute experiment output location, outside every
  repository). Initial values: half-life 90 days, eligibility 20 maps within 180 days and a match within 60 days,
  `k = 1.0`, `dtype` `float64`, `post_round_kills` `keep`, evaluation step 30 days, horizon 30 days, lockbox
  2026-05-01 to 2026-06-30, calibration error below 2 percentage points, at least 16 of the top 20 from top-30
  teams. All of these are configuration values, not decisions fixed in code.
- Evaluation dates: usable demo coverage is 2026-01-24 to 2026-06-30 at the time of writing (July and August are
  thin because 3,511 parsed maps are not in silver yet). The lockbox is the explicit period 2026-05-01 to
  2026-06-30; the walk-forward and the tuning use data before 2026-05-01.
- The configuration hash covers the whole validated configuration; the data snapshot identity is recorded beside it.

### Performance
- Silver is read once per data snapshot; changing fit, ranking or evaluation settings reuses the cached duel table.
- No Python loops over rows, duels or players in the hot path.
- As-of dates and variants are independent units of work and run in parallel; the GPU must not sit idle waiting on
  data loading.
- Performance budgets for extraction, a single-date fit and a full walk-forward evaluation are set in the plan from
  the investigation task's measurements, and the smoke checks verify them.

## Testing Decisions

- Tests exercise behaviour through the three public operations (`run`, `fit`, `evaluate`) and the configuration
  loader, never internal helpers. Expected outcomes come from planted ground truth in synthetic data, not from the
  code under test.
- **`run(config)`**: small synthetic silver tables (`kill_events`, `round_events`, `dq_rejected_maps`) and a small
  team-ranking table standing in for the Postgres source, in in-memory DuckDB, with players of planted strength. Assertions:
  - the ranking order follows the planted strengths;
  - excluded weapons, team kills, suicides, round-1 knife kills and rejected maps do not affect the result;
  - eligibility rules decide who is listed;
  - outputs carry the configuration hash;
  - an invalid configuration is rejected before any computation.
- **`fit`**: generated duels from known strengths and known context weights. Assertions:
  - strengths and context weights are recovered within tolerance;
  - older duels have less influence (half-life);
  - the prior dominates only for players with few duels;
  - re-fitting after new evidence lowers an initially over-rated player and the opponents credited for killing them;
  - CPU and GPU results agree within tolerance (GPU test skipped where no GPU is present).
- **`evaluate`**: synthetic data with a known true model. Assertions:
  - calibration error is near zero;
  - the rating beats the context-only baseline;
  - a fit for date D never reads data on or after D;
  - the lockbox is excluded from any tuning pass.
- Performance is not asserted in unit tests; it is checked in the epic's smoke runs on real data against the
  budgets.
- Prior art: `dashboards/tests/test_evidence_views_player_rank_asof.py` (real SQL against hand-written in-memory
  DuckDB fixtures, expectations derived from the fixture rows); the `ml/tests` suite of `player_strength_rating`
  for config-hash and publication patterns.
- Test data lives in the tests as small builder functions; each negative case is the valid case with one change.

## Out of Scope

- Utility, grenades, flashes, in-game leadership and any non-duel contribution.
- Damage without a kill, and per-component ratings (opening, trading, clutch, sniping). Candidates for a later
  version.
- Matches without parsed demos, and HLTV Rating 3.0 as a model input.
- A Gold v2 kill mart (`fact_kill`) or any other Gold v2 change.
- Modifying, replacing or decommissioning `player_strength_v1`; repointing dashboards or the agent to the new
  rating.
- Scheduling the rating in Airflow; it follows a positive evaluation verdict.
- Second-half performance prediction.
- Known gaps in the source data, not solved by the extraction and tracked outside the epic: rounds duplicated across
  demo parts that both start at tick 0, 83 maps; NULL `event_id` on about 904k kill rows, which
  makes the same-tick tie-break non-deterministic; round-reset handling in Gold v2.

## Further Notes

- First task: a bounded investigation that measures the duel volume (kills per period), the demo coverage dates,
  team-rank coverage, how a player's team HLTV id is resolved per map, and the runtime of `player_strength_v1`, and
  records them under the artifacts root. The plan's performance budgets and the feasibility of the HLTV Top 20
  comparison depend on these numbers.
- The top-20 threshold (16 of 20 from top-30 teams) is reviewed after the first full run and fixed before the
  lockbox is scored.
- Implementation adds a concept page for the duel rating to the docs in the same change as the code.
- Development GPU: an NVIDIA GPU with 16 GB. GPU availability on the batch host is not verified; the CPU path must stay
  usable wherever the pipeline runs.
