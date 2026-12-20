# Duel rating verdict and second-half round projection — specification

Status: refined with the user (2026-11-23). Plan: `duel_rating_verdict_round_projection_plan.md` (same directory).
Related: `player_duel_rating_spec.md`, the T9 evaluation run.

## Problem Statement

We want two things from our demo data: a combat-strength rating of every professional player that we can trust, and
a prediction of how the rest of a map will go once its first half is over. Neither exists in a usable form today.

The player duel rating was built and released, but its first real-data evaluation failed and could not
say whether the rating knows anything about players. On the duel test, the fitted player strengths predicted duel
outcomes no better than the same model with every strength set to zero: log-loss 0.645979 against 0.646006, and on
the rebuilt silver 0.645958 against 0.645945, where the rating is the worse of the two. Calibration failed its limit
(0.042 against 0.02) with bins that are not monotone, and the "top players come from top teams" check failed. Two
investigations (2026-11-22) found the reasons:

- Three context features leak the outcome of the duel they describe. Armour and helmet are read at the moment of the
  kill, after the damage of that same duel, so the victim always looks poorly armoured. "Attacker blind" is recorded
  only for the killer, so its value depends on who won. The leak is what breaks calibration.
- The player strengths overfit. The prior lets two players differ by about one logit, while real players differ by
  0.11–0.17, and the fits see only 37–67 days of history. With a stronger prior the rating beats the context-only
  model on both test dates.
- The skill signal per duel is small by nature (at best 0.0013–0.002 nats). Over the ~141 duels of a map it adds up
  to a useful map-level signal (map AUC 0.66, above every baseline).
- The evaluation reports "beats the context-only baseline" on a difference far smaller than its noise, and does not
  show the in-sample gain or the context-only calibration that would have exposed both problems at once.
- The evaluation only uses data up to the end of April. Silver and Gold V2 now reach 2026-09-27, so four months of
  demos are unused and the history behind every fit is unnecessarily short.

The player second-half kills model reads the frozen legacy gold (ends 2026-05-27) and has no team-strength input. A
first step toward better player-performance predictions is a simpler map-level question that the duel rating can
actually help with: given the score and sides at halftime, how many rounds will the rest of the map take, will it go
to overtime, and who will win it?

## Solution

1. **Make the duel rating's evidence trustworthy.**
   - Every context feature describes the duel before its outcome and is defined the same way for both players.
   - The evaluation reports the strength gain with its uncertainty, the in-sample gain and the context-only
     calibration.
   - The variants of a tuning grid are evaluated on the same dates, and one is chosen by a rule fixed in advance.
2. **Reach a verdict.**
   - Move the walk-forward and the lockbox onto the full history (the lockbox becomes the last two months of data;
     the old lockbox, May–June, was never scored).
   - Tune the prior on the repaired features, score the lockbox exactly once, and record the verdict.
   - Publish the chosen run when it passes.
3. **Build the second-half round projection on Gold V2.**
   - A map-level model predicts, at halftime, the probability that each team wins a second-half round on its side.
   - An exact score process turns those probabilities into the distribution of the remaining rounds, the overtime
     probability and the map-winner probability.
   - It is judged against simple baselines on the same chronological split as the rating's lockbox. Team strength
     from the duel rating is then tested as an A/B feature.
4. **Share game rules.** The CS2 match format (regulation and overtime lengths, side swaps, legal final scores) lives
   once in the shared platform package and is used by silver and the projection.

## User Stories

### Duel rating: features

1. As an analyst, I want every duel context feature to describe the duel before it was decided, so that the rating
   is not trained on information that only exists because one player won.
2. As an analyst, I want a player's armour in a duel to be their armour before the two players exchanged damage in
   that round, so that the victim does not look unarmoured because of the shots that killed him.
3. As an analyst, I want armour damage that third players dealt earlier in the round to stay in the armour value, so
   that a player weakened before the duel is still described as weakened.
4. As an analyst, I want the helmet feature removed until a pre-duel helmet value exists, so that no feature reads the
   state after the duel.
5. As an analyst, I want blindness recorded for both players, killer minus victim, from the flash events of the
   round, so that being blind lowers a player's chance instead of appearing to raise it.
6. As an analyst, I want the equipment difference to compare the best gun of each player, so that the killer is not
   described by the weapon he happened to win with while the victim is described by his inventory.
7. As an ML engineer, I want a test that takes a duel and the same duel with the winner exchanged and requires every
   context feature to be exactly negated, so that a one-sided feature cannot come back.
8. As an ML engineer, I want the feature vocabulary of the configuration to reject the removed features by name, so
   that an old configuration fails loudly instead of silently changing meaning.
9. As an ML engineer, I want the extraction rules version bumped, so that every cached duel table built with the
   leaking features is invalidated.
10. As an ML engineer, I want the extra reads of damage and flash events to keep cold extraction within its existing
    budget, so that the repair does not make the pipeline slow.

### Duel rating: evaluation

11. As an evaluator, I want the duel log-loss gain of the rating over the context-only baseline reported with a
    standard error clustered by map, so that I can see whether the gain is larger than its noise.
12. As an evaluator, I want "beats the context-only baseline" to be true only when the 95 % interval of the gain lies
    above zero, so that a difference of 0.00001 against noise of 0.00015 is not reported as a win.
13. As an evaluator, I want the in-sample gain of every fit next to its out-of-sample gain, so that overfitting shows
    up in every report.
14. As an evaluator, I want the context-only model's calibration error and bins in the report, so that a calibration
    failure can be attributed to the context term or to the strengths.
15. As an evaluator, I want the measured spread of fitted strengths next to the spread the prior allows, so that a
    prior that is far too weak or too strong is visible in every run.
16. As an evaluator, I want to evaluate every variant of a grid on the same walk-forward dates in one command, so that
    tuning is reproducible and does not depend on hand-run loops.
17. As an evaluator, I want the grid evaluation to choose one variant by a selection rule written in the
    configuration, so that the choice is made before anyone looks at the lockbox.
18. As an evaluator, I want the selection rule to rank variants by pooled walk-forward duel log-loss and drop any
    variant that fails the calibration limit or whose map AUC is below `player_strength_v1`'s, so that duel
    accuracy is optimised without giving up the map signal.
19. As an evaluator, I want a selection table with every variant's gain, interval, calibration, map AUC and top-20
    count, so that I can review the choice.
20. As an evaluator, I want the walk-forward horizons to cover 2026-03-31 up to the day before the lockbox without a
    gap, and the lockbox to cover the last two months of data (2026-07-29 to 2026-09-27), so that the fits use the
    available history, no period between the walk-forward and the lockbox is left unscored, and the lockbox is the
    most recent unseen data.
21. As an evaluator, I want the lockbox scored only with an explicit flag and only once for the chosen configuration,
    so that its result is an honest test.
22. As the product owner, I want the top-20-from-top-30-teams count reported without gating the verdict, so that a
    face-validity check whose limit no measured configuration reached does not decide the verdict, and no threshold
    is set after seeing the lockbox.

### Duel rating: outputs and verdict

23. As a downstream modeller, I want a run to write the strength, uncertainty and duel count of every player the fit
    has seen on every as-of date, not only the eligible players, so that team strength can be computed for any map.
24. As a downstream modeller, I want a reader that returns, for a set of players and a day, the strengths of the
    latest as-of date on or before that day, and the fitted unranked prior `u` for players the fit has not seen, so
    that I can build features without knowing the run's file layout.
25. As a downstream modeller, I want the reader to refuse a run directory whose files do not belong to the requested
    configuration hash, so that features never mix runs.
26. As the product owner, I want the verdict (chosen configuration, walk-forward and lockbox numbers, pass or fail per
    threshold) recorded in the tracker, so that the decision to publish is documented.
27. As the product owner, I want the chosen run published to `hltv_ml` only after a passing verdict, so that
    dashboards and the agent never see an unvalidated rating.

### Shared match format

28. As a data engineer, I want the CS2 match format (12-round halves, first to 13, overtime halves of 3 rounds, first
    to 4 of 6 per overtime, side swaps before rounds 13, 28, 34, 40, ...) to exist once in the shared platform
    package, so that silver and the projection cannot disagree about the rules.
29. As a data engineer, I want silver's round numbering to use the shared rules without any change in its output,
    so that moving the rules is not a data change.
30. As an ML engineer, I want a legal-final-score check and a side-of-round rule from the shared package, so that the
    projection excludes impossible scorelines and plays overtime on the correct sides.

### Second-half round projection

31. As an analyst, I want, for every map at halftime, the probability distribution of the number of rounds still to
    be played, so that I know how long the map will last.
32. As an analyst, I want the probability that the map goes to overtime, so that overtime-dependent questions have
    an answer.
33. As an analyst, I want the probability that each team wins the map from the halftime state, so that the
    projection also answers who will win.
34. As an analyst, I want these three outputs to come from one score process, so that they are always consistent
    with each other (for example, no overtime probability from a 12-0 halftime).
35. As an ML engineer, I want the model to predict, per map, the probability that a team wins a second-half round on
    each side, from information available at halftime only, so that nothing after round 12 enters a prediction.
36. As an ML engineer, I want the model's features chosen by configuration from a fixed vocabulary (map and side,
    halftime score difference, HLTV world-rank difference with an unranked flag, duel-rating team strength
    difference), so that adding a feature is a configuration change and A/B variants are two configurations.
37. As an ML engineer, I want the features to be antisymmetric between the two teams, so that the probability that
    team A wins a round is exactly one minus the probability that team B wins it.
38. As an ML engineer, I want the dataset read from Gold V2 (map outcomes, team rounds, player rounds) through the
    shared lake access, with the Gold V2 prefix in configuration, so that the projection runs on any environment's
    build.
39. As an ML engineer, I want maps excluded when their first half does not total 12 rounds, when their final score is
    not a legal CS2 score, when they do not have exactly two team slots, or when they were not decided, with each
    exclusion counted in the report, so that bad maps are visible and not silently modelled.
40. As an ML engineer, I want a team's players at halftime to be the players who played for that team slot in rounds
    1–12, so that team strength uses the roster actually on the server.
41. As an ML engineer, I want team strength to be the mean duel strength of the team's halftime players as of the
    latest rating date on or before the match date, so that no future duel enters the feature.
42. As an evaluator, I want a chronological split with the test window equal to the duel rating's lockbox window, a
    validation window of the last two months before it, and training on everything earlier, so that the model is
    judged on maps it could not have seen.
43. As an evaluator, I want two baselines on every report: the empirical distribution of remaining rounds for each
    halftime score (from the training maps), and the score process with only map-and-side round probabilities, so
    that the model must beat simple, strong references.
44. As an evaluator, I want the primary metric to be the mean negative log-likelihood of the observed number of
    remaining rounds, with the overtime log-loss and calibration, the map-winner log-loss, AUC and calibration, and
    the mean absolute error of the expected remaining rounds as secondary metrics, so that both the distribution and
    its summaries are judged.
45. As an evaluator, I want a comparison command that takes two evaluation outputs on the same split and reports the
    paired metric differences with 95 % intervals from a bootstrap over matches, so that an A/B verdict does not
    depend on noise.
46. As an evaluator, I want the A/B rule fixed in advance: a feature is accepted when the interval of the primary
    metric's improvement lies above zero, so that the decision is not tuned after the fact.
47. As an ML engineer, I want every evaluation output tagged with the configuration hash and a Gold V2 snapshot id,
    and written outside the repository, so that results are reproducible and never committed by accident.
48. As an ML engineer, I want configuration errors to stop the command before any data is read, and missing lake
    credentials to stop it before any read, so that mistakes fail fast.
49. As an ML engineer, I want the projection to run on a CPU in minutes on the full history, so that it needs no GPU
    and can be rerun freely.
50. As a future maintainer, I want a concept page in the docs for the projection (data, exclusions, model, score process,
    evaluation), so that the next person does not need to rediscover it.

## Implementation Decisions

### Duel rating

- **Orientation rule (restated and enforced).** A context feature must be fixed before the duel's outcome and defined
  identically for both players; describing the duel from the other side negates it. The extraction documents the
  rule, and a swap test enforces it at the extraction seam.
- **Armour before the duel.** For each player: armour at the kill tick plus the armour damage the *other duel
  participant* dealt to them in the same round instance, from the round instance's start up to the kill tick,
  capped at 100. Damage from third players is not added back. `armor_difference` keeps its name and unit.
- **Helmet.** `helmet_difference` is removed from the vocabulary; no pre-duel helmet value exists in silver at the
  kill (0 of 149,663 zero-armour victims still have a helmet). A later version may derive it from the round's player
  state; that is out of scope.
- **Blindness.** `attacker_blind` is replaced by `blindness_difference` = killer blind minus victim blind at the kill,
  where a player is blind when a flash event of the same round instance started at or before the kill's game time
  and its duration has not yet ended. No side sign.
- **Equipment.** `equipment_difference` compares each player's best priced gun in inventory (prices from the shared
  weapon price table), for the killer as for the victim.
- **Unchanged features.** `side_map`, `alive_difference`, `is_bomb_planted` and `round_decided` keep their
  definitions (orientation verified by the investigation).
- **New silver inputs.** The extraction also reads silver `damage_events` and `flash_events`, under the same
  windowing and rejected-map rules as `kill_events`. They enter the data snapshot id.
- **Versions.** The extraction rules version is bumped (cache invalidation). The configuration schema `version` goes
  to 2; a version-1 configuration and the removed feature names are rejected with a message naming the replacement.
- **Evaluation report (report version bumped).**
  - Per section and per date: the duel log-loss gain (context-only minus rating), its map-clustered standard error
    and 95 % interval.
  - The in-sample gain on each fit's own training duels.
  - The context-only calibration error and bins.
  - The measured sd of fitted strengths for players with at least a configured number of duels, next to the prior
    sd.
  - `beats_context_only` is true only when the interval's lower bound is above zero.
- **Acceptance checks.** `max_calibration_error` (unchanged, 0.02) and `rating beats context-only` (new, by the
  interval rule) gate. The top-20-from-top-30-teams count is reported per date and section but does not gate:
  `evaluation.min_top20_from_top30_teams` accepts `null`, meaning "report only", and the shipped configuration sets
  it so.
- **Grid evaluation.** `evaluate --grid <grid.yaml>` evaluates every variant on the same walk-forward dates (never the
  lockbox), reusing one duel extraction per distinct extraction setting. It writes a selection table and names the
  chosen variant by the configured selection rule:
  - drop every variant that fails the calibration limit or whose map AUC is below `player_strength_v1`'s;
  - rank the rest by pooled walk-forward duel log-loss;
  - break ties by the configuration hash.
  
  The rule's parameters are configuration.
- **Dates (configuration).**
  - Walk-forward: `first_as_of` 2026-03-31, step 30 days, horizon 30 days, giving four dates (2026-03-31, 04-30,
    05-30, 06-29). The horizons cover 2026-03-31 to 2026-07-28 without a gap and end exactly at the lockbox start.
    The first fit sees 66 days of history (the earlier 2026-03-02 start gave 37 days and left 2026-06-30 to
    07-28 unscored).
  - Lockbox: 2026-07-29 to 2026-09-27, giving two dates (07-29 and 08-28) that cover 2026-07-29 to 09-26. Only the
    last data day, 09-27, falls outside a full 30-day horizon.
  - Ranking-quality dates are weekly from 2026-03-31 to 2026-07-28 (`ranking.last_as_of`), 18 dates.
  - The round projection's split (validation 2026-05-29 to 07-28, test 07-29 to 09-27) is contiguous as well.
- **Tuning grid (configuration).** `prior_strength` ∈ {10, 30, 100} × `half_life_days` ∈ {90, 180}; `k` stays 1.0
  because it changes only the list order, not any duel metric.
- **Strength history output.** A run additionally writes one row per fitted player and as-of date:
  - as-of date, steam id, strength, uncertainty, duel count;
  - whether the player's prior is the unranked `u`;
  - the configuration hash and data snapshot, as columns and as Parquet metadata.
  
  A reader capability in the duel-rating package returns strengths for (players, day) from the latest as-of date on
  or before the day, and `u` of that date for unseen players. It verifies that the files belong to the requested
  hash.
- **Publication** is unchanged; it runs after a passing verdict.

### Shared match format

- A new stdlib-only module in the shared platform package owns the CS2 competitive format:
  - regulation half length 12, rounds to win 13;
  - overtime half length 3, overtime segment of 6 rounds won at 4;
  - the side-swap rounds (13, then 28 and every 6 rounds after);
  - the legal-final-score predicate;
  - the side a team plays in a given round relative to its first-half side.
- Silver's round numbering imports it in place of its private constants and functions, with identical output.
- Gold's catalog policy keeps its YAML `regulation_half_length_rounds` (SQL cannot import Python); the game-constants
  documentation records that pair.

### Second-half round projection

- **Package.** A new ML package named for its capability, *map round projection*, with modules:
  - `config`: strict YAML with `version`, no defaults, configuration hash;
  - `halftime_dataset`: Gold V2 to halftime map table and second-half round table;
  - `round_win_model`: fit and predict per-round win probability;
  - `score_process`: exact remaining-round, overtime and winner distributions;
  - `evaluation`: split, baselines, metrics, report, comparison;
  - a command line with `evaluate` and `compare`.
- **Grain and keys.**
  - Maps are keyed `match_id, map_partition`.
  - Team slots are Gold V2 `team_identity_key`.
  - Team A of a map is the slot with the lower key, a deterministic orientation; features are antisymmetric, so the
    choice does not change any probability.
- **Inputs.**
  - Gold V2 `fact_map_outcome`: halftime score from `first_half_rounds_for`, final score, `rounds_played`,
    `overtime_played`, `map_decided`, map name, date.
  - `fact_team_round`: each slot's side per round, per-round win, and `team_world_rank` as stamped at build (as-of).
  - `fact_player_round`, rounds 1–12 joined to the team slot of the round: the halftime roster.
  - Optionally the duel-rating strength history.
- **Label.** Remaining rounds `R = rounds_played − 12` (overtime included). Training rows for the round model are the
  map's rounds 13 and later, with the side team A played in each.
- **Round model.** Regularised logistic regression for P(team A wins a round | A's side, halftime features), with:
  - a map × side term;
  - antisymmetric team features: halftime score difference, log world-rank difference plus an unranked flag per
    team, and optionally the mean duel-strength difference with an unrated-player share;
  - regularisation strength from configuration, chosen on the validation window.
- **Score process.** From the halftime score and A's per-side round probabilities, compute exactly:
  - the distribution of `R`, P(overtime) and P(A wins);
  - regulation first to 13; at 12-12 overtime segments of 6, first to 4 within the segment, 3-3 continues;
  - sides follow the shared swap rule;
  - overtime segments are added until the remaining probability mass is below 1e-9.

  Rounds are treated as independent given the halftime state (a stated model assumption; the empirical baseline
  carries any dependence the assumption misses).
- **Baselines.**
  - B0: empirical distribution of `R` per halftime score, from training maps, mixed with B1's distribution for the
    same halftime at a small configured weight so that no legal `R` has zero probability; its map winner and
    overtime come from the same mixture.
  - B1: the score process with only the map × side term.
- **Split (configuration).**
  - Test: 2026-07-29 to 2026-09-27, the duel rating's lockbox window.
  - Validation: 2026-05-29 to 2026-07-28.
  - Training: everything before the validation window.
  - The final model is refitted on training plus validation before scoring the test window. The test window is
    scored once per configuration.
- **Metrics.**
  - Primary: mean negative log-likelihood of observed `R`.
  - Secondary: MAE of E[R]; overtime log-loss, Brier score and calibration; map-winner log-loss, AUC and calibration
    on decided maps.
  - Every metric is reported for the model, B0 and B1.
- **Comparison.** `compare --baseline <hash> --candidate <hash>` requires the same split and map set. It reports paired
  differences of every metric with 95 % intervals from a bootstrap over matches; the configured number of bootstrap
  draws is fixed by configuration.
- **Team strength feature.** The configuration names a duel-rating run (experiment location and configuration hash).
  - Team strength is the mean strength of the slot's halftime players; unseen players get that date's `u`.
  - The feature is the strength difference, plus the share of each team's players without a fitted strength.
  - The rating run must cover the dataset's dates with weekly as-of dates.
- **Outputs.**
  - Under a configured experiment location outside the repository: `evaluations/<hash>/report.json` and
    `report.md`, plus test-window predictions.
  - Both carry the hash, the Gold V2 snapshot id (the highest Delta commit of each table read) and the full
    configuration.
- **Errors.** Configuration validation exits 2 before credentials or data are touched; missing lake credentials exit
  1 before any read. No credential enters a file, cache key or log.

### Configuration and secrets

Configuration covers:
- Gold V2 prefix, experiment locations, dates and windows;
- feature lists, regularisation, the grid and the selection-rule parameters;
- thresholds and bootstrap draws.

Code constants cover the game rules (shared match format), file names, schema names and numeric tolerances.

Credentials come only from the `OVH_S3_*` contract and, for the duel rating's team ranks, `NEON_USER` /
`NEON_PASSWORD`; nothing has a fallback.

## Acceptance Criteria

1. On fixture silver, every context feature of a duel and of the same duel with killer and victim exchanged are exact
   negatives; the test fails on the shipped (leaking) definitions.
2. On fixture silver, a victim whose armour fell from 100 to 40 through the killer's hits in that round gets
   pre-duel armour 100. A victim who lost armour to a third player keeps that loss. Blindness is −1, 0 or +1 by the
   flash windows.
3. A configuration with `attacker_blind`, `helmet_difference` or `version: 1` exits 2 and names the replacement.
4. Cold extraction of the full history with the new inputs stays within the 12-minute budget; a cache hit stays
   under 10 s.
5. Every evaluation report contains the map-clustered interval of the gain, the in-sample gain, the context-only
   calibration and the strength spread. `beats_context_only` follows the interval rule; on synthetic duels with no
   player signal it is false.
6. `evaluate --grid` on fixture data writes a selection table and names the variant the rule implies; it never
   touches lockbox rows.
7. A run writes the strength history for every fitted player and date. The reader returns the documented values for
   a seen player, `u` for an unseen player and the latest earlier date between as-of dates, and it rejects a foreign
   hash.
8. Silver round numbering produces identical output before and after it uses the shared match format (its existing
   tests and the shared module's tests pass).
9. The score process reproduces closed-form cases. With round probability 0.5 on both sides from 12-0, P(R = k) =
   0.5^k for k = 1..12 and P(overtime) = 0.5^12. From 6-6, the minimum remaining is 7 and the probabilities sum to 1
   within 1e-9. A legal final score is the only possible endpoint.
10. On fixture Gold V2, the dataset excludes exactly the maps of the four exclusion rules and counts them; the
    halftime roster and the sides per round match the fixture.
11. `evaluate` writes a report with the model, B0 and B1 on every metric; `compare` reports paired differences with
    intervals and refuses outputs with different splits or map sets.
12. The duel rating verdict (chosen configuration, walk-forward and single lockbox report, pass/fail per threshold) is
    recorded on the epic; the lockbox report exists once for the chosen hash.
13. The projection verdict (model vs B0 and B1 on the test window; A/B of the team-strength feature by the fixed rule)
    is recorded on the epic.
14. The docs have the updated duel-rating concept page, a projection concept page and the match format on the
    game-constants page.

## Testing Decisions

- Good tests here exercise public behaviour at the highest seam with small, hand-built fixtures whose expected values
  come from this spec or from game rules, not from the code under test.
- **Duel rating, one seam per capability (existing seams).**
  - Extraction through `DuelSources` with fixture silver (prior art: the existing extraction tests): the swap test,
    the armour and blindness cases, the vocabulary.
  - Evaluation through `evaluate` on synthetic duel tables (prior art: the existing evaluation tests): with planted
    player signal the interval excludes zero; without it, it does not. The in-sample gain exceeds the out-of-sample
    gain under a weak prior.
  - Grid evaluation and the strength-history reader at the command and run seams.
- **Shared match format:** unit tests from the rules (swap rounds, legal final scores including overtime). Silver's
  existing round-numbering tests are the regression guard.
- **Projection, two seams.**
  - `score_process` is a public pure function tested against closed forms and invariants (probabilities sum to 1,
    symmetry under team exchange, impossible states have zero mass).
  - Everything else is tested through `evaluate` on fixture Gold V2 tables: exclusions, roster, sides, label, the
    split, baselines present, report fields, and `compare`'s refusal on mismatched splits.
- **Real-data checks** are run tasks and smoke scenarios, not unit tests.
- TDD is warranted for the score process and for the extraction feature definitions (exact expected values, easy to
  get subtly wrong). The rest is proportionate test-after.

## Out of Scope

- The player second-half kills model: its move to Gold V2, its use of the round projection as exposure, and duel
  rating features in it. That is a later epic, informed by this one's verdicts.
- A pre-duel helmet value; per-component ratings; changes to `player_strength_v1`.
- Serving the projection (API, agent tool, dashboards), MLflow registration, scheduling in Airflow.
- Repointing dashboards or the agent to the duel rating.
- Extraction defects that the investigation measured as small and that this epic does not fix: 621 duels
  duplicated across demo parts, 138 same-team duels, 68 players on both sides of a round, 113 invalid alive counts.
  They stay listed in the known limitations.
- Rebuilding silver or Gold V2.

## Decisions (user, 2026-11-23)

1. **Selection metric for the duel rating grid:** pooled walk-forward duel log-loss, with calibration and map AUC as
   guardrails. Duel log-loss favours a strong prior, while map AUC and top 20 favour a weak one (prior 30 lowers map
   AUC 0.662 → 0.652 and top-20-from-top-30 14 → 12). The rating is meant to be used as a per-player feature, so
   accuracy per duel comes first.
2. **Dates:**
   - Walk-forward from 2026-03-31 (four dates). Its horizons end exactly at the lockbox start, which closes the
     2026-06-30 to 07-28 gap of the first proposal.
   - Lockbox 2026-07-29 to 2026-09-27 (two dates).
3. **Top-20 threshold:** reported, not gating. It was 12–14 on every measured configuration, while the old limit was
   16.
4. **Wave check:** the repository has no `TESTING.md`. The wave check is the CI gate commands of the duel-rating,
   common and silver workflows plus the new projection workflow (plan, "Wave check and full check").

## Further Notes

**Evidence (read before implementing):**
- Investigation reports: the extraction report (leaks, defect counts,
  ablation of 13 feature variants) and the fit report (prior, in-sample vs
  horizon, recomputation, simple alternatives, map AUC reconciliation).

**Gold V2 profile (2026-11-23):**
- 17,352 maps (34,704 team rows, always 2 per map), 2026-01-24 to 2026-09-27; 1,971 maps (11.4 %) with overtime.
- 23 maps without a clean 12-round first half; 18 regulation maps with an illegal final score.
- `team_world_rank` is present on 86.6 % of team-round rows.

Mean remaining rounds and overtime rate by halftime score (leader–trailer), from that profile; this is what B0
learns:

| Halftime | Maps | Mean remaining | Overtime |
|---|---|---|---|
| 6-6 | 2,510 | 11.50 | 16.8 % |
| 7-5 | 4,890 | 11.05 | 15.2 % |
| 8-4 | 4,120 | 9.85 | 11.5 % |
| 9-3 | 3,011 | 8.29 | 7.9 % |
| 10-2 | 1,808 | 6.42 | 4.7 % |
| 11-1 | 790 | 4.30 | 1.0 % |
| 12-0 | 200 | 2.24 | 1.0 % |

**Lockbox integrity.** The old lockbox (2026-05-01 to 06-30) was never scored. The 2026-11-22 investigations cut
every read at 2026-04-30. Moving the lockbox to the last two months is therefore clean. The new lockbox
(2026-07-29 onward) has been touched by no fit or score: the only reads past April were date-range and row-count
profiles of Gold V2.

**Why a second "remaining rounds" model.** The existing exposure model in the map-prediction package also predicts
remaining rounds. It is built on the player-grain dataset from the frozen legacy gold and is coupled to the kills
model. The projection reads Gold V2 at map grain, gives a full distribution plus overtime and winner probabilities,
and is the planned replacement for that exposure model when the kills model moves (later epic).

**Assumptions to watch.** Independence of rounds given the halftime state; the stability of the MR12 / MR3 format
over the data period (every overtime map in the profile ends at 28–30, 34–36, 40–42, ... rounds, consistent with
MR3); Gold V2's `team_world_rank` as-of stamping.
