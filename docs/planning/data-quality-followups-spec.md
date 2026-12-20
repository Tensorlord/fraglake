# Data-quality follow-ups before the Gold V2 rebuild: spec

This spec covers seven data-quality follow-ups (sections A to G below); one further candidate was closed
(not needed). The live runs that follow this work (identity repair apply, silver rerun of flagged dates,
gold_v2 rebuild) are separate run tasks after release.

Research: read-only, 2026-12-03.

## Problem

Before gold_v2 is rebuilt several known defects would be carried into it or would stop it:

1. `lake_runs start gold --test` fails: dbt's default (eager) indirect test selection runs tests of legacy marts that
   the gold_v2 selection never builds (23 errors), so the terminal phase and its DQ tests never run.
2. `fact_economy_round.freeze_spend` is understated (1,442 rounds) or negative (137) when the freeze-start state lacks
   a player; 7 rounds are overstated the other way. No test guards it.
3. Gold counts coaches (silver `is_non_player`) as players in the roster and in position samples.
4. The bronze landing check silently refuses a genuine demo when a foreign copy of the same game landed first.
5. About 66 maps in gold carry a `map_name` their kill positions reject; the flag lives only in a silver run log.
6. A conflicting older identity observation is visible to nobody (only in `player_resolution_evidence`).
7. About 1,584 identity dictionary rows lag behind their newest evidence after earlier out-of-order reruns.

## Behaviour and acceptance

### A. Gold test selection
- A gold_v2 run with tests runs every test whose parents the run builds, and no test that reads an unbuilt model:
  both dbt phases use indirect selection `buildable`.
- `dq_team_id_in_match_teams` and every other gold_v2 terminal DQ test is selected.
- Acceptance: an offline `dbt ls` test asserts that every selected test's parents are built by the same phase and
  that `dq_team_id_in_match_teams` is in the terminal phase; on the home server `lake_runs start gold --test` on a
  scratch window runs all phases with no "Table ... does not exist" error.

### B. Freeze spend
- `int_team_round_state` carries the exact alive-player counts at freeze start and freeze end
  (`fs_exact_alive_players`, `fe_exact_alive_players`).
- `fact_economy_round.freeze_spend` is NULL when either count is missing or the counts differ (both directions).
  The mart schema does not change.
- The two -50 round-1 rows with 5 players at both ends (2397937/3, 2394683/3) are examined by the task; the rule that
  covers them is decided from that evidence and recorded in the economy spec. A DQ test asserts `freeze_spend >= 0`.
- A round-1 freeze start below the CS2 start money was recorded after purchases (added 2026-12-03,
  user decision 2 after wave 1): on round 1, `fact_economy_round.freeze_spend` is NULL when `freeze_start_money` is
  below 800 x `fs_exact_alive_players`, and `fact_player_round.freeze_spend` is NULL when the player's
  `freeze_start_money` is below 800. The bound is inclusive and holds for round 1 only; no int or mart schema
  change. The evidence is 677 team rows on 372 maps.
- The formula-check test in `schema_fact_economy_round.yml` is replaced by one that joins `int_team_round_state` and
  checks the formula only where the counts match.
- The 31 one-team rounds: 6 are fixed by the rebuild (silver has both sides now); the 25 on maps without team event
  states are documented and filed as a silver follow-up.

### C. Non-players in gold
- A new gold model lists `(match_id, map_partition, steam_id)` flagged `is_non_player = true` in silver
  `player_event_states` for the window. NULL and false flag nobody.
- `fact_player_round`: flagged ids are dropped from the passive roster (ids without any event as actor). A flagged
  id stays in a round only when it has a kill, a death, an assist, or non-zero damage dealt to or taken from ANOTHER
  player (attacker and victim known and different) in that round; any other event (silver's self-damage rows of any
  amount, with weapon World, C4 or the coach's own pistol; damage without an attacker; zero damage; a flash) does not
  keep it, and it is dropped like a passive flagged id (amended 2026-12-03: after smoke round 1 found all
  coach rows kept through zero-damage self-damage, and again after smoke round 2 found 9 rows kept through
  self-damage of 100). A flagged id with a death stays, so team and player death totals stay consistent; a death by
  self-damage or by the World is no death in gold (`int_kills_clean` drops suicides and World kills). Unflagged ids
  are unaffected. The rule is defined once, in `gold/gold_pipeline/non_players.py`.
- `fact_clutch` (added 2026-12-03, after smoke round 2 found 58 clutch rows of a week with a flagged id
  as the clutcher): the clutch roster (alive candidates and the team default) follows the same rule, so a flagged
  id is in it only in a round where he acts. Silver writes economy rows for a coach in every round, which put him
  among the alive candidates of every clutch of his side. A clutch row is a team's opportunity (grain
  `(match_id, map_partition, round_num, clutch_team_id)`) and its start and `opponents_alive` (the 1vX count:
  5 minus the opponents' deaths) come from the kill stream alone, so a flagged id never changed the 1vX count and the
  rule removes no row: the clutcher columns (`player_steam_id` and its identity block, `clutcher_player_resolved`)
  of a clutch with a flagged id among its candidates are recomputed without him (the last player alive, resolved,
  or the team default when no other candidate is left).
- `fact_position_sample`: flagged ids are dropped, and on every map a sample is kept only for ids that satisfy the
  existing roster rule (alive with a weapon somewhere on the map).
- Keys do not change; rows are only removed (expected on current data: ~1,255 `fact_player_round`, ~108
  `fact_match_player`, ~11.3k + ~16.6k `fact_position_sample`). `fact_clutch` keeps its rows and keys; only the
  clutcher columns of rows with a flagged candidate change.
- A map without `player_event_states` rows has no flag: silver `player_states.is_non_player` says false there for
  every id (it was not judged). The silver documentation is corrected to say so.

### D. Landing check
- When an incoming demo's kill sequence is already held by landed keys, the demo lands if its clans carry more of its
  HLTV team names than every landed holder; otherwise it is refused as today (equal or fewer counts).
- Every landing over a holder sends one Slack message per run naming both keys, both counts and the holder's
  `match_date` (the silver date to rerun so `duplicate_recording` rejects the foreign copy).
- The within-batch rule is unchanged. Tests cover land / refuse at 0 vs 2, 1 vs 1, 2 vs {0, 2}, and Slack sent only
  on a landing over.

### E. Mislabelled maps
- Silver persists the kill-layout verdict: a map whose `map_name` the layout rejects (and that is not a duplicate) gets
  a new `dq_rejected_maps` reason. The reason is not in the purge list, so silver keeps the map's rows.
- Gold excludes the maps with that reason (`gold_rejected_maps_keys`).
- Gold also excludes 11 mislabelled maps the kill layout does not flag (added 2026-12-03, user decision 1
  after wave 1): the 5 swap partners and 6 wrong-name maps found by the HLTV per-map K-D matching of the investigation
  are on silver's manual rejected-maps list with the reason `mislabelled_map_name`; their silver rows are kept.
- An investigation task decides, per flagged map, between "wrong name" and "demo under the wrong map number" by
  matching per-player kills and deaths against HLTV per-map statistics, and writes the result with a recommended fix
  (relabel, partition swap, keep excluded) for a follow-up decision. It changes no data.

### F. Identity conflicts
- A read-only view `identity_resolution.v_player_identity_conflicts` lists every stored steam id for which a confirmed
  or auto-confident observation names a different HLTV player, with both ids and whether the observation is older than
  the stored state. Its content does not depend on processing order; no stored row changes.
- The identity mapping UI shows the view in its needs-review tab.
- The tab hides conflicts whose conflicting observation is a manual override by default, with a control to show
  them; the view keeps them (added 2026-12-03, user decision 3 after wave 1).

### G. Identity repair
- A repair command replays, per affected steam id, the newest and the earliest confirmed/auto-confident evidence
  observation through the existing writer upsert (no second copy of the order rule). The player id never changes.
- Excluded: `needs_review` rows, sources other than the three pipeline writers, active do-not-map entries, active
  overrides naming another player, rows without usable evidence, rows ahead of their evidence.
- Report-only by default: per-column counts and a before/after CSV. `--apply` takes a backup of the affected rows
  first and applies in one transaction; a second run finds nothing to do. The DSN comes from
  `IDENTITY_RESOLUTION_POSTGRES_DSN` (no default).
- On a restored live dump the report reproduces the research counts (about 1,584 rows; 1,393 last_seen, 528
  first_seen, 102 status, 81 source, 1 nickname) within the drift of new runs. Applying to the live database is a
  separate run task with the user's approval.

## Exclusions
- No reparse of bronze; no relabel or partition swap of the mislabelled maps (follow-up after E's investigation).
- `team_aliases` repair (its new last_seen columns are empty by an earlier decision).
- Writer behaviour for older conflicts stays as previously defined.
- Live writes (identity repair, silver rerun for E, gold_v2 rebuild) are run tasks after release.

## Full check
No `TESTING.md` exists. As in an earlier epic (user's choice): run the CI commands of the workflows the change triggers, on
Linux (`.github/workflows/*.yml`, here at least gold-tests, silver-pipeline-tests, identity-resolution-tests,
lake-runs, bronze-quality-gates / pipeline unit tests as triggered). Since user decision 5 (after wave 1,
approved 2026-12-03) the full check is the "Full check" section of `TESTING.md`: jobs 1-7 from the six triggered
workflows plus jobs 8 (silver rejected-maps tests) and 9 (pipeline unit tests).
