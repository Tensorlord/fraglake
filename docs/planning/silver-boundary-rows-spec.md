# Silver boundary rows: spec

Status: approved by the user 2026-11-22. Plan: `silver-boundary-rows-plan.md` (same directory).

## Problem

Silver `team_event_states` has no `round_start` or `freeze_time_start` row for 24,996 team-rounds (17,313 rounds, 2,101 maps, 1,503 matches). gold_v2 `freeze_spend` and `buy_type` are NULL on those rows (correct for the definition "NULL when a boundary is missing", but the data exists in bronze).

Two causes, both in silver:

- **A, 21,951 team-rounds (mostly 2026-06..09).** The parser counts a non-player member (an in-server coach) in the team aggregates `money`, `equipment_value` and `alive_players`. `alive_players` is 6 at round start and freeze start, and the DQ filter `alive_players BETWEEN 0 AND 5` (`silver/config_local.yaml:291-292`) drops the row. 20,998 team-rounds have a coach tagged `coach|` (the bronze load removes tagged coaches from player tables only: `pipeline/dags/tasks/demo_processing_tasks_s3.py:375-376, 1761-1773`), 946 have an untagged coach, 7 both. The coach's money also inflates `money` and `equipment_value` in 3.3k-4.7k team rows per event type that silver keeps today.
- **B, 3,033 team-rounds (about 0.5% per month).** The restore voiding of the round-instance rules (`silver/pipeline/round_instances.py`, `_VOIDED_PREDICATE` and its use) deletes every row up to the restore tick, including the round's own `round_start` and `freeze_time_start` rows. A technical restore during freeze time or early play emits no new `RoundStart`, so the round keeps its start tick and its start rows are lost in every table placed on the instance.

## Stories

**S1 Coach-free team aggregates.** Each team row of `team_event_states` and `team_states` has `money`, `equipment_value` and `alive_players` computed from the player rows of the same `event_id` and side, without non-players. The DQ filters (alive 0..5, money cap) stay as guards.

- A steam id is a **non-player for the map** when it has no kill (World self-kills, weapon 407, excluded) and never moves more than 64 units between freeze end and round end in any round of the map. The thresholds are code constants (internal limits).
- A team with a non-player has five players' values. A player with kills stays a player even when registered as a coach elsewhere.
- Player tables keep the non-player rows and gain a boolean `is_non_player`.
- Acceptance numbers (scratch rerun of 2026-07-01): all 81 cause-A team-rounds of that day have a live start row; 0 kept team rows carry a non-player's money; start rows with 6 ids are at most the known residual (25 rows over the history, rounds 0-1).

**S2 Start rows survive a restore.** The rows of the round's own start (`round_start` and `freeze_time_start` at `round_start_tick`, and the `freeze_time_start` emitted at the restore tick) are kept in the live instance and flagged `is_restored_start`, instead of being voided. Rows between the start and the restore stay voided. Decision (user, 2026-11-22): the restored round's start row counts as the freeze start (its money equals the post-restore start money in 104 of 109 checkable team-rounds).

- Acceptance: 2392021/1 r13 (2026-03-21) has a start row with money 4,000 per team, freeze end 112,488 with money 550 / 600, so gold `freeze_spend` is 3,450 / 3,400. The existing round-instance rules (split demos, aborted instances, post-round rows) are unchanged: 0 new rows in aborted or post-round instances.

**S3 Boundary guard.** The silver run counts boundary rows (`round_start`, `freeze_time_start`, `freeze_time_end`, `round_end`) removed by DQ filters or by voiding, per entity and map, and fails when the count exceeds a configured threshold. The threshold is configuration (the user tunes it between runs).

- Acceptance: a filter that drops a boundary row stops the run; a clean run passes. Round 0-1 rows on servers with a maximum money above 16,000 (about 807 rows) are known and must not trip the guard.

**S4 Real silver is corrected.** After S1-S3 are merged, the user approves a rerun on real data: `team_event_states` (and `team_states`) for 2026-02-26..2026-09-27, plus the entities placed on the round instance for the dates with cause-B rounds. The replay gate against HLTV shows no regression against t29a (PASS, kills and deaths exact 98.26%, required at least 98.09%).

- Acceptance after the rerun: 0 cause-A and 0 cause-B team-rounds without a start row; about 12 team-rounds remain (10 without a start row in bronze, 2 unexplained).

## Edge cases

- Idle id with fewer than 3 rounds on a map: a bot or a transient connect at round 0-1. It is excluded by the same rule; it must not remove a real player (check: 0 idle ids with 3 or more rounds beside fewer than 5 active ids).
- Player-coach who plays (kills and damage on every map, for example `nikitea`): stays a player.
- Tagged coaches have no rows in player tables (bronze removes them); at team level the plain recompute already excludes them.
- Rounds with five players where the server max money is above 80,000: the money cap keeps rejecting them; out of scope.

## Public interfaces and configuration

- New column `is_non_player` (boolean) in silver player-level tables that carry player rows per event; new column `is_restored_start` (boolean) on the round-instance placed tables.
- Configuration: the boundary-guard threshold (YAML under the silver DQ config, validated on load, no default in code). No other new setting.
- Existing modules reused: `silver/pipeline/round_instances.py`, `silver/config_local.yaml` DQ filters, the silver engine and DQ statistics, `groundtruth_replay`.

## Out of scope

gold_v2 rebuild (a separate approved run after the silver rerun), the money > 80,000 filter, use of `is_non_player` in gold player-level models (not checked, follow-up), a parser change (a re-parse of at least 705 maps), legacy warehouse/gold.
