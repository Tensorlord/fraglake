# Silver boundary rows: plan

Status: approved by the user 2026-11-22. Spec: `silver-boundary-rows-spec.md` (same directory).

## Approach

1. Wave 1: three independent code tasks in silver (S1, S2, S3). They touch different concerns: team aggregates and the non-player rule, the restore voiding, the DQ boundary guard. Shared files (the silver config, docs) are merged by the wave.
2. Wave 2: one run task. A trial on one day, then, only after the user approves, the real silver rerun, the replay gate and the completion check.
3. The gold_v2 rebuild on the fixed silver is requested separately by the user and is not part of this epic.

Reuse, do not duplicate: `silver/pipeline/round_instances.py` (change the voiding predicate, no second instance model), the silver DQ statistics and filters in `silver/config_local.yaml`, the engine's entity pipelines (`duckdb_entity_pipelines`), `groundtruth_replay` (gate), and the investigation scripts `scripts/p11_scratch.sh`, `p12_compare.py` and `scripts-coach/c08_census.py` as the check on a scratch rerun. New module by capability: `non_player_detection` (map-level pre-pass that flags non-player ids, used by the team aggregates and the player tables). No second implementation of the team aggregation.

Integration branch: `epic/<id>` forks from `origin/main` (which contains the preceding epics' work).

Safety: no task writes a real silver or gold prefix except the run task after the user's approval in the session. Test commands: `TESTING.md` groups; run tests with `OVH_S3_*`, `NEONDB_*` and `GOLD_V2_BUCKET` unset (ambient-env CI hermeticity).

## Waves and tasks

Each task: objective, scope, acceptance, How to test (implementer tests; review focus).

### Wave 1 (independent)

**T1 Coach-free team aggregates (spec S1).** Objective: compute team `money`, `equipment_value` and `alive_players` from the player rows of the same `event_id` and side without non-players, for `team_event_states` and `team_states`; add the `is_non_player` flag to the player tables. Scope: new `non_player_detection` module (map-level pre-pass: no kills excluding World self-kills, and no movement above 64 units between freeze end and round end in any round of the map), wiring into the two team entities and the player entities, config filters unchanged. Exclusions: parser, gold, the money > 80,000 filter. Acceptance: spec S1 on a scratch run of 2026-07-01; tests below.

- Implementer tests: unit tests on a small builder (valid 5+5 event) at the aggregation seam. Cases (each the valid case with one change): untouched 5-player team gives unchanged values; a sixth id without kills or movement is excluded and the values equal the sum of the five; a sixth id with a kill stays a player (player-coach); a World self-kill does not count as a kill; a short idle id (1-2 rounds, a bot) is excluded without removing a real player; a map with all ids active has no non-player. Expected values come from the spec and `coach-census.md` section 5, not from the code. TDD is warranted for the detection rule (small, rule-heavy); the wiring is checked with the scratch run.
- Review focus: the rule never removes a real player (precision), the same team aggregation is used for both team entities, the flag in player tables, the silver documentation updated in the same change.

**T2 Start rows survive a restore (spec S2).** Objective: keep the round's own start rows (`round_start`, `freeze_time_start` at `round_start_tick`, and the `freeze_time_start` at the restore tick) in the live instance, flagged `is_restored_start`, instead of voiding them. Scope: `silver/pipeline/round_instances.py` (`_ri_cuts`, `_VOIDED_PREDICATE` and its application), all entities placed on the round instance (`team_event_states`, `player_event_states`, `event_index`, `freeze_events`), column contract. Exclusions: the split-demo and aborted-instance rules, gold models.

- Implementer tests: a round with a technical restore built from a small fixture, at the instance-placement seam: start rows survive and carry `is_restored_start`; rows between the start and the restore stay voided; a restore that emits a new freeze-time start at the cut tick keeps it; no row of an aborted or post-round instance becomes live (negative control, one change from the valid case). Reference numbers for the real-data check: 2392021/1 r13 (start 4,000 per team at 99,275; live freeze end 112,488, money 550 / 600). Regression: the silver suite stays green (878 at the head of the earlier round-instance epic). TDD is warranted: the voiding rule was a deliberate decision of that epic, so a failing test for the dropped start row first.
- Review focus: no leakage of voided rows (aborted, post-round, split-demo), every table placed on the instance, the update of the silver documentation that describes restore voiding.

**T3 Boundary guard (spec S3).** Objective: count boundary rows (`round_start`, `freeze_time_start`, `freeze_time_end`, `round_end`) removed by DQ filters or voiding per entity and map; fail the run above a configured threshold. Scope: silver DQ statistics, config key and its validation (no default in code), `TESTING.md` unchanged. Exclusions: changing the filters themselves.

- Implementer tests: negative control: a filter that removes a boundary row of a built map fails the run; the valid case with no removal passes; round 0-1 rows on a high max-money server (known set) do not trip the guard under the configured threshold; a missing config key fails on load. Focused tests, no TDD.
- Review focus: false alarms on the known 807 round 0-1 rows, the threshold lives in YAML and nothing is duplicated in code.

### Wave 2 (after wave 1 merged)

**T4 Run task: silver rerun (spec S4). Label `run`.** Objective: trial on one day with measurements, then the full rerun after the user's approval, then the replay gate and the completion check. Depends on T1, T2, T3.

- Trial: scratch rerun of 2026-07-01 (cause A, about 35 s per day) and of 2026-03-21 (cause B example), time and RAM under the host's RAM lock; the smoke scenarios 1-4 below run on it. Also test the non-player rule on a fresh parse of one map with a `coach|`-tagged coach, because tagged coaches' rows are deleted in bronze and the rule was not measured on them.
- Full run, only after the user's approval in the session on the trial numbers: `team_event_states` and `team_states` for 2026-02-26..2026-09-27 (an estimated 2-3 h) and the round-instance placed entities for the dates with cause-B rounds (up to 1,175 matches over all months; the trial gives the real cost). The silver driver `run_window.sh` and the gate scripts run on the batch host; output and logs stay outside the repository.
- Completion check: cause A and B team-rounds without a start row: 0 (about 12 remain); 0 kept team rows with a non-player's money, replay gate verdict PASS and kills and deaths at least 98.09% (t29a: 98.26%). The task stays open until the check passes.
- How to test: the run is the test; review focus is the epic's final review of the diff, with the real-run counts in the report.

## Smoke scenarios

Run once on the integrated change in a scratch directory, before the epic review.

1. **Cause A day.** Silver rerun of 2026-07-01 on scratch: the 81 cause-A team-rounds have a live start row; 0 kept team rows carry a non-player's money; the day takes about 35 s.
2. **Cause B example.** 2392021/1 r13 (2026-03-21): start row money 4,000 for both teams, freeze end 112,488 with money 550 / 600 (freeze spend 3,450 / 3,400 in gold terms); no row of an aborted instance becomes live on that map.
3. **Coach spot checks.** 2397325/2 and 2391104/1 (untagged idle coaches): every team row has 5 ids and the team money equals the sum of the five playing ids; 2395337/3 (tagged coach): team alive 5 at round start and freeze start.
4. **Boundary guard.** A scratch run with a deliberately failing boundary filter stops on the guard; the unmodified run passes.

Full check inputs: none named by `TESTING.md` for this area.
