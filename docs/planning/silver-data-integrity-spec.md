# Silver data integrity: spec

Status: draft for user review, 2026-11-02. Plan: `silver-data-integrity-plan.md` (same directory).
Evidence: a read-only silver audit (7 read-only investigations, 2026-11-01/02) and the rounds ground-truth research with its HLTV round-history check.
Related: an earlier gold v2 kill-hygiene task for round resets is absorbed by this spec; the single full gold_v2 rebuild waits for it.

## Problem Statement

gold_v2 is built from silver, and silver today carries defects that make gold wrong for a large share of history. The audit found, among others:

- Silver does not contain a third of the maps that bronze holds (6,048 of 18,057): the daily run builds only "yesterday", and demos arrive up to 76 days late. A whole stretch (2026-07-03..07-26) is missing although bronze has it. 125 single-map matches vanish from gold because one silver table numbers the map 0 and the rest number it 1. Part of 2026-08-08..08-13 was deleted from silver. The rejected-maps table has not been refreshed since 2026-07-24.
- Round 1 contains a pre-live segment (restart, knife, warm-up) with inverted side-to-clan mapping and warm-up kills. 9,465 kills in 1,137 maps (9.4 %) happen before round 1 starts; another 2,748 kills in 348 maps happen before the start of a later round. On 1,482 maps the players of one team sit on one side in round 1. About 7 % of maps have the wrong team in round 1, the pistol round.
- Rounds are mis-numbered on about 150 maps: 88 maps have empty round rows left by joining two demo parts (later round numbers shift by one, sides appear to swap at round 14-16, sometimes the deciding round is missing); about 65 maps keep rounds voided by a server backup restore. 143 maps (1.2 %) end with a per-team round tally different from the server score; about 30 get the wrong map winner or a tie.
- Identity inputs are wrong in many maps: rounded steam ids in bronze create "ghost" players that take the real player's HLTV id (1,756 maps); global player overrides are applied to players who are not in the match (403 maps); the fallback roster is today's roster instead of the roster on the match date (21.6 % of maps); the HLTV map roster is matched by map number instead of map name (24+ matches); two team-name normalisers have drifted apart.
- Silver's clan cleaning deletes legitimate event rows (47 % of round-13 purchases, the rows of players who changed slot), and event tables lose rows silently.
- Where silver keeps one of several conflicting rows (round events), the choice is arbitrary.
- Existing silver rules for round instances never take effect because `round_start_count` is empty or 1 for all history, and one of them (keep only the last instance) contradicts HLTV, which counts kills of aborted mid-match attempts.

The user, an analyst of CS2 matches, therefore cannot trust per-round, per-team and per-player numbers in gold_v2, and only one full gold_v2 rebuild is allowed.

## Solution

Fix silver so that, for every map in bronze, its tables describe exactly one live match: pre-live and voided rows are gone, rounds are numbered consistently with the server score, teams and players are stamped from evidence valid on the match date, and no legitimate event row is deleted. Make coverage complete and repeatable (late demos, backfill, rejected-maps table always current). Add the few gold changes that depend on those facts. Prove the result with a read-only ground-truth replay against HLTV scoreboards and map scores before any rebuild; rebuild silver, then gold_v2 once, only with the user's explicit approval.

Out of the solution: the alias and override data themselves (the user said not to touch them), bomb (C4) deaths, and bronze or parser fixes (listed under Out of Scope with follow-ups).

## User Stories

1. As an analyst, I want every map that bronze holds to be present in silver or listed with a rejection reason, so that no map vanishes without a trace.
2. As an analyst, I want late-arriving demos to be picked up without manual action, so that history does not stay incomplete.
3. As an operator, I want a backfill mode that processes all bronze dates not yet in silver, so that the missing 84 dates can be built in one controlled run.
4. As an operator, I want a date to be selected whenever bronze holds data newer than its last silver build, whatever the age of the match, so that no look-back setting is needed.
5. As an operator, I want the rejected-maps table refreshed on every window run, even when empty, so that stale rejections never hide or include maps.
6. As an analyst, I want a map's partition number identical across all silver tables, so that joins between them do not drop maps (125 single-map matches).
7. As an analyst, I want maps with a partition outside 1..5 rejected with a reason, so that merged or mislabelled demos do not enter gold.
8. As an operator, I want duplicate removal to give the same surviving row on every run, so that two runs on the same data give identical silver.
9. As an analyst, I want, among conflicting round-event rows, the one whose score is consistent with the round number, so that a bad copy of a round never wins.
10. As an analyst, I want kills, damage, economy, shots, flashes and grenades from warm-up, knife and pre-live restart segments excluded from round 1, so that the pistol round contains only live play.
11. As an analyst, I want events from before the last backup-restore burst of a round instance excluded, so that voided play is not counted.
12. As an analyst, I want aborted mid-match attempts kept and flagged, so that kills HLTV counts are not lost and can still be told apart.
13. As an analyst, I want post-round kills (after the round ended, before the next round starts) kept and flagged as such, so that totals match HLTV.
14. As an analyst, I want round numbers to match the server score (rounds decided before a round plus one), so that sides swap at round 13 and overtime swaps at 28, 34, 40.
15. As an analyst, I want empty rows produced by joined demo parts removed and later rounds renumbered, so that the side swap and tallies are right.
16. As an analyst, I want the winner of a round that is missing in the demo derived from the score of its neighbours when that is unambiguous, so that map winners are right.
17. As an analyst, I want maps whose round list cannot be repaired flagged as incomplete, so that gold can exclude them instead of reporting wrong winners.
18. As an analyst, I want each team row stamped with the team of its starting-side slot on that map, so that round 1 and swap-boundary rows do not carry the opponent.
19. As an analyst, I want the event-state table to carry the team id too, so that gold does not fall back to a null in round 1.
20. As an analyst, I want clan cleaning to relabel a minority-clan event row with the player's majority clan rather than delete it, so that round-13 purchases and slot changers are not lost.
21. As an analyst, I want a count of relabelled and dropped rows per map reported, so that cleaning is auditable.
22. As an analyst, I want a global player override applied only when its target player belongs to one of the two teams of the match (when the roster is known), so that zEnith does not appear as voltra.
23. As an analyst, I want identity evidence built from the repaired steam ids, so that a rounded ghost id cannot take the real player's HLTV id.
24. As an operator, I want existing ghost identities listed and purged by a reviewed procedure, so that the cleanup is not silent.
25. As an analyst, I want the fallback roster taken as of the match date, ignoring benched players, so that a player who joined later does not appear in earlier matches.
26. As an analyst, I want the HLTV map roster matched by map name and order, so that a match with a missing map does not shift rosters.
27. As an analyst, I want an HLTV map roster with fewer or more than ten players completed from the match-date roster, so that a stand-in does not leave a team unstamped.
28. As an analyst, I want a team-id rule of one id per team on a map, and a clan that disagrees with the roster majority corrected by the roster, so that both teams never share an id.
29. As an operator, I want identity resolution in strict mode for silver writes, so that a day is never written without identity.
30. As an operator, I want the identity audit written for every map, so that decisions can be checked for all history.
31. As a maintainer, I want the two team-name normalisers to agree on all test cases, so that joins do not miss Cyrillic or Greek look-alike names.
32. As an analyst, I want the player's side in round 1 taken from the live segment, so that pistol-round statistics have five players per side.
33. As an analyst, I want a player's deaths counted once per round instance (last death), so that restore bursts do not replace real deaths.
34. As an analyst, I want the round-side schedule in gold derived from observed sides when a map's numbering is irregular, so that non-standard swaps do not mislabel sides (only if the numbering repair leaves such maps).
35. As a data steward, I want gold tests that flag a team id outside the match's two teams, equal ids for both teams in a round, a team id that disagrees with the teammates' majority, a map partition above the best-of, and kills before the live start, so that regressions surface at once.
36. As a data steward, I want a repeatable read-only ground-truth replay that compares silver-derived kills and deaths with HLTV scoreboards and round tallies with HLTV map scores, so that every change is judged by numbers before any rebuild.
37. As the owner, I want no write to a real silver or gold prefix and no rebuild without my explicit approval after seeing the replay, so that production data stays safe.
38. As the owner, I want silver rebuilt on the current logic for all bronze dates, so that history is internally consistent (no partition built under older logic).
39. As the owner, I want the single gold_v2 rebuild to run only after silver passes the replay gate, so that one rebuild is enough.
40. As a maintainer, I want the decision "no reparse, bronze is clean" corrected with the new evidence, and the new rules documented, so that the next person is not misled.
41. As a maintainer, I want the economy value measure in gold either fixed or clearly retired, so that an always-zero column does not mislead.
42. As an operator, I want scratch runs to use a local or scratch prefix, so that tests and trials never touch production tables.

## Implementation Decisions

Round instances (core).
- A round instance is identified by the round number plus the start tick of its round start. Event rows that carry the instance start tick use it; rows that do not (state tables) are placed by tick against the instances of the map.
- The map's live start is the start of the last instance of round 1 that precedes the first decided round. Rows earlier than the live start are pre-live and are removed from all silver event and state tables.
- Within an instance, rows at or before the last restore burst (five or more world suicides at one tick) are voided and removed.
- Earlier instances of a round after the live start (aborted mid-match attempts) are kept with an instance ordinal and an aborted flag. This replaces the existing rule that keeps only the last instance, which scores 24 % against HLTV on those maps versus 67 % for instance-keyed handling.
- Post-round rows (after the round ended, before the next start) are kept and flagged.
- Existing round-instance rules (restart-burst cut, coverage count) are kept where compatible and re-based on the tick evidence, because the parser's `round_start_count` is empty for all history and cannot be relied on. No reparse is required for the kill rule (verified on three re-parsed demos); this corrects the earlier decision that bronze is clean.
- Tick evidence must give identical results on every run: ties are broken by a total order that includes content.

Round numbering.
- Round number equals the count of rounds decided before the row's round plus one, taken from the score progression of the round-events table. Rows with no winner, no end tick and a 0-0 score are removed and later rounds, in every table, are renumbered by a per-map correction table.
- The winner of a removed or missing round is set only when the neighbouring scores determine it. Otherwise the map is flagged incomplete.
- Maps whose rows come from two demo parts cannot be split without a part id; they are flagged (about 83 maps) and left to the bronze follow-up.
- The exact rule is fixed by investigation task T02 against ground truth (HLTV BO1 final scores for the full history, HLTV round histories for the six saved maps); the implementation task follows the investigation's output.

Team and player stamping.
- Team stamp: each team row carries the team of its starting-side slot (swap-aware, slot determined from observed sides, with the live start excluding the pre-live inversion). The event-state table is stamped from the alias map; it stays all-null today.
- Clan cleaning on event tables relabels instead of deleting. On player tables that already delete, the same relabel rule applies; relabel and drop counts are reported per map.
- Player overrides are applied only when the target belongs to one of the match's teams when the HLTV roster is complete; otherwise the roster path is used.
- Identity evidence reads the repaired steam ids. The way bronze rounded them (and whether the source is already fixed from about 2026-04-13) is established first (T01); purge of existing ghost evidence follows a reviewed list.
- Fallback roster: as of match date, active and not benched, and the player match performances are consulted before the bridge. The map roster is matched by map name and order; an incomplete map roster is completed from the match-date roster; a team id is used once per map and the roster overrides a disagreeing clan.
- Strict identity for silver writes; identity audit written for every map.
- Alias and override data are not edited.

Coverage and runs.
- Window selection takes dates from bronze ingestion newer than the last silver build for that date; there is no trailing look-back setting. A backfill mode processes all bronze dates absent from or older than silver.
- Window runs overwrite exactly the dates they own, including dates that now produce zero rows (so stale rows disappear).
- The rejected-maps table is part of every window run and is overwritten even when empty; maps outside partitions 1..5 are rejected with a reason.
- Partition normalisation is applied the same way in every silver table.
- Deterministic duplicate removal for every entity that removes duplicates; for round events the survivor is the row whose score sum matches the round number, then the latest start.
- The two team-name normalisers share one implementation or one test-enforced contract.

Gold.
- Player side is the side at the latest live tick of the round (not the maximum id); kill hygiene keeps the last death per victim per instance (the REC rule of the rounds ground-truth research), after the silver filtering above. The round-side schedule is derived from observed sides only for maps the numbering repair cannot fix.
- Gold tests listed in story 35 are added as data-quality tests.
- Bomb (C4) deaths stay as they are.
- Economy purchases: investigation first (the purchase event type does not exist in silver); then either a derived purchase measure or retirement of the column.

Position samples (extended scope, user decision 2026-11-08).
- Cause: the parser's periodic player sampler never sets `round_time_from_freeze_end` (bronze `player_states` holds 0.0 with an empty `round_time_from_freeze_end_source`), so `fact_position_sample` was empty on 9 of the 20 sample dates (every demo parsed before 2026-03-02 or after 2026-08-04). The 2026-02-17 "structural floor" of the position-sample mart described this defect, not missing data: bronze `team_states` carries the round clock on every date.
- Rule (silver `player_states` loader, per match chunk): join bronze `team_states` on the raw key `(map_partition normalised, round_num, tick)` before round renumbering and instance stamping. A player row with an empty source takes the team value and source when every team row of that tick has a value, the same value and the same non-empty source; otherwise the round time is NULL, never 0.0. A value with a non-empty source (set by the parser) is never replaced.
- Gold: the structural-floor DQ test, the policy constant and the legacy "empty by design" annotation are removed; no other change to `fact_position_sample`.
- Test: tick arithmetic on a built case, e.g. round start tick 1000, freeze end tick 2280 at 64 ticks per second: team rows at tick 1600 ('round_start', 9.375 s) and 2920 ('freeze_end', 10.0 s) give player rows those values; disagreeing, missing or empty team rows give NULL.

Operations.
- Rebuild order: code fixes, replay gate on read-only data, then (with the user's approval) a trial window, a full silver rebuild for every bronze date, the replay gate again on rebuilt data, parity replay, and only then the single full gold_v2 rebuild.
- Nothing writes to real silver or gold prefixes before the approval; the legacy gold prefix is frozen. Scratch runs use local Delta tables or scratch prefixes.

## Testing Decisions

- A good test drives an existing public seam with a small valid case that the test builds itself, and each failing case is that case with one change. Expected values come from this spec or from named, independently obtained ground truth (HLTV scoreboards and round histories), never from the code's own output.
- Seam 1 (main): the silver entity pipelines run on tiny synthetic local Delta tables, reading the written silver tables. Prior art: `silver/tests/test_round_instance_cleaning_rules.py`, `test_duckdb_run_characterization_goldens.py`, `test_dedup_tiebreak_determinism.py`, `test_dq_rejected_maps.py`, helpers in `duckdb_golden_helpers.py`.
- Seam 2: gold models through their public entry on data built in the test. Prior art: `gold/tests/test_gold_v2_team_identity_key.py`, `test_gold_v2_fact_match_team_stints.py`.
- Seam 3 (acceptance gate, not a unit test): the read-only ground-truth replay. Thresholds: kills and deaths both exact at least at the REC level of the rounds ground-truth research (98.09 % of player-maps on the 8,645 eligible maps, 96 % on backup-restore maps), round tally equal to the server score on all but a documented list of maps (split demos, HLTV omissions), zero maps with empty round rows, zero maps with kills before the live start other than flagged aborted instances.
- Real maps named in the plan serve as acceptance fixtures where the ground truth is recorded (9100020 m1, 9000170 m1/m2, 9100018 m1, 9100019 m1, 9100015 m3, 9100011 m2, 9100004 m1, 9100001 m3, 2390812 m3).
- Determinism: the same input in shuffled order and with different thread counts yields identical output.

## Out of Scope

- Editing alias or override rows; bomb (C4) death handling.
- Bronze or parser fixes: foreign demo in the archive, match date equal to ingest date (184 maps), "m80" in the file name read as map 80, joined demo parts without a part id, the parser's missing restore marker, the float cast of steam ids at source. Filed as follow-ups; silver only mitigates (rejects, flags).
- Maps whose round 1 is not live and is voided by a score reset (9100015 m3 pattern): documented gap.
- HLTV's own omissions (9100011 m2).
- Scraper and ML consumers. Position samples are in scope only for the round-time input (see "Position samples (extended scope)" below); the parser fix and any other change to `fact_position_sample` are not.
- Changing `fact_position_sample` beyond removing its structural-floor test (the table ends at 2026-06-30).
- The parser fix for the player sampler's round time (follow-up; silver mitigates).
- Any push, PR or write to production without approval in session.

## Further Notes

- Silver files were all built before the identity guard of 2026-08-16 and before the bronze `round_start_count` backfill; a partial rebuild would leave history inconsistent.
- Airflow's scheduler has been down since 2026-09-30; scheduled window selection cannot be exercised in production until it is restored; its logic is tested in isolation and the rebuild runs by hand.
- Who reads silver besides gold_v2 (legacy gold, ML) is not established; T26 includes that check before any silver rewrite.
- Unexplained and left open: maps 2393915 m3, 2391398 m3, 2389934 m2; origin of foreign demos; who deleted silver on 2026-08-24.
