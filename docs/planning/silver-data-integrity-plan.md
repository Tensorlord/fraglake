# Silver data integrity: plan

Status: draft for user review, 2026-11-02. Spec: `silver-data-integrity-spec.md` (same directory).

## Approach

1. First the three investigations whose answers decide the design (steam-id rounding, round numbering, round-instance model) plus the ground-truth replay gate, and in parallel the small independent silver fixes (coverage, partition, rejected maps, deterministic dedup, name normaliser).
2. Then the core silver changes on the answers: round-instance filtering, numbering repair, team stamping, clan relabel, identity guards.
3. Then identity follow-ups and the dependent gold changes (player side, last death, tests, docs).
4. Then a scratch trial on a sample of dates with the gate.
5. Last, one approved run task: full silver rebuild, gate, parity replay. Only after it the single gold_v2 rebuild may be requested; it depends on this epic's last task.

Reuse, do not duplicate: `silver/pipeline` (config-driven engine, `duckdb_base_pipeline`, `duckdb_entity_pipelines`, `context`, `resolver`, identity resolution), the earlier round-instance rules (re-based, not rewritten from zero), `gold/gold_pipeline/round_attributes`, dbt models `int_kills_clean`, `int_team_round_state`, `fact_player_round`, `fact_weapon_usage`, and the existing ground-truth scripts (`gt1_population`, `hb5_population`) as the base of the replay harness. New modules are named by capability: `round_instances` (instance and live-start model, shared by all entities), `round_numbering` (score-based numbering and correction table), `groundtruth_replay` (read-only comparison with HLTV).

Integration branch: `epic/<id>` forks from the head of the gold_v2 epic's integration branch, because the gold tasks need the gold_v2 code, which is not on main. It must be released together with or after the gold_v2 epic. If you prefer to keep the silver part on main and the gold part in the gold_v2 epic, split the gold tasks (T19-T21, T23) into its wave 7; the rest is unchanged.

Constants and config: restore-burst size (5) and partition range (1..5) are constants. No new configuration value is planned; date selection follows new bronze data, with no look-back setting.

Safety: no task writes to a real silver or gold prefix. T24, T25 (scratch) and T26 (real) are run tasks that need the user's approval in the session. Legacy `warehouse/gold/` is never written.

## Waves and tasks

Each task: objective, scope, acceptance, How to test (implementer tests; review focus).

### Wave 1 (independent)

**T01 Investigation: rounded steam ids.** Establish where and when bronze rounds killer/assister/attacker steam ids (seen 2026-02-18..04-13), whether the source is fixed after that date (commit or parser or enrichment change), how many maps remain affected in bronze and silver, and what a safe purge of ghost identities is. Output: research note with root cause, fix location, list of ghost identities to purge, proposal for T17. Exclusions: any write. Acceptance: cause named with evidence (commit, query), date range exact, purge list reproducible. How to test: n/a (investigation); review focus: that the conclusion rests on queries, not on dates alone.

**T02 Investigation: round numbering and winners.** For the 88 maps with empty round rows, the 65 with restored rounds, the maps with deciding rounds missing and the maps with two demo parts, find the rule that gives the server score. Ground truth: HLTV BO1 final scores for the whole history, the six saved HLTV round histories and the score columns of the round events. Output: the rule (including when the winner of a missing round may be set and when the map is flagged incomplete), expected numbers per class, and fixtures (maps with expected tallies). Acceptance: rule reproduces the server score on all BO1 maps except a listed set; list of maps that stay open. How to test: replay on the named maps; review focus: edge classes (decider missing, overtime, forfeit).

**T03 Investigation: round-instance model.** Which silver tables carry an instance key (round start tick) and which need placement by tick; define the live start for every table; check the earlier round-instance rules against the tick-based model; decide the representation (instance ordinal, aborted flag, post-round flag) so that all tables use one definition. Output: design note and the column contract. Acceptance: every event and state table has a defined placement rule, tested on the named maps (2390812 m3, 2393578 m3, 9100020 m1, 9000170 m1). How to test: read-only replay on those maps; review focus: tables without the instance key.

**T04 Ground-truth replay gate.** Promote the existing ground-truth scripts into a repeatable read-only harness `groundtruth_replay`: per-player kills and deaths against HLTV scoreboards, per-map round tally against HLTV BO1 final score, empty-round and pre-live checks, identity checks (stamped team id within the match's teams, one id per team). Configurable data source (real silver read-only or scratch). Output: a report with the thresholds of the spec. Acceptance: on current silver it reproduces the numbers (REC 97.99 %/98.09 %) and the audit counts. How to test: harness unit tests on built mini-data; review focus: no write path to production.

**T05 Coverage: window selection and backfill.** Dates to process come from bronze ingestion newer than the last silver build for that date (no look-back setting); add a backfill mode for all missing dates; runs overwrite owned dates including dates that now yield nothing. Acceptance: a bronze date with a late demo is selected; a date with no new data is not; a zero-row date clears stale silver. How to test: window-selection unit tests on built bronze metadata (seam 1); review focus: idempotency, no accidental full rebuild.

**T06 Partition normalisation and range.** Apply the same partition normalisation to every silver table (the match-metadata table kept 0); reject maps with a partition outside 1..5 into the rejected-maps table with a reason. Acceptance: a single-map demo has the same partition in all tables; a partition-80 map is rejected. How to test: seam 1 with two built maps; review focus: join to gold models.

**T07 Rejected maps always refreshed.** The rejected-maps entity is in every window run's list and overwritten even when empty. Acceptance: a run with no rejections clears earlier rows of those dates. How to test: seam 1 (prior art `test_dq_rejected_maps.py`); review focus: ordering after the other entities.

**T08 Deterministic duplicate removal.** Entities that remove duplicates without a total order get a content tiebreak; for round events the survivor is the row whose score sum equals the round number, then the latest start. Acceptance: shuffled input and different thread counts give identical output; the audit's 157 conflicting round keys resolve to the consistent row. How to test: extend `test_dedup_tiebreak_determinism.py` with a conflicting-round case; review focus: entities not yet covered.

**T09 Team-name normaliser parity.** One implementation or an enforced contract for the SQL and Python normalisers; the 8 failing parity cases pass; non-ASCII names do not collapse to empty. Acceptance: `test_team_alias_normalizer_parity.py` passes; "Inner Сircle Academy" resolves. How to test: parity test; review focus: names that collapse to a different team.

**T10 Investigation: gold economy purchases.** Silver holds only pick-up and equip events; gold expects purchase. Propose a derived purchase measure (or retirement of `total_item_value` and purchase counts). Output: proposal with numbers on 20 maps. Acceptance: decision-ready note for the user. How to test: n/a; review focus: definition against buy-phase timing.

### Wave 2 (needs T02, T03)

**T11 Round-instance filtering.** Implement `round_instances` and apply to all silver event and state tables: remove pre-live and pre-restore rows; keep aborted instances with ordinal and flag; keep post-round rows flagged; replace the keep-last-instance rule. Acceptance: no kills, shots, economy rows before live start except flagged aborted; the named restore maps (9100020 m1) give K 175 / D 176 per HLTV after the gold hygiene; round 1 of 2390812 m3 holds only the live segment. How to test: seam 1 builder cases (pre-live restart, knife, restore burst of 10 suicides then live kill, aborted round 12, post-round kill, second demo part); review focus: tables without instance key, determinism.

**T12 Round numbering repair.** Implement `round_numbering` from T02: remove empty rows, correction table applied to every table, winner only when determined, incomplete flag otherwise. Acceptance: tally equals the server score on the T02 fixtures; sides swap at 13/28/34; maps with a deciding round missing are flagged. How to test: seam 1 cases (empty row mid-map, empty row as last round, restored round); review focus: renumbering consistent across tables.

**T14 Clan cleaning relabels.** Event and player tables relabel minority-clan rows with the majority clan instead of deleting; per-map relabel counts reported. Acceptance: no row count changes from cleaning; round-13 purchases kept. How to test: seam 1 (slot changer, stand-in joining); review focus: stand-ins must not be relabelled to the wrong team.

**T15 Player override guard.** Global player overrides apply only if the target belongs to the match's teams when the roster is complete. Acceptance: zEnith does not resolve to voltra in 2396120. How to test: resolver cases through the identity test seam (prior art `test_identity_resolution_silver.py`); review focus: overrides that legitimately cover stand-ins.

**T16 Roster inputs.** Fallback roster as of match date, no benched players, player match performances first; map roster matched by name and order; incomplete map roster completed from the match-date roster. Acceptance: audit classes P4/P5 resolve on the named maps (2390262, 2393598, 9300001 m3). How to test: seam 1 identity cases; review focus: date-boundary handling.

### Wave 3 (needs wave 2 and T01)

**T13 Team stamping (after T11).** Team rows carry the team of their starting-side slot (swap-aware); event-state table stamped; the pre-live inversion is gone. Acceptance: on 2390812 m3 and the 45 audit sample maps no round-1 or swap-boundary row carries the opponent's clan; event-state team id is no longer all null. How to test: seam 1 (round 13 rows with the old clan, round 1 inverted block); review focus: overtime swaps, mid-map clan rename.

**T17 Identity evidence from repaired ids.** Evidence reads repaired steam ids; reviewed purge procedure for ghosts from T01. Acceptance: no new ghost evidence; 2391560 m1 resolves the real player. How to test: seam 1 (twin ids within ±16); review focus: purge is reviewed and reversible.

**T18 Team one-to-one, strict and audited identity.** One id per team on a map; roster overrides a disagreeing clan; strict identity for silver writes; identity audit written for every map. Acceptance: P2a maps (2390483, 2390553) stop sharing an id without touching alias rows; no day written without identity. How to test: resolver and pipeline cases; review focus: strict mode failures must be loud.

**T19 Gold: player side and last-death hygiene.** Player side from the latest live tick of the round; last death per victim per instance (REC); absorbs an earlier open task on this topic (close it as superseded). Acceptance: round 1 has five players per side on the audit maps; K-D replay at least REC level. How to test: seam 2 with built rounds; review focus: parity cases that read these facts.

**T20 Gold: side schedule from observed sides (conditional on T12).** Only for maps T12 leaves irregular. Acceptance: those maps get correct sides. How to test: seam 2; review focus: no change on regular maps.

**T21 Gold data-quality tests.** The tests of spec story 35. Acceptance: each flags its negative control and passes the clean case. How to test: negative-control tests; review focus: thresholds.

**T22 Docs.** Correct the bronze decision "no reparse"; document the round-instance model, relabel rule, coverage rule and gate; update catalog/spec docs touched; assumptions entries with verify commands. Acceptance: docs updated in the same change as code. How to test: doc lint if present.

**T23 Gold economy purchases (conditional on T10 and user decision).** Implement the chosen option.

### Wave 4 (scratch trial, needs approval)

**T24 Scratch silver trial (label `run`).** Run the fixed silver on a sample of about 20 dates (all named acceptance maps) into a scratch prefix or local store; run the gate. Trial measurements: time, memory, rows. Full run is T26. Approval: user, before start.

**T25 Gold build on the scratch sample.** Run gold for the sample from the scratch silver (scratch output only), run the T21 tests and the parity harness on the sample. Output: parity delta versus 30/1/19/21 projected.

**T36 Silver player_states round time from team_states (user-approved scope extension, 2026-11-08).** Fixes `round_time_from_freeze_end` = 0.0 on parser-sampled player rows so `fact_position_sample` is no longer empty on 9 sample dates; removes the position-sample structural-floor DQ test. Runs before T25's gold effect is judged and before T26 so `player_states` is rebuilt once. Acceptance: see the spec section "Position samples (extended scope)". How to test: seam 1 on built cases, scratch rerun of the 9 dates; review focus: join key around round renumbering, memory on large dates.

### Wave 5 (run, needs approval)

**T26 Full silver rebuild and gate (label `run`).** First check who reads silver besides gold_v2 (legacy gold, ML) and report. After the user's approval of the trial numbers: rebuild silver for every bronze date, run the gate on real silver, run the parity replay, write the report. Output and logs location stated in the task. Completion check: gate thresholds met, report written. Afterwards the single gold_v2 rebuild may be requested; it depends on this task. The parity decision (known_deltas) is taken by the user on the replay numbers.

Dependencies: T11, T12 after T02/T03; T13 after T11; T17 after T01 and T16; T18 after T15 and T16; T19 after T11; T20 after T12; T24 after all of waves 1-3; T25 after T24; T36 before T26; T26 after T25 and T36; the gold_v2 rebuild after T26.

## Smoke scenarios (run once on the integrated change, scratch data only)

1. Late-arriving demo: pick a date with known late demos (for example 2026-07-10) and run window selection; the date is selected, silver is built for it in scratch, every bronze map of that date is in silver or in the rejected-maps table with a reason. Expect the number of maps equal to bronze's; timing per date in line with the trial.
2. Pre-live round 1: run silver for maps 2390812 m3, 2393578 m3 and 2393980 m1; round 1 holds only the live segment, each team row carries its own team, no kill precedes the live start. Expect the kills of the three maps to equal HLTV's scoreboard per player.
3. Restore and numbering: run 9100020 m1 (backup restore), 9000170 m1 (replayed round 12), 9100004 m1 (empty row at round 5), 9100001 m3 (deciding round missing); expect K-D equal to HLTV for the first two, round tally 13-10 for 9100004 m1 with the swap at round 13, and 9100001 m3 flagged incomplete or repaired by the T02 rule.
4. Identity: run 2396120 m1-2 (no zEnith as voltra), 2391560 m1 (real player resolves, no ghost), 2390262 (roster by map name), 2390483 m1 (two teams, two ids); expect distinct ids inside the match's teams.
5. Gold sample: build gold for the scratch sample; round 1 has five players per side, deaths counted once per instance, DQ tests green, no map in `fact_map_outcome` with other than two team keys.
6. Gate: the replay on the scratch sample prints all thresholds with pass/fail; running it again gives the same numbers.

## Epic acceptance

- Every spec story is covered by a task; the gate thresholds hold on the T24 sample and, after approval, on the full rebuilt silver.
- Zero maps with empty round rows, zero kills before live start outside flagged aborted instances, all bronze maps present or rejected with a reason, partitions in 1..5, no day without identity.
- Docs updated with the code. The earlier task that T19 absorbs is closed as superseded.
- No write to a real prefix without the user's approval.

## Risks and open points

- Branch base (above); who reads silver (T26); the T02 rule may leave a residual set of maps flagged incomplete; 83 split-demo maps and bronze defects stay for the bronze follow-ups.
- Airflow is down; scheduled selection is tested in isolation only.
- The run of T26 competes for the VPS RAM mutex; estimated hours, not measured (trial T24 measures).

## Follow-ups (not tasks of this epic)

Bronze: foreign demo check at landing, match date from match_datetime, file-name map number (last match), demo-part id at ingest, restore marker in the parser, float cast of steam ids at source. Gold: stale round-level team_hltv_id after parity sign-off. Identity: dim_player_identity CONCAT-NULL key (needs user decision). Operations: restore the Airflow scheduler; sudo read of /etc/cs-platform in an earlier implementer run; the `dbt313` shim on the VPS.
