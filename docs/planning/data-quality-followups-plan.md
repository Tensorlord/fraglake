# Data-quality follow-ups before the Gold V2 rebuild: plan

Spec: `docs/planning/data-quality-followups-spec.md`.

## Approach

Seven independent code tasks in one wave plus one read-only investigation; each task fixes one defect in the
existing module that owns it (no new pipelines). Live writes come after release as run tasks.

Modules reused: gold driver `rebuild_gold_v2_dbt_weekly.py` (`build_dbt_v2_argv`), gold dbt models
(`int_team_round_state`, `fact_economy_round.py`, `fact_player_round.py`, `int_position_sample_player_states_scoped`,
`gold_rejected_maps_keys`), silver `map_layout.py` / `rejected_maps_dq.py` / `duplicate_recordings.py`, bronze
`pipeline/cs_data_pipeline/utils/duplicate_demo_check.py` and `pipeline/dags/tasks/shared/slack_alerts.py`, identity
`postgres_repository/results.py` (`_upsert_player_identity`), `observation_order.py`, `_sql.py`,
`tools/identity_mapping_ui/`. New modules: gold `int_map_non_players` (capability: non-player keys of a map),
identity `postgres_repository/observation_replay.py` and `pipeline/scripts/repair_identity_dictionary.py`
(capability: replay evidence observations into the dictionary).

## Wave 1 (all independent; shared gold files are merged by the wave)

### T1 — buildable indirect test selection
- Scope: `build_dbt_v2_argv` adds `--indirect-selection buildable` to both phases when tests run. No selector or
  test relocation. Exclusion: legacy marts themselves.
- Acceptance: spec A.
- How to test:
  1. Implementer tests: argv assertion in `gold/tests/test_gold_v2_build_chain.py`; new offline `dbt ls` test (pattern
     of `test_silver_source_path.py`, fake credentials) asserting every selected test's parents are built in the same
     phase and `dq_team_id_in_match_teams` is in the terminal phase. No TDD needed (one flag).
  2. Review focus: that `buildable` does not drop gold_v2 tests (compare counts int 152 / terminal 337 from the research).

### T2 — freeze spend only with matching counts
- Scope: `int_team_round_state.sql` (+ `schema_int_intermediates.yml`) carries `fs_exact_alive_players`,
  `fe_exact_alive_players`; `fact_economy_round.py` sets `freeze_spend` NULL when missing or different; replace the
  formula test in `schema_fact_economy_round.yml`; new DQ test `freeze_spend >= 0`; examine the two -50 round-1 rows
  and decide their rule from evidence (record it in the gold_v2 economy spec); document the
  25 one-team rounds and file a silver follow-up for them.
- Acceptance: spec B.
- How to test:
  1. Implementer tests: extend `test_gold_v2_freeze_spend_boundary_order.py` (real int + mart in DuckDB): 4->5, 5->4,
     5->5, missing start; add `alive_players` to `TES_TYPES` in `test_gold_v2_team_round_state_live_instance.py`;
     negative controls in `test_silver_integrity_dq_negative_controls.py` for the new DQ test. TDD worthwhile for the
     NULL rule (small, spec-defined cases).
  2. Review focus: no mart schema change; downstream readers of `freeze_spend` (none in ML per research) tolerate NULL.

### T3 — drop non-players from gold
- Scope: new `int_map_non_players` (window-scoped read of silver `player_event_states`, rows with
  `is_non_player = true`); declare `is_non_player` in the gold silver source; `fact_player_round.py` drops flagged ids
  from the passive roster; `int_position_sample_player_states_scoped.sql` / `fact_position_sample` drop flagged ids and
  apply the roster rule on all maps; document that false on maps without
  `player_event_states` rows means not judged, and correct the "Not changed" line.
- Acceptance: spec C.
- How to test:
  1. Implementer tests: extend `test_gold_v2_player_round_roster.py` and `test_gold_v2_fact_position_sample.py` with a
     `player_event_states` fixture: flagged passive id excluded, flagged event actor kept, NULL and false kept, map
     without the table unchanged, coach-like position rows on an unflagged map removed by the roster rule.
  2. Review focus: keys unchanged; `fact_team_round` identity vote and `fact_match_player` totals; window scoping of
     the new model (no full-table read).

### T4 — land the genuine demo over a foreign copy, alert
- Scope: `duplicate_demo_check.py` returns refusals plus "landed over" notes using the existing team-name counts;
  `refuse_duplicate_demos` in `pipeline/dags/tasks/parquet_conversion_tasks.py` sends one Slack message per run via
  `send_slack_message`; `scripts/merge_split_quarantine_to_bronze.py` honours the same result; a runbook entry ("Wrong map landed first"). Document that the alert is a log line where
  `SLACK_WEBHOOK_URL` is unset.
- Acceptance: spec D.
- How to test:
  1. Implementer tests: `pipeline/tests/unit/test_duplicate_demo_check.py` with the `kill_rows` builder: 0 vs 2 lands,
     1 vs 1 refused, 2 vs {0, 2} refused, within-batch unchanged; the stubbed-Airflow task test asserts Slack called
     exactly once per run on a landing over, never otherwise. TDD worthwhile (decision table).
  2. Review focus: no path lands a genuine duplicate twice; the other callers (split strict backfill, merge script).

### T5 — fix: persist the layout verdict, exclude from gold
- Scope: `silver/pipeline/map_layout.py` result feeds a new reason in `rejected_maps_dq.py` (shape of l.665-686),
  wired through `duplicate_recordings.py` / `duckdb_entity_pipelines.py`; reason kept out of
  `rejected_maps_purge.py`; `gold/models/marts/gold/gold_rejected_maps_keys.sql` excludes it; the docs on rejected maps and on the silver and gold conventions.
- Acceptance: spec E (first two bullets).
- How to test:
  1. Implementer tests: change `test_a_mislabelled_map_that_is_no_duplicate_is_reported_and_kept`
     (`test_duplicate_recordings.py`) to expect the new reason and kept rows; cases for a map outside the window, a map
     the layout cannot judge, the purge list; gold test that the reason is excluded.
  2. Review focus: no rows purged; a map that is both duplicate and mislabelled keeps one reason consistent with
     the existing precedence.

### T6 — investigation: wrong name or wrong map number
- Scope: read-only. For each flagged map (list from an earlier epic's rule, ~71), match per-player kills and deaths from
  silver against HLTV `player_map_performances` for every map number of the match; classify "wrong name", "demo under
  another map number", "undecided"; recommend relabel, partition swap or keep excluded. Output:
  a report plus CSV. No repo change except, if useful, the
  facts learned.
- Acceptance: every flagged map classified with evidence; counts per class; follow-up created with the
  recommendation.
- How to test:
  1. Implementer tests: none (read-only analysis); the report states queries and spot checks of 3 maps per class.
  2. Review focus: the matching method (players shared across maps of the match).

### T7 — conflict view
- Scope: `v_player_identity_conflicts` in `_sql.py` schema SQL; UI needs-review tab shows it
  (`tools/identity_mapping_ui/queries.py`, `app.py`).
- Acceptance: spec F.
- How to test:
  1. Implementer tests: Postgres tests (pattern of `test_identity_recency_postgres.py` / 
     `test_identity_resolution_postgres.py`) parametrized over both processing orders: the view lists both ids and the
     older/newer flag, stored row unchanged; no row for the same player twice, for another player only in
     needs_review/unresolved observations, or for a rerun that now resolves to the stored player. UI query test.
  2. Review focus: view cost on the live table sizes (prototype 42 ms) and that it adds no write path.

### T8 — dictionary repair command
- Scope: `postgres_repository/observation_replay.py` (planning query + replay through the writer upsert exposed as a
  method, not through `_write_resolution_result_cur`); `pipeline/scripts/repair_identity_dictionary.py` (report-only by
  default, `--apply` with a backup of the affected rows, one transaction, DSN from `IDENTITY_RESOLUTION_POSTGRES_DSN`);
  shared Postgres test fixtures; a runbook entry for the repair.
- Acceptance: spec G except the live apply.
- How to test:
  1. Implementer tests: per-test Postgres DB with stale rows made by direct UPDATE: dry run reports and changes
     nothing; apply gives the values written in the test; second apply changes nothing (including `updated_at`);
     every exclusion unchanged; backup exists before the first change. TDD worthwhile.
  2. Review focus: exclusions (overrides, do-not-map via `to_regclass`, needs_review); no second copy of the order
     rule; transaction and backup ordering.

## Smoke scenarios (after wave 1, executor: agent)

1. Gold with tests: on the home server, `lake_runs start gold --test --scratch <name>` for a one-week window that
   contains a coach-flagged map and a negative-freeze-spend round: every phase runs, no "does not exist" error,
   `dq_team_id_in_match_teams` and the `freeze_spend >= 0` test run and pass; flagged ids absent from
   `fact_player_round` passive rows and `fact_position_sample`; the round has NULL `freeze_spend`. The run takes
   about as long as a gold window without `--test` plus the test phase (no full-table read from the new model).
2. Mislabelled maps: silver scratch run for one date holding a flagged map: `dq_rejected_maps` has the new reason,
   the map's rows remain in the other silver tables; gold on that scratch silver excludes the map.
3. Identity repair: restore the latest live identity dump into a throwaway Postgres 17, run the repair report:
   counts near spec G; `--apply` there, then a second run reports nothing; the conflict view returns rows and the UI
   needs-review tab shows them (local run against the throwaway DB).
4. Landing check: run the landing task function on one recorded pair (foreign copy landed first, genuine
   incoming) with Slack captured: the genuine demo lands, exactly one message names both keys and the date.

Full check inputs: the CI commands of the triggered workflows (spec "Full check").

## Waves 2-6 (added during the epic)

Added 2026-12-04 from the closed tasks and the epic comments; T6 classified 71 flagged maps (24 wrong name,
35 other map number, 1 foreign demo, 11 undecided; a follow-up was filed). Wave 1 also filed a follow-up (silver one-side
`team_states`, the 25 one-team rounds of T2).

### Wave 2: user decisions after wave 1
- Decision 1: the 11 mislabelled maps the kill layout does not flag (5 swap partners, 6 wrong names,
  from the HLTV K-D matching) go on silver's manual rejected-maps list with the reason
  `mislabelled_map_name`; gold excludes them through `gold_rejected_maps_keys`, silver keeps their rows. Spec E.
- Decision 2: on round 1, `freeze_spend` is NULL when the freeze start money is below 800 per alive player
  (team) or below 800 (player): a demo recorded after round-1 purchases (677 team rows, 372 maps).
  `gold/gold_pipeline/freeze_spend.py`, both marts, both freeze-spend DQ tests. Spec B.
- Decision 3: the mapping UI's Dictionary conflicts tab hides manual-override conflicts by default, with a
  control to show them; the view is unchanged. Spec F.
- Decision 5: `TESTING.md` with the Full check (jobs 1-7 from the triggered workflows, 8 silver
  rejected-maps tests, 9 pipeline unit tests); the user approved it as written.

### Wave 3: smoke round 1
- Coaches stayed in `fact_player_round` (125 rows) and `fact_match_player` (14) through zero-damage
  World/C4 self-damage counted as an event. User decision: a flagged id stays in a round only with a kill, death,
  assist or non-zero damage. Spec C amended.

### Wave 4: full check round 1
- Job 1: the `player_event_states` columns block in `gold/models/sources/silver.yml` broke the
  lightweight source-test guard; the column meaning moved into the table description, the guard is unchanged.
- Job 9: a stale test stand-in for `_refuse_duplicate_demo` returned None; it returns `[]` now (no script
  change).

### Wave 5: investigation of full check round 1
- Job 9: 25 tests failing with `LakeSettingsError` (already failing on the merge base) inject fake
  `OVH_S3_*` values themselves. The job's `FileExistsError` setup errors came from the runner's shared checkout, not
  from code; later rounds use a fresh checkout per job.

### Wave 6: user decisions after smoke round 2
- Self-damage and World damage no longer keep a flagged id: only a kill, death, assist or damage to or
  from another player does (rule once in `gold/gold_pipeline/non_players.py`); the `fact_clutch` clutch roster follows
  the same rule, so its rows stay and only the clutcher columns of 58 rows change. Spec C amended.

Smoke round 3 and full check round 3 passed; the epic review approved it with notes only (follow-ups in a
separate epic). Released.

## After release (run tasks, label `run`, each needs the user's approval)
- R1 identity repair on live: backup, report, then apply (spec G).
- R2 silver live rerun of the dates holding flagged maps (persist the new reason), with the 12g config for heavy days.
- R3 gold_v2 rebuild with `--test` (depends on R2 and the epic).
