# dbt Migration Design for the Refactored Gold Layer

> **SUPERSEDED:** this document describes an early
> `dbt-trino` design that predates the actual migration. The gold build now
> runs on **dbt + DuckDB** (`scripts/rebuild_gold_dbt_weekly.py`), not
> `dbt-trino`, and the local Python runner (`pipeline/local_runner.py`) this
> doc migrates away from has since been deleted entirely. Trino now serves
> only read-only BI/Evidence queries against already-built gold tables. Kept
> for historical context only — do not follow its instructions or its
> `dbt-trino` framing as current state. See `pipeline/OPERATIONS_RUNBOOK.md`
> for the current operational flow.

This document defines a phase-2 migration path from the current local gold SQL
runner to a `dbt-trino` project after the enabled gold SQL is aligned with the
current `main.silver` contracts. It is a design artifact only: do not create dbt
project files, change production orchestration, or block the immediate gold
refactor on dbt adoption.

## Goals

- Preserve the enabled gold model contracts currently registered in
  `pipeline/config_local.yaml`.
- Read the current `main.silver` contracts directly, including
  `match_metadata`, fixed bomb lifecycle tables, derived kill keys, and
  `round_time_from_freeze_end` timing.
- Replace Spark-only script constructs with dbt models and dbt tests that can
  run through Trino.
- Start with full-refresh table builds before attempting incremental merge
  behavior through the Trino connector.

## Current Enabled Gold Surface

The initial dbt scope is the enabled model list in `pipeline/config_local.yaml`.
Disabled sniper feature SQL remains outside this migration wave.

| Current model | dbt layer | Upstream dependencies | Key grain |
| --- | --- | --- | --- |
| `gold_player_round_stats` | mart | `stg_silver_*` combat, utility, economy, round, metadata models | `match_id`, `map_partition`, `round_num`, `player_steam_id` |
| `gold_team_round_stats` | mart | `stg_silver_*` team state, combat, damage, bomb, round, metadata models | `match_id`, `map_partition`, `round_num`, `team_id` |
| `gold_opening_duels` | mart | `stg_silver_kill_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num` |
| `gold_trades` | mart | `stg_silver_kill_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `trade_event_key` |
| `gold_objective_events` | mart | `stg_silver_bomb_plant_events`, `stg_silver_bomb_defuses`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num` |
| `gold_economy_round` | mart | `stg_silver_team_states`, `stg_silver_freeze_events`, `stg_silver_economy_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num`, `team_id` |
| `gold_round_timeline_summary` | mart | `stg_silver_freeze_events`, `stg_silver_bomb_plant_events`, `stg_silver_damage_events`, `stg_silver_kill_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num` |
| `gold_damage_sources` | mart | `stg_silver_damage_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num`, `player_steam_id`, `weapon`, `weapon_class_name` |
| `gold_utility_impact` | mart | `stg_silver_flash_events`, `stg_silver_grenade_events`, `stg_silver_damage_events`, `stg_silver_kill_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num`, `player_steam_id` |
| `gold_weapon_usage` | mart | `stg_silver_weapon_fire_events`, `stg_silver_kill_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num`, `player_steam_id`, `weapon`, `weapon_class_name` |
| `gold_clutch_events` | mart | `stg_silver_kill_events`, `stg_silver_economy_events`, `stg_silver_damage_events`, `stg_silver_flash_events`, `stg_silver_round_events`, `stg_silver_match_metadata` | `match_id`, `map_partition`, `round_num`, `player_steam_id` |
| `gold_match_player_summary` | mart | `ref('gold_player_round_stats')`, `ref('gold_team_round_stats')`, `ref('gold_utility_impact')` | `match_id`, `map_partition`, `player_steam_id` |
| `gold_match_team_summary` | mart | `ref('gold_team_round_stats')`, `ref('gold_opening_duels')`, `ref('gold_objective_events')` | `match_id`, `map_partition`, `team_identity_key`, `side_stint_number`, `team_side` |

## dbt Project Shape

Use a conventional three-layer layout:

| Layer | Path | Purpose | Initial materialization |
| --- | --- | --- | --- |
| Sources | `models/sources/silver.yml` | Declare external `main.silver` tables and freshness/test metadata. | Not materialized |
| Staging | `models/staging/silver/stg_silver_*.sql` | Normalize silver names, derive missing stable keys, map lifecycle statuses, and centralize run-scope filters. | View or table, with no incremental behavior |
| Marts | `models/marts/gold/gold_*.sql` | Port the enabled gold model SELECT logic and inter-mart summary dependencies. | Table, run with full refresh |
| Tests | `models/marts/gold/schema.yml`, `tests/gold/*.sql` | Replace embedded `assert_true` checks and registry DQ checks. | dbt test queries |

The first migration should prioritize correctness and reviewability over build
speed. Configure every enabled gold mart as `materialized='table'` and run
`dbt run --full-refresh` for validation windows. Do not use dbt incremental
models until Trino connector behavior is proven for the catalog, table format,
partition pruning, overwrite behavior, and `MERGE` support.

## `main.silver` Sources

Declare one `silver` source with `database: main` and `schema: silver`. The
initial source set should include only the current contracts used by enabled
gold models:

```yaml
version: 2

sources:
  - name: silver
    database: main
    schema: silver
    tables:
      - name: match_metadata
      - name: round_events
      - name: freeze_events
      - name: kill_events
      - name: damage_events
      - name: flash_events
      - name: economy_events
      - name: team_states
      - name: grenade_events
      - name: weapon_fire_events
      - name: bomb_pickup_drop_events
      - name: bomb_plant_events
      - name: bomb_defuses
```

Do not declare or reference `main.silver.bomb_plants`; the refactored gold layer
uses `bomb_pickup_drop_events` for carrier state, `bomb_plant_events` for plant
lifecycle, and `bomb_defuses` for defuse lifecycle.

Recommended staging models:

- `stg_silver_match_metadata`: one row per `match_id`, `map_partition`; expose
  metadata fields currently joined into `base_rounds`.
- `stg_silver_round_events`: round grain with metadata joined through
  `stg_silver_match_metadata`, preserving the no-row-multiplication contract.
- `stg_silver_kill_events`: derive `kill_event_key` from stable row fields and
  expose `round_time_from_freeze_end` as the canonical kill timing field.
- `stg_silver_bomb_plant_events`: expose plant statuses from event types
  `plant_start`, `plant`, and `plant_aborted`; derive start/end ticks from
  `start_tick` and `tick`.
- `stg_silver_bomb_defuses`: expose defuse statuses from event types
  `defuse_start`, `defuse`, and `defuse_aborted`; derive start/end ticks from
  `start_tick` and `tick`.
- `stg_silver_bomb_pickup_drop_events`: expose pickup/drop carrier events for
  future carrier-state marts without mixing them into plant/defuse completion
  counts.
- One staging model each for `freeze_events`, `damage_events`, `flash_events`,
  `economy_events`, `team_states`, `grenade_events`, and `weapon_fire_events`.

Run scoping should move from the current `{{ run_predicate }}` text token to a
dbt macro or var-driven predicate. The macro should support match-date windows
and optional `match_id` plus `map_partition` filters, but it must compile to
plain Trino SQL inside staging or mart `WHERE` clauses.

## Spark SQL Replacement Plan

| Current pattern | dbt-trino replacement |
| --- | --- |
| `CREATE OR REPLACE TEMP VIEW <model>__source AS ...` | The dbt model file is the SELECT. Keep internal CTEs inside the model or promote reusable CTEs to staging/intermediate `ref()` models. |
| `CREATE TABLE ... USING delta AS SELECT ...` | Remove table DDL from model SQL. Let dbt table materialization issue the catalog-specific create statement through Trino. |
| `MERGE INTO ... WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *` | Phase 1: no merge. Use `materialized='table'` and full-refresh rebuilds. Phase 2: evaluate dbt incremental with explicit `unique_key` and explicit column lists after connector validation. |
| `assert_true(<condition>, '<message>')` | Move checks to dbt schema tests or singular SQL tests. Failing test queries should return violating rows, not raise Spark expressions. |
| `LEFT ANTI JOIN` | Use Trino-compatible `NOT EXISTS` for anti-joins, or `LEFT JOIN ... WHERE right.key IS NULL` where the join key is not nullable. Prefer `NOT EXISTS` for DQ tests. |

When incremental models are revisited, avoid `SET *` semantics. Define stable
column lists in the model contract, configure `unique_key`, and validate whether
the active Trino connector supports the required `MERGE`, delete, insert, and
overwrite operations for the target table format.

## dbt Test Design

Use dbt tests as the first-class DQ surface. Keep the existing Python SQL
contract tests during the migration; dbt tests should add executable warehouse
checks after dbt models exist.

### Key Tests

For every enabled gold mart, add not-null tests for each business key column and
a composite uniqueness test. To avoid adding package dependencies in phase 1,
implement composite uniqueness as singular SQL tests that return duplicated key
groups. A later dbt package decision can replace these with a generic
`unique_combination_of_columns` test if desired.

Required composite uniqueness tests:

- `gold_player_round_stats`: `match_id`, `map_partition`, `round_num`,
  `player_steam_id`
- `gold_team_round_stats`: `match_id`, `map_partition`, `round_num`, `team_id`
- `gold_opening_duels`: `match_id`, `map_partition`, `round_num`
- `gold_trades`: `trade_event_key`
- `gold_objective_events`: `match_id`, `map_partition`, `round_num`
- `gold_economy_round`: `match_id`, `map_partition`, `round_num`, `team_id`
- `gold_round_timeline_summary`: `match_id`, `map_partition`, `round_num`
- `gold_damage_sources`: `match_id`, `map_partition`, `round_num`,
  `player_steam_id`, `weapon`, `weapon_class_name`
- `gold_utility_impact`: `match_id`, `map_partition`, `round_num`,
  `player_steam_id`
- `gold_weapon_usage`: `match_id`, `map_partition`, `round_num`,
  `player_steam_id`, `weapon`, `weapon_class_name`
- `gold_clutch_events`: `match_id`, `map_partition`, `round_num`,
  `player_steam_id`
- `gold_match_player_summary`: `match_id`, `map_partition`, `player_steam_id`
- `gold_match_team_summary`: `match_id`, `map_partition`, `team_identity_key`, `side_stint_number`, `team_side`

### Accepted Values

Model schema tests should cover categorical fields that currently have embedded
or registry DQ checks:

- `gold_player_round_stats.multikill_class`: `0k`, `1k`, `2k`, `3k`, `4k`, `5k`
- `gold_team_round_stats.buy_type`: `eco`, `force`, `full`
- `gold_objective_events.objective_outcome`: `defused`,
  `planted_no_defuse`, `plant_attempt_only`, `no_objective`
- `gold_objective_events.bomb_site`: `A`, `B`, `UNKNOWN`
- `gold_round_timeline_summary.round_timeline_profile`: `post_plant`,
  `combat_no_plant`, `slow_or_timeout`
- `gold_opening_duels.opening_killer_side` and `opening_victim_side`: `CT`,
  `T`, `UNKNOWN`
- `gold_clutch_events.clutch_team_side`: `CT`, `T`
- `gold_clutch_events.opponent_team`: `CT`, `T`, `Unknown`

### Bomb Lifecycle Semantics

Add singular dbt tests under `tests/gold/` for lifecycle semantics that are too
specific for generic tests:

- `gold_objective_events` has no row where `successful_plants > plant_attempts`.
- `gold_objective_events` has no row where `successful_defuses > defuse_attempts`.
- Plant attempts are derived from `bomb_plant_events` event types
  `plant_start`, `plant`, and `plant_aborted`, not from pickup/drop events.
- Successful plants count only `event_type = 'plant'`.
- Defuse attempts are derived from `bomb_defuses` event types `defuse_start`,
  `defuse`, and `defuse_aborted`.
- Successful defuses count only `event_type = 'defuse'`.
- `gold_team_round_stats` plant and defuse aggregates reconcile to
  `gold_objective_events` at `match_id`, `map_partition`, `round_num`, and
  team grain.
- No dbt model or source test references `main.silver.bomb_plants`.

### Referential and Range Tests

Port registry DQ checks as dbt tests:

- Round-grain marts reference `stg_silver_round_events` by `match_id`,
  `map_partition`, `round_num`.
- Count metrics such as kills, deaths, assists, shots, damage, plant attempts,
  and defuse attempts are non-negative.
- Rate metrics in match summaries remain within `0` and `1`.
- Match summaries reconcile to their upstream marts after each full-refresh run.

## Migration Sequence

1. Create the dbt project skeleton in a separate task with `dbt-trino` profiles
   targeting `main.gold_stage` for staging/intermediate outputs and `main.gold`
   for marts.
2. Add `sources.yml` for `main.silver` and compile-only staging models for
   current silver contracts. Validate that source names resolve without changing
   silver schemas.
3. Port one low-dependency mart, preferably `gold_opening_duels`, as a table
   model and add not-null, uniqueness, accepted-values, and reconciliation tests.
4. Port remaining independent round/event marts, using existing SQL CTE names
   where possible to keep review diffs small.
5. Port summary marts only after their upstream mart refs are in place.
6. Run `dbt build --full-refresh` for the same validation windows used by the
   gold refactor acceptance demo, then compare row counts and selected metrics
   against the current runner outputs.
7. After table/full-refresh parity is stable, create a follow-up task to test
   incremental materialization against the deployed Trino connector and table
   format. Only then decide whether to replace full-refresh builds with
   incremental merges.

## Decisions for Initial Adoption

- dbt is phase 2. It is not required for the immediate gold/silver contract
  refactor acceptance.
- No silver schema changes are required. All contract adaptation belongs in dbt
  staging models and gold marts.
- Full-refresh table materialization is the initial mart strategy.
- Incremental behavior is deferred until connector behavior is validated with a
  small mart and explicit keys.
- Embedded Spark assertions become dbt tests, with singular SQL tests for
  reconciliation and lifecycle checks.
- The disabled sniper feature SQL remains out of the initial enabled-gold dbt
  scope unless a later task explicitly adds it.
