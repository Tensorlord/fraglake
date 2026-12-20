# Power BI Semantic Contracts

## Scope
This document defines the production semantic contract for `main.gold_powerbi` views.
These views are intentionally thin and source from `main.gold` marts only.

## Ownership
- Data product owner: Gold Layer Team (`#gold-layer`)
- BI consumer owner: Analytics / Power BI Team (`#analytics-bi`)
- Escalation path: open an issue

## Refresh Assumptions
- Gold marts refresh through the local orchestrator schedule.
- `main.gold_powerbi` views are non-materialized and reflect latest committed gold data.
- Refresh expectation for BI consumers: data is considered fresh after a successful gold pipeline run.

## Naming Convention
- View names: `v_<domain_entity>` in `snake_case`.
- Columns: scalar-only, explicit aliases, `snake_case`.
- No nested structs, arrays, or maps in consumer-facing contracts.

## Stable Contracts
The authoritative executable contract is maintained in:
- `pipeline/sql/powerbi_semantic_contract_validation.sql`
- `pipeline/sql/powerbi_performance_slo_validation.sql`
- `pipeline/sql/gold_identity_quality_profiling.sql`

Covered semantic views:
- `v_dim_match`
- `v_match_team_summary`
- `v_match_player_summary`
- `v_team_round_stats`
- `v_player_round_stats`
- `v_player_position_samples`
- `v_player_position_samples_wide`
- `v_player_position_tendencies`
- `v_opening_duels`
- `v_objective_events`
- `v_economy_round`
- `v_utility_impact`
- `v_sniper_player_map_features`
- `v_sniper_feature_freshness`

Each view contract includes:
- Required column name set.
- Expected scalar data types.
- Drift checks for missing, unexpected, and type-mismatched columns.

## Position Analytics Contract
`gold_player_position_samples` is the lean base fact for player location analytics.
Its grain is `match_id`, `map_partition`, `round_num`, `player_steam_id`, and
`sample_offset_seconds`, with accepted offsets `10`, `25`, and `40` only.
The base fact does not persist kills, deaths, opening flags, or `round_won`.
Those metrics remain owned by existing gold combat/outcome facts and are joined
in `v_player_position_samples` and `v_player_position_samples_wide` for BI use.

Position validation must avoid unbounded silver `player_states` scans. Use
the gold marts or `main.gold_powerbi` views with explicit date or match filters.
`v_semantic_position_sample_quality` reports semantic quality issues for blank
`player_last_place_name`, duplicate declared-grain rows, and sample offsets
outside `10`, `25`, and `40`.

## Identity Quality Profiling
Identity profiling is published as audit views in `main.gold_powerbi`:
- `v_identity_quality_summary` reports blank raw display/clan fields, missing canonical IDs/names, missing identity statuses, and side/clan risk metrics.
- `v_identity_alias_fragmentation` groups raw player/team aliases by canonical `player_hltv_id` or `team_hltv_id` and highlights unresolved rows where the canonical ID is null.
- `v_identity_status_distribution` tracks resolver status coverage by core player/team mart.

These views are non-blocking. Use `needs_review` or `needs_resolution` rows to prioritize cleanup and Power BI slicer investigations while preserving raw audit aliases such as `player_raw_name` and `team_raw_clan_name`.

## Gold Mart Identity Columns

Additive column changes per the Deprecation Policy (new columns only; no renames/removals).
The following per-actor HLTV id columns were added to gold marts so canonicalization
never resorts to name-matching; they are registered in the executable contract surface
(`pipeline/sql/gold_identity_quality_profiling.sql` `canonical_field_rows`) and gated by
WARN DQ tests (dangling ids are triaged, never silently dropped):

- `main.gold.gold_trades` (all `INTEGER`, carried raw from the kill-event staging chain):
  - `traded_player_hltv_id` — HLTV id of the traded (killed) player.
  - `original_killer_hltv_id` — HLTV id of the player whose kill got traded.
  - `trade_killer_hltv_id` — HLTV id of the player executing the trade kill.
- `main.gold.gold_clutch_events` (both `INTEGER`):
  - `player_hltv_id` — HLTV id of the resolved clutching player (event-chain roster).
  - `player_team_hltv_id` — HLTV team id of the clutching player's team, derived from
    identity-resolved silver `player_states` where available.
- `main.gold.gold_objective_events` (both `INTEGER`, carried raw from the bomb staging chain):
  - `planting_actor_hltv_id` — HLTV id of the player who successfully planted (T-side-filtered), falling back to the actor of any T-side plant attempt when no successful plant is recorded — mirroring `planting_clan_name` semantics.
  - `defusing_actor_hltv_id` — HLTV id of the successful defuser (fallback to any defuse attempt's actor when no successful defuse is recorded).

`main.gold_powerbi.v_objective_events` is intentionally unchanged (no view changes were
made); the new objective columns are available on the underlying mart only.

## Gold Mart Canonical Player Name Columns

Additive column changes per the Deprecation Policy (new columns only; no renames/removals).
`player_canonical_name` (and per-actor variants) is materialized in every agent-read
event mart, resolved by LEFT JOIN against `dim_players` keyed on the per-actor HLTV id
the mart already carries — **never by name-matching**. Unmapped players yield a NULL
canonical name plus an `identity_status` flag carried from silver `player_states`
(fallback canonical name likewise from silver `player_states`); raw `*_name` /
`*_clan_name` columns are retained untouched (immutable history). All new columns are
`VARCHAR`, registered in the executable contract surface
(`pipeline/sql/gold_identity_quality_profiling.sql` `canonical_field_rows` /
`v_identity_status_distribution`), and covered by each mart's `schema_contract` test:

- `main.gold.gold_opening_duels`:
  - `opening_killer_canonical_name`, `opening_killer_identity_status`
  - `opening_victim_canonical_name`, `opening_victim_identity_status`
- `main.gold.gold_utility_impact`:
  - `player_canonical_name`, `player_identity_status`
- `main.gold.gold_weapon_usage`:
  - `player_canonical_name`, `player_identity_status`
- `main.gold.gold_trades`:
  - `traded_player_canonical_name`, `traded_player_identity_status`
  - `original_killer_canonical_name`, `original_killer_identity_status`
  - `trade_killer_canonical_name`, `trade_killer_identity_status`
- `main.gold.gold_clutch_events`:
  - `player_canonical_name`, `player_identity_status`
- `main.gold.gold_objective_events`:
  - `planting_actor_canonical_name`, `planting_actor_identity_status`
  - `defusing_actor_canonical_name`, `defusing_actor_identity_status`

No `gold_powerbi` view changes here (they are T7 of the epic, a separate task); the new
columns are available on the underlying marts only.

## Gold Mart Canonical Team Name Columns

Additive column changes per the Deprecation Policy (new columns only; no renames/removals).
`team_canonical_name` (and per-actor variants) is materialized in every agent-read event
mart, resolved by LEFT JOIN against `dim_team` keyed on the team HLTV id — **never by
name-matching**. The join key follows the mart grain: match-scope marts key on
`team1_hltv_id`/`team2_hltv_id`, actor-scope marts key on the per-actor team id carried
from silver `player_states` identity resolution (`player_team_hltv_id`), and
`gold_economy_round` keys on a per-(match, map, round, team) team id from silver
`team_states`. Unmapped teams yield a NULL canonical name; raw `*_clan_name` columns are
retained untouched (immutable history). `gold_economy_round` additionally carries the
silver `team_states` canonical as fallback plus `team_identity_status`. New columns are
`INTEGER` (team hltv ids) or `VARCHAR` (canonical names / status), registered in the
executable contract surface (`pipeline/sql/gold_identity_quality_profiling.sql`
`canonical_field_rows` / `v_identity_status_distribution`), and covered by each mart's
`schema_contract` test:

- `main.gold.gold_player_round_stats`:
  - `team_canonical_name` — canonical team display name of the player's team (per-player
    `player_team_hltv_id` from silver `player_states`).
- `main.gold.gold_match_player_summary`:
  - `team_canonical_name` — canonical team display name of the player's team, rolled up
    from `gold_player_round_stats` per-player team identity.
- `main.gold.gold_opening_duels` (per actor; team ids `INTEGER`, names `VARCHAR`):
  - `opening_killer_team_hltv_id`, `opening_killer_team_canonical_name`
  - `opening_victim_team_hltv_id`, `opening_victim_team_canonical_name`
- `main.gold.gold_trades` (per actor):
  - `traded_player_team_hltv_id`, `traded_player_team_canonical_name`
  - `original_killer_team_hltv_id`, `original_killer_team_canonical_name`
  - `trade_killer_team_hltv_id`, `trade_killer_team_canonical_name`
- `main.gold.gold_clutch_events`:
  - `team_canonical_name` — canonical team display name of the clutching player's team
    (via the existing `player_team_hltv_id` join key).
- `main.gold.gold_utility_impact` / `main.gold.gold_weapon_usage`:
  - `player_team_hltv_id`, `team_canonical_name` — player's team id + canonical name.
- `main.gold.gold_economy_round`:
  - `team_hltv_id`, `team_canonical_name`, `team_identity_status` — per-round team
    identity from silver `team_states`, canonical name via `dim_team` join with the
    silver canonical as fallback.
  - Conflict policy: silver `team_states` can carry BOTH
    match team ids for one (match, map, round, team_id) — measured 170 of 3742
    economy rows (4.5%) in the dev window 2026-03-17, always the match's
    team1/team2 id pair. The pre-review numeric `MAX(team_hltv_id)` pick was a
    silent coin-flip disagreeing with the tick majority in 85/170 (50%), i.e. 2.3%
    of economy rows carried the opponent's id. The
    materialized id now follows **TICK-MODE**: the id held by the majority of
    `team_states` ticks within the group wins; an exact tie goes to the id with the
    EARLIER first tick (deterministic; no ties observed in the dev window). Such
    rows are tagged `team_identity_status = 'conflict_tick_mode'` (never the silver
    `'auto_confident'`), so BI consumers can filter them. On conflict rows the raw
    `clan_name` may show the opponent's spelling while `team_canonical_name`
    follows the tick-majority pick.
- `main.gold.gold_objective_events` (per actor):
  - `planting_actor_team_hltv_id`, `planting_actor_team_canonical_name`
  - `defusing_actor_team_hltv_id`, `defusing_actor_team_canonical_name`

No `gold_powerbi` view changes here (they are T7 of the epic, a separate task); the new
columns are available on the underlying marts only.

## Sniper-Derived Semantics
- Upstream source ownership: Gold ML Features (`main.gold_ml`).
- Consumer semantic ownership: Gold Layer + Analytics BI shared contract (`main.gold_powerbi`).
- Selected governed sniper outputs exposed:
  - `gold_sniper_recent_form_l5_maps`
  - `gold_sniper_map_specific_form_prev_maps`
  - `gold_sniper_role_share_prev_maps`
  - `gold_sniper_team_economy_prev_maps`
- Consumer entrypoint:
  - `v_sniper_player_map_features` at player-map grain for additive joins with `v_match_player_summary`.

## Sniper Refresh and Freshness Expectations
- Sniper semantic views are non-materialized and reflect latest committed upstream `main.gold_ml` feature rows.
- Expected freshness target: latest successful gold/sniper refresh within 24 hours for production BI dashboards.
- Freshness monitor:
  - `v_sniper_feature_freshness` provides `max_match_datetime`, `max_match_date`, and source row counts.

## Rollback Strategy
1. Keep existing `v_match_player_summary` consumption path unchanged.
2. Roll back dashboard joins to `v_match_player_summary` only if sniper metrics regress.
3. Validate rollback by re-running representative queries and contract checks.
4. Re-enable sniper join usage only after `v_sniper_semantic_validation_summary` returns all `pass`.

## Deprecation Policy
1. Additive changes:
- New columns are allowed but must be documented in this file and added to contract SQL.

2. Renames/removals:
- Never remove or rename a published column in-place.
- Introduce replacement column first.
- Keep legacy column for at least two release cycles.
- Mark legacy column as deprecated in release notes and this document.
- Remove only after BI owner sign-off and dashboard migration confirmation.

3. Backward compatibility rollout:
- Phase 1: publish replacement + retain legacy alias.
- Phase 2: migrate dashboards/reports to replacement.
- Phase 3: validate zero usage and then retire legacy column.

## Contract Check Operation
Run after deploying/refreshing semantic views:

```sql
SELECT *
FROM main.gold_powerbi.v_semantic_contract_column_drift
ORDER BY drift_type, view_name, column_name;

SELECT *
FROM main.gold_powerbi.v_semantic_position_sample_quality
ORDER BY issue_type, match_id, map_partition, round_num, player_steam_id, sample_offset_seconds;

SELECT *
FROM main.gold_powerbi.v_semantic_contract_validation_summary
ORDER BY drift_type;

SELECT *
FROM main.gold_powerbi.v_powerbi_query_performance_slo
ORDER BY query_name;

-- v_powerbi_freshness_slo_status: RETIRED -- read
-- main.logs.gold_pipeline_runs, since retired with no
-- live replacement. See pipeline/POWERBI_PERFORMANCE_SLO.md Incident A.

SELECT *
FROM main.gold_powerbi.v_sniper_semantic_join_integrity;

SELECT *
FROM main.gold_powerbi.v_sniper_semantic_feature_coverage;

SELECT *
FROM main.gold_powerbi.v_sniper_semantic_validation_summary
ORDER BY check_name;

SELECT *
FROM main.gold_powerbi.v_identity_quality_summary
WHERE status = 'needs_review'
ORDER BY issue_rate DESC, issue_count DESC;

SELECT *
FROM main.gold_powerbi.v_identity_alias_fragmentation
WHERE fragmentation_status <> 'ok'
ORDER BY unresolved_rows DESC, raw_name_alias_count DESC, raw_clan_alias_count DESC;

SELECT *
FROM main.gold_powerbi.v_identity_status_distribution
ORDER BY table_name, entity_type, row_count DESC;
```

`issue_count = 0` across all drift categories is required for sign-off.

Performance/freshness sign-off is defined in `pipeline/POWERBI_PERFORMANCE_SLO.md`.
Identity quality profiling is an audit aid for BI cleanup and is not a semantic contract release gate unless a separate threshold is approved.
