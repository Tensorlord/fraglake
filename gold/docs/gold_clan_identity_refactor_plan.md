# Gold Clan Identity Refactor Plan

> ## STATUS — reconciled 2026-08-13
>
> The additive phase of this plan (Tasks 1–6) was shipped on 2026-04-30 in
> commits "Add explicit clan identity columns" and
> "Drop legacy team output columns". The later epic "canonical team/player
> identity: fix gold facts at source" now re-frames the remaining work:
> canonical-first views with display-preserving fallback, instead of
> display-identity migration at the gold-consumer layer.
>
> | Prior task | Disposition | Evidence / one-line reason |
> |---|---|---|
> | 1 — Explicit side/clan aliases | **EXECUTED** (with deviations) | `player_side` + `player_clan_name` present in gold_player_round_stats / gold_weapon_usage / gold_utility_impact / gold_clutch_events; ambiguous `player_team` / `team` dropped from outputs. Deviations: gold_economy_round kept `team`/`clan_name` with **no** `team_side`/`team_clan_name` aliases; gold_match_player_summary has `player_clan_name` but no `player_side` (it also has no `player_team`). |
> | 2 — gold_damage_sources clan columns | **EXECUTED** | `player_side`/`player_clan_name`/`player_hltv_id` present (see gold/pipeline/sql/gold_identity_quality_profiling.sql and schema_combat_utility.yml). |
> | 3 — gold_utility_impact clan columns | **EXECUTED** | Final SELECT carries `player_clan_name`, `player_hltv_id`, `player_side` (gold_utility_impact.py). |
> | 4 — Role-specific event naming | **EXECUTED** (with deviation) | gold_trades has `traded_/original_killer_/trade_killer__clan_name` + `*_side`; gold_opening_duels has `opening_*_side`/`opening_*_clan_name`/`opening_*_hltv_id`; gold_objective_events has `planting_/defusing_clan_name`. Deviation: `opening_*_team` were renamed to `opening_*_side` (removed, not kept as legacy) — consistent with the project decision to remove ambiguous legacy columns. |
> | 5 — Schema docs and tests | **EXECUTED** | schema_*.yml carry `accepted_values` tests on `*_side` columns (schema_combat_utility.yml:32,100,174,247–267; schema_event_objective.yml:73,79,190) and side-vs-clan descriptions. |
> | 6 — DQ profiling | **EXECUTED** | gold/pipeline/sql/gold_identity_quality_profiling.sql (3 audit views: v_identity_quality_summary, v_identity_alias_fragmentation, v_identity_status_distribution) + gold/tests/test_identity_quality_profiling_sql.py. Gap: measures blanks/leakage/fragmentation/status but **not dangling ids** (id present but fails to join dim_team/dim_players) and skips gold_clutch_events + gold_economy_round. |
> | 7 — gold_match_team_summary_by_clan | **STALE** | The v2 model **never existed** (repo grep finds the name only in this doc). The shipped gold_match_team_summary (gold_match_team_summary.py present in the pre-conversion Trino SQL too) already groups by `team_identity_key` (`hltv:<id>` with clan fallback) + `team_side` + `side_stint_number`, so no `MAX(clan_name)` over mixed-side groups at identity level; but the by-clan merged model (1 row per match/map/clan) was never built. The remaining intent is superseded by the canonical-first views of the identity epic. |
> | 8 — Consumers use `*_clan_name` for display | **SUPERSEDED** | Replaced by canonical-first views with display-preserving fallback (hltv id → canonical name → `*_clan_name` → match `team1/2_name`), not a display-only `*_clan_name` consumer migration. |
>
> Reconciliation detail: `gold/docs/reports/identity_coverage_report.md`.

## Scope

Refactor the gold layer so display/team identity is based on `clan_name` or role-specific clan fields, not side labels such as `player_team`, `team`, or side IDs where those represent `T`/`CT`.

This plan originally separated low-risk additive alias work from breaking or grain-changing changes. The project decision after the additive phase is to remove ambiguous legacy output columns now, keeping explicit side columns for `T`/`CT` analysis and explicit clan columns for display/team identity.

## Migration Strategy

1. Remove ambiguous output columns such as `player_team`, `team`, `opponent_team`, and role-specific `*_team` fields once explicit replacements exist.
2. Keep explicit side columns such as `player_side`, `team_side`, and role-specific `*_side`.
3. Keep explicit display identity columns such as `player_clan_name`, `team_clan_name`, and role-specific `*_clan_name`.
4. Keep stable identifiers and match metadata such as `player_team_id`, `team_id`, `winner_team_id`, `team1_name`, and `team2_name`.
5. Update schema docs and tests so side labels and display/team identity are unambiguous.
6. Update downstream consumers to use `*_clan_name` for display and `*_side` for `T`/`CT` analysis.
7. Treat `gold_match_team_summary` clan-grain output as a separate high-risk refactor because the current summary still groups by side/team id.

## Task 1: Add Explicit Side/Clan Aliases To Existing Clan-Backed Gold Marts

### Objective

Add explicit aliases where `clan_name` already exists in the row, then remove ambiguous legacy output columns after replacements are present.

### Files Likely Touched

- `models/marts/gold/gold_player_round_stats.sql`
- `models/marts/gold/gold_weapon_usage.sql`
- `models/marts/gold/gold_economy_round.sql`
- `models/marts/gold/gold_team_round_stats.sql`
- `models/marts/gold/gold_clutch_events.sql`
- `models/marts/gold/gold_match_player_summary.sql`

### Implementation Notes

- Add `player_side = player_team` where row grain is player-round or player-event.
- Add `player_clan_name = clan_name`.
- Add `team_side = team` for team-round and economy rows.
- Add `team_clan_name = clan_name`.
- In `gold_match_player_summary`, keep `player_side` and `player_clan_name`; do not expose `player_team`.

### Acceptance Criteria

- Ambiguous legacy side columns are removed from final outputs once explicit replacements exist.
- New `*_clan_name` columns match existing `clan_name`.
- New `*_side` columns match existing side columns.
- Row counts do not change.

### Validation

```bash
dbt compile --select gold_player_round_stats gold_weapon_usage gold_economy_round gold_team_round_stats gold_clutch_events gold_match_player_summary
dbt build --select gold_player_round_stats gold_weapon_usage gold_economy_round gold_team_round_stats gold_clutch_events gold_match_player_summary
```

```sql
SELECT COUNT(*) AS mismatches
FROM main.gold.gold_player_round_stats
WHERE player_clan_name IS DISTINCT FROM clan_name
   OR player_side IS DISTINCT FROM player_team;
```

### Compatibility Risks

Low. This is additive only. The main risk is consumers treating new match-level side aliases as stable team identity, so documentation must be explicit.

### Dependencies / Independence

Can be implemented independently and should be done before broad documentation cleanup.

## Task 2: Add Missing Clan Display Columns To `gold_damage_sources`

### Objective

Expose attacker clan identity for damage attribution rows. Today `player_team` is side-only and no clan display column is exposed.

### Files Likely Touched

- `models/marts/gold/gold_damage_sources.sql`
- `models/marts/gold/schema_combat_utility.yml`

### Implementation Notes

- Carry `de.attacker_clan_name AS player_clan_name` or `clan_name` from `stg_silver_damage_events`.
- Add `player_side = player_team`.
- Preserve `player_team`.

### Acceptance Criteria

- `gold_damage_sources` exposes `player_side` and `player_clan_name`.
- Existing row count and metric values are unchanged.
- `player_clan_name` is sourced from `attacker_clan_name`.
- Blank clan names are not converted silently unless a project-wide fallback policy is defined.

### Validation

```bash
dbt build --select gold_damage_sources
```

```sql
SELECT
  COUNT(*) AS rows,
  COUNT_IF(player_clan_name IS NULL) AS null_clans,
  COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_or_null_clans
FROM main.gold.gold_damage_sources;
```

### Compatibility Risks

Low. This is additive only.

### Dependencies / Independence

Can be implemented independently.

## Task 3: Add Missing Clan Display Columns To `gold_utility_impact`

### Objective

Expose player clan identity for utility impact rows. Current `player_team` is side-only. Clan fields exist upstream for flash, grenade, and damage sources, but flash-assist-only rows need careful handling.

### Files Likely Touched

- `models/marts/gold/gold_utility_impact.sql`
- `models/marts/gold/schema_combat_utility.yml`

### Implementation Notes

- Carry `flasher_clan_name`, `thrower_clan_name`, and damage `attacker_clan_name` into profile rows.
- Add `player_clan_name`.
- Add `player_side = player_team`.
- For flash-assist-only rows, either leave clan null or resolve through a shared player-round profile source such as `gold_player_round_stats`.

### Acceptance Criteria

- Existing row count and metrics are unchanged.
- Rows sourced from flash, grenade, and damage events populate `player_clan_name`.
- Flash-assist-only behavior is explicitly documented.
- `player_team` remains unchanged.

### Validation

```bash
dbt build --select gold_utility_impact
```

```sql
SELECT
  COUNT(*) AS rows,
  COUNT_IF(player_clan_name IS NULL) AS null_clans,
  COUNT_IF(player_team IN ('T','CT') AND player_side = player_team) AS side_alias_rows
FROM main.gold.gold_utility_impact;
```

### Compatibility Risks

Medium-low. The change is additive, but assist-only identity resolution could introduce joins and must be checked for row multiplication.

### Dependencies / Independence

Can be implemented independently, but is safest after Task 1 if shared player-round identity conventions are used.

## Task 4: Normalize Role-Specific Event Naming

### Objective

Make role-specific identity fields explicit in event marts where `*_team` is ambiguous or currently contains clan names.

### Files Likely Touched

- `models/marts/gold/gold_opening_duels.sql`
- `models/marts/gold/gold_trades.sql`
- `models/marts/gold/gold_objective_events.sql`
- `models/marts/gold/schema_event_objective.yml`

### Implementation Notes

- In `gold_opening_duels`, keep `opening_killer_team` and `opening_victim_team`; prefer existing `opening_*_side` and `opening_*_clan_name` in docs.
- In `gold_trades`, add aliases:
  - `traded_player_clan_name = traded_player_team`
  - `original_killer_clan_name = original_killer_team`
  - `trade_killer_clan_name = trade_killer_team`
- In `gold_objective_events`, likely docs/tests only; `planting_clan_name` and `defusing_clan_name` already exist.

### Acceptance Criteria

- Explicit role `*_clan_name` columns exist for trades.
- Opening duel docs identify `opening_*_team` as legacy side/raw side and `opening_*_clan_name` as display identity.
- Existing event keys and row counts are unchanged.

### Validation

```bash
dbt build --select gold_opening_duels gold_trades gold_objective_events
```

```sql
SELECT COUNT(*) AS mismatches
FROM main.gold.gold_trades
WHERE traded_player_clan_name IS DISTINCT FROM traded_player_team
   OR original_killer_clan_name IS DISTINCT FROM original_killer_team
   OR trade_killer_clan_name IS DISTINCT FROM trade_killer_team;
```

### Compatibility Risks

Low. This is additive aliases and documentation.

### Dependencies / Independence

Can be implemented independently.

## Task 5: Update Gold Schema Docs And Tests For Side vs Clan Identity

### Objective

Make the contract explicit so users know which columns are side labels and which columns are display/team identity.

### Files Likely Touched

- `models/marts/gold/schema_combat_utility.yml`
- `models/marts/gold/schema_event_objective.yml`
- `models/marts/gold/schema_round_grain.yml`
- `models/marts/gold/schema_match_summary.yml`

### Acceptance Criteria

- Every ambiguous legacy column has a description marking it as legacy side/raw side where applicable.
- Every new `*_side` column has accepted-values tests where appropriate: `CT`, `T`, plus known legacy values if retained.
- Every new `*_clan_name` column is documented as display identity.
- Strict `not_null` tests are not added where live data has known blanks or nulls unless fallback handling is implemented first.

### Validation

```bash
dbt parse
dbt build --select models/marts/gold
```

```sql
SELECT
  COUNT(*) AS rows,
  COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_display_names
FROM main.gold.gold_player_round_stats;
```

### Compatibility Risks

Low. Docs/tests only, but overly strict tests can fail due to known blank clan names.

### Dependencies / Independence

Best implemented after Tasks 1-4 so docs match available columns.

## Task 6: Add Data Quality Profiling For Clan Fields

### Objective

Add lightweight checks or audit queries for blank/null clan fields and side/clan mismatch patterns without blocking builds initially.

### Files Likely Touched

- `models/marts/gold/schema_*.yml`
- Optional new dbt singular tests under `tests/`
- Optional documentation or runbook query file if the project has one

### Acceptance Criteria

- Known blank clan-name behavior is visible.
- Tests avoid failing existing known data unless thresholds are agreed.
- Query coverage includes player, team-round, objective, trade, opening duel, damage, utility, and weapon marts.

### Validation

```bash
dbt test --select tag:gold
```

```sql
SELECT 'gold_team_round_stats' AS table_name,
       COUNT(*) AS rows,
       COUNT_IF(TRIM(COALESCE(team_clan_name, '')) = '') AS blank_team_clan_names
FROM main.gold.gold_team_round_stats;
```

### Compatibility Risks

Low if warnings/audit only. Medium if hard thresholds are introduced.

### Dependencies / Independence

Depends on Tasks 1-4 if checking new columns.

## Task 7: High-Risk Refactor For `gold_match_team_summary` Grain

### Objective

Fix match-team summary identity. Current model groups by `team_id`/side and uses `MAX(clan_name)`, which is unsafe after side switches.

### Why This Is Separate And High Risk

`gold_match_team_summary` currently has a side/team-id grain rather than an actual team identity grain. In side-switching maps, a single `team_id`/side group can contain multiple clans, so `MAX(clan_name)` can select the wrong display team. This should not be handled as a simple alias change.

### Files Likely Touched

- `models/marts/gold/gold_match_team_summary.sql`
- `models/marts/gold/schema_match_summary.yml`
- Potential downstream models, BI queries, notebooks, or application consumers that expect side-id rows

### Recommended Implementation Strategy

- Prefer creating an additive v2 model first, such as `gold_match_team_summary_by_clan`, rather than changing the existing grain immediately.
- Group by actual team identity using nonblank `clan_name` from `gold_team_round_stats`.
- Preserve side-specific stats only as derived breakdowns if needed, such as T rounds and CT rounds.
- Define fallback behavior for blank `clan_name`: use `team1_name`/`team2_name` only when a reliable mapping exists, otherwise emit `UNKNOWN` or null and flag it.
- Avoid grouping by `team_id` alone for display team identity.

### Acceptance Criteria

- One row per match/map/clan identity where clan is known.
- Metrics aggregate correctly across side switches.
- For normal maps, expected output is two team rows per map.
- No `MAX(clan_name)` over mixed side groups.
- Existing `gold_match_team_summary` remains unchanged unless a breaking migration is explicitly approved.

### Validation

```bash
dbt build --select gold_match_team_summary_by_clan
```

```sql
SELECT match_id, map_partition, COUNT(*) AS team_rows
FROM main.gold.gold_match_team_summary_by_clan
GROUP BY 1,2
HAVING COUNT(*) <> 2;
```

```sql
SELECT match_id, map_partition, team_clan_name,
       SUM(rounds_played) AS rounds_played
FROM main.gold.gold_match_team_summary_by_clan
GROUP BY 1,2,3
HAVING COUNT(*) > 1;
```

```sql
SELECT
  r.match_id,
  r.map_partition,
  NULLIF(TRIM(r.clan_name), '') AS clan_name,
  SUM(r.round_won) AS round_wins_from_rounds,
  m.rounds_won AS round_wins_from_summary
FROM main.gold.gold_team_round_stats r
JOIN main.gold.gold_match_team_summary_by_clan m
  ON r.match_id = m.match_id
 AND r.map_partition = m.map_partition
 AND NULLIF(TRIM(r.clan_name), '') = m.team_clan_name
GROUP BY 1,2,3,5
HAVING SUM(r.round_won) <> m.rounds_won;
```

### Compatibility Risks

High. This changes semantic grain from side/team-id to actual team identity. Existing consumers may rely on `team_id`, `team`, or exactly two side rows. Ship as additive v2 first.

### Dependencies / Independence

Can start independently, but should land after side/clan naming conventions are clear.

## Task 8: Consumer Migration And Legacy Deprecation Plan

### Objective

Move downstream usage from ambiguous side columns to explicit `*_side` and `*_clan_name`, then plan deprecation.

### Files Likely Touched

Downstream dbt models, dashboards, notebooks, ML feature SQL, or application queries using:

- `player_team`
- `team`
- `opening_*_team`
- `traded_player_team`
- `original_killer_team`
- `trade_killer_team`

### Acceptance Criteria

- Known consumers use `*_clan_name` for display.
- Known consumers use `*_side` for T/CT analysis.
- A deprecation note exists for ambiguous legacy names.
- No breaking removal occurs in this phase.

### Validation

```bash
rg -n "\b(player_team|opening_.*_team|traded_player_team|original_killer_team|trade_killer_team)\b" .
dbt build
```

### Compatibility Risks

Medium. Consumer expectations may vary. Do not remove old columns until downstream usage is audited.

### Dependencies / Independence

Depends on Tasks 1-4. Should happen before any breaking rename or removal.

## Recommended Task Order

1. Task 1: Add explicit side/clan aliases to existing clan-backed marts.
2. Task 2: Add clan display columns to `gold_damage_sources`.
3. Task 3: Add clan display columns to `gold_utility_impact`.
4. Task 4: Normalize role-specific event naming.
5. Task 5: Update docs and tests.
6. Task 6: Add data quality profiling.
7. Task 7: Build additive `gold_match_team_summary_by_clan` or equivalent v2 model.
8. Task 8: Migrate consumers and plan deprecation of ambiguous legacy names.
