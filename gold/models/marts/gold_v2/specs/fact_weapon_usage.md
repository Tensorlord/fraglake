# Spec card: fact_weapon_usage

- Target: `gold_v2.fact_weapon_usage` → `warehouse/gold_v2/fact_weapon_usage`, tag `gold_v2`,
  build layer **L1**. Python terminal model, ref-only (v2 ints + dims); silver only inside ints.
- Plan refs: absorption-map row "fact_weapon_usage" (round_events, weapon_fire_events,
  kill_events, player_states, dq_rejected_maps + dims; effort moderate); DD2, DD3, DD13,
  DD16, DD17.
- Ledger refs: N6 (catalog owns the weapon literal set — the mart's validation is
  normalization + accepted_values derived from the catalog enum), C8 (player/event measures
  default identity_policy = synthetic_fallback), C4-style per-mart exclusions stay mart-side.
- Absorbs: `gold/models/marts/gold/gold_weapon_usage.py` (216 ln; schema contract
  `schema_combat_utility.yml:160-281`).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, DuckDB dialect).

## 1. Grain

One row per **player × round × weapon**: `(match_id, map_partition, round_num,
player_steam_id, weapon, weapon_class_name)`. The row set is the DISTINCT key **union of
fired-or-killed-with weapons** (old `player_weapon_activity`, gold_weapon_usage.py:102-109):
a weapon the player only fired appears with `kills = 0`; a weapon the player only killed
with (no fire events recorded) appears with `shots_fired = 0`. Rows with both zero do not
exist by construction. `match_date` is the partition/replace key.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context; rejected maps already removed) ·
`int_run_scope` · `int_kills_clean` (hygiene-filtered kills; killer side only) ·
`int_player_round_identity` (the single scoped player_states read — identity block) · `int_team_round_state` (buy type of the player's team, via `gold_pipeline/buy_type.py`) ·
`dim_players`, `dim_team` (platform_pg ATTACH, reused dims).
Mart-local scoped int (silver direct, first-CTE `gold_scope_predicate`, ref int_run_scope):
`int_weapon_usage_weapon_fire_events_scoped.sql` ← silver.weapon_fire_events (shooter side
projection: `shooter_steam_id`, `shooter_name`, `shooter_team_id`, `shooter_team`,
`shooter_clan_name`, `shooter_hltv_id`, `weapon`, `weapon_class_name`).
Silver tables covered per absorption map: round_events, weapon_fire_events, kill_events,
player_states, dq_rejected_maps — all reached through the refs above (round_events +
dq_rejected_maps via int_round_base; player_states via int_player_round_identity;
kill_events via int_kills_clean; weapon_fire_events via the mart-local int).

## 3. Join graph & fan-out proof

Driving set: `player_weapon_activity` = `SELECT DISTINCT` over the UNION ALL of the two
pre-aggregated weapon CTEs (set semantics, unique on the 6-col grain key).
- INNER JOIN `int_round_base` on round keys — **1:1** per round (int unique per round;
  rejected maps already removed). Filter-only, cannot fan out.
- `shots_by_weapon` LEFT JOIN on the full 6-col grain key — **1:1**: CTE is
  `GROUP BY` the same 6 columns (`COUNT(*) AS shots_fired`), so at most one row per key.
- `kills_by_weapon` LEFT JOIN on the full 6-col grain key — **1:1**: same `GROUP BY`
  collapse (`COUNT(*) AS kills`, `SUM(is_headshot) AS headshot_kills`). The M:N of raw
  fire/kill events against the grain is collapsed by aggregation BEFORE the join.
- `int_player_round_identity` LEFT JOIN on (round keys + player_steam_id) — **1:1**
  (GROUP BY'd int).
- `dim_players` LEFT JOIN on `player_hltv_id = hltv_player_id` — **1:1** (dim unique per id).
- `dim_team` LEFT JOIN on `player_team_hltv_id = hltv_team_id` — **1:1** (dim unique per id;
  old model's `dim_team_ref` comment documents the same guarantee).

No M:N anywhere; every N-side is collapsed by aggregation before joining.

## 4. Column list

Types per old `schema_combat_utility.yml:171-203` contract where carried (v2 standardizes
`match_datetime` to plain TIMESTAMP — see `_crosscutting.md`). Additivity class given for
every measure.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`player_steam_id BIGINT` · `weapon VARCHAR` · `weapon_class_name VARCHAR` ·
`match_date DATE` (partition key).

**Match context (11 cols, from int_round_base — see _crosscutting.md):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity attributes:**
- `player_hltv_id INTEGER` — MAX over the union of fire/kill actor profiles (old
  `player_profile` CTE, mart-side over the two scoped reads). Dimension FK to dim_players.
- `player_canonical_name VARCHAR` — COALESCE(dim_players.canonical_nickname,
  int_player_round_identity.player_canonical_name, NULL). **Canonical-name dominance (DD17).**
- `player_team_hltv_id INTEGER` — MAX from int_player_round_identity. FK to dim_team.
- `team_canonical_name VARCHAR` — dim_team lookup on player_team_hltv_id (join-on-id only,
  never name-matching).
- `player_identity_status VARCHAR` — silver-resolver status passthrough (see §5).
- `player_raw_name VARCHAR` — raw per-round actor name, MAX over profile rows;
  **diagnostic-only** (DD17).
- `player_team_id INTEGER` (2=T, 3=CT side id) · `player_side VARCHAR`
  ('CT','T','Unassigned','Spectator'; renamed from the raw `shooter_team`/`killer_team`
  field, as old :162).
- `player_clan_name VARCHAR` — raw diagnostic, MAX over profile clan names. NOTE: the old
  duplicate twin `clan_name` (`pp.clan_name AS clan_name` alongside `player_clan_name`,
  gold_weapon_usage.py:162; deprecated in old yml :265-266) is **dropped** — documented
  drop, not silent. Only `player_clan_name` survives.

**Buy type:** `own_buy_type VARCHAR` — C3 equipment-state axis B of the player's team (`player_team_id`), same value as `fact_team_round.own_buy_type`; accepted_values `['eco','force','full','unknown']`, never NULL. LEFT JOIN on the full team-round key `(match_id, map_partition, round_num, team_id)` where `team_id` is the side id (2 = T, 3 = CT) of the team whose buy type is wanted: 1:1 (the right side is unique on that key), never a round-only join (two team rows per round would double the rows). A side id outside {2, 3} or a missing team-round row gives `'unknown'`.

**Measures (all BIGINT, additive, COALESCE 0):**
- `shots_fired` — COUNT of weapon_fire_events for the grain key.
- `kills` — COUNT of hygiene-filtered kills (killer side) for the grain key.
- `headshot_kills` — SUM(CASE WHEN COALESCE(is_headshot,false) THEN 1 ELSE 0 END).

**DD2 drops (catalog computes):** `kills_per_shot DOUBLE` and `headshot_rate DOUBLE` are
**REMOVED**. The old special cases baked into them (shots=0 → 0.0; kills=0 → 0.0,
gold_weapon_usage.py:172-181) are dropped with them — the catalog divides
`sum(kills)/NULLIF(sum(shots_fired),0)` and `sum(headshot_kills)/NULLIF(sum(kills),0)`
over identical populations (N2), and zero-denominator policy is a catalog decision.

## 5. Identity status columns

- `player_identity_status`: silver-resolver status passthrough (MAX per round from
  int_player_round_identity); values per the silver enum (enumerated in the
  dim_player_identity card).
- Policy-neutral (DD3): rows with unmapped identity are KEPT; `player_hltv_id` and
  `player_team_hltv_id` may be NULL. C8 default for measures over this fact:
  `synthetic_fallback` (COALESCE(hltv_id, steam-key surrogate)) declared in the catalog,
  not in the mart. (Old Evidence consumer `v_weapon_usage` already used the C8-V2
  synthetic-fallback pattern.)
- Canonical-name dominance: `player_canonical_name` / `team_canonical_name` are the only
  display names; `player_raw_name` / `player_clan_name` are diagnostic-only. The profile MAX
  over raw names is the one place a raw-name pick is unavoidable — if a deterministic pick
  is ever required beyond MAX, use `arg_max(name, tick)` with a deterministic secondary
  sort, never bare `max_by(name)` (DD17).

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage` (windowed gold-side predicate via `gold_scope_predicate_optional`).
- `accepted_values` on `own_buy_type` ['eco','force','full','unknown'] and a windowed `no_rows_where` that none is NULL (axis B is never NULL).
- Column-level: `not_null` on the 7 grain keys (incl. `weapon`, `weapon_class_name` —
  normalization guarantees non-null); `accepted_values` on `player_side`
  ['CT','T','Unassigned','Spectator'].
- `accepted_values` on `weapon_class_name`: value list **derived from the catalog's weapon
  enum (N6)** — the catalog owns the weapon literal set (single source for 'AWP'/'SSG
  08'/grenade names etc.); the mart test imports that enum rather than duplicating literals.
  The mart's own validation burden is the normalization (§8) plus this enum check.
- `identity_canonical_coverage` on `player_hltv_id` (dim_ref dim_players, dim_key
  hltv_player_id), `player_team_hltv_id` (dim_ref dim_team), and the match-metadata
  `team1_hltv_id`/`team2_hltv_id` (dim_ref dim_team) — rates-only thresholds; initial floors
  re-derived from the first full-history v2 build (legacy references: 92.85/5.09 player,
  95.0/5.0 match-team — NOT copied as gates until re-measured).
- Consistency (windowed): `headshot_kills <= kills`; `shots_fired > 0 OR kills > 0`
  (union construction guarantee); grain-key uniqueness on the 6-col key.
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: weapon normalization (§8, verbatim); shots/kills union rollup (DISTINCT
key union, LEFT JOIN aggregates back, COALESCE 0); profile MAX aggregation over the
fire/kill actor union; identity COALESCE chains; dim joins.
Left to catalog/consumers (DD10): kills_per_shot and headshot_rate (NULLIF-guarded
sum-then-divide, N2), headshot% leaderboards and their gates (C9), identity filter policy
(C8 synthetic_fallback default), weapon literal governance (N6), any windowed/rolling
weapon stats (C11 family).

## 8. Absorbed spine logic

From `gold_weapon_usage.py`:
- base_rounds + rejected-maps anti-join (:34-48) → `int_round_base` (anti-join inherited).
- weapon_fire_scoped (:49-65) → mart-local `int_weapon_usage_weapon_fire_events_scoped.sql`
  (first-CTE `gold_scope_predicate`; `shooter_steam_id IS NOT NULL` retained).
- **Weapon normalization (verbatim, :56-60 and :79-83):**
  `weapon = UPPER(TRIM(COALESCE(weapon, 'UNKNOWN')))`;
  `weapon_class_name = CASE WHEN LENGTH(TRIM(COALESCE(weapon_class_name,''))) = 0 THEN
  'Unknown' ELSE CONCAT(UPPER(SUBSTR(TRIM(weapon_class_name),1,1)),
  LOWER(SUBSTR(TRIM(weapon_class_name),2))) END` (blank → 'Unknown', else title-case).
- kills_clean killer-side filters (:73-93): `COALESCE(is_suicide, false) = false AND
  COALESCE(is_team_kill, false) = false
  AND UPPER(COALESCE(weapon,'')) <> 'WORLD' AND NOT (round_num = 1 AND
  UPPER(COALESCE(weapon,'')) = 'KNIFE')`
  are the **int_kills_clean base hygiene set** (int card §4) — inherited, not re-applied.
  `killer_steam_id IS NOT NULL` is applied mart-side: the int card's §4 hygiene list does
  not include it (verify at build; if int_kills_clean is later tightened, the mart filter
  becomes a no-op). This is a documented C4-style per-mart filter, not a silent divergence.
- shots_by_weapon / kills_by_weapon GROUP BY rollups (:66-101) — mart-side aggregates over
  the scoped int and int_kills_clean.
- player_weapon_activity DISTINCT union (:102-109) — the grain row set.
- player_profile MAX union (:110-122) — mart-side over the two scoped reads.
- player_identity (:123-142) → `int_player_round_identity` (single scoped player_states
  read; this mart must NOT scan player_states itself).
- dim joins (:143-152, :199-202) — unchanged pattern.
Dropped-with-reason: `kills_per_shot`, `headshot_rate` (DD2); `clan_name` duplicate twin
(deprecated); any `max_by` name-picking (DD17).
