# Spec card: int_* intermediate set (v2-internal)

- Targets (9 SQL intermediates, all windowed, tag `gold_v2`, schema `gold_v2`):
  `int_round_base`, `int_run_scope`, `int_kills_clean`, `int_player_round_identity`,
  `int_round_capture_status`, `int_players_in_round`, `int_player_round_state`,
  `int_team_round_state`, `int_map_non_players`
- Build layer: **L0** (everything else refs these). Materialized `table`
  (multiply-referenced CTEs must be real tables — Trino `QUERY_HAS_TOO_MANY_STAGES`
  mitigation; views/ephemerals inline and don't reduce stages).
- Plan refs: §4 "The int_* set" + cross-cutting spec rules; DD16 (silver-direct, no staging);
  the earlier pushdown change. Ledger: N1 (keys), C8/DD13/DD17 (identity columns).
- These are **NOT staging over silver**. They are the v2 windowed build steps that replace
  BOTH `gold/models/staging/silver/stg_silver_*` AND the old per-mart sibling SQL twins.
  Cross-cutting rule (plan §4): **each stg_silver_* SELECT list is diffed against its
  replacing int below — no silently-renamed column lost.** §9 of this card is that diff.

Cross-cutting invariants (`_crosscutting.md`) bind in full. Restated because they ARE this
card's core: `gold_scope_predicate` in the FIRST CTE of every int touching heavy silver;
event-state routing per match-map via `event_state_availability` (first partition 02-26,
hole 02-27..03-16, continuous from 03-17 — never a date threshold); kill_event_key
DuckDB-lowercase-hex caveat; DuckDB dialect.

---

## 1. Grain

| int | One row = | Key columns |
|---|---|---|
| int_rejected_map_keys | one rejected or incomplete map of the window | `match_id, map_partition` |
| int_round_base | one non-rejected round in the window | `match_id, map_partition, round_num` |
| int_run_scope | one in-scope round (key set only) | `match_id, map_partition, round_num` |
| int_kills_clean | one hygiene-filtered kill event in scope | `kill_event_key` (unique), also `(match_id, map_partition, round_num, tick)` |
| int_player_round_identity | one player × round identity block (single scoped read of the 20.3 GB `player_states`) | `match_id, map_partition, round_num, player_steam_id` |
| int_round_capture_status | one round × event-state capture verdict | `match_id, map_partition, round_num` |
| int_players_in_round | one player observed acting in one round (roster keys) | `match_id, map_partition, round_num, player_steam_id` |
| int_player_round_state | one player × round exact start/end event-state | `match_id, map_partition, round_num, player_steam_id` |
| int_team_round_state | one team × round boundary-state + identity row | `match_id, map_partition, round_num, team_id` |
| int_map_non_players | one steam id silver flags as a non-player on one map (key set) | `match_id, map_partition, player_steam_id` |

## 2. Sources

All silver reads via `{{ source('silver_window', …) }}` (the local relation `silver_window.<table>`, written once per window by the
run's silver window prefetch from the lake or, in a `silver-gold` run, from the window copy; window-scoped and
column-projected) with
`gold_scope_predicate` in the first CTE.

| int | Silver sources (direct) | v2 refs |
|---|---|---|
| int_rejected_map_keys | `dq_rejected_maps`, `round_events` (`map_incomplete`), both window-scoped | — |
| int_round_base | `round_events`, `match_metadata`, `freeze_events` (markers) | int_rejected_map_keys (anti-join) |
| int_run_scope | — | int_round_base |
| int_kills_clean | `kill_events` | int_run_scope |
| int_player_round_identity | `player_states` (**the single scoped read** — no other int or mart-local SQL may scan player_states for identity) | int_run_scope |
| int_round_capture_status | `event_state_availability` | int_round_base, int_run_scope |
| int_players_in_round | `damage_events`, `flash_events` (scoped first-CTE) | int_run_scope, int_kills_clean |
| int_player_round_state | `player_event_states` | int_run_scope, int_round_capture_status |
| int_team_round_state | `team_event_states`, `team_states` | int_round_base, int_run_scope, int_round_capture_status |
| int_map_non_players | `player_event_states` (rows with `is_non_player = true` only) | int_run_scope |

`event_index` is NOT directly consumed by any v2 int — its coverage signal reaches v2 only
through `event_state_availability` (`has_event_index`, coverage pct columns), exactly as old
gold. `bomb_pickup_drop_events` is not consumed by any v2 target (old gold didn't either) —
documented, not absorbed.

## 3. Join graph & fan-out proof

- **int_round_base**: `match_metadata` is collapsed by `MAX()` per column
  `GROUP BY (match_id, map_partition)` (absorbs stg_silver_match_metadata dedup) → 1:1 with
  `round_events` on `(match_id, map_partition)` before the round grain expands 1:N by round.
  Freeze markers: `freeze_events` aggregated to one row per `(match_id, map_partition,
  round_num)` (`MIN(CASE WHEN old_is_freezetime=false AND new_is_freezetime=true THEN tick
  END)` and mirror for end; `COALESCE(marker, start_tick)` fallback) → 1:1 per round.
  `dq_rejected_maps`: `NOT EXISTS` semi-anti-join on `(match_id, map_partition)` —
  filter-only, never fans out. Result: exactly one row per round_events row in window.
- **int_run_scope**: `SELECT DISTINCT` over int_round_base — pure projection, 1:1 to rounds.
- **int_kills_clean**: `kill_events ⋈ int_run_scope` on round keys (INNER, 1:N from scope
  side is impossible — run_scope is unique per round) + row-level hygiene filters, then the
  **last-death rule** (the REC rule of the rounds ground-truth research): per
  `(match_id, map_partition, round_num, round_start_tick, victim_steam_id)` only the death
  with the highest `tick` survives (`QUALIFY ROW_NUMBER() ... ORDER BY tick DESC,
  kill_event_key DESC = 1`), applied after the hygiene so a later suicide/WORLD row cannot
  displace a real kill; rows without a victim are kept; every round instance (aborted
  attempt, replay) keeps its own death. No aggregation; one output row per surviving kill.
- **int_player_round_identity**: `player_states ⋈ int_run_scope` (INNER on round keys) then
  `GROUP BY (match_id, map_partition, round_num, steam_id_64)` — M:1 collapse via MAX/arg_max
  aggregates; cannot fan out by construction. `player_team_id` / `player_side`
  are `arg_max(team_id, tick)` over live ticks (`NOT is_post_round AND NOT
  is_aborted_instance`, `team_id IN (2, 3)`), falling back to the latest tick with a side;
  they replace the MAX of event team ids.
- **int_round_capture_status**: `int_round_base LEFT JOIN event_state_availability` on
  `(match_id, map_partition)` — availability grain IS the map (one row per match×map), so the
  LEFT JOIN is N:1 and cannot fan out; COALESCE defaults ('unavailable'/false) preserve row
  count = round count.
- **int_players_in_round**: 7-branch `UNION ALL` (below; the `economy_events` branch was removed) then `DISTINCT` — set semantics,
  unique on the key.
- **int_player_round_state**: `player_event_states ⋈ int_run_scope`, filtered to boundary
  event types, `ROW_NUMBER() OVER (PARTITION BY round+player ORDER BY tick, event_id)` →
  keep `rn=1` per boundary (start, end) → pivoted/joined start×end on the same key: 1:1.
  Gated on `int_round_capture_status.has_player_event_states` (N:1 lookup, no fan-out).
  Instances: the picks read live rows (neither `is_aborted_instance` nor `is_post_round`;
  NULL is live) and fall back to non-live rows only for a `(round, player)` with no live row, the
  `int_team_round_state` rule, so a replayed round reports the replay's boundaries.
- **int_team_round_state**: every pick reads live rows (neither `is_aborted_instance` nor
  `is_post_round`) and falls back to non-live rows only for a `(round, team)` with no live row in that
  source; identity ranks live above non-live across both sources first. So a replayed round stamps the
  replay, not the aborted attempt.
- **int_team_round_state**: candidate UNION (priority-0 `team_event_states` rows where capture
  available, **type-filtered to `freeze_time_end`-typed rows** (verbatim legacy mirror
  of `gold_team_round_stats_exact_team_round_base.sql:48-51`) so captured rounds without such
  rows — e.g. map-round-1 — fall through to the sampled pick instead of stamping the NULL
  identity of the tick-earliest `round_start` event row; + priority-1 sampled `team_states`
  fallback rows) → `ROW_NUMBER()` dedup per `(round, team_id)` ordered
  by `(identity_priority, identity_freeze_priority, tick, event_id)`.
  `identity_freeze_priority` is 0 for all priority-0 candidates and all capture-available
  rounds (ordering there unchanged); on unavailable-capture rounds it ranks
  team_states ticks at-or-after the freeze_end marker first (legacy team_round's
  unavailable_fallback flavor) — the bare tick-ASC pick carried the stale pre-swap
  stamp at side-swap boundaries. One output row per `(round, team_id)`; teams
  appear only if present in team_event_states or team_states for an in-scope round. All
  lookups against int_round_capture_status are N:1.

**M:N joins are forbidden everywhere** (catalog lint rule R-lineage; enforced by the grain
uniqueness DQ tests below).

## 4. Column list

Types exact; all ints also carry `match_date DATE` (partition/replace key) where noted.

### int_round_base  (grain: match_id, map_partition, round_num)
Keys: `match_id BIGINT, map_partition BIGINT, round_num INTEGER, match_date DATE`.
Round attributes (from round_events): `start_tick BIGINT, end_tick BIGINT,
round_end_reason INTEGER, round_end_reason_name VARCHAR, round_duration_seconds DOUBLE,
ct_score INTEGER, t_score INTEGER, winner_team_id INTEGER, winner_team VARCHAR,
winner_clan_name VARCHAR (raw diagnostic), objective VARCHAR, ct_clan_name VARCHAR (raw
diagnostic), t_clan_name VARCHAR (raw diagnostic)`.
Freeze markers (from freeze_events, with `COALESCE(marker, start_tick)` fallback):
`freeze_start_tick BIGINT, freeze_end_tick BIGINT`. `freeze_end_tick` is the first
true-to-false transition of the live instance (any instance only when the round has no live
one); `freeze_start_tick` is the first false-to-true transition of the live instance at or
before that freeze end, else `start_tick`. The end-of-match transition at the last round's
end tick and an aborted attempt's transition are not markers.
Match context (match_metadata MAX-dedup): the shared 11-column block
(`match_key BIGINT, match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT,
event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name
VARCHAR, team1_hltv_id INTEGER, team2_hltv_id INTEGER`) — see `_crosscutting.md`.

### int_run_scope  (grain: match_id, map_partition, round_num)
`match_id BIGINT, map_partition BIGINT, round_num INTEGER, match_date DATE`. Nothing else.

### int_kills_clean  (grain: kill_event_key)
Carries the FULL stg_silver_kill_events SELECT list (no column dropped): `kill_event_key
VARCHAR (sha256, derived here — see caveat), match_id BIGINT, map_partition BIGINT,
round_num INTEGER, match_date DATE, tick BIGINT, game_time DOUBLE, round_start_tick BIGINT,
round_time_from_freeze_start DOUBLE, round_time_from_freeze_end DOUBLE,
round_time_from_freeze_end_source VARCHAR, is_bomb_planted BOOLEAN, bomb_plant_tick BIGINT,
bomb_time_remaining DOUBLE, bomb_time_since_plant DOUBLE, killer_steam_id BIGINT,
killer_hltv_id INTEGER, killer_name VARCHAR, killer_team VARCHAR, killer_team_id INTEGER,
killer_clan_name VARCHAR, killer_last_place_name VARCHAR, killer_pos STRUCT(x DOUBLE, y DOUBLE, z DOUBLE),
killer_view_x FLOAT, killer_view_y FLOAT, victim_steam_id BIGINT, victim_hltv_id INTEGER,
victim_name VARCHAR, victim_team VARCHAR, victim_team_id INTEGER, victim_clan_name VARCHAR,
victim_last_place_name VARCHAR, victim_pos STRUCT(x DOUBLE, y DOUBLE, z DOUBLE), victim_view_x FLOAT,
victim_view_y FLOAT, assister_steam_id BIGINT, assister_hltv_id INTEGER, assister_name
VARCHAR, assister_last_place_name VARCHAR, killer_armor INTEGER, killer_has_helmet BOOLEAN,
killer_has_defuse_kit BOOLEAN, killer_armor_type VARCHAR, victim_armor INTEGER,
victim_has_helmet BOOLEAN, victim_has_defuse_kit BOOLEAN, victim_armor_type VARCHAR,
is_headshot BOOLEAN, no_scope BOOLEAN, through_smoke BOOLEAN, assisted_flash BOOLEAN,
attacker_blind BOOLEAN, penetrated_objects INTEGER, distance DOUBLE, weapon_type_id INTEGER,
weapon VARCHAR, weapon_class_id INTEGER, weapon_class_name VARCHAR, weapon_class VARCHAR,
is_wallbang BOOLEAN, is_suicide BOOLEAN, is_team_kill BOOLEAN, is_knife_kill BOOLEAN,
kill_type VARCHAR, killer_inventory_snapshot MAP(VARCHAR, BIGINT), victim_inventory_snapshot MAP(VARCHAR, BIGINT),
killer_inventory_snapshot_name MAP(VARCHAR, BIGINT), victim_inventory_snapshot_name MAP(VARCHAR, BIGINT)`.
Hygiene filter (absorbed verbatim from the old kills_clean twins):
`is_suicide = false AND is_team_kill = false AND UPPER(COALESCE(weapon,'')) <> 'WORLD'
AND NOT (round_num = 1 AND UPPER(COALESCE(weapon,'')) = 'KNIFE')`.
**Per-mart exclusions stay in marts** (e.g. fact_opening_duel additionally excludes
weapon='C4'; that exclusion is NOT applied here — note the old blank-callout filter was
REMOVED in v2 per DD3, see fact_opening_duel.md §8).

### int_player_round_identity  (grain: match_id, map_partition, round_num, player_steam_id)
`match_id BIGINT, map_partition BIGINT, round_num INTEGER, player_steam_id BIGINT
(steam_id_64 renamed), match_date DATE` +
`player_hltv_id INTEGER (MAX), player_canonical_name VARCHAR (MAX), player_team_hltv_id
INTEGER (MAX), player_identity_status VARCHAR (MAX)` — the identity block — +
`clan_name VARCHAR` = `arg_max(clan_name, tick) FILTER (clan_name non-blank)` and
`clan_tick BIGINT` (the tick arg_max selected, carried so marts can re-rank deterministically
across rounds without re-reading player_states) +
`is_alive_in_live_sample BOOLEAN` = `COALESCE(BOOL_OR(is_alive) FILTER (team_id IN (2,3) AND NOT
is_post_round AND NOT is_aborted_instance), false)`: alive at a live sample of the
round; `has_live_sample BOOLEAN` = `COUNT(*) FILTER (team_id IN (2,3) AND NOT is_post_round AND
NOT is_aborted_instance) > 0`: the round has a live sample of the player, alive or not;
`is_alive_in_live_sample_on_map BOOLEAN` = `BOOL_OR(is_alive_in_live_sample) OVER (PARTITION BY
match_id, map_partition, player_steam_id)`: alive at a live sample in any scoped
round of the map; `is_armed_alive_in_live_sample BOOLEAN` = `COALESCE(BOOL_OR(is_alive AND
COALESCE(TRIM(active_weapon), '') <> '') FILTER (team_id IN (2,3) AND NOT is_post_round AND NOT
is_aborted_instance), false)`: alive at a live sample of the round with a weapon in
hand; `is_armed_alive_in_live_sample_on_map BOOLEAN` = `BOOL_OR(is_armed_alive_in_live_sample)
OVER (PARTITION BY match_id, map_partition, player_steam_id)`. CS2 reports a coach pawn alive at a
few freeze-time samples without a weapon in hand at any sample, so only the armed flags separate a
coach from a passive player. fact_player_round adds the players with `has_live_sample AND
is_armed_alive_in_live_sample_on_map` to the event actors of `int_players_in_round`.

### int_round_capture_status  (grain: match_id, map_partition, round_num)
`match_id BIGINT, map_partition BIGINT, round_num INTEGER, match_date DATE,
event_state_capture_status VARCHAR (COALESCE(esa.event_state_capture_status,'unavailable')),
has_player_event_states BOOLEAN (COALESCE false), has_team_event_states BOOLEAN (COALESCE
false)`. One int serving both player- and team-side consumers (absorbs the two old twins
that differed by exactly one column).

### int_players_in_round  (grain: match_id, map_partition, round_num, player_steam_id)
Keys + `match_date DATE` only. 7-branch UNION ALL, each branch scoped (first-CTE
`gold_scope_predicate`), with the `player_steam_id IS NOT NULL` filter applied ONCE in the
outer WHERE over the union (gold_player_round_stats_players_in_round.sql:100), not
per-branch: killer / victim / assister from int_kills_clean (already hygiene-filtered) ·
attacker / victim from damage_events · flasher / flashed from flash_events. (Old
gold_player_round_stats_players_in_round.sql:12-100 without its economy_events branch:
an earlier change removed it because silver writes spawn pickup/equip rows for a coach or observer
in every round, so an economy row is not acting. A player alive at a live sample but without
an event is added by fact_player_round from `int_player_round_identity.has_live_sample` and `is_armed_alive_in_live_sample_on_map`.)
Note: the old clutch roster is a 7-branch twin (no assister) WITH name/team MAX columns —
fact_clutch derives its named roster by joining this int's keys to its own mart-local scoped
event reads; the assister branch is a strict superset and safe for clutch use.

### int_player_round_state  (grain: match_id, map_partition, round_num, player_steam_id)
`match_id BIGINT, map_partition BIGINT, round_num INTEGER, player_steam_id BIGINT,
match_date DATE` + start/end exact-state pairs: `start_money DOUBLE,
start_equipment_value DOUBLE, end_money DOUBLE, end_equipment_value DOUBLE, is_alive_end
BOOLEAN, start_state_source VARCHAR, end_state_source VARCHAR
('player_event_states.round_start' / '.round_start_missing' / '.round_end' /
'.round_end_missing' / 'unavailable'), start_state_event_id VARCHAR, end_state_event_id
VARCHAR, start_state_tick BIGINT, end_state_tick BIGINT, start_state_tick_delta BIGINT,
end_state_tick_delta BIGINT (0 when exact, NULL otherwise)`.
The int also carries exact player `freeze_start_money` / `freeze_end_money`, selected
by `(tick, event_id)` from `freeze_time_start` (with `round_start` as the round-1
fallback only) and `freeze_time_end`; missing rows remain NULL. The freeze start is accepted
only at or before the picked freeze end, else it is missing (NULL). The event IDs and ticks are
retained for provenance.
Exact-only: no sampled fallback exists on the player side (mirrors old
gold_player_round_stats.py:80-157). Rows gated on `has_player_event_states = true`;
'unavailable' rounds emit no row here — marts LEFT JOIN and label via capture status.

### int_map_non_players  (grain: match_id, map_partition, player_steam_id)
`match_id BIGINT, map_partition BIGINT, player_steam_id BIGINT, match_date DATE`. The ids that
silver `player_event_states` flags `is_non_player = true` on a map: `player_event_states ⋈ int_run_scope` with the window
predicate and the flag filter in the first CTE, then `GROUP BY` the key (`MIN(match_date)`; a map
lies in one date partition): unique on the key by construction. A true row in any round lists the
id for the map. NULL (detection unavailable for the date) and false list nobody; a map without
`player_event_states` rows lists nobody, and gold never reads the flag from `player_states`
(false there for every id of such a map: unjudged). Consumers: `fact_player_round` (passive
roster branch, and event actors without a kill, death, assist or non-zero damage with another
player), `fact_clutch` (clutch roster, same rule; both through
`gold_pipeline/non_players.py`) and `int_position_sample_player_states_scoped` (anti-join).

### int_team_round_state  (grain: match_id, map_partition, round_num, team_id)
`match_id BIGINT, map_partition BIGINT, round_num INTEGER, team_id INTEGER, match_date
DATE` + identity: `team VARCHAR (side), clan_name VARCHAR (raw diagnostic),
team_hltv_id INTEGER, team_canonical_name VARCHAR, team_identity_status VARCHAR` +
`event_state_capture_status VARCHAR` +, **per boundary** B ∈ {freeze_start, freeze_end},
THREE labeled candidate sets (prefixes `fs_` / `fe_`):

1. `{b}_exact_source VARCHAR` ('team_event_states.freeze_time_start' /
   'team_event_states.freeze_time_end' / 'team_event_states.round_start_fallback' /
   'team_event_states.missing' when capture exists but no exact row / 'unavailable'),
   `{b}_exact_event_id VARCHAR`, `{b}_exact_tick BIGINT`, `{b}_exact_money INTEGER`,
   `{b}_exact_equipment_value INTEGER` — the event-state pick: priority 0 exact boundary
   type, priority 1 round_start_fallback, ROW_NUMBER (priority, tick, event_id). The
   freeze_start pick reads only rows at or before the tick of the picked freeze_end row;
   without one (or without a freeze end) it is 'team_event_states.missing'
   with NULL values.
2. `{b}_sampled_round_start_tick BIGINT`, `{b}_sampled_round_start_money INTEGER`,
   `{b}_sampled_round_start_equipment_value INTEGER` — first team_states tick of the round
   (fact_team_round's captured-fallback flavor; tick_delta 0 by construction).
3. `{b}_sampled_freeze_tick BIGINT`, `{b}_sampled_freeze_tick_delta BIGINT` (chosen tick −
   marker), `{b}_sampled_freeze_money INTEGER`, `{b}_sampled_freeze_equipment_value
   INTEGER` — **unified sampled flavor**: nearest-at-or-after the boundary marker
   (int_round_base freeze markers), else nearest-before.

**Per-mart selection rules (binding; resolve the old models' divergent fallbacks):**

| Consumer | freeze_start boundary | freeze_end boundary |
|---|---|---|
| fact_economy_round | exact (incl. round_start_fallback) → captured-no-exact: label 'team_event_states.missing', NULL values → unavailable: sampled_freeze, label 'team_states.sampled_freeze_start' | same with '_end' |
| fact_team_round | not attached (old model attached no freeze-start state) | exact freeze_time_end ONLY (round_start_fallback rows treated as missing) → captured-no-exact: sampled_round_start, label 'team_states.sampled_round_start' → unavailable: sampled_freeze, label 'team_states.sampled_freeze_end' |

**Documented unifications (G2-visible, not silent):** (u1) economy's bounded ±[−32,+128]
tick window around the markers is dropped — the int picks nearest regardless of distance
and exposes `{b}_sampled_freeze_tick_delta` so DQ/consumers can assess distance;
(u2) team_round's all-ticks-before-marker tie-break changes from earliest-tick-of-round to
nearest-before (economy's flavor — a better boundary estimate). Both affect only
unavailable-capture rounds (pre-03-17 history + the 02-27..03-16 hole) and are parity-triage
items for M4.3.

## 5. Identity status columns

- `int_player_round_identity.player_identity_status` — silver-resolved status passthrough
  (MAX per round); feeds every player-grain mart and dim_player_identity (DD19). Player side
  keys on **steamid first** (`player_steam_id` is the grain key; hltv id is an attribute).
- `int_player_round_identity.player_team_id` / `player_side` — the player's side at the latest
  live tick of the round, not the MAX of event team ids.
- `int_team_round_state.team_identity_status` — silver status passthrough from the deduped
  per-team identity candidate (identity_priority ROW_NUMBER; the sampled
  team_states branch is ranked freeze_end-anchored on unavailable-capture rounds,
  legacy team_round's flavor — see §3). The two gold-added statuses are
  MART-side policies, not baked here: tick-mode majority voting (`'conflict_tick_mode'`)
  needs per-tick counts and therefore reads `team_states` via fact_economy_round's
  mart-local `int_economy_round_team_states_scoped.sql` sibling (exactly as old gold read
  `gold_economy_round_team_states_scoped`); player-majority reconstruction
  (`'reconstructed_from_player_rounds'`) lives in fact_team_round over fact_player_round.
- Canonical-name dominance is downstream (marts join dim_players/dim_team); ints carry raw +
  silver-canonical attributes only. Raw names (`clan_name`, `winner_clan_name`, …) are
  diagnostic-only.

## 6. Window-scoped DQ tests

Per int schema yml (pattern from `schema_round_grain_intermediates.yml`, extended):
- All: column-level `not_null` on grain keys + `match_date`; `unique`/`not_null` on the
  grain key combination (compile-time uniqueness via a windowed `gold_scope_predicate_optional`
  config block, never a bare full-history test).
- `no_rejected_map_leakage_windowed` on int_round_base, int_run_scope, int_kills_clean,
  int_players_in_round (the ints that anchor marts).
- `schema_contract` on every int (column lists above are the contract).
- int_kills_clean: `not_null` on `kill_event_key`, `unique` on `kill_event_key`;
  `accepted_values` on `round_time_from_freeze_end_source`.
- int_round_capture_status: `accepted_values` on `event_state_capture_status`
  (silver enum `captured` / `partial` / `unavailable`; 'unavailable' is also the COALESCE default).
- int_player_round_state / int_team_round_state: `accepted_values` on
  `start_state_source` / `end_state_source` (player int) resp. `{b}_exact_source` per
  boundary (team int) per the enums in §4.
- All tests window-scoped via `gold_scope_predicate_optional` (windowed run →
  `match_date >= DATE '<start>' AND match_date <= DATE '<end>'`; no-vars run → full
  history, only safe because these ints are windowed rebuilds).

## 7. Build-time-only logic

Computed at build (never re-derived by consumers): rejected-maps anti-join; match_metadata
MAX-dedup; freeze markers + fallbacks; kill_event_key derivation + hygiene filter; the single
scoped player_states identity aggregation; event-state availability routing verdicts; the
8-branch roster; exact/sampled boundary-state selection incl. tick deltas and source labels.
Left to catalog/consumers (DD10): every rate/ratio, every identity filter policy, any
window/rolling aggregation, per-mart kill exclusions beyond the base hygiene set
(C4-weapon exclusion for opening duels, etc.).

## 8. Absorbed spine logic

| int | Absorbs (old gold) |
|---|---|
| int_round_base | `gold_player_round_stats_base_rounds.sql` + `gold_team_round_stats_base_rounds.sql` + `gold_economy_round_base_rounds.sql` + `gold_clutch_events_base_rounds.sql` (4 twins unified into the column superset); `stg_silver_round_events` (incl. its match_metadata join); `stg_silver_match_metadata` (MAX-dedup); freeze_markers/freeze_boundaries CTEs of `gold_economy_round_team_round_keys.sql:43-81`; `freeze_end_tick` derivation of `gold_round_timeline_summary.py:49-56`; `gold_rejected_maps_cte()` anti-join |
| int_run_scope | three byte-identical twins `gold_{player_round_stats,team_round_stats,economy_round}_run_scope.sql` |
| int_kills_clean | `gold_player_round_stats_kills_clean.sql` + `gold_team_round_stats_kills_clean.sql` (incl. its inlined kill_events_scoped CTE) + `gold_player_round_stats_kill_events_scoped.sql`; `stg_silver_kill_events` full SELECT list incl. `kill_event_key` sha256 (`stg_silver_kill_events.sql:27-36`) |
| int_player_round_identity | `player_identity_scoped` block of `gold_player_round_stats.py:63-76` + the `player_identity` CTE pattern shared by opening_duels/trades/clutch/weapon_usage/objective_events + `player_match_clan` arg_max (`gold_player_round_stats.py:416-427`); `stg_silver_player_states` projection |
| int_round_capture_status | `gold_player_round_stats_round_capture_status.sql` + `gold_team_round_stats_round_capture_status.sql` twins + the esa CTE in `gold_economy_round_team_round_keys.sql:82-93`; `stg_silver_event_state_availability` |
| int_players_in_round | `gold_player_round_stats_players_in_round.sql:12-100` (8 branches); supersedes the 7-branch `gold_clutch_events_roster.sql` for key purposes |
| int_player_round_state | `gold_player_round_stats.py:80-157` exact start/end ranking + missing/unavailable labels; `gold_player_round_stats_player_event_states_scoped.sql`; `stg_silver_player_event_states` |
| int_team_round_state | `gold_team_round_stats_exact_team_round_base.sql` (freeze_time_end ranking) + the three-tier routing of `gold_team_round_stats.py:83-192` (captured fallback + unavailable sampled fallback) + `gold_economy_round_team_round_keys.sql:94-205` (identity candidates UNION + ROW_NUMBER dedup) + freeze start/end exact & sampled selection of `gold_economy_round.py:84-370`; `gold_economy_round_team_event_states_scoped.sql`, `gold_economy_round_team_states_scoped.sql`, `gold_economy_round_unavailable_team_rounds.sql`, `gold_team_round_stats_team_states_scoped.sql`; `stg_silver_team_event_states`, `stg_silver_team_states` |

## 9. stg_silver_* → v2 disposition diff (cross-cutting rule: nothing silently lost)

| stg_silver_* file | Replaced by | Disposition of every column |
|---|---|---|
| match_metadata | int_round_base | 14 of the staging SELECT's 15 columns carried (match context block + keys); `match_date_key` DROPPED (documented: redundant with `match_date`); MAX-dedup logic carried |
| round_events | int_round_base | 28 of the staging SELECT's 29 columns carried (stg_silver_round_events.sql:42-71); `match_date_key` DROPPED (documented: redundant with `match_date`); int_round_base's own output count of 30 = 28 carried + the 2 freeze markers; clan-name raw columns kept as diagnostic-only per DD17 |
| kill_events | int_kills_clean | all 68 columns carried verbatim incl. both `weapon_class_name` and raw `weapon_class`; kill_event_key derivation carried |
| player_states | int_player_round_identity (+ fact_position_sample mart-local scoped read) | tick-level columns intentionally aggregated away in the identity int (documented); position/place columns consumed only by fact_position_sample's mart-local int |
| player_event_states | int_player_round_state | boundary state columns carried as start_*/end_* pairs; non-boundary columns (inventory, active_weapon, is_ducking/is_scoped/is_walking/is_defusing/is_planting, health/armor details) NOT carried — documented: no v2 mart consumes them (N9: such detail stays out of scope) |
| team_event_states | int_team_round_state | score not carried (no v2 consumer; score lives in int_round_base ct/t_score); alive_players carried on the exact picks only as `fs_exact_alive_players` / `fe_exact_alive_players` (fact_economy_round's freeze_spend needs equal counts) — documented |
| team_states | int_team_round_state | same as above |
| event_state_availability | int_round_capture_status | 3 routing columns carried; the coverage-pct/exception diagnostic columns DROPPED from ints (documented: observability-only, still queryable in silver) |
| event_index | — | not consumed (coverage flows via event_state_availability) — documented |
| economy_events | mart-local scoped ints (fact_economy_round, fact_player_round player_profile only) | full list available to marts; per-mart projections documented in their cards |
| damage_events / flash_events | mart-local scoped ints (fact_player_round, fact_clutch roster) | same |
| freeze_events | int_round_base | only the transition ticks consumed (markers); full row set not carried — documented |
| grenade_events | fact_player_round mart-local scoped int (utility merge) | per its card |
| weapon_fire_events | fact_weapon_usage mart-local scoped int | per its card |
| bomb_plant_events / bomb_defuses | fact_team_round mart-local scoped ints + fact_match_team direct silver reads (08-18 resolution) | per their cards; the plant_event_status/defuse_status + tick derivations from staging are absorbed into those reads |
| bomb_pickup_drop_events | — | not absorbed (no old-gold consumer) — documented |
