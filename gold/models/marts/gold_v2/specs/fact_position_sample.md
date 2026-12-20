# Spec card: fact_position_sample

- Target: `gold_v2.fact_position_sample` → `warehouse/gold_v2/fact_position_sample`, tag
  `gold_v2`, build layer **L1**. Python terminal model, ref-only (v2 ints); silver only
  inside ints.
- Plan refs: absorption-map row "fact_position_sample" (round_events, player_states,
  dq_rejected_maps; effort light); DD2, DD3, DD16.
- Ledger refs: none direct (no KPI conflict touches position samples); DD3 note in §5.
- Absorbs: `gold/models/marts/gold/gold_player_position_samples.py` (135 ln; schema
  contract `schema_round_grain.yml:470-541`).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, pushdown, DuckDB dialect — `arg_min`, NOT `min_by`). Restated because it
IS this card's load-bearing caveat: **no structural floor**. The former floor
2026-02-17 described a silver defect, not missing data: the parser's player sampler never set
`round_time_from_freeze_end` (0.0, empty source) and silver copied it. Silver now takes the
value from bronze `team_states` of the same tick when the player source is empty (NULL where
no agreed team snapshot exists), so a window before 2026-02-17 yields rows (see §6).

## 1. Grain

One row per **player × round × sample offset**: `(match_id, map_partition, round_num,
player_steam_id, sample_offset_seconds)` with `sample_offset_seconds ∈ {10, 25, 40}` —
three fixed post-freeze position samples per player per round (old yml :472-473).
`match_date` is the partition/replace key. Rows exist only where a nonblank-place
player_state row lands inside the ±2s band around the target offset; a player with no
banded state at an offset emits NO row for that offset (sparse by design, not zero-filled).

## 2. Sources

v2 refs: `int_round_base` (round spine; dq_rejected_maps anti-join inherited — the old
model's explicit `rejected_maps`/`NOT EXISTS` block :31-42 is absorbed there).
Mart-local scoped int (silver direct, first-CTE `gold_scope_predicate`, ref int_run_scope):
`int_position_sample_player_states_scoped.sql` ← silver.player_states (banded tick-level
projection below), restricted to players: an id flagged by `int_map_non_players`
(silver `player_event_states.is_non_player = true`) is dropped, and on every map a tick is
kept only for an id with `int_player_round_identity.is_armed_alive_in_live_sample_on_map`
(the `fact_player_round` roster rule: alive with a weapon in hand at a live sample somewhere on
the map). The second rule also covers the maps without `player_event_states` rows, where silver
has no flag (its `player_states.is_non_player` is false there for every id, unjudged): a coach
or observer is never alive and armed, so his ticks go. The identity int is read for this
membership flag only; no identity column reaches the mart (§5).
Silver tables covered per absorption map: round_events (via int_round_base),
player_states (via the mart-local int), dq_rejected_maps (anti-join inherited via
int_round_base).
**player_states exception (explicit):** this mart-local int is the ONLY v2 consumer of
tick-level player_states besides `int_player_round_identity` (int card §9 disposition).
The identity int aggregates player_states away to the player×round grain and cannot serve
position sampling; this second scoped read is sanctioned by the absorption map, follows
every int rule (first-CTE `gold_scope_predicate` for partition pruning on the 20.3 GB
table, pure-projection pushdown), and must NOT be used for identity resolution.

## 3. Join graph & fan-out proof

- `round_targets` = `int_round_base` (round keys + match_date) **CROSS JOIN** the offsets
  `VALUES (10),(25),(40)` — an intentional, bounded **1:3 expansion** (exactly 3 target rows
  per round).
- `player_states_banded` pre-filter (mart-local int): `steam_id_64 IS NOT NULL AND
  round_time_from_freeze_end IS NOT NULL AND TRIM(COALESCE(player_last_place_name,'')) <> ''
  AND EXISTS (round_time_from_freeze_end within ANY offset ± 2.0)` — the band pre-filter
  shrinks the tick-level scan before any join (verbatim old :55-72).
- **Clock source (decision):** only player_states rows with
  `round_time_from_freeze_end_source = 'freeze_end'` are candidates (filter in the mart-local
  int). The silver column `round_time_from_freeze_end_source` is `freeze_end` when the value
  counts seconds since freeze end, and `round_start` when the parser had not yet seen a
  freeze end and fell back to seconds since round start (`roundclock.ElapsedFromFreezeEndOrStart`):
  that value includes the freeze time, so it is not a post-freeze offset (the same player
  and round carried 10.10958336 at tick 174848, still in the spawn, and at tick 176128,
  10 s after freeze end). Rows with an empty source (silver found no agreed team value) have a
  NULL clock and are already excluded. A round with no freeze_end-sourced tick in the band
  emits no row for that offset (sparse by design).
- `player_state_candidates` = round_targets INNER JOIN player_states_banded on round keys
  AND `round_time_from_freeze_end BETWEEN target - 2.0 AND target + 2.0` — a genuine
  **M:N candidate relation** (many ticks per target), collapsed in the SAME query stage by
  `GROUP BY` the grain key with `arg_min(col, sample_selection_order)` per column
  (old :73-113). Selection rank (verbatim :86-90): at-or-after preferred —
  `WHEN round_time >= target THEN round_time - target ELSE 1000000.0 + (target -
  round_time)` — i.e. nearest future tick first, previous tick only as fallback inside the
  bounded window. The selection order is **total**: `(rank, tick, game_time,
  player_last_place_name, team_id, side)` compared field by field, so equal ranks (equal clock)
  resolve to the lower tick and a rebuild of the same silver is row-for-row identical whatever
  the scan order. Result: **1:1** per grain key by construction.
- Final filter `TRIM(COALESCE(player_last_place_name,'')) <> ''` (:121) — row-level,
  cannot fan out.

No joins to dims, and no identity columns (see §5): the identity int and
`int_map_non_players` only filter the ids inside the mart-local int (semi-join on the
distinct `(match_id, map_partition, player_steam_id)` of armed-alive players, anti-join on
the non-player keys; neither can fan out). The only M:N is the banded candidate
relation, collapsed by `arg_min` aggregation before output.

## 4. Column list

Types per the declarations below — the old `schema_round_grain.yml:470-541` block carries
column names/descriptions/tests only (no `data_type` entries), so it fixes the column SET,
not the types. This fact carries **no measures** —
every column is a key or a non-additive attribute (timestamps/ticks/places of a single
chosen snapshot); counts and densities are derived consumer-side. No match-context block
(deliberately lean — old model carried none; consumers needing match context join
fact_player_round / int_round_base on round keys).

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`player_steam_id BIGINT` · `sample_offset_seconds INTEGER` (accepted_values [10,25,40]) ·
`match_date DATE` (partition key).

**Attributes (all non-additive):**
- `player_team_id INTEGER` — team id from the selected player-state snapshot.
- `player_side VARCHAR` — side label from the selected snapshot; accepted_values
  ['CT','T','Unassigned','Spectator'].
- `target_round_time_from_freeze_end DOUBLE` — CAST(sample_offset_seconds AS DOUBLE); the
  requested post-freeze target (not_null).
- `sampled_tick BIGINT` — tick of the selected player-state row (not_null).
- `sampled_game_time DOUBLE` — game time of the selected row.
- `sampled_round_time_from_freeze_end DOUBLE` — actual post-freeze round time of the
  selected row (not_null).
- `sample_time_delta_seconds DOUBLE` — SIGNED `sampled - target` (not_null).
- `sample_selection_method VARCHAR` — accepted_values ['nearest_at_or_after',
  'nearest_before'] (not_null).
- `player_last_place_name VARCHAR` — nonblank named map place from the selected snapshot
  (not_null).

## 5. Identity status columns

**None — deliberately.** This fact stores NO identity-resolution columns (no hltv ids, no
canonical names, no identity_status, no dim joins). Rationale (documented, DD3-consistent):
coverage/density consumers pool by `player_last_place_name`/map/offset and never need
identity; player-level consumers join identity **consumer-side** via `player_steam_id`
against fact_player_round / dim_player_identity. Baking identity here would force a third
player_states-derived dependency onto a lean sampling fact and duplicate DD19's COALESCE
logic. Policy-neutral (DD3) holds trivially: no rows are filtered on identity because no
identity filter exists.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage` (windowed gold-side predicate via
  `gold_scope_predicate_optional`; guarantee inherited from int_round_base, re-asserted
  gold-side per convention).
- Column-level: `not_null` on the 6 keys + `target_round_time_from_freeze_end`,
  `sampled_tick`, `sampled_round_time_from_freeze_end`, `sample_time_delta_seconds`,
  `sample_selection_method`, `player_last_place_name`; `accepted_values` on
  `sample_offset_seconds` [10,25,40] (quote: false), `player_side`
  ['CT','T','Unassigned','Spectator'], `sample_selection_method` ['nearest_at_or_after',
  'nearest_before'].
- **No structural-floor test** (removed: the 2026-02-17 floor was a silver
  defect, fixed in `player_states`). NO minimum-row-count / volume test; volume assertions,
  if any, must be rate/bound-based, never exact counts.
- Consistency (windowed): `abs(sample_time_delta_seconds) <= 2.0`;
  `sample_time_delta_seconds = sampled_round_time_from_freeze_end -
  target_round_time_from_freeze_end`; `sample_selection_method = CASE WHEN
  sample_time_delta_seconds >= 0 THEN 'nearest_at_or_after' ELSE 'nearest_before' END`;
  grain-key uniqueness on the 5-col key.
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: the offsets × rounds expansion, the ±2s band pre-filter, the
future-first selection rank, the `arg_min(..., sample_selection_order)` per-grain selection (rank, then tick, then the
selected columns: deterministic),
the final nonblank-place filter.
Left to catalog/consumers (DD10): every occupancy/density/pathing aggregate (counts per
place/offset/side), heatmap binning, identity enrichment (consumer-side via steam id), any
rate (e.g. offset-coverage share = rounds with a sample / rounds played).

## 8. Absorbed spine logic

From `gold_player_position_samples.py` (whole model; the logic moves nearly verbatim):
- rejected_maps + base_rounds (:31-42) → `int_round_base` (anti-join inherited).
- sample_offsets VALUES (10),(25),(40) + round_targets CROSS JOIN (:43-53) — verbatim.
- player_states_banded pre-filter (:55-72) → mart-local
  `int_position_sample_player_states_scoped.sql` (first-CTE `gold_scope_predicate`; the
  `EXISTS ... any offset ±2.0` band filter is retained verbatim — it is the pushdown-era
  scan reducer).
- player_state_candidates join + signed delta + selection-method CASE + selection-rank CASE
  (:73-96) — verbatim, DuckDB dialect.
- selected_samples `arg_min(col, sample_selection_rank)` per grain (:97-113) — verbatim
  (old Trino used `min_by`; v2 uses DuckDB `arg_min` per the `_crosscutting.md` dialect
  rule).
- Final nonblank-place filter (:115-122) — verbatim.
Dropped-with-reason: nothing (the model is already atoms-only and identity-free; no
legacy rates or max_by patterns exist to drop). Not-carried: all other tick-level
player_states columns (position x/y/z, health, inventory, etc.) — documented in int card
§9; no v2 consumer.
