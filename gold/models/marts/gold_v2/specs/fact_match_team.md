# Spec card: fact_match_team

- Target: `gold_v2.fact_match_team` → `warehouse/gold_v2/fact_match_team`, tag `gold_v2`,
  build layer **L4**. Python terminal model; refs v2 facts/dims PLUS direct silver bomb
  reads via mart-local scoped ints (08-18 resolution — the one sanctioned exception to
  "v2 refs only" for this mart).
- Plan refs: absorption-map row "fact_match_team" ("v2 refs: fact_team_round +
  fact_opening_duel + dim_team_identity **+ silver bomb_plant_events/bomb_defuses** · stint
  rollup · spec gap RESOLVED 08-18: derive plant/defuse atoms directly from silver bomb
  tables", effort moderate); DD2, DD3, DD4, DD7, DD13, DD17.
- Ledger refs: C6 (win-after-opening-kill canonical = match-summary precomputed — this
  fact's `rounds_won_after_opening_kill` / `opening_kills` atoms ARE that canonical
  source), C7 (trade_kill_share_team population = these stint rows), C3 (eco/force/full
  axis = equipment-derived `own_buy_type`, provenance noted), C8 (team/role measures
  default identity_policy = strict_hltv).
- Absorbs: `gold/models/marts/gold/gold_match_team_summary.py` (235 ln; schema contract
  `schema_match_summary.yml:165-268`) + the silver bomb-table derivations of
  `gold/models/marts/gold/gold_objective_events.py` (plant/defuse attempt concat-key
  dedup :74-81/:103-127, status filters, T-side actor pick :84-97) + the staging
  derivations of `gold/models/staging/silver/stg_silver_bomb_plant_events.sql` and
  `stg_silver_bomb_defuses.sql` (`plant_event_status`/`defuse_status`/
  `bomb_plant_start_tick`/`defuse_start_tick`/`terminal_bomb_site`).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown for the mart-local scoped ints,
DuckDB dialect, shared 11-col match-context block with `match_datetime` plain TIMESTAMP,
windowed DQ conventions).

## 1. Grain

One row per **real-team side stint**: `(match_id, map_partition, team_identity_key,
team_side, side_stint_number)`. Stints end on EVERY side swap, INCLUDING the round-28 OT
swap — halves are NOT stint boundaries (a stint can straddle the 24/25 boundary).
`match_date` is the partition/replace key.

## 2. Sources

v2 refs: `fact_team_round` (driving round rows + SUM atoms) · `dim_team_identity` (DD7
owner of `team_identity_key` / `team_identity_status` / `team_hltv_id` /
`team_canonical_name`) · `fact_opening_duel` (event-side opening-kill recount) ·
`dim_team_rank_asof` (platform_pg ATTACH — DD4 bake).
Mart-local scoped ints (silver DIRECT, first-CTE `gold_scope_predicate`, ref
`int_run_scope` — full int rules per `_crosscutting.md`):
- `int_match_team_bomb_plant_events_scoped.sql` ← `source('silver_window', 'bomb_plant_events')`
- `int_match_team_bomb_defuses_scoped.sql` ← `source('silver_window', 'bomb_defuses')`

## 3. Join graph & fan-out proof

Driving set: `fact_team_round ⋈ dim_team_identity` on `(match_id, map_partition,
team_identity_key)` — **1:1** (dim_team_identity unique per match×map×team_identity_key;
DD7). The key reaches this mart **stamped on fact_team_round rows** (formula owned by the
dim_team_identity card, applied at L2 because the dim is built from that fact — see
fact_team_round.md §4); joining on `team_id` instead would be WRONG (side id flips at
half-time, dim carries one row per identity). Stint construction is a
window function over this set, not a join — row count unchanged. Then GROUP BY stint key
(aggregation collapse, cannot fan out). All measure inputs are pre-aggregated to
(round, team-slot) grain before joining onto the stinted round rows:
- bomb plant aggregates: `int_match_team_bomb_plant_events_scoped` GROUP BY
  `(match_id, map_partition, round_num, actor_team_id)` → LEFT JOIN stinted rounds on
  round keys + `team_id = actor_team_id` — 1:1.
- bomb defuse aggregates: same pattern from `int_match_team_bomb_defuses_scoped` — 1:1.
- `fact_opening_duel` recount: COUNT GROUP BY `(match_id, map_partition, round_num,
  opening_killer_team_id)` (`opening_killer_team_id IS NOT NULL`) → LEFT JOIN stinted
  rounds on round keys + `team_id = opening_killer_team_id` — 1:1; then SUM per stint
  (absorbs gold_match_team_summary.py:87-106).
- `dim_team_rank_asof` as-of: `team_hltv_id = hltv_team_id AND valid_from <= match_date
  AND match_date < valid_to` — 1:1 (open-interval bridge), applied at stint grain after
  the rollup.

No M:N anywhere; every N-side is collapsed by aggregation before joining.

## 4. Column list

Types per old `schema_match_summary.yml:176-226` where carried. Additivity class given for
every measure. **DD2 DROPS (catalog computes, N2-guarded): `round_win_rate`,
`trade_efficiency`, `opening_kill_conversion_rate`, `eco_round_win_rate`,
`force_round_win_rate`, `full_round_win_rate`, `defuse_success_rate`.**

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `team_identity_key
VARCHAR` · `team_side VARCHAR` ('CT'/'T') · `side_stint_number BIGINT` (windowed running
SUM — DuckDB SUM over INTEGER flags yields BIGINT, matches old yml) · `match_date DATE`
(partition key).

**Match context (11 cols, MAX per column — match-grain constants):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity attributes (FROM dim_team_identity — DD7 owner; do NOT re-derive the COALESCE
here):**
- `team_hltv_id INTEGER` · `team_canonical_name VARCHAR` · `team_identity_status VARCHAR`
  — passthrough from the dim (see §5). The old inline formula
  `COALESCE(CONCAT('hltv:', CAST(team_hltv_id AS varchar)), NULLIF(TRIM(team_clan_name),
  ''))` (gold_match_team_summary.py:43-46) was replaced by the map-level slot key
  described in the dim_team_identity card.
- `team_clan_name VARCHAR` — raw per-round clan, MAX over fact_team_round,
  **diagnostic-only** (DD17).
- `team_id INTEGER` — MAX over stint rounds; legacy compat column, explicitly **NOT part
  of the uniqueness contract** (old yml:242-245 note carries).
- `team_tier VARCHAR` — DD4 graduated band, baked: COALESCE(dim_team_rank_asof.rank_tier,
  'unranked') via as-of join on `team_hltv_id` + `match_date`. (N10: 'unranked' conflates
  no-snapshot/no-identity.)
- `team_world_rank INTEGER` — DD4 non-additive attribute, dim_team_rank_asof.world_rank.

**Stint bounds (not_null):** `start_round_num INTEGER` (MIN round_num) ·
`end_round_num INTEGER` (MAX round_num).

**Measures (all BIGINT, additive, SUM over fact_team_round atoms):** `rounds_played`
(COUNT of round rows) · `rounds_won` · `rounds_lost` · `kills` · `deaths` · `trade_kills`
· `traded_deaths` (DD11 separate-measures convention; NEW at this grain — old summary
carried only trade_kills) · `damage_dealt` · `team_damage` · `opening_kills` (SUM of the
round-row `opening_kill_for_team` flag) · `rounds_won_after_opening_kill`
(SUM(round_won WHERE opening_kill_for_team=1) — **C6 canonical source**, V2 precomputed) ·
`eco_rounds` / `eco_round_wins` / `force_rounds` / `force_round_wins` / `full_rounds` /
`full_round_wins` (CASE sums over `own_buy_type` — equipment-derived axis, C3 provenance;
old model summed `buy_type` at :151-156, which in old gold_team_round_stats WAS the
equipment-derived column — the v2 name is `own_buy_type`, documented rename, not a
definition change) · `multikill_players` (SUM over round rows; N3 max→count split
preserved upstream).

**Dual-source opening pair (documented legacy):** `opening_kills_from_events BIGINT` —
COALESCE 0 recount from `fact_opening_duel` on the full stint key, per §3. Kept alongside
the round-flag `opening_kills`; consumers pick per catalog (C2/C6).

**Plant/defuse atoms (all BIGINT, additive — DIRECT from silver, 08-18 resolution; see
§8 for the definitional change):**
- `plants_attempted` — SUM over stint rounds of COUNT(DISTINCT concat key
  `match|map|round|plant_start_tick|actor_steam|actor_team_id|actor_team`)
  (gold_objective_events.py:74-81, verbatim key).
- `plants` — SUM of per-round `successful_plants` count (`COUNT(*)`,
  gold_objective_events.py:93) where `plant_event_status = 'planted'` (staging derivation
  absorbed; old filter `event_type = 'plant'`, :100). NOTE: the T-side actor filter
  `UPPER(COALESCE(actor_team,'')) IN ('T','TERRORIST','TERRORISTS')` applies ONLY to the
  actor-attribution MAX(CASE) picks (:84-86 attempt-side, :95-97 successful-side), NOT to
  the successful_plants count.
- `defuse_attempts` — SUM of per-round COUNT(DISTINCT concat key
  `match|map|round|defuse_start_tick|actor_steam|actor_team_id|actor_team`)
  (gold_objective_events.py:103-113).
- `successful_defuses` — SUM of per-round count where `defuse_status = 'defused'`
  (staging derivation; equals old `event_type = 'defuse'` count, :114).

## 5. Identity status columns

- `team_identity_status`: passthrough from `dim_team_identity` (DD7 — the dim owns the
  COALESCE and the status; this mart never recomputes them). `team_identity_key` /
  `team_hltv_id` / `team_canonical_name` are the dim's columns carried through.
- Policy-neutral (DD3): unmapped teams KEPT (clan-derived identity keys stay).
  C8 default for measures over this fact: `strict_hltv` — declared in the catalog.
- Canonical-name dominance (DD17): `team_canonical_name` is the only display name;
  `team_clan_name` diagnostic-only.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage_windowed` (windowed gold-side predicate) — inheritance note: the v2
  fact refs are already anti-joined upstream, but the mart's DIRECT silver bomb reads do
  NOT inherit that automatically — the mart-local scoped ints must anti-join via
  `int_run_scope` (which is rejected-map-free), and the mart-side test stands as the
  guard that no rejected-map plant/defuse atom leaks in.
- Column-level: `not_null` on the 6 keys (incl. `match_date`) + `team_id` + `start_round_num` +
  `end_round_num`; `accepted_values` on `team_side` ['CT','T'], `team_tier`
  ['top10','top20','top30','top50','ranked_other','unranked'].
- `identity_canonical_coverage` on `team_hltv_id` (dim_ref dim_team, dim_key
  hltv_team_id) and on `team1_hltv_id` / `team2_hltv_id` (match-metadata context ids,
  dim_team) — rates-only thresholds; floors re-derived from the first full-history v2
  build (legacy reference 95.0/5.0 match-metadata — NOT copied as gates until re-measured).
- Consistency (windowed): `rounds_won + rounds_lost = rounds_played`;
  `start_round_num <= end_round_num`; `rounds_played = end_round_num - start_round_num + 1`
  minus any non-contiguous gaps is NOT asserted (stints can span the OT swap with all
  rounds present — instead assert `rounds_played <= end_round_num - start_round_num + 1`);
  `plants <= plants_attempted`; `successful_defuses <= defuse_attempts`;
  stint uniqueness: `unique` on `(match_id, map_partition, team_identity_key, team_side,
  side_stint_number)` (windowed config block).
- Cross-mart reconciliation (windowed, custom): plant/defuse atoms are derived TWICE in v2
  (fact_team_round's per-round values via its own scoped bomb ints, and this mart's direct
  silver derivation) — assert per window that SUM over the stint of fact_team_round.plants /
  defuse_attempts / successful_defuses equals this mart's stint atoms; a mismatch is a
  build bug, not a population delta. (Parity of the two derivations is assumed by the
  absorption map; this test makes it checked.)
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: stint construction (LAG/SUM), all SUM rollups, opening dual-source
pair, bomb-atom derivation incl. staging status/tick derivations (inside the scoped ints),
DD4 tier/rank as-of bake.
Left to catalog/consumers (DD10): every rate (round_win_rate, trade_efficiency,
opening_kill_conversion_rate, eco/force/full win rates, defuse_success_rate — N2
NULLIF-guarded), trade_kill_share_team (C7), win-after-opening-kill ratio (C6 canonical =
these atoms), identity filter policies (C8), filter scopes (C10).

## 8. Absorbed spine logic

From `gold_match_team_summary.py`: rejected-maps anti-join (:32-34,52-55) → inherited via
v2 refs; team_rounds SELECT (:35-57) → fact_team_round ⋈ dim_team_identity; **stint
construction absorbed verbatim** (:58-86): `LAG(team_side) OVER (PARTITION BY match_id,
map_partition, team_identity_key ORDER BY round_num)` → change flag (`previous IS NULL OR
side <> previous`) → running `SUM(flag) OVER (... ROWS UNBOUNDED PRECEDING)` =
`side_stint_number`; `start_round_num`/`end_round_num` = MIN/MAX (:132);
team_rollup GROUP BY stint key (:117-163); opening_kills_from_events recount
(:87-106,218-221); rate tails (:182-216) — ALL dropped per DD2 (catalog).
From `gold_objective_events.py` (derivations absorbed into the mart-local scoped ints):
plant concat-key dedup (:74-81), T-side actor pick (:84-97), planted filter
(`event_type = 'plant'` :100 → now `plant_event_status = 'planted'`), defuse concat-key
dedup (:103-113), defused filter (:114 → now `defuse_status = 'defused'`).
From staging (`stg_silver_bomb_plant_events.sql` / `stg_silver_bomb_defuses.sql`,
absorbed into the scoped ints): `LOWER(COALESCE(event_type,''))` normalization;
`plant_event_status` ('planted'/'aborted'/'started'/'unknown') and `defuse_status`
('defused'/'aborted'/'started'/'unknown') CASE derivations; `bomb_plant_start_tick =
COALESCE(start_tick, tick)` / `defuse_start_tick = COALESCE(start_tick, tick)`;
`terminal_bomb_site` (status='planted'/'defused' AND bomb_site IN ('A','B') → UPPER,
else NULL — derived in the ints, available for future consumers, not a mart column here).
**Definitional change (documented, not silent):** the OLD objective-events GATING
(gold_match_team_summary.py:140-148 — plants/defuse_attempts/successful_defuses zeroed
unless a gold_objective_events row confirmed the round) is **REMOVED**. gold_objective_events
is deferred (DD1); atoms now derive DIRECTLY from silver bomb tables (08-18 resolution).
Consequence: rounds where fact_team_round recorded a plant/defuse but the old gated mart
zeroed it now count — v2 numbers can exceed old-gold numbers on those rounds; parity
triage must expect this class of delta (M4.3 classification: definition change, not bug).
Also note `plants_attempted` is NEW at this grain (old summary had no attempts column).
Team attribution of bomb atoms is by actor side-slot (`actor_team_id = team_id` on the
round), mirroring old per-team-row attribution.
Dropped-with-reason: the inline team_identity_key COALESCE (moved to dim_team_identity,
DD7); all seven rate columns (DD2).
