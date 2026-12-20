# Spec card: fact_opening_duel

- Target: `gold_v2.fact_opening_duel` → `warehouse/gold_v2/fact_opening_duel`, tag `gold_v2`,
  build layer **L1**. Python terminal model, ref-only (v2 ints + dims); silver only inside ints.
- Plan refs: absorption-map row `fact_opening_duel` (silver: round_events, kill_events,
  player_states, dq_rejected_maps + dims; "kills_clean filters, deterministic RN tie-break,
  identity COALESCE, C2 paired perspectives", effort moderate); DD2, DD3, DD13, DD16, DD17.
- Ledger refs: C2 (opening success canonical = kills÷attempts; attempts = killer∪victim
  union, HLTV-style, NO damage-purity guard — catalog math over this fact's killer/victim
  columns, see §7), C8 (event/player measures default identity_policy = synthetic_fallback).
- Absorbs: `gold/models/marts/gold/gold_opening_duels.py` (191 ln) whole; its inline CTEs
  (rejected_maps, base_rounds, kills_clean, player_identity) are superseded by the int set
  (see §8). Old schema contract: `schema_event_objective.yml:4-165`.

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, event-state routing, DuckDB
dialect, shared 11-col match-context block with `match_datetime` plain TIMESTAMP).

## 1. Grain

One row per **(match_id, map_partition, round_num)** = the first valid kill of the round;
`kill_event_key` is unique. Rounds with no qualifying kill emit **no row** (structural, not
an error — e.g. rounds ending with only excluded kills). `match_date` is the
partition/replace key.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context) · `int_run_scope` ·
`int_kills_clean` (hygiene-filtered kill events; per-mart exclusions stay mart-side) ·
`int_player_round_identity` (the single scoped player_states read — REPLACES the old
per-model `player_identity` CTE, gold_opening_duels.py:80-99) · `int_team_round_state` (buy type of each duelist's team, via `gold_pipeline/buy_type.py`) · `dim_players`, `dim_team`
(platform_pg ATTACH, reused dims).
Silver tables covered per absorption map: round_events, kill_events, player_states,
dq_rejected_maps — all reached through the ints above; no mart-local scoped int needed.

## 3. Join graph & fan-out proof

Driving set: `int_kills_clean` ⋈ `int_run_scope`-anchored rounds (already scope-filtered)
+ **mart-local exclusion `UPPER(COALESCE(weapon,'')) <> 'C4'`** (per-mart exclusion, plan §4
— NOT in int_kills_clean) + `NULLIF(TRIM(last_place_name),'')` normalization (kept, but
**no row drop** — see §8), then `ROW_NUMBER() OVER (PARTITION BY match_id, map_partition,
round_num ORDER BY tick ASC, kill_event_key, COALESCE(CAST(killer_steam_id AS varchar),''),
COALESCE(CAST(victim_steam_id AS varchar),''))` keep `rn = 1` — deterministic tie-break,
gold_opening_duels.py:69-79. Result: ≤1 row per round by construction.
- `int_round_base` on round keys — **1:1** (unique per round; rejected maps already removed;
  INNER join only attaches context, never fans out).
- `int_player_round_identity` twice (killer, victim) on (round keys + steam_id) — 1:1 LEFT
  (GROUP BY'd int; absent → NULL identity block, row kept per DD3).
- `dim_players` twice on `opening_{killer,victim}_hltv_id = hltv_player_id` — 1:1 LEFT.
- `dim_team` twice on `opening_{killer,victim}_team_hltv_id = hltv_team_id` — 1:1 LEFT
  (join-on-id only, never name-matching).

No M:N; no aggregation joins at all (event fact).

## 4. Column list

Types per old `schema_event_objective.yml:17-63` contract; `match_datetime` standardized to
plain `TIMESTAMP` (cross-cutting). This is an event fact: **no additive measures**; all
counts/ratios (opening kills, attempts, success rate) are catalog measures over the
killer/victim columns (§7). Per-row timing/weapon attributes are **non-additive** event
attributes, defined below.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`match_date DATE` (partition key) · `kill_event_key VARCHAR` (**unique**, sha256 lowercase
hex from int_kills_clean — cross-cutting caveat).

**Match context (11 cols, from int_round_base — see _crosscutting.md):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Event timing (non-additive event attributes; NULL when silver kill row lacked them —
kept per DD3):** `opening_kill_tick BIGINT` · `opening_kill_game_time DOUBLE` ·
`opening_kill_round_time_from_freeze_end DOUBLE` (seconds relative to freeze end; NULL for
kills missing freeze-relative timing — the opening kill is still the round's first valid
kill by tick ordering regardless).

**Opening killer block (paired perspective, C2):**
- `opening_killer_steam_id BIGINT` — raw event actor key.
- `opening_killer_name VARCHAR` — raw per-event name, **diagnostic-only** (DD17).
- `opening_killer_team_id INTEGER` — side id (2=T, 3=CT).
- `opening_killer_side VARCHAR` — CASE-normalized ('CT','T','UNKNOWN'),
  gold_opening_duels.py:125-129 verbatim.
- `opening_killer_clan_name VARCHAR` — raw diagnostic (DD17).
- `opening_killer_hltv_id INTEGER` — raw from the kill-event chain;
  NULL when unmapped (row kept, DD3). FK to dim_players.
- `opening_killer_canonical_name VARCHAR` — **canonical-name dominance (DD17):**
  COALESCE(dim_players.canonical_nickname,
  int_player_round_identity.player_canonical_name, NULL).
- `opening_killer_identity_status VARCHAR` — silver-resolver status from
  int_player_round_identity (see §5).
- `opening_killer_team_hltv_id INTEGER` — from int_player_round_identity. FK to
  dim_team.
- `opening_killer_team_canonical_name VARCHAR` — dim_team lookup on
  opening_killer_team_hltv_id.
- `opening_killer_last_place_name VARCHAR` — NULLIF(TRIM(...),'') normalized callout.
  **NULLABLE in v2** (old gold dropped these rows — see §8 population delta).

**Opening victim block:** identical 11-column shape — `opening_victim_steam_id BIGINT`,
`opening_victim_name VARCHAR` (raw diagnostic), `opening_victim_team_id INTEGER`,
`opening_victim_side VARCHAR` ('CT','T','UNKNOWN'), `opening_victim_clan_name VARCHAR`
(raw diagnostic), `opening_victim_hltv_id INTEGER`, `opening_victim_canonical_name VARCHAR`
(same DD17 COALESCE), `opening_victim_identity_status VARCHAR`,
`opening_victim_team_hltv_id INTEGER`, `opening_victim_team_canonical_name VARCHAR`,
`opening_victim_last_place_name VARCHAR` (nullable).

**Buy type (dual-role, named by role):** `opening_killer_own_buy_type VARCHAR` (team of `opening_killer_team_id`) · `opening_victim_own_buy_type VARCHAR` (team of `opening_victim_team_id`): C3 equipment-state axis B, same value as `fact_team_round.own_buy_type` of that team; accepted_values `['eco','force','full','unknown']`, never NULL. Each role joins its OWN side. LEFT JOIN on the full team-round key `(match_id, map_partition, round_num, team_id)` where `team_id` is the side id (2 = T, 3 = CT) of the team whose buy type is wanted: 1:1 (the right side is unique on that key), never a round-only join (two team rows per round would double the rows). A side id outside {2, 3} or a missing team-round row gives `'unknown'`.

**Weapon block (non-additive event attributes):** `opening_weapon VARCHAR` ·
`opening_weapon_class VARCHAR` · `opening_weapon_class_id INTEGER` ·
`opening_is_headshot BOOLEAN` · `opening_is_wallbang BOOLEAN` ·
`opening_is_knife_kill BOOLEAN`.

## 5. Identity status columns

- `opening_killer_identity_status` / `opening_victim_identity_status`: silver-resolver
  status passthrough (MAX per round) from `int_player_round_identity` — the single scoped
  read of the 20.3 GB player_states; the old per-model `player_identity` CTE
  (gold_opening_duels.py:80-99) does NOT carry over. Enum per silver (mapped/unmapped
  family, enumerated in the dim_player_identity card).
- Policy-neutral (DD3): rows with unmapped killer/victim identity are KEPT;
  `*_hltv_id` may be NULL. C8 default identity_policy for measures over this fact:
  `synthetic_fallback` (catalog-declared, not a mart filter).
- Canonical-name dominance (DD17): `opening_*_canonical_name` /
  `opening_*_team_canonical_name` are the only display names; `opening_*_name` /
  `opening_*_clan_name` are diagnostic-only. No `max_by(name)` anywhere.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage` (windowed gold-side predicate via `gold_scope_predicate_optional`).
- `accepted_values` on `opening_killer_own_buy_type` / `opening_victim_own_buy_type` ['eco','force','full','unknown'] and a windowed `no_rows_where` that none is NULL (axis B is never NULL).
- Column-level: `not_null` on `match_id`, `map_partition`, `round_num`, `match_date`,
  `kill_event_key` (+ `unique` on `kill_event_key`); `accepted_values` on
  `opening_killer_side` / `opening_victim_side` ['CT','T','UNKNOWN'].
  **No `not_null` on `opening_*_last_place_name`** (change vs old yml:137-139, :162-165 —
  rows are kept now, DD3).
- `identity_canonical_coverage` on `opening_killer_hltv_id`, `opening_victim_hltv_id`
  (dim_ref dim_players, dim_key hltv_player_id) and on `opening_killer_team_hltv_id`,
  `opening_victim_team_hltv_id`, `team1_hltv_id`, `team2_hltv_id` (dim_ref dim_team,
  dim_key hltv_team_id) — **rates-only thresholds, re-derived from the first full-history
  v2 build** (legacy references: killer θ_nonnull 93.0 / victim 92.76, θ_dangling ~5.07;
  match-level 95.0/5.0 — NOT copied as gates until re-measured).
- Consistency (windowed): `opening_killer_team_id <> opening_victim_team_id` for rows where
  both sides resolved (team-kills excluded upstream); opening row count per round ≤ 1
  (implied by unique kill_event_key + grain).
- All tests window-scoped; no source-level tests.

## 7. Build-time-only logic

Computed at build: mart-local C4-weapon exclusion, deterministic rn=1 opening selection
(tick → kill_event_key → steam ids), side CASE normalization, last_place NULLIF/TRIM
normalization (no row drop), identity COALESCE chains, dim joins.
Left to catalog/consumers (DD10): **C2 opening measures** — `opening_kills` = count over
this fact by killer; `opening_attempts` = killer∪victim **union** count (HLTV-style; a
player appears in attempts if they were EITHER side of the round's opening duel); NO
damage-purity guard (that was discussed and rejected — the guard, if ever wanted, is an
optional future named measure, ledger C2). `opening_success_rate` = kills÷attempts
(NULLIF-guarded, identical-population N2). `opening_duel_win_share` (C2 V3, team won the
duel) and `opening_success_rate_match_summary` (C2 V1 legacy) are separate named catalog
measures. Identity filter policies (C8), leaderboard gates (C9 having_floor), filter
scopes (C10).

## 8. Absorbed spine logic

From `gold_opening_duels.py`: rejected_maps (:33-35) + base_rounds (:36-47) →
`int_round_base` (absorbed; rejected-maps anti-join inherited by every mart); kills_clean
(:48-68) → `int_kills_clean` base hygiene **minus** the `C4` exclusion, which stays
mart-side here (:66) per plan §4 "per-mart exclusions stay in marts"; opening_kills RN
tie-break (:69-79) preserved verbatim; side CASEs (:125-129, :140-144) preserved verbatim;
last_place NULLIF/TRIM normalization (:55, :58) preserved as a PROJECTION ONLY;
player_identity CTE (:80-99) → `int_player_round_identity` (single scoped read; the mart
no longer scans player_states); dim_players/dim_team joins (:100-109, :162-175) preserved
as 1:1 LEFT joins on ids.
**CHANGE vs old gold (documented, not silent):** the final row filter
`WHERE ok.killer_last_place_name IS NOT NULL AND ok.victim_last_place_name IS NOT NULL`
(gold_opening_duels.py:176-177) is **REMOVED** — DD3 policy-neutral: rows with blank
callouts are real opening duels and belong in the fact; callout-gated analyses are a
catalog filter scope. Consequence: v2 population ⊇ old population; the delta (rows where
either side's last_place was blank) is quantified at the first full build and classified
under the M4.3 population-delta protocol vs frozen old gold. The old yml `not_null` tests
on the two last_place columns are correspondingly dropped (§6).
Dropped-with-reason: none besides the filter above; all 47 old yml columns carried.
