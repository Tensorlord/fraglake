# Spec card: fact_match_player

- Target: `gold_v2.fact_match_player` → `warehouse/gold_v2/fact_match_player`, tag `gold_v2`,
  build layer **L3**. Python terminal model, ref-only (v2 facts + dims).
- Plan refs: absorption-map row "fact_match_player" ("v2 refs: fact_player_round
  (+fact_team_round) · per-map SUM rollup, atoms only (no rates, DD2)", effort light);
  DD2, DD3, DD4, DD13, DD17.
- Ledger refs: C5 (kdr = aggregate sum÷sum PLUS the kdr_per_map_* dispersion family —
  ONE source: this fact's rows; see §4 for the single sanctioned DD2 exception),
  C8 (player/event measures default identity_policy = synthetic_fallback),
  N1 (maps_played concat key is a catalog convention over this fact's keys),
  N2 (NULLIF-guarded ratios, catalog-side), N5 (rating_proxy catalog-side from these atoms).
- Absorbs: `gold/models/marts/gold/gold_match_player_summary.py` (196 ln; schema contract
  `schema_match_summary.yml:4-163`) — per-map SUM rollup over round facts + dim joins.
  The old model's separate `gold_utility_impact` read disappears: v2 `fact_player_round`
  already carries the utility merge (see its card), so this mart has ONE round-grain source.

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, DuckDB dialect, shared 11-col match-context block with
`match_datetime` plain TIMESTAMP, windowed DQ conventions).

## 1. Grain

One row per **player per map**: `(match_id, map_partition, player_steam_id)`.
The roster is the distinct `(match_id, map_partition, player_steam_id)` set of
`fact_player_round` (which already dropped ghost rows and rejected maps upstream).
`match_date` is the partition/replace key.

## 2. Sources

v2 refs ONLY: `fact_player_round` (all atoms + identity attributes + match context) ·
`fact_team_round` (round_won per (round, team_id) for the rounds_won rollup) ·
`dim_players`, `dim_team`, `dim_team_rank_asof` (platform_pg ATTACH, reused dims — DD4 bake).
No silver, no mart-local scoped ints.

## 3. Join graph & fan-out proof

Driving set: `fact_player_round` GROUP BY `(match_id, map_partition, player_steam_id)` —
aggregation collapse, cannot fan out by construction.
- `fact_team_round` round_won: LEFT JOIN at ROUND grain inside the rollup CTE on
  `(match_id, map_partition, round_num)` + `team_id = player_team_id`
  (fact_team_round unique per (round, team_id)) → N:1 per player-round, no fan-out;
  `SUM(COALESCE(round_won, 0))` (absorbs gold_match_player_summary.py:57-65,100,119-121 —
  missing team-round rows count as 0, legacy semantics kept).
- `dim_players` on `player_hltv_id = hltv_player_id` — 1:1 (dim unique per id).
- `dim_team` on `player_team_hltv_id = hltv_team_id` — 1:1 (join-on-id only, never
  name-matching).
- `dim_team_rank_asof` as-of: `player_team_hltv_id = hltv_team_id AND valid_from <=
  match_date AND match_date < valid_to` — 1:1 (open-interval bridge).

No M:N anywhere; the only N-side (team rounds) is joined at round grain before the GROUP BY
collapse.

## 4. Column list

Types per old `schema_match_summary.yml:15-70` where carried. Additivity class given for
every measure. **DD2 DROPS (catalog computes, N2-guarded): `adr`, `kast_rate`,
`opening_duel_success_rate`, `multikill_round_rate`.**

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `player_steam_id BIGINT` ·
`match_date DATE` (partition key).

**Match context (11 cols, MAX per column over the map's rounds — values are match-grain
constants):** `match_key BIGINT, match_datetime TIMESTAMP, map_name VARCHAR, event_key
BIGINT, event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR,
team2_name VARCHAR, team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity attributes (MAX over the map's rounds unless noted):**
- `player_hltv_id INTEGER` — FK to dim_players.
- `player_canonical_name VARCHAR` — COALESCE(dim_players.canonical_nickname,
  fact_player_round canonical rollup, NULL). **Canonical-name dominance (DD17).**
- `player_team_hltv_id INTEGER` — FK to dim_team.
- `team_canonical_name VARCHAR` — dim_team lookup on player_team_hltv_id.
- `player_identity_status VARCHAR` — silver-resolver status rollup (see §5).
- `player_name VARCHAR` / `player_raw_name VARCHAR` — raw per-round names,
  **diagnostic-only** (DD17).
- `player_team_id INTEGER` — side-slot id (2=T, 3=CT), MAX; per-map a player has one
  observed slot in practice, but this is NOT part of the uniqueness contract.
- `player_clan_name VARCHAR` — raw diagnostic. NOTE: the old duplicate twin `clan_name`
  (deprecated in old yml, `schema_match_summary.yml:84-85`) is **dropped** — documented
  drop, not silent.
- `team_tier VARCHAR` — DD4 graduated band, baked: COALESCE(dim_team_rank_asof.rank_tier,
  'unranked') via as-of join on `player_team_hltv_id` + `match_date`. ('unranked'
  conflates no-snapshot/no-identity — N10 documented.)
- `team_world_rank INTEGER` — DD4 non-additive attribute, dim_team_rank_asof.world_rank.

**Measures (all BIGINT, additive, SUM of fact_player_round atoms):** `rounds_played`
(COUNT of round rows) · `rounds_won` (SUM over the fact_team_round LEFT JOIN above) ·
`kills` · `deaths` · `assists` · `damage_dealt` · `damage_taken` · `team_damage_dealt` ·
`team_damage_taken` · `flashes_thrown` · `enemy_flashes` · `grenade_damage` ·
`flash_assists` · `grenades_thrown` · `total_utility_actions` · `opening_kills` ·
`opening_deaths` · `opening_duel_attempts` (= opening_kills + opening_deaths — additive
atom, kept per C2 attempts-union convention) · `kast_rounds` · `survived_rounds` ·
`got_traded_rounds` · `rounds_2k` / `rounds_3k` / `rounds_4k` / `rounds_5k`
(SUM(CASE WHEN multikill_class = 'Nk' THEN 1 ELSE 0 END), N3 split preserved).

**DOUBLE additive sums:** `enemy_flash_duration_seconds` ·
`enemy_flash_duration_raw_seconds_sum` (SUM of the raw-duration atom; NEW at this grain —
the old summary never carried it; count = `enemy_flashes`, same population, catalog
divides per DD2 sum+count convention).

**The one sanctioned DD2 exception (C5, binding):**
- `kdr_ratio DOUBLE` — **non-additive** per-map ratio =
  `CAST(kills AS DOUBLE) / CAST(deaths AS DOUBLE)`, **NULL when deaths = 0**. The old
  deaths=0 → kdr = kills special-case (gold_match_player_summary.py:161-165) is
  **REMOVED** (policy-neutral DD3; how to treat deathless maps is a catalog policy).
  This column exists only to feed the `kdr_per_map_*` dispersion family
  (avg/stddev_samp/CV/quantiles over per-map rows, player-consistency.md:88-94); the
  aggregate `kdr` = sum(kills)/NULLIF(sum(deaths)) is catalog-side from the atoms.

## 5. Identity status columns

- `player_identity_status`: silver-resolver status passthrough (MAX over the map's rounds;
  enum owned by dim_player_identity per DD19).
- Policy-neutral (DD3): unmapped rows KEPT, `player_hltv_id` may be NULL. C8 default for
  measures over this fact: `synthetic_fallback` — declared in the catalog, not in the mart.
- Canonical-name dominance (DD17): `player_canonical_name` / `team_canonical_name` are the
  only display names; `player_name` / `player_raw_name` / `player_clan_name`
  diagnostic-only. No `max_by(name)` anywhere.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage_windowed` (windowed gold-side predicate) — inheritance note: both source
  facts are v2 and already anti-joined in `int_round_base`; the test still runs mart-side
  as the standing guard.
- Column-level: `not_null` on the 4 keys (incl. `match_date`); `accepted_values` on `team_tier`
  ['top10','top20','top30','top50','ranked_other','unranked'].
- `identity_canonical_coverage` on `player_hltv_id` (dim_ref dim_players, dim_key
  hltv_player_id), on `player_team_hltv_id` (dim_ref dim_team, dim_key hltv_team_id), and
  on `team1_hltv_id` / `team2_hltv_id` (match-metadata context ids, dim_team) — rates-only
  thresholds; floors re-derived from the first full-history v2 build (legacy references
  92.7/5.09 player, 85.5/5.0 player-team, 95.0/5.0 match-metadata — NOT copied as gates
  until re-measured).
- Consistency (windowed): `opening_duel_attempts = opening_kills + opening_deaths`;
  `rounds_2k + rounds_3k + rounds_4k + rounds_5k <= rounds_played`;
  `kast_rounds <= rounds_played`; `rounds_won <= rounds_played`.
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: per-map SUM/COUNT rollup, rounds_won LEFT JOIN semantics, identity
MAX-rollups + dim COALESCE chains, DD4 tier/rank as-of bake, the kdr_ratio exception column.
Left to catalog/consumers (DD10): every rate/ratio (adr, kast_rate, kdr aggregate,
opening_duel_success_rate, multikill_round_rate — all NULLIF-guarded sum÷sum, N2), the
kdr_per_map_* dispersion family (C5), rating_proxy (N5), maps_played concat key (N1),
identity filter policies (C8), leaderboard gates (C9), filter scopes (C10), rolling
windows (C11).

## 8. Absorbed spine logic

From `gold_match_player_summary.py`: rejected-maps anti-join (:34-36,51-54) → inherited
from v2 source facts (int_round_base owns the anti-join now); round-grain SELECT +
window predicate (:37-56) → fact_player_round windowed ref; team_round_outcomes LEFT
JOIN (:57-65,119-121) → fact_team_round ref, same 0-default semantics; per-map GROUP BY
rollup with MAX identity/context + SUM atoms (:80-123); dim_team canonical join
(:124-129,181-182); `utility_by_player` (:66-79,145-147) → **absorbed into
fact_player_round's utility merge** — this mart sums `flash_assists` / `grenades_thrown` /
`total_utility_actions` from fact_player_round directly, the second source is gone.
DD2 drops: `adr` (:151-155), `kast_rate` (:156-160), `opening_duel_success_rate`
(:167-171), `multikill_round_rate` (:172-176) — all catalog.
Definitional change (documented, not silent): `kdr_ratio` loses the deaths=0 → kills
special-case (:161-165) → NULL when deaths=0 (C5/DD3).
New at this grain: `enemy_flash_duration_raw_seconds_sum`, `team_tier`,
`team_world_rank` (DD4 — old gold baked tier only in Evidence views).
Dropped-with-reason: `clan_name` duplicate twin (deprecated, old yml:84-85);
any `max_by` name-picking (DD17).
