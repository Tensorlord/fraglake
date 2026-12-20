# Spec card: fact_trade

- Target: `gold_v2.fact_trade` → `warehouse/gold_v2/fact_trade`, tag `gold_v2`,
  build layer **L1**. Python terminal model, ref-only (v2 ints + dims); silver only inside ints.
- Plan refs: absorption-map row `fact_trade` (silver: round_events, kill_events,
  player_states, dq_rejected_maps + dims; "5s pair self-join (DD11), composite key,
  identity enrichment", effort moderate); DD2, DD3, DD11, DD13, DD16, DD17.
- Ledger refs: DD11/C4 (trade = (death, avenging-kill) PAIR ≤5s; window_seconds=5 declared
  catalog constant, revenge >5s is not a trade; event mean canonical for time-to-trade;
  kill→ALL in-window deaths, death→earliest avenging kill), C7 (trade-kill share: two named
  measures, team + player populations), C8 (event/player measures default identity_policy =
  synthetic_fallback).
- Absorbs: `gold/models/marts/gold/gold_trades.py` (251 ln) whole; its inline CTEs
  (rejected_maps, base_rounds, kills_clean, player_identity) superseded by the int set
  (see §8). Old schema contract: `schema_event_objective.yml:167-386`. Trade-window semantics
  ("Trade Window 5s + Bridge") preserved.

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, event-state routing, DuckDB
dialect, shared 11-col match-context block with `match_datetime` plain TIMESTAMP,
**fact_trade NULL-round_time MNAR caveat** — restated in §4/§6/§7 below).

## 1. Grain

One row per **(trade_event_key, death_event_key) pair** — the composite key is MANDATORY
(DD11); the grain is the PAIR, not the trade kill.
- `trade_event_key = 'trade:' || k2.kill_event_key` (the avenging kill) — intentionally
  **NOT unique**: one avenging kill can form N pairs (kill→ALL in-window deaths).
- `death_event_key = 'death:' || k1.kill_event_key` (the traded death) — **unique** post
  dedup (death→earliest avenging kill, `death_dedup_rank = 1`, gold_trades.py:128-131).
- Consumers count `traded_deaths = count(distinct death_event_key)` and
  `trade_kills = count(distinct trade_event_key)` — both **NON-ADDITIVE distinct-count
  measures** (marked; the catalog lint non-additive distinct-count class explicitly allows
  them). Never raw `count(*)`.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context) · `int_run_scope` ·
`int_kills_clean` (hygiene-filtered; **no mart-local weapon exclusion** — old trades did
NOT exclude weapon='C4', contrast fact_opening_duel; preserved, gold_trades.py:61-64) ·
`int_player_round_identity` (the single scoped player_states read — REPLACES the old
per-model `player_identity` CTE, gold_trades.py:134-153) · `int_team_round_state` (buy type of the trade killer's and the original killer's team, via `gold_pipeline/buy_type.py`) · `dim_players`, `dim_team`
(platform_pg ATTACH, reused dims).
Silver tables covered per absorption map: round_events, kill_events, player_states,
dq_rejected_maps — all reached through the ints above; no mart-local scoped int needed.

## 3. Join graph & fan-out proof

Driving set: `int_kills_clean` self-join (k2 avenging kill ⋈ k1 death) with the verbatim
old join predicate (gold_trades.py:96-104):
same round keys (`k2.match_id = k1.match_id AND k2.map_partition = k1.map_partition AND
k2.round_num = k1.round_num`) · `k1.killer_steam_id = k2.victim_steam_id` (the avenged
player is the original killer) · `k1.victim_team = k2.killer_team` (same-team avenger) ·
`k2.tick > k1.tick` · both `round_time_from_freeze_end IS NOT NULL` ·
`0.0 <= (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) <= 5.0`.
This is a deliberate **event-level M:N inside one round** resolved to the pair grain — NOT
a join-graph fan-out: each output row IS one (k2, k1) candidate pair. Fan-out control:
`ROW_NUMBER() OVER (PARTITION BY match_id, map_partition, round_num, death_event_key
ORDER BY trade_kill_tick ASC, trade_event_key ASC)` keep `death_dedup_rank = 1`
(gold_trades.py:128-131, :237) collapses the death side to its earliest avenging kill →
`death_event_key` unique; the trade-kill side stays 1:N by design (one kill, N avenged
deaths). It also dedupes ~0.05% duplicate silver kill_events rows.
- `int_round_base` on round keys — **1:1** (INNER; unique per round, rejected maps removed).
- `int_player_round_identity` three times (traded player / original killer / trade killer)
  on (round keys + steam_id) — 1:1 LEFT (GROUP BY'd int; absent → NULL identity block,
  row kept per DD3).
- `dim_players` three times on `*_hltv_id = hltv_player_id` — 1:1 LEFT.
- `dim_team` three times on `*_team_hltv_id = hltv_team_id` — 1:1 LEFT (join-on-id only).

No other joins; the self-join pair explosion is bounded by the 5s window and collapsed on
the death side by the dedup rank.

## 4. Column list

Types per old `schema_event_objective.yml:185-239` contract; `match_datetime` standardized
to plain `TIMESTAMP` (cross-cutting). Additivity class given for every measure.
**MNAR note (binds the whole pairing population):** kills missing
`round_time_from_freeze_end` are excluded from pairing ENTIRELY (both NOT-NULL join
clauses), and the missingness is NOT random — it is concentrated in early event coverage,
so the trade population is biased away from early-coverage rounds. Monitor-only (§6);
catalog caveats must restate this.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`match_date DATE` (partition key) · `trade_event_key VARCHAR` (NOT unique — see §1) ·
`death_event_key VARCHAR` (**unique** post-dedup; composite uniqueness asserted at the
(trade_event_key, death_event_key) pair).

**Match context (11 cols, from int_round_base — see _crosscutting.md):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Death-side timing (non-additive event attributes; NOT NULL by the join predicate —
subject to the MNAR caveat above):** `death_tick BIGINT` ·
`death_round_time_from_freeze_end DOUBLE`.

**Traded player block (the teammate who died):** `traded_player_steam_id BIGINT` ·
`traded_player_name VARCHAR` (raw diagnostic, DD17) · `traded_player_team_id INTEGER` ·
`traded_player_side VARCHAR` — CASE-normalized ('CT','T','UNKNOWN'), gold_trades.py:175-179 ·
`traded_player_clan_name VARCHAR` (raw diagnostic) · `traded_player_hltv_id INTEGER` (raw
from kill-event chain; NULL kept, DD3; FK dim_players) ·
`traded_player_canonical_name VARCHAR` — **DD17:** COALESCE(dim_players.canonical_nickname,
int_player_round_identity.player_canonical_name, NULL) ·
`traded_player_identity_status VARCHAR` (see §5) · `traded_player_team_hltv_id INTEGER`
(FK dim_team) · `traded_player_team_canonical_name VARCHAR` (dim_team lookup).

**Original killer block (the player who got traded):** same 10-column shape —
`original_killer_steam_id BIGINT`, `original_killer_name VARCHAR` (raw diagnostic),
`original_killer_team_id INTEGER`, `original_killer_side VARCHAR` ('CT','T','UNKNOWN'),
`original_killer_clan_name VARCHAR` (raw diagnostic), `original_killer_hltv_id INTEGER`,
`original_killer_canonical_name VARCHAR` (same DD17 COALESCE),
`original_killer_identity_status VARCHAR`, `original_killer_team_hltv_id INTEGER`,
`original_killer_team_canonical_name VARCHAR`.

**Trade-kill-side attributes:** `trade_kill_tick BIGINT` ·
`trade_kill_round_time_from_freeze_end DOUBLE` (both non-additive event attributes;
NOT NULL by the join predicate, same MNAR caveat).

**Trade killer block:** same 10-column shape — `trade_killer_steam_id BIGINT`,
`trade_killer_name VARCHAR` (raw diagnostic), `trade_killer_team_id INTEGER`,
`trade_killer_side VARCHAR` ('CT','T','UNKNOWN'), `trade_killer_clan_name VARCHAR` (raw
diagnostic), `trade_killer_hltv_id INTEGER`, `trade_killer_canonical_name VARCHAR` (same
DD17 COALESCE), `trade_killer_identity_status VARCHAR`, `trade_killer_team_hltv_id INTEGER`,
`trade_killer_team_canonical_name VARCHAR`.

**Buy type (multi-role, named by role):** `trade_killer_own_buy_type VARCHAR` (team of `trade_killer_team_id`; the traded player is on the same team) · `original_killer_own_buy_type VARCHAR` (team of `original_killer_team_id`, the opposing side): C3 equipment-state axis B, same value as `fact_team_round.own_buy_type` of that team; accepted_values `['eco','force','full','unknown']`, never NULL. LEFT JOIN on the full team-round key `(match_id, map_partition, round_num, team_id)` where `team_id` is the side id (2 = T, 3 = CT) of the team whose buy type is wanted: 1:1 (the right side is unique on that key), never a round-only join (two team rows per round would double the rows). A side id outside {2, 3} or a missing team-round row gives `'unknown'`.

**Weapon/attributes (non-additive):** `trade_weapon VARCHAR` · `trade_is_headshot BOOLEAN`.

**Trade-lag measures:**
- `time_to_trade_seconds DOUBLE` — per-pair lag
  (`trade_kill_round_time_from_freeze_end - death_round_time_from_freeze_end`, ∈ [0.0, 5.0]
  by the join predicate). **Non-additive at the pair grain** (explicit definition: seconds
  between the death and its earliest avenging kill). C4: the **event mean** over this
  column (NULL-time pairs excluded by construction) is the canonical catalog metric
  `avg_time_to_trade_event_mean`; the round-grain weighted variant is legacy. Sum+count at
  any aggregation are catalog-computed from this atom (DD2).
- `trade_speed_bucket VARCHAR` — build-time FIXED bucket rule (C4: fixed at build, not a
  consumer parameter): `time_to_trade_seconds <= 1.5 → 'instant'`,
  `<= 3.0 → 'fast'`, else `'late'` (gold_trades.py:118-122 verbatim). Non-additive class
  label; accepted_values enforced (§6).

## 5. Identity status columns

- `traded_player_identity_status` / `original_killer_identity_status` /
  `trade_killer_identity_status`: silver-resolver status passthrough (MAX per round) from
  `int_player_round_identity` — the single scoped player_states read; the old per-model
  `player_identity` CTE (gold_trades.py:134-153) does NOT carry over.
- Policy-neutral (DD3): pairs with unmapped actors are KEPT; `*_hltv_id` may be NULL.
  C8 default identity_policy for measures over this fact: `synthetic_fallback`
  (catalog-declared, not a mart filter).
- Canonical-name dominance (DD17): `*_canonical_name` / `*_team_canonical_name` are the
  only display names; `*_name` / `*_clan_name` diagnostic-only.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage` (windowed gold-side predicate via `gold_scope_predicate_optional`).
- `accepted_values` on `trade_killer_own_buy_type` / `original_killer_own_buy_type` ['eco','force','full','unknown'] and a windowed `no_rows_where` that none is NULL (axis B is never NULL).
- Column-level: `not_null` on `match_id`, `map_partition`, `round_num`, `match_date`,
  `trade_event_key`, `death_event_key`, `death_tick`, `death_round_time_from_freeze_end`,
  `trade_kill_tick`, `trade_kill_round_time_from_freeze_end`, `time_to_trade_seconds`;
  composite `unique` on (`trade_event_key`, `death_event_key`) and column-level `unique`
  on `death_event_key` (v2 rebuilds wholesale per partition — the old yml's pre-dedup
  ~0.05% duplicate carve-out, schema_event_objective.yml:245-253, is retired); `NOT unique`
  is NOT asserted on trade_event_key (1:N is legal). `accepted_values` on
  `traded_player_side` / `original_killer_side` / `trade_killer_side` ['CT','T','UNKNOWN']
  and on `trade_speed_bucket` ['instant','fast','late'].
- `identity_canonical_coverage` on `traded_player_hltv_id`, `original_killer_hltv_id`,
  `trade_killer_hltv_id` (dim_ref dim_players, dim_key hltv_player_id) and on
  `traded_player_team_hltv_id`, `original_killer_team_hltv_id`,
  `trade_killer_team_hltv_id`, `team1_hltv_id`, `team2_hltv_id` (dim_ref dim_team,
  dim_key hltv_team_id) — **rates-only thresholds, re-derived from the first full-history
  v2 build** (legacy references: actor ids θ_nonnull 92.7 / θ_dangling 5.09; match-level
  95.0/5.0 — NOT copied as gates until re-measured).
- Range/consistency (windowed): `time_to_trade_seconds BETWEEN 0.0 AND 5.0`;
  `trade_kill_tick > death_tick`; `trade_speed_bucket` consistent with
  `time_to_trade_seconds` thresholds; `traded_player_team_id = trade_killer_team_id`
  (same-team avenger predicate, via side labels where team ids are NULL).
- **MNAR monitor (no hard fail):** NULL rate of `round_time_from_freeze_end` in
  int_kills_clean per window (the excluded-from-pairing population share) — tracked as a
  rates-only windowed report; a spike vs the trailing baseline is a coverage regression
  signal, not a DQ failure. Stated per the cross-cutting caveat.
- All tests window-scoped; no source-level tests.

## 7. Build-time-only logic

Computed at build: pair self-join (verbatim predicate, §3), death-side dedup
(`death_dedup_rank = 1`, earliest avenging kill per death, tie-break trade_event_key),
composite key derivation ('trade:'/'death:' prefixes over kill_event_key), side CASE
normalization, `time_to_trade_seconds` subtraction, `trade_speed_bucket` bucketing (rule
FIXED at build per C4), identity COALESCE chains, dim joins. **MNAR restated:** the
NOT-NULL round_time join clauses are build-time population logic — kills lacking
freeze-relative timing never enter the trade population and that missingness is coverage-
correlated, so window-over-window trade-rate comparisons must treat early-coverage windows
as a distinct regime.
Left to catalog/consumers (DD10): `traded_deaths` / `trade_kills` (non-additive
distinct-counts, §1), `avg_time_to_trade_event_mean` (C4 canonical; weighted variant =
legacy named measure), bucket distributions, C7 trade-kill shares (`trade_kill_share_team`
= sum(trade_kills)÷sum(kills) team stint-grain population; `trade_kill_share_player` =
role-contract 7-key population — populations differ by design, both named), the retired
team-side 15s window (DD11/C4 fix canonical at 5s — the old gold_team_round_stats 15s
variant does NOT carry over), identity filter policies (C8), leaderboard gates (C9),
filter scopes (C10), got_traded player-round flag (lives in fact_player_round, not here).

## 8. Absorbed spine logic

From `gold_trades.py`: rejected_maps (:33-35) + base_rounds (:36-47) → `int_round_base`;
kills_clean (:48-64) → `int_kills_clean` verbatim (base hygiene only — **no C4 exclusion**,
preserved contrast with fact_opening_duel); trade_candidates self-join + window predicate
(:65-105) preserved verbatim, keys re-prefixed over int_kills_clean.kill_event_key;
trade_pairs + death_dedup_rank (:106-133) preserved verbatim (comment semantics:
dedupes duplicate silver kill rows, does NOT enforce trade_event_key uniqueness);
player_identity CTE (:134-153) → `int_player_round_identity` (single scoped read); side
CASEs (:175-179, :187-191, :200-204) preserved verbatim; bucket CASE (:118-122) preserved
verbatim, now declared FIXED at build (C4); dim joins (:154-163, :216-236) preserved as
1:1 LEFT joins on ids; final `death_dedup_rank = 1` filter (:237) preserved.
Dropped-with-reason: the old yml carve-out documenting pre-dedup duplicate death_event_key
rows (schema_event_objective.yml:245-253) — v2 rebuilds partitions wholesale from silver,
so the dedup applies uniformly and column-level `unique` on death_event_key is restored.
Legacy window asymmetry resolved per cross-cutting note: old gold used 5s player-side
(`got_traded`) vs 15s team-side; the canonical window is **5s, declared catalog constant**;
the 15s variant is retired (no v2 home). All 55 old yml columns carried.
