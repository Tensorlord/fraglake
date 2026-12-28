# Spec card: fact_economy_round

- Target: `gold_v2.fact_economy_round` → `warehouse/gold_v2/fact_economy_round`, tag
  `gold_v2`, build layer **L1**. Python terminal model, ref-only (v2 ints + dims); silver
  only inside ints.
- Plan refs: absorption-map row 3 ("freeze start/end selection w/ fallbacks, purchases
  agg, money buy_type CASE (incl. MNAR NULL branches), tick-mode identity", effort heavy)
  (plan-text label "money" — corrected to equipment-value-derived per §8(c));
  DD2, DD3, DD16, DD17.
- Ledger refs: C3 (`buy_type` here is an EQUIPMENT-value-derived axis — the absorbed CASE
  keys on freeze-boundary equipment values, never on money; ledger C3's "money-derived"
  label does not match the formula — see the G2 provenance note in §8(c). NULL = model
  silent, NOT
  'unknown'; the sibling C3 axis `own_buy_type` (start_equipment_value, 'unknown' bucket)
  lives on fact_team_round; lint bans
  an unlabeled "buy_type"; provenance+coverage in catalog), C8 (team/role measures default
  identity_policy = strict_hltv), N7 (bucket rule per C3 resolution).
- Absorbs: `gold/models/marts/gold/gold_economy_round.py` (532 ln) + its 6 sibling SQLs
  (now ints / mart-local scoped ints, see `int_intermediates.md`).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, event-state routing, DuckDB
dialect — `arg_max`/`arg_min` not `max_by`/`min_by`). Windowed write:
`require_window_dates()` → `write_gold_delta(replace_predicate = "match_date >= DATE
'<start>' AND match_date <= DATE '<end>'")` — see exemplar card / `_crosscutting.md`
write mechanics.

## 1. Grain

One row per **team per round**: `(match_id, map_partition, round_num, team_id)` — 2 rows
per round. The team-round roster is `int_team_round_state` (teams present in
team_event_states or team_states for an in-scope round — old gold's team_round_keys +
unavailable_team_rounds UNION semantics). `match_date` is the partition/replace key.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context + freeze markers —
`freeze_start_tick` comes from here) · `int_run_scope` · `int_team_round_state`
(boundary states: freeze-start AND freeze-end money/equipment + provenance labels +
identity candidates; the freeze start/end selection with fallbacks of
gold_economy_round.py:84-370 is absorbed here — card refs it, doesn't re-spec it) ·
`int_round_capture_status` (consumed via int_team_round_state) · `dim_team` (platform_pg
ATTACH, reused dim).
Mart-local scoped ints (silver direct, first-CTE `gold_scope_predicate`, ref
int_run_scope): `int_economy_round_team_states_scoped.sql` ← silver.team_states — **per-tick rows**,
required for tick-mode identity voting (per-tick team_hltv_id counts + first tick); this
is exactly why int_team_round_state does NOT pre-aggregate the hltv votes
(int_intermediates §5).
Silver tables covered per absorption map: round_events,
team_event_states, team_states, freeze_events, event_state_availability — all reached
through the ints above.

## 3. Join graph & fan-out proof

Driving set: `int_team_round_state` (unique per grain key, ROW_NUMBER-deduped per the int
card) INNER JOIN `int_round_base` on round keys — **1:1** per round (int_round_base unique
per round; rejected maps already removed). Then LEFT JOINs onto the team-round:
- No economy-event join: purchase/buy events are not present in silver. Spend uses the
  exact freeze boundary money already selected from `int_team_round_state`.
- tick-mode identity: mart-local `int_economy_round_team_states_scoped` grouped per
  (round, team_id, team_hltv_id) with tick counts + MIN(tick), then `ROW_NUMBER() OVER
  (PARTITION BY round+team_id ORDER BY tick_count DESC, first_tick ASC, team_hltv_id ASC)`
  rn=1 → 1:1 (gold_economy_round.py:381-431 verbatim policy; NULL team_hltv_id rows do
  not vote).
- `dim_team` on `team_hltv_id = hltv_team_id` — 1:1 (dim unique per id; old
  dim_team_ref comment confirms the LEFT JOIN cannot multiply rows,
  gold_economy_round.py:432-437).
- Boundary-state columns are derived from the driving int_team_round_state row **by
  mart-side selection**: the int carries three labeled candidate sets per boundary
  (`{b}_exact_*`, `{b}_sampled_round_start_*`, `{b}_sampled_freeze_*` — int_intermediates
  §4); this mart applies the ECONOMY selection rule from that card's per-mart table
  (exact incl. round_start_fallback → captured-no-exact: 'team_event_states.missing' label
  with NULL values → unavailable: sampled_freeze). No join at all; the old model's
  freeze_start_state ⋈ freeze_end_state LEFT JOIN (:474-479) is internalized by the int.

No M:N anywhere; every N-side is collapsed by aggregation before joining.

## 4. Column list

Types per old `schema_round_grain.yml:327-367` contract where carried. Additivity class
given for every measure. 39 columns.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`team_id INTEGER` · `match_date DATE` (partition key).

**Match context (11 cols, from int_round_base — `_crosscutting.md` shared block):**
`match_key BIGINT, match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT,
event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR,
team2_name VARCHAR, team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity & side attributes:**
- `team VARCHAR` — side label ('CT'/'T'; raw parser team field from the selected boundary
  state — kept under its old name; consumers joining fact_team_round use `team_side`
  there).
- `team_clan_name VARCHAR` — raw per-round clan/team name from the selected team-state
  snapshot, **diagnostic-only** (DD17). RENAMED from old `clan_name` for cross-mart
  consistency with fact_team_round (which dropped its duplicate twin) — documented
  rename, not silent.
- `team_hltv_id INTEGER` — tick-mode winner id (see §5). Dimension FK to dim_team.
- `team_canonical_name VARCHAR` — COALESCE(dim_team.canonical_team_name, tick-mode
  winner's silver team_canonical_name, NULL) (gold_economy_round.py:447). Join-on-id only,
  never name-matching. **Canonical-name dominance (DD17).**
- `team_identity_status VARCHAR` — see §5.

**Boundary-state provenance (from int_team_round_state; all non-additive):**
`event_state_capture_status VARCHAR` · `start_state_source VARCHAR` ·
`start_state_event_id VARCHAR` · `start_state_tick BIGINT` · `start_state_tick_delta
BIGINT` · `end_state_source VARCHAR` · `end_state_event_id VARCHAR` · `end_state_tick
BIGINT` · `end_state_tick_delta BIGINT`.
Source enums (int_intermediates §4): start ∈ {'team_event_states.freeze_time_start',
'team_event_states.round_start_fallback', 'team_event_states.missing',
'team_states.sampled_freeze_start'}; end ∈ {'team_event_states.freeze_time_end',
'team_event_states.round_start_fallback', 'team_event_states.missing',
'team_states.sampled_freeze_end'}. 'team_event_states.missing' = capture available but no
exact row — distinct from 'unavailable' routing.

**Freeze markers & sampled ticks (non-additive):**
- `freeze_start_tick BIGINT` — real freeze-start boundary tick from int_round_base
  (freeze_events marker, COALESCE(marker, start_tick) fallback).
- `approximated_freeze_start_team_state_tick BIGINT` — the chosen freeze-start state tick
  (= start_state_tick; separate column per the old contract,
  gold_economy_round.py:455-456 — documented duplication, kept for contract parity).
- `approximated_freeze_end_team_state_tick BIGINT` — the chosen freeze-end state tick
  (= end_state_tick; same note).

**Boundary money/equipment (from int_team_round_state; INTEGER, non-additive
snapshots):** `freeze_start_money` · `freeze_start_equipment_value` · `freeze_end_money` ·
`freeze_end_equipment_value` — observed AT each labeled boundary, source-labeled by the
provenance columns above.

**Measure:** `freeze_spend BIGINT` — `freeze_start_money - freeze_end_money` from exact
team event-state boundaries; NULL if either boundary or money value is missing. A freeze
start lies at or before the freeze end: the end-of-match `freeze_time_start`
silver writes at the `round_end` tick of a map's last round is no boundary, so a last round
without start rows of its own reads a missing start (NULL spend and NULL `buy_type`).
The spend is also NULL when the alive players at the two exact boundary rows
(`int_team_round_state.fs_exact_alive_players` / `fe_exact_alive_players`) are missing or
differ, in either direction (team money is the sum over the players in the row, so a player
missing at one boundary moves it by his whole money: 1,442 rounds with fewer at the start,
135 of them negative, 7 with fewer at the end), and when the start money is below the end
money (in the buy phase money only comes back as a refund of a purchase made after its
start, so a negative difference proves the start was recorded after purchases: round 1 of
2397937/3 and 2394683/3, whose recording begins inside the buy phase). On round 1
the spend is NULL as well when `freeze_start_money` is below 800 (the CS2 start money) times
`fs_exact_alive_players`: every player starts round 1 with 800 and nobody buys before the
freeze starts, so such a start was recorded after purchases and the difference misses them
(677 round-1 team rows on 372 maps in silver of 2026-12-03). No mart column
changes; `buy_type` does not read the counts. Team spend is authoritative. In the measured sample, player spend sums equal team spend in
772/796 (96.98%) complete team-rounds; 24 differ and 6 lack five complete player
boundaries. Some teams have a source-unknown constant balance offset.

**Buy-type axis (non-additive per-row class):**
- `buy_type VARCHAR` — the **equipment-value-derived axis (C3; see the G2 provenance note
  in §8(c))**: CASE on
  `COALESCE(freeze_end_equipment_value, freeze_start_equipment_value)` with the TWO
  explicit NULL/MNAR branches preserved exactly (gold_economy_round.py:461-473):
  (1) `event_state_capture_status <> 'unavailable'` AND (start_state_source =
  'team_event_states.missing' OR end_state_source = 'team_event_states.missing') →
  **NULL** (capture exists but a boundary state is missing — model silent);
  (2) the COALESCE'd equipment value IS NULL → **NULL**;
  then `< 10000 → 'eco'`, `< 20000 → 'force'`, else `'full'`.
  **NULL stays NULL — never 'unknown'** ('unknown' is the other axis's bucket, C3).
  accepted_values ['eco','force','full'], nullable. Ledger correction carries: live NULL
  rate re-measured **0.11%** (the ~8% figure was stale); catalog carries
  provenance+coverage metadata for this dimension.

**Opponent buy type and round outcome (D-4):**
- `opponent_buy_type VARCHAR` — the axis-A `buy_type` of the OTHER side's row of the same round (self-join of the model's own result on `(match_id, map_partition, round_num)` and `team_id = 5 - team_id`; at most two rows per round, so no fan-out). Catalog label `opponent_buy_type_economy`. **NULL stays NULL**: NULL when the opponent's `buy_type` is NULL or the opponent row is missing (a single-team round); never 'unknown', never coalesced. accepted_values ['eco','force','full'], nullable.
- `round_won INTEGER` — 1 when `int_round_base.winner_team_id` equals this row's `team_id`, 0 when it differs, **NULL when the winner is unknown (DD22, same derivation as `fact_player_round.round_won`; `gold_pipeline/round_attributes.py`)**. Documented deviation from `fact_team_round.round_won` (ELSE 0 on an unknown winner); current data has no NULL-winner rounds, so the two agree today.

## 5. Identity status columns

- `team_hltv_id` / `team_identity_status`: **tick-mode policy**
  (gold_economy_round.py:381-431) — per (team-round, team_hltv_id) tick counts
  + first tick over mart-local scoped team_states; ROW_NUMBER ordered `tick_count DESC,
  first_tick ASC, team_hltv_id ASC`; rn=1 wins. Rows with NULL team_hltv_id do not vote
  and yield NULL identity. When >1 distinct ids voted, `team_identity_status =
  'conflict_tick_mode'` (never the silver 'auto_confident'); otherwise the silver status
  passthrough. Measured conflict share in the old dev window: 170/3742 rows (4.5%),
  always the match's team1/team2 pair; on conflict rows `team_clan_name` may carry the
  OPPONENT's spelling — filter via the status column (old yml caveat carries).
- Policy-neutral (DD3): rows with unresolved identity are KEPT; `team_hltv_id` may be
  NULL. C8 default for team/role measures over this fact: `strict_hltv`, declared in the
  catalog.
- Canonical-name dominance (DD17): `team_canonical_name` is the only display name
  (dim_team first, tick-mode winner's silver canonical as fallback);
  `team_clan_name` is diagnostic-only. No `max_by` name-picking carries over — the old
  `round_clan_lookup` max_by(:167-175) is absorbed into int_team_round_state's clan
  selection with a deterministic secondary sort per `_crosscutting.md`.
- DD2 note: old economy/team models carry no rates — none to drop; none added (DD2/DD3).

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb
  target).
- `no_rejected_map_leakage_windowed` (windowed gold-side predicate).
- Column-level: `not_null` on 5 keys; `accepted_values` on `buy_type` ['eco','force',
  'full'] (nullable — NULL branches are contractual), `team` ['CT','T'],
  `start_state_source` / `end_state_source` (enums per §4), `event_state_capture_status`
  (silver enum).
- `identity_canonical_coverage` on `team_hltv_id` (dim_ref dim_team, dim_key
  hltv_team_id) — rates-only thresholds; initial floors re-derived from the first
  full-history v2 build (legacy reference 95.0/5.0 from the team1/team2 match-metadata
  ids — NOT copied as a gate until re-measured).
- `accepted_values` on `opponent_buy_type` ['eco','force','full'] (nullable); `round_won` is 0/1/NULL only (windowed `no_rows_where`).
- Consistency (windowed, custom): `buy_type IS NULL ⇒ (capture-missing branch OR
  equipment values NULL)` — i.e. no silent NULLs outside the two documented branches;
  no row with a non-NULL `freeze_spend` has `start_state_tick > end_state_tick`.
- Freeze-spend singular tests (`tests/gold/`): `dq_economy_round_freeze_spend_exact_boundaries`
  joins `int_team_round_state` for the alive counts and checks that `freeze_spend` is start
  minus end money exactly when both exact boundaries and money values exist, the counts are
  equal, the start is not below the end and a round-1 start is not below 800 per alive player,
  else NULL; `dq_economy_round_freeze_spend_non_negative`
  fails any `freeze_spend < 0`. Negative controls in
  `gold/tests/test_silver_integrity_dq_negative_controls.py`.
- All tests window-scoped through `gold_scope_predicate_optional`: the generic `*_windowed`
  tests in their macros, the two singular tests on the mart side of their query
  (`gold_scope_predicate_optional('mart')`; `int_team_round_state` holds only the
  window, so an unscoped join would report every mart row of another window). No
  source-level tests.

## 7. Build-time-only logic

Computed at build: freeze start/end boundary CANDIDATE derivation (in
int_team_round_state — exact event-state priority 0, round_start_fallback priority 1,
'team_event_states.missing' label, and the two sampled flavors incl. the unified
nearest-at-or-after-then-nearest-before pick with tick deltas vs markers, source labels)
plus the mart-side SELECTION among them per int_intermediates §4's economy row (incl. the
documented unifications u1/u2 — dropped ±[−32,+128] bound, nearest-before tie-break),
freeze spend, boundary money/equipment
attachment, tick-mode identity vote + conflict labeling, buy_type CASE with MNAR NULL
branches, identity COALESCE chains.
Left to catalog/consumers (DD10): every rate (buy-type distribution N7 bucket rule,
economy rates), identity filter policies (C8), filter scopes (C10), rolling windows
(C11 family).

## 8. Absorbed spine logic

From `gold_economy_round.py`: freeze start/end selection w/ fallbacks (:84-370 — exact
start/end candidates, captured/unavailable routing, sampled future-first/previous
min_by/max_by semantics, bounded ±tick windows, tick deltas, source labels) →
int_team_round_state (card refs it, doesn't re-spec it; DuckDB dialect: arg_min/arg_max,
NOT min_by/max_by); exact-boundary freeze spend; tick-mode identity (:381-431) →
mart-local int_economy_round_team_states_scoped + vote CTEs (verbatim policy); buy_type
CASE (:461-473) — verbatim incl. both NULL branches; dim_team join (:432-437, :490-491);
windowed replace-predicate write (:517-526).
Sibling SQLs absorbed into ints: `gold_economy_round_base_rounds.sql` → int_round_base;
`..._run_scope.sql` → int_run_scope; `..._team_round_keys.sql` (freeze markers, esa
routing, identity-candidate UNION + ROW_NUMBER dedup :43-205) → int_round_base /
int_round_capture_status / int_team_round_state; `..._team_event_states_scoped.sql`,
`..._unavailable_team_rounds.sql` → int_team_round_state; `..._team_states_scoped.sql` →
split: boundary selection into int_team_round_state, per-tick rows into mart-local
int_economy_round_team_states_scoped (see int_intermediates §5 resolution).

**Deliberate CHANGES vs old gold (each documented, none silent):**
- **(a) clan_name → team_clan_name rename.** Old economy output named the raw clan
  column `clan_name`; v2 renames it `team_clan_name` (raw diagnostic-only) to match
  fact_team_round's surviving twin — one raw-name column name across both team-round
  facts. Documented rename.
- **(b) boundary-state logic centralized.** All freeze start/end selection moves into
  int_team_round_state; this card reads labeled columns instead of re-running the
  routing. Semantics unchanged (three-tier contract per int_intermediates §4/§8);
  min_by/max_by → arg_min/arg_max dialect conversion documented.
- **(c) buy_type stays equipment-value-derived, NULL-preserving (C3).** No COALESCE-to-'unknown'
  here — that bucket exists only on fact_team_round.own_buy_type. **G2 provenance note
  (binding for the catalog):** ledger C3 labels this axis "money-derived", but the absorbed
  formula (gold_economy_round.py:461-473) keys on freeze-boundary EQUIPMENT values
  (`COALESCE(freeze_end_equipment_value, freeze_start_equipment_value)` thresholds) — never
  on money. Catalog provenance must record the derivation basis as equipment-value-derived;
  the two C3 axes then differ by SOURCE COLUMN (freeze-boundary COALESCE here vs
  start_equipment_value on fact_team_round) and NULL POLICY (NULL = model silent here vs
  'unknown' bucket there), not by money-vs-equipment. The old ~8% NULL-rate
  figure is superseded by the re-measured 0.11%; provenance+coverage live in the catalog.
- **(d) round_clan_lookup max_by dropped (DD17).** The old match-grain clan fallback
  (`max_by(clan_name, tick)` over team_states, :167-175) does not carry over as a mart
  concern; deterministic raw-name selection, where needed, is int-side with a secondary
  sort.
- No columns dropped beyond the rename in (a); the old contract's 40-column shape is
  preserved 1:1 otherwise (freeze_end_tick was never in the output contract — it stays an
  int_round_base/internal column).
