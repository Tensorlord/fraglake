# Spec card: fact_map_outcome

- Target: `gold_v2.fact_map_outcome` → `warehouse/gold_v2/fact_map_outcome`, tag `gold_v2`,
  build layer **L4**. Python terminal model, ref-only (v2 facts + dims).
- Plan refs: absorption-map row "fact_map_outcome" ("v2 refs: fact_team_round +
  dim_team_identity · stint bridge (LAG/SUM side-stint), ROW_NUMBER dedup, flicker NULL
  policy", effort moderate); DD2, DD3, DD7, DD13, DD17.
- Ledger refs: C8 (**V3 keep_all** — map-outcome measures default identity_policy =
  keep_all: every map kept, flicker flagged, never filtered), N1 (maps_played concat key
  is a catalog convention over this fact's keys).
- Absorbs: `dashboards/sql/evidence_views/v_team_map_outcome.sql` (348 ln) IN FULL — the
  side-stint bridge, ROW_NUMBER dedup, flicker NULL policy, opponent self-join — promoted
  from Evidence view to mart. Per the absorption map this mart refs `fact_team_round` +
  `dim_team_identity` ONLY — **NOT fact_match_team** (keeps L4 fan-in per plan §5).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, DuckDB dialect, shared 11-col match-context block with
`match_datetime` plain TIMESTAMP, windowed DQ conventions).

## 1. Grain

One row per **team per map**: `(match_id, map_partition, team_identity_key)`.
Every in-scope map keeps its rows regardless of identity flicker (C8 V3 keep_all);
`match_date` is the partition/replace key.

## 2. Sources

v2 refs ONLY: `fact_team_round` (round rows: team_side, round_won, all volume atoms, and
the **stamped `team_identity_key`** — formula owned by the dim_team_identity card, applied
at fact_team_round build time; see fact_team_round.md §4) ·
`dim_team_identity` (DD7 owner of `team_identity_key` semantics / `team_identity_status` /
`team_hltv_id` / `team_canonical_name`). No silver, no mart-local scoped ints, no dims
beyond dim_team_identity (no DD4 tier bake on this card — the old view had none).

**RESOLVED (spec-writer, per binding absorption map):** the old view's
`opening_kills_from_events` column is **DROPPED** here — its only definition source is
`fact_opening_duel`, which is not in this card's binding ref set (plan §4: fact_map_outcome
refs fact_team_round + dim_team_identity only; schema-diagram edges F8→F11, D4→F11). The
catalog sources that measure from fact_match_team as a declared cross-mart measure (DD15)
when needed alongside map outcomes.

## 3. Join graph & fan-out proof

Driving set: `fact_team_round ⋈ dim_team_identity` on `(match_id, map_partition,
team_identity_key)` — **1:1** (dim unique per match×map×team_identity_key; the key is
stamped on fact_team_round rows — see §2. Joining on team_id would be wrong: the side id
flips at half-time).
- Side-stint bridge (window functions, not joins — row count unchanged):
  `LAG(team_side) OVER (PARTITION BY match_id, map_partition, team_identity_key ORDER BY
  round_num)` → change flag → running `SUM(flag)` = side_stint_number → per-stint
  `MIN/MAX(round_num)` bounds. Identical recipe to fact_match_team.md §8 (cited from
  gold_match_team_summary.py:61-84; the view does NOT construct stints itself — its
  team_map_stints CTE (v_team_map_outcome.sql:31-77) is a straight SELECT over
  gold_match_team_summary).
- Round→stint bridge: fact_team_round JOIN stint bounds on `(match_id, map_partition,
  team_side, round_num BETWEEN start_round_num AND end_round_num)`, deduplicated by
  `ROW_NUMBER() OVER (PARTITION BY match_id, map_partition, round_num, team_side ORDER BY
  side_stint_number, team_identity_key) = 1` so a round maps to exactly one
  team_identity_key (v_team_map_outcome.sql:139-159 — the flicker-co-occurring boundary
  overlap glitch, verified never present on non-flagged maps). After dedup: 1:1 per
  (round, side).
- Half/pistol aggregation: GROUP BY `(match_id, map_partition, team_identity_key)` over
  the deduped bridge — collapse, cannot fan out.
- Map volume: GROUP BY `(match_id, map_partition, team_identity_key)` over stinted rounds
  — collapse.
- `team_counts` = COUNT(DISTINCT team_identity_key) per `(match_id, map_partition)` —
  N:1 lookup onto map rows, cannot fan out.
- Opponent self-join: map_core ⋈ map_core on `(match_id, map_partition)` +
  `team_identity_key <>` **guarded `team_counts = 2`** (v_team_map_outcome.sql:233-250)
  → exactly 1 opponent row per team row when the guard holds → 1:1. On flicker maps the
  guarded join yields no opponent row; the outer LEFT JOIN (view :280-283) keeps the row
  with NULL outcome columns.

No M:N survives the guards; every N-side is collapsed or ROW_NUMBER-deduped before use.

## 4. Column list

Types per the absorbed view's output contract where carried. Additivity class given for
every measure. **DD2: no win-rate columns — all catalog.**

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `team_identity_key
VARCHAR` · `match_date DATE` (partition key).

**Match context (11 cols, MAX per column — match-grain constants):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity attributes (from dim_team_identity via the stint rollup, MAX per column):**
- `team_hltv_id INTEGER` · `team_canonical_name VARCHAR` · `team_identity_status VARCHAR`
  — DD7 passthrough (see §5).
- `team_clan_name VARCHAR` — raw diagnostic (DD17).
- `team_id INTEGER` — MAX; legacy compat, NOT part of the uniqueness contract.
- `team_name VARCHAR` — display fallback `COALESCE(team_canonical_name, team_clan_name,
  concat('team_', CAST(team_id AS varchar)))` (view :197 — DD17: canonical first, raw
  clan only as fallback diagnostic, synthetic label last).

**Flicker apparatus:** `team_counts INTEGER` (COUNT DISTINCT team_identity_key per map) ·
`team_flicker_flag INTEGER` (0/1; = 1 when team_counts <> 2 — covers n>2 flicker AND the
rare n=1 case, view :8-11,199).

**Volume atoms (all BIGINT, additive; populated on EVERY row regardless of flicker flag —
C8 V3):** `rounds_played` · `rounds_for` (= SUM rounds_won; view naming kept) · `kills` ·
`deaths` · `trade_kills` · `damage_dealt` · `team_damage` · `plants` · `defuse_attempts` ·
`successful_defuses` · `opening_kills` ·
`rounds_won_after_opening_kill` · `eco_rounds` / `eco_round_wins` / `force_rounds` /
`force_round_wins` / `full_rounds` / `full_round_wins` · `first_half_rounds_for` /
`first_half_rounds_played` · `second_half_rounds_for` / `second_half_rounds_played` ·
`pistols_played` / `pistols_won` · `overtime_played INTEGER` (0/1; MAX(CASE WHEN
round_num > 24 THEN 1 ELSE 0 END) over the map's deduped round rows — v2 derivation basis;
the old view :127 derived it FROM stint bounds (`MAX(CASE WHEN t.end_round_num > 24 THEN 1
ELSE 0 END)` over team_map_stints). Value-equivalent; see §8 change (e)).

Half/pistol splits by **ROUND-NUM ARITHMETIC** (view :165-171): first half =
round_num ∈ [1,12], second half = [13,24], overtime = > 24, pistols = round_num ∈ (1,13)
— explicitly NOT stint boundaries (the round-28 OT side-swap breaks any stint=half
assumption; a stint straddles the 24/25 boundary).

**Outcome attributes (non-additive; ALL NULLed on `team_flicker_flag = 1` rows — the
flicker NULL policy, view :259-279):**
- `rounds_against BIGINT` — opponent rounds_for (NULL on flicker).
- `round_diff BIGINT` — rounds_for − rounds_against (NULL on flicker). **Kept** (not
  deferred to catalog): it is a stored difference of two stored atoms, part of the
  absorbed view's output contract, and head-to-head consumers read it directly; it is
  not a rate/ratio so DD2 does not force it out. Non-additive across identity flicker
  (NULL-gated), additive-safe on decided maps.
- `map_won INTEGER` — 1/0, NULL on tie (rounds_for = rounds_against) and on flicker
  (view :261-266).
- `won_first_half INTEGER` / `won_second_half INTEGER` — 1/0, NULL on tie and on flicker
  (view :267-278).
- `overtime_rounds_won BIGINT` — OT rounds_for, NULL on flicker (view :279).
- `map_decided INTEGER` — 1 when `map_won IS NOT NULL` else 0 (view :343).

**Opponent attributes (VARCHAR/INTEGER, NULL on flicker):**
`opponent_team_identity_key VARCHAR` · `opponent_hltv_id INTEGER` · `opponent_name
VARCHAR` (opponent's team_name fallback chain).

**Dropped from the view contract (documented):** `rounds_for_decided` /
`rounds_against_decided` (view :344-345) — conditional duplicates of stored atoms;
catalog computes `CASE WHEN map_decided = 1 THEN rounds_for END` if needed.

## 5. Identity status columns

- `team_identity_status`: passthrough from `dim_team_identity` (DD7 owner; never
  re-derived here).
- **C8 V3 keep_all (binding):** flicker rows are NEVER dropped and no identity filter is
  applied at any point. Per-identity VOLUME columns stay populated on flagged rows;
  opponent-relative OUTCOME columns (`rounds_against`, `round_diff`, `map_won`,
  `won_first_half`, `won_second_half`, `overtime_rounds_won`, plus `opponent_*`) are
  NULLed on flagged rows. Catalog measures over this fact default to identity_policy =
  keep_all.
- Canonical-name dominance (DD17): `team_canonical_name` first in the `team_name`
  fallback; `team_clan_name` diagnostic-only.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage_windowed` (windowed gold-side predicate) — inheritance note: both
  sources are v2 and already anti-joined upstream (int_round_base owns the anti-join);
  the mart-side test stands as the guard.
- Column-level: `not_null` on 4 keys + `match_date` + `team_counts` +
  `team_flicker_flag` + `map_decided`; `accepted_values` on `team_flicker_flag` [0,1],
  `map_won` [0,1] (nullable), `won_first_half`/`won_second_half` [0,1] (nullable),
  `map_decided` [0,1].
- `identity_canonical_coverage` on `team_hltv_id` (dim_ref dim_team, dim_key
  hltv_team_id) — rates-only thresholds; floor re-derived from the first full-history v2
  build (NOT copied from legacy gates until re-measured). NOTE: keep_all means unmapped
  identities are EXPECTED — the coverage test reports, the flicker flag carries the
  per-map consequence.
- Consistency (windowed): `team_flicker_flag = 1 ⇒ map_won IS NULL AND rounds_against IS
  NULL AND opponent_team_identity_key IS NULL`; `team_flicker_flag = 0 AND team_counts = 2
  ⇒ opponent_team_identity_key IS NOT NULL`; `map_decided = 1 ⇔ map_won IS NOT NULL`;
  `rounds_for = first_half_rounds_for + second_half_rounds_for + overtime rounds for`
  (within-map reconciliation on non-flicker rows); `pistols_played <= 2`.
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: side-stint bridge (LAG/SUM + MIN/MAX bounds), ROW_NUMBER round→stint
dedup, half/pistol round-arithmetic splits, map-level volume rollup, team_counts +
flicker flag, opponent self-join, outcome NULL policy, team_name fallback.
Left to catalog/consumers (DD10): every win rate (map-win%, pistol-win%, half-win% — N2
NULLIF-guarded), maps_played concat key (N1), map-pool / head-to-head scoping (C10 —
head-to-head all-time confirmed, rivalry view), any identity filtering beyond keep_all
(C8 per-measure override only).

## 8. Absorbed spine logic

From `v_team_map_outcome.sql` (absorbed whole): team_map_stints select (:31-77) →
replaced by the fact_team_round ⋈ dim_team_identity stint rollup; map_team_counts
(:78-85); map_volume SUM rollup (:86-130); round_bridge_raw + ROW_NUMBER dedup
(:131-159); half_pistol_volume round-arithmetic splits (:160-174); map_core incl.
team_name fallback + flicker flag (:175-232); opponent self-join with team_counts = 2
guard (:233-250); decided outcome CASEs + flicker NULL policy (:251-283); final select
(:284-348).
From `gold_match_team_summary.py`: the stint recipe itself (:61-84) — re-derived HERE
because fact_match_team is not a ref.
**Deliberate duplication (documented, not accidental):** the LAG/SUM side-stint
construction exists identically in fact_match_team.md §8 and here. The absorption map
keeps fact_map_outcome off fact_match_team to bound L4 fan-in (plan §5 build order);
the two cards specify the SAME recipe step-for-step and cite the same line ranges —
any future change to the stint recipe MUST land in both cards (cross-reference:
fact_match_team.md §8).
**Definitional changes (documented, not silent):** (a) plant/defuse atoms now come from
fact_team_round's per-round silver-derived values — the old view inherited the
objective-events GATED variants via gold_match_team_summary; with the gate removed
(08-18 resolution, see fact_match_team.md §8) the volume numbers can exceed old-gold on
previously-zeroed rounds — parity triage classification: definition change; (b)
`rounds_for_decided` / `rounds_against_decided` dropped (conditional duplicates; catalog
computable); (c) `overtime_rounds_for_raw` is internal-only (not a view output column);
its per-map value surfaces only as `overtime_rounds_won` (NULL-gated); (d)
`opening_kills_from_events` dropped — its only source (fact_opening_duel) is outside this
card's binding ref set (RESOLVED in §2: catalog sources it from fact_match_team, DD15);
(e) `overtime_played` derivation basis — the old view :127 computed
`MAX(CASE WHEN t.end_round_num > 24 THEN 1 ELSE 0 END)` over team_map_stints (stint
bounds); v2 computes `MAX(CASE WHEN round_num > 24 THEN 1 ELSE 0 END)` over the map's
deduped round rows. Value-equivalent (a map has a round > 24 iff some stint ends > 24) —
derivation-basis change only, no expected value drift.
Dropped-with-reason: any identity filtering (C8 V3 keep_all); all win rates (DD2);
SECURITY DEFINER view wrapper (marts are tables; the v2 DQ suite replaces the view's
internal-consistency bridge guard with the DQ tests in §6).
