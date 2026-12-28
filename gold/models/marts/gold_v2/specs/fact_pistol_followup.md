# Spec card: fact_pistol_followup

- Target: `gold_v2.fact_pistol_followup` → `warehouse/gold_v2/fact_pistol_followup`, tag
  `gold_v2`, build layer **L3**. Python terminal model, ref-only; **v2 refs ONLY** —
  `fact_team_round` + `fact_player_round`. NO silver, NO ints, NO dims beyond what the two
  referenced facts already carry (per absorption map: "v2 refs only").
- Plan refs: absorption-map row "fact_pistol_followup" (round 1/13 pistol-win window
  self-join, followup_rounds_available, C1-V2 atoms; effort light); DD2, DD3, DD17.
- Ledger refs: **C1** (V2 sum-then-divide canonical; the fact stores atoms for ALL
  variants; the V3 availability gate is kept as a declared catalog filter option; this fact
  is the future feature source for the second-half-kills model — §7), C8 (identity gates:
  synthetic_fallback for player measures, strict_hltv for team measures), C3
  (pistol_buy_type is the equipment-derived `own_buy_type` axis), N2
  (identical-population NULLIF-guarded ratios, catalog-side).
- Absorbs: pistol follow-up exists today ONLY in the Evidence layer —
  `dashboards/sql/evidence_views/v_pistol_followup.sql` (team grain, 75 ln) and
  `dashboards/sql/evidence_views/v_player_pistol_followup.sql` (player grain, 81 ln); the
  pipeline shim `pipeline/evidence/sources/trino_main/pistol_followup.sql` is a thin
  projection of the team view; `player_pistol_followup.sql` is NOT a pure projection — it
  filters (`player_hltv_id IS NOT NULL AND team_hltv_id IS NOT NULL`) and aggregates
  (COUNT/SUM + GROUP BY) over the player view. There is no old gold mart to absorb.

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, DuckDB dialect). `no_rejected_map_leakage_windowed` is NOT
re-asserted here — this fact refs v2 facts that already carry the guarantee (see §6).

## 1. Grain

**Binding grain decision (declared prominently):** one row per
`(match_id, map_partition, pistol_round_num, team_id, player_steam_id)` — **one player of
the pistol-WINNING team per pistol-win event** (~5 rows per pistol win; roster from
fact_player_round at the pistol round). `pistol_round_num ∈ {1, 13}`; a map with both
pistol rounds won yields two independent pistol-win events, each with its own follow-up
window. `match_date` is the partition/replace key.

This single grain subsumes BOTH old views: the old team-grain view
(v_pistol_followup.sql: one row per pistol win) is the dedup of this fact to
`(match_id, map_partition, pistol_round_num, team_id)`; the old player-grain view
(v_player_pistol_followup.sql) is this fact itself. Player-level atoms are fully additive
over the grain. Team-level atoms are REPEATED on each player row of the same pistol win —
classified **semi-additive**: additive only after dedup to
`(match_id, map_partition, pistol_round_num, team_id)` (catalog contract, §7).

Known roster caveat: fact_player_round drops ghost rows (no identity AND no activity), so
a pistol-winning team can yield FEWER than 5 player rows; team atoms are unaffected (they
come from fact_team_round), but `count(*)` over this grain is NOT a constant 5 per pistol
win — consumers counting "players per pistol win" must expect ≤5.

## 2. Sources

v2 refs only: `fact_team_round` (pistol-win detection, team atoms, follow-up team window,
match context, team identity, `own_buy_type`) · `fact_player_round` (roster of the winning
team at the pistol round, player atoms, follow-up player window, player identity block,
`multikill_class`).
No silver reads, no int reads, no dim reads: the referenced facts already carry the 11-col
match-context block, identity columns, and canonical names (DD17 chains baked at L1/L2).

## 3. Join graph & fan-out proof

Driving set: `pistol_wins` = fact_team_round filtered `round_num IN (1,13) AND
round_won = 1` (old v_pistol_followup.sql:34) — unique per
`(match_id, map_partition, pistol_round_num, team_id)` (fact_team_round grain), **1:1**.
- **Roster join:** pistol_wins INNER JOIN fact_player_round at the SAME round on round keys
  + `player_team_id = team_id` — **1:N intentional expansion** (~5 player rows per pistol
  win); this IS the grain. fact_player_round is unique per (round, player) → cannot
  duplicate a (pistol-win, player) pair.
- **Player follow-up window self-join:** fact_player_round `n` on
  `n.match_id/map_partition = p.* AND n.player_steam_id = p.player_steam_id AND n.round_num
  BETWEEN pistol_round_num + 1 AND pistol_round_num + 3` (old v_player_pistol_followup.sql:74)
  — **1:N (0–3 rows) collapsed by SUM/COUNT before output** → 1:1 per grain row.
- **Team follow-up window self-join:** fact_team_round `n` on
  `n.match_id/map_partition = p.* AND n.team_id = p.team_id AND n.round_num BETWEEN
  pistol_round_num + 1 AND pistol_round_num + 3` (old v_pistol_followup.sql:68) —
  **1:N (0–3 rows) collapsed by SUM/COUNT** → one team-atom set per pistol win, then
  broadcast onto that win's player rows (join on the pistol-win key, 1:1 after collapse).
- **Opponent derivation:** `opponent_team_hltv_id` / `opponent_team_canonical_name` are
  attribute derivations from fact_team_round's match-context block by side flip
  (`pistol_side = 'CT'` → team2 ↔ team1 mapping per int_round_base's team1/team2 side
  convention; exact side-to-team1/team2 mapping confirmed at build against
  int_round_base) — NO join, no fan-out.

No M:N survives to output: both window self-joins are collapsed by aggregation; the roster
expansion is the declared grain.

## 4. Column list

Types per the referenced v2 facts' contracts. Additivity class given for every measure
(C1: atoms for ALL variants; DD2: no averages/rates stored).

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `pistol_round_num
INTEGER` (accepted_values [1,13]) · `team_id INTEGER` (side id, 2=T / 3=CT — the
fact_team_round/fact_player_round team-id convention) · `player_steam_id BIGINT` ·
`match_date DATE` (partition key).

**Match context (11 cols, passthrough from fact_team_round — see _crosscutting.md):**
`match_key BIGINT, match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT,
event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name
VARCHAR, team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Pistol-round context:**
- `pistol_half_number INTEGER` — arithmetic: `round_num 1-12 → 1, 13-24 → 2`; the SAME
  round-num CASE arithmetic the old source views already used
  (v_team_round_combat.sql:28, v_player_round_combat.sql:16) — no definitional change
  (see §8).
- `pistol_side VARCHAR` — 'CT'/'T' (fact_team_round.team_side of the winning team).
- `opponent_team_hltv_id INTEGER` · `opponent_team_canonical_name VARCHAR` — side flip
  over the match-context block via fact_team_round identity (§3).

**Player identity block (per shared pattern, from fact_player_round):**
`player_hltv_id INTEGER` (FK dim_players) · `player_canonical_name VARCHAR` (DD17 chain
already baked) · `player_identity_status VARCHAR` (silver-resolver status passthrough).

**Team identity block (from fact_team_round):** `team_hltv_id INTEGER` (FK dim_team) ·
`team_canonical_name VARCHAR` · `team_identity_status VARCHAR`.

**Player atoms (all BIGINT, additive over the grain, COALESCE 0):**
- `pistol_player_kills` — fact_player_round.kills of this player at the pistol round.
- `pistol_player_damage` — fact_player_round.damage_dealt at the pistol round.
- `player_kills_next_3_total` — SUM(n.kills) over the player's follow-up window rows.
- `player_damage_next_3_total` — SUM(n.damage_dealt) over the window.
- `player_multikill_rounds_next_3` — COUNT of the player's fact_player_round window rows
  with `multikill_class IN ('2k','3k','4k','5k')` (N3: multikill derived ONCE at
  player-round grain; counted here).

**Team atoms (semi-additive — additive only after dedup to
`(match_id, map_partition, pistol_round_num, team_id)`; REPEATED on each player row of the
pistol win):**
- `pistol_round_kills BIGINT` — fact_team_round.kills of the winning team at the pistol
  round.
- `pistol_round_damage BIGINT` — fact_team_round.damage_dealt at the pistol round.
- `pistol_buy_type VARCHAR` — **= fact_team_round.own_buy_type at the pistol round**.
  Provenance note (C3): this is the EQUIPMENT-derived buy-type axis (old gold
  `gold_team_round_stats.buy_type`, renamed `own_buy_type` per C3; the old team view
  sourced `buy_type` from the team-round row — v_pistol_followup.sql:31 — while the old
  player view sourced it from the player-round row — v_player_pistol_followup.sql:34,
  `FROM player_round`), never the economy axis (itself also equipment-value-derived in the
  absorbed formula — see fact_economy_round.md §8(c)).
- `followup_rounds_available BIGINT` — COUNT(n.round_num), 0–3 (0 only for a pistol win
  with no later rounds, e.g. map ends; COALESCE 0 under the LEFT JOIN).
- `team_wins_next_3_total BIGINT` — SUM(n.round_won) over the team's window rows.
- `team_kills_next_3_total BIGINT` — SUM(n.kills) over the window.
- `team_damage_next_3_total BIGINT` — SUM(n.damage_dealt) over the window.
- `multikill_rounds_next_3 BIGINT` — team count: COUNT of fact_player_round window rows
  (any player of the team) with `multikill_class IN ('2k','3k','4k','5k')`.
- `has_full_next_3_window INTEGER` — 0/1 flag, `(followup_rounds_available = 3)` (old
  v_pistol_followup.sql:73 / v_player_pistol_followup.sql:79). Additive as a sum.

**DD2 drops (catalog computes; C1 V2 sum-then-divide canonical):**
`kills_next_3_avg_per_round`, `damage_next_3_avg_per_round`,
`player_kills_next_3_avg_per_round`, `player_damage_next_3_avg_per_round`,
`win_rate_next_3`, `team_win_rate_next_3`, `multikill_rate_next_3`,
`player_multikill_rate_next_3` — all REMOVED from the mart; the catalog divides the sum
atoms by `followup_rounds_available` (or by pistol-win count) with NULLIF over identical
populations (N2). The **V1 avg-of-avg legacy is dropped entirely** (C1 resolution: not even
kept as a named measure at mart level — it is reconstructible only as a documented legacy
catalog measure if ever needed).

## 5. Identity status columns

- `player_identity_status` (from fact_player_round) and `team_identity_status` (from
  fact_team_round): status passthroughs; policy-neutral (DD3) — rows with unmapped player
  or team identity are KEPT; hltv ids may be NULL.
- C8 defaults for measures over this fact (declared in the catalog, not the mart):
  **synthetic_fallback** for player-level measures (player atoms + player-grain
  aggregations), **strict_hltv** for team-level measures (team atoms, opponent splits,
  team leaderboards). Both policies are noted here because this fact carries both grains.
- Canonical-name dominance (DD17): `player_canonical_name` / `team_canonical_name` /
  `opponent_team_canonical_name` come from the referenced facts' identity chains only; no
  raw-name columns are carried (the old views' `player_name`/`team_name`/`opponent_name`
  raw fields are absorbed as the canonical variants).

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage_windowed`: **NOT re-asserted on this fact** — it refs only
  fact_team_round + fact_player_round, which already carry the guarantee from
  int_round_base; re-testing a pure v2-ref mart against the window's
  `int_rejected_map_keys` adds no signal. Stated per `_crosscutting.md` DQ conventions.
- Column-level: `not_null` on the 6 keys; `accepted_values` on `pistol_round_num` [1,13],
  `pistol_half_number` [1,2], `pistol_side` ['CT','T'], `has_full_next_3_window` [0,1],
  `followup_rounds_available` [0,1,2,3].
- `identity_canonical_coverage` on `player_hltv_id` (dim_ref dim_players) and
  `team_hltv_id` (dim_ref dim_team) — rates-only thresholds, re-derived from the first
  full-history v2 build (no legacy reference copied: the old views lived downstream of
  pre-filtered Evidence sources).
- Consistency (windowed): `has_full_next_3_window = CASE WHEN followup_rounds_available = 3
  THEN 1 ELSE 0 END`; `player_multikill_rounds_next_3 <= followup_rounds_available`;
  `team_wins_next_3_total <= followup_rounds_available`; **semi-additive dedup invariance**:
  within each `(match_id, map_partition, pistol_round_num, team_id)` group, all team atoms
  (`pistol_round_kills`, `pistol_round_damage`, `pistol_buy_type`,
  `followup_rounds_available`, `team_wins_next_3_total`, `team_kills_next_3_total`,
  `team_damage_next_3_total`, `multikill_rounds_next_3`, `has_full_next_3_window`) are
  IDENTICAL across player rows (dedup-safety DQ); grain-key uniqueness on the 5-col key.
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: pistol-win detection (round 1/13 + round_won), roster expansion, both
follow-up window self-joins + SUM/COUNT collapse, pistol_half_number arithmetic, opponent
side-flip derivation, multikill counts from multikill_class, has_full_next_3_window.
Left to catalog/consumers (DD10):
- **Catalog contract (binding):** team-level measures MUST dedup to
  `(match_id, map_partition, pistol_round_num, team_id)` before summing team atoms
  (semi-additive class, §4); player-level measures sum directly.
- **C1 canonical ratios (catalog):** `sum(player_kills_next_3_total) /
  NULLIF(sum(followup_rounds_available),0)`-family and
  `sum(team_wins_next_3_total) / NULLIF(sum(followup_rounds_available),0)`-family,
  weighted sum-then-divide (V2). Zero-availability wins wash out naturally. The **V3
  availability gate** (`followup_rounds_available > 0`, or full-window via
  `has_full_next_3_window = 1`) is kept as a **declared filter option** in the catalog,
  never baked.
- **V1 avg-of-avg legacy**: dropped; reconstructible only as a documented legacy measure.
- Identity policies per C8 (both defaults, §5); leaderboard gates (C9) and filter scopes
  (C10, incl. the pistol pages' drop-side/half/buy variant) are catalog properties.
- **Future feature source (C1 resolution):** this fact is the designated atom source for
  the future second-half-kills model — pistol-round + follow-up kills/damage per
  player/team at half boundary are exactly the atoms it consumes.

## 8. Absorbed spine logic

From `dashboards/sql/evidence_views/v_pistol_followup.sql` (team grain) and
`v_player_pistol_followup.sql` (player grain) — the ONLY prior home of this logic:
- Pistol-win filter `round_num IN (1,13) AND round_won = 1` (:34 / :37) — verbatim against
  fact_team_round.
- Follow-up window self-join `n.round_num BETWEEN pistol_round_num + 1 AND
  pistol_round_num + 3` on same match/map/team (:68) and same match/map/player (:74),
  LEFT JOIN + GROUP BY collapse — verbatim; `count(n.round_num)` →
  `followup_rounds_available` with COALESCE 0 for empty windows.
- `has_full_next_3_window = (followup_rounds_available = 3)` (:73 / :79) — verbatim.
- Column lists of both views map to §4 as follows: team-view atoms (pistol_round_kills,
  pistol_round_damage, pistol_buy_type, followup_rounds_available, kills_next_3_total →
  team_kills_next_3_total, damage_next_3_total → team_damage_next_3_total,
  wins_next_3_total → team_wins_next_3_total, multikill_rounds_next_3) and player-view
  atoms (pistol_player_kills, pistol_player_damage, player_kills_next_3_total,
  player_damage_next_3_total, team_wins_next_3_total, player_multikill_rounds_next_3)
  coexist on the unified grain.
- `multikill` source change (documented): the old views summed a precomputed
  `has_multikill` flag from v_team_round_combat / v_player_round_combat; v2 counts
  `multikill_class IN ('2k','3k','4k','5k')` rows from fact_player_round (N3 split —
  multikill derived once at player-round grain; team counts aggregate player rows).
  Player-window team_wins note (documented): the old player view's
  `team_wins_next_3_total` summed `round_won` over the PLAYER's window rows; v2 sources it
  from fact_team_round (team grain) — same set of rounds (the winning team plays every
  window round), identical values, cleaner provenance.
- `pistol_half_number` (NO change): the old views' `half_number` was ALREADY round-num CASE
  arithmetic (v_team_round_combat.sql:28, v_player_round_combat.sql:16 —
  `1-12 → 1, 13-24 → 2, >24 → 3`); v2 computes the same arithmetic against fact_team_round.
  Nothing to document as a definitional change.
- The team pipeline shim (`pipeline/evidence/sources/trino_main/pistol_followup.sql`)
  contributes nothing beyond projection/casting — absorbed by reference only. The player
  shim (`player_pistol_followup.sql`) additionally filters on non-null player/team hltv ids
  and aggregates (COUNT pistol wins, SUM follow-up atoms, GROUP BY) — those are
  Evidence-layer consumer policies, NOT absorbed into this fact.
Dropped-with-reason: every `avg(...)` precomputed column (DD2/C1 — listed in §4); raw
`player_name`/`team_name`/`opponent_name` (DD17 — canonical variants carried instead).
