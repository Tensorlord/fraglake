# Spec card: dim_team_identity

- Target: `gold_v2.dim_team_identity` → `warehouse/gold_v2/dim_team_identity`, tag `gold_v2`,
  build layer **L3** (refs fact_team_round, which is L2). Python terminal model, ref-only;
  silver only inside ints — this dim touches no silver at all.
- Plan refs: §2 **DD7** (this dim), DD13 (identity-coverage hardening + per-build coverage
  report — this dim is its team-side source), DD17 (canonical-name dominance), DD3
  (policy-neutral); absorption-map row "dim_team_identity | v2 ref: fact_team_round
  (windowed build) | light".
- Ledger refs: **C8** (per-measure identity_policy; per-grain defaults strict_hltv team/role,
  synthetic_fallback event/player, keep_all map-outcome) — this dim is the team-side home of
  the columns those policies filter on.
- Absorbs: the identity half of `gold/models/marts/gold/gold_team_round_stats.py:263-312`
  (player-majority reconstruction, canonical-name COALESCE chain) and the
  `team_identity_key` formula of `gold/models/marts/gold/gold_match_team_summary.py:43-46`.
  The tick-mode conflict status of `gold_economy_round.py:381-431` is documented here as
  enum vocab but is EARNED in fact_economy_round / fact_team_round, not re-derived here.

Cross-cutting invariants: `_crosscutting.md` binds in full (write mechanics, policy-neutral
DD3, canonical-name dominance DD17, DuckDB dialect, DQ conventions).

## 1. Grain

One row per **distinct team observed on a map**:
`(match_id, map_partition, team_identity_key)`.
Built from the fact_team_round ref, collapsed `GROUP BY (match_id, map_partition,
team_identity_key)` over its team-round rows. `match_date` is the partition/replace key
(carried from the ref, one value per grain row by construction).

`team_id` (2=T / 3=CT side id) is deliberately NOT part of the grain: one team appears as
both sides across the rounds of a map. It is carried as a diagnostic attribute (first-seen
pick, see §7).

**WRITE-RECIPE DECISION (binding, DD7): WINDOWED build.** The model runs the identical
terminal pattern as the marts — `require_window_dates()` → `dbt.ref('fact_team_round')` →
`registered_refs()` → `relation_to_arrow()` → `write_gold_delta(replace_predicate =
"match_date >= DATE '<start>' AND match_date <= DATE '<end>'")`. It must NEVER be written
full-overwrite from a windowed ref: a full overwrite computed from one window's rows would
clobber every partition outside the window. Window re-runs are
idempotent (delete-window-then-append), and a full-history backfill is just the window
walker covering all partitions — never a different write mode.

## 2. Sources

v2 refs ONLY:
- `fact_team_round` (the build ref — carries per team-round: team identity columns
  `team_hltv_id`, `team_canonical_name`, `team_identity_status`, `team_clan_name`,
  `team_id`/`team_side`, plus the shared match-context block incl. `match_key`, `map_name`,
  `event_key`, `event_name`, `team1_hltv_id`, `team2_hltv_id`, `match_date`).
- `dim_team` (platform_pg ATTACH, reused, grain `hltv_team_id`, authority column
  `canonical_team_name` — dim_team.py:142) for the DD17 canonical-name chain and the
  dangling-id DQ rate. Join-on-id only, never name-matching.

No silver, no ints, no old-gold tables (old `warehouse/gold/` is frozen — never read).

## 3. Join graph & fan-out proof

Build side: single GROUP BY collapse over the fact_team_round ref —
`GROUP BY (match_id, map_partition, team_identity_key)` with every attribute picked by
deterministic aggregate (see §7). No joins on the build path except the N:1 `dim_team`
lookup on `team_hltv_id = hltv_team_id` (dim unique per id → cannot fan out). Output row
count ≤ ref row count by construction; the collapse is the only cardinality change.

Consumer side: consumers (`fact_match_team`, `fact_map_outcome`, catalog identity_policy
implementations) join on `(match_id, map_partition, team_identity_key)` — **1:1**, because
the grain key is unique (DQ-enforced, §6). The key reaches consumers **stamped on
fact_team_round rows** (this card's formula applied at fact_team_round build time — the
dim is L3, built FROM that L2 fact, so stamping is a forward reference to this card's
formula, not a ref cycle; see fact_team_round.md §4). Consumers must NOT join this dim on
`team_id` (the side id flips at half-time while the dim carries one row per identity).
This dim REPLACES consumer-side re-derivation of `team_identity_key`: the COALESCE formula
has exactly one definition site (this card, §4). M:N joins are forbidden (catalog lint
R-lineage).

## 4. Column list

Types exact. No measures (dim); additivity class N/A for every column.

**Grain keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` ·
`team_identity_key VARCHAR` · `match_date DATE` (partition key).

**Identity columns:**
- `team_identity_key VARCHAR` — OWNED here (SSOT), resolved per map in fact_team_round
  (module `gold_pipeline/team_identity_key.py`). The old per-row formula
  `COALESCE(CONCAT('hltv:', CAST(team_hltv_id AS varchar)), NULLIF(TRIM(team_clan_name), ''))`
  is RETIRED: DuckDB `CONCAT` turns a NULL id into '' so it produced the literal `'hltv:'`
  and stale round-1 stamps split one team over several keys. The key is per
  `(match_id, map_partition, slot)`, slot = swap-invariant starting side. `'hltv:<id>'` when
  the slot resolves to an id (own majority stamp; else map-pair assignment by round-stamp
  votes, roster votes, clan-to-name containment, each decisive at a 0.2 margin); else the
  slot's latest non-blank clan (`<clan>#<slot>` if both slots share it); else `slot:<slot>`.
  Exactly two keys per map, never `'hltv:'`. not_null enforced.
- `team_hltv_id INTEGER` — nullable, policy-neutral (DD3): unmapped rows KEPT with NULL id.
  Read back from the key (`'hltv:<id>'` -> id, any other key -> NULL), NOT aggregated from
  the round stamps (a MAX would pick a stale round-1 id). Dimension FK to dim_team.
- `team_canonical_name VARCHAR` — DD17 chain: `COALESCE(dim_team.canonical_team_name,`
  match-metadata team1/team2_name when the resolved id matches team1_hltv_id/team2_hltv_id,
  silver-resolved `team_canonical_name` from the ref)` — the
  gold_team_round_stats.py:300-307 chain, reapplied at map grain over the ref's already
  resolved values (dim_team first; the ref's column already embeds the metadata/silver
  fallback, so in practice this is `COALESCE(dim_team.canonical_team_name,
  ref.team_canonical_name)`).
- `team_identity_status VARCHAR` — status enum, see §5.
- `team_id INTEGER` — side id (2/3), diagnostic only, NOT part of grain (a team plays both
  sides per map). First-seen pick by round order.
- `team_clan_name VARCHAR` — raw per-round clan name, **diagnostic-only** (DD17); also the
  fallback branch input of team_identity_key.

**Match context (from the ref's shared block, MAX-per-column over the group):**
`match_key BIGINT` · `map_name VARCHAR` · `event_key BIGINT` · `event_name VARCHAR` ·
`team1_hltv_id INTEGER` · `team2_hltv_id INTEGER` (match-level ids carried so the DD13
coverage report can slice by event and compare map-level resolution vs match-level pairing).

15 columns total.

## 5. Identity status columns

`team_identity_status VARCHAR` — one class per grain row (majority pick over the group's
round-level statuses, see §7). Enum (accepted_values, §6):

**Silver input vocab** (written by the shared resolver into `team_identity_status`;
`pipeline/cs_data_pipeline/identity_resolution/constants.py:3-6`, flowed via
`COALESCE(existing, teammap.status)` in silver/pipeline/duckdb_base_pipeline.py:1162):
`'confirmed'` · `'auto_confident'` · `'needs_review'` · `'unresolved'`.

**Gold additions (v2 carries both):**
- `'reconstructed_from_player_rounds'` — team id recovered by player-majority vote when the
  team-side identity was NULL (gold_team_round_stats.py:310: `WHEN pti.team_hltv_id IS
  NOT NULL THEN 'reconstructed_from_player_rounds'`); passed through from fact_team_round.
- `'conflict_tick_mode'` — >1 distinct hltv id observed for one (round, team_id), resolved
  by tick-majority vote (gold_economy_round.py:409-431, CASE at :426). int_intermediates §5 assigns the
  tick-mode policy to BOTH fact_economy_round and fact_team_round; the enum therefore
  accepts it here even though it only materializes if fact_team_round adopts tick-mode
  voting. (See QUESTIONS in the handoff if the fact_team_round card lands without it.)

Division of labor (C8): the **policies live in the catalog** per measure
(strict_hltv = `team_hltv_id IS NOT NULL` for team/role measures; synthetic_fallback =
`COALESCE(hltv id, steam/clan surrogate)`; keep_all for map-outcome). This dim does NOT
implement policies — it guarantees the columns they filter on (`team_hltv_id`,
`team_identity_key`, `team_identity_status`, `team_canonical_name`) exist, are typed, and
are DQ-covered, in exactly one place.

## 6. Window-scoped DQ tests

- `schema_contract`: every column in §4, exact type (DESCRIBE on-disk Delta, duckdb target).
- `not_null` on `match_id`, `map_partition`, `match_date`, `team_identity_key`;
  `unique` on `(match_id, map_partition, team_identity_key)` (window-scoped compile).
- `accepted_values` on `team_identity_status`: the 6-value enum of §5
  (silver 4 + `reconstructed_from_player_rounds` + `conflict_tick_mode`).
- `identity_canonical_coverage` on `team_hltv_id` (dim_ref dim_team, dim_key hltv_team_id):
  hltv-nonnull rate floor + dangling-id ceiling (id present but fails the dim_team join).
  **Rates-only thresholds** — re-derived from the first full-history v2 build; legacy
  references team 95.0 nonnull / 5.0 dangling-ceiling are documented, NOT copied as gates.
- `no_rejected_map_leakage` — inherited from the source fact: dim rows derive only from
  fact_team_round, which is already anti-joined against
  `dq_rejected_maps(reason='blank_clan_identity')` in int_round_base; the dim asserts the
  same windowed gold-side predicate (`gold_scope_predicate_optional`, unwindowed
  rejected-keys relation ~397 rows).
- Consistency (windowed): every row's `team_identity_key` must equal the COALESCE formula
  recomputed from its own `team_hltv_id`/`team_clan_name` (key-formula invariant — the SSOT
  guarantee made testable).
- All tests window-scoped via `gold_scope_predicate_optional`; no source-level tests.

## 7. Build-time-only logic

Computed at build (never re-derived by consumers):
- Grain collapse `GROUP BY (match_id, map_partition, team_identity_key)` over the
  fact_team_round ref.
- `team_identity_key` COALESCE derivation (formula in §4) — derived ONCE here; consumers ref.
- DD17 canonical-name chain against dim_team (join-on-id only).
- Deterministic attribute picks per group: `team_hltv_id` = MAX over the group (COALESCE'd
  upstream so the group key already segregates resolved vs unresolved; MAX is exact within
  a resolved group because the key contains the id); `team_canonical_name` /
  `team_clan_name` = `arg_max(name, round_num)` with secondary sort on the value (never
  bare `max_by`, DD17); `team_id` = `arg_min(team_id, round_num)` (first-seen side,
  diagnostic); `team_identity_status` = majority pick via `arg_max(status, cnt)` over
  per-status counts with secondary sort on the status literal (deterministic);
  match-context columns = MAX-per-column (single-valued within a match×map by int_round_base
  dedup).
- **DD13 coverage report (build artifact, NOT a DQ fail gate):** per build, emit the
  team-side identity-coverage report computed from this dim — share of
  (match, map, team_identity_key) rows with `team_hltv_id` non-null, broken down by
  `event_key` and by `team_identity_status`, written as a build artifact alongside the run.
  The fail gate is only the `identity_canonical_coverage` rates (§6); the report is
  observability (M4.2 wires it into the contract chain).

Left to catalog/consumers (DD10): every identity filter policy (C8), every aggregation,
leaderboard gates (C9), filter scopes (C10).

## 8. Absorbed spine logic

- `team_identity_key` formula: originally gold_match_team_summary.py:43-46
  (`COALESCE(CONCAT('hltv:', CAST(team_hltv_id AS varchar)), NULLIF(TRIM(team_clan_name),
  ''))`); later replaced by the map-level slot key (see §5 identity columns).
  gold_match_team_summary itself is superseded by
  fact_match_team + this dim (the stint logic lives in fact_match_team's card).
- Player-majority reconstruction + status CASE: gold_team_round_stats.py:263-312 — the
  reconstruction itself is EARNED in fact_team_round (which refs fact_player_round for the
  vote); this dim only aggregates the resulting per-round `team_hltv_id` /
  `team_identity_status` columns to map grain. Not re-derived here.
- Canonical-name chain (dim_team → match metadata → silver canonical):
  gold_team_round_stats.py:300-307 — reapplied at map grain (§4); dim_team lookup is
  join-on-id (never name-matching).
- Tick-mode conflict status vocab: gold_economy_round.py:381-431 — enum vocab only
  (see §5); the per-tick vote is NOT performed here (it needs per-tick team_states, which
  the dim never reads).
- Dropped-with-reason: any `max_by(name)` name-picking (DD17); no `team_side_first_seen`
  column (not grounded in old sources — omitted deliberately, team_id first-seen pick
  covers the diagnostic need).
