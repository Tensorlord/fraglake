# Spec card: dim_player_identity

- Target: `gold_v2.dim_player_identity` → `warehouse/gold_v2/dim_player_identity`, tag
  `gold_v2`, build layer **L3** (refs fact_player_round, L1). Python terminal model,
  ref-only; silver only inside ints — this dim touches no silver at all.
- Plan refs: §2 **DD19** (this dim — symmetric with DD7/dim_team_identity; user, 08-18),
  DD13 (identity-coverage hardening — player-side per-build coverage report), DD17
  (canonical-name dominance), DD3 (policy-neutral); absorption-map row
  "dim_player_identity | v2 ref: fact_player_round (windowed build) | light".
- Ledger refs: **C8** — the single reusable home for the player-side identity gates:
  catalog identity_policy implementations join/filter THIS dim instead of re-implementing
  unmapped-row filtering per measure.
- Absorbs: the identity COALESCE chains of
  `gold/models/marts/gold/gold_player_round_stats.py:446-461` (player_hltv_id COALESCE,
  player_canonical_name chain, clan fallback) — lifted to map grain.

Cross-cutting invariants: `_crosscutting.md` binds in full (write mechanics, policy-neutral
DD3, canonical-name dominance DD17, DuckDB dialect, DQ conventions).

## 1. Grain

One row per **distinct player observed on a map**:
`(match_id, map_partition, player_steam_id)`.
**Player side keys on steamid first** (int_intermediates §5): `player_steam_id` is the
grain key; `player_hltv_id` is an attribute that may be NULL. Built from the
fact_player_round ref, collapsed `GROUP BY (match_id, map_partition, player_steam_id)`.
`match_date` is the partition/replace key.

**WRITE-RECIPE DECISION (binding, symmetric with DD7): WINDOWED build** — identical recipe
to dim_team_identity: `require_window_dates()` → `dbt.ref('fact_player_round')` →
`registered_refs()` → `relation_to_arrow()` → `write_gold_delta(replace_predicate on
match_date window)`. NEVER full-overwrite from a windowed ref (clobber risk: a full
overwrite computed from one window's rows would clobber the rest of history). Full-history
backfill = the window walker covering all partitions, same write mode.

## 2. Sources

v2 refs ONLY:
- `fact_player_round` (the build ref — carries per player-round: `player_hltv_id`,
  `player_canonical_name`, `player_identity_status`, `player_team_hltv_id`,
  `team_canonical_name`, `player_raw_name`, `player_clan_name`, plus the shared
  match-context block incl. `match_key`, `map_name`, `event_key`, `event_name`,
  `match_date`).
- `dim_players` (platform_pg ATTACH, reused, grain `hltv_player_id`, authority column
  `canonical_nickname` — dim_players.py:126) for the DD17 canonical-name chain, the
  'mapped' class test (id present in dim), and the dangling-id DQ rate. Join-on-id only.
- `dim_team` (platform_pg ATTACH, reused) for re-validating `team_canonical_name` on
  `player_team_hltv_id` (join-on-id only; the ref already carries it, the dim re-anchors
  it so the DD17 chain does not depend on the ref's display column).

No silver, no ints, no old-gold tables.

## 3. Join graph & fan-out proof

Build side: single GROUP BY collapse over the fact_player_round ref —
`GROUP BY (match_id, map_partition, player_steam_id)` — every attribute picked by
deterministic aggregate (§7). Only joins: N:1 `dim_players` lookup on
`player_hltv_id = hltv_player_id` and N:1 `dim_team` lookup on
`player_team_hltv_id = hltv_team_id` (both dims unique per id → cannot fan out).
Output row count ≤ ref row count by construction.

The `ambiguous-name` diagnostic needs one match-grain pre-aggregation (see §7): a per-
`(match_id, player_name)` count of distinct `player_steam_id` over the ref, joined back
N:1 on match (a name with >1 steam id within the same match cannot disambiguate). This is
an internal aggregate CTE collapsed before the join — no fan-out.

Consumer side: catalog identity_policy implementations and player-grain consumers join on
`(match_id, map_partition, player_steam_id)` — **1:1** (grain uniqueness DQ-enforced, §6).
Consumers needing the key-anchored form join via `player_identity_key` from this dim rather
than re-deriving the COALESCE (SSOT, DD19). M:N joins forbidden (catalog lint R-lineage).

## 4. Column list

Types exact. No measures (dim); additivity class N/A for every column.

**Grain keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` ·
`player_steam_id BIGINT` · `match_date DATE` (partition key).

**Identity columns:**
- `player_identity_key VARCHAR` — OWNED here (SSOT, DD19), not_null:
  `COALESCE(CONCAT('hltv:', CAST(player_hltv_id AS varchar)),
  CONCAT('steam:', CAST(player_steam_id AS varchar)))`.
  Steam fallback can never fail (grain key is not_null), so the key is total — symmetric
  with the team side's clan fallback but strictly stronger.
- `player_hltv_id INTEGER` — nullable, policy-neutral (DD3): unmapped rows KEPT with NULL
  id. Dimension FK to dim_players.
- `player_canonical_name VARCHAR` — DD17 chain: `COALESCE(dim_players.canonical_nickname,
  silver-resolved player_canonical_name from the ref, NULL)` — the
  gold_player_round_stats.py:448-452 chain, reapplied at map grain.
- `identity_status VARCHAR` — the 4-class v2 enum, see §5 (G2.1: silver `needs_review`
  carried through as its own class; identity review happens upstream of silver).
- `player_team_hltv_id INTEGER` — nullable FK to dim_team (the player's team on this map).
- `team_canonical_name VARCHAR` — dim_team lookup on player_team_hltv_id (join-on-id only).
- `player_raw_name VARCHAR` — raw per-round player name, **diagnostic-only** (DD17); also
  the collision input of the 'ambiguous-name' class.
- `player_clan_name VARCHAR` — raw per-round clan name, **diagnostic-only** (DD17).

**Match context (from the ref's shared block, MAX-per-column over the group):**
`match_key BIGINT` · `map_name VARCHAR` · `event_key BIGINT` · `event_name VARCHAR`
(event columns let the DD13 coverage report slice by event).

16 columns total.

## 5. Identity status columns

`identity_status VARCHAR` — exactly one of four v2 classes per grain row
(accepted_values, §6):

- `'mapped'` — `player_hltv_id` resolved (non-null from the ref's COALESCE chain) AND
  present in dim_players (the join found the id).
- `'unmapped'` — no hltv id resolved; `player_identity_key` carries the `steam:` fallback.
- `'ambiguous-name'` — hltv id unresolved AND the raw `player_name` collides with more than
  one distinct `player_steam_id` within the same match (the name cannot disambiguate).
  **Diagnostic class, NEW in v2** — no old-gold source grounds it; it is computed at build
  (§7). Subclass of unmapped for policy purposes: `player_identity_key` is still the
  `steam:` fallback, and C8 `synthetic_fallback` treats it as unmapped.
- `'needs_review'` — **passthrough class (G2.1, user 2026-08-18)**: silver's
  `player_identity_status = 'needs_review'` is preserved verbatim instead of being folded
  into mapped/unmapped. Identity review is an upstream-of-silver concern; v2 keeps the
  signal so consumers (and the DD13 coverage report) can see exactly which rows await
  review. Policy treatment: like `unmapped` for `strict_hltv`, kept under `keep_all`;
  `synthetic_fallback` keeps the silver-resolved id when one is present.

**Silver input vocab → v2 class mapping** (silver `player_identity_status` values written
by the shared resolver, `pipeline/cs_data_pipeline/identity_resolution/constants.py:3-6`,
flowed via `COALESCE(existing, idmap.status)` in silver/pipeline/duckdb_base_pipeline.py:1115):

| Silver status (input vocab) | v2 class |
|---|---|
| `confirmed` | `mapped` (id present; still requires the dim_players join to hit, else `unmapped`) |
| `auto_confident` | `mapped` (same dim-join condition) |
| `needs_review` | `needs_review` — **passthrough (G2.1)**: silver's review-needed signal is preserved as its own class; NOT folded into mapped/unmapped |
| `unresolved` | `unmapped` (or `ambiguous-name` when the name-collision test fires) |
| NULL (no silver identity row in window) | `unmapped` / `ambiguous-name` by the same tests |

Division of labor (C8, DD19 purpose statement): this dim is the **single reusable home for
the C8 identity gates on the player side**. The policies themselves (strict_hltv /
synthetic_fallback / keep_all, per-grain defaults) are declared in the catalog per measure;
their implementations join/filter THIS dim — consumers filter unmapped rows in ONE place
instead of re-implementing per measure. The dim guarantees the filtered columns exist and
are DQ-covered; it never applies a policy itself (DD3: all rows kept).

## 6. Window-scoped DQ tests

- `schema_contract`: every column in §4, exact type (DESCRIBE on-disk Delta, duckdb target).
- `not_null` on `match_id`, `map_partition`, `player_steam_id`, `match_date`,
  `player_identity_key`; `unique` on `(match_id, map_partition, player_steam_id)`
  (window-scoped compile).
- `accepted_values` on `identity_status`: `['mapped', 'unmapped', 'ambiguous-name',
  'needs_review']`.
- `identity_canonical_coverage` on `player_hltv_id` (dim_ref dim_players, dim_key
  hltv_player_id) and on `player_team_hltv_id` (dim_ref dim_team, dim_key hltv_team_id):
  hltv-nonnull rate floor + dangling-id ceiling. **Rates-only thresholds** — re-derived
  from the first full-history v2 build; legacy references player 92.82 nonnull / 5.09
  dangling (and player-team 85.68/5.0) are documented, NOT copied as gates.
- `no_rejected_map_leakage` — inherited from the source fact (fact_player_round is already
  anti-joined in int_round_base); the dim asserts the same windowed gold-side predicate via
  `gold_scope_predicate_optional` against the unwindowed rejected-keys relation.
- Consistency (windowed): `player_identity_key` equals its COALESCE formula recomputed from
  the row's own `player_hltv_id`/`player_steam_id`; `identity_status = 'mapped'` IFF
  `player_hltv_id` non-null AND joins dim_players (the class definition made testable);
  `'needs_review'` rows are EXEMPT from that iff (passthrough — they carry whatever id
  silver resolved) but MUST match the silver source status within the window.
- All tests window-scoped via `gold_scope_predicate_optional`; no source-level tests.

## 7. Build-time-only logic

Computed at build (never re-derived by consumers):
- Grain collapse `GROUP BY (match_id, map_partition, player_steam_id)` over the
  fact_player_round ref.
- `player_identity_key` COALESCE derivation (§4) — derived ONCE here; consumers ref.
- DD17 canonical-name chain against dim_players (join-on-id only).
- Deterministic attribute picks per group: `player_hltv_id` = MAX over the group (steam id
  already segregates the group; the ref's per-round hltv id for one steam id is single-
  valued in practice — MAX is the deterministic pick, and a within-group multi-id conflict
  surfaces as a dangling/coverage anomaly, not a silent coin-flip); `player_canonical_name`
  / `player_raw_name` / `player_clan_name` / `team_canonical_name` = `arg_max(value,
  round_num)` with secondary sort on the value (never bare `max_by`, DD17);
  `player_team_hltv_id` = MAX (mid-map roster moves are not modeled — documented
  simplification); match-context columns = MAX-per-column.
- `ambiguous-name` detection: pre-aggregate over the ref — per `(match_id, player_name)`
  count distinct `player_steam_id`; the class fires when the row is unmapped AND its raw
  name's match-level count > 1. Names NULL/blank never collide (excluded from the count).
- **DD13 coverage report (build artifact, NOT a DQ fail gate):** per build, emit the
  player-side identity-coverage report from this dim — share of
  (match, map, player) rows `mapped`, broken down by `event_key` and by `identity_status`
  (so `ambiguous-name` is visible as its own slice), same artifact pattern as the team side
  (dim_team_identity §7). The fail gate is only the `identity_canonical_coverage` rates
  (§6); the report is observability (M4.2).

Left to catalog/consumers (DD10): every identity filter policy (C8 — implemented against
this dim), every aggregation, leaderboard gates (C9), filter scopes (C10).

## 8. Absorbed spine logic

- Player identity COALESCE chains: gold_player_round_stats.py:446-461 —
  `player_hltv_id = COALESCE(pis.player_hltv_id, pp.player_hltv_id)` (the resolution itself
  is EARNED in fact_player_round / int_player_round_identity; this dim aggregates the
  result to map grain, it does not re-run the chain), `player_canonical_name =
  COALESCE(dim_players.canonical_nickname, silver canonical, NULL)` (reapplied here per
  §4), clan fallback `COALESCE(NULLIF(TRIM(clan),''), match-grain clan)` (the ref's
  `player_clan_name` already embeds it; the dim picks deterministically across rounds).
- Silver status passthrough: the ref's `player_identity_status` (silver enum) is the INPUT
  vocab mapped into the v2 3-class enum per §5 — the mapping is new at this dim.
- Dropped-with-reason: the silver 4-value status enum as a passthrough column (replaced by
  the 3-class v2 enum — input vocab documented in §5, not carried as a second column; if
  consumers need `needs_review` fidelity, that is the open QUESTION); any `max_by(name)`
  name-picking (DD17); the old duplicate `clan_name` twin (already dropped at
  fact_player_round).
