# gold v2 spec cards — cross-cutting invariants (binding on every card)

Plan: `<scratch>/semantic-layer-model-plan.md` v3 (§2 DD1–DD19, §4 absorption map).
Ledger: `<scratch>/kpi-conflicts-ledger.md` §C (C1–C11).
Every card in this directory inherits ALL rules below; cards only repeat the rules that
need card-specific parameters.

## Write & build mechanics (all marts)

- Target relation: `warehouse/gold_v2/<name>` (parallel prefix, DD18), tag `gold_v2`,
  Delta partitioned by `match_date`. Old `warehouse/gold/` is FROZEN — never read, never written.
- Terminal models are **python, ref-only**: `require_window_dates()` (env `DBT_WINDOW_START_DATE`/
  `DBT_WINDOW_END_DATE`, `model_bootstrap.py:38-96`) → `_refs = dbt.ref()` to v2 ints/dims/targets
  ONLY → `registered_refs()` → `relation_to_arrow()` → `write_gold_delta(replace_predicate =
  "match_date >= DATE '<start>' AND match_date <= DATE '<end>'")` (`delta_writer.py:239-301`).
  Window re-runs are idempotent (delete-window-then-append via predicate overwrite).
- **Silver is touched ONLY inside `int_*` SQL intermediates** via `source('silver_window', …)` +
  `gold_scope_predicate` (DD16). Never hand-inline `delta_scan` strings. Mart-local scoped reads
  that no shared int covers (e.g. damage/flash/economy/grenade/weapon_fire event scans, position
  sampling) live in mart-local sibling SQL intermediates named `int_<mart>_<source>_scoped.sql`
  following every int rule below (base_rounds sibling pattern, plan §4). The few gold_v2 data
  tests that read silver (`dq_kills_before_live_start`, `dq_map_partition_within_best_of`) read the
  same `silver_window` relations with `gold_scope_predicate` (the window is required); a test
  tagged gold_v2 never reads the `silver` source.
- **`held_maps` is the one deliberate exception** to the two rules above. It lists every held map of the
  lake (a map of a match with a player who has no HLTV identity), not a window: the python terminal
  has no `ref()` and reads the `unresolved_player` rows of silver `dq_rejected_maps` itself, from the
  lake, when it writes (`gold_pipeline/held_maps.py`, a `delta_scan` of the `silver_delta_path`). It
  takes no window predicate and replaces the whole table (`delta_writer.replace_gold_table`). Its
  tests (`schema_held_maps.yml`) are `schema_contract` and unscoped `not_null` on the table itself:
  no window scope and no leakage test, since a listed map may also be rejected for another reason.
- DuckDB dialect: `arg_max`/`arg_min` (NOT `max_by`/`min_by`), `sha256` returns lowercase hex,
  `CAST(... AS DOUBLE)` before any division. With `DBT_THREADS` above 1 models run concurrently:
  each terminal writes its own table (its own `model_name`, so its own write lock) and no two
  python models register relations under the same prefix.
- Explicit OVH bucket defaults (DD18) — v2 must not inherit the repo's MinIO defaults.

## Partition pruning — pushdown invariant

`gold_scope_predicate('<alias>')` (`gold/macros/gold_scope_predicate.sql:9-28`) goes in the
**FIRST CTE of every int that touches a heavy silver table** (player_states 20.3 GB / 562M rows,
player/team_event_states, all event tables). It renders
`match_date >= DATE '<window_start>' AND match_date <= DATE '<window_end>'` (+ optional `match_id` /
`map_partition` var literals). The ints read the local `silver_window` slice, which the prefetch has
already limited to the window (the lake's partition pruning happens there); the predicate keeps each
int scoped to the run's window. `player_states`/`team_states`/`event_states` projections must
stay pure projections for pushdown (staging header rule carries over).

## Event-state routing (NOT a date threshold)

`player_event_states` / `team_event_states` / `event_index`: first partition **2026-02-26**,
data hole **02-27..03-16**, continuous coverage from **2026-03-17** (`EVENT_STATE_BOUNDARY`,
`gold_metrics.py:112`; verified vs live silver 08-18). Routing is **per match-map via
`silver.event_state_availability`** (`int_round_capture_status`): rounds on maps with capture
use exact event-states; rounds without fall back to sampled `player_states`/`team_states` per
the contract in the int card. Never gate on `match_date >= '2026-03-17'` — that misroutes the
02-26 partition and the hole.

## kill_event_key caveat

`kill_event_key = sha256(concat_ws('|', CAST(tick AS varchar), CAST(match_id AS varchar),
CAST(map_partition AS varchar), COALESCE(CAST(killer_steam_id AS varchar), ''),
COALESCE(CAST(victim_steam_id AS varchar), '')))` — derived ONCE in `int_kills_clean`.
DuckDB `sha256(varchar)` returns **lowercase** hex; Trino `to_hex(sha256(...))` was UPPERCASE.
Safe only because partitions recompute wholesale — never join DuckDB-written keys to Trino-era rows.

## Policy-neutral facts (DD3) + identity (DD13/DD17, C8)

- Facts keep ALL rows; identity resolution state is carried as **columns** (`*_hltv_id`,
  `*_identity_status`, `*_canonical_name`); filtering policies live in the catalog per measure
  (C8 defaults: `strict_hltv` for team/role measures, `synthetic_fallback` for event/player
  measures, `keep_all` for map-outcome).
- **Canonical-name dominance (DD17):** display names come from identity resolution only —
  `dim_players.canonical_nickname` / `dim_team.canonical_team_name` first, then silver-resolved
  canonical (`player_canonical_name` / `team_canonical_name`). Raw per-round names
  (`player_raw_name`, `clan_name`) are **diagnostic-only**. The legacy `max_by(name)` pattern
  does NOT carry over; where a raw-name display is unavoidable use `arg_max(name, tick)` with a
  deterministic secondary sort.
- Reused dims (untouched, platform_pg Postgres ATTACH): `dim_players` (grain `hltv_player_id`),
  `dim_team` (grain `hltv_team_id`), `dim_team_rank_asof` (open interval `[valid_from, valid_to)`
  bridge, `rank_tier` graduated band). DD4: `team_tier` is a graduated_band as-of dimension and
  `team_world_rank` a non-additive attribute, baked at build via as-of join on `match_date`
  where a card lists them. `dim_team_rank_asof` is a registered catalog dim (card:
  `dim_team_rank_asof.md`); the band is filterable on that dim only (lint R10), never on the facts.

## Atoms only (DD2)

Marts store atoms — **no rates/ratios/averages**; averages are stored as sum+count pairs and the
division is a catalog metric (N2: identical-population numerator/denominator, NULLIF-guarded).
Per-row non-additive values that exist only at the mart's finest grain (e.g. per-map `kdr_ratio`
feeding the C5 dispersion family, per-pair `time_to_trade_seconds`) are stored as **non-additive
measures** with an explicit definition; every legacy special-case baked into them
(e.g. deaths=0 → kdr=kills) is dropped and becomes a catalog policy.

## Shared match-context block

Every round-grain fact carries the same match-context columns from `int_round_base`
(silver `match_metadata` MAX-per-column dedup over `GROUP BY (match_id, map_partition)`):
`match_key BIGINT, match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT,
event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`. v2 standardizes `match_datetime` as plain
`TIMESTAMP` (legacy yml said `TIMESTAMP WITH TIME ZONE` but every model casts plain — the legacy
contract, not the code, was wrong).

## DQ conventions (window-scoped, plan §4 + M2 recipe step 4)

- Every target: `schema_contract` (every column, exact type — DESCRIBEs the on-disk Delta,
  duckdb target only), `no_rejected_map_leakage_windowed` (both sides windowed via
  `gold_scope_predicate`; the rejected-keys relation `int_rejected_map_keys`
  (silver rejection reasons `blank_clan_identity`, `partition_out_of_range`, `no_usable_round`, `foreign_demo`, `overlapping_recordings`, `no_state_tables`, `duplicate_recording`, `mislabelled_map_name` and `mislabelled_player_side`, plus maps with
  `round_events.map_incomplete`; `unresolved_player` is not one of them: a held match is published) holds the rejected maps of the window only: every map has
  one `match_date`, so it equals the legacy unwindowed `gold_rejected_maps_keys` restricted
  to the window), column-level
  `not_null` / `accepted_values`, and `identity_canonical_coverage` (rates-only thresholds,
  never row counts) where the card carries hltv ids.
- **Tests MUST be window-scoped** — source-level tests compile to unpartitioned full scans and
  are rejected. v2 DQ suite runs separately from the frozen legacy baseline (PASS=415/WARN=4
  stays the legacy reference).
- Rejected and incomplete maps anti-join: `NOT EXISTS` on `(match_id, map_partition)` against
  `int_rejected_map_keys`, applied in `int_round_base` so every mart inherits it.

## Known structural caveats to restate where relevant

- `fact_trade`: kills with NULL `round_time_from_freeze_end` are excluded from pairing entirely
  — missingness is MNAR (concentrated in early coverage); carry the note in the card's DQ and
  catalog caveats.
- `fact_position_sample`: no structural floor. Silver fills `player_states` round
  time from bronze `team_states`, so pre-2026-02-17 dates carry rows; the former floor test is
  removed.
- N1: `maps_played = count(distinct cast(match_id as varchar) || '-' || cast(map_partition as
  varchar))` — catalog-level convention, never `count(distinct map_partition)`.
- Legacy trade-window asymmetry to resolve at build (see fact_trade card): old gold used 5s on
  the player side (`got_traded`) and 15s on the team side (`trade_kills`); DD11/C4 fix the
  canonical window at **5s, declared catalog constant**.

## G2 resolutions (user adjudication, 2026-08-18)

Gate G2 passed with 9/9 questions resolved. Folded into the cards as follows:

1. **dim_player_identity enum = 4 classes** — silver `needs_review` is a passthrough class
   (identity review belongs upstream of silver). Data behind the call (2,125,533 grain rows,
   frozen old gold window): confirmed 96.62%, needs_review 3.22% (68,421 rows — ~97% of the
   unmapped mass), unresolved 0.09%, none 0.07%. Monthly unmapped split: Jan 4.6%, Feb 3.1%,
   Mar 3.1%, Apr 5.4%, May 1.2% (Q6 estimate).
2. Clutch-roster kill branches inherit `int_kills_clean` hygiene (fact_clutch).
3. fact_clutch `player_hltv_id = COALESCE(int_player_round_identity, roster MAX)` — OK.
4. fact_trade `death_event_key` uniqueness carve-out retired — column-level `unique` restored.
5. dim_team_identity `conflict_tick_mode` conditional on a team fact emitting it — OK.
6. Pistol side-flip confirmed at build; ≤5 roster expectation kept. Measured on frozen old
   gold (39,502 pistol-team rosters, rounds 1/13): 36,785 (93.1%) have exactly 5 players;
   under-5 = 440 (1.1%, ghost-row effect); anomaly: 1,113 rosters (2.8%) have exactly 10 rows
   (team-attribution duplication) — added to the first-build check list.
7. `team_side` accepted_values `['CT','T']` confirmed — unassigned rows must not survive
   `int_team_round_state`.
8. `approximated_*_team_state_tick` columns KEPT — they are the only tick source before the
   event-state boundary 2026-03-17 (`EVENT_STATE_BOUNDARY`, gold_metrics.py:112).
9. `buy_type` = equipment-value CASE (ratified): derived from what the player's carried
   equipment costs at freeze end, NOT from money spent — money is pocket cash; drops/gifts
   change equipment value without a purchase.
