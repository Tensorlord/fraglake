# Spec card: fact_clutch

- Target: `gold_v2.fact_clutch` → `warehouse/gold_v2/fact_clutch`, tag `gold_v2`,
  build layer **L1**. Python terminal model, ref-only (v2 ints + dims + mart-local scoped
  ints); silver only inside ints.
- Plan refs: absorption-map row `fact_clutch` (silver: kill_events, round_events,
  economy_events, damage_events, flash_events, player_states + dims; "running-deaths state
  machine, roster UNION, clutch detection", effort moderate-heavy); DD2, DD3, DD13, DD16,
  DD17.
- Ledger refs: C8 (event/player measures default identity_policy = synthetic_fallback),
  C9 (leaderboard resolved-identity gate is a catalog `having_floor {require_resolved}`
  property, NOT a mart filter).
- Absorbs: `gold/models/marts/gold/gold_clutch_events.py` (362 ln) +
  `gold_clutch_events_base_rounds.sql` (41 ln) + `gold_clutch_events_roster.sql` (162 ln);
  the old per-model `player_identity` / `player_team_identity` CTEs and the base_rounds
  sibling are superseded by the int set (see §8). Old schema contract:
  `schema_combat_utility.yml:282-415`.

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, event-state routing, DuckDB
dialect, shared 11-col match-context block with `match_datetime` plain TIMESTAMP).

## 1. Grain

One row per **(match_id, map_partition, round_num, clutch_team_id, clutch start event)** =
a 1vN clutch opportunity. Both sides can clutch in one round (two rows max per round:
a side's cumulative death count is monotone, so it crosses to exactly 4 at most once →
**(match_id, map_partition, round_num, clutch_team_id) is already unique**; the
start-event qualifier pins the detecting kill). `clutch_stage_number BIGINT` sequences the
opportunities within a round by start tick (ROW_NUMBER per round ORDER BY
clutch_start_tick, event_idx, clutch_team_id — gold_clutch_events.py:306-309). The
opportunity has no explicit end event — it ends at round end (outcome carried via
`clutch_win`). `match_date` is the partition/replace key.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context + `winner_team_id`, `winner_team`,
`round_end_reason_name`) · `int_run_scope` · `int_kills_clean` (state-machine kill stream
+ roster kill branches) · `int_team_round_state` (buy type of the clutching team, via `gold_pipeline/buy_type.py`) · `int_player_round_identity` (the single scoped player_states
read — REPLACES BOTH old CTEs `player_team_identity` (:225-240) and `player_identity`
(:241-258)) · `int_map_non_players` (silver non-players of the map: see the roster
rule in §3) · `dim_players`, `dim_team` (platform_pg ATTACH, reused dims).
Mart-local scoped ints (silver direct, first-CTE `gold_scope_predicate`, ref int_run_scope):
`int_clutch_damage_events_scoped.sql` ← silver.damage_events (identity sets + `health_damage`) ·
`int_clutch_flash_events_scoped.sql` ← silver.flash_events ·
`int_clutch_economy_events_scoped.sql` ← silver.economy_events (roster branches only).
The **named roster stays mart-side**: `int_players_in_round` is keys-only and carries no
names/teams (int_intermediates §4 note), so the 7-branch named roster UNION is rebuilt
mart-side over int_kills_clean + these scoped ints (see §8 for the branch disposition).
Silver tables covered per absorption map: kill_events, round_events, economy_events,
damage_events, flash_events, player_states — all reached through the ints above.

## 3. Join graph & fan-out proof

Driving set: the state machine over `int_kills_clean` (below) → `clutch_starts`, one row
per (round, clutch_team_id) crossing event by construction (monotone death counts).
- Roster: 7-branch `UNION ALL` (kill killer/victim from int_kills_clean; economy player;
  damage attacker/victim; flash flasher/flashed) filtered `team_id IN (2,3)` and
  steam_id non-null, then `GROUP BY (match_id, map_partition, round_num, player_steam_id)`
  with MAX per attribute — M:1 collapsed by aggregation → **1:1** per (round, steam)
  (gold_clutch_events_roster.sql:13-162). Silver non-players: an id listed in
  `int_map_non_players` is kept only in a round where he acts — a kill, a death, an assist, or
  non-zero damage dealt to or taken from another player — the `fact_player_round` rule, one
  definition in `gold_pipeline/non_players.py` (filter-only, no fan-out). Silver writes economy
  rows for a coach in every round, which made him an alive candidate (never killed) of every
  clutch of his side: 58 rows of the week 2026-03-30..04-05 had him as clutcher, all unresolved.
  Clutch starts and `opponents_alive` come from the kill stream alone, so the rule removes no
  row and does not change the 1vX count; a clutch with a flagged candidate gets its clutcher
  columns recomputed without him (the last player alive, or the team default).
- `team_deaths_by_event`: ordered_kills ⋈ clutch_starts on round keys +
  `victim_team_id = clutch_team_id AND event_idx <= start event_idx`, GROUP BY to distinct
  victims — aggregation-internal, anti-joined (NOT EXISTS) against the roster in
  `alive_candidates` → filter-only, no fan-out (:141-157, :189-198).
- `alive_candidates`: clutch_starts ⋈ roster on (round keys + team_id) minus dead players —
  1:N candidate rows, collapsed by `ROW_NUMBER() ... ORDER BY player_steam_id` keep rank 1
  (`resolved_alive_candidate`, :200-208) → **1:1** per clutch start; resolution valid only
  when `alive_candidate_count = 1` (`clutcher_player_resolved`, :281).
- `team_defaults`: roster ROW_NUMBER per (round, team_id) ORDER BY player_steam_id keep
  rank 1 (:209-224) → 1:1 LEFT fallback in `clutch_events_resolved` (:287-289).
- `int_round_base` on round keys — **1:1** INNER (:324-327).
- `int_player_round_identity` once on (round keys + resolved player_steam_id) — 1:1 LEFT
  (replaces the two old player_states CTEs).
- `dim_players` on `player_hltv_id = hltv_player_id` — 1:1 LEFT.
- `dim_team` on `player_team_hltv_id = hltv_team_id` — 1:1 LEFT (join-on-id only).

No M:N survives to the output; every 1:N (candidates, deaths) is collapsed by rank or
aggregation before the final select.

## 4. Column list

Types per old `schema_combat_utility.yml:293-331` contract; `match_datetime` standardized
to plain `TIMESTAMP` (cross-cutting). Additivity class given for every measure.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`match_date DATE` (partition key) · `clutch_team_id INTEGER` (2=T, 3=CT) ·
`clutch_stage_number BIGINT` (per-round sequence, see §1) · `player_steam_id BIGINT`
(resolved clutcher or team-default fallback; old final filter
`player_steam_id IS NOT NULL` kept, :342).

**Match context (11 cols, from int_round_base — see _crosscutting.md):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Clutcher identity block:**
- `player_name VARCHAR` — roster MAX-picked raw name, **diagnostic-only** (DD17; the
  roster name-pick is a raw-name display fallback, never the display identity).
- `player_hltv_id INTEGER` — COALESCE(int_player_round_identity.player_hltv_id,
  roster.player_hltv_id) (v2 change vs old — old used roster-only; see §8). FK dim_players.
- `player_canonical_name VARCHAR` — **canonical-name dominance (DD17):**
  COALESCE(dim_players.canonical_nickname,
  int_player_round_identity.player_canonical_name, NULL) (:300 pattern).
- `player_identity_status VARCHAR` — silver-resolver status from int_player_round_identity
  (see §5).
- `player_team_hltv_id INTEGER` — from int_player_round_identity (lineage:
  old `player_team_identity` CTE :225-240). FK dim_team.
- `team_canonical_name VARCHAR` — dim_team lookup on player_team_hltv_id (:303).
- `player_team_id INTEGER` — COALESCE(candidate team_id, team_default team_id,
  clutch_team_id) (:278).
- `player_side VARCHAR` — resolved clutcher side label from the roster `team` string with
  clutch_team_side fallback (:279); enum ['CT','T','Unassigned','Spectator'].
- `player_clan_name VARCHAR` — raw diagnostic (DD17). **The old duplicate twin `clan_name`
  is DROPPED** (old yml contract :318-319 carried both; the deprecation note "Legacy
  resolved clutcher display clan/team name. Use player_clan_name in new consumers." is at
  yml:395-396; documented drop, not silent).
- `clutch_team_side VARCHAR` — 'CT'/'T' literal from the state machine (:118, :135).

**Buy type:** `clutch_team_own_buy_type VARCHAR` — C3 equipment-state axis B of the clutching team (`clutch_team_id`; = the player's team on every row), same value as `fact_team_round.own_buy_type`; accepted_values `['eco','force','full','unknown']`, never NULL. LEFT JOIN on the full team-round key `(match_id, map_partition, round_num, team_id)` where `team_id` is the side id (2 = T, 3 = CT) of the team whose buy type is wanted: 1:1 (the right side is unique on that key), never a round-only join (two team rows per round would double the rows). A side id outside {2, 3} or a missing team-round row gives `'unknown'`.

**Clutch-start timing (non-additive event attributes; self-computed from kill events —
see §8 note on plant timing):** `clutch_start_tick BIGINT` · `clutch_start_game_time
DOUBLE` · `clutch_start_round_time_from_freeze_end DOUBLE` (NULL when the detecting kill
lacked freeze-relative timing — row kept, DD3).

**Situation attributes (non-additive at event grain):** `opponents_alive BIGINT` — clamped
≥1: `CASE WHEN (5 - opponent_deaths) < 1 THEN 1 ELSE (5 - opponent_deaths) END` (:119,
:136) · `clutch_state_label VARCHAR` — `CONCAT('1v', opponents_alive)`, accepted_values
['1v1','1v2','1v3','1v4','1v5'] (:313) · `opponent_team_id INTEGER` — 2↔3 flip (:314) ·
`opponent_side VARCHAR` — 'CT'/'T'/'Unknown' (:315) · `winner_team_id INTEGER` (from
int_round_base) · `round_end_reason_name VARCHAR` (from int_round_base).

**Measures (INTEGER 0/1 flags, additive as sums):** `clutch_win` — 1 when
`winner_team_id = clutch_team_id`, fallback `winner_team_id IS NULL AND
UPPER(COALESCE(winner_team,'')) = clutch_team_side` (:317-321) ·
`clutcher_player_resolved` — 1 only when exactly one alive candidate at the start event
(`alive_candidate_count = 1`, :281); 0 rows carry the team-default identity fallback.

## 5. Identity status columns

- `player_identity_status`: silver-resolver status passthrough (MAX per round) from
  `int_player_round_identity` — the single scoped read of the 20.3 GB player_states; both
  old per-model CTEs (`player_team_identity` :225-240, `player_identity` :241-258) are
  replaced. Enum per silver (mapped/unmapped family, enumerated in the dim_player_identity
  card).
- Policy-neutral (DD3): rows with unresolved clutcher identity are KEPT
  (`clutcher_player_resolved = 0`, `player_hltv_id` possibly NULL). C8 default
  identity_policy for measures over this fact: `synthetic_fallback` (catalog-declared).
  C9: the leaderboard resolved-identity gate (`clutcher_player_resolved = 1` +
  HAVING count >= 5, clutch.md:138-151 lineage) is a catalog `having_floor
  {require_resolved, min_rounds, limit}` measure property — **never a mart filter**.
- Canonical-name dominance (DD17): `player_canonical_name` / `team_canonical_name` are the
  only display names; `player_name` / `player_clan_name` diagnostic-only. The roster
  `MAX(player_name)` pick is raw-diagnostic by construction.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage` (windowed gold-side predicate via `gold_scope_predicate_optional`).
- `accepted_values` on `clutch_team_own_buy_type` ['eco','force','full','unknown'] and a windowed `no_rows_where` that none is NULL (axis B is never NULL).
- Column-level: `not_null` on `match_id`, `map_partition`, `round_num`, `match_date`,
  `clutch_team_id`, `clutch_stage_number`, `player_steam_id`, `clutch_team_side`,
  `opponents_alive`, `clutch_state_label`, `clutch_win`, `clutcher_player_resolved`;
  `unique` on (`match_id`, `map_partition`, `round_num`, `clutch_team_id`) and on
  (`match_id`, `map_partition`, `round_num`, `clutch_stage_number`); `accepted_values` on
  `player_side` ['CT','T','Unassigned','Spectator'], `clutch_team_side` ['CT','T'],
  `opponent_side` ['CT','T','Unknown'], `clutch_state_label` ['1v1','1v2','1v3','1v4','1v5'],
  `clutch_team_id` [2,3], `opponent_team_id` [2,3], `clutch_win` [0,1],
  `clutcher_player_resolved` [0,1].
- `identity_canonical_coverage` on `player_hltv_id` (dim_ref dim_players, dim_key
  hltv_player_id) and on `player_team_hltv_id`, `team1_hltv_id`, `team2_hltv_id`
  (dim_ref dim_team, dim_key hltv_team_id) — **rates-only thresholds, re-derived from the
  first full-history v2 build** (legacy references: player θ_nonnull 92.7 / θ_dangling
  5.09; match-level 95.0/5.0 — NOT copied as gates until re-measured).
- Consistency (windowed): `clutch_state_label = CONCAT('1v', CAST(opponents_alive AS
  varchar))`; `opponents_alive BETWEEN 1 AND 5`; `opponent_team_id = 5 - clutch_team_id`;
  `clutch_win = 1` implies `winner_team_id = clutch_team_id` OR winner-team fallback fired;
  per round at most one row per `clutch_team_id` (monotone crossing proof, §1).
- All tests window-scoped; no source-level tests.

## 7. Build-time-only logic

Computed at build: the named 7-branch roster (MAX per attribute), the running-deaths
state machine (ordered_kills → running_deaths → deaths_with_prev → clutch_starts, §8),
death-count crossing detection, `opponents_alive` clamp + `clutch_state_label`,
alive-candidate set difference + deterministic steam_id ranking, single-candidate
resolution + team-default fallback COALESCE chain, `clutch_stage_number` sequencing,
opponent flip, `clutch_win` outcome join (winner_team_id with winner_team string
fallback), identity COALESCE chains, dim joins.
Left to catalog/consumers (DD10): clutch win rate (sum(clutch_win)÷count, NULLIF-guarded
N2), 1vN-bucket splits over clutch_state_label, attempts/conversion per player (C8
synthetic_fallback identity policy), **C9 leaderboard gates** (`having_floor
{min_rounds, require_resolved: clutcher_player_resolved = 1, limit}` — declared measure
properties, never hardcoded in consumers), filter scopes (C10), and any plant-timing
context for clutches (catalog-side join, §8).

## 8. Absorbed spine logic

From `gold_clutch_events.py` (state machine preserved EXACTLY): kills_clean extra filters
beyond base hygiene (:59-61: tick NOT NULL, victim_steam_id NOT NULL, victim_team_id IN
(2,3)) — kept mart-side on top of int_kills_clean; ordered_kills deterministic `event_idx`
(:67-79, ORDER BY tick, kill_event_key, killer, victim); running_deaths cumulative
per-side SUM windows (:80-94); deaths_with_prev LAG prev counts (:95-107); clutch START =
kill event where a side's death count crosses to EXACTLY 4 (`t_deaths = 4 AND
prev_t_deaths < 4` / mirror for CT, :108-140; team_id 2=T, 3=CT); no explicit end —
opportunity ends at round end; team_deaths_by_event (:141-157); alive_candidates
(:158-199, roster minus deaths-up-to-start, ranked by steam_id);
resolved_alive_candidate rank 1 (:200-208); team_default_candidates/team_defaults
(:209-224, lowest steam_id of the team roster); clutch_events_resolved COALESCE chain +
`clutcher_player_resolved` (:269-290); final select incl. clutch_stage_number sequencing
(:306-309), opponent flip (:314-315), clutch_win with winner_team string fallback
(:317-321), `player_steam_id IS NOT NULL` final filter (:342).
From `gold_clutch_events_base_rounds.sql` (whole file) → `int_round_base` (absorbed;
winner_team_id / winner_team / round_end_reason_name now come from the int).
From `gold_clutch_events_roster.sql` (7-branch UNION ALL, :23-162) → mart-side rebuild:
kill killer/victim branches read `int_kills_clean`; economy/damage/flash branches read the
mart-local scoped ints (`int_clutch_economy_events_scoped.sql`,
`int_clutch_damage_events_scoped.sql`, `int_clutch_flash_events_scoped.sql`); the
`team_id IN (2,3)` + steam-non-null filters and MAX-per-(round, steam) aggregation are
preserved. **Doc discrepancy (noted, not silent):** plan §4 says "6-source roster UNION";
the actual file has **7 branches over 4 silver tables** — 7 is authoritative.
**CHANGE vs old gold (documented, not silent):** (a) the roster kill branches now inherit
the int_kills_clean hygiene filter (old roster read raw stg_silver_kill_events with only
team/steam filters — suicides/team-kills/WORLD/r1-knife rows could add a player to the
roster; in v2 they cannot). Edge-case impact: a player whose ONLY round footprint was an
excluded kill row drops from the roster, which can shift alive-candidate/team-default
resolution — population delta classified under M4.3. (b) `player_hltv_id` becomes
COALESCE(int_player_round_identity.player_hltv_id, roster.player_hltv_id) — the old model
used the roster MAX only; the identity int is the v2-standard first source (hub fact
pattern). (c) old duplicate `clan_name` twin dropped (deprecation note at old
yml:395-396 in favor of player_clan_name). (d) identity source: the two per-model
player_states CTEs (:225-258) → `int_player_round_identity` single scoped read.
(e) `clutch_team_id INTEGER` ADDED as an output key (2=T, 3=CT) — old gold computed it in
clutch_starts (:117, :134) but never projected it (absent from the final SELECT,
gold_clutch_events.py:292-322, and from the old contract, yml:293-331); v2 surfaces it
because it is part of the grain and the uniqueness contract (§1, §6).
**Not absorbed (documented):** plant/first-contact timing atoms from
gold_round_timeline_summary are NOT absorbed here — plant-timing context for clutches is a
catalog-side join to fact_team_round / int_round_base, not a column on this fact.
Column count: 39 (39 old yml columns minus the dropped `clan_name` twin, plus the new
`clutch_team_id` output key — §4, §8 change (e)).
