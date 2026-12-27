# Spec card: fact_player_round ★ hub

- Target: `gold_v2.fact_player_round` → `warehouse/gold_v2/fact_player_round`, tag `gold_v2`,
  build layer **L1**. Python terminal model, ref-only (v2 ints + dims); silver only inside ints.
- Plan refs: absorption-map row 1 ("everything from gold_player_round_stats (574ln + 10 ints)
  + utility merge + got_traded atom + tier bake", effort heavy); DD2, DD3, DD4, DD13, DD16,
  DD17, DD19 (this fact is the build source of dim_player_identity).
- Ledger refs: N3 (has_multikill derived ONCE here at player-round grain; team views aggregate
  max→count — preserve the split), N5 (rating_proxy is catalog-side from these atoms),
  C8 (player/event measures default identity_policy = synthetic_fallback),
  C5 (kdr atoms sourced from here via fact_match_player).
- Absorbs: `gold/models/marts/gold/gold_player_round_stats.py` (574 ln) + its 10 sibling SQLs
  (now ints, see `int_intermediates.md`) + the player-round-grain columns of
  `gold_utility_impact.py` (utility merge) + the DD4 tier bake (new at mart level; old gold
  baked tier only in Evidence views).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, event-state routing, DuckDB
dialect).

## 1. Grain

One row per **player per round**: `(match_id, map_partition, round_num, player_steam_id)`.
The roster is the union, for every round, of `int_players_in_round`
(any observed event role) and the players with `int_player_round_identity.has_live_sample` (a
live `player_states` sample in the round: side 2 or 3, neither post-round nor in an aborted
instance) AND `is_armed_alive_in_live_sample_on_map` (alive with a non-blank `active_weapon` at a
live sample in ANY round of the map). A passive player (alive and armed, no event) is a member; so is a player
dead at every live sample of the round with no event, because he is alive and armed elsewhere on
the map; a coach or observer listed only in `player_event_states` and never alive and armed at a
live sample of the map is not (CS2 reports a coach alive at a few freeze-time samples, never with
a weapon in hand; the
earlier boundary-state union is replaced by this rule). Silver non-players: an id
that silver `player_event_states` flags `is_non_player = true` on the map (`int_map_non_players`)
is dropped from the passive branch, and stays as an event actor only in a round where he has a
kill, a death, an assist, or non-zero damage dealt to or taken from another player (attacker and
victim known and different; silver writes self-damage rows, weapon World,
C4 or the coach's own pistol, 0 or 100 damage, with a coach as attacker and victim, and these
alone made him an event actor; World damage or a flash alone does not keep him either; rule in
`gold_pipeline/non_players.py`, shared with `fact_clutch`). A flagged id with a death stays, so
team and player death totals agree (on 2026-12-03 data: 1,255 rows of flagged ids, one of them a
death).
NULL (unknown) and false flag nobody; a map without `player_event_states` rows has no flag and
keeps the roster the armed-alive rule gives. The steam id plays no part: a bot that holds a slot
(steam id 0) is a member when alive, and the ghost-row filter drops it when it has no identity
and no activity. The old model's final filter dropping ghost rows with no
identity AND no activity carries over (`gold_player_round_stats.py:548-560`) and applies to
the whole roster; its clan signal is the player_profile clan or, for a player with a kill, death, assist or dealt damage (the activity this filter
counts) in ANY round of the map, the `player_states` clan of the map, so an
unresolved passive round of an active player stays. A player with none of these anywhere on the
map (a stand-in that stands armed at one spot and is only shot at or flashed, an idle bot with a
clan) stays a ghost row whatever his clan. Pinned by `gold/tests/test_gold_v2_player_round_roster.py`. `match_date` is the partition/replace key.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context + freeze markers) · `int_run_scope` ·
`int_kills_clean` · `int_player_round_identity` (the single scoped player_states read) ·
`int_round_capture_status` · `int_players_in_round` + the live-sample flags of `int_player_round_identity` (driving roster) ·
`int_map_non_players` (silver non-players, dropped from the passive roster branch, and from the event actors of a round without a kill, death, assist or non-zero damage with another player) ·
`int_player_round_state` (exact start/end states) · `int_team_round_state` (buy type, via `gold_pipeline/buy_type.py`) · `dim_players`, `dim_team`,
`dim_team_rank_asof` (platform_pg ATTACH, reused dims).
Mart-local scoped ints (silver direct, first-CTE `gold_scope_predicate`, ref int_run_scope):
`int_player_round_damage_events_scoped.sql` ← silver.damage_events ·
`int_player_round_flash_events_scoped.sql` ← silver.flash_events ·
`int_player_round_economy_events_scoped.sql` ← silver.economy_events (player_profile only; no
roster contribution) · `int_player_round_grenade_events_scoped.sql` ←
silver.grenade_events (utility merge).
Silver tables covered per absorption map: round_events, kill_events, damage_events,
flash_events, economy_events, freeze_events, grenade_events, player_states,
player_event_states, event_state_availability — all reached through the ints above.

## 3. Join graph & fan-out proof

Driving set: the roster of section 1 (a DISTINCT union, unique per grain key) INNER JOIN `int_round_base` on
round keys — **1:1** per round (int_round_base unique per round; rejected maps already removed).
Then all LEFT JOINs onto the roster×round:
- `int_player_round_identity` on (round keys + player_steam_id) — 1:1 (GROUP BY'd int).
- `int_player_round_state` on same — 1:1 (rn=1 dedup; absent when capture unavailable).
- `int_round_capture_status` on round keys — N:1 (round grain), cannot fan out.
- Team-round buy type, twice (own side, opposing side `5 - side`): LEFT JOIN on the full team-round key `(match_id, map_partition, round_num, team_id)` where `team_id` is the side id (2 = T, 3 = CT) of the team whose buy type is wanted: 1:1 (the right side is unique on that key), never a round-only join (two team rows per round would double the rows). A side id outside {2, 3} or a missing team-round row gives `'unknown'`.
- kills aggregates: three separate pre-aggregated CTEs from `int_kills_clean` keyed by
  killer_steam_id / victim_steam_id / assister_steam_id per round — each M:1 collapsed by
  COUNT before the join → 1:1.
- damage / flash / grenade aggregates: same pattern (SUM/COUNT per (round, steam_id) CTE →
  1:1). flash "enemy" logic compares team_id with trimmed team-name fallback
  (gold_player_round_stats.py:369-405) — aggregation-internal, no join fan-out.
- `player_profile` (event-role identity, 8-branch UNION ALL over int_kills_clean roles +
  damage/flash/economy scoped ints, `MAX()` per attribute per (round, steam_id)) — 1:1.
- `dim_players` on `player_hltv_id = hltv_player_id` — 1:1 (dim unique per id).
- `dim_team` on `player_team_hltv_id = hltv_team_id` — 1:1.
- `dim_team_rank_asof` as-of: `player_team_hltv_id = hltv_team_id AND valid_from <= match_date
  AND match_date < valid_to` — 1:1 (open-interval bridge, deduped per (team, valid_from)).

No M:N anywhere; every N-side is collapsed by aggregation before joining.

## 4. Column list

Types per old `schema_round_grain.yml:14-74` contract where carried. Additivity class given
for every measure.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`player_steam_id BIGINT` · `match_date DATE` (partition key).

**Match context (11 cols, from int_round_base — see _crosscutting.md):** `match_key BIGINT,
match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT, event_name VARCHAR,
team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR, team2_name VARCHAR,
team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity attributes:**
- `player_hltv_id INTEGER` — COALESCE(int_player_round_identity.player_hltv_id,
  player_profile.player_hltv_id). Dimension FK to dim_players.
- `player_canonical_name VARCHAR` — COALESCE(dim_players.canonical_nickname,
  int_player_round_identity.player_canonical_name, NULL). **Canonical-name dominance (DD17).**
- `player_team_hltv_id INTEGER` — MAX from int_player_round_identity. FK to dim_team.
- `team_canonical_name VARCHAR` — dim_team lookup on player_team_hltv_id (join-on-id only,
  never name-matching).
- `player_identity_status VARCHAR` — silver-resolved status (see §5).
- `player_name VARCHAR` / `player_raw_name VARCHAR` — raw per-round names, **diagnostic-only**
  (DD17); MAX over player_profile.
- `player_team_id INTEGER` (2=T, 3=CT side id) · `player_side VARCHAR`
  ('CT','T','Unassigned','Spectator'). Both are the side at the latest live
  tick of the round (`int_player_round_identity.player_team_id` / `player_side`); the MAX of
  the event stamps in `player_profile` is only the fallback for a player without a
  `player_states` row that has a side. `round_won` and the ghost-row filter use the same side.
  Deaths (and kills) come from `int_kills_clean` after the last-death rule: one death per
  victim per round instance.
- `player_clan_name VARCHAR` — raw diagnostic; COALESCE(NULLIF(TRIM(profile clan),''),
  match-grain clan). NOTE: the old duplicate twin `clan_name` is **dropped** (deprecated in
  old yml; documented drop, not silent).
- `team_tier VARCHAR` — DD4 graduated band, baked: COALESCE(dim_team_rank_asof.rank_tier,
  'unranked') via as-of join. ('unranked' conflates no-snapshot/no-identity — N10 documented.)
- `team_world_rank INTEGER` — DD4 non-additive attribute, dim_team_rank_asof.world_rank.
- `round_won INTEGER` — DD22: 1 when `int_round_base.winner_team_id` equals the
  player's team id, 0 when it differs, **NULL when winner_team_id is NULL (never 0)** so win-rate
  denominators exclude unknown-outcome rounds. Deliberately diverges from `fact_team_round.round_won`
  (ELSE 0); documented as a DD22 `deviations:` entry on catalog measure `round_won_rounds`.
- `is_pistol_round INTEGER`: 1 when `round_num IN (1, 13)` (policies.yaml
  `pistol_round_nums`), else 0.
- `half_number INTEGER` — DD23: legacy arithmetic, rounds 1-12 -> 1, 13-24 -> 2,
  > 24 -> 3 (overtime); NULL for round_num < 1. No extended OT numbering; per-OT-period analysis is a
  query-time derivation off round_num (`(round_num - 25) // 6 + 1`, MR3 assumption). Halves are NOT
  side stints. Shared derivation: `gold_pipeline/round_attributes.py`.
- `own_buy_type VARCHAR` (D-2/D-4): C3 equipment-state axis B, the same value as `fact_team_round.own_buy_type` of the player's team (`player_team_id`) in the round; accepted_values `['eco','force','full','unknown']`, never NULL: no team-round row, or a side id outside {2, 3}, gives `'unknown'`.
- `opponent_own_buy_type VARCHAR` — the same for the opposing side (`5 - player_team_id`); `'unknown'` also when the opponent row is missing (a single-team round) or the player's side id is not 2/3 (no opponent flip is applied). Derivation: `gold_pipeline/buy_type.py` (fact_team_round cannot be ref'd: it refs this model).

**Measures (all BIGINT, additive, COALESCE 0):** `kills` (count int_kills_clean by killer) ·
`deaths` (by victim) · `assists` (by assister, assister_steam_id non-null) ·
`damage_dealt` / `damage_taken` (SUM health_damage, excluding team damage) ·
`team_damage_dealt` / `team_damage_taken` (the is_team_damage complement) ·
`flashes_thrown` (DISTINCT flash instances by round+tick+flasher) · `enemy_flashes` ·
`enemy_flash_duration_seconds DOUBLE` (additive sum) · `grenade_damage` (see §8 for the
reconciled definition) · utility merge (from grenade_events scoped int, additive):
`flash_assists` (kills with assisted_flash=true, by assister — NEW vs old player_round_stats;
absorbed from gold_utility_impact.py:110-123) · `grenades_thrown` · `flash_grenades_thrown` ·
`decoys_thrown` · `he_grenades_thrown` · `molotovs_thrown` · `incendiary_grenades_thrown` ·
`smokes_thrown` · `total_utility_actions` (= flashes_thrown + grenades_thrown) ·
`enemy_flash_duration_raw_seconds_sum DOUBLE` (SUM of raw duration over enemy flash hits;
the old AVG — gold_utility_impact.py:89-97 — is dropped per DD2; count = `enemy_flashes`,
same population, catalog divides).

**Flags (INTEGER 0/1, additive as sums):** `has_kill` · `has_assist` · `survived` (no death
row in int_kills_clean) · `got_traded` (death avenged within **5s** — DD11 canonical window;
see §8) · `kast_round` (kill OR assist OR survived OR got_traded) · `opening_kill` ·
`opening_death` (first kill of round by tick, tie-break kill_event_key then steam ids —
deterministic, gold_player_round_stats.py:303-318).
`multikill_class VARCHAR` ('0k','1k','2k','3k','4k','5k') — **non-additive** per-row class;
N3: derived ONCE here; team-grain consumers count `multikill_class >= '2k'` rows (max→count
split preserved).

**Round-boundary state (from int_player_round_state; all non-additive snapshots):**
`start_money DOUBLE` · `start_equipment_value DOUBLE` · `end_money DOUBLE` ·
`end_equipment_value DOUBLE` · `is_alive_end BOOLEAN` (distinct signal from `survived` —
exact event-state vs kill-absence; both kept) · provenance: `event_state_capture_status
VARCHAR` (from int_round_capture_status) · `start_state_source VARCHAR` /
`end_state_source VARCHAR` · `start_state_event_id VARCHAR` / `end_state_event_id VARCHAR` ·
`start_state_tick BIGINT` / `end_state_tick BIGINT` · `start_state_tick_delta BIGINT` /
`end_state_tick_delta BIGINT`.

**Player economy measure:** `freeze_spend BIGINT` = exact player
`freeze_start_money - freeze_end_money`, NULL if either freeze boundary or its money is
missing, and on round 1 when `freeze_start_money` is below 800, the CS2 start money
(the start was recorded after the player's purchases). Its sum is not authoritative for a team: in the measured sample it matches the
team-level measure in 772/796 (96.98%) of complete team-rounds; 24 differ and 6 lack five
complete player boundary pairs.

## 5. Identity status columns

- `player_identity_status`: silver-resolver status passthrough (MAX per round from
  int_player_round_identity). Values per silver enum (mapped/unmapped family — exact enum
  enumerated in the dim_player_identity card, which owns the DD19 COALESCE).
- Policy-neutral (DD3): rows with unmapped identity are KEPT; `player_hltv_id` may be NULL.
  C8 default for measures over this fact: `synthetic_fallback`
  (COALESCE(hltv_id, -ABS(steam-key surrogate))) declared in the catalog, not in the mart.
- Canonical-name dominance: `player_canonical_name` is the only display name;
  `player_name`/`player_raw_name`/`player_clan_name` diagnostic-only. Where a raw-name pick
  is unavoidable (player_profile MAX), the match-grain clan fallback uses
  `arg_max(clan_name, clan_tick)` over int_player_round_identity with deterministic secondary
  sort — never bare `max_by(name)`.
- This fact is the build source of `dim_player_identity` (DD19): the identity columns above
  must be complete per row for the dim's windowed build.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb target).
- `no_rejected_map_leakage_windowed` (windowed gold-side predicate).
- `accepted_values` on `own_buy_type` / `opponent_own_buy_type` ['eco','force','full','unknown'] and a windowed `no_rows_where` that neither is NULL (axis B is never NULL). Post-run invariant: `fact_player_round.own_buy_type = fact_team_round.own_buy_type` on the joined side-id keys.
- Column-level: `not_null` on 5 keys + `match_date`; `accepted_values` on `player_side`
  ['CT','T','Unassigned','Spectator'], `multikill_class` ['0k'..'5k'],
  `event_state_capture_status`, `start_state_source`/`end_state_source`
  (enums per int_intermediates §4), `team_tier` ['top10','top20','top30','top50',
  'ranked_other','unranked'].
- `identity_canonical_coverage` on `player_hltv_id` (dim_ref dim_players, dim_key
  hltv_player_id) and on `player_team_hltv_id` (dim_ref dim_team) — rates-only thresholds;
  initial floors re-derived from the first full-history v2 build (legacy references:
  92.82/5.09 player, 85.68/5.0 player-team — NOT copied as gates until re-measured).
- Consistency (windowed, custom where needed): `kast_round = greatest(has_kill, has_assist,
  survived, got_traded)`; `kills <= 5` implied by multikill_class bucketing sanity;
  `total_utility_actions = flashes_thrown + grenades_thrown`.
- Singular test `tests/gold/dq_player_round_freeze_spend_exact_boundaries.sql`: `freeze_spend`
  follows the exact freeze boundaries of `int_player_round_state` (§4); it reads only the mart
  rows of the window (`gold_scope_predicate_optional('mart')`).
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level tests.

## 7. Build-time-only logic

Computed at build: roster assembly, all event aggregates, opening-kill/death deterministic
tie-break, got_traded pair detection (5s), KAST composition, multikill class, boundary-state
attachment + provenance labels, identity COALESCE chains, clan arg_max fallback, DD4 tier
bake (as-of join).
Left to catalog/consumers (DD10): every rate (KAST%, KPR, ADR, rating_proxy N5, flash
assists/round, enemy-flash avg = sum/count, …), identity filter policies (C8), leaderboard
gates (C9 having_floor), filter scopes (C10), rolling windows (C11 family).

## 8. Absorbed spine logic

From `gold_player_round_stats.py`: roster driving + ghost-row filter (:548-560) → now
int_players_in_round + the armed-alive-at-a-live-sample members of int_player_round_identity + same
final filter mart-side; kills/deaths/assists (:287-302); opening
flags (:303-318); trade_deaths self-join for `got_traded` (:319-337, 5s [0.0,5.0] window on
`kill_round_time_from_freeze_end`, both non-NULL — now reads int_kills_clean; **window stays
5s**, the old team-side 15s variant is retired — DD11/C4); damage aggs (:338-357); flash aggs
(:358-405); grenade_damage (:406-414); economy/state exact ranking (:80-157) →
int_player_round_state; player_identity_scoped (:63-76) + player_match_clan (:416-427) →
int_player_round_identity; player_profile 8-branch (:185-283) — mart-side over ints;
dim joins (:428-437, :544-547).
From `gold_utility_impact.py`: flash_assists (:110-123), grenade thrown counts by
normalized-name classification (:124-148), total_utility_actions (:265), enemy-flash raw
duration (:89-97, as sum+count atoms).
**Definitional reconciliation (documented, not silent):** `grenade_damage` adopts the
utility_impact definition — SUM(health_damage) where normalized weapon_class = 'Grenade',
**excluding team damage and self damage** (gold_utility_impact.py:149-170). The old
player_round_stats definition (weapon_class_name='Grenade', INCLUDING team/self —
:406-414) double-counted rows also in team_damage_*; v2 removes the double count.
From Evidence-layer only (new at mart level): DD4 tier bake
(dashboards/sql/evidence_views/v_player_round_combat.sql:34-35,63-66 as-of join pattern)
now baked here against dim_team_rank_asof.
Sibling SQLs absorbed into ints: all 10 `gold_player_round_stats_*.sql` (see
int_intermediates §8).
Dropped-with-reason: `clan_name` duplicate twin (deprecated); any
`max_by` name-picking (DD17).
