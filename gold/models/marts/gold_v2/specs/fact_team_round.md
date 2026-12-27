# Spec card: fact_team_round

- Target: `gold_v2.fact_team_round` → `warehouse/gold_v2/fact_team_round`, tag `gold_v2`,
  build layer **L2** (refs fact_player_round — dbt resolves order via the ref edge).
  Python terminal model, ref-only (v2 ints + dims + v2 facts); silver only inside ints.
- Plan refs: absorption-map row 2 ("freeze/state ranking, outcomes, plants/defuses,
  own_buy_type, N3 multikill split; identity reconstruction refs fact_player_round",
  effort heavy); DD2, DD3, DD4, DD11, DD16, DD17; DD7 (this fact is the build source of
  dim_team_identity — windowed ref, never full-overwrite from a windowed ref).
- Ledger refs: C3 (own_buy_type = equipment-derived axis, 'unknown' bucket;
  fact_economy_round's `buy_type` — also equipment-value-derived in the absorbed formula,
  see the G2 provenance note in fact_economy_round.md §8(c) — lives ONLY there: never
  merged, never same label), C4/DD11
  (canonical trade window 5s; old team-side 15s self-join retired), C7 (both trade-share
  populations sourced from fact_trade atoms), C8 (team/role measures default
  identity_policy = strict_hltv), N3 (multikill derived once at player-round; team views
  aggregate max→count — preserved via `multikill_players`).
- Absorbs: `gold/models/marts/gold/gold_team_round_stats.py` (378 ln) + its 6 sibling SQLs
  (now ints, see `int_intermediates.md`) + the DD4 tier bake (new at mart level).

Cross-cutting invariants: `_crosscutting.md` binds in full (policy-neutral DD3, atoms-only
DD2, canonical-name dominance DD17, pushdown, event-state routing, DuckDB
dialect — `arg_max` not `max_by`). Windowed write: `require_window_dates()` →
`write_gold_delta(replace_predicate = "match_date >= DATE '<start>' AND match_date <=
DATE '<end>'")` — see exemplar card / `_crosscutting.md` write mechanics.

## 1. Grain

One row per **team per round**: `(match_id, map_partition, round_num, team_id)` — 2 rows
per round. The team-round roster is `int_team_round_state` (a team appears only if present
in team_event_states or team_states for an in-scope round — old gold's
`team_round_base` UNION semantics, gold_team_round_stats.py:166-192). `match_date` is the
partition/replace key.

## 2. Sources

v2 refs: `int_round_base` (round spine + match context + freeze markers + outcome cols) ·
`int_run_scope` · `int_kills_clean` · `int_team_round_state` (three-tier boundary-state
selection + identity candidates + boundary money/equipment) · `int_round_capture_status`
(consumed via int_team_round_state, which carries `event_state_capture_status`) ·
**`fact_player_round` (v2 ref)** — player-majority identity reconstruction AND
`multikill_players` · **`fact_trade` (v2 ref, L1)** — trade atoms ·
`dim_team`, `dim_team_rank_asof` (platform_pg ATTACH, reused dims).
Mart-local scoped ints (silver direct, first-CTE `gold_scope_predicate`, ref int_run_scope):
`int_team_round_damage_events_scoped.sql` ← silver.damage_events ·
`int_team_round_bomb_plant_events_scoped.sql` ← silver.bomb_plant_events (absorbs the
staging plant_event_status derivation) · `int_team_round_bomb_defuses_scoped.sql` ←
silver.bomb_defuses (absorbs the staging defuse_status derivation).
Silver tables covered per absorption map: round_events, freeze_events, damage_events,
bomb_plant_events, bomb_defuses, kill_events, team_event_states, team_states,
event_state_availability — all reached through the ints above.

## 3. Join graph & fan-out proof

Driving set: `int_team_round_state` (unique per grain key, ROW_NUMBER-deduped per the int
card) INNER JOIN `int_round_base` on round keys — **1:1** per round (int_round_base unique
per round; rejected maps already removed). Row count = team-round count. Then all LEFT
JOINs onto the team-round:
- kills aggregate: pre-aggregated CTE from `int_kills_clean` `GROUP BY (round keys,
  killer_team_id)` → 1:1. deaths aggregate: same by `victim_team_id` → 1:1.
- trade aggregates from `fact_trade`: `GROUP BY (round keys, trade_killer_team_id)` with
  `COUNT(DISTINCT trade_event_key)`, and separately `GROUP BY (round keys,
  traded_player_team_id)` with `COUNT(DISTINCT death_event_key)` — each M:1 collapsed by
  aggregation before the join → 1:1. (DD11 pair grain: one avenging kill can form N pairs
  — trade_event_key is 1:N, death_event_key unique post-dedup per the fact_trade card;
  the DISTINCT collapse is exactly why these are distinct-count measures.)
- damage aggregate: mart-local `int_team_round_damage_events_scoped` grouped
  `GROUP BY (round keys, attacker_team_id)` (SUM health_damage + team-damage component) →
  1:1.
- plants aggregate: mart-local scoped int, `WHERE plant_event_status='planted' GROUP BY
  (round keys, team)` → 1:1. defuses aggregate: `GROUP BY (round keys, team)` with the
  COUNT-DISTINCT dedupe key + SUM(defused) → 1:1. Join key: `actor_team_id` when non-null,
  **side-name fallback** (`actor_team` string) documented in §8(d) — aggregation-internal
  keying, no fan-out either way.
- opening kill: `ROW_NUMBER() OVER (PARTITION BY round ORDER BY tick ASC,
  kill_event_key)` rn=1 over int_kills_clean → one row per round → N:1, cannot fan out.
- `multikill_players` aggregate from `fact_player_round`: `COUNT(*) FILTER
  (multikill_class IN ('2k','3k','4k','5k')) GROUP BY (round keys, player_team_id)` → 1:1.
- player-majority identity from `fact_player_round`: counts per (round, player_team_id,
  player_team_hltv_id) with `player_team_hltv_id IS NOT NULL`, then `ROW_NUMBER() OVER
  (PARTITION BY round+player_team_id ORDER BY cnt DESC, player_team_hltv_id ASC)` rn=1 →
  1:1 (gold_team_round_stats.py:263-284 verbatim logic, re-pointed at the v2 fact).
- `dim_team` on `team_hltv_id = hltv_team_id` — 1:1 (dim unique per id).
- `dim_team_rank_asof` as-of: `team_hltv_id = hltv_team_id AND valid_from <= match_date
  AND match_date < valid_to` — 1:1 (open-interval bridge, deduped per (team, valid_from)).
  Diagram edge: dim_team_rank_asof → fact_team_round (DD4 bake).

No M:N anywhere; every N-side is collapsed by aggregation before joining.

## 4. Column list

Types per old `schema_round_grain.yml:209-255` contract where carried; `match_datetime`
standardized to plain `TIMESTAMP` (cross-cutting — legacy yml said TIMESTAMP WITH TIME
ZONE). Additivity class given for every measure. 50 columns.

**Keys (not_null):** `match_id BIGINT` · `map_partition BIGINT` · `round_num INTEGER` ·
`team_id INTEGER` (2=T, 3=CT side id) · `match_date DATE` (partition key).

**Match context (11 cols, from int_round_base — `_crosscutting.md` shared block):**
`match_key BIGINT, match_datetime TIMESTAMP, map_name VARCHAR, event_key BIGINT,
event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, team1_name VARCHAR,
team2_name VARCHAR, team1_hltv_id INTEGER, team2_hltv_id INTEGER`.

**Identity & side attributes:**
- `team_side VARCHAR` — 'CT'/'T' (from int_team_round_state.team; old output alias of the
  raw side field).
- `team_clan_name VARCHAR` — raw per-round clan/team name, **diagnostic-only** (DD17).
  The old duplicate twin `clan_name` (byte-identical copy, gold_team_round_stats.py:298) is
  **DROPPED** — documented drop, not silent.
- `team_hltv_id INTEGER` — COALESCE(int_team_round_state.team_hltv_id, player-majority
  reconstruction from fact_player_round). Dimension FK to dim_team.
- `team_canonical_name VARCHAR` — COALESCE(dim_team.canonical_team_name, match-metadata
  fallback: `team1_name`/`team2_name` by hltv-id equality against
  team1_hltv_id/team2_hltv_id, int_team_round_state.team_canonical_name)
  (gold_team_round_stats.py:300-307). **Canonical-name dominance (DD17).**
- `team_identity_status VARCHAR` — see §5.
- `team_identity_key VARCHAR` — the anti-flicker key, **stamped at build** as a per-map slot
  key: one key per team per map, resolved over the whole map from the swap-
  invariant starting-side slot (`gold_pipeline/team_identity_key.py`; rules in the
  dim_team_identity card). `team_hltv_id` / `team_identity_status` on this fact are NOT
  rewritten from the key (round-level stamps stay as silver gave them; parity compares them).
  The key is OWNED by the dim_team_identity card (DD7 SSOT — single definition site);
  it is stamped here because dim_team_identity (L3) is built FROM this fact (L2), so this
  is a forward reference to the dim card's formula, not a dbt ref cycle. Downstream L4
  marts (fact_match_team, fact_map_outcome) join dim_team_identity on
  `(match_id, map_partition, team_identity_key)` using this stamped key — joining on
  `team_id` instead would be wrong (the side id flips at half-time while the dim carries
  one row per identity).
- `team_tier VARCHAR` — DD4 graduated band, baked: COALESCE(dim_team_rank_asof.rank_tier,
  'unranked') via as-of join. ('unranked' conflates no-snapshot/no-identity — N10
  documented.)
- `team_world_rank INTEGER` — DD4 **non-additive** attribute,
  dim_team_rank_asof.world_rank.
- `is_pistol_round INTEGER` / `half_number INTEGER` — WP1.1: identical derivations to
  `fact_player_round` (`gold_pipeline/round_attributes.py`): pistol = `round_num IN (1, 13)`; half
  1/2/3 (overtime) by round-number arithmetic, no extended OT numbering. `round_won` is unchanged
  (ELSE 0 on an unknown winner; the player-side `round_won` is NULL-safe — DD22 divergence).

**Round-boundary state (from int_team_round_state; all non-additive snapshots):**
`event_state_capture_status VARCHAR` · `start_state_source VARCHAR` (enum incl.
'team_event_states.freeze_time_end' / 'team_states.sampled_round_start' /
'team_states.sampled_freeze_end' — see §5/§8) · `start_state_event_id VARCHAR` ·
`start_state_tick BIGINT` · `start_state_tick_delta BIGINT` · `start_money INTEGER` ·
`start_equipment_value INTEGER`. NOTE (name mapping, §8): this card's `start_*` block is
the **freeze-END / tactical-start** boundary (post-buy state — the old model's only
attached team state); it reads int_team_round_state's freeze-end-side (`fe_*`) candidate
sets and applies the TEAM_ROUND selection rule from int_intermediates §4's per-mart table
(exact freeze_time_end only — fe_exact round_start_fallback rows treated as missing →
captured-no-exact: fe_sampled_round_start_* → unavailable: fe_sampled_freeze_*).

**Measures (BIGINT, COALESCE 0):**
- `kills` — count int_kills_clean by killer_team_id. Additive.
- `deaths` — by victim_team_id. Additive.
- `trade_kills` — COUNT(DISTINCT trade_event_key) from fact_trade by trade-killer team.
  **Additive at this grain; non-additive distinct-count across grains** (catalog lint
  distinct-count class — never SUM across rollup grains without re-distinct).
- `traded_deaths` — COUNT(DISTINCT death_event_key) from fact_trade by victim team. Same
  additivity class as trade_kills. Together these give both C7 populations (team cohesion
  + player role share).
- `damage_dealt` — SUM health_damage by attacker_team_id (incl. team damage). Additive.
- `team_damage` — SUM health_damage FILTER is_team_damage. Additive.
- `plants` — count WHERE plant_event_status='planted'. Additive.
- `defuse_attempts` — COUNT(DISTINCT concat_ws('|', match_id, map_partition, round_num,
  defuse_start_tick, COALESCE(actor_steam_id,'unknown_actor'),
  COALESCE(actor_team_id,'unknown_team_id'), COALESCE(actor_team,'unknown_team'))) — the
  dedupe key is globally unique, so the count is additive across grains; distinct-count
  class retained for lint.
- `successful_defuses` — SUM(defuse_status='defused'). Additive.
- `multikill_players` — count of fact_player_round rows for this team-round with
  multikill_class IN ('2k','3k','4k','5k'). **Additive.** N3: max→count split preserved —
  multikill derived once at player-round, team side counts.

**Outcome & flags:**
- `winner_team_id INTEGER` — from int_round_base (round attribute).
- `round_won INTEGER` 0/1 — `winner_team_id = team_id`. Additive as a sum.
- `round_end_reason_name VARCHAR` · `objective VARCHAR` — from int_round_base.
- `ct_score INTEGER` · `t_score INTEGER` — per-round scoreboard snapshots from
  int_round_base; **non-additive** (repeated state, never SUM).
- `opening_kill_team_id INTEGER` — first kill of round by tick, tie-break kill_event_key
  (deterministic, gold_team_round_stats.py:206-216); NULL on kill-less rounds.
- `opening_kill_for_team INTEGER` 0/1 — `opening_kill_team_id = team_id`. Additive as a
  sum.
- `own_buy_type VARCHAR` — **equipment-derived axis (C3)**: CASE WHEN
  start_equipment_value < 10000 THEN 'eco' WHEN < 20000 THEN 'force' WHEN
  start_equipment_value IS NULL THEN 'unknown' ELSE 'full' — NULL equipment maps to
  **'unknown'**, NOT 'full' (deliberate change vs old ELSE-'full' fallthrough, §8(a)).
  accepted_values ['eco','force','full','unknown']. Non-additive per-row class.
  The routing of `start_equipment_value` and this CASE live in `gold_pipeline/buy_type.py`
  (output unchanged), shared with the player/event facts that carry the same value per participant
  (`fact_player_round`, `fact_clutch`, `fact_opening_duel`, `fact_trade`, `fact_weapon_usage`).

## 5. Identity status columns

- `team_identity_status`: CASE WHEN int_team_round_state.team_hltv_id IS NOT NULL THEN
  silver status passthrough WHEN reconstructed id IS NOT NULL THEN
  'reconstructed_from_player_rounds' ELSE silver status END
  (gold_team_round_stats.py:308-312 verbatim). The reconstruction is the player-majority
  vote over fact_player_round described in §3.
- Policy-neutral (DD3): rows with unresolved identity are KEPT; `team_hltv_id` may be
  NULL. C8 default for team/role measures over this fact: `strict_hltv`
  (`team_hltv_id > 0`) declared in the catalog, not in the mart.
- Canonical-name dominance (DD17): `team_canonical_name` is the only display name;
  `team_clan_name` is diagnostic-only. No `max_by`/`arg_max` name-picking anywhere in this
  card — names flow from identity resolution and the fixed match-metadata fallback only.
- This fact is the build source of `dim_team_identity` (DD7): the identity columns above
  must be complete per row for the dim's WINDOWED build (never full-overwrite from this
  windowed ref — clobber risk).
- Tick-mode conflict voting over team_states is **NOT** done here — it lives in
  fact_economy_round (per-tick counts via its mart-local team_states scoped int); this card
  consumes int_team_round_state's deduped per-team candidate plus the fact_player_round
  reconstruction.

## 6. Window-scoped DQ tests

- `schema_contract`: every column above, exact type (DESCRIBE on-disk Delta, duckdb
  target).
- `no_rejected_map_leakage_windowed` (windowed gold-side predicate).
- Column-level: `not_null` on 5 keys; `accepted_values` on `team_side` ['CT','T'],
  `own_buy_type` ['eco','force','full','unknown'], `start_state_source` (enum per
  int_intermediates §4 union), `event_state_capture_status` (silver enum),
  `team_tier` ['top10','top20','top30','top50','ranked_other','unranked'].
- `identity_canonical_coverage` on `team_hltv_id` (dim_ref dim_team, dim_key hltv_team_id)
  — rates-only thresholds; initial floors re-derived from the first full-history v2 build
  (legacy reference 95.0/5.0 — NOT copied as a gate until re-measured).
- Consistency (windowed, custom): `round_won = (winner_team_id = team_id)`;
  `opening_kill_for_team = (opening_kill_team_id = team_id)`;
  `traded_deaths <= deaths` and `trade_kills <= kills` within each row (a traded death is
  a death; a trade kill is a kill — same-source sanity, not a cross-mart assertion);
  `start_equipment_value IS NULL ⇒ own_buy_type = 'unknown'`.
- Singular test `tests/gold/dq_team_id_matches_teammate_majority.sql`: a non-NULL
  `team_hltv_id` never differs from the strict majority of the round's `fact_player_round`
  `player_team_hltv_id` votes (a tie is no majority). Scoped to the run's window on both
  marts (`gold_scope_predicate_optional('team')` and `('player')`), like the
  freeze_spend singular tests: the gold_v2 driver always passes the window, and
  a target holding more history must not be rechecked row by row on every run. Window
  cases in `gold/tests/test_silver_integrity_dq_negative_controls.py`.
- All tests window-scoped via `gold_scope_predicate_optional` config; no source-level
  tests.

## 7. Build-time-only logic

Computed at build: team-round roster routing (in int_team_round_state), all event
aggregates (kills/deaths/damage/plants/defuses), trade distinct-counts from fact_trade,
opening-kill deterministic tie-break, multikill_players count, boundary-state attachment +
provenance labels, identity COALESCE + player-majority reconstruction, own_buy_type CASE,
DD4 tier bake (as-of join).
Left to catalog/consumers (DD10): every rate (round win %, trade-kill shares C7, plant/
defuse rates, damage per round N4 — sum÷count), identity filter policies (C8),
leaderboard gates (C9), filter scopes (C10), rolling windows (C11 family).

## 8. Absorbed spine logic

From `gold_team_round_stats.py`: three-tier team_round_base routing (:83-192) →
int_team_round_state (card refs it, does not re-spec it); kills/deaths by killer/victim
team_id (:196-204); opening kill rn=1 (:206-216); damage_by_team (:234-242);
plants_by_team (:243-247) and defuses_by_team incl. the concat dedupe key (:249-262) →
mart-local scoped ints; player_team_identity majority reconstruction (:263-284) →
re-pointed at fact_player_round; match-context + outcome projection (:290-336) →
int_round_base columns; dim_team join (:285-288, :363-364).
Sibling SQLs absorbed into ints: `gold_team_round_stats_base_rounds.sql` → int_round_base;
`..._run_scope.sql` → int_run_scope; `..._kills_clean.sql` → int_kills_clean;
`..._round_capture_status.sql` → int_round_capture_status;
`..._exact_team_round_base.sql` + `..._team_states_scoped.sql` → int_team_round_state
(see int_intermediates §8).

**Deliberate CHANGES vs old gold (each documented, none silent):**
- **(a) buy_type → own_buy_type (C3).** Old `buy_type` was equipment-derived from
  start_equipment_value (<10000 eco / <20000 force / else full, gold_team_round_stats.py:
  332-336) with NULL equipment falling through ELSE to **'full'** — a silent
  misclassification. v2 renames the column `own_buy_type` (the start_equipment_value-derived
  axis; fact_economy_round's `buy_type` — the freeze-boundary equipment-value axis, itself
  not money-derived in the absorbed formula, see fact_economy_round.md §8(c) — belongs to
  fact_economy_round — C3 two-dimension split)
  and maps NULL equipment to **'unknown'**. accepted_values gains 'unknown'.
- **(b) trade_kills re-sourced; old 15s self-join RETIRED (DD11/C4).** Old
  `trade_kills` was a killer-team-side kills_clean self-join with a **15s**
  [0.0,15.0] window on kill_round_time_from_freeze_end (:217-233) — asymmetric with the
  player side's 5s. v2 drops the self-join entirely and refs **fact_trade** (L1; L2→L1
  ref legal): `trade_kills` = COUNT(DISTINCT trade_event_key) by trade-killer team per
  round at the canonical **5s** window, and adds `traded_deaths` = COUNT(DISTINCT
  death_event_key) by victim team — the traded-death population old team gold never had.
  fact_trade's MNAR caveat carries: kills with NULL round_time_from_freeze_end are
  excluded from pairing (missingness concentrated in early coverage — see
  `_crosscutting.md` caveats; noted for DQ/catalog).
- **(c) multikill_players added (N3).** Old gold derived has_multikill twice
  (max at player-round vs sum at team view). v2 derives multikill_class ONCE in
  fact_player_round; this card counts its '2k'..'5k' rows. Max→count split preserved.
- **(d) plants/defuses join key hardened.** Old gold joined the plants/defuses
  aggregates on the side-NAME string (`trb.team = pb.team`, :352-357) — known fragility
  (name drift, conflict rows carrying the opponent's spelling). v2 aggregates the scoped
  bomb ints keyed on `actor_team_id` when non-null (staging already derives it:
  player_team_id AS actor_team_id), with the side-name match retained only as a
  documented fallback for NULL actor_team_id rows. Derivations unchanged: plants =
  plant_event_status='planted'; defuse_attempts = COUNT DISTINCT concat dedupe key;
  successful_defuses = defuse_status='defused'.
- **(e) DD4 tier bake added.** `team_tier` + `team_world_rank` via as-of join on
  dim_team_rank_asof (team_hltv_id + match_date). Old gold baked tier only in Evidence
  views; v2 bakes at build (diagram edge dim_team_rank_asof → fact_team_round).
- **(f) clan_name twin dropped.** Old output carried `clan_name` AND
  `team_clan_name` as byte-identical columns (:298); v2 keeps `team_clan_name` only
  (raw diagnostic), drops `clan_name` — documented drop.
- **(g) Old yml doc anomaly noted.** `schema_round_grain.yml:288-311` documented economy
  fields (freeze_start_tick, purchase_events, approximated_*_team_state_tick, …) under
  **team_round_stats** — those columns were never in the team_round_stats contract
  (:209-255); they belong to fact_economy_round. v2 does NOT carry them here; the
  misdocumentation does not carry over.
- Boundary-state name mapping: this card's `start_*`/`start_money`/
  `start_equipment_value` are the freeze-END tactical-start state (old
  exact_team_round_base ranked freeze_time_end rows); they read int_team_round_state's
  freeze-end-side boundary columns. The freeze-START-side columns of the same int serve
  fact_economy_round. (The int's three labeled candidate sets per boundary — int card §4 —
  are what express both boundaries; no open question remains here.)
