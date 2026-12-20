# Real ground-truth expected answers for the golden eval cases

**Task:** Compute real ground-truth expected answers for golden eval cases (compute-only, no eval wiring).
**Compute date:** 2026-08-07 (UTC).
**Compute engine:** DuckDB 1.5.5 inside the `agent-duckdb` container (the deployed agent-duckdb compose profile), using the same S3 secret + bootstrap manifest the deployed agent uses.
**Gold snapshot:** OVH Object Storage bucket `example-lake-bucket`, region `waw`, prefix `warehouse/gold/*` (Delta tables). Snapshot match-date extent observed at compute time: `2026-01-24 .. 2026-06-29`.
**Manifest (single source of truth):** `agent/src/cs2_analytics_agent/evals/data/golden_expected_answers.yaml`.

## 1. What was done

The 23 golden eval cases (`agent/src/cs2_analytics_agent/evals/datasets.py`) previously had **fabricated** mocked tolerances
(`_MOCK_METRIC_VALUES` in `evals/runner.py`, e.g. Vexa = 0.64). Live golden evals only verified status / metric-id
resolution / query execution — no numeric ground truth existed. This task computed the **real** expected top-N rows and
metric values for all 23 cases directly from gold data.

All values were computed with **independent hand-written SQL against the raw gold Delta tables** (`gold.*` schema in the
agent-duckdb bootstrap), **not** through the agent's compiler/registry (which would make the eval circular). The metric
definitions (formula, grain, quality filters) were taken from the registry/compiler specs and re-implemented by hand over
the gold tables.

## 2. Methodology and invariants

### 2.1 Independent computation path

Each case's SQL selects directly from `gold.gold_player_round_stats`, `gold.gold_team_round_stats`, `gold.gold_opening_duels`,
`gold.gold_trades`, `gold.gold_clutch_events`, `gold.gold_utility_impact`, `gold.gold_weapon_usage`,
`gold.gold_objective_events`. Identity/normalization expressions replicate the metric's source-view semantics:

- Player name: `coalesce(player_canonical_name, player_name)` (evidence-view player metrics) or
  `coalesce(player_canonical_name, player_name, 'steam_'||player_steam_id)` (player_round composed metrics).
- Player team: `coalesce(player_clan_name, clan_name)` (evidence-view player metrics) or
  `coalesce(player_clan_name, clan_name, tr.team_name, 'team_'||player_team_id)` (composed metrics).
- Team (team metrics): `coalesce(team_canonical_name, team_clan_name, clan_name, 'team_'||team_id)`.
- Player-round quality gate (evidence-view player metrics): `match_date/event_name/map_name` NOT NULL, `player_hltv_id` NOT
  NULL, team identity present, `player_side` NOT NULL, `player_steam_id` NOT NULL, plus an inner team-round join with
  `team_hltv_id > 0 AND buy_type IS NOT NULL` (mirrors the `filter_dims` gate in the evidence views).
- The composed `player_round` metrics have **no** player-round quality gate (their source view `agent.agent_player_round`
  has no WHERE clause) — only the date window.

### 2.2 Dialect safety (DuckDB vs Trino integer-division divergence)

Every ratio in the compute SQL is written as `CAST(SUM(<numerator>) AS DOUBLE) / NULLIF(SUM(<denominator>), 0)`, with all
operands integer-domain sums and a single final division. Per the engine-parity baseline
(`agent/docs/reports/duckdb_governed_parity.md`), integer-ratio metrics are bit-exact across DuckDB and Trino when
formulated this way; the explicit `CAST(... AS DOUBLE)` guarantees no integer-division truncation in either dialect. No
Trino instance is deployed (DuckDB is the accepted profile; Trino is the preserved rollback), so the both-dialect check is
the dialect-portable formulation above, executed on DuckDB and documented — matching the agent's own dual-dialect
compiler parity (`test_duckdb_governed_parity.py`). `NULLIF(..., 0)` keeps zero-denominator groups out (NULL, sorted last).

### 2.3 Sort / tie rule

`expected_top_rows` are ordered `metric_value DESC NULLS LAST`, then the supporting sample column DESC
(`opening_attempts`, `player_rounds`, `rounds`, `kills`, `enemy_flashes`, `clutches`, `sniper_rounds`,
`pistol_win_opportunities`, `rounds_played`, `objective_opportunities`, `trade_opportunities`), then dimension names ASC.
Many rate metrics saturate at exactly 1.0 (small-sample tier-2/3 events in the window), so exact **ordering within ties is
ambiguous**; row **membership and values are the ground truth**, and the tie order is a documented deterministic
convention. The eval-scoring follow-up must be tie-tolerant (compare value + row membership, not strict order).

### 2.4 Verification — cross-check against the agent's own source views

Every pinned case was independently cross-checked by re-computing it **from the metric's actual source view**
(`evidence_views.v_player_opening_metrics`, `v_player_utility_metrics`, `v_player_trading_metrics`,
`v_player_clutching_metrics`, `v_player_sniping_metrics`, `v_pistol_followup`, `agent.agent_team_round`,
`agent.agent_player_round`, `gold_powerbi.v_objective_events`/`v_team_round_stats`) with the same formula applied.
Top-5 membership and values matched for all 21 pinned cases; only tie ORDER (equal-value rows) differed in the
expected way. Notable confirmations:

| Case | Expected value(s) | View cross-check |
|---|---|---|
| `golden.player_kd_kast` | Vexa: K/D `1.080402`, KAST `0.737589` (282 rounds, 215 K / 199 D) | identical |
| `golden.player_adr` | top: Player34/Team36 `131.64`, Player05/Team47 `131.11`, Player08/Team36 `126.21` | identical |
| `golden.sniping` | top: Player29/Team60 `0.1842` (awp) | identical |
| `golden.team_combat` | top: Team20/overpass `1.0` (13/13) | identical |
| `eval-008` / `eval-034` | flash duration top ~`4.67s` (Inferno) / ~`4.60s` | identical |

## 3. Per-case results

Window/filter abbreviations: M26 = `2026-03-01..2026-03-31`; A26 = `2026-04-01..2026-04-30`.
`value` = the metric value for the listed metric_ids; supporting counts shown in parentheses.

### 3.1 `golden.opening_success` — player.opening_success_rate, M26, dims [player, team]
```
Player22/Team23 1.0 (8/8) · Player60/Team29 1.0 (6/6) · Player61/Team19 1.0 (5/5)
Player11/Team44 1.0 (3/3) · Player65/Team40 1.0 (3/3)
```
SQL: quality-gated `gold_player_round_stats` rows, `CAST(SUM(opening_kill) AS DOUBLE)/NULLIF(SUM(opening_kill+opening_death),0)`
GROUP BY player, team, ORDER BY value DESC, attempts DESC.

### 3.2 `golden.utility_flash` — player.utility_flash_impact, M26, dims [player, team, map], map=mirage
```
Player28/Team13 1.9268 (41 rounds; 71 flashes, 4 assists) · Player28/Team14 1.7692 (65; 99, 8)
Player52/Team35 1.75 (20; 23, 6) · Player35/Team03 1.7143 (35; 46, 7) · Player31/Team51 1.625 (16; 18, 4)
```
SQL: `(SUM(enemy_flashes) + 2.0*SUM(flash_assists)) / NULLIF(COUNT(*),0)` with `gold_utility_impact` joined per player-round.

### 3.3 `golden.trading` — player.trade_success_rate, M26, dims [player, team]
```
Player55/Team62 1.0 (56/56) · Player07/Team48 1.0 (42/42) · Vexa/Nimbus 1.0 (38/38)
Player53/Team42 1.0 (38/38) · Player59/Team49 1.0 (33/33)
```
SQL: `COUNT(distinct trade event)/NULLIF(SUM(distinct deaths traded per event),0)` from `gold_trades`.

### 3.4 `golden.clutching` — player.clutch_win_rate, M26, dims [player, team, clutch_type]
```
Player47/Team12 1v1 1.0 (11/11) · Player45/Team39 1v1 1.0 (10/10) · Player10/Team30 1v1 1.0 (9/9)
Player19/Team29 1v1 1.0 (9/9) · Player39/Team45 1v1 1.0 (9/9)
```
SQL: per player-round+opponents_alive bucket from `gold_clutch_events` (max clutch_win per bucket), then
`CAST(SUM(clutch_win) AS DOUBLE)/NULLIF(COUNT(*),0)` grouped by player/team/clutch_type.

### 3.5 `golden.sniping` — player.sniper_opening_pick_rate, M26, dims [player, team, weapon_class]
```
Player29/Team60 awp 0.1842 (7/38) · Player36/Team34 awp 0.1628 (7/43) · Player38/Team44 awp 0.1613 (5/31)
Player64/Team25 awp 0.1594 (11/69) · Player67/Team43 awp 0.1441 (17/118)
```
SQL: `gold_opening_duels` AWP/SSG-08 opening kills per player-round; `CAST(SUM(weapon opening kills) AS DOUBLE)/NULLIF(COUNT(player-rounds),0)`
per weapon class.

### 3.6 `golden.pistol_follow_up` — team.pistol_follow_up_conversion_rate, M26, dims [team, map]
```
Team17/nuke 1.0 (15/15) · Team68/anubis 1.0 (15/15) · Team53/dust 1.0 (13/13) · Team10/anubis 1.0 (11/11) · Team08/ancient 1.0 (9/9)
```
SQL: pistol wins (round 1/13, round_won=1, team_hltv_id>0) then next-3-round window;
`CAST(SUM(round_won) AS DOUBLE)/NULLIF(COUNT(*),0)` grouped by team/map.

### 3.7 `golden.team_combat` — team.combat_round_win_rate, M26, dims [team, map]
```
Team20/overpass 1.0 (13/13) · Team26/ancient 0.9286 (13/14) · Mosaic/ancient 0.9286 (13/14)
Team61/mirage 0.9286 (13/14) · Team67/dust 0.9286 (13/14)
```
SQL: `gold_team_round_stats` (team_hltv_id>0), `CAST(SUM(round_won) AS DOUBLE)/NULLIF(COUNT(*),0)` grouped by team/map.

### 3.8 `golden.economy` — team.economy_buy_conversion_rate, M26, dims [team, buy_type, map]
```
Team63/full/anubis 1.0 (12/12) · Team20/full/overpass 1.0 (11/11) · Team61/full/mirage 1.0 (11/11)
Team54/full/overpass 1.0 (11/11) · Team28/force/dust 1.0 (4/4)
```
SQL: same as 3.7 grouped by team/buy_type/map.

### 3.9 `golden.objective` — team.objective_conversion_rate, M26, dims [team, map, site, objective_type], site=B
```
Team66/dust/B/plant 1.0 (65/65) · Team09/nuke/B/plant 1.0 (43/43) · Team17/ancient/B/plant 1.0 (39/39)
Team27/dust/B/plant 1.0 (38/38) · Team25/dust/B/plant 1.0 (38/38)
```
SQL: `gold_objective_events` joined to per-round T/CT team context from `gold_team_round_stats`; three objective_type
legs (plant: attempts→successful_plants; defuse: defuse_attempts→successful_defuses; retake:
successful_plants→successful_defuses); `CAST(SUM(successes) AS DOUBLE)/NULLIF(SUM(opportunities),0)` grouped by
team/map/site/objective_type.

### 3.10 `golden.player_kd_kast` — [player.kd_ratio, player.kast], A26, player=Vexa
```
Vexa/Team Nimbus — K/D 1.080402 (215 K / 199 D), KAST 0.737589 (208/282 rounds)
```
SQL: `CAST(SUM(kills) AS DOUBLE)/NULLIF(SUM(deaths),0)` and `CAST(SUM(kast_round) AS DOUBLE)/NULLIF(COUNT(*),0)` from
`gold_player_round_stats` (left-joined team context), player filter `coalesce(player_canonical_name, player_name)='Vexa'`.

### 3.11 `golden.player_adr` — player.adr, A26, dims [player, team]
```
Player34/Team36 131.64 (1843/14) · Player05/Team47 131.11 (4982/38) · Player08/Team36 126.21 (1767/14)
Player21/Team04 116.41 (2561/22) · Player04/Team22 114.20 (2284/20)
```
SQL: `CAST(SUM(damage_dealt) AS DOUBLE)/NULLIF(COUNT(*),0)`.

### 3.12 `golden.player_opening_kill_share` — player.opening_kill_share, A26, dims [player, team]
```
Player26/Team15 1.0 (2/2) · Player15/Team50 1.0 (1/1) · player18`/Team21 1.0 (1/1)
Player42/team08 0.5385 (7/13) · Player46/Team58 0.4211 (8/19)
```
SQL: `CAST(SUM(opening_kill) AS DOUBLE)/NULLIF(SUM(kills),0)`.

### 3.13 `golden.player_kd_diff` — player.kd_diff, A26, dims [player, team]
```
Player09/Team57 173 (498-325) · Player03/Team66 170 (877-707) · Player20/Team11 142 (608-466)
Player06/Team11 137 (608-471) · Player40/Team37 133 (471-338)
```
SQL: `CAST(SUM(kills) - SUM(deaths) AS DOUBLE)`.

### 3.14 `golden.player_damage_taken_per_round` — player.damage_taken_per_round, A26, dims [player, team]
```
player18/Team21 105.22 (947/9) · Player41/Team64 100.00 (100/1) · Player43/Team46 100.00 (100/1)
Player57/Team59 99.78 (898/9) · Player63/Team65 99.64 (1395/14)
```
SQL: `CAST(SUM(damage_taken) AS DOUBLE)/NULLIF(COUNT(*),0)`.

### 3.15 `golden.player_kda` — player.kda_ratio, A26, dims [player, team]
```
Player34/Team36 7.667 (21+2/3) · Player30/Team01 3.667 (20+2/6) · Player17/Team33 3.5 (29+6/10)
Player05/Team47 3.35 (57+10/20) · Player12/Team70 3.286 (14+9/7)
```
SQL: `CAST(SUM(kills+assists) AS DOUBLE)/NULLIF(SUM(deaths),0)`.

### 3.16 `eval-008` — player.avg_flash_duration, A26, dims [player, team], map=inferno
```
Player33/Team55 4.6701s (1 flash) · Player56/Team69 4.6011s (1) · Player32/Team52 4.5168s (4)
Player27/Team18 4.4807s (3) · Player24/Team16 4.4161s (3)
```
SQL: `CAST(SUM(enemy_flash_duration_seconds) AS DOUBLE)/NULLIF(SUM(enemy_flashes),0)`.

### 3.17 `eval-034` — player.avg_flash_duration, A26, dims [player, team]
```
Player56/Team69 4.6011s (1) · Player50/Team38 4.4314s (3) · Player51/Team24 4.3686s (2)
Player01/Team65 4.2708s (1) · Player46/Team58 4.0645s (6)
```

### 3.18 `golden.player_kills_frag_synonym` — player.kills, M26, dims [player, team]
```
Player54/Team56 1645 · Player14/Team56 1470 · Player02/Team56 1375 · Player16/Team56 1318 · Player44/Team56 1306
```
SQL: `CAST(SUM(kills) AS DOUBLE)`.

### 3.19 `golden.demoted_pattern_drop_the_awp` — player.sniper_opening_pick_rate, M26, dims [player, team, weapon_class]
Identical computation to 3.5 (`golden.sniping`) — same metric/window.

### 3.20 `golden.demoted_pattern_semicolon_question` — player.trade_success_rate, M26, dims [player, team], team=Nimbus
```
Vexa/Nimbus 1.0 (38/38) · Oryn/Nimbus 0.9615 (25/26) · Qalix/Nimbus 0.9 (18/20)
Brix/Nimbus 0.8889 (24/27) · Zeph/Nimbus 0.8667 (13/15)
```
SQL: same as 3.3 with exact filter `team_name = 'Nimbus'`. (Question's "who led the roster" clause is non-metric and
excluded per the case spec.)

### 3.21 `golden.repair_loop_bad_dimension_corrected` — player.opening_success_rate, M26, dims [player, team]
Identical computation to 3.1 (`golden.opening_success`) — same metric/window (the repaired second provider outcome).

### 3.22 `golden.no_date_signal_default_window` — player.trade_success_rate, default last-90-days window (PARTIAL)
- **Window:** planner-injected default `today-89 .. today` (see `planner.py:_default_time_window`); as-of compute date
  2026-08-07 that is `2026-05-10 .. 2026-08-07`.
- **Filter:** `team = 'Nimbus'` (exact literal from the question).
- **Value as-of compute date:** **empty result set.** No Nimbus-tagged trade rows exist in the rolling window under the
  exact `'Nimbus'` literal: Nimbus roster rows in `2026-05-10..2026-08-07` carry the team tag `"Team Nimbus"` (identity
  drift), so the exact filter matches nothing.
- **Recomputation rule (pinned in the manifest):** recompute over `[today-89 .. today]` at eval time with the same SQL;
  the outcome depends on which team literal the planner emits for "Nimbus". Reference values for `team = 'Team Nimbus'`
  in the same window: Qalix `0.9405` (79/84), Vexa `0.9220` (130/141), Zeph `0.8916` (74/83), Oryn `0.8901` (81/91),
  Brix `0.8707` (128/147).

### 3.23 `golden.bind_param_filter_value_literal` — player.opening_success_rate, M26 (DEGENERATE)
- **Filter:** `player = "'; DROP TABLE players;--"` (a literal bind parameter, never interpolated/scanned).
- **Expected answer:** **empty result set** (status answered, zero rows). Verified: zero rows in
  `gold_player_round_stats` match the literal in `player_name` or `player_canonical_name`. This pins the bind-param
  boundary negative control.

## 4. Acceptance criteria mapping

| Criterion | Status | Evidence |
|---|---|---|
| Manifest covers all 23 golden cases (21 pinned + 2 partial/degenerate) | PASS | `golden_expected_answers.yaml` — `schema_version: 1`, `cases:` 23 entries; 21 with `expected_top_rows`, 2 with `handling: partial` / `handling: degenerate` |
| Values computed from `example-lake-bucket` gold via independent SQL; both-dialect check recorded for every ratio metric | PASS | §2.1 (independent gold-table SQL), §2.2 (CAST AS DOUBLE / NULLIF formulation; parity baseline), §2.4 (cross-check against source views) |
| Zero changes to `evals/runner.py` / `datasets.py` scoring logic | PASS | No edits to either file; compute-only manifest + report |
| Report documents provenance: compute date, source views/tables, per-case SQL | PASS | This report |

## 5. Caveats and follow-up notes

1. **Tie ordering:** many rates saturate at 1.0 (small samples). `expected_top_rows` uses a deterministic tiebreaker;
   strict row ORDER among equal values is not a data assertion. The eval-scoring follow-up (separate task) must be
   tie-tolerant.
2. **Team/player identity drift:** the same team appears under multiple tags in gold (`Nimbus` vs `Team Nimbus` vs
   `HyperNimbus`; `Team13` vs `Team14`). The manifest records the names exactly as the source
   views resolve them (per grain, `max_by` semantics), so expected rows match what the agent returns. The
   `no_date_signal_default_window` partial case exists precisely because of this drift.
3. **Map-name casing:** gold stores lower-case map names (`mirage`, `inferno`); the compute used the same literal values.
4. **Name-variant duplication:** some players appear under two name variants (e.g. `player18` / `player18``, same
   steam id) in gold; the manifest records both variants as separate rows exactly as the agent's source views do.
5. **Gold snapshot:** values are as-of the 2026-08-07 gold snapshot (`2026-01-24..2026-06-29` match-date extent). If
   gold is backfilled, the manifest's pinned windows must be recomputed.
