# Identity Coverage Report

Status: **ROUND 2 COMPLETE — all measurements filled (executed 2026-08-13).**

- **Execution method:** `gold/docs/reports/identity_coverage_queries.sql` executed by the
  orchestrator against live OVH gold — DuckDB `delta_scan` on
  `s3://example-lake-bucket/warehouse/gold/`, run inside a throwaway container from the
  `agent-duckdb` image using the same S3 secret as the agent.
- **Determinism:** executed **twice**; both runs produced **byte-identical CSVs**
  (determinism check PASSED).
- **Raw results:** preserved verbatim in
  `gold/docs/reports/identity_coverage_results_2026-08-13.csv`.
- Round 1 (tooling + skeleton) was committed previously; this round only fills the
  measured numbers, instantiates the T5 thresholds, and records the N/A cells for steam-id-only marts.

- Epic: canonical team/player identity: fix gold facts at source.
- Task: T0 — reconcile prior clan-identity plan + quantify per-mart unresolved coverage.
- Scope: agent-read gold mart set (10 marts); docs + SQL tooling only. No model/schema changes, no fixes.

---

## 1. Prior-plan reconciliation (2026-04-30 plan → 2026-08-13)

Full per-task disposition with evidence: status header in
`gold/docs/gold_clan_identity_refactor_plan.md`. Summary:

| Prior task | Disposition | One-line reason |
|---|---|---|
| 1 side/clan aliases | EXECUTED (deviations) | `player_side`/`player_clan_name` live in 4 player marts; deviations: gold_economy_round has no `team_side`/`team_clan_name` aliases; gold_match_player_summary has no `player_side`. |
| 2 gold_damage_sources | EXECUTED | `player_side`/`player_clan_name`/`player_hltv_id` present. |
| 3 gold_utility_impact | EXECUTED | `player_clan_name`/`player_hltv_id`/`player_side` present. |
| 4 role-specific event naming | EXECUTED (deviation) | trades/opening_duels/objective carry `*_clan_name` + `*_side`; `opening_*_team` renamed away (removed, not kept). |
| 5 schema docs/tests | EXECUTED | `accepted_values` tests on `*_side`; legacy markings in schema_*.yml. |
| 6 DQ profiling | EXECUTED (gap) | `gold/pipeline/sql/gold_identity_quality_profiling.sql` + test; measures blanks/leakage/fragmentation/status, **not** dangling ids; skips gold_clutch_events + gold_economy_round. |
| 7 gold_match_team_summary_by_clan | **STALE** | Model never built (name exists only in the plan doc). Current gold_match_team_summary groups by `team_identity_key` + `team_side` + `side_stint_number` — the `MAX(clan_name)`-over-mixed-sides hazard is gone at identity-stint level, but the by-clan merged model never landed; remaining intent is superseded by the canonical-first identity views. |
| 8 consumers use `*_clan_name` for display | **SUPERSEDED** | By the canonical-first identity views with display-preserving fallback (hltv id → canonical name → `*_clan_name` → match `team1/2_name`). |

### Task 7 evidence (from repo, 2026-08-13)
- `gold_match_team_summary_by_clan`: **does not exist** — `grep -rn` across the repo hits only the plan doc itself (doc lines 313/330/335/343/356/419).
- `gold_match_team_summary` **exists and is consumed**: `gold/models/marts/gold/gold_match_team_summary.py` (grain = `match_id, map_partition, team_identity_key, team_side, side_stint_number`; `team_identity_key = hltv:<id>` with `NULLIF(TRIM(team_clan_name),'')` fallback), consumed by `gold/gold_powerbi_views.sql` (`v_match_team_summary`, lines 33/39/79) and `gold/data_augmentation/`.
- `team_identity_key`/`team_identity_status`/`side_stint_number` existed before the DuckDB conversion (present in the pre-conversion Trino SQL), i.e., the identity-key stint grouping predates this reconciliation.
- Conclusion: prior Task 7 = **STALE** (partially executed in spirit at stint level; the v2 by-clan model never built; the canonical-first identity epic owns the remaining by-clan merge intent).

### Task 8 evidence (from repo)
- The canonical-first identity epic's views with display-preserving fallback supersede the "consumers use `*_clan_name` for display" migration: display identity now derives from canonical columns first (hltv id + canonical name + identity status already flow silver→gold, e.g. `player_hltv_id`/`player_canonical_name`/`player_identity_status` in gold_player_round_stats / gold_match_player_summary, `team_*` in gold_team_round_stats / gold_match_team_summary), with `*_clan_name` as the display fallback — not the primary display source.

---

## 2. Verified identity-column inventory (agent-read marts)

Column evidence: final `SELECT` of each model in `gold/models/marts/gold/*.py` +
schema contracts in `gold/models/marts/gold/schema_*.yml` (2026-08-13).

| Mart | Per-row player hltv id | Per-row team hltv id | Match-level team ids | Display (clan) columns |
|---|---|---|---|---|
| gold_player_round_stats | `player_hltv_id`, `player_steam_id` | `player_team_hltv_id` | `team1_hltv_id`, `team2_hltv_id` (+`team1_name`/`team2_name`) | `player_clan_name` (=`clan_name`) |
| gold_match_player_summary | `player_hltv_id`, `player_steam_id` | `player_team_hltv_id` | `team1_hltv_id`, `team2_hltv_id` | `player_clan_name` (=`clan_name`) |
| gold_opening_duels | `opening_killer_hltv_id`, `opening_victim_hltv_id` (+ steam ids) | — (team_id = side 2/3 only) | `team1_hltv_id`, `team2_hltv_id` | `opening_killer_clan_name`, `opening_victim_clan_name` |
| gold_trades | **none** (3× steam ids only) | — (team_id = side 2/3 only) | `team1_hltv_id`, `team2_hltv_id` | `traded_player_clan_name`, `original_killer_clan_name`, `trade_killer_clan_name` |
| gold_clutch_events | **none** (`player_steam_id` only) | — (`winner_team_id` = side 2/3) | `team1_hltv_id`, `team2_hltv_id` | `player_clan_name` (=`clan_name`) |
| gold_utility_impact | `player_hltv_id`, `player_steam_id` | — (team_id = side 2/3 only) | `team1_hltv_id`, `team2_hltv_id` | `player_clan_name` |
| gold_weapon_usage | `player_hltv_id`, `player_steam_id` | — (team_id = side 2/3 only) | `team1_hltv_id`, `team2_hltv_id` | `player_clan_name` (=`clan_name`) |
| gold_economy_round | n/a (team-grain) | **none** (`team_id` = side 2/3; `team` = T/CT) | `team1_hltv_id`, `team2_hltv_id` | `clan_name` |
| gold_objective_events | **none** (no player ids at all) | — | `team1_hltv_id`, `team2_hltv_id` | `planting_clan_name`, `defusing_clan_name` |
| gold_match_team_summary | n/a (team-grain) | `team_hltv_id` (+`team_identity_key`) | `team1_hltv_id`, `team2_hltv_id` | `team_clan_name` |

Dims (same S3 prefix): `dim_team(hltv_team_id, team_name, …)`, `dim_players(hltv_player_id, nickname, …)` — both `INTEGER` ids, cast to `BIGINT` in the queries for join safety.

---

## 3. Coverage queries — list and definitions

File: `gold/docs/reports/identity_coverage_queries.sql` (20 queries: Q1–Q10 Section A, Q11–Q20 Section B).

**Section A** (one row per identity id column a mart carries): `null_pct` = % rows with NULL id; `dangling_pct` = % rows whose non-NULL id does not join the corresponding dim (denominator = total rows in both cases). `N/A` cells in the results table = the mart has no such column (see inventory above); steam-id-only marts (trades, clutch) and objective are `N/A` for player hltv.

**Section B** (T7 fallback inputs): `blank_pct` = % rows with blank/null display clan column. The deeper the fallback must reach (id → canonical → clan → match names), the larger this number.

| # | Mart | Section A rows (id columns) | Section B (display columns) |
|---|---|---|---|
| Q1/Q11 | gold_player_round_stats | player_hltv_id, player_team_hltv_id, team1_hltv_id, team2_hltv_id | player_clan_name |
| Q2/Q12 | gold_match_player_summary | player_hltv_id, player_team_hltv_id, team1_hltv_id, team2_hltv_id | player_clan_name |
| Q3/Q13 | gold_opening_duels | opening_killer_hltv_id, opening_victim_hltv_id, team1_hltv_id, team2_hltv_id | opening_killer/victim_clan_name |
| Q4/Q14 | gold_trades | team1_hltv_id, team2_hltv_id (player hltv N/A) | traded_player/original_killer/trade_killer_clan_name |
| Q5/Q15 | gold_clutch_events | team1_hltv_id, team2_hltv_id (player hltv N/A) | player_clan_name |
| Q6/Q16 | gold_utility_impact | player_hltv_id, team1_hltv_id, team2_hltv_id | player_clan_name |
| Q7/Q17 | gold_weapon_usage | player_hltv_id, team1_hltv_id, team2_hltv_id | player_clan_name |
| Q8/Q18 | gold_economy_round | team1_hltv_id, team2_hltv_id (per-row team hltv N/A) | clan_name |
| Q9/Q19 | gold_objective_events | team1_hltv_id, team2_hltv_id (player hltv N/A) | planting/defusing_clan_name (attempted rows only) |
| Q10/Q20 | gold_match_team_summary | team_hltv_id, team1_hltv_id, team2_hltv_id | team_clan_name |

Known limitations of this measurement (by design):
- Measures NULLs and dim-join failures only — **not** wrong mappings (e.g., Team Nova → 9000002); see §5.
- Match-level `team1_hltv_id`/`team2_hltv_id` are per-match metadata; a side-switching map keeps the same two ids, so match-level dangling ≈ metadata-level quality, not per-stint resolution quality. Only `player_team_hltv_id` / `team_hltv_id` reflect per-row resolution.
- `dim_team`/`dim_players` are built from neondb authority + observed names; a dangling id means "absent from both" — the strictest definition available in-repo.

---

## 4. Results — per-mart coverage (measured 2026-08-13, round 2)

### Section A — hltv id coverage (measured 2026-08-13, denominator = total rows)

| Mart | id column | total_rows | null_rows | null_pct | dangling_rows | dangling_pct |
|---|---|---|---|---|---|---|
| gold_player_round_stats | player_hltv_id | 2,461,361 | 53,732 | 2.18 | 2,175 | 0.09 |
| gold_player_round_stats | player_team_hltv_id | 2,461,361 | 229,341 | 9.32 | 0 | 0.0 |
| gold_player_round_stats | team1_hltv_id / team2_hltv_id | 2,461,361 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_match_player_summary | player_hltv_id | 114,891 | 2,645 | 2.3 | 103 | 0.09 |
| gold_match_player_summary | player_team_hltv_id | 114,891 | 10,909 | 9.5 | 0 | 0.0 |
| gold_match_player_summary | team1_hltv_id / team2_hltv_id | 114,891 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_opening_duels | opening_killer_hltv_id | 245,712 | 4,914 | 2.0 | 169 | 0.07 |
| gold_opening_duels | opening_victim_hltv_id | 245,712 | 5,509 | 2.24 | 198 | 0.08 |
| gold_opening_duels | team1_hltv_id / team2_hltv_id | 245,712 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_trades | team1_hltv_id / team2_hltv_id | 366,832 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_trades | player-level hltv | **N/A** — see §4.2 | | | | |
| gold_clutch_events | team1_hltv_id / team2_hltv_id | 258,626 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_clutch_events | player-level hltv | **N/A** — see §4.2 | | | | |
| gold_utility_impact | player_hltv_id | 1,915,873 | 40,553 | 2.12 | 1,559 | 0.08 |
| gold_utility_impact | team1_hltv_id / team2_hltv_id | 1,915,873 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_weapon_usage | player_hltv_id | 2,400,922 | 51,695 | 2.15 | 2,121 | 0.09 |
| gold_weapon_usage | team1_hltv_id / team2_hltv_id | 2,400,922 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_economy_round | team1_hltv_id / team2_hltv_id | 492,072 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_economy_round | per-row team hltv | **N/A** (no such column in the mart) | | | | |
| gold_objective_events | team1_hltv_id / team2_hltv_id | 246,140 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |
| gold_objective_events | player-level hltv | **N/A** — see §4.2 | | | | |
| gold_match_team_summary | team_hltv_id | 52,259 | 1,325 | 2.54 | 0 | 0.0 |
| gold_match_team_summary | team1_hltv_id / team2_hltv_id | 52,259 | 0 / 0 | 0.0 / 0.0 | 0 / 0 | 0.0 / 0.0 |

### Section B — display-name (clan) coverage for the T7 fallback chain (measured 2026-08-13)

| Mart | display column | total_rows | blank_rows | blank_pct |
|---|---|---|---|---|
| gold_player_round_stats | player_clan_name | 2,461,361 | 0 | 0.0 |
| gold_match_player_summary | player_clan_name | 114,891 | 0 | 0.0 |
| gold_opening_duels | opening_killer_clan_name / opening_victim_clan_name | 245,712 | 0 / 0 | 0.0 / 0.0 |
| gold_trades | traded_player / original_killer / trade_killer_clan_name | 366,832 | 0 / 0 / 0 | 0.0 / 0.0 / 0.0 |
| gold_clutch_events | player_clan_name | 258,626 | 5 | 0.0 |
| gold_utility_impact | player_clan_name | 1,915,873 | 138 | 0.01 |
| gold_weapon_usage | player_clan_name | 2,400,922 | 0 | 0.0 |
| gold_economy_round | clan_name | 492,072 | 0 | 0.0 |
| gold_objective_events | planting_clan_name (attempted rows) | 145,502 | 1 | 0.0 |
| gold_objective_events | defusing_clan_name (attempted rows) | 39,747 | 1 | 0.0 |
| gold_match_team_summary | team_clan_name | 52,259 | 0 | 0.0 |

### 4.1 Notable observations (one-liners)

- **Team resolution lags player resolution**: `player_team_hltv_id` is NULL in
  **9.32% / 9.5%** of player-round / match-player-summary rows while `player_hltv_id` is
  NULL in only **2.18% / 2.3%** — the per-row player's *team* id is the weakest canonical
  link, consistent with the rules doc (team stint-level NULL 30.6% vs player 1.43%).
- **Match-level `team1_hltv_id`/`team2_hltv_id` are 100% populated and 0% dangling in all
  10 marts** — match metadata ids are fully resolved (but they are per-match, not
  per-stint resolution; see §3 limitation note).
- **Display (clan) blanks are ~0% everywhere** (0 blank rows in 10 of the 14 measured
  display columns; the only non-zero: 138 rows in gold_utility_impact = 0.01%, 5 in
  gold_clutch_events, 1 each in gold_objective_events planting/defusing) — the
  `*_clan_name` display step of the T7 fallback chain almost never fires. The real
  fallback exposure is the **hltv-id step**: ~2.0–2.5% null on per-row player/team ids.
- **Dangling rates are tiny** (0.07–0.09% for player ids, 0.0% for all team ids) —
  `dim_team`/`dim_players` cover essentially every non-NULL resolved id on prod.
- `team_hltv_id` in gold_match_team_summary is NULL in 2.54% of rows (1,325/52,259) with
  0 dangling — per-row team resolution quality is in the same band as player ids.
- Row-volume context for thresholds: player-grain marts 0.25–2.4M rows, team-grain
  economy 492k, match_team_summary 52k, trades 367k, clutch 259k, duels 246k, objective 246k.

### 4.2 N/A player-level coverage (Q4/Q5/Q9) — T2 dependency

PROD `gold_trades`, `gold_clutch_events`, and `gold_objective_events` **do not yet carry
per-actor hltv ids** (trades/clutch expose steam ids only; objective exposes no player
ids — see inventory §2), so player-level hltv coverage is **N/A** for those marts.
**T2 (merged on the epic integration branch) adds exactly those columns.**
Until a post-T6 re-measurement runs against the widened schemas, T5 thresholds for the
new actor columns should reuse the measured **player_hltv_id resolvable fraction
(2.12–2.30% null, 0.08–0.09% dangling — exact measured min–max over the four marts'
`player_hltv_id` columns in Section A)** as the derivation basis (same silver identity
map feeds all player marts).

---

## 5. Team Nova mis-resolution cross-check

- **Claim**: 118 raw "Team Nova" rows resolve to Team Nova fe (hltv 9000002); correct team is Team Nova (9000001).
- **Repo-doc confirmation**: `gold/docs/identity_dq_and_normalizer_rules.md`, DON'T-COLLAPSE section (teams): *"Team Nova 9000001 vs Team Nova fe 9000002 — ⚠ ALL 118 raw "Team Nova" rows currently resolve to 9000002 (fe): a LIVE MIS-RESOLUTION to fix + guard (indistinguishable after normalize → needs a guard, not a merge)."* — the 118-row / hltv-9000002 claim **matches the doc exactly**. The same doc's team baseline (413 confident ids / 647 raw clans; NULL hltv_id 30.6%) is the prior measurement context; the 118 Team Nova rows are inside the resolved set (wrong mapping, not NULL).
- **Would the coverage queries surface it?** **No.** Q1–Q20 measure NULLs and dim-join failures only. The 118 rows carry hltv id 9000002, which exists in `dim_team` (not NULL, not dangling) → all four Section A metrics stay "healthy". A wrong-mapping check is **explicitly out of scope** for this measurement round.
- **What WOULD catch it** (named for T5/T7 follow-up, none implemented here):
  1. **alias→id function guard** (rules doc, team DQ guard #2): normalized `team nova` maps to `{9000001, 9000002}` → `GROUP BY alias_normalized HAVING COUNT(DISTINCT hltv_team_id) > 1` outside an explicit exception set. This is the canonical catch.
  2. **raw-vs-canonical mismatch check**: rows whose raw clan normalized to an alias of team A resolve to team B (here raw `Team Nova` is an alias of 9000001; resolved `team_canonical_name` = "Team Nova fe" ≠ 9000001's canonical). Needs a new check; the existing `v_identity_alias_fragmentation` view shows the symptom (9000002 gains `Team Nova` as a raw-clan alias → `needs_review`) but does not alert.
  3. **rebrand/allowlist DQ** (rules doc team DQ guard #1) — the allowlist prevents false positives on legitimately renamed teams, keeping guard 1 precise.

---

## 6. T5 threshold derivation — RULE (direction/bound with rationale)

**Rule (per mart M and identity id column C, from round-2 measurements):**

> Let `r(M,C)` = measured non-null fraction (1 − null_pct/100) on live gold, and
> `d(M,C)` = measured dangling fraction. Then:
> - **Canonical-not-null floor:** `θ_nonnull(M,C) = max(0, r(M,C) − MARGIN)` — alert when
>   `1 − null_pct/100 < θ_nonnull(M,C)`.
> - **Dangling ceiling:** `θ_dangling(M,C) = d(M,C) + MARGIN` — alert when `dangling_pct/100 > θ_dangling(M,C)`.
> - **MARGIN = 5 percentage points** (configurable; see below).
> - For Section B display columns: `blank_pct/100 ≤ measured_blank + MARGIN`.

**Instantiation (measured 2026-08-13; rates only — never row-count pinning)**

`θ_nonnull` (floor, % of rows that must resolve) = measured resolvable fraction − 5pp;
`θ_dangling` (ceiling, % of rows allowed to miss the dim join) = measured + 5pp.
"resolvable fraction" = 100 − null_pct. Pair cells show team1 / team2.

| Mart | id column | measured null_pct | **θ_nonnull** | measured dangling_pct | **θ_dangling** |
|---|---|---|---|---|---|
| gold_player_round_stats | player_hltv_id | 2.18 | **92.82** | 0.09 | **5.09** |
| gold_player_round_stats | player_team_hltv_id | 9.32 | **85.68** | 0.0 | **5.0** |
| gold_player_round_stats | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_match_player_summary | player_hltv_id | 2.3 | **92.7** | 0.09 | **5.09** |
| gold_match_player_summary | player_team_hltv_id | 9.5 | **85.5** | 0.0 | **5.0** |
| gold_match_player_summary | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_opening_duels | opening_killer_hltv_id | 2.0 | **93.0** | 0.07 | **5.07** |
| gold_opening_duels | opening_victim_hltv_id | 2.24 | **92.76** | 0.08 | **5.08** |
| gold_opening_duels | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_trades | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_trades | actor hltv (T2 cols) | n/a | see §4.2 | n/a | see §4.2 |
| gold_clutch_events | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_clutch_events | actor hltv (T2 cols) | n/a | see §4.2 | n/a | see §4.2 |
| gold_utility_impact | player_hltv_id | 2.12 | **92.88** | 0.08 | **5.08** |
| gold_utility_impact | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_weapon_usage | player_hltv_id | 2.15 | **92.85** | 0.09 | **5.09** |
| gold_weapon_usage | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_economy_round | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_objective_events | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |
| gold_objective_events | actor hltv (T2 cols) | n/a | see §4.2 | n/a | see §4.2 |
| gold_match_team_summary | team_hltv_id | 2.54 | **92.46** | 0.0 | **5.0** |
| gold_match_team_summary | team1/2_hltv_id | 0.0 / 0.0 | **95.0 / 95.0** | 0.0 / 0.0 | **5.0 / 5.0** |

Section B (display columns, all marts): measured blank_pct ≤ 0.01 → **θ_blank = measured + 5pp
(5.0–5.01%)**; practically, any sustained rise in blank display names above ~0.1% is worth a
manual look before the threshold trips.

Derivation-basis note: for the new per-actor hltv columns in trades / clutch /
objective, apply the RULE mechanically to the **max of the §4.2 band** (2.12–2.30% null →
`θ_nonnull = 100 − 2.30 − 5 = 92.7`; 0.08–0.09% dangling → `θ_dangling = 0.09 + 5 = 5.09`;
band max gives the strictest bound — smallest floor, largest ceiling) until a post-T6
re-measurement replaces them.

**Rationale**
1. `r(M,C)` is the *achievable resolvable fraction on the current dataset* — it already includes genuinely unresolvable rows (unknown/`needs_review` identities, missing match metadata). Demanding more than the data can deliver would fail on today's data; the threshold is a **regression floor**, not a target.
2. **Never pin exact row counts.** Thresholds are rates only: dataset growth adds rows to numerator and denominator; absolute counts would trip alerts on scale, not quality.
3. MARGIN absorbs window-to-window variance and future data-mix changes (new leagues/maps add unresolved rows without a pipeline regression). 5pp is deliberately conservative; if round-2 noise across two adjacent windows exceeds ~2pp, raise MARGIN to half the observed window spread + 1pp and record it here.
4. Dangling has a ceiling rather than a floor because a *rise* in join failures indicates dim or resolution regression; a small allowance covers dim rebuild lag (dims are rebuilt from neondb authority, which can lag match ingestion). All measured dangling rates are ≤0.09%, so the +5pp ceiling is a regression guard, not an operating target.
5. N/A cells (steam-only marts, objective, economy per-row team) get no id threshold; their T5 guard is the Section B display-blank rule above (the fallback's reach). The wrong-mapping class (Team Nova-type) is **not** covered by T5 rates — it needs the §5 guards, which the epic must schedule.

**T7 input derived from the same numbers:** the fallback chain (canonical id → canonical name → `*_clan_name` → match `team1/2_name`) should be deployed when, per mart, `null_pct + dangling_pct` exceeds the level the canonical-first view tolerates (design decision in T7; this round only quantifies the chain's exposure via Section B).

---

## 7. Out-of-scope / not fabricated

- Measurements exist as of round 2 (2026-08-13): all cells above are the orchestrator's
  live-OVH execution results, preserved verbatim in
  `identity_coverage_results_2026-08-13.csv` (two runs, byte-identical). No number was
  invented or adjusted; rounding is the queries' own `ROUND(…, 2)`.
- No model/schema changes; no fixes (Team Nova guard, fallback views) implemented — T5/T7 own those.
- Wrong-mapping detection (Team Nova class) is out of scope for the coverage queries by design (§5).
- Derived thresholds (§6 instantiation) are the RULE applied to the measured rates with the
  fixed 5pp MARGIN — derivation is mechanical, not tuned to pass.

## Lessons (from this round)

- `gold_match_team_summary_by_clan` is a doc-ghost: plan references it, repo never had it. Lesson: prior-plan acceptance criteria that name a model should be verified against the model manifest, not the plan text.
- The prior plan's Task 6 profiling SQL already covers blanks/leakage/fragmentation; the new coverage queries deliberately complement (dangling + missing marts) instead of duplicating.
- `delta_scan` S3 paths in evidence views are the canonical table-access pattern for OVH gold; dims share the same prefix — reusable for any future join-based DQ.
- On Windows, huge single-shot heredocs fail with `ENAMETOOLONG` (uv_spawn command-line limit); write files incrementally.
- DuckDB binder requires `t.n` from a CROSS-JOINed 1-row CTE to be aggregated (`MAX(t.n)`) even in `NULLIF` — a pattern to remember when writing coverage queries.
- `graphify query` from `C:/path/to/workspace` is available and confirms the consumer graph (powerbi + data_augmentation) for gold marts.
