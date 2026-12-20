# Player Ranking System — Consolidated Action Plan

_Created 2026-06-27. Consolidates every recommendation from the pro-vs-anti debate ([RANKING_SYSTEM_DEBATE.md](RANKING_SYSTEM_DEBATE.md)) — judge's 6 recs, 3 unresolved-needs-data tests, anti's 4 surviving weaknesses, pro's concessions — plus the HLTV Rating 3.0 data-inventory findings and the per-component experimentation mechanics. Nothing here is lost: every source item maps to a phase task in the traceability matrix below._

## How to read this
- **5 phases, ordered by dependency.** Do Phase 0 + Phase 1 first (cheap, immediate). Phase 2 is the decisive validation work. Phase 3 de-risks the artifact. Phase 4 is the bigger gated improvements.
- Priority: **P0 = now**, **P1 = next**, **P2 = after validation exists**.
- Effort: **S** = hours, **M** = 1–2 days, **L** = multi-day.
- ⚠️ = a known trap. 🔁 = requires a rating rebuild + republish (expensive; prefer the DuckDB path `scripts/run_duckdb_fullhistory.py`, single-node Trino is fragile).

---

## Traceability matrix (so nothing is lost)
| Source recommendation | Phase task |
|---|---|
| Judge Rec 1 — view sorts wrong column / no provisional filter | **1.1** |
| Judge Rec 2 / Unresolved 1 / Anti 1 / Pro concession — validate ordering vs external truth | **2.2** |
| Judge Rec 3 / Anti 4 — reproducibility (stale hash) + frozen window | **3.1, 3.2, 3.3** |
| Judge Rec 4 / Anti 3 — ship SoS mu-prior (+0.034 AUC), lift the production block | **4.3** |
| Judge Rec 5 — pre-scale z pooling for overall; drop COALESCE→50 | **4.1** |
| Judge Rec 6 / Unresolved 2 — quantify Kalman cross-component correlation; fix overall σ (and μ) | **4.2** |
| Unresolved 3 — does sorting by conservative_rating improve the board? | **2.4** |
| HLTV data inventory — recompute as-of HLTV 3.0 from `player_map_performances` | **2.1** |
| HLTV component buckets (`fact_player_metrics_snapshot`) → per-component validation | **2.3** |
| Harness-pin gotcha (CONFIG_HASH 19daee vs live 550312aa) | **0.1** |
| Per-component experimentation enablement | **0.1 + 2.3** |

---

## Phase 0 — Unblock the toolchain (P0, S) — *prereq for all measurement*
**0.1 Re-point the backtest/acceptance harnesses from the dead hash to the live one.** ⚠️ The live published table is `config_hash 550312aa`; every harness still filters on `19daee` → it reads **zero rows** and any AUC is garbage.
- `experiments/eval/predictive_backtest.py:85` (`CONFIG_HASH`) and the identical copy in a second worktree.
- `experiments/eval/run_epic_acceptance.py:165` (`_BASELINE_CONFIG_HASH`).
- **Acceptance:** a smoke backtest run returns non-zero rows and a baseline team-AUC ≈ 0.566 against the live `550312aa` data.

> Note: keep all HLTV ratings (Phase 2) strictly as **held-out labels**, never model features — else you reintroduce the circularity.

---

## Phase 1 — Cheap surface fix (P0, S) — *no rebuild; views only*
**1.1 Fix the default leaderboard.** Today `v_player_strength_ratings_current` returns provisional players and is ordered by mu-based `dashboard_rating`, so a 1-map provisional (Player05, depth=1) tops the board and the σ-penalty is inoperative.
- File: `player_strength_rating/player_strength_views_platform_pg.sql` (current view ≈ lines 207–306; overall rollup ≈ 110–150; `conservative_rating = dashboard_rating − 1.0·dashboard_uncertainty` ≈ line 144) **and the Trino twin** `player_strength_views.sql`.
- Change: order by `conservative_rating DESC`; exclude provisionals. Prefer a **non-breaking** shape — add `ORDER BY conservative_rating` + either a `WHERE overall_is_provisional = false` *or* a separate `v_..._current_ranked` view — so dashboards that still want provisional rows don't break.
- 🔁-free: views are recreated from the existing base table (re-run the view DDL via the publish path), no data rebuild.
- **Acceptance:** top of the ranked view shows established players (not depth-1 provisionals); ordering is by conservative_rating; provisional count in the ranked view = 0.

---

## Phase 2 — Build the external-truth validation harness (P1, L) — *the decisive gate*
Goal: stop self-grading. Until this passes, the board is **an estimator, not a validated ranker**. Reuse the paired-bootstrap CI (`experiments/eval/significance.py:paired_bootstrap_ci`), the player-centric validity metric (`evaluate_player_centric_validity`) and the lockbox (`experiments/eval/backtest/lockbox.py:evaluate_lockbox`).

**2.1 As-of HLTV Rating 3.0 calibration view (M).** Recompute — do **not** seed-and-increment. Roll up `platform_pg.hltv_metadata_bronze.player_map_performances` (101,688 rows, all `rating_version='3.0'`) ⋈ `dim_matches` (for the date), round-weighted, strict `< match_date`, per `player_hltv_id`. ⚠️ The table has no date column (join `match_hltv_id`/`match_key`→`dim_matches`) and no rounds (weight via gold round counts or `kd`). Output ≈ HLTV's published window rating, not exact — fine for ordering/correlation.

**2.2 Overall-ordering validation (M) — Judge Rec 2 / Unresolved 1 / Anti 1.** On the **non-provisional** cohort: Spearman(as-of overall mu, as-of HLTV 3.0 from 2.1) + a **per-player retrodictive** test (does higher as-of mu predict the player's *next-match* individual HLTV 3.0 / ADR vs teammates). Run under the lockbox with the paired CI. **Acceptance:** a written validation report (md + MLflow) with the correlation/AUC and a pass/fail verdict; flag AUC≥0.90 as suspicious circularity.

**2.3 Per-component validation (S–M) — HLTV buckets.** Cross-sectionally correlate each component mu against `fact_player_metrics_snapshot` HLTV buckets: combat↔`firepower`, opening↔`opening`/`entrying`, trading↔`trading`, clutch↔`clutching`, utility↔`utility`, sniping↔`sniping`. ⚠️ That table is ~1 row/player scattered over 64 dates — a sparse cross-section, not a series. **Acceptance:** per-component Spearman table; localizes which components track HLTV and which don't.

**2.4 conservative_rating sort A/B (S) — Unresolved 3.** Re-run the predictive backtest on a conservative-sorted vs mu-sorted cohort to confirm Phase 1.1 actually improves the board. **Acceptance:** documented ΔAUC.

---

## Phase 3 — Reproducibility & freshness (P1, M) — *Judge Rec 3 / Anti 4*
**3.1 Kill the stale hash.** ⚠️ Main can't regenerate the live `550312aa` artifact because `19daee` is hard-coded in: `player_strength_views_platform_pg.sql:61,327,341`; `player_strength_views.sql:34,252`; `player_strength_metric_observations.sql:235`; `scripts/run_duckdb_fullhistory.py:57`; tests (`test_engine_vectorization_equality.py:54`, `test_player_strength_publish_platform_pg_swap.py:46`); `scripts/spike_duckdb_pipeline.py:152`. Make the hash a **single sourced value** (derive from config, not literals) so it never drifts again.
**3.2 Parameterize the window.** `scripts/run_duckdb_fullhistory.py:55-56` (`WINDOW_START`/`WINDOW_END`) → CLI args / rolling end so rankings roll forward (currently frozen at 2026-06-02, ~25 days stale).
**3.3 Rebuild-from-repo regression test.** A test that runs the pipeline from `main` and reproduces the live config_hash + row shape.
- **Acceptance:** `python scripts/run_duckdb_fullhistory.py --window-end <today>` runs from main with no hash-assert failure, reproduces the live hash, and refreshes through today.

---

## Phase 4 — Statistical & architectural improvements (P2) — *gated; validate-after via Phase 2*
🔁 Each item changes the config/engine → **new config_hash → rebuild + republish → re-run Phase 3 hash update**.

**4.1 Overall aggregation redesign (M–L) — Judge Rec 5.** Replace the view's weighted-average-of-dashboard-ratings with **precision-weighted pre-scale z pooling**; replace `COALESCE(…,25/8.333/50)` default-fill (views ≈ lines 110–150) with a **coverage-aware widened-σ prior** for missing components. **Acceptance:** equal-or-better Phase 2 correlation + the acceptance run passing.

**4.2 Kalman cross-correlation (S–M) — Judge Rec 6 / Unresolved 2.** Compute the Pearson corr matrix of per-player z across combat/opening/trading. If |r| is material, the precision-weighted overall **mu** is double-counting correlated evidence (not just understating σ) — add a covariance term to the overall σ and correct the pooling. **Acceptance:** corr matrix documented; σ (and μ) corrected if confirmed.

**4.3 Ship the SoS mu-prior (M–L) — Judge Rec 4 / Anti 3.** The +0.034-AUC fix is graduated on the SoS mu-prior graduation branch: config block `strength_of_schedule:{method: mu_prior, coef: 2.0}` + `min_matches:10` in `config/player_strength_v1.yaml:15-17,12`; engine applies `display_mu = posterior_mu + coef·sos_factor` post-Kalman (`engine.py:759-768`, factor at 672-683). ⚠️ Built on the OLD `19daee` baseline → **rebase onto canonical-identity (550312aa) first**. Gated by a **BLOCKED** task (pin graduated rating contract) — unblock it. **Acceptance:** the acceptance run passing (CI excludes 0, p<0.05) on the live data **and** improved external-truth correlation (Phase 2); then rebuild+republish.

---

## Cross-cutting constraints
- Keep the `team_counts==2` guard; per-map `player_team_hltv_id` identity flicker is still unresolved (gold task).
- HLTV Rating 3.0 / buckets are **calibration-only** — never model inputs.
- Any rebuild: prefer the DuckDB path; restart Trino if you must use it (it degrades over long runs).

## Suggested new work items
- Suggested follow-up tasks: 0.1 (harness re-point), 1.1 (view fix), 2.1 (HLTV as-of view), 3.1–3.3 (reproducibility), 4.1 (aggregation), 4.2 (correlation).

## Verification (end-to-end)
1. **Phase 0:** run the backtest smoke → non-zero rows, baseline AUC ≈ 0.566.
2. **Phase 1:** query the ranked view → 0 provisionals, ordered by conservative_rating, Player05 no longer #1.
3. **Phase 2:** validation report exists with Spearman(mu, HLTV 3.0) + per-component table + retrodictive AUC + verdict.
4. **Phase 3:** repo rebuild reproduces live hash and refreshes to today; regression test green.
5. **Phase 4:** each change passes the acceptance run AND holds/improves the Phase 2 correlation before republish.
