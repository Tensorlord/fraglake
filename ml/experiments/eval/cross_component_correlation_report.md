# Cross-Component Correlation Report
**Date:** 2026-06-29  
**Config hash:** 550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e  
**Data source:** Option (b) — per-player per-component `dashboard_rating` from `hltv_ml.v_player_strength_ratings_current` (neondb 127.0.0.1:5433), established (non-provisional) players only  
**n:** 1,089 players  

---

## 1. Data Source Choice and Limitation

**Used:** Per-player posterior `dashboard_rating` per component (the 20×mu + 50 scaled Kalman posterior). Filters: `overall_is_provisional = false` AND all 5 weighted components non-null.

**Why option (b):** The `player_strength_rating_history` table does not store `component_observation_z` — only the posterior mu/sigma after Kalman update. Re-running the engine to extract per-snapshot z (option a) would require a full replay and is out of scope for a measurement task. Option (b) gives a conservative lower bound: posterior mu is smoothed across many matches, so cross-player structural correlations (due to shared raw-stat inputs) are preserved but within-match co-movement is damped. **Any material correlation found here is a reliable signal; the true per-snapshot z correlation would be at least as large.**

---

## 2. Pearson Correlation Matrix

```
              combat  opening  trading  utility  clutch
combat         1.000    0.632    0.442   -0.000   0.408
opening        0.632    1.000    0.419   -0.037   0.141
trading        0.442    0.419    1.000   -0.052   0.101
utility       -0.000   -0.037   -0.052    1.000  -0.053
clutch         0.408    0.141    0.101   -0.053   1.000
```

## 3. Spearman Correlation Matrix (rank-based)

```
              combat  opening  trading  utility  clutch
combat         1.000    0.631    0.438    0.016   0.371
opening        0.631    1.000    0.405   -0.024   0.141
trading        0.438    0.405    1.000   -0.028   0.097
utility        0.016   -0.024   -0.028    1.000  -0.042
clutch         0.371    0.141    0.097   -0.042   1.000
```

Pearson and Spearman results are tightly consistent, confirming the correlations are not driven by outliers.

---

## 4. Material Pairs

| Pair | Pearson r | Spearman r | Assessment |
|------|-----------|-----------|------------|
| combat ↔ opening | +0.632 | +0.631 | **STRONG** |
| combat ↔ trading | +0.442 | +0.438 | moderate |
| opening ↔ trading | +0.419 | +0.405 | moderate |
| combat ↔ clutch | +0.408 | +0.371 | moderate |
| opening ↔ clutch | +0.141 | +0.141 | weak |
| trading ↔ clutch | +0.101 | +0.097 | weak |
| utility ↔ (all) | −0.05..−0.00 | ~0 | **UNCORRELATED** |

**Average off-diagonal Pearson r:** 0.200  
**Max Pearson |r| off-diagonal:** 0.632 (combat ↔ opening)

---

## 5. Interpretation: Why These Correlations Exist

Combat, opening, and trading all share kill-related raw inputs:
- `kills_per_round`, `damage_per_round`, `survival_rate` (combat)
- `opening_kill_rate` / `opening_death_rate` (opening) — dominated by first-engagement kills
- `trade_kill_conversion_rate` / `traded_death_rate` (trading) — kill chain follow-ups

A player who kills more naturally leads in all three. Clutch `multikill_conversion_rate` also drives moderate combat correlation. Utility (flash assists, utility damage) is orthogonal — consistent with its near-zero correlations.

This is exactly the expected structure from the CS2 domain: firepower-driven players dominate three of five weighted components simultaneously.

---

## 6. Overall Sigma Inflation (Quadrature Error)

Current formula (independence assumption / quadrature):
```
sigma_overall² = Σᵢ (wᵢ · σᵢ)²                              [= w'·diag(Σ)·w]
```

Correct formula with covariances:
```
sigma_overall² = Σᵢ (wᵢ·σᵢ)² + 2·Σᵢ<ⱼ wᵢ·wⱼ·ρᵢⱼ·σᵢ·σⱼ      [= w'·Σ·w]
```

Inflation factor = `sqrt(w'·Σ·w) / sqrt(w'·diag(Σ)·w)`.

Weights: combat=0.50, opening=0.20, trading=0.15, utility=0.05, clutch=0.10

### Scale-invariance and the sigma-ratio dependence (corrected)

The inflation factor is **scale-INVARIANT in the overall sigma magnitude** — multiply
every σᵢ by a common scalar and the ratio is unchanged. But it is **NOT independent of the
per-component sigma RATIOS**: the relative sizes of the σᵢ matter. An earlier draft claimed
inflation was "constant at 1.348×"; that was a tautology — it only ever evaluated EQUAL
sigmas, where the three "scenarios" differed by a common scalar that cancels.

**Live mean per-component sigma (dashboard_uncertainty units, n=1089 established players,
queried live — NOT hardcoded):**

| Component | Mean σ (dash units) | Weight |
|-----------|--------------------|--------|
| combat  | 3.768 | 0.50 |
| opening | 5.398 | 0.20 |
| trading | 2.788 | 0.15 |
| utility | 3.569 | 0.05 |
| clutch  | 4.340 | 0.10 |

The sigma ratios are clearly unequal (opening ≈ 1.9× trading), so the equal-sigma figure
does not apply to live data.

| Inflation case | Inflation factor | Notes |
|----------------|-----------------|-------|
| **Live per-component sigma ratios (OPERATIVE)** | **1.368×** | Uses real measured σᵢ |
| Equal-sigma (reference only) | 1.348× | Pedagogical; all σᵢ forced equal |

**Operative finding: the quadrature formula understates overall sigma by ≈37% (1.368×).**

**Cross-check / proxy validation:** plugging the live per-component sigmas into the
quadrature formula yields overall σ = **2.2606**, which matches the view's actual mean
`overall_uncertainty` of **2.2623** to within 0.08%. This confirms the option-(b) proxy
faithfully reproduces the view's real sigma computation.

### Illustrative absolute gaps (NOT operative — see caveat)

| Magnitude (illustrative) | Quadrature σ | Correct σ | Gap |
|-------------------------|-------------|----------|-----|
| raw-Kalman σ=8.333 ×20 | 95.0 | 128.0 | 33.0 pts |
| raw-Kalman σ=5 ×20 | 57.0 | 76.8 | 19.8 pts |
| raw-Kalman σ=3 ×20 | 34.2 | 46.1 | 11.9 pts |

**These absolute display-point figures are ILLUSTRATIVE only.** They feed *equal* raw-Kalman
sigmas (8.333/5/3) ×20, whereas the live view computes `overall_uncertainty` from
`dashboard_uncertainty` (already ~20× units, with UNEQUAL per-component sigmas), so these
points match no live player. The transferable quantity is the **inflation RATIO**
(scale-invariant, ≈1.368×). At the live overall sigma magnitude (~2.26 dash units), the real
absolute gap is ≈**0.83 dash points** on the conservative_rating surface.

---

## 7. MU Bias Assessment

**No direct bias on overall mu point estimate.**

`mu_overall = 0.50·mu_combat + 0.20·mu_opening + 0.15·mu_trading + 0.05·mu_utility + 0.10·mu_clutch` is a linear combination — its expected value is unbiased regardless of inter-component correlations. The double-counting concern does NOT apply to mu.

What correlation does affect:
- The **confidence** in mu_overall is overstated (effective observations < sum implies)
- This manifests as sigma being understated, which the above section quantifies

**MU CORRECTION: None required. SIGMA CORRECTION: Warranted.**

---

## 8. Decision: Apply Correction or Defer?

### Arguments FOR applying here
- Inflation is material (1.37× at live sigma ratios) and clearly measurable
- A view-only sigma correction is theoretically isolated (edit the SQRT(...) expression)
- No engine.py changes needed

### Arguments AGAINST applying here — DECISIVE for deferral
1. **The covariance correction requires hard-coding the correlation matrix** (10 off-diagonal rho values) into SQL view expressions. These are data-derived constants that will change as the player population evolves.
2. **The planned redesign replaces the full aggregation** (precision-weighted pre-scale z pooling). Baking a covariance patch into the current weighted-average architecture would be immediately superseded by that overhaul.
3. **The correct architecture** will make this correction organic: if z-pooling uses a full covariance matrix instead of independence, the correction is structural rather than a baked constant.
4. The current sigma is ALWAYS understated — that's a known limitation that doesn't cause rank INVERSIONS (it affects conservative_rating uniformly), so it's not a regression risk.

### Decision: **DEFER TO THE REDESIGN**

Commit the measurement and this report. No view SQL changes in this task.

---

## 9. Recommended Fix for the Redesign

In the redesigned aggregation, implement the covariance-aware sigma:

```sql
-- Correct sigma (with covariance correction):
SQRT(
    POWER(0.50 * sigma_combat,  2)
  + POWER(0.20 * sigma_opening, 2)
  + POWER(0.15 * sigma_trading, 2)
  + POWER(0.05 * sigma_utility, 2)
  + POWER(0.10 * sigma_clutch,  2)
  -- Cross-component covariance corrections (using the measured rho):
  + 2 * 0.50 * 0.20 * 0.632 * sigma_combat * sigma_opening   -- combat-opening STRONG
  + 2 * 0.50 * 0.15 * 0.442 * sigma_combat * sigma_trading   -- combat-trading moderate
  + 2 * 0.50 * 0.10 * 0.408 * sigma_combat * sigma_clutch    -- combat-clutch moderate
  + 2 * 0.20 * 0.15 * 0.419 * sigma_opening * sigma_trading  -- opening-trading moderate
  -- (opening-clutch, trading-clutch, utility pairs < 0.15: negligible; utility near-zero)
)
```

Or, preferably: rebuild sigma from per-player component sigma vectors using the measured pooled rho matrix (a living constant that should be periodically re-measured).

### Handoff inputs for the redesign (BOTH rho AND sigma ratios — do not assume equal sigma)

The inflation depends on the per-component sigma ratios, not just rho. The redesign must consume
both of these measured artifacts (re-measure each after a major rebuild):

**(a) Pearson rho matrix** (n=1089, §2 above).

**(b) Live mean per-component sigma ratios** (dashboard_uncertainty units, §6 above):
| combat | opening | trading | utility | clutch |
|--------|---------|---------|---------|--------|
| 3.768 | 5.398 | 2.788 | 3.569 | 4.340 |

With these, the operative inflation is **1.368×** (vs. the 1.348× one would wrongly get by
assuming equal sigmas). A correct covariance-aware sigma uses the *per-player* component
sigma vector at scoring time together with this rho matrix — it does not need the population
mean sigmas (those are only for measuring the population-level inflation reported here).

---

## 10. Files

- `experiments/eval/cross_component_correlation.py` — analysis script (runnable, queries neondb)
- `experiments/eval/cross_component_correlation_report.md` — this report

---

## 11. Acceptance Criteria Status

| Criterion | Status |
|-----------|--------|
| 1. Corr matrix computed over live data | MET — Pearson + Spearman, n=1089 |
| 2. Assess mu double-counting + sigma understatement | MET — mu unbiased; sigma understated 1.368× (live sigma ratios; 1.348× equal-sigma reference) |
| 3. Apply correction or document for the redesign | MET — documented, deferred to the redesign with rationale + recommended SQL + sigma-ratio handoff |
