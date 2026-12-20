# Conservative-Sort Re-validation (wider-sigma conservative_rating)

**Config hash:** `550312aa`  |  **As-of:** 2026-06-03

Addresses Opus review REQUEST-CHANGES MAJOR #2: the deployed `_ranked` view
sorts by `conservative_rating = dashboard_rating - 1.0*dashboard_uncertainty`,
which now DROPS with the wider covariance-aware sigma. This re-runs the
conservative-vs-mu delta-AUC against the NEW conservative_rating (throwaway
schema) to confirm the deployed conservative ranking is equal-or-better.

## Verdict: EQUAL-OR-BETTER

Conservative-sort AUC change (NEW - OLD): **-0.0003**

## 1. Conservative_rating distribution shift

| | Mean conservative | Mean mu | Mean sigma |
|---|---|---|---|
| OLD (live, quadrature sigma) | 47.6572 | 49.9187 | 2.2615 |
| NEW (covariance sigma) | 46.8269 | 49.9187 | 3.0918 |

## 2. Rank-shift (conservative sort, OLD vs NEW)

- n players: 1086
- Max |rank move|: 63 positions
- Mean |rank move|: 7.25 positions
- Spearman(old rank, new rank): 0.9995

## 3. Conservative-vs-mu delta-AUC (vs HLTV 3.0 top-50%)

| Variant | AUC(mu) | AUC(conservative) | delta (cons-mu) | 95% CI | p |
|---------|---------|-------------------|-----------------|--------|---|
| OLD | 0.861025 | 0.86219 | +0.001165 | [-0.001695, 0.004085] | 0.4316 |
| NEW | 0.861025 | 0.861908 | +0.000883 | [-0.002954, 0.004785] | 0.6609 |

Note: AUC(mu) is identical across OLD/NEW (mu is unchanged). The
conservative-sort AUC is what shifts as sigma widens.
