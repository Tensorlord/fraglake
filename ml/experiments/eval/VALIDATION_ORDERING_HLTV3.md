# Validation Report: Player Ordering vs External Truth (HLTV 3.0 + Retrodictive)

**Config hash:** `550312aa`  |  **As-of date:** 2026-06-03
**Generated:** 2026-06-29  |  **MLflow run:** `not logged`

---

## Verdict

**PASS -- rating ordering tracks external truth (positive Spearman + retrodictive signal)**

---

## 1. Spearman Correlation: non-provisional mu vs as-of HLTV Rating 3.0

Filter: n_maps >= 10 on HLTV side; non-provisional (history_depth >= 3) on rating side.

### Full-history variant
- Cohort size: **1079** players
- HLTV players dropped (n_maps < 10): 910
- Spearman rho: **0.7268**
- p-value: 0.0000e+00
- Direction: positive

### Trailing 90-day window variant (convergent validity cross-check)
- Cohort size: **1059** players
- Spearman rho: **0.7412**
- p-value: 0.0000e+00

**Note (approximation):** The full-history variant uses ALL maps before as_of_date with flat K+D weighting.
HLTV 3.0 published numbers use a recency-weighted trailing window (~3 months). The trailing-90d variant
approximates HLTV's window without recency weighting; expected deviation from published values ~0.05 points.

---

## 2. Conservative-Sort vs Mu-Sort: delta-AUC

Binary label: player in top-50% of as-of HLTV 3.0 cohort (median split).

**Reading this number:** the sort-AUC measures IN-SAMPLE agreement between the rating sort
and the held-out external HLTV 3.0 rating; it is a monotone restatement of the section-1
Spearman (rho=0.73), so a high value (~0.86) is expected and is NOT circularity/leak.
It is NOT comparable to the section-3 held-out next-match AUC (~0.52): that predicts a
RAW future TEAM-WIN outcome (a genuinely harder, out-of-sample task), whereas this compares
two static present-day player rankings of the same cohort. Only the section-3 AUC is the
predictive validity number; this section answers 'does conservative_rating sort better than mu
against the external rating?' (answer: marginally, not significantly).

- Cohort: 1079 players  |  HLTV median: 1.1097
- AUC(mu-sort): **0.8610**
- AUC(conservative_rating-sort): **0.8622**
- delta-AUC (conservative - mu): **+0.0012**
- Bootstrap 95% CI: [-0.0017, +0.0040]
- Bootstrap p: 0.4272 [not significant]
- Circularity flag (AUC >= 0.9): no

---

## 3. Per-Player Retrodictive Next-Match Validity AUC

**Label:** team_win at the player's NEXT match (M+1) -- RAW observed gold fact.
**Predictor:** as-of overall mu (known before M).
**Discipline:** candidate-invariant label (validation doctrine); lockbox pre-filter applied.

- Lockbox window start: 2026-05-15  (fraction: 14.0%)
- CV train rows: 20,964  |  CV test rows: 6,235  |  Purged: 1322
- **Retrodictive AUC (CV 80/20):** 0.5454
- **Retrodictive AUC (lockbox):** 0.5240
- Spearman(asof_mu, next_team_win) CV: r=0.0786  p=0.0000e+00
- Circularity flag (AUC >= 0.9): no

---

## 4. Known Limitations and Caveats

- **SoS gap (known):** The residual-z architecture differences opponent strength out of the rating.
  Tier-2/3 players who dominate weaker opponents over-rank vs tier-1 players.
  This is a KNOWN BIAS (corr opp-rank ~ -0.10); Spearman vs HLTV 3.0 will be suppressed by it.
  Fix = post-residual SoS prior (planned for phase 4 of this validation work).

- **HLTV 3.0 approximation:** The as-of label uses flat K+D weighting over all maps before as_of_date.
  HLTV's published 3.0 rating uses recency weighting and a proprietary trailing window.
  The trailing-90d variant is a closer approximation but still lacks recency decay.

- **Window:** History is pinned to 2026-06-02 (hard-coded in config 550312aa).
  The as_of_date is 2026-06-03, capturing all maps through 2026-06-02.

- **null_rank_fill_sos / sos_mu_prior candidates:** OUT OF SCOPE for this task.
  Those candidates are reachable=False (dep modules absent on this branch).
  The SoS prior evaluation is deferred per the task notes.

---

## 5. Raw Results JSON

```json
{
  "sort_auc": {
    "n_cohort": 1079,
    "hltv_median": 1.1097,
    "auc_mu": 0.861025,
    "auc_conservative": 0.86219,
    "delta_auc_conservative_minus_mu": 0.001165,
    "bootstrap_ci_lo": -0.00171,
    "bootstrap_ci_hi": 0.004014,
    "bootstrap_p": 0.4272,
    "significance_label": "not significant",
    "circularity_flagged": false,
    "circularity_threshold": 0.9
  },
  "retrodictive": {
    "auc_cv": 0.545393,
    "auc_lockbox": 0.523953,
    "spearman_corr_cv": 0.078583,
    "spearman_p_cv": 0.0,
    "n_cv_test": 6235,
    "n_cv_train": 20964,
    "n_lockbox": 4533,
    "lockbox_start": "2026-05-15",
    "lockbox_fraction": 0.14,
    "cutoff_dt": "2026-04-17",
    "n_purged": 1322,
    "circularity_flagged": false,
    "circularity_threshold": 0.9
  }
}
```
