# Lock-Box Pre-Registration

> **FILL THIS IN BEFORE opening the lock-box.**
> Once evaluate_lockbox() is called, the write-once guard fires on any
> subsequent call for the same (candidate, lock-box window) key.
> Pre-registration records the decision rule in advance, proving the
> candidate was chosen by CV (A2) -- not by peeking at the lock-box.
>
> Used by the graduation task (graduation-gating evidence source):
> This document is the companion artifact that demonstrates the
> lock-box confirmation was not used for tuning.

---

## Candidate Information

- **candidate_config_hash**: <!-- full 64-char hash; first 8 chars = short form -->
- **candidate_label**: <!-- human-readable name, e.g. "null_rank_fill_sos_coef2" -->
- **how candidate was chosen**: <!-- e.g. "best mean CV AUC across 5 walk-forward folds (walkfwd_k5_p0d)" -->

## Pre-Registration Date

- **date**: <!-- ISO date: YYYY-MM-DD -->
- **registered by**: <!-- name / agent ID -->

## Lock-Box Window

- **lockbox_start**: <!-- e.g. 2026-05-15 (computed by compute_lockbox_window) -->
- **data_max**: <!-- e.g. 2026-06-02 -->
- **lockbox_days**: <!-- default 39 -->
- **approx_maps**: <!-- e.g. ~1,480 -->

## Hypothesis

<!-- State what you expect to observe on the lock-box.
     Example: "The null-rank-fill candidate should show delta-AUC > 0 vs baseline,
     consistent with the walk-forward CV mean delta-AUC of +0.040." -->

## Primary Metric

- **metric**: <!-- e.g. "AUC on lock-box maps" -->
- **comparison**: <!-- e.g. "paired delta-AUC vs baseline (config_hash 550312aa...)" -->
- **method**: <!-- e.g. "paired bootstrap + DeLong cross-check (CI)" -->

## Decision Threshold

<!-- The pre-specified rule for graduation.  Examples:
     - "Passes if delta-AUC > 0 AND bootstrap p < 0.05 (alpha=0.05)"
     - "Passes if delta-AUC > 0.020 (half of the CV mean) AND p < 0.10"
     Choose ONE threshold here; do NOT adjust after seeing the result. -->

- **threshold**: <!-- e.g. "delta-AUC > 0 AND p < 0.05" -->
- **rationale**: <!-- e.g. "same alpha used throughout; ~1,480 maps gives ~2-3x tighter paired CI than marginal" -->

## Notes / CV Evidence

<!-- Paste the CV summary that motivated the candidate selection.
     Example:
       fold_scheme: walkfwd_k5_p0d
       AUC mean: 0.5762 +/- 0.0081  (5 folds)
       Pooled delta-AUC vs baseline: mean=+0.0401 SD=0.0032
     -->

---

## Governance Rule (DO NOT EDIT)

> **CV (A2) selects the candidate; the lock-box CONFIRMS; the lock-box is NOT
> used for tuning.**
>
> The lock-box is opened exactly once per candidate (enforced by the write-once
> guard in evaluate_lockbox()).  Any attempt to re-open the lock-box for the
> same candidate+window combination is flagged as a protocol violation.
>
> After evaluate_lockbox() returns, paste the result below in the
> "Lock-Box Result" section and sign off.

---

## Lock-Box Result (fill in AFTER running evaluate_lockbox)

- **candidate_auc**: <!-- e.g. 0.6103 -->
- **delta_auc**: <!-- e.g. +0.0412 -->
- **95% CI**: <!-- e.g. [+0.0201, +0.0624] -->
- **p_value**: <!-- e.g. 0.0003 -->
- **significance_label**: <!-- SIGNIFICANT / not significant -->
- **record_path**: <!-- e.g. tmp/lockbox_records/550312aa__lb2026-05-15_to_2026-06-02.json -->
- **timestamp**: <!-- ISO-8601 from the record -->

## Graduation Decision

- [ ] PASS -- delta-AUC > 0 AND p < threshold; recommend promoting candidate
- [ ] FAIL -- does not meet threshold; do NOT promote; investigate CV/lockbox gap

<!-- Sign and date here -->
**Decision signed**: <!-- name / agent ID --> on <!-- YYYY-MM-DD -->
