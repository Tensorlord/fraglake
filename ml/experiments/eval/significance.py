"""
experiments/eval/significance.py
==================================
Paired statistical significance helpers for AUC comparisons.

Implements:
  - paired_bootstrap_ci  : resample test-row indices; recompute ΔAUC per resample
  - delong_ci_and_pvalue : DeLong (2001) SE-based CI + p-value on ΔAUC
  - compare_to_baseline  : top-level helper combining both for a clean one-call API
  - persist_baseline_preds / load_baseline_preds : parquet cache keyed by
    (config_hash, fold_scheme) so walk-forward CV can extend with a fold_scheme dimension

Cache layout
------------
  tmp/baseline_preds/<config_hash_short>__<fold_scheme>.parquet
      columns: row_index (int), y_true (int), prob_baseline (float64),
               n_rows (int64, stored as metadata column), y_true_md5 (str)

  Metadata stored in the parquet enables stale-cache detection:
    - n_rows      : row count at persist time
    - y_true_md5  : MD5 hex digest of y_true.tobytes() at persist time

The cache key uses two dimensions intentionally:
  - config_hash_short : 8-char prefix of the baseline config_hash (550312aa)
  - fold_scheme       : "single_8020" for the current single 80/20 fold;
                        walk-forward CV adds "walkfwd_<k>fold" variants

Design constraints (hard-won; do not relax)
---------------------------------------------
- Bootstrap RNG: np.random.default_rng(BOOTSTRAP_SEED) — fixed, cross-process stable.
  Results must be identical whether the function is called once or many times.
- NEVER use Python's built-in hash() for ordering — it is PYTHONHASHSEED-salted.
- DeLong implementation is ~30 lines of pure numpy/scipy; no new packages needed.
  Reference: DeLong et al. (1988) "Comparing the areas under two or more correlated
  receiver operating characteristic curves"; Hand & Till (2001) for the V-statistic.
- alpha = 0.05 throughout; label "SIGNIFICANT" / "not significant" accordingly.

Dependencies: numpy, scipy, pandas, sklearn — nothing new.
"""
from __future__ import annotations

import hashlib
import pathlib
from typing import Optional, Tuple

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.metrics import roc_auc_score

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

BOOTSTRAP_SEED = 20240611  # fixed; never change (results must be reproducible)
N_RESAMPLES = 10_000       # 10k bootstrap samples: tight CIs, ~1-2s on 2k rows
ALPHA = 0.05
FOLD_SCHEME_DEFAULT = "single_8020"

# Cache lives in tmp/baseline_preds/ (gitignored scratch; auto-regenerated)
_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent
CACHE_DIR = _REPO_ROOT / "tmp" / "baseline_preds"


# ---------------------------------------------------------------------------
# DeLong AUC variance (Hanley & McNeil / DeLong et al.)
# ---------------------------------------------------------------------------

def _placement_values(pos_scores: np.ndarray, neg_scores: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """Compute placement values (V10, V01) for DeLong variance estimation.

    For each positive score p_i, V10[i] = P(p_i > neg) = fraction of negatives
    that p_i beats (ties count as 0.5).
    For each negative score n_j, V01[j] = P(pos > n_j) = fraction of positives
    that beat n_j (ties 0.5).

    Returns (V10, V01) — same length as pos_scores and neg_scores respectively.
    """
    n_pos = len(pos_scores)
    n_neg = len(neg_scores)

    # V10[i] = (1/n_neg) * sum_j [ 1(p_i > n_j) + 0.5 * 1(p_i == n_j) ]
    # Vectorise: broadcast (n_pos,) vs (n_neg,)
    diff = pos_scores[:, None] - neg_scores[None, :]  # (n_pos, n_neg)
    V10 = (np.where(diff > 0, 1.0, np.where(diff == 0, 0.5, 0.0))).mean(axis=1)

    # V01[j] = (1/n_pos) * sum_i [ 1(p_i > n_j) + 0.5 * 1(p_i == n_j) ]
    V01 = (np.where(diff > 0, 1.0, np.where(diff == 0, 0.5, 0.0))).mean(axis=0)

    return V10, V01


def delong_auc_variance(y_true: np.ndarray, prob: np.ndarray) -> float:
    """Estimate the variance of AUC(prob) using the DeLong structural component.

    This is the marginal variance of a single AUC estimate, NOT the paired
    variance.  Standalone helper / test utility only — delong_ci_and_pvalue
    uses delong_paired_variance directly (not this function).

    Reference: DeLong et al. (1988), eq. (2).
    """
    pos_mask = y_true == 1
    neg_mask = y_true == 0
    pos_scores = prob[pos_mask]
    neg_scores = prob[neg_mask]
    n_pos, n_neg = len(pos_scores), len(neg_scores)
    if n_pos == 0 or n_neg == 0:
        return float("nan")
    V10, V01 = _placement_values(pos_scores, neg_scores)
    var = (np.var(V10, ddof=1) / n_pos) + (np.var(V01, ddof=1) / n_neg)
    return float(var)


def delong_paired_variance(
    y_true: np.ndarray,
    prob_cand: np.ndarray,
    prob_base: np.ndarray,
) -> float:
    """Estimate Var(AUC_cand - AUC_base) using the DeLong paired covariance.

    For paired AUC estimates on the SAME test set, the variance of the
    difference = Var(AUC_cand) + Var(AUC_base) - 2*Cov(AUC_cand, AUC_base).
    The covariance term uses the cross-placement values.

    Reference: DeLong et al. (1988), eq. (4) — generalisation to 2 classifiers.
    """
    pos_mask = y_true == 1
    neg_mask = y_true == 0
    pos_c = prob_cand[pos_mask]
    neg_c = prob_cand[neg_mask]
    pos_b = prob_base[pos_mask]
    neg_b = prob_base[neg_mask]
    n_pos, n_neg = len(pos_c), len(neg_c)
    if n_pos == 0 or n_neg == 0:
        return float("nan")

    # Placement values for candidate and baseline
    V10_c, V01_c = _placement_values(pos_c, neg_c)
    V10_b, V01_b = _placement_values(pos_b, neg_b)

    # Var(ΔAUC) = Var(AUC_c) + Var(AUC_b) - 2*Cov(AUC_c, AUC_b)
    # Derive all variances and covariances from a single np.cov call per pair
    # (ddof=1 throughout for consistency with the marginal variance estimator).
    # np.cov([X, Y], ddof=1) returns [[Var(X), Cov(X,Y)], [Cov(X,Y), Var(Y)]].
    cov_mat_pos = np.cov(V10_c, V10_b, ddof=1)  # shape (2, 2)
    cov_mat_neg = np.cov(V01_c, V01_b, ddof=1)  # shape (2, 2)
    var_c = (cov_mat_pos[0, 0] / n_pos) + (cov_mat_neg[0, 0] / n_neg)
    var_b = (cov_mat_pos[1, 1] / n_pos) + (cov_mat_neg[1, 1] / n_neg)

    # Cross-covariances (structural component of DeLong eq. 4)
    cov_pos = cov_mat_pos[0, 1] / n_pos
    cov_neg = cov_mat_neg[0, 1] / n_neg
    cov_delta = cov_pos + cov_neg

    var_delta = var_c + var_b - 2 * cov_delta
    # Clip to 0 — numerical precision can give tiny negatives
    return float(max(var_delta, 0.0))


def delong_ci_and_pvalue(
    y_true: np.ndarray,
    prob_cand: np.ndarray,
    prob_base: np.ndarray,
    alpha: float = ALPHA,
) -> dict:
    """DeLong-based CI and p-value for ΔAUC = AUC(cand) - AUC(base).

    Returns dict with keys:
        delta_auc, se_delta, ci_lo, ci_hi, z_stat, p_value, significant
    """
    # Compute each AUC once and reuse (avoids redundant roc_auc_score calls).
    auc_cand = float(roc_auc_score(y_true, prob_cand))
    auc_base = float(roc_auc_score(y_true, prob_base))
    delta = auc_cand - auc_base

    var_delta = delong_paired_variance(y_true, prob_cand, prob_base)
    se = float(np.sqrt(var_delta)) if not np.isnan(var_delta) and var_delta > 0 else float("nan")

    z_crit = stats.norm.ppf(1 - alpha / 2)

    if np.isnan(se) or se == 0:
        ci_lo = ci_hi = delta
        z_stat = float("nan")
        if delta == 0:
            # Identical classifiers: no difference, p=1.0, not significant.
            p_value = 1.0
        else:
            # Perfect separation (var==0, delta!=0): deterministic result.
            # Treat as p=0.0 (significant in the direction of delta).
            # CI collapsed to [delta, delta] — no sampling uncertainty.
            p_value = 0.0
    else:
        ci_lo = delta - z_crit * se
        ci_hi = delta + z_crit * se
        z_stat = delta / se
        p_value = float(2 * stats.norm.sf(abs(z_stat)))

    return {
        "method": "DeLong",
        "auc_cand": round(auc_cand, 6),
        "auc_base": round(auc_base, 6),
        "delta_auc": round(delta, 6),
        "se_delta": round(se, 6) if not np.isnan(se) else float("nan"),
        "ci_lo": round(ci_lo, 6),
        "ci_hi": round(ci_hi, 6),
        "z_stat": round(z_stat, 4) if not np.isnan(z_stat) else float("nan"),
        "p_value": round(p_value, 6) if not np.isnan(p_value) else float("nan"),
        "significant": bool(p_value < alpha) if not np.isnan(p_value) else False,
    }


# ---------------------------------------------------------------------------
# Paired bootstrap CI
# ---------------------------------------------------------------------------

def paired_bootstrap_ci(
    y_true: np.ndarray,
    prob_cand: np.ndarray,
    prob_base: np.ndarray,
    n_resamples: int = N_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    alpha: float = ALPHA,
) -> dict:
    """Paired bootstrap 95% CI and p-value for ΔAUC = AUC(cand) - AUC(base).

    Algorithm:
      - Resample test-ROW indices with replacement (paired: same rows for both).
      - For each resample, compute ΔAUC = AUC(cand_probs[idx]) - AUC(base_probs[idx]).
      - 95% CI = (2.5th, 97.5th) percentile of the ΔAUC distribution.
        NOTE: this inverts the CI rather than resampling under H0 -- a deliberate,
        conventional choice (bootstrap percentile p-value).
      - p-value = two-sided mid-p bootstrap percentile p-value:
            frac_below = mean(delta_boot < 0) + 0.5 * mean(delta_boot == 0)
            frac_above = mean(delta_boot > 0) + 0.5 * mean(delta_boot == 0)
            p = 2 * min(frac_below, frac_above), capped at 1.0
        The zero mass is split equally (mid-p) to avoid double-counting.

    Parameters
    ----------
    y_true : (n,) int array — 0/1 labels
    prob_cand : (n,) float array — candidate predicted probabilities
    prob_base : (n,) float array — baseline predicted probabilities
    n_resamples : int — number of bootstrap resamples (default 10_000)
    seed : int — fixed RNG seed for reproducibility (MUST NOT change)
    alpha : float — significance level (default 0.05)

    Returns
    -------
    dict with keys:
        delta_auc, ci_lo, ci_hi, p_value, significant, n_resamples, seed
    """
    rng = np.random.default_rng(seed)
    n = len(y_true)
    auc_cand = float(roc_auc_score(y_true, prob_cand))
    auc_base = float(roc_auc_score(y_true, prob_base))
    delta_obs = auc_cand - auc_base

    delta_boot = np.empty(n_resamples)
    for i in range(n_resamples):
        idx = rng.integers(0, n, size=n)
        yt = y_true[idx]
        # Skip any resample that is single-class (very rare at n~1916, ~50% base rate).
        # Fallback: delta_boot[i] = delta_obs (conservative — inflates zero mass).
        # NOTE: this fallback is negligible at production n (~1916, ~50% base rate)
        # but would bias CIs at very small n (e.g. n<20) by anchoring resamples
        # at the observed delta.  Not suitable for very-small-n experiments.
        if yt.sum() == 0 or yt.sum() == n:
            delta_boot[i] = delta_obs  # conservative: same as observed
            continue
        try:
            a_c = roc_auc_score(yt, prob_cand[idx])
            a_b = roc_auc_score(yt, prob_base[idx])
            delta_boot[i] = a_c - a_b
        except ValueError:
            delta_boot[i] = delta_obs

    ci_lo = float(np.percentile(delta_boot, 100 * alpha / 2))
    ci_hi = float(np.percentile(delta_boot, 100 * (1 - alpha / 2)))

    # p-value: mid-p style two-sided bootstrap p-value.
    # Standard "<= 0" / ">= 0" double-counts exact-zero resamples (conservative).
    # Mid-p fix: split the zero mass equally between frac_below and frac_above.
    #   frac_below = (delta_boot < 0).mean() + 0.5 * (delta_boot == 0).mean()
    #   frac_above = (delta_boot > 0).mean() + 0.5 * (delta_boot == 0).mean()
    # This is still conservative-leaning (zero mass is not discarded) but avoids
    # the artificial +1 in p from double-counted zeros.
    # For the self-vs-self control (all zeros): frac_below = frac_above = 0.5,
    # so p = 2 * 0.5 = 1.0 — unchanged behaviour vs the strict-inequality form.
    zero_mass = float((delta_boot == 0).mean())
    frac_below = float((delta_boot < 0).mean()) + 0.5 * zero_mass
    frac_above = float((delta_boot > 0).mean()) + 0.5 * zero_mass
    p_value = float(2 * min(frac_below, frac_above))
    p_value = min(p_value, 1.0)  # cap at 1

    return {
        "method": "paired_bootstrap",
        "auc_cand": round(auc_cand, 6),
        "auc_base": round(auc_base, 6),
        "delta_auc": round(delta_obs, 6),
        "ci_lo": round(ci_lo, 6),
        "ci_hi": round(ci_hi, 6),
        "p_value": round(p_value, 6),
        "significant": bool(p_value < alpha),
        "n_resamples": n_resamples,
        "seed": seed,
    }


# ---------------------------------------------------------------------------
# Top-level compare_to_baseline
# ---------------------------------------------------------------------------

def compare_to_baseline(
    candidate_probs: np.ndarray,
    baseline_probs: np.ndarray,
    y_true: np.ndarray,
    alpha: float = ALPHA,
    n_resamples: int = N_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
) -> dict:
    """Compute ΔAUC + 95% CI via paired bootstrap + DeLong cross-check.

    Parameters
    ----------
    candidate_probs : (n,) float — candidate predicted probabilities on test rows
    baseline_probs  : (n,) float — baseline predicted probabilities on SAME test rows
    y_true          : (n,) int   — true labels (0/1) for the same test rows
    alpha           : float — significance level (default 0.05)
    n_resamples     : int — bootstrap resamples (default 10_000)
    seed            : int — bootstrap RNG seed (default BOOTSTRAP_SEED)

    Returns
    -------
    dict with keys:
        bootstrap : dict  — result from paired_bootstrap_ci
        delong    : dict  — result from delong_ci_and_pvalue
        summary   : dict  — headline delta_auc, CI (bootstrap), p (bootstrap),
                            delong_p, significant, significance_label
    """
    boot = paired_bootstrap_ci(
        y_true, candidate_probs, baseline_probs,
        n_resamples=n_resamples, seed=seed, alpha=alpha,
    )
    dl = delong_ci_and_pvalue(y_true, candidate_probs, baseline_probs, alpha=alpha)

    # Headline: bootstrap is primary; DeLong is cross-check only.
    # summary["significant"] is determined solely by the bootstrap p-value;
    # DeLong is advisory (reported for transparency, not for the decision).
    sig_label = "SIGNIFICANT" if boot["significant"] else "not significant"

    # methods_agree: True when bootstrap and DeLong reach the same significance
    # verdict at alpha.  DeLong p=0.0 (perfect separation) is treated as significant.
    dl_sig = bool(dl["significant"]) if not (
        isinstance(dl["p_value"], float) and np.isnan(dl["p_value"])
    ) else False
    methods_agree = bool(boot["significant"] == dl_sig)

    summary = {
        "delta_auc": boot["delta_auc"],
        "ci_lo": boot["ci_lo"],
        "ci_hi": boot["ci_hi"],
        "p_value": boot["p_value"],
        "delong_p": dl["p_value"],
        "significant": boot["significant"],
        "significance_label": sig_label,
        "alpha": alpha,
        "methods_agree": methods_agree,
    }

    return {
        "bootstrap": boot,
        "delong": dl,
        "summary": summary,
    }


# ---------------------------------------------------------------------------
# Baseline prediction cache
# ---------------------------------------------------------------------------

def _cache_path(config_hash: str, fold_scheme: str = FOLD_SCHEME_DEFAULT) -> pathlib.Path:
    """Return the parquet cache path for a given (config_hash, fold_scheme) key.

    Cache key is the first 8 chars of config_hash + fold_scheme, joined by '__'.
    The directory is tmp/baseline_preds/ (gitignored, auto-created).

    Walk-forward CV extends fold_scheme with e.g. "walkfwd_5fold" — the key is additive,
    not a rewrite (separate files per fold_scheme).
    """
    short = config_hash[:8]
    fname = f"{short}__{fold_scheme}.parquet"
    return CACHE_DIR / fname


def _y_true_fingerprint(y_true: np.ndarray) -> str:
    """Return a deterministic MD5 hex digest of y_true for stale-cache detection.

    Uses y_true.tobytes() after casting to int8 so the fingerprint is
    byte-layout stable and PYTHONHASHSEED-independent.
    """
    return hashlib.md5(y_true.astype(np.int8).tobytes()).hexdigest()


def persist_baseline_preds(
    config_hash: str,
    y_true: np.ndarray,
    prob_baseline: np.ndarray,
    fold_scheme: str = FOLD_SCHEME_DEFAULT,
    overwrite: bool = False,
) -> pathlib.Path:
    """Persist baseline predictions to tmp/baseline_preds/<hash>__<fold_scheme>.parquet.

    NEVER overwrites by default — pass overwrite=True only for explicit regen.
    Use load_baseline_preds() to retrieve; auto-regenerates if absent.

    Columns:
        row_index     (int64, 0-based)
        y_true        (int8)
        prob_baseline (float64)
        n_rows        (int64)  — stored per-row for parquet compatibility; value
                                  is identical on every row (len(y_true))
        y_true_md5    (str)    — MD5 of y_true.tobytes(); for stale-cache detection

    When overwrite=False and the file already exists, a stale-cache warning is
    printed if the fresh y_true fingerprint differs from the cached one (data
    changed since last persist).  The file is NOT replaced — delete it manually
    or pass overwrite=True to force regeneration.

    Returns the cache file path.
    """
    path = _cache_path(config_hash, fold_scheme)
    fresh_fp = _y_true_fingerprint(y_true)
    if path.exists() and not overwrite:
        # Check for stale cache: fingerprint mismatch means data changed.
        try:
            df_check = pd.read_parquet(path, columns=["y_true_md5"], engine="pyarrow")
            cached_fp = df_check["y_true_md5"].iloc[0]
            if cached_fp != fresh_fp:
                print(
                    f"\n  [Significance] WARNING: stale baseline cache for "
                    f"{path.name} — y_true fingerprint changed "
                    f"(cached={cached_fp[:8]}..., fresh={fresh_fp[:8]}...). "
                    f"Data changed since last persist. Delete the file or pass "
                    f"overwrite=True to regenerate."
                )
        except (KeyError, IndexError):
            pass  # old cache without metadata column — silently skip fingerprint check
        return path  # already persisted — do nothing

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    n = len(y_true)
    df = pd.DataFrame({
        "row_index": np.arange(n, dtype=np.int64),
        "y_true": y_true.astype(np.int8),
        "prob_baseline": prob_baseline.astype(np.float64),
        "n_rows": np.full(n, n, dtype=np.int64),
        "y_true_md5": fresh_fp,
    })
    df.to_parquet(path, index=False, engine="pyarrow")
    return path


def load_baseline_preds(
    config_hash: str,
    fold_scheme: str = FOLD_SCHEME_DEFAULT,
) -> Optional[tuple]:
    """Load persisted baseline predictions.

    Returns (y_true, prob_baseline) as numpy arrays, or None if cache absent.
    Call persist_baseline_preds() first, or use ensure_baseline_preds() to do
    both in one call.
    """
    path = _cache_path(config_hash, fold_scheme)
    if not path.exists():
        return None
    df = pd.read_parquet(path, engine="pyarrow")
    return df["y_true"].to_numpy(dtype=np.int8), df["prob_baseline"].to_numpy(dtype=np.float64)


def check_y_true_alignment(
    y_base: np.ndarray,
    y_test: np.ndarray,
) -> bool:
    """Check that the cached baseline y_true is byte-identical to the candidate's y_true.

    Returns True if aligned (safe to compare), False on mismatch.
    A mismatch means the test rows have changed since the baseline was cached
    (e.g. data was reloaded with different ordering or different rows).

    This is the M1 hard gate: mismatched y_true makes the paired comparison
    meaningless even if lengths match.
    """
    return bool(np.array_equal(y_base, y_test))


def ensure_baseline_preds(
    config_hash: str,
    y_true: Optional[np.ndarray] = None,
    prob_baseline: Optional[np.ndarray] = None,
    fold_scheme: str = FOLD_SCHEME_DEFAULT,
) -> tuple:
    """Load cached baseline predictions; persist them first if absent.

    If the cache is absent, y_true and prob_baseline MUST be provided.
    If the cache is present, returns the cached values (ignores y_true/prob_baseline
    so the baseline is always the SAME test rows across all candidates).

    Returns (y_true, prob_baseline) — both as numpy arrays.
    """
    cached = load_baseline_preds(config_hash, fold_scheme)
    if cached is not None:
        return cached

    if y_true is None or prob_baseline is None:
        raise RuntimeError(
            f"Baseline predictions cache not found at "
            f"{_cache_path(config_hash, fold_scheme)} and no y_true/prob_baseline "
            f"provided to generate it. Run the baseline backtest first."
        )
    persist_baseline_preds(config_hash, y_true, prob_baseline, fold_scheme)
    return y_true.astype(np.int8), prob_baseline.astype(np.float64)


# ---------------------------------------------------------------------------
# Baseline inference helper
# ---------------------------------------------------------------------------

def _infer_is_baseline(
    persist_as_baseline: "bool | None",
    injected_overall_is_none: bool,
    label_was_none: bool,
) -> bool:
    """Infer whether the current evaluate_backtest call should persist its
    predictions as the baseline cache.

    This is a pure function with no side effects — factored out so it can be
    unit-tested without a database connection.

    Truth table (persist_as_baseline=None path):
      injected_overall_is_none=True,  label_was_none=True  -> True  (bare call)
      injected_overall_is_none=True,  label_was_none=False -> False (labeled baseline)
      injected_overall_is_none=False, label_was_none=True  -> False (injected run)
      injected_overall_is_none=False, label_was_none=False -> False (labeled injection)

    Parameters
    ----------
    persist_as_baseline : bool | None
        Explicit override.  True/False short-circuit the inference; None uses
        the conservative heuristic (bare call only).
    injected_overall_is_none : bool
        True if the caller did NOT supply an injected_overall DataFrame.
    label_was_none : bool
        True if candidate_label was None at the call site BEFORE the default
        label was assigned.  Must be captured before the default assignment.

    Returns
    -------
    bool — True if this run should write the baseline cache.
    """
    if persist_as_baseline is True:
        return True
    if persist_as_baseline is False:
        return False
    # None: infer conservatively — baseline only when bare call
    return injected_overall_is_none and label_was_none


# ---------------------------------------------------------------------------
# Pretty printing
# ---------------------------------------------------------------------------

def format_comparison(result: dict, candidate_label: str = "") -> str:
    """Format compare_to_baseline result as a human-readable string."""
    s = result["summary"]
    b = result["bootstrap"]
    d = result["delong"]
    label = f" [{candidate_label}]" if candidate_label else ""

    lines = [
        f"  Paired comparison{label}:",
        f"    delta-AUC     = {s['delta_auc']:+.4f}",
        f"    Bootstrap 95% CI: [{s['ci_lo']:+.4f}, {s['ci_hi']:+.4f}]",
        f"    Bootstrap p   = {s['p_value']:.4f}  ({b['n_resamples']:,} resamples, seed={b['seed']})",
        f"    DeLong 95% CI : [{d['ci_lo']:+.4f}, {d['ci_hi']:+.4f}]",
        f"    DeLong p      = {d['p_value']:.4f}",
        f"    *** {s['significance_label']} (alpha={s['alpha']}) ***",
    ]
    if not s.get("methods_agree", True):
        lines.append(
            f"    NOTE: bootstrap and DeLong disagree on significance verdict "
            f"(bootstrap={s['significant']}, DeLong p={d['p_value']:.4f}); "
            f"bootstrap is primary."
        )
    return "\n".join(lines)
