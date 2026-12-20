"""
experiments/eval/backtest/cv.py
================================
Walk-forward fold construction and cross-validated map-outcome evaluation.

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from experiments.eval.backtest.constants import CONFIG_HASH, FEATURE_SET_SINGLE
from experiments.eval.backtest.models import evaluate_map_outcome

def make_walkforward_folds(
    df: pd.DataFrame,
    n_folds: int = 5,
    purge_days: float = 0,
    lockbox_start: "pd.Timestamp | None" = None,
):
    """Generate expanding-window walk-forward CV folds with optional purge/embargo.

    Lock-box exclusion
    --------------------------------
    When ``lockbox_start`` is provided (a UTC-aware Timestamp), all rows with
    match_datetime >= lockbox_start are EXCLUDED from ``df`` before folds are
    built.  This is a strict pre-filter: no lock-box row ever appears in any
    train or test partition.

    The default is None (no exclusion) so all existing callers that do not pass
    the parameter receive the identical behaviour they always had (backward-
    compatible no-op).  The lock-box exclusion should be combined with a purge
    gap (3 days by default via compute_lockbox_window) so the CV tail does not
    bleed into the lock-box neighbourhood.

    Overlap invariant (asserted per AC1):
        max(dt in any fold train or test) < lockbox_start

    Algorithm
    ---------
    1. If lockbox_start is set, filter df to rows with match_datetime < lockbox_start.
    2. Extract sorted unique match_datetimes from the (filtered) ``df``.
    3. Divide them into ``n_folds + 1`` quantile-equal segments.  The first segment
       is the mandatory cold-start warm-up that is always in train but never in test.
       Each subsequent segment i (1..n_folds) is the test window for fold i; the
       train window is everything strictly before that segment's start (minus the
       purge gap).
    4. Purge gap: rows with match_datetime in
       (test_start - purge_gap, test_start)  [exclusive endpoints]
       are dropped from train to prevent as-of leakage at the boundary.

    Boundary semantics (consistent with make_temporal_split)
    -------------------------------------------------------
    - train:  match_datetime < purge_cutoff          (strict <)
    - purge:  purge_cutoff <= match_datetime < test_start  (dropped from train)
    - test:   match_datetime >= test_start           (>=)

    where purge_cutoff = test_start - timedelta(days=purge_days).
    When purge_days=0: purge_cutoff == test_start, so purge zone is empty and
    train = all rows with match_datetime < test_start (same as make_temporal_split).

    Leakage assertion (hard, per fold)
    ------------------------------------
    For each fold, asserts::

        train_max < purge_cutoff

    (equivalent to max(train)+purge < min(test) since purge_cutoff = test_start - purge_days)

    This is equivalent to asserting that no train row falls within the purge window.
    If purge_days=0, this reduces to the standard train_max < test_min assertion.

    Determinism
    -----------
    Fold boundaries are derived solely from sorted unique match_datetimes; no
    random state is used.  Repeated calls with the same ``df`` and parameters
    produce identical fold splits.

    Degenerate fold handling
    -------------------------
    Folds where the test split has only one class in y (detected by the caller
    when evaluating ``evaluate_map_outcome``) must be skipped by the caller.
    This function does NOT skip folds -- it yields all K folds unconditionally
    so callers can count skipped folds in the scheme summary (AC3).

    Parameters
    ----------
    df : pd.DataFrame
        Must have a ``match_datetime`` column (UTC-aware datetime).
    n_folds : int
        Number of folds to generate.  Default 5 (minimum recommended 4).
    purge_days : float
        Number of days to purge from the trailing edge of each training window.
        Default 0 (no purge -- boundary is still asserted clean).
    lockbox_start : pd.Timestamp | None
        When provided, all rows with match_datetime >= lockbox_start are EXCLUDED
        before folds are built (lock-box pre-filter).
        Default None -- no exclusion (backward-compatible with all existing callers).

    Yields
    ------
    dict with keys:
        fold_idx      : int (0-based)
        train_df      : pd.DataFrame -- training rows
        test_df       : pd.DataFrame -- test rows
        test_start    : pd.Timestamp -- first test match_datetime
        purge_cutoff  : pd.Timestamp -- rows with dt >= purge_cutoff dropped from train
        n_train       : int -- number of training rows
        n_test        : int -- number of test rows
        n_train_dts   : int -- number of unique match_datetimes in train
        n_test_dts    : int -- number of unique match_datetimes in test
    """
    import warnings as _w
    from datetime import timedelta

    if n_folds < 1:
        raise ValueError(f"n_folds must be >= 1, got {n_folds}")

    # -- Lock-box pre-filter ------------------------------------
    # When lockbox_start is set, exclude all rows at or after the lock-box
    # boundary before building folds.  This is a strict no-leakage pre-filter:
    # no lock-box row can appear in any train or test partition.
    # Default (lockbox_start=None) is a no-op -- identical to the earlier behaviour.
    if lockbox_start is not None:
        df = df[df["match_datetime"] < lockbox_start].copy()

    unique_dts = (
        df["match_datetime"]
        .drop_duplicates()
        .sort_values()
        .reset_index(drop=True)
    )
    n_unique = len(unique_dts)

    # We need at least n_folds+1 unique datetimes: 1 warm-up segment + n_folds test segments.
    min_dts = n_folds + 1
    if n_unique < min_dts:
        raise ValueError(
            f"make_walkforward_folds: need at least {min_dts} unique match_datetimes "
            f"for {n_folds} folds, got {n_unique}."
        )

    # Divide n_unique datetimes into (n_folds + 1) roughly-equal segments.
    # segment_boundaries[i] = index of the first datetime in segment i.
    # Segment 0 = mandatory warm-up (always in train, never test).
    # Segment i (1..n_folds) = test window for fold i-1.
    segment_size = n_unique / (n_folds + 1)
    segment_starts = [
        int(round(i * segment_size)) for i in range(n_folds + 1)
    ]
    # sentinel: one past the end
    segment_starts.append(n_unique)

    purge_gap = timedelta(days=purge_days)

    for fold_idx in range(n_folds):
        # Fold fold_idx: test = segment (fold_idx + 1)
        seg_test_start_pos = segment_starts[fold_idx + 1]
        seg_test_end_pos   = segment_starts[fold_idx + 2]  # exclusive

        test_start_dt = unique_dts.iloc[seg_test_start_pos]
        # test includes everything from test_start_dt onward IN THIS SEGMENT only
        # (not future segments -- they are not yet in the expanding window).
        # The test window is exactly the datetimes in segment (fold_idx+1).
        test_end_dt = unique_dts.iloc[seg_test_end_pos - 1]  # last dt in segment

        purge_cutoff_dt = test_start_dt - purge_gap

        # Train: all rows with match_datetime strictly before purge_cutoff
        # (when purge_days=0, purge_cutoff == test_start, so train < test_start)
        train_mask = df["match_datetime"] < purge_cutoff_dt
        # Test: rows in [test_start_dt, test_end_dt] -- i.e., this segment only
        test_mask = (df["match_datetime"] >= test_start_dt) & (df["match_datetime"] <= test_end_dt)

        train_df = df[train_mask].copy()
        test_df  = df[test_mask].copy()

        # Hard leakage assertion (per fold)
        if len(train_df) == 0:
            # Cold-start fold with no training data -- warn but don't assert
            _w.warn(
                f"make_walkforward_folds fold {fold_idx}: train is EMPTY. "
                f"This fold will produce a degenerate result and should be skipped.",
                stacklevel=2,
            )
        elif len(test_df) == 0:
            _w.warn(
                f"make_walkforward_folds fold {fold_idx}: test is EMPTY.",
                stacklevel=2,
            )
        else:
            train_max_dt = train_df["match_datetime"].max()
            # Defensive invariant: train mask (dt < purge_cutoff) guarantees this
            # by construction, so no natural test can fire it.  Kept as an assertion
            # to catch any future refactor that breaks the filter logic.
            assert train_max_dt < purge_cutoff_dt, (
                f"LEAKAGE fold {fold_idx}: train_max={train_max_dt} >= "
                f"purge_cutoff={purge_cutoff_dt} (purge_days={purge_days})"
            )

        yield {
            "fold_idx":    fold_idx,
            "train_df":    train_df,
            "test_df":     test_df,
            "test_start":  test_start_dt,
            "test_end":    test_end_dt,
            "purge_cutoff": purge_cutoff_dt,
            "n_train":     len(train_df),
            "n_test":      len(test_df),
            "n_train_dts": int(train_df["match_datetime"].nunique()) if len(train_df) > 0 else 0,
            "n_test_dts":  int(test_df["match_datetime"].nunique())  if len(test_df) > 0 else 0,
        }


def _walkforward_fold_scheme(n_folds: int, purge_days: float) -> str:
    """Return the canonical fold-scheme string for a walk-forward CV configuration.

    Format: ``walkfwd_k{K}_p{purge_days}d``
    Examples:
        n_folds=5, purge_days=0  -> "walkfwd_k5_p0d"
        n_folds=5, purge_days=2  -> "walkfwd_k5_p2d"
        n_folds=4, purge_days=0  -> "walkfwd_k4_p0d"

    The K and purge_days are both baked into the scheme string so that
    different (K, purge) configurations can never collide or cross-contaminate
    (each has a distinct cache file).

    The per-fold baseline preds are cached under:
        tmp/baseline_preds/<hash8>__<scheme>_f<fold_idx>.parquet

    The overall CV summary (not a baseline pred file) is reported at runtime only.
    """
    if purge_days < 0:
        raise ValueError(
            f"purge_days must be non-negative, got {purge_days}"
        )
    # Use :g formatting: strips trailing zeros, renders integers without decimal,
    # and preserves full precision for sub-0.1 values (avoids collision of e.g.
    # purge_days=0.04 and purge_days=0.05 both rendering as "0.0" under :.1f).
    p_str = f"{purge_days:g}"
    return f"walkfwd_k{n_folds}_p{p_str}d"


def _per_fold_scheme(base_scheme: str, fold_idx: int) -> str:
    """Return the per-fold variant of a walk-forward scheme string.

    Example: "walkfwd_k5_p0d" + fold 2 -> "walkfwd_k5_p0d_f2"

    This is the key used to cache per-fold baseline predictions in
    tmp/baseline_preds/.  Each fold has its own file so that (K, purge,
    fold_idx) triples never collide.
    """
    return f"{base_scheme}_f{fold_idx}"


def evaluate_walkforward_cv(
    map_features: pd.DataFrame,
    n_folds: int = 5,
    purge_days: float = 0,
    run_significance: bool = True,
    persist_as_baseline: bool = False,
    verbose: bool = True,
    feature_set: str = FEATURE_SET_SINGLE,
) -> dict:
    """Run walk-forward CV on map_features, aggregate AUC mean +/- SD.

    This function replaces the single-fold evaluate_map_outcome + make_temporal_split
    call in evaluate_backtest when n_folds is set.  It:

    1. Calls make_walkforward_folds to produce K expanding-window folds.
    2. For each fold, calls evaluate_map_outcome on (train_df, test_df).
    3. Skips degenerate folds (single-class y_test) with a loud logged warning.
    4. Aggregates per-fold AUCs into mean +/- SD (SD = conservative headline,
       per review A2).
    5. If run_significance: per-fold paired CI (bootstrap + DeLong) is computed and
       pooled. Pooling method: per-fold delta-AUC values are reported individually;
       the pooled HEADLINE is the across-fold mean delta-AUC +/- across-fold SD (the
       conservative, honest number the review asks for -- preserves fold heterogeneity).
       A secondary test-size-weighted MEAN of the per-fold point delta-AUCs is
       reported (delta_auc_weighted_mean); no pooled CI is computed.

    Pooling design rationale (documented per spec)
    -----------------------------------------------
    The review (A2) asks for mean +/- SD across folds.  Two pooling options:

    Option A (chosen as HEADLINE): across-fold mean delta-AUC + across-fold SD.
      - Pro: directly measures stability of the experiment effect across folds.
            Fold heterogeneity is VISIBLE (high SD = unstable result).
      - Con: less powerful for detecting a consistent small effect.

    Option B (secondary): test-size-weighted MEAN of per-fold point delta-AUC estimates.
      No CI is computed -- this is a weighted point estimate only (the honest headline
      is Option A: across-fold mean +/- SD). The field is named delta_auc_weighted_mean.
      - Pro: summarizes a single pooled effect size across folds.
      - Con: can mask fold-to-fold heterogeneity if effect reverses sign in some folds;
             provides no uncertainty estimate.

    We report BOTH but headline with Option A.  This satisfies the spec's
    "do not let pooling hide fold heterogeneity" requirement.

    Parameters
    ----------
    map_features : pd.DataFrame
        Map-level features with columns (match_datetime, win_label) and the
        feature columns required by ``feature_set``.
    n_folds : int
        Number of CV folds.  Default 5.
    purge_days : float
        Purge gap in days between train and test windows.  Default 0.
    run_significance : bool
        If True, compute paired CI per fold.  Requires baseline cache (per-fold).
    persist_as_baseline : bool
        Controls baseline-cache writes for each fold.  Must be explicitly True
        or False when calling this function directly.  ValueError is raised if
        None is passed -- evaluate_backtest resolves None via _infer_is_baseline
        before calling this function.  True = this run writes per-fold baseline
        cache; False = candidate run (reads cache, computes paired CI).
    verbose : bool
        Print fold-by-fold progress.
    feature_set : str
        Which feature set to pass to evaluate_map_outcome.
        ``"single"`` (default): control arm, plain mean-mu diff only (AC5).
        ``"multi"``: A5 precision-weighted + Elo/BT multi-feature set (AC3).
        Forwarded verbatim to each per-fold evaluate_map_outcome call.

    Returns
    -------
    dict with keys:
        fold_scheme         : str -- e.g. "walkfwd_k5_p0d"
        n_folds_requested   : int
        n_folds_evaluated   : int -- folds with valid (non-degenerate) results
        n_folds_skipped     : int -- degenerate (single-class) folds
        purge_days          : float
        feature_set         : str -- forwarded feature_set value
        fold_results        : list[dict] -- per-fold metrics
        auc_mean            : float -- mean AUC across evaluated folds
        auc_std             : float -- std of AUC across evaluated folds (headline)
        auc_per_fold        : list[float] -- per-fold AUC values
        test_maps_total     : int -- total test maps across all evaluated folds
        fold_scheme_summary : dict -- start dates, purge gap, n_train, n_test per fold
        significance_pooled : dict | None -- pooled significance if run_significance
    """
    import warnings as _w
    from experiments.eval.significance import (
        load_baseline_preds,
        persist_baseline_preds,
        check_y_true_alignment,
        compare_to_baseline,
    )

    # L2-MINOR-3: require explicit bool; None is not valid for direct callers.
    # evaluate_backtest resolves None via _infer_is_baseline before calling here.
    if persist_as_baseline is None:
        raise ValueError(
            "persist_as_baseline must be explicitly True or False when calling "
            "evaluate_walkforward_cv directly; evaluate_backtest resolves it via "
            "_infer_is_baseline."
        )

    base_scheme = _walkforward_fold_scheme(n_folds, purge_days)
    if verbose:
        print(f"\n  [CV] Walk-forward CV: K={n_folds}, purge_days={purge_days}")
        print(f"  [CV] Fold scheme: {base_scheme}")

    fold_gen = make_walkforward_folds(map_features, n_folds=n_folds, purge_days=purge_days)

    fold_results = []
    skipped_folds = []
    scheme_summary = []

    for fold_data in fold_gen:
        fold_idx = fold_data["fold_idx"]
        train_df = fold_data["train_df"]
        test_df  = fold_data["test_df"]

        # Record fold scheme summary (AC5)
        scheme_summary.append({
            "fold_idx":     fold_idx,
            "test_start":   str(fold_data["test_start"].date()),
            "test_end":     str(fold_data["test_end"].date()),
            "purge_cutoff": str(fold_data["purge_cutoff"].date()),
            "n_train":      fold_data["n_train"],
            "n_test":       fold_data["n_test"],
            "n_train_dts":  fold_data["n_train_dts"],
            "n_test_dts":   fold_data["n_test_dts"],
        })

        if verbose:
            print(
                f"  [CV] Fold {fold_idx}: train={fold_data['n_train']} maps "
                f"(test_start={fold_data['test_start'].date()}, "
                f"n_test={fold_data['n_test']})"
            )

        # Degenerate train check
        if fold_data["n_train"] == 0:
            _w.warn(
                f"CV fold {fold_idx}: SKIP -- empty train set. "
                f"Cannot fit model. (Cold-start fold -- expected for early folds with small data.)",
                stacklevel=1,
            )
            skipped_folds.append({"fold_idx": fold_idx, "reason": "empty_train"})
            continue

        # Check class balance in test
        y_test_check = test_df["win_label"].values if len(test_df) > 0 else np.array([])
        if len(y_test_check) == 0 or len(np.unique(y_test_check)) < 2:
            _w.warn(
                f"CV fold {fold_idx}: SKIP -- degenerate class balance in test set "
                f"(n_test={fold_data['n_test']}, classes={np.unique(y_test_check).tolist()}). "
                f"AUC undefined. This is expected for very small early folds.",
                stacklevel=1,
            )
            skipped_folds.append({"fold_idx": fold_idx, "reason": "degenerate_test_class"})
            continue

        # Check class balance in train
        y_train_check = train_df["win_label"].values
        if len(np.unique(y_train_check)) < 2:
            _w.warn(
                f"CV fold {fold_idx}: SKIP -- degenerate class balance in train set "
                f"(classes={np.unique(y_train_check).tolist()}). Cannot fit logistic regression.",
                stacklevel=1,
            )
            skipped_folds.append({"fold_idx": fold_idx, "reason": "degenerate_train_class"})
            continue

        # Evaluate (feature_set forwarded from evaluate_walkforward_cv caller)
        fold_metrics = evaluate_map_outcome(train_df, test_df, feature_set=feature_set)
        per_fold_scheme = _per_fold_scheme(base_scheme, fold_idx)

        fold_result = {
            "fold_idx":              fold_idx,
            "n_train":               fold_data["n_train"],
            "n_test":                fold_data["n_test"],
            "n_maps":                fold_metrics["test_maps"],
            "auc":                   fold_metrics["auc"],
            "log_loss":              fold_metrics["log_loss"],
            "brier":                 fold_metrics["brier"],
            "test_positive_rate":    fold_metrics["test_positive_rate"],
            "fold_scheme_key":       per_fold_scheme,
            "y_test":                fold_metrics["y_test"],
            "prob":                  fold_metrics["prob"],
        }

        if verbose:
            print(
                f"       -> AUC={fold_metrics['auc']:.4f}  "
                f"n_test={fold_metrics['test_maps']}  "
                f"pos_rate={fold_metrics['test_positive_rate']:.1%}"
            )

        # Per-fold significance (paired CI)
        if run_significance:
            y_test_arr = fold_metrics["y_test"]
            prob_arr   = fold_metrics["prob"]

            # persist_as_baseline is always a resolved bool here (ValueError raised above
            # for None); directly use it.
            _is_fold_baseline = bool(persist_as_baseline)

            if _is_fold_baseline:
                from experiments.eval.significance import CACHE_DIR
                persist_baseline_preds(
                    CONFIG_HASH, y_test_arr, prob_arr,
                    fold_scheme=per_fold_scheme,
                )
                fold_result["significance"] = None
                fold_result["sig_note"] = "baseline_persisted"
            else:
                cached = load_baseline_preds(CONFIG_HASH, fold_scheme=per_fold_scheme)
                if cached is None:
                    fold_result["significance"] = None
                    fold_result["sig_note"] = "no_baseline_cache"
                    _w.warn(
                        f"[Sig fold {fold_idx}] fold_scheme={per_fold_scheme!r}: "
                        f"baseline cache absent -- paired comparison SKIPPED. "
                        f"Run bare CV baseline first.",
                        stacklevel=1,
                    )
                    if verbose:
                        print(
                            f"       [Sig fold {fold_idx}] WARNING: no baseline cache for "
                            f"{per_fold_scheme}. Run bare CV baseline first."
                        )
                else:
                    y_base, prob_base = cached
                    if not check_y_true_alignment(y_base, y_test_arr):
                        fold_result["significance"] = None
                        fold_result["sig_note"] = "y_true_mismatch"
                        _w.warn(
                            f"[Sig fold {fold_idx}] fold_scheme={per_fold_scheme!r}: "
                            f"y_true mismatch -- test rows changed since baseline was cached -- "
                            f"paired comparison SKIPPED.",
                            stacklevel=1,
                        )
                        if verbose:
                            print(
                                f"       [Sig fold {fold_idx}] WARNING: y_true mismatch -- "
                                f"test rows changed since baseline was cached."
                            )
                    else:
                        sig = compare_to_baseline(prob_arr, prob_base, y_test_arr)
                        fold_result["significance"] = sig
                        fold_result["sig_note"] = "ok"
                        if verbose:
                            s = sig["summary"]
                            print(
                                f"       [Sig fold {fold_idx}] "
                                f"delta-AUC={s['delta_auc']:+.4f}  "
                                f"95%CI=[{s['ci_lo']:+.4f},{s['ci_hi']:+.4f}]  "
                                f"p={s['p_value']:.4f}  [{s['significance_label']}]"
                            )

        fold_results.append(fold_result)

    # -- Aggregate -------------------------------------------------------------
    n_evaluated = len(fold_results)
    n_skipped   = len(skipped_folds)

    if n_evaluated == 0:
        _w.warn(
            "evaluate_walkforward_cv: ALL folds were skipped (degenerate data). "
            "Cannot compute mean/SD. Returning empty summary.",
            stacklevel=1,
        )
        return {
            "fold_scheme":          base_scheme,
            "n_folds_requested":    n_folds,
            "n_folds_evaluated":    0,
            "n_folds_skipped":      n_skipped,
            "purge_days":           purge_days,
            "feature_set":          feature_set,
            "fold_results":         fold_results,
            "auc_mean":             float("nan"),
            "auc_std":              float("nan"),
            "auc_per_fold":         [],
            "test_maps_total":      0,
            "fold_scheme_summary":  scheme_summary,
            "significance_pooled":  None,
            "skipped_folds":        skipped_folds,
        }

    aucs = [r["auc"] for r in fold_results]
    auc_mean = float(np.mean(aucs))
    auc_std  = float(np.std(aucs, ddof=1)) if len(aucs) > 1 else float("nan")
    test_maps_total = sum(r["n_maps"] for r in fold_results)

    if verbose:
        print(
            f"\n  [CV] AGGREGATE: AUC mean={auc_mean:.4f}  "
            f"SD={auc_std:.4f}  "
            f"(folds evaluated={n_evaluated}, skipped={n_skipped})"
        )
        print(f"  [CV] Per-fold AUCs: {[round(a, 4) for a in aucs]}")

    # -- Pooled significance ---------------------------------------------------
    significance_pooled = None
    if run_significance:
        sig_folds = [r for r in fold_results if r.get("sig_note") == "ok"]
        if sig_folds:
            # Option A (HEADLINE): across-fold mean delta-AUC + across-fold SD
            per_fold_deltas = [r["significance"]["summary"]["delta_auc"] for r in sig_folds]
            delta_mean  = float(np.mean(per_fold_deltas))
            delta_sd    = float(np.std(per_fold_deltas, ddof=1)) if len(per_fold_deltas) > 1 else float("nan")

            # Option B (secondary): test-size-weighted MEAN of per-fold point delta-AUC
            # estimates.  No CI is computed -- this is a weighted point estimate only.
            # The honest headline is Option A (across-fold mean +/- SD).
            # Stored as delta_auc_weighted_mean.
            test_sizes   = [r["n_maps"] for r in sig_folds]
            total_size   = sum(test_sizes)
            weighted_delta = sum(d * s for d, s in zip(per_fold_deltas, test_sizes)) / total_size

            significance_pooled = {
                "method": "across_fold_mean_sd",
                # HEADLINE (Option A): across-fold mean/SD of delta-AUC
                "delta_auc_mean":          round(delta_mean, 6),
                "delta_auc_sd":            round(delta_sd, 6) if not np.isnan(delta_sd) else float("nan"),
                "delta_auc_per_fold":      [round(d, 6) for d in per_fold_deltas],
                # Secondary (Option B): test-size-weighted mean delta-AUC
                "delta_auc_weighted_mean": round(weighted_delta, 6),
                "n_folds_with_sig":        len(sig_folds),
                "per_fold_significant":    [r["significance"]["summary"]["significant"] for r in sig_folds],
                "delong_p_per_fold":       [r["significance"]["delong"]["p_value"] for r in sig_folds],
                "bootstrap_p_per_fold":    [r["significance"]["bootstrap"]["p_value"] for r in sig_folds],
            }
            if verbose:
                print(
                    f"  [CV Sig] Pooled (across-fold HEADLINE): "
                    f"mean delta-AUC={delta_mean:+.4f}  "
                    f"SD={delta_sd:.4f}  "
                    f"weighted-mean={weighted_delta:+.4f}"
                )

    return {
        "fold_scheme":          base_scheme,
        "n_folds_requested":    n_folds,
        "n_folds_evaluated":    n_evaluated,
        "n_folds_skipped":      n_skipped,
        "purge_days":           purge_days,
        "feature_set":          feature_set,
        "fold_results":         fold_results,
        "auc_mean":             auc_mean,
        "auc_std":              auc_std,
        "auc_per_fold":         [round(a, 4) for a in aucs],
        "test_maps_total":      test_maps_total,
        "fold_scheme_summary":  scheme_summary,
        "significance_pooled":  significance_pooled,
        "skipped_folds":        skipped_folds,
    }
