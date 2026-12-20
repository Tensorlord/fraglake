"""
experiments/eval/backtest/floor_ceiling.py
===========================================
GBDT floor/ceiling outcome models: engine probing, classifier construction,
floor-rank-diff features, floor/ceiling evaluation, walk-forward CV for
both, and the floor-vs-ceiling bracket comparison.

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from experiments.eval.backtest.constants import CONFIG_HASH, _MULTI_FEATURE_COLS
from experiments.eval.backtest.cv import (
    make_walkforward_folds,
    _walkforward_fold_scheme,
    _per_fold_scheme,
)

# ---------------------------------------------------------------------------
# A3 Reference floor + ceiling bracket evaluators
# ---------------------------------------------------------------------------
#
# DESIGN
# -------------------
# Two reference models bracket every reported candidate AUC:
#
#   FLOOR  -- logistic on HLTV-rank-diff ONLY (no rating mu).
#             rank_diff = team_a_rank - team_b_rank, AFTER the same md5 orientation flip
#             used in build_map_outcome_features (AC1 orientation parity).
#             HLTV rank: lower number = stronger team (rank 1 = best).
#             Sign convention: rank_diff < 0 when team_a is STRONGER (team_a rank lower).
#             The logistic learns the direction -- negative rank_diff = team_a likely wins.
#             Consistent with win_label: when team_a wins, win_label=1, rank_diff<0.
#             The as-of join mirrors compute_tier_composition exactly:
#               pd.merge_asof(..., allow_exact_matches=False, direction='backward')
#             on match_date_only (day granularity, strict anti-leak per M5 doc).
#             DB-coupled (fact_team_rankings); wired but NOT executed offline.
#
#   CEILING -- GBDT on the FULL A5 multi-feature set (pw_rating_diff + 5 A5 features).
#              Fixed hyperparameters; random_state=42 for reproducibility.
#              LightGBM probed at runtime; falls back to sklearn HistGradientBoostingClassifier
#              automatically (per an earlier finding that lightgbm was absent).
#              Non-production diagnostic reference ONLY -- NOT a graduation candidate.
#
# GAP-CLOSED formula (AC4):
#   gap_fraction = (cand_auc - floor_auc) / (ceiling_auc - floor_auc)
#   Guards: ceiling <= floor -> reports NaN + warning; cand <= floor -> FLAG.
#
# CONSUMER CONTRACT (AC3):
#   Both evaluators return the SAME y_test + prob structure as evaluate_map_outcome.
#   They run under the SAME evaluate_walkforward_cv folds (same fold generator, same
#   map_features rows) so paired CI via compare_to_baseline aligns.
#   Single-class NaN guard: identical to evaluate_map_outcome.

# Feature set name for floor (HLTV rank-diff only)
FEATURE_SET_FLOOR = "floor"


# Feature set name for ceiling (GBDT on full A5 multi-feature columns)
FEATURE_SET_CEILING = "ceiling"


# Feature column for floor evaluator: rank_diff = team_a_rank - team_b_rank
# After md5 orientation flip: rank_diff < 0 when team_a is stronger (lower rank number).
_FLOOR_FEATURE_COL = "rank_diff"


# Fixed hyperparameters for the GBDT ceiling (diagnostic reference; NOT tuned)
# random_state=42 for determinism across runs (AC5).
# single-thread: n_jobs not applicable to HistGBM; LightGBM uses num_threads.
_GBDT_PARAMS = {
    "max_iter": 200,       # enough to converge on ~5k-row CV folds
    "max_depth": 4,        # shallow: reduces overfitting on small folds
    "learning_rate": 0.05, # conservative; combined with max_iter=200
    "min_samples_leaf": 20,  # floor for node size; reduces overfitting
    "random_state": 42,
    # early_stopping=False is passed directly in _build_gbdt_classifier;
    # validation_fraction and n_iter_no_change are NOT passed (they are only
    # relevant when early stopping is active, and sklearn raises a validation
    # error if they are passed alongside early_stopping=False).
}


# LightGBM equivalent params (used when lightgbm is importable)
_LGBM_PARAMS = {
    "n_estimators": 200,
    "max_depth": 4,
    "learning_rate": 0.05,
    "min_child_samples": 20,
    "num_leaves": 15,      # 2^(max_depth-1) leaf budget; keeps tree shallow
    "random_state": 42,
    "n_jobs": 1,           # single-thread for exact cross-run reproducibility
    "verbose": -1,         # silence lightgbm output
}


def _probe_gbdt_engine():
    """Probe lightgbm availability at runtime. Returns ('lightgbm', cls) or ('histgbm', cls).

    LightGBM is probed first; if ImportError falls back to
    sklearn.ensemble.HistGradientBoostingClassifier (always available).
    The result is logged (print) once per call so the overnight runner sees which
    engine was selected.  ASCII-only output for cp1252-Windows-console compat.
    """
    import warnings as _w
    try:
        import lightgbm as lgb  # noqa: F401
        from lightgbm import LGBMClassifier
        return ("lightgbm", LGBMClassifier)
    except ImportError:
        _w.warn(
            "Ceiling: lightgbm not importable -- falling back to "
            "sklearn.ensemble.HistGradientBoostingClassifier. "
            "Set random_state=42 for determinism.",
            stacklevel=2,
        )
        from sklearn.ensemble import HistGradientBoostingClassifier
        return ("histgbm", HistGradientBoostingClassifier)


def _build_gbdt_classifier(engine_name: str, cls):
    """Construct a GBDT classifier with fixed hyperparameters for the ceiling reference.

    Parameters
    ----------
    engine_name : str
        'lightgbm' or 'histgbm'.
    cls :
        The classifier class returned by _probe_gbdt_engine.

    Returns
    -------
    Fitted-unfitted classifier instance with fixed, documented hyperparameters.
    """
    if engine_name == "lightgbm":
        return cls(**_LGBM_PARAMS)
    else:
        # HistGradientBoostingClassifier.
        # early_stopping=False disables the internal validation split and early
        # stopping, giving deterministic fixed iterations. validation_fraction /
        # n_iter_no_change are intentionally not passed (only relevant when early
        # stopping is active), which also avoids sklearn parameter validation.
        return cls(
            max_iter=_GBDT_PARAMS["max_iter"],
            max_depth=_GBDT_PARAMS["max_depth"],
            learning_rate=_GBDT_PARAMS["learning_rate"],
            min_samples_leaf=_GBDT_PARAMS["min_samples_leaf"],
            random_state=_GBDT_PARAMS["random_state"],
            early_stopping=False,  # disable: deterministic fixed max_iter iterations
        )


def build_floor_rank_diff(
    map_teams_df: pd.DataFrame,
    rankings_df: pd.DataFrame,
) -> pd.DataFrame:
    """Add rank_diff column to a map-level DataFrame using the HLTV as-of join.

    This mirrors the compute_tier_composition as-of join pattern exactly:
      - Day-granularity (match_date_only = match_datetime.dt.normalize())
      - allow_exact_matches=False  (strict: snapshot_date strictly < match_date)
      - direction='backward' (last snapshot before match date)
      - Keyed by team_hltv_id / player_team_hltv_id

    Parameters
    ----------
    map_teams_df : pd.DataFrame
        Map-level frame with columns:
          match_id, map_partition, match_datetime (UTC-aware),
          team_a_hltv_id (int), team_b_hltv_id (int), win_label (int).
        This is the same frame produced by build_map_outcome_features (augmented
        by the caller with team IDs) or can be derived from map_outcomes rows.
    rankings_df : pd.DataFrame
        HLTV team rankings with columns:
          snapshot_date (datetime), hltv_team_id (int), hltv_world_rank (int).
        As returned by load_team_rankings().

    Returns
    -------
    pd.DataFrame
        Input augmented with:
          rank_diff : float -- team_a_rank - team_b_rank (NaN when either rank absent).
                      SIGN CONVENTION: rank_diff < 0 means team_a has lower rank NUMBER
                      (team_a is stronger; rank 1 = best).  Consistent with win_label:
                      when team_a wins (win_label=1), rank_diff is typically negative.
          The FLOOR logistic learns the direction from data (no hard-coded sign assumption).
        Rows where rank_diff is NaN (unranked team in as-of window) are retained;
        the caller may fill NaN or drop -- documented in evaluate_floor_outcome.

    Orientation parity with build_map_outcome_features (AC1)
    ---------------------------------------------------------
    The team_a / team_b assignment in map_teams_df MUST use the SAME md5 orientation
    flip as build_map_outcome_features._assign_teams.  rank_diff = team_a_rank - team_b_rank
    then NEGATES consistently with all other signed features (rating_diff, pw_rating_diff, ...)
    because the same flip swaps A/B for all features simultaneously.

    DB coupling note
    ----------------
    rankings_df is loaded from platform_pg.hltv_metadata_bronze.fact_team_rankings (DB-coupled).
    In synthetic tests, pass a fabricated rankings_df with the same schema.
    Do NOT call this function offline without a real rankings_df -- it will silently
    produce all-NaN rank_diff (unfitted floor model = degenerate; caught by NaN guard).
    """
    import warnings as _w

    # Day-granularity (mirrors compute_tier_composition M5 choice)
    # Use tz-naive dates for the merge key (strip timezone after normalizing to midnight).
    # Both sides must share the same dtype for merge_asof to work.
    df = map_teams_df.copy()
    df["match_date_only"] = df["match_datetime"].dt.normalize().dt.tz_localize(None)

    # Normalize rankings snapshot_date to tz-naive day granularity (same as df side)
    rnk = rankings_df.copy()
    rnk["snapshot_date"] = pd.to_datetime(rnk["snapshot_date"]).dt.normalize().dt.tz_localize(None)
    rnk = rnk.sort_values("snapshot_date")

    # As-of join for team_a: find last snapshot_date strictly < match_date_only
    df_sorted = df.sort_values("match_date_only")

    with _w.catch_warnings():
        _w.filterwarnings("ignore", category=FutureWarning, message=".*merge_asof.*")
        asof_a = pd.merge_asof(
            df_sorted[["match_id", "map_partition", "match_date_only", "team_a_hltv_id"]],
            rnk.rename(columns={
                "snapshot_date": "match_date_only",
                "hltv_team_id": "team_a_hltv_id",
                "hltv_world_rank": "team_a_rank",
            })[["match_date_only", "team_a_hltv_id", "team_a_rank"]],
            on="match_date_only",
            by="team_a_hltv_id",
            direction="backward",
            allow_exact_matches=False,
        )

    with _w.catch_warnings():
        _w.filterwarnings("ignore", category=FutureWarning, message=".*merge_asof.*")
        asof_b = pd.merge_asof(
            df_sorted[["match_id", "map_partition", "match_date_only", "team_b_hltv_id"]],
            rnk.rename(columns={
                "snapshot_date": "match_date_only",
                "hltv_team_id": "team_b_hltv_id",
                "hltv_world_rank": "team_b_rank",
            })[["match_date_only", "team_b_hltv_id", "team_b_rank"]],
            on="match_date_only",
            by="team_b_hltv_id",
            direction="backward",
            allow_exact_matches=False,
        )

    # Merge rank columns back onto the original (pre-sort) frame
    df = df.merge(
        asof_a[["match_id", "map_partition", "team_a_rank"]],
        on=["match_id", "map_partition"],
        how="left",
    ).merge(
        asof_b[["match_id", "map_partition", "team_b_rank"]],
        on=["match_id", "map_partition"],
        how="left",
    )

    # rank_diff = team_a_rank - team_b_rank (float64 for NaN compatibility)
    # Negative = team_a has a lower rank NUMBER = team_a is stronger.
    df["rank_diff"] = (df["team_a_rank"] - df["team_b_rank"]).astype(float)

    # Warn on NaN coverage (unranked teams)
    n_nan = int(df["rank_diff"].isna().sum())
    if n_nan > 0:
        _w.warn(
            f"build_floor_rank_diff: {n_nan} of {len(df)} rows have NaN rank_diff "
            f"(team not found in rankings as-of window). "
            f"These rows are retained; NaN fill strategy is caller-controlled "
            f"(evaluate_floor_outcome fills NaN with 0.0 -- no rank signal).",
            stacklevel=2,
        )

    return df.drop(columns=["match_date_only", "team_a_rank", "team_b_rank"])


def evaluate_floor_outcome(
    train: pd.DataFrame,
    test: pd.DataFrame,
) -> dict:
    """Fit floor model (logistic on rank_diff) on train, evaluate on test.

    The floor model uses ONLY rank_diff (HLTV rank-diff feature, no rating mu).
    It follows the SAME consumer contract as evaluate_map_outcome:
      - Always returns y_test + prob keys.
      - Single-class NaN guard: returns AUC=NaN + warning when test has one class.
      - StandardScaler fit on train only (leakage-safe, per-fold).
      - LogisticRegression(random_state=42) for determinism (AC5).

    NaN fill: rank_diff=NaN (unranked team) is filled with 0.0 before scaling.
    This is the neutral value: 0 rank_diff = equal rank, no HLTV signal. It does
    NOT impute a real rank; it simply suppresses the rank feature for that row.
    A 0 value after StandardScaler becomes the mean-subtracted score (near-zero
    signal when most maps are NaN-filled), which is the correct fallback.

    Parameters
    ----------
    train : pd.DataFrame
        Training rows with columns: rank_diff (float, may be NaN), win_label (int).
    test : pd.DataFrame
        Test rows with the same columns.

    Returns
    -------
    dict with keys:
        auc, log_loss, brier, test_maps, test_positive_rate,
        y_test (ndarray), prob (ndarray), feature_set (str = FEATURE_SET_FLOOR).
    """
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import roc_auc_score, log_loss, brier_score_loss
    from sklearn.preprocessing import StandardScaler
    import warnings as _w

    # NaN fill: 0.0 = neutral rank signal (no HLTV ranking available)
    X_train = train[[_FLOOR_FEATURE_COL]].fillna(0.0).values
    y_train = train["win_label"].values
    X_test  = test[[_FLOOR_FEATURE_COL]].fillna(0.0).values
    y_test  = test["win_label"].values

    # Leakage-safe scaling: fit on train only
    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s  = scaler.transform(X_test)

    # Deterministic logistic (matches evaluate_map_outcome convention)
    clf = LogisticRegression(random_state=42, max_iter=1000)
    clf.fit(X_train_s, y_train)

    prob = clf.predict_proba(X_test_s)[:, 1]

    # Single-class NaN guard
    n_pos = int((y_test == 1).sum())
    n_neg = int((y_test == 0).sum())
    if n_pos == 0 or n_neg == 0:
        _w.warn(
            f"evaluate_floor_outcome: single-class y_test "
            f"(n_pos={n_pos}, n_neg={n_neg}, n_total={len(y_test)}). "
            f"AUC is undefined -- returning NaN. "
            f"This fold will be skipped by the caller.",
            stacklevel=2,
        )
        return {
            "auc": float("nan"),
            "log_loss": float("nan"),
            "brier": float("nan"),
            "test_maps": len(y_test),
            "test_positive_rate": float(y_test.mean()),
            "feature_set": FEATURE_SET_FLOOR,
            "y_test": y_test,
            "prob": prob,
        }

    auc = roc_auc_score(y_test, prob)
    ll  = log_loss(y_test, prob)
    brier = brier_score_loss(y_test, prob)

    return {
        "auc": auc,
        "log_loss": ll,
        "brier": brier,
        "test_maps": len(y_test),
        "test_positive_rate": float(y_test.mean()),
        "feature_set": FEATURE_SET_FLOOR,
        "y_test": y_test,
        "prob": prob,
    }


def evaluate_ceiling_outcome(
    train: pd.DataFrame,
    test: pd.DataFrame,
    _engine_cache: "list | None" = None,
) -> dict:
    """Fit ceiling model (GBDT on full A5 multi-feature set) on train, evaluate on test.

    The ceiling model follows the SAME consumer contract as evaluate_map_outcome:
    always returns y_test + prob; single-class NaN guard present;
    fit on train only (leakage-safe, per-fold).

    GBDT engine selection (AC2 fallback):
      LightGBM is probed once at runtime; if ImportError, falls back to
      sklearn.ensemble.HistGradientBoostingClassifier.  The engine name is
      returned in the result dict ('gbdt_engine' key) for audit.

    Seeding (AC5): random_state=42 for both engines; results are reproducible
    across runs on the same train/test fold.

    Parameters
    ----------
    train : pd.DataFrame
        Training rows with all _MULTI_FEATURE_COLS present and win_label (int).
    test : pd.DataFrame
        Test rows with the same columns.
    _engine_cache : list or None
        Optional mutable cache [engine_name, cls] to avoid re-probing lightgbm
        on every fold.  Pass [] on first call; subsequent calls reuse cache.

    Returns
    -------
    dict with keys:
        auc, log_loss, brier, test_maps, test_positive_rate,
        y_test (ndarray), prob (ndarray), feature_set (str = FEATURE_SET_CEILING),
        gbdt_engine (str): 'lightgbm' or 'histgbm'.
    """
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import roc_auc_score, log_loss, brier_score_loss
    import warnings as _w

    # Engine probe (cached across folds to avoid repeated import attempts)
    if _engine_cache is not None and len(_engine_cache) == 2:
        engine_name, cls = _engine_cache[0], _engine_cache[1]
    else:
        engine_name, cls = _probe_gbdt_engine()
        if _engine_cache is not None:
            _engine_cache.append(engine_name)
            _engine_cache.append(cls)

    # Leakage-safe scaling: fit on train only (same convention as evaluate_map_outcome)
    X_train = train[_MULTI_FEATURE_COLS].values
    y_train = train["win_label"].values
    X_test  = test[_MULTI_FEATURE_COLS].values
    y_test  = test["win_label"].values

    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s  = scaler.transform(X_test)

    # Single-class NaN guard -- check BEFORE fit
    n_pos = int((y_test == 1).sum())
    n_neg = int((y_test == 0).sum())
    if n_pos == 0 or n_neg == 0:
        # Still need to return prob from an un-fitted model (contract requires it)
        # Build a trivial classifier to produce prob of shape (n_test,)
        clf = _build_gbdt_classifier(engine_name, cls)
        # Cannot fit on degenerate train; return uniform 0.5 probs
        prob = np.full(len(y_test), 0.5)
        _w.warn(
            f"evaluate_ceiling_outcome: single-class y_test "
            f"(n_pos={n_pos}, n_neg={n_neg}, n_total={len(y_test)}). "
            f"AUC is undefined -- returning NaN. "
            f"This fold will be skipped by the caller.",
            stacklevel=2,
        )
        return {
            "auc": float("nan"),
            "log_loss": float("nan"),
            "brier": float("nan"),
            "test_maps": len(y_test),
            "test_positive_rate": float(y_test.mean()),
            "feature_set": FEATURE_SET_CEILING,
            "gbdt_engine": engine_name,
            "y_test": y_test,
            "prob": prob,
        }

    # Check train class balance (needed to fit)
    n_train_pos = int((y_train == 1).sum())
    n_train_neg = int((y_train == 0).sum())
    if n_train_pos == 0 or n_train_neg == 0:
        prob = np.full(len(y_test), float(n_train_pos) / len(y_train))
        _w.warn(
            f"evaluate_ceiling_outcome: single-class y_train "
            f"(n_pos={n_train_pos}, n_neg={n_train_neg}). "
            f"Cannot fit GBDT -- returning constant prob.",
            stacklevel=2,
        )
        return {
            "auc": float("nan"),
            "log_loss": float("nan"),
            "brier": float("nan"),
            "test_maps": len(y_test),
            "test_positive_rate": float(y_test.mean()),
            "feature_set": FEATURE_SET_CEILING,
            "gbdt_engine": engine_name,
            "y_test": y_test,
            "prob": prob,
        }

    # Fit GBDT on train, score on test
    clf = _build_gbdt_classifier(engine_name, cls)
    clf.fit(X_train_s, y_train)
    prob = clf.predict_proba(X_test_s)[:, 1]

    auc   = roc_auc_score(y_test, prob)
    ll    = log_loss(y_test, prob)
    brier = brier_score_loss(y_test, prob)

    return {
        "auc": auc,
        "log_loss": ll,
        "brier": brier,
        "test_maps": len(y_test),
        "test_positive_rate": float(y_test.mean()),
        "feature_set": FEATURE_SET_CEILING,
        "gbdt_engine": engine_name,
        "y_test": y_test,
        "prob": prob,
    }


def evaluate_floor_walkforward_cv(
    map_features: pd.DataFrame,
    n_folds: int = 5,
    purge_days: float = 0,
    run_significance: bool = True,
    persist_as_baseline: bool = False,
    verbose: bool = True,
) -> dict:
    """Run walk-forward CV for the FLOOR (rank-diff) model on the SAME A2 folds.

    Parameters and return structure mirror evaluate_walkforward_cv EXACTLY (AC3).
    The only difference is the per-fold evaluator: evaluate_floor_outcome (rank_diff only).

    Requirements:
      - map_features MUST have columns: rank_diff (float, NaN for unranked),
        win_label (int), match_datetime (UTC-aware).
      - rank_diff must have been computed via build_floor_rank_diff with the SAME
        md5 orientation flip used by build_map_outcome_features.

    Significance (AC3):
      When run_significance=True and persist_as_baseline=False, attempts to load
      the baseline predictions cache keyed to (CONFIG_HASH, fold_scheme).
      Floor predictions are NOT used as the CI baseline -- they are compared TO
      the baseline (rating candidate) predictions.  This correctly measures
      floor vs baseline delta, not floor vs itself.

    Parameters
    ----------
    map_features : pd.DataFrame
        Map-level frame with rank_diff + win_label + match_datetime.
    n_folds, purge_days, run_significance, persist_as_baseline, verbose
        Same semantics as evaluate_walkforward_cv.

    Returns
    -------
    dict with same keys as evaluate_walkforward_cv, plus:
        feature_set : FEATURE_SET_FLOOR
    """
    import warnings as _w
    from experiments.eval.significance import (
        load_baseline_preds,
        persist_baseline_preds,
        check_y_true_alignment,
        compare_to_baseline,
    )

    if persist_as_baseline is None:
        raise ValueError(
            "evaluate_floor_walkforward_cv: persist_as_baseline must be True or False."
        )

    base_scheme = _walkforward_fold_scheme(n_folds, purge_days)
    if verbose:
        print(f"\n  [Floor CV] Walk-forward CV (rank-diff floor): "
              f"K={n_folds}, purge_days={purge_days}")
        print(f"  [Floor CV] Fold scheme: {base_scheme}")

    fold_gen = make_walkforward_folds(map_features, n_folds=n_folds, purge_days=purge_days)

    fold_results = []
    skipped_folds = []
    scheme_summary = []

    for fold_data in fold_gen:
        fold_idx = fold_data["fold_idx"]
        train_df = fold_data["train_df"]
        test_df  = fold_data["test_df"]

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
            print(f"  [Floor CV] Fold {fold_idx}: n_train={fold_data['n_train']} "
                  f"n_test={fold_data['n_test']} "
                  f"(test_start={fold_data['test_start'].date()})")

        if fold_data["n_train"] == 0:
            _w.warn(f"Floor CV fold {fold_idx}: SKIP -- empty train.", stacklevel=1)
            skipped_folds.append({"fold_idx": fold_idx, "reason": "empty_train"})
            continue

        y_test_check = test_df["win_label"].values if len(test_df) > 0 else np.array([])
        if len(y_test_check) == 0 or len(np.unique(y_test_check)) < 2:
            _w.warn(f"Floor CV fold {fold_idx}: SKIP -- single-class test.", stacklevel=1)
            skipped_folds.append({"fold_idx": fold_idx, "reason": "degenerate_test_class"})
            continue

        y_train_check = train_df["win_label"].values
        if len(np.unique(y_train_check)) < 2:
            _w.warn(f"Floor CV fold {fold_idx}: SKIP -- single-class train.", stacklevel=1)
            skipped_folds.append({"fold_idx": fold_idx, "reason": "degenerate_train_class"})
            continue

        fold_metrics = evaluate_floor_outcome(train_df, test_df)
        per_fold_scheme = _per_fold_scheme(base_scheme, fold_idx)

        fold_result = {
            "fold_idx":           fold_idx,
            "n_train":            fold_data["n_train"],
            "n_test":             fold_data["n_test"],
            "n_maps":             fold_metrics["test_maps"],
            "auc":                fold_metrics["auc"],
            "log_loss":           fold_metrics["log_loss"],
            "brier":              fold_metrics["brier"],
            "test_positive_rate": fold_metrics["test_positive_rate"],
            "fold_scheme_key":    per_fold_scheme,
            "y_test":             fold_metrics["y_test"],
            "prob":               fold_metrics["prob"],
        }

        if verbose:
            print(f"       -> Floor AUC={fold_metrics['auc']:.4f}  "
                  f"n_test={fold_metrics['test_maps']}")

        # Significance vs baseline cache (same alignment gate as evaluate_walkforward_cv)
        if run_significance:
            y_test_arr = fold_metrics["y_test"]
            prob_arr   = fold_metrics["prob"]
            if persist_as_baseline:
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
                        f"Floor CV fold {fold_idx}: paired CI DROPPED -- no baseline "
                        f"cache found for (config_hash={CONFIG_HASH!r}, "
                        f"fold_scheme={per_fold_scheme!r}). "
                        f"Ensure the baseline was persisted with the SAME n_folds and "
                        f"purge_days as this run (scheme mismatch silently drops the "
                        f"paired CI). Run evaluate_walkforward_cv with "
                        f"persist_as_baseline=True first.",
                        stacklevel=1,
                    )
                else:
                    y_base, prob_base = cached
                    if not check_y_true_alignment(y_base, y_test_arr):
                        fold_result["significance"] = None
                        fold_result["sig_note"] = "y_true_mismatch"
                    else:
                        sig = compare_to_baseline(prob_arr, prob_base, y_test_arr)
                        fold_result["significance"] = sig
                        fold_result["sig_note"] = "ok"
                        if verbose:
                            s = sig["summary"]
                            print(f"       [Floor Sig fold {fold_idx}] "
                                  f"delta-AUC={s['delta_auc']:+.4f}  "
                                  f"95%CI=[{s['ci_lo']:+.4f},{s['ci_hi']:+.4f}]  "
                                  f"p={s['p_value']:.4f}")

        fold_results.append(fold_result)

    # Aggregate
    n_evaluated = len(fold_results)
    n_skipped   = len(skipped_folds)

    if n_evaluated == 0:
        _w.warn("evaluate_floor_walkforward_cv: ALL folds skipped.", stacklevel=1)
        return {
            "fold_scheme": base_scheme, "n_folds_requested": n_folds,
            "n_folds_evaluated": 0, "n_folds_skipped": n_skipped,
            "purge_days": purge_days, "feature_set": FEATURE_SET_FLOOR,
            "fold_results": fold_results, "auc_mean": float("nan"),
            "auc_std": float("nan"), "auc_per_fold": [],
            "test_maps_total": 0, "fold_scheme_summary": scheme_summary,
            "significance_pooled": None, "skipped_folds": skipped_folds,
        }

    aucs = [r["auc"] for r in fold_results]
    auc_mean = float(np.mean(aucs))
    auc_std  = float(np.std(aucs, ddof=1)) if len(aucs) > 1 else float("nan")
    test_maps_total = sum(r["n_maps"] for r in fold_results)

    if verbose:
        print(f"\n  [Floor CV] AGGREGATE: AUC mean={auc_mean:.4f}  SD={auc_std:.4f}  "
              f"(evaluated={n_evaluated}, skipped={n_skipped})")

    # Pooled significance (same structure as evaluate_walkforward_cv)
    significance_pooled = None
    if run_significance:
        sig_folds = [r for r in fold_results if r.get("sig_note") == "ok"]
        if sig_folds:
            per_fold_deltas = [r["significance"]["summary"]["delta_auc"] for r in sig_folds]
            delta_mean = float(np.mean(per_fold_deltas))
            delta_sd   = float(np.std(per_fold_deltas, ddof=1)) if len(per_fold_deltas) > 1 else float("nan")
            test_sizes = [r["n_maps"] for r in sig_folds]
            total_size = sum(test_sizes)
            weighted_delta = sum(d * s for d, s in zip(per_fold_deltas, test_sizes)) / total_size
            significance_pooled = {
                "method": "across_fold_mean_sd",
                "delta_auc_mean": round(delta_mean, 6),
                "delta_auc_sd":   round(delta_sd, 6) if not np.isnan(delta_sd) else float("nan"),
                "delta_auc_per_fold": [round(d, 6) for d in per_fold_deltas],
                "delta_auc_weighted_mean": round(weighted_delta, 6),
                "n_folds_with_sig": len(sig_folds),
            }

    return {
        "fold_scheme":         base_scheme,
        "n_folds_requested":   n_folds,
        "n_folds_evaluated":   n_evaluated,
        "n_folds_skipped":     n_skipped,
        "purge_days":          purge_days,
        "feature_set":         FEATURE_SET_FLOOR,
        "fold_results":        fold_results,
        "auc_mean":            auc_mean,
        "auc_std":             auc_std,
        "auc_per_fold":        [round(a, 4) for a in aucs],
        "test_maps_total":     test_maps_total,
        "fold_scheme_summary": scheme_summary,
        "significance_pooled": significance_pooled,
        "skipped_folds":       skipped_folds,
    }


def evaluate_ceiling_walkforward_cv(
    map_features: pd.DataFrame,
    n_folds: int = 5,
    purge_days: float = 0,
    run_significance: bool = True,
    persist_as_baseline: bool = False,
    verbose: bool = True,
) -> dict:
    """Run walk-forward CV for the CEILING (GBDT) model on the SAME A2 folds.

    Parameters and return structure mirror evaluate_walkforward_cv EXACTLY (AC3).
    Per-fold: GBDT is fit on TRAIN only, scored on TEST (leakage-safe).
    Engine selection: lightgbm if available, else HistGradientBoostingClassifier.
    GBDT is seeded (random_state=42); results are reproducible (AC5).

    Parameters
    ----------
    map_features : pd.DataFrame
        Map-level frame with all _MULTI_FEATURE_COLS + win_label + match_datetime.
    n_folds, purge_days, run_significance, persist_as_baseline, verbose
        Same semantics as evaluate_walkforward_cv.

    Returns
    -------
    dict with same keys as evaluate_walkforward_cv, plus:
        feature_set : FEATURE_SET_CEILING
        gbdt_engine : 'lightgbm' or 'histgbm'
    """
    import warnings as _w
    from experiments.eval.significance import (
        load_baseline_preds,
        persist_baseline_preds,
        check_y_true_alignment,
        compare_to_baseline,
    )

    if persist_as_baseline is None:
        raise ValueError(
            "evaluate_ceiling_walkforward_cv: persist_as_baseline must be True or False."
        )

    base_scheme = _walkforward_fold_scheme(n_folds, purge_days)

    # Probe engine once; reuse across all folds
    engine_cache: list = []
    engine_name, _ = _probe_gbdt_engine()
    engine_cache = [engine_name, _]

    if verbose:
        print(f"\n  [Ceiling CV] Walk-forward CV (GBDT ceiling / {engine_name}): "
              f"K={n_folds}, purge_days={purge_days}")
        print(f"  [Ceiling CV] Fold scheme: {base_scheme}")

    fold_gen = make_walkforward_folds(map_features, n_folds=n_folds, purge_days=purge_days)

    fold_results = []
    skipped_folds = []
    scheme_summary = []

    for fold_data in fold_gen:
        fold_idx = fold_data["fold_idx"]
        train_df = fold_data["train_df"]
        test_df  = fold_data["test_df"]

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
            print(f"  [Ceiling CV] Fold {fold_idx}: n_train={fold_data['n_train']} "
                  f"n_test={fold_data['n_test']}")

        if fold_data["n_train"] == 0:
            _w.warn(f"Ceiling CV fold {fold_idx}: SKIP -- empty train.", stacklevel=1)
            skipped_folds.append({"fold_idx": fold_idx, "reason": "empty_train"})
            continue

        y_test_check = test_df["win_label"].values if len(test_df) > 0 else np.array([])
        if len(y_test_check) == 0 or len(np.unique(y_test_check)) < 2:
            _w.warn(f"Ceiling CV fold {fold_idx}: SKIP -- single-class test.", stacklevel=1)
            skipped_folds.append({"fold_idx": fold_idx, "reason": "degenerate_test_class"})
            continue

        y_train_check = train_df["win_label"].values
        if len(np.unique(y_train_check)) < 2:
            _w.warn(f"Ceiling CV fold {fold_idx}: SKIP -- single-class train.", stacklevel=1)
            skipped_folds.append({"fold_idx": fold_idx, "reason": "degenerate_train_class"})
            continue

        fold_metrics = evaluate_ceiling_outcome(train_df, test_df, _engine_cache=engine_cache)
        per_fold_scheme = _per_fold_scheme(base_scheme, fold_idx)

        fold_result = {
            "fold_idx":           fold_idx,
            "n_train":            fold_data["n_train"],
            "n_test":             fold_data["n_test"],
            "n_maps":             fold_metrics["test_maps"],
            "auc":                fold_metrics["auc"],
            "log_loss":           fold_metrics["log_loss"],
            "brier":              fold_metrics["brier"],
            "test_positive_rate": fold_metrics["test_positive_rate"],
            "fold_scheme_key":    per_fold_scheme,
            "y_test":             fold_metrics["y_test"],
            "prob":               fold_metrics["prob"],
            "gbdt_engine":        fold_metrics["gbdt_engine"],
        }

        if verbose:
            print(f"       -> Ceiling AUC={fold_metrics['auc']:.4f}  "
                  f"n_test={fold_metrics['test_maps']}  "
                  f"engine={fold_metrics['gbdt_engine']}")

        if run_significance:
            y_test_arr = fold_metrics["y_test"]
            prob_arr   = fold_metrics["prob"]
            if persist_as_baseline:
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
                        f"Ceiling CV fold {fold_idx}: paired CI DROPPED -- no baseline "
                        f"cache found for (config_hash={CONFIG_HASH!r}, "
                        f"fold_scheme={per_fold_scheme!r}). "
                        f"Ensure the baseline was persisted with the SAME n_folds and "
                        f"purge_days as this run (scheme mismatch silently drops the "
                        f"paired CI). Run evaluate_walkforward_cv with "
                        f"persist_as_baseline=True first.",
                        stacklevel=1,
                    )
                else:
                    y_base, prob_base = cached
                    if not check_y_true_alignment(y_base, y_test_arr):
                        fold_result["significance"] = None
                        fold_result["sig_note"] = "y_true_mismatch"
                    else:
                        sig = compare_to_baseline(prob_arr, prob_base, y_test_arr)
                        fold_result["significance"] = sig
                        fold_result["sig_note"] = "ok"
                        if verbose:
                            s = sig["summary"]
                            print(f"       [Ceiling Sig fold {fold_idx}] "
                                  f"delta-AUC={s['delta_auc']:+.4f}  "
                                  f"95%CI=[{s['ci_lo']:+.4f},{s['ci_hi']:+.4f}]")

        fold_results.append(fold_result)

    n_evaluated = len(fold_results)
    n_skipped   = len(skipped_folds)

    if n_evaluated == 0:
        _w.warn("evaluate_ceiling_walkforward_cv: ALL folds skipped.", stacklevel=1)
        return {
            "fold_scheme": base_scheme, "n_folds_requested": n_folds,
            "n_folds_evaluated": 0, "n_folds_skipped": n_skipped,
            "purge_days": purge_days, "feature_set": FEATURE_SET_CEILING,
            "gbdt_engine": engine_name, "fold_results": fold_results,
            "auc_mean": float("nan"), "auc_std": float("nan"), "auc_per_fold": [],
            "test_maps_total": 0, "fold_scheme_summary": scheme_summary,
            "significance_pooled": None, "skipped_folds": skipped_folds,
        }

    aucs = [r["auc"] for r in fold_results]
    auc_mean = float(np.mean(aucs))
    auc_std  = float(np.std(aucs, ddof=1)) if len(aucs) > 1 else float("nan")
    test_maps_total = sum(r["n_maps"] for r in fold_results)

    if verbose:
        print(f"\n  [Ceiling CV] AGGREGATE: AUC mean={auc_mean:.4f}  SD={auc_std:.4f}  "
              f"(evaluated={n_evaluated}, skipped={n_skipped})")

    significance_pooled = None
    if run_significance:
        sig_folds = [r for r in fold_results if r.get("sig_note") == "ok"]
        if sig_folds:
            per_fold_deltas = [r["significance"]["summary"]["delta_auc"] for r in sig_folds]
            delta_mean = float(np.mean(per_fold_deltas))
            delta_sd   = float(np.std(per_fold_deltas, ddof=1)) if len(per_fold_deltas) > 1 else float("nan")
            test_sizes = [r["n_maps"] for r in sig_folds]
            total_size = sum(test_sizes)
            weighted_delta = sum(d * s for d, s in zip(per_fold_deltas, test_sizes)) / total_size
            significance_pooled = {
                "method": "across_fold_mean_sd",
                "delta_auc_mean": round(delta_mean, 6),
                "delta_auc_sd":   round(delta_sd, 6) if not np.isnan(delta_sd) else float("nan"),
                "delta_auc_per_fold": [round(d, 6) for d in per_fold_deltas],
                "delta_auc_weighted_mean": round(weighted_delta, 6),
                "n_folds_with_sig": len(sig_folds),
            }

    return {
        "fold_scheme":         base_scheme,
        "n_folds_requested":   n_folds,
        "n_folds_evaluated":   n_evaluated,
        "n_folds_skipped":     n_skipped,
        "purge_days":          purge_days,
        "feature_set":         FEATURE_SET_CEILING,
        "gbdt_engine":         engine_name,
        "fold_results":        fold_results,
        "auc_mean":            auc_mean,
        "auc_std":             auc_std,
        "auc_per_fold":        [round(a, 4) for a in aucs],
        "test_maps_total":     test_maps_total,
        "fold_scheme_summary": scheme_summary,
        "significance_pooled": significance_pooled,
        "skipped_folds":       skipped_folds,
    }


def compute_bracket_summary(
    candidate_aucs: "dict[str, float]",
    floor_auc: float,
    ceiling_auc: float,
    floor_auc_std: "float | None" = None,
    ceiling_auc_std: "float | None" = None,
) -> dict:
    """Compute gap-closed fraction for each candidate and flag floor-failures.

    Formula (AC4):
        gap_fraction = (cand_auc - floor_auc) / (ceiling_auc - floor_auc)

    Guards:
      - ceiling_auc <= floor_auc: returns gap_fraction=NaN + 'ceiling_at_or_below_floor' flag.
        This is a data quality signal (tiny dataset, noisy AUC) not a normal state.
      - cand_auc <= floor_auc: flags 'failed_to_beat_floor' in the per-candidate result.
        Major finding if the rating baseline fails this: the rating adds nothing over
        a free public HLTV number.

    Parameters
    ----------
    candidate_aucs : dict mapping candidate name -> CV mean AUC.
    floor_auc : float -- floor model CV mean AUC.
    ceiling_auc : float -- ceiling model CV mean AUC.
    floor_auc_std : float or None -- floor CV AUC std (for display).
    ceiling_auc_std : float or None -- ceiling CV AUC std (for display).

    Returns
    -------
    dict with keys:
        floor_auc : float
        floor_auc_std : float or None
        ceiling_auc : float
        ceiling_auc_std : float or None
        gap : float -- ceiling_auc - floor_auc
        ceiling_at_or_below_floor : bool
        candidates : dict -- per-candidate {auc, gap_fraction, failed_to_beat_floor}
    """
    import warnings as _w

    gap = ceiling_auc - floor_auc
    ceiling_at_or_below_floor = gap <= 0.0

    if ceiling_at_or_below_floor:
        _w.warn(
            f"compute_bracket_summary: ceiling_auc ({ceiling_auc:.4f}) <= "
            f"floor_auc ({floor_auc:.4f}). "
            f"gap_fraction will be NaN for all candidates. "
            f"This may indicate insufficient data or noisy AUC estimates.",
            stacklevel=2,
        )

    per_cand = {}
    for name, auc in candidate_aucs.items():
        if ceiling_at_or_below_floor or np.isnan(auc) or np.isnan(floor_auc) or np.isnan(ceiling_auc):
            gap_fraction = float("nan")
        else:
            gap_fraction = (auc - floor_auc) / gap

        failed = (not np.isnan(auc)) and (not np.isnan(floor_auc)) and (auc <= floor_auc)

        per_cand[name] = {
            "auc": auc,
            "gap_fraction": round(gap_fraction, 4) if not np.isnan(gap_fraction) else float("nan"),
            "failed_to_beat_floor": failed,
        }

        if failed:
            _w.warn(
                f"compute_bracket_summary: candidate '{name}' AUC={auc:.4f} does NOT beat "
                f"floor_auc={floor_auc:.4f}. "
                f"MAJOR FINDING: the rating adds no predictive value over a free HLTV rank number. "
                f"Investigate rating design before graduation.",
                stacklevel=2,
            )

    return {
        "floor_auc":               floor_auc,
        "floor_auc_std":           floor_auc_std,
        "ceiling_auc":             ceiling_auc,
        "ceiling_auc_std":         ceiling_auc_std,
        "gap":                     round(gap, 6),
        "ceiling_at_or_below_floor": ceiling_at_or_below_floor,
        "candidates":              per_cand,
    }


def run_bracket_comparison(
    map_features: pd.DataFrame,
    n_folds: int = 5,
    purge_days: float = 0,
    verbose: bool = True,
    candidate_aucs: "dict | None" = None,
) -> dict:
    """Overnight helper: run floor + ceiling + baseline on the same folds + print bracket summary.

    This is the COMMITTED overnight execution entry point for A3.
    Call after the baseline predictions cache has been populated (run evaluate_backtest
    with persist_as_baseline=True first).

    Does NOT connect to a database -- map_features must be pre-built by the caller.
    The floor is chained directly from build_map_outcome_features output (team IDs are
    now retained in that frame, so no manual re-injection is needed):
        mf = build_map_outcome_features(asof_overall, player_map, map_outcomes)
        mf = build_floor_rank_diff(mf, rankings_df)
        result = run_bracket_comparison(mf, candidate_aucs={"baseline": baseline_auc})

    Parameters
    ----------
    map_features : pd.DataFrame
        Full map-level features with ALL of: rank_diff, _MULTI_FEATURE_COLS,
        rating_diff, win_label, match_datetime.
        Build via: mf = build_map_outcome_features(asof_overall, player_map, map_outcomes)
                   mf = build_floor_rank_diff(mf, rankings_df)
        (build_map_outcome_features now retains team_a_hltv_id / team_b_hltv_id, so
        build_floor_rank_diff can be chained directly without caller re-injection.)
    n_folds : int
        CV folds (default 5, matching baseline).
    purge_days : float
        Purge gap (default 0, matching baseline).
    verbose : bool
        Print progress.
    candidate_aucs : dict or None
        Mapping of candidate name -> CV mean AUC for compute_bracket_summary.
        Example: {"baseline": baseline_cv["auc_mean"]}
        When provided, compute_bracket_summary fires the floor>=baseline warning if
        any candidate fails to beat the floor.  If None, no candidates are evaluated
        (the bracket shows floor/ceiling gap only, without the failed_to_beat_floor check).

    Returns
    -------
    dict with keys:
        floor_cv    : dict -- evaluate_floor_walkforward_cv result
        ceiling_cv  : dict -- evaluate_ceiling_walkforward_cv result
        bracket     : dict -- compute_bracket_summary result
    """
    if verbose:
        print("=" * 70)
        print("  Floor + Ceiling bracket comparison")
        print(f"  n_folds={n_folds}  purge_days={purge_days}")
        print("=" * 70)

    if verbose:
        print("\n[1/2] Running FLOOR model (rank-diff only) ...")
    floor_cv = evaluate_floor_walkforward_cv(
        map_features,
        n_folds=n_folds,
        purge_days=purge_days,
        run_significance=True,
        persist_as_baseline=False,
        verbose=verbose,
    )

    if verbose:
        print("\n[2/2] Running CEILING model (GBDT on full A5 features) ...")
    ceiling_cv = evaluate_ceiling_walkforward_cv(
        map_features,
        n_folds=n_folds,
        purge_days=purge_days,
        run_significance=True,
        persist_as_baseline=False,
        verbose=verbose,
    )

    floor_auc   = floor_cv["auc_mean"]
    ceiling_auc = ceiling_cv["auc_mean"]
    floor_std   = floor_cv.get("auc_std")
    ceiling_std = ceiling_cv.get("auc_std")

    # Forward candidate_aucs (e.g. {"baseline": baseline_cv["auc_mean"]}) so that
    # the floor>=baseline warning fires through this committed runner.
    # When candidate_aucs is None, default to {} (gap reported, no candidate check).
    effective_candidates = candidate_aucs if candidate_aucs is not None else {}

    bracket = compute_bracket_summary(
        candidate_aucs=effective_candidates,
        floor_auc=floor_auc,
        ceiling_auc=ceiling_auc,
        floor_auc_std=floor_std,
        ceiling_auc_std=ceiling_std,
    )

    if verbose:
        print("\n" + "=" * 70)
        print("  A3 BRACKET SUMMARY")
        print("=" * 70)
        print(f"  Floor  AUC (rank-diff): {floor_auc:.4f}  +/- {floor_std:.4f}")
        print(f"  Ceiling AUC (GBDT):     {ceiling_auc:.4f}  +/- {ceiling_std:.4f}")
        print(f"  Gap (ceiling - floor):  {bracket['gap']:+.4f}")
        if bracket["ceiling_at_or_below_floor"]:
            print("  WARNING: ceiling <= floor -- gap_fraction undefined.")
        print("=" * 70)

    return {
        "floor_cv":   floor_cv,
        "ceiling_cv": ceiling_cv,
        "bracket":    bracket,
    }
