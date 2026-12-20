"""
experiments/eval/backtest/report.py
====================================
RESULTS.md rendering and the top-level backtest orchestrators
(evaluate_backtest, run_feature_set_comparison).

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

import pathlib
import warnings
from typing import Optional

import numpy as np
import pandas as pd

from experiments.eval.backtest.constants import (
    CONFIG_HASH,
    CONFIG_HASH_SHORT,
    FEATURE_SET_SINGLE,
    FEATURE_SET_MULTI,
)
from experiments.eval.backtest.data import (
    load_history,
    load_map_outcomes,
    load_player_map_membership,
)
from experiments.eval.backtest.asof import compute_asof_ratings, make_temporal_split
from experiments.eval.backtest.models import (
    build_map_outcome_features,
    evaluate_map_outcome,
    build_player_match_outcomes,
    build_player_centric_features,
    purged_player_centric_split,
    evaluate_player_centric_validity,
    build_next_match_features,
    evaluate_next_match_performance,
    compute_stability_metrics,
    compute_tier_composition,
)
from experiments.eval.backtest.cv import evaluate_walkforward_cv, _walkforward_fold_scheme

# NOTE: one extra .parent vs. the pre-split location, because
# this module now lives one directory deeper (experiments/eval/backtest/ vs.
# the original experiments/eval/predictive_backtest.py) -- resolves to the
# IDENTICAL experiments/eval/RESULTS.md path as before the split.
RESULTS_PATH = pathlib.Path(__file__).parent.parent / "RESULTS.md"


def evaluate_backtest(
    history: Optional[pd.DataFrame] = None,
    duckdb_con=None,
    train_frac: float = 0.80,
    candidate_label: Optional[str] = None,
    verbose: bool = True,
    injected_overall: Optional[pd.DataFrame] = None,
    run_significance: bool = True,
    fold_scheme: str = "single_8020",
    persist_as_baseline: Optional[bool] = None,
    # Walk-forward CV parameters (opt-in; default None = single 80/20 split)
    n_folds: Optional[int] = None,
    purge_days: float = 0,
    # Feature set selector (opt-in; default = single arm for backward compat)
    feature_set: str = FEATURE_SET_SINGLE,
) -> dict:
    """Run the full predictive-validity backtest.

    Parameters
    ----------
    history : pd.DataFrame, optional
        Pre-loaded history DataFrame (same schema as load_history()).
        If None, loads from cs_platform.
    duckdb_con : duckdb connection, optional
        Pre-opened DuckDB connection. If None, opens one via duckdb_access.connect().
    train_frac : float
        Fraction of unique match_datetimes to use as training set.
    candidate_label : str, optional
        Label for the RESULTS.md row. Defaults to 'baseline (config_hash {hash_short})'.
    verbose : bool
        Print results to stdout.
    injected_overall : pd.DataFrame, optional
        If provided, this DataFrame replaces the view-based overall component rows
        for the backtest.  Must have columns (player_steam_id, match_id,
        match_datetime, mu, sigma, dashboard_rating, dashboard_uncertainty,
        history_depth, is_provisional, config_hash) with component implicitly
        'overall'.  When supplied, the ``history`` param still controls stability
        and tier metrics (which need all components); the as-of rating computation
        for the map-outcome task uses the injected frame instead.

        Defaults to None → uses the 'overall' rows already present in ``history``
        (the view-based baseline behaviour, byte-identical to the original baseline).
    run_significance : bool
        If True (default), persist baseline predictions on the first (baseline) run
        and compare each subsequent candidate against them via paired bootstrap +
        DeLong.  Set False to suppress (e.g. fast smoke-tests).
    fold_scheme : str
        Cache-key dimension for the baseline predictions file; default "single_8020".
        Walk-forward CV extends this with "walkfwd_<k>fold" — additive, not a rewrite.
    persist_as_baseline : bool | None
        Controls whether this run persists its predictions as the baseline cache.

        - None (default): infer conservatively — persist only when candidate_label
          is None AND injected_overall is None (the canonical bare overnight baseline
          call).  This is the safest default.
        - True: always persist as the baseline.  Raises ValueError if
          injected_overall is not None (injected runs must never become the baseline).
        - False: always treat as a candidate run.  Requires the baseline cache to
          exist; if absent, prints a LOUD warning and skips the comparison.

        The canonical overnight baseline command is::

            evaluate_backtest(run_significance=True)  # bare call, label=None

        which persists the cache.  All labeled or injected runs are candidates:

            evaluate_backtest(candidate_label="myexp", injected_overall=df)

        To force a non-default baseline (e.g. re-cache after data refresh)::

            evaluate_backtest(persist_as_baseline=True, run_significance=True)

    n_folds : int | None
        Number of walk-forward CV folds.  Default None -> single 80/20 split
        (backward-compatible with all existing callers).  When set (recommended >=4,
        default suggested value = 5), activates walk-forward expanding-window CV via
        ``make_walkforward_folds`` and ``evaluate_walkforward_cv``.

        The ``fold_scheme`` parameter is IGNORED when n_folds is set; the scheme is
        derived automatically as ``walkfwd_k{n_folds}_p{purge_days}d``.

        Existing callers that do not pass n_folds receive identical results.

    purge_days : float
        purge/embargo gap in days between train and test windows of each fold.
        Default 0 (no purge -- boundary is still asserted clean via leakage assertion).
        Only used when n_folds is set.

        Example CV invocations::

            # CV baseline (5 folds, no purge) -- persists per-fold baseline preds
            evaluate_backtest(n_folds=5)

            # CV candidate run
            evaluate_backtest(n_folds=5, candidate_label="myexp", injected_overall=df)

            # CV with 2-day purge gap
            evaluate_backtest(n_folds=5, purge_days=2)

    feature_set : str
        Which feature set to use for map-outcome prediction.

        ``"single"`` (default, AC5 control arm)
            Uses only ``rating_diff`` (plain mean-mu diff).  Numerically
            equivalent (<=1e-14) to the earlier mean-mu baseline.  ALL existing callers
            that do not pass this parameter remain on the single arm -- no behavior
            change for them.

        ``"multi"`` (multi-feature set, AC3)
            Uses precision-weighted mu diff, team mu spread/max/min, sigma-aware
            uncertainty, and the Elo/BT expected-score feature.  Use this to run
            the multi arm in overnight batch or via ``run_feature_set_comparison``.

        Example multi-arm invocations::

            # Multi-arm single-fold
            evaluate_backtest(feature_set='multi', n_folds=5, run_significance=True,
                              persist_as_baseline=False)

            # Use run_feature_set_comparison() for the full single-vs-multi paired CI run.

    Returns
    -------
    dict with all computed metrics.  If run_significance is True and baseline
    predictions are available, also includes 'significance' key with the full
    compare_to_baseline result dict.

    When n_folds is set, also includes 'cv_results' key with the full dict from
    evaluate_walkforward_cv (fold-by-fold AUCs, mean/SD, pooled significance, etc.).
    The top-level 'auc' key reports the CV mean AUC (not a single-fold AUC), and
    'fold_scheme' reflects the CV scheme string.
    """
    from player_strength_rating.duckdb_access import connect as duckdb_connect

    # ── Argument validation (before any data loading) ─────────────────────────
    if persist_as_baseline is True and injected_overall is not None:
        raise ValueError(
            "persist_as_baseline=True is not allowed when injected_overall is provided. "
            "Injected-variant runs must never overwrite the baseline cache."
        )

    _label_was_none = candidate_label is None
    if candidate_label is None:
        candidate_label = f"baseline (config_hash {CONFIG_HASH_SHORT}...)"

    # ── Load data ─────────────────────────────────────────────────────────────
    if verbose:
        print("=" * 70)
        print(f"  Predictive-Validity Backtest - {candidate_label}")
        print("=" * 70)
        print("[1/6] Loading rating history from cs_platform...")

    if history is None:
        history = load_history()

    if verbose:
        print(
            f"      Loaded {len(history):,} rows | "
            f"{history['player_steam_id'].nunique():,} players | "
            f"{history['match_id'].nunique():,} matches | "
            f"components: {sorted(history['component'].unique())}"
        )

    # ── Compute as-of ratings ─────────────────────────────────────────────────
    if verbose:
        print("[2/6] Computing as-of ratings (strict prior leakage guard)...")

    # If caller injected a custom overall board, splice it into the history for
    # the as-of computation.  We replace 'overall' rows in the view-based history
    # with the injected frame (which must carry the same schema columns).
    if injected_overall is not None:
        # Remove any existing 'overall' rows from the view-based history
        history_for_asof = history[history["component"] != "overall"].copy()
        # Stamp the component column and concatenate
        inj = injected_overall.copy()
        inj["component"] = "overall"
        # Ensure required columns present with correct dtypes
        for col in ["mu", "sigma", "dashboard_rating", "dashboard_uncertainty",
                    "history_depth", "is_provisional"]:
            if col not in inj.columns:
                raise ValueError(
                    f"injected_overall is missing required column '{col}'"
                )
        inj["match_id"] = inj["match_id"].astype(str)
        inj["player_steam_id"] = inj["player_steam_id"].astype(str)
        inj["match_datetime"] = pd.to_datetime(inj["match_datetime"], utc=True)
        history_for_asof = pd.concat([history_for_asof, inj], ignore_index=True)
    else:
        history_for_asof = history

    asof_df = compute_asof_ratings(history_for_asof)

    overall_asof = asof_df[asof_df["component"] == "overall"].copy()
    coldstart_rate = overall_asof["asof_is_coldstart"].mean()
    if verbose:
        print(
            f"      As-of overall rows: {len(overall_asof):,} | "
            f"cold-start rate: {coldstart_rate:.1%}"
        )

    # ── Load gold data ─────────────────────────────────────────────────────────
    if verbose:
        print("[3/6] Loading gold map outcomes and player-team memberships...")

    if duckdb_con is None:
        duckdb_con = duckdb_connect()

    map_outcomes = load_map_outcomes(duckdb_con)
    player_map = load_player_map_membership(duckdb_con)

    if verbose:
        print(
            f"      Map outcomes: {len(map_outcomes):,} team-map rows | "
            f"distinct maps: {map_outcomes.groupby(['match_id','map_partition']).ngroups:,}"
        )

    # ── Target (a): map outcome prediction ────────────────────────────────────
    if verbose:
        print("[4/6] Building map-outcome features and running logistic regression...")

    map_features = build_map_outcome_features(overall_asof, player_map, map_outcomes)

    if verbose:
        print(f"      Feature rows (maps with both teams): {len(map_features):,}")

    # -- Branch on single-fold vs walk-forward CV ----------------------
    cv_results = None
    significance_result = None

    if n_folds is not None:
        # -- Walk-forward CV path (opt-in) ---------------------------------
        # Derive the fold_scheme from n_folds + purge_days (overrides the
        # fold_scheme parameter so (K, purge) config is always baked in).
        cv_fold_scheme = _walkforward_fold_scheme(n_folds, purge_days)

        # Resolve persist_as_baseline for CV folds
        # NOTE: _label_was_none is captured BEFORE the default label is assigned above;
        # using candidate_label here would always be False (the default was already set).
        from experiments.eval.significance import _infer_is_baseline
        # persist_as_baseline=True + injected_overall validation done at top of function.
        # Infer baseline vs candidate for CV using the shared pure helper.
        cv_persist = _infer_is_baseline(
            persist_as_baseline,
            injected_overall_is_none=(injected_overall is None),
            label_was_none=_label_was_none,
        )

        cv_results = evaluate_walkforward_cv(
            map_features,
            n_folds=n_folds,
            purge_days=purge_days,
            run_significance=run_significance,
            persist_as_baseline=cv_persist,
            verbose=verbose,
            feature_set=feature_set,  # Forward multi/single arm to each fold
        )

        # Map CV aggregate metrics to the outcome_metrics interface so the
        # rest of the function (target b, results assembly) stays unchanged.
        # For multi-fold CV the "auc" is the mean AUC; per-fold detail in cv_results.
        # We synthesize a pseudo outcome_metrics from the CV aggregate.
        outcome_metrics = {
            "auc":               cv_results["auc_mean"],
            # For log_loss and brier we report the mean across non-skipped folds
            "log_loss":          float(np.mean([r["log_loss"] for r in cv_results["fold_results"]])) if cv_results["fold_results"] else float("nan"),
            "brier":             float(np.mean([r["brier"]    for r in cv_results["fold_results"]])) if cv_results["fold_results"] else float("nan"),
            "test_maps":         cv_results["test_maps_total"],
            "test_positive_rate": float(np.mean([r["test_positive_rate"] for r in cv_results["fold_results"]])) if cv_results["fold_results"] else float("nan"),
            "y_test":            None,  # multi-fold: no single array; significance handled in cv_results
            "prob":              None,
        }
        # cutoff_dt_map for RESULTS.md: use the test start of the LAST fold
        if cv_results["fold_scheme_summary"]:
            last_fold_summary = cv_results["fold_scheme_summary"][-1]
            import pandas as _pd
            cutoff_dt_map = _pd.Timestamp(last_fold_summary["test_end"])
        else:
            # Fallback: compute single-fold cutoff for results display
            _, _, cutoff_dt_map = make_temporal_split(map_features, train_frac)

        # For pooled significance, surface the pooled result as significance_result
        if run_significance and cv_results.get("significance_pooled"):
            significance_result = cv_results["significance_pooled"]

        # fold_scheme for cache is the CV scheme (not the param)
        fold_scheme = cv_fold_scheme

        if verbose:
            print(
                f"\n  [Target a CV] MAP OUTCOME (CV: K={n_folds}, purge={purge_days}d):"
            )
            print(f"      AUC mean:   {outcome_metrics['auc']:.4f}  "
                  f"SD={cv_results['auc_std']:.4f}  "
                  f"(folds: {cv_results['n_folds_evaluated']} evaluated, "
                  f"{cv_results['n_folds_skipped']} skipped)")
            print(f"      Per-fold AUCs: {cv_results['auc_per_fold']}")
            print(f"      Log-loss mean: {outcome_metrics['log_loss']:.4f}")
            print(f"      Brier mean:    {outcome_metrics['brier']:.4f}")
            print(f"      Total test maps: {outcome_metrics['test_maps']}")

    else:
        # -- Single 80/20 split path (DEFAULT; backward-compatible) ---------------
        map_train, map_test, cutoff_dt_map = make_temporal_split(map_features, train_frac)
        if verbose:
            print(
                f"      Train maps: {len(map_train):,} (up to {cutoff_dt_map.date()}) | "
                f"Test maps: {len(map_test):,}"
            )

        outcome_metrics = evaluate_map_outcome(
            map_train, map_test, feature_set=feature_set  # Forward arm
        )

        if verbose:
            print(
                f"\n  [Target a] MAP OUTCOME (held-out {outcome_metrics['test_maps']} maps):"
            )
            print(f"      AUC:       {outcome_metrics['auc']:.4f}")
            print(f"      Log-loss:  {outcome_metrics['log_loss']:.4f}")
            print(f"      Brier:     {outcome_metrics['brier']:.4f}")
            print(f"      Positive rate: {outcome_metrics['test_positive_rate']:.1%}")

        # -- Paired significance test (AC2-AC5, single-fold) ----------------------
        if run_significance:
            from experiments.eval.significance import (
                load_baseline_preds,
                persist_baseline_preds,
                check_y_true_alignment,
                compare_to_baseline,
                format_comparison,
                _infer_is_baseline,
            )
            y_test_arr = outcome_metrics["y_test"]
            prob_arr = outcome_metrics["prob"]

            # Resolve whether this run is the baseline or a candidate.
            # M3: use explicit persist_as_baseline parameter instead of label-prefix heuristic.
            # None -> infer conservatively: baseline only when bare call (no label, no injection).
            # NOTE: _label_was_none is captured BEFORE the default label is assigned above;
            # using candidate_label here would always be False (the default was already set).
            # NOTE: persist_as_baseline=True + injected_overall validation is done at the top of
            # the function (before any data loading), so no guard is needed here.
            _is_baseline = _infer_is_baseline(
                persist_as_baseline,
                injected_overall_is_none=(injected_overall is None),
                label_was_none=_label_was_none,
            )

            if _is_baseline:
                # Persist the baseline predictions (no-op if already cached;
                # stale-cache warning printed by persist_baseline_preds if fingerprint differs).
                cache_path = persist_baseline_preds(
                    CONFIG_HASH, y_test_arr, prob_arr, fold_scheme=fold_scheme,
                )
                if verbose:
                    print(
                        f"\n  [Significance] Baseline predictions persisted -> {cache_path}"
                    )
                    print(f"  [Significance] Baseline AUC = {outcome_metrics['auc']:.4f}")
                    print(f"  [Significance] (Run a candidate to see delta-AUC + CI vs baseline)")

            else:
                # M2: Candidate run -- use load_baseline_preds (returns None when absent).
                # NEVER call ensure_baseline_preds here: the candidate path must not
                # generate baseline preds from its own predictions.
                cached = load_baseline_preds(CONFIG_HASH, fold_scheme=fold_scheme)
                if cached is None:
                    warnings.warn(
                        f"[Significance] fold_scheme={fold_scheme!r}: baseline predictions "
                        f"cache absent -- paired comparison SKIPPED. "
                        "Run the bare baseline first: evaluate_backtest(run_significance=True) "
                        "or evaluate_backtest(persist_as_baseline=True).",
                        stacklevel=2,
                    )
                    if verbose:
                        print(
                            "\n  [Significance] WARNING: baseline predictions not cached yet. "
                            "Run the bare baseline first: evaluate_backtest(run_significance=True) "
                            "or evaluate_backtest(persist_as_baseline=True). Skipping comparison."
                        )
                else:
                    y_base, prob_base = cached
                    # Safety: lengths must match (same test rows)
                    if len(y_base) != len(y_test_arr):
                        warnings.warn(
                            f"[Significance] fold_scheme={fold_scheme!r}: cached baseline has "
                            f"{len(y_base)} rows but current test has {len(y_test_arr)} rows -- "
                            f"y_true mismatch, paired comparison SKIPPED. "
                            f"Regen baseline cache by deleting tmp/baseline_preds/ and re-running "
                            f"the baseline backtest.",
                            stacklevel=2,
                        )
                        if verbose:
                            print(
                                f"\n  [Significance] WARNING: cached baseline has {len(y_base)} rows "
                                f"but current test has {len(y_test_arr)} rows -- skipping comparison. "
                                f"Regen baseline cache by deleting tmp/baseline_preds/ and re-running "
                                f"the baseline backtest."
                            )
                    # M1: hard gate -- verify y_true is byte-identical, not just same length.
                    # Same length with different rows = wrong paired comparison.
                    elif not check_y_true_alignment(y_base, y_test_arr):
                        warnings.warn(
                            f"[Significance] fold_scheme={fold_scheme!r}: cached baseline y_true "
                            f"does NOT match current test y_true (same length={len(y_base)} but "
                            f"different rows) -- y_true mismatch, paired comparison SKIPPED. "
                            f"The test split has changed since the baseline was cached. "
                            f"Delete tmp/baseline_preds/ and re-run the baseline backtest.",
                            stacklevel=2,
                        )
                        if verbose:
                            print(
                                f"\n  [Significance] WARNING: cached baseline y_true does NOT match "
                                f"current test y_true (same length={len(y_base)} but different rows). "
                                f"The test split has changed since the baseline was cached. "
                                f"Delete tmp/baseline_preds/ and re-run the baseline backtest."
                            )
                    else:
                        significance_result = compare_to_baseline(
                            prob_arr, prob_base, y_test_arr
                        )
                        if verbose:
                            print(
                                "\n" + format_comparison(
                                    significance_result, candidate_label=candidate_label
                                )
                            )

    # ── Target (b): next-match performance ────────────────────────────────────
    # SECONDARY VALIDITY METRIC (A4 / M3): the HEADLINE secondary is now the
    # player-centric, held-out, RAW-observed next-match team-win validity (see the
    # A4 section above).  The old "predict next dashboard_rating" + "innovation
    # correlation" signals are retained ONLY as labeled legacy diagnostics; they are
    # tautological / inverted and MUST NOT be used as a graduation objective.
    if verbose:
        print("\n[5/6] Computing player-centric next-match VALIDITY metric (A4/M3, secondary)...")

    # Build the candidate-INVARIANT raw observed per-(player, match) team-win fact
    # from gold (map_outcomes + player_map already loaded above) and join it to the
    # as-of rating predictor for the player's NEXT match (M+1).
    player_match_outcomes = build_player_match_outcomes(player_map, map_outcomes)
    pc_df = build_player_centric_features(
        asof_df, player_match_outcomes, component="overall"
    )

    # A2 purge gap: split on predictor (M) datetime; purge any train predictor-match
    # whose target (M+1) lands within purge_days of the cutoff.  purge_days defaults
    # to the same value used for the map-outcome CV; even at 0 it removes targets
    # that cross the boundary (the genuine M->M+1 leak this task fixes).
    pc_train, pc_test, pc_cutoff_dt, pc_n_purged = purged_player_centric_split(
        pc_df, train_frac=train_frac, purge_days=purge_days,
    )

    pc_metrics = evaluate_player_centric_validity(pc_train, pc_test)

    # SECONDARY paired CI: the y_test label (target_team_win at M+1) is
    # candidate-invariant, so the cached baseline y_true is byte-identical to every
    # candidate's y_test -> check_y_true_alignment PASSES and the paired test runs
    # (the previous innovation-based attempt silently no-op'd here).  The secondary
    # baseline cache uses a DISTINCT fold_scheme key so it never collides with the
    # primary map-outcome cache.
    pc_significance_result = None
    if run_significance and pc_metrics["test_observations"] > 0 and not np.isnan(pc_metrics["auc"]):
        from experiments.eval.significance import (
            persist_baseline_preds as _persist_pc,
            load_baseline_preds as _load_pc,
            check_y_true_alignment as _align_pc,
            compare_to_baseline as _compare_pc,
            format_comparison as _fmt_pc,
            _infer_is_baseline as _infer_pc,
        )
        pc_fold_scheme = "player_centric__" + fold_scheme
        pc_y = pc_metrics["y_test"].astype(np.int8)
        pc_prob = pc_metrics["prob"].astype(np.float64)
        pc_is_baseline = _infer_pc(
            persist_as_baseline,
            injected_overall_is_none=(injected_overall is None),
            label_was_none=_label_was_none,
        )
        if pc_is_baseline:
            _pc_path = _persist_pc(CONFIG_HASH, pc_y, pc_prob, fold_scheme=pc_fold_scheme)
            if verbose:
                print("  [Sig/A4] Player-centric baseline preds persisted -> " + str(_pc_path))
        else:
            _pc_cached = _load_pc(CONFIG_HASH, fold_scheme=pc_fold_scheme)
            if _pc_cached is None:
                warnings.warn(
                    "[Sig/A4] fold_scheme=" + repr(pc_fold_scheme) + ": player-centric "
                    "baseline cache absent -- paired comparison SKIPPED. Run the bare "
                    "baseline first.",
                    stacklevel=2,
                )
            else:
                _pc_yb, _pc_pb = _pc_cached
                if len(_pc_yb) != len(pc_y):
                    warnings.warn(
                        "[Sig/A4] player-centric baseline has " + str(len(_pc_yb))
                        + " rows but current test has " + str(len(pc_y))
                        + " rows -- paired comparison SKIPPED.",
                        stacklevel=2,
                    )
                elif not _align_pc(_pc_yb, pc_y):
                    warnings.warn(
                        "[Sig/A4] player-centric baseline y_true does NOT match current "
                        "test y_true -- paired comparison SKIPPED. (Label should be "
                        "candidate-invariant; a mismatch means the gold outcome set "
                        "changed -- delete tmp/baseline_preds/ and re-run the baseline.)",
                        stacklevel=2,
                    )
                else:
                    pc_significance_result = _compare_pc(pc_prob, _pc_pb, pc_y)
                    if verbose:
                        print("\n" + _fmt_pc(pc_significance_result, candidate_label=candidate_label))

    if verbose:
        _auc_disp = pc_metrics["auc"]
        print(
            "\n  [Target b / A4] PLAYER-CENTRIC VALIDITY (held-out "
            + str(pc_metrics["test_observations"]) + " player-matches, purged="
            + str(pc_n_purged) + "):"
        )
        print("  HEADLINE SECONDARY - does the as-of rating predict the player's RAW")
        print("  observed NEXT-match team WIN (gold rounds_won; candidate-invariant; NOT a rating output)?")
        if np.isnan(_auc_disp):
            print("      AUC: n/a (degenerate split)")
        else:
            print(f"      AUC(asof_mu -> next team_win): {_auc_disp:.4f}  "
                  f"(>0.5 = valid signal; near-1.0 would signal residual circularity)")
            print(f"      Spearman(asof_mu, next team_win): {pc_metrics['spearman_corr']:+.4f} "
                  f"(p={pc_metrics['spearman_p']:.3e})")
        if pc_cutoff_dt is not None:
            print(f"      Split cutoff (predictor M): {pc_cutoff_dt.date()} | purge_days={purge_days}")

    # ── Legacy next-match diagnostics (DEMOTED; tautological/inverted) ─────────
    nextmatch_df = build_next_match_features(asof_df, component="overall")

    # Temporal split via make_temporal_split (no inline duplication)
    nm_train, nm_test, cutoff_dt_nm = make_temporal_split(nextmatch_df, train_frac)

    nextmatch_metrics = evaluate_next_match_performance(nm_train, nm_test)

    if verbose:
        print(
            f"\n  [Legacy diagnostics] NEXT-MATCH RATING PERSISTENCE (held-out "
            f"{nextmatch_metrics['test_observations']} obs) -- DEMOTED, do NOT graduate on these:"
        )
        print(f"    (tautological) predict NEXT match's dashboard_rating (dominated by mu autocorr ~0.9):")
        print(f"      Spearman(pred, next_dashboard_rating): {nextmatch_metrics['spearman_corr_next_dr']:+.4f} "
              f"(p={nextmatch_metrics['spearman_p_next_dr']:.3e})")
        print(f"      MAE(next_dashboard_rating):            {nextmatch_metrics['mae_next_dr']:.4f}")
        print(f"    (inverted/mean-reverting) innovation correlation -- a positive number does NOT mean validity:")
        print(f"      Spearman(asof_mu, next_innovation_z): {nextmatch_metrics['spearman_corr_asof_vs_next_innovation']:+.4f} "
              f"(p={nextmatch_metrics['spearman_p_next_innovation']:.3e})")

    # ── E0.2: Stability ────────────────────────────────────────────────────────
    if verbose:
        print("\n[6/6] E0.2 stability metrics (volatility + churn)...")

    stability = compute_stability_metrics(history)

    if verbose:
        print(f"  [E0.2] STABILITY:")
        print(f"      Median player mu-delta std:  {stability['median_player_volatility_mu']:.4f}")
        print(f"      Mean player mu-delta std:    {stability['mean_player_volatility_mu']:.4f}")
        print(f"      P90 player mu-delta std:     {stability['p90_player_volatility_mu']:.4f}")
        print(f"      Mean top-25 churn:           {stability['mean_top25_churn']:.1%} "
              f"(over {stability['n_snapshot_transitions_checked']} transitions)")

    # ── Tier composition ───────────────────────────────────────────────────────
    if verbose:
        print("\n[Tier] Computing team-tier composition...")

    tier = compute_tier_composition(history, duckdb_con)

    if verbose:
        print(f"  [Tier] TEAM-TIER COMPOSITION (top-25 board, >=10 matches):")
        print(f"      %top-10:  {tier['pct_top10']:.1f}%  ({tier['elite_count']} Elite players)")
        print(f"      %top-30:  {tier['pct_top30']:.1f}%")
        print(f"      Tail(101+): {tier['tail_count']} players")
        print(f"      Unranked:   {tier['unranked_count']} players")
        print(f"      Spearman(rating, rank): {tier['spearman_rating_vs_rank']:.3f} "
              f"(p={tier['spearman_p']})")
        print(f"      Eligible players (>=10 matches): {tier['n_eligible_players']:,}")

    # ── Assemble results ───────────────────────────────────────────────────────
    _auc_val = round(outcome_metrics["auc"], 4) if not np.isnan(outcome_metrics["auc"]) else float("nan")
    _ll_val  = round(outcome_metrics["log_loss"], 4) if not np.isnan(outcome_metrics["log_loss"]) else float("nan")
    _brier_val = round(outcome_metrics["brier"], 4) if not np.isnan(outcome_metrics["brier"]) else float("nan")

    results = {
        "candidate": candidate_label,
        "config_hash": CONFIG_HASH,
        "fold_scheme": fold_scheme,
        # Target (a) — in CV mode: mean AUC across folds; in single mode: single fold AUC
        "auc": _auc_val,
        "log_loss": _ll_val,
        "brier": _brier_val,
        "test_maps": outcome_metrics["test_maps"],
        # Target (b) — A4/M3 HEADLINE secondary: player-centric next-match team-win
        # VALIDITY (raw observed gold outcome; candidate-invariant; purge-gapped).
        "player_centric_auc": (
            round(pc_metrics["auc"], 4) if not np.isnan(pc_metrics["auc"]) else float("nan")
        ),
        "player_centric_spearman": (
            round(pc_metrics["spearman_corr"], 4) if not np.isnan(pc_metrics["spearman_corr"]) else float("nan")
        ),
        "player_centric_test_obs": pc_metrics["test_observations"],
        "player_centric_test_positive_rate": (
            round(pc_metrics["test_positive_rate"], 4) if not np.isnan(pc_metrics["test_positive_rate"]) else float("nan")
        ),
        "player_centric_n_purged": pc_n_purged,
        "player_centric_purge_days": purge_days,
        # Target (b) — LEGACY/DEMOTED diagnostics (tautological / inverted; do NOT graduate)
        "next_match_spearman": round(nextmatch_metrics["spearman_corr_next_dr"], 4),
        "next_match_pearson_asof_vs_next_dr": round(nextmatch_metrics["pearson_corr_asof_vs_next_dr"], 4),
        "next_match_mae": round(nextmatch_metrics["mae_next_dr"], 4),
        # Target (b) — secondary: innovation corr (mean-reversion; expected NEGATIVE direction)
        "next_match_innovation_pearson": round(nextmatch_metrics["pearson_corr_asof_vs_next_innovation"], 4),
        "next_match_innovation_spearman": round(nextmatch_metrics["spearman_corr_asof_vs_next_innovation"], 4),
        # E0.2 stability
        "stability_median_vol": round(stability["median_player_volatility_mu"], 4),
        "mean_top25_churn": round(stability["mean_top25_churn"], 4),
        # Tier
        "pct_top10": tier["pct_top10"],
        "pct_top30": tier["pct_top30"],
        "elite_count": tier["elite_count"],
        "tail_count": tier["tail_count"],
        "spearman_rating_rank": tier["spearman_rating_vs_rank"],
        "train_frac": train_frac,
        "train_cutoff": str(cutoff_dt_map.date()),
    }
    # Significance results (AC2–AC5): included when available
    if significance_result is not None:
        results["significance"] = significance_result
    # A4/M3: player-centric secondary paired-CI result (candidate-invariant label)
    if pc_significance_result is not None:
        results["player_centric_significance"] = pc_significance_result
    # CV results: include fold-by-fold data when in CV mode
    if cv_results is not None:
        results["cv_results"] = cv_results
        results["auc_std"] = cv_results["auc_std"]
        results["auc_per_fold"] = cv_results["auc_per_fold"]

    if verbose:
        print("\n" + "=" * 70)
        print("  SUMMARY")
        print("=" * 70)
        print(f"  Candidate:      {candidate_label}")
        if cv_results is not None:
            print(f"  AUC (CV mean):  {results['auc']}  +/- SD={results['auc_std']:.4f}  "
                  f"({cv_results['n_folds_evaluated']} folds, "
                  f"{cv_results['n_folds_skipped']} skipped)")
            print(f"  Per-fold AUCs:  {results['auc_per_fold']}")
            print(f"  Fold scheme:    {fold_scheme}")
        else:
            print(f"  AUC:            {results['auc']}")
        print(f"  Log-loss:       {results['log_loss']}")
        print(f"  Brier:          {results['brier']}")
        if significance_result is not None and cv_results is None:
            # Single-fold significance display
            s = significance_result["summary"]
            print(
                f"  delta-AUC vs baseline: {s['delta_auc']:+.4f}  "
                f"95% CI [{s['ci_lo']:+.4f}, {s['ci_hi']:+.4f}]  "
                f"p={s['p_value']:.4f}  [{s['significance_label']}]"
            )
        elif significance_result is not None and cv_results is not None:
            # CV pooled significance display
            sp = significance_result
            print(
                f"  CV pooled delta-AUC: mean={sp['delta_auc_mean']:+.4f}  "
                f"SD={sp['delta_auc_sd']:.4f}  "
                f"(across {sp['n_folds_with_sig']} folds with baseline cache)"
            )
        _pc_auc = results["player_centric_auc"]
        if isinstance(_pc_auc, float) and np.isnan(_pc_auc):
            print(f"  Player-centric validity AUC (A4/M3 secondary): n/a (degenerate split)")
        else:
            print(f"  Player-centric validity AUC (A4/M3 secondary): {_pc_auc:.4f} "
                  f"(asof_mu -> next team_win; >0.5=valid, ~1.0=circular)")
        if pc_significance_result is not None:
            _pcs = pc_significance_result["summary"]
            print(f"  Player-centric delta-AUC vs baseline: {_pcs['delta_auc']:+.4f}  "
                  f"95% CI [{_pcs['ci_lo']:+.4f}, {_pcs['ci_hi']:+.4f}]  "
                  f"p={_pcs['p_value']:.4f}  [{_pcs['significance_label']}]")
        print(f"  (legacy/demoted) next_dr Spearman: {results['next_match_spearman']:+.4f} | "
              f"innovation Spearman: {results['next_match_innovation_spearman']:+.4f} "
              f"(tautological/inverted -- do NOT graduate)")
        print(f"  %top-10:        {results['pct_top10']}%")
        print(f"  %top-30:        {results['pct_top30']}%")
        print(f"  Elite:          {results['elite_count']}")
        print(f"  Tail:           {results['tail_count']}")
        print("=" * 70)

    # ── Write RESULTS.md ───────────────────────────────────────────────────────
    _write_results_md(results)
    if verbose:
        print(f"\n  Results written to: {RESULTS_PATH}")

    return results


def run_feature_set_comparison(
    history: Optional[pd.DataFrame] = None,
    n_folds: int = 5,
    purge_days: float = 2,
    verbose: bool = True,
) -> dict:
    """Run a paired single-vs-multi feature-set comparison on the SAME CV folds.

    This is the committed, runnable overnight helper for AC4 (run multi-vs-single,
    paired CI on the same folds).  It is designed for execution in the overnight
    batch by the operator -- NOT by unit tests (it requires a live DB connection
    when history=None).

    Design
    ------
    The cache key for baseline predictions does NOT encode feature_set; it encodes
    only (CONFIG_HASH, fold_scheme).  The win_label (map outcome) is derived from
    gold_match_player_summary rounds_won -- a candidate-invariant gold outcome that
    does NOT depend on which feature set is used.  This means:

      1. SINGLE arm (persist_as_baseline=True): writes per-fold baseline preds
         (y_test, prob_single) keyed by (CONFIG_HASH, walkfwd_k{n_folds}_p{purge_days}d).
      2. MULTI arm (persist_as_baseline=False, run_significance=True): reads the
         SAME per-fold baseline preds, computes per-fold delta-AUC(multi - single),
         and pools across folds.

    Because build_map_outcome_features is called once (inside evaluate_backtest) per
    arm, and the map_features frame is shared, the y_test arrays are aligned across
    the two arms -- so check_y_true_alignment passes and the paired CI is genuine.

    Parameters
    ----------
    history : pd.DataFrame, optional
        Pre-loaded history DataFrame.  If None, loads from cs_platform (requires DB).
    n_folds : int
        Number of CV folds.  Default 5.
    purge_days : float
        Purge gap in days between train and test windows.  Default 2.
    verbose : bool
        Print progress and results to stdout.  Default True.

    Returns
    -------
    dict with keys:
        single_auc_mean   : float -- CV mean AUC for the single (control) arm
        single_auc_std    : float -- CV AUC std for the single arm
        multi_auc_mean    : float -- CV mean AUC for the multi arm
        multi_auc_std     : float -- CV AUC std for the multi arm
        pooled_delta_auc  : float -- across-fold mean delta-AUC (multi - single)
        pooled_delta_std  : float -- across-fold SD of delta-AUC
        pooled_significance : dict -- cv_results["significance_pooled"] from the multi arm
        single_cv_results : dict -- full cv_results from the single arm
        multi_cv_results  : dict -- full cv_results from the multi arm

    Example overnight invocation::

        from experiments.eval.predictive_backtest import run_feature_set_comparison
        summary = run_feature_set_comparison(n_folds=5, purge_days=2, verbose=True)
        print(summary["pooled_delta_auc"], summary["pooled_delta_std"])
    """
    if verbose:
        print("=" * 70)
        print("  Single vs multi feature-set comparison")
        print(f"  n_folds={n_folds}  purge_days={purge_days}")
        print("=" * 70)

    # --- Step 1: SINGLE arm -- persists per-fold baseline preds ---
    if verbose:
        print("\n[1/2] Running SINGLE (control) arm -- persisting baseline preds ...")
    res_single = evaluate_backtest(
        history=history,
        n_folds=n_folds,
        purge_days=purge_days,
        feature_set=FEATURE_SET_SINGLE,
        run_significance=True,
        persist_as_baseline=True,
        candidate_label="map-outcome-single-arm",
        verbose=verbose,
    )

    # --- Step 2: MULTI arm -- reads baseline, computes paired delta-AUC ---
    if verbose:
        print("\n[2/2] Running MULTI arm -- reading baseline, computing paired CI ...")
    res_multi = evaluate_backtest(
        history=history,
        n_folds=n_folds,
        purge_days=purge_days,
        feature_set=FEATURE_SET_MULTI,
        run_significance=True,
        persist_as_baseline=False,
        candidate_label="map-outcome-multi-arm",
        verbose=verbose,
    )

    single_cv = res_single.get("cv_results", {})
    multi_cv = res_multi.get("cv_results", {})

    pooled_sig = multi_cv.get("significance_pooled") or {}

    summary = {
        "single_auc_mean":    res_single.get("auc", float("nan")),
        "single_auc_std":     res_single.get("auc_std", float("nan")),
        "multi_auc_mean":     res_multi.get("auc", float("nan")),
        "multi_auc_std":      res_multi.get("auc_std", float("nan")),
        "pooled_delta_auc":   pooled_sig.get("delta_auc_mean", float("nan")),
        "pooled_delta_std":   pooled_sig.get("delta_auc_sd", float("nan")),
        "pooled_significance": pooled_sig,
        "single_cv_results":  single_cv,
        "multi_cv_results":   multi_cv,
    }

    if verbose:
        print("\n" + "=" * 70)
        print("  AC4 COMPARISON SUMMARY")
        print("=" * 70)
        print(f"  Single AUC mean:   {summary['single_auc_mean']:.4f}  "
              f"+/- {summary['single_auc_std']:.4f}")
        print(f"  Multi  AUC mean:   {summary['multi_auc_mean']:.4f}  "
              f"+/- {summary['multi_auc_std']:.4f}")
        delta = summary["pooled_delta_auc"]
        dstd = summary["pooled_delta_std"]
        if isinstance(delta, float) and not (delta != delta):
            print(f"  Pooled delta-AUC:  {delta:+.4f}  SD={dstd:.4f}")
        else:
            print("  Pooled delta-AUC:  n/a (significance_pooled absent)")
        n_sig = pooled_sig.get("n_folds_with_sig", 0)
        print(f"  Folds with paired CI: {n_sig}")
        print("=" * 70)

    return summary


RESULTS_HEADER = f"""# Ranking Experiments -- Evaluation Results

> **Canonical location**: `experiments/eval/RESULTS.md` (not `tmp/...`).
> This file is a **clean-script artifact** — regenerate by running
> `PYTHONPATH=. python experiments/eval/predictive_backtest.py`.
> Do NOT hand-edit numbers or rows.  Consumed by downstream synthesis tasks.

Held-out backtest metrics for all ranking candidates. All candidates use the same
temporal 80/20 split (train < cutoff datetime < test). Leakage assertion present
and passing. Baseline config_hash: `{CONFIG_HASH_SHORT}...` (live canonical baseline).

## Decisions
- **Overall source**: `platform_pg.hltv_ml.v_player_strength_ratings_history` (component='overall')
  -- uses the SQL view's pre-computed weighted rollup (combat .5, opening .2, trading .15,
  utility .05, clutch .1; sniping excluded). Bit-identical to published dashboard ratings.
- **As-of logic**: strict `prior.match_datetime < current.match_datetime AND prior.match_id
  <> current.match_id`; cold-start mu=25.0/sigma=8.333.
- **Win label**: `rounds_won` column in `gold_match_player_summary` is constant for all
  players on the same team within a map; the team with the higher value wins. Ties (exact
  equal rounds) are dropped (very rare OT/draw cases). Sanity assertion: exactly 2 teams
  per map after tie removal.
- **Team aggregation**: mean of as-of overall mu for the 5 (+/-) players on each side.
  Feature = team_A_mean - team_B_mean. Team A/B orientation randomized with seed=42
  to avoid systematic base-rate bias (targets 50% base rate).
- **Temporal split**: 80/20 on unique match_datetimes. Train strictly precedes test (asserted).
- **Target (a) is the HEADLINE predictive-validity signal** for the epic: map-outcome
  AUC/log-loss/Brier from a logistic regression on the as-of rating difference. Higher
  AUC above 0.5 = rating predicts match winners. All experiments should beat this baseline.
- **Target (b) PRIMARY signal**: Spearman/Pearson corr between the as-of rating and the
  NEXT match's dashboard_rating (feature match M, target match M+1 via per-player shift).
  Expected POSITIVE. NOTE: this is dominated by **rating persistence / mu autocorrelation
  (~0.9 across consecutive matches)**, since dashboard_rating is a monotone transform of mu;
  the +0.89 figure is therefore a sanity FLOOR (the rating is self-consistent over time),
  NOT independent predictive validity. Target (a) is the validity headline. Reported SIGNED.
- **Target (b) SECONDARY (mean-reversion diagnostic)**: Spearman/Pearson corr between
  as-of mu and the NEXT match's Kalman innovation_z = (next_mu - next_asof_mu) / next_asof_sigma.
  NOTE: a positive number here does NOT mean the rating predicts future skill; innovation
  is mechanically anti-correlated with the prior rating (regression-to-the-mean). The
  expected direction is NEGATIVE. Reported SIGNED for honest diagnostics.
- **Team rank as-of join**: strict snapshot_date < match_date (allow_exact_matches=False),
  consistent with production observation SQL.
- **Tier**: player median own-team HLTV rank over >=10 matches, joined as-of via
  `platform_pg.hltv_metadata_bronze.fact_team_rankings` (strict snapshot_date < match_date).

## Results Table

| candidate | held-out log-loss | AUC | Brier | next-match Spearman (next_dr, signed) | next-match MAE | innovation Spearman (signed) | %top-10 | %top-30 | Elite | Tail | notes |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
"""


def _format_cv_notes(results: dict) -> str:
    """Return the notes string for the RESULTS.md row when cv_results is present.

    Format: "<scheme>; AUC mean <mean> +/- <sd>; <n> folds (<k> skipped)"
    Single-fold path: returns plain "train<cutoff>; N test maps" (unchanged).
    """
    cv = results.get("cv_results")
    if cv is None:
        return f"train<{results['train_cutoff']}; {results['test_maps']} test maps"
    auc_mean = results["auc"]
    auc_std = results.get("auc_std", float("nan"))
    n_eval = cv.get("n_folds_evaluated", 0)
    n_skip = cv.get("n_folds_skipped", 0)
    scheme = cv.get("fold_scheme", "")
    std_str = f"{auc_std:.4f}" if not (isinstance(auc_std, float) and auc_std != auc_std) else "nan"
    return (
        f"{scheme}; AUC mean {auc_mean:.4f} +/- {std_str}; "
        f"{n_eval} folds ({n_skip} skipped)"
    )


def _format_cv_fold_detail(results: dict) -> str:
    """Return a compact per-fold detail block for the RESULTS.md when cv_results present.

    Returns an empty string when no cv_results.
    Format:
        ### CV fold detail
        <!-- candidate_label -->
        | fold | n_train | n_test | AUC | significance |
        ...
    """
    cv = results.get("cv_results")
    if cv is None:
        return ""
    candidate_key = results["candidate"]
    scheme = cv.get("fold_scheme", "")
    lines = [
        f"### CV fold detail",
        f"<!-- {candidate_key} | {scheme} -->",
        "| fold | n_train | n_test | AUC | sig_note |",
        "|:---:|:---:|:---:|:---:|:---|",
    ]
    for fr in cv.get("fold_results", []):
        sig_note = fr.get("sig_note", "")
        sig = fr.get("significance")
        if sig is not None and sig_note == "ok":
            s = sig["summary"]
            sig_str = (
                f"delta={s['delta_auc']:+.4f} p={s['p_value']:.3f} "
                f"[{s['significance_label']}]"
            )
        else:
            sig_str = sig_note if sig_note else "n/a"
        lines.append(
            f"| {fr['fold_idx']} | {fr['n_train']} | {fr['n_test']} "
            f"| {fr['auc']:.4f} | {sig_str} |"
        )
    return "\n".join(lines)


def _write_results_md(results: dict) -> None:
    """Append (or initialize) the results row in RESULTS.md.

    For single-fold runs: row format is unchanged (byte-identical to legacy).
    For CV runs (cv_results present): the notes/train-window column includes
    the fold scheme string and "mean+/-SD" summary; a compact per-fold detail
    block is appended under "### CV fold detail" (idempotent: de-dup by
    candidate + scheme).
    """
    # Format signed correlations with explicit +/- sign
    nm_sp = results['next_match_spearman']
    innov_sp = results['next_match_innovation_spearman']
    notes_str = _format_cv_notes(results)
    row = (
        f"| {results['candidate']} "
        f"| {results['log_loss']} "
        f"| {results['auc']} "
        f"| {results['brier']} "
        f"| {nm_sp:+.4f} "
        f"| {results['next_match_mae']} "
        f"| {innov_sp:+.4f} "
        f"| {results['pct_top10']}% "
        f"| {results['pct_top30']}% "
        f"| {results['elite_count']} "
        f"| {results['tail_count']} "
        f"| {notes_str} |\n"
    )

    if not RESULTS_PATH.exists():
        RESULTS_PATH.write_text(RESULTS_HEADER + row, encoding="utf-8")
    else:
        content = RESULTS_PATH.read_text(encoding="utf-8")
        # Check if candidate already has a row; replace it.
        # IMPORTANT: only match within the Results Table region (between "## Results Table"
        # and the next "## " section header) to avoid prefix-collision with the compression
        # table rows that share the same "| {candidate_key} " prefix.
        #
        # When no existing row is found (new candidate), INSERT the row at the END of the
        # "## Results Table" section — right before the first following "## " header — NOT
        # at EOF. Appending at EOF is wrong when other sections (e.g. the compression
        # summary) follow the Results Table: the new row lands inside those sections and
        # subsequent section-scoped writers can silently clobber it.
        lines = content.split("\n")
        candidate_key = results["candidate"]
        new_lines = []
        replaced = False
        in_results_table = False
        past_results_table = False
        # Track the index (in new_lines) of the last line that belongs to the Results
        # Table section so we can insert the new row there if no existing row was found.
        results_table_end_idx = None  # will point to the line BEFORE the closing "## "
        for line in lines:
            if line.startswith("## Results Table"):
                in_results_table = True
                past_results_table = False
                new_lines.append(line)
                continue
            if in_results_table and not past_results_table and line.startswith("## "):
                # Leaving the Results Table section — insert new row here before this header
                if not replaced and results_table_end_idx is not None:
                    # Insert after the last non-empty trailing line of the section
                    # (results_table_end_idx already points to the right spot)
                    new_lines.insert(results_table_end_idx + 1, row.rstrip())
                    replaced = True
                past_results_table = True
                in_results_table = False
            if (
                in_results_table
                and not past_results_table
                and not replaced
                and line.startswith(f"| {candidate_key} ")
            ):
                new_lines.append(row.rstrip())
                replaced = True
            else:
                new_lines.append(line)
            # Track the furthest non-empty line inside Results Table
            if in_results_table and not past_results_table and line.strip():
                results_table_end_idx = len(new_lines) - 1
        if not replaced:
            # "## Results Table" section extends to EOF (no following "## " header yet).
            # Insert right after the last content line of the section, before any trailing
            # blank lines, so the row stays inside the section.
            if results_table_end_idx is not None:
                new_lines.insert(results_table_end_idx + 1, row.rstrip())
            else:
                # No "## Results Table" found at all — plain append as last resort.
                new_lines.append(row.rstrip())
        RESULTS_PATH.write_text("\n".join(new_lines), encoding="utf-8")

    # CV fold detail block (idempotent: de-dup by candidate + scheme)
    cv = results.get("cv_results")
    if cv is not None:
        detail_block = _format_cv_fold_detail(results)
        if detail_block:
            candidate_key = results["candidate"]
            scheme = cv.get("fold_scheme", "")
            marker = f"<!-- {candidate_key} | {scheme} -->"
            content = RESULTS_PATH.read_text(encoding="utf-8")
            if marker not in content:
                # Append detail block after existing content
                content = content.rstrip("\n") + "\n\n" + detail_block + "\n"
                RESULTS_PATH.write_text(content, encoding="utf-8")
