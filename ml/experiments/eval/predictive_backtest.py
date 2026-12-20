"""
experiments/eval/predictive_backtest.py
========================================
Read-only offline predictive-validity backtest — the objective function for all
ranking experiments of the ranking-system work (see ml/RANKING_SYSTEM_ACTION_PLAN.md).

Usage
-----
    PYTHONPATH=. /c/Python312/python.exe experiments/eval/predictive_backtest.py

The script prints all baseline metrics to stdout and writes/appends results to
**experiments/eval/RESULTS.md** — the canonical results location consumed by
downstream synthesis tasks.  This location differs from the
original spec's ``tmp/...`` path; the current path is preferred because it lives
alongside the harness and is tracked by git as a clean-script artifact.
Do NOT hand-edit RESULTS.md; regenerate it by re-running this script.

## Decisions

1. **Overall source**: We read `platform_pg.hltv_ml.v_player_strength_ratings_history`
   which already includes `component='overall'` rows computed by the SQL view
   (weights: combat .5, opening .2, trading .15, utility .05, clutch .1; sniping
   EXCLUDED). This avoids re-implementing the weighted rollup in pandas and
   guarantees bit-identical values to the published view.

2. **As-of reconstruction**: For each (match_id, player_steam_id) observation in
   the test set, the as-of rating = the most recent prior snapshot where
   `prior.match_datetime < current.match_datetime AND prior.match_id <> current.match_id`.
   Cold-start: mu=25.0, sigma=8.333 when no prior exists. We operate on the
   `overall` component only for target (a); per-component for target (b).

3. **Map win label derivation**: From `gold_match_player_summary` (via duckdb_access
   DuckDB connection), we compute per-(match_id, map_partition) team rounds won from
   `rounds_won` column (which equals the team's total rounds won on that map for all
   players on that team). The map winner = player_team_hltv_id with highest
   `rounds_won` value. A sanity assertion checks exactly 2 distinct teams per map
   (ties are dropped). No secondary cross-check against `gold_team_round_stats` is
   performed in this script.

4. **Team aggregation**: 5-player mean of as-of `overall` mu for each side;
   feature = (team_side_A_mean - team_side_B_mean). We call these "home" and "away"
   using team1_hltv_id / team2_hltv_id as the canonical ordering from the gold table.

5. **Temporal split**: 80/20 by sorted `match_datetime` (per unique match_datetime,
   not per row). This gives ~4 months train, ~3 weeks test. An assertion verifies
   all train match_datetimes < all test match_datetimes.

6. **Target (b) performance proxy**: We use the player's `dashboard_rating` at the
   current match as the performance proxy (since we do not have raw z-scores in
   `player_strength_rating_history` — only the Kalman-updated mu/sigma). The delta
   from as-of mu, scaled by sigma, approximates the performance signal. Formally:
   `observed_z = (current_mu - asof_mu) / asof_sigma` — this is the Kalman update
   signal, which is proportional to the per-match observation z-score.

7. **Tier check**: We derive player tier from `platform_pg.hltv_metadata_bronze.fact_team_rankings`
   joined to `gold_match_player_summary` (player_team_hltv_id, as-of snapshot_date
   strictly < match_date, `allow_exact_matches=False`). Tier = Elite (1-10) /
   Tier-1 (11-30) / Tier-2 (31-50) / Tier-3 (51-100) / Tail (101+) / Unranked.
   We use MEDIAN own-team HLTV rank over the player's >=10 matches.

8. **config_hash**: We filter history to
   `550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e` (the live
   published canonical baseline, config_hash 550312aa,
   gold_schema_version="canonical_identity_2026_06"). The RESULTS.md row label
   reflects this. (Superseded the pre-canonical-gold hash 19daeebc.)
"""
from __future__ import annotations

import hashlib
import os
import pathlib
import warnings
from typing import Optional

import numpy as np
import pandas as pd

# --- migrated to experiments/eval/backtest/ ---
# This module is now a thin, stable facade.  All implementation code was moved
# verbatim (byte-identical function/constant bodies) into the
# experiments/eval/backtest/ package (constants -> data/asof -> models ->
# cv/lockbox -> floor_ceiling -> report, a bottom-up acyclic dependency
# order).  Every name previously importable from this module remains
# importable from here, including the underscore-private _write_results_md
# (weighting_rollup.py depends on it directly).  New code should still import
# from experiments.eval.predictive_backtest, not from experiments.eval.backtest
# submodules -- this facade is the stable public contract; the backtest/
# package is an internal implementation detail that may be reorganized.
from experiments.eval.backtest.constants import (
    CONFIG_HASH,
    CONFIG_HASH_SHORT,
    COMPONENT_WEIGHTS,
    FEATURE_SET_SINGLE,
    FEATURE_SET_MULTI,
    _MULTI_FEATURE_COLS,
)
from experiments.eval.backtest.data import (
    load_history,
    load_map_outcomes,
    load_player_map_membership,
    load_team_rankings,
)
from experiments.eval.backtest.asof import (
    COLD_START_MU,
    COLD_START_SIGMA,
    COLD_START_DASHBOARD_RATING,
    compute_asof_ratings,
    make_temporal_split,
)
from experiments.eval.backtest.models import (
    TIER_DEFS,
    _SIGMA_FLOOR,
    ELO_BT_SCALE,
    _PC_PREDICTOR_DT,
    _PC_TARGET_DT,
    _precision_weighted_mu,
    _elo_bt_expected_score,
    build_map_outcome_features,
    evaluate_map_outcome,
    build_player_match_outcomes,
    check_predictor_before_target,
    build_player_centric_features,
    purged_player_centric_split,
    evaluate_player_centric_validity,
    build_next_match_features,
    evaluate_next_match_performance,
    compute_stability_metrics,
    compute_tier_composition,
)
from experiments.eval.backtest.cv import (
    make_walkforward_folds,
    _walkforward_fold_scheme,
    _per_fold_scheme,
    evaluate_walkforward_cv,
)
from experiments.eval.backtest.lockbox import (
    LOCKBOX_FRACTION,
    LOCKBOX_DAYS,
    LOCKBOX_PURGE_DAYS,
    LOCKBOX_RECORDS_DIR,
    _REPO_ROOT,
    compute_lockbox_window,
    _lockbox_record_path,
    evaluate_lockbox,
)
from experiments.eval.backtest.floor_ceiling import (
    FEATURE_SET_FLOOR,
    FEATURE_SET_CEILING,
    _FLOOR_FEATURE_COL,
    _GBDT_PARAMS,
    _LGBM_PARAMS,
    _probe_gbdt_engine,
    _build_gbdt_classifier,
    build_floor_rank_diff,
    evaluate_floor_outcome,
    evaluate_ceiling_outcome,
    evaluate_floor_walkforward_cv,
    evaluate_ceiling_walkforward_cv,
    compute_bracket_summary,
    run_bracket_comparison,
)
from experiments.eval.backtest.report import (
    RESULTS_PATH,
    RESULTS_HEADER,
    _format_cv_notes,
    _format_cv_fold_detail,
    _write_results_md,
    evaluate_backtest,
    run_feature_set_comparison,
)
# --- end migrated imports ---

# NOTE (NIT-6): Do NOT add blanket process-global warnings.filterwarnings here.
# Suppression is scoped to specific call sites (via warnings.catch_warnings
# context managers) so that real pandas/sklearn correctness warnings remain
# visible at the top level.  Each suppression site documents which warning it
# targets and why it is safe to silence.


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse as _argparse
    _parser = _argparse.ArgumentParser(
        description="Predictive-validity backtest for CS_ML ranking experiments."
    )
    _parser.add_argument(
        "--compare-feature-sets",
        action="store_true",
        help=(
            "Run the AC4 single-vs-multi feature-set comparison "
            "(run_feature_set_comparison). Requires DB. "
            "Use --n-folds and --purge-days to configure."
        ),
    )
    _parser.add_argument(
        "--n-folds", type=int, default=5,
        help="Number of CV folds for --compare-feature-sets (default: 5).",
    )
    _parser.add_argument(
        "--purge-days", type=float, default=2.0,
        help="Purge gap in days for --compare-feature-sets (default: 2.0).",
    )
    _args = _parser.parse_args()

    if _args.compare_feature_sets:
        _summary = run_feature_set_comparison(
            n_folds=_args.n_folds,
            purge_days=_args.purge_days,
            verbose=True,
        )
    else:
        results = evaluate_backtest(verbose=True)
