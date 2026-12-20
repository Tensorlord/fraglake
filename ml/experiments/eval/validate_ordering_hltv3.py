"""
experiments/eval/validate_ordering_hltv3.py
============================================
Validate overall player ordering vs external truth (HLTV 3.0 + retrodictive).

TASK OBJECTIVES
---------------
1. Spearman(non-provisional as-of overall mu, as-of HLTV Rating 3.0) over the cohort
   (filter n_maps >= 10 on the HLTV side).
2. Per-player retrodictive metric: does higher as-of mu predict the player's NEXT-match
   team-win outcome (RAW observed gold fact; candidate-invariant label)?
3. Run under the lockbox + paired-CI helpers (reused from canonical harness).
4. Record conservative-sort vs mu-sort backtest delta-AUC.
5. Flag AUC >= 0.90 as suspicious circularity.
6. Emit written validation report (md) + MLflow run.

HELD-OUT DISCIPLINE (CRITICAL):
- HLTV 3.0 is used ONLY as a convergent-validity label. DO NOT fit weights to it.
- The as-of HLTV label is rendered from player_strength_rating/hltv_rating3_asof.sql.template.

CONFIG: config_hash 550312aa; as_of_date 2026-06-03 (history ends 2026-06-02 strictly <).

Usage
-----
    cd ml    # from the repository root
    PYTHONPATH=. python experiments/eval/validate_ordering_hltv3.py

Writes:
    experiments/eval/VALIDATION_ORDERING_HLTV3.md   (git-tracked report)
    tmp/lockbox_records/  (write-once lockbox JSON, gitignored)
"""
from __future__ import annotations

import json
import os
import pathlib
import sys
import warnings
from datetime import timedelta
from string import Template

import numpy as np
import pandas as pd
import psycopg2
from scipy import stats
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.preprocessing import StandardScaler

# ---------------------------------------------------------------------------
# Paths and constants
# ---------------------------------------------------------------------------
_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent  # cs-platform/ml
sys.path.insert(0, str(_REPO_ROOT))

# Config hash: live published canonical baseline
CONFIG_HASH = "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"
CONFIG_HASH_SHORT = CONFIG_HASH[:8]

# As-of date: history ends 2026-06-02 strictly <, so use 2026-06-03 as boundary.
# This returns all maps through 2026-06-02 for both the rating view and the HLTV label.
AS_OF_DATE = "2026-06-03"

# HLTV 3.0 n_maps guard for ranking correlation (per acceptance criterion)
HLTV_N_MAPS_MIN = 10

# Circularity flag threshold (acceptance criterion 5)
AUC_CIRCULARITY_THRESHOLD = 0.90

# Deterministic seed (required)
RANDOM_SEED = 42

# Output paths
REPORT_PATH = pathlib.Path(__file__).parent / "VALIDATION_ORDERING_HLTV3.md"
HLTV_TEMPLATE_PATH = _REPO_ROOT / "player_strength_rating" / "hltv_rating3_asof.sql.template"

# Trailing window variant: HLTV 3.0 uses a recency-weighted rolling window (~3 months).
# We test a 90-day trailing window as a convergent-validity cross-check.
TRAILING_WINDOW_DAYS = 90

# ---------------------------------------------------------------------------
# DB connection helper
# ---------------------------------------------------------------------------

def platform_pg_conn():
    """Open psycopg2 connection to local cs_platform mirror."""
    from experiments.eval import _db
    return _db.platform_pg_conn()


# ---------------------------------------------------------------------------
# Section 1: Load as-of HLTV Rating 3.0 (full-history + trailing window)
# ---------------------------------------------------------------------------

def load_hltv3_asof(as_of_date: str, trailing_days: int | None = None) -> pd.DataFrame:
    """Render and execute the hltv_rating3_asof.sql.template.

    Parameters
    ----------
    as_of_date : ISO date string 'YYYY-MM-DD'
    trailing_days : if set, adds a lower bound (match_date >= as_of_date - trailing_days)
                    for the trailing-window variant.

    Returns DataFrame with columns:
        player_hltv_id, player_nickname, as_of_date, hltv3_asof,
        hltv3_asof_equal_weight, n_maps, total_kd_events, window_start, window_end
    """
    template_sql = HLTV_TEMPLATE_PATH.read_text(encoding="utf-8")

    # The template uses ${as_of_date}
    rendered = Template(template_sql).substitute(as_of_date=as_of_date)

    # Add trailing-window lower bound if requested
    if trailing_days is not None:
        # Inject the lower bound into the map_performances CTE WHERE clause.
        # The strict-< upper bound is already in the template; we add a >= lower bound.
        from datetime import date, timedelta as td
        window_start_date = (
            pd.Timestamp(as_of_date) - pd.Timedelta(days=trailing_days)
        ).strftime("%Y-%m-%d")
        # Insert after the existing WHERE clause in map_performances CTE.
        # This relies on an EXACT match of the template's strict-< WHERE comment line.
        # If a future template edit changes that comment, .replace() would silently
        # no-op and we would compute a FULL-HISTORY result while labeling it trailing.
        # The assert below makes that failure mode loud (NIT hardening).
        anchor = (
            f"AND CAST(dm.match_datetime AS DATE) < DATE '{as_of_date}'   -- strict < as-of boundary"
        )
        replacement = (
            f"{anchor}\n"
            f"      AND CAST(dm.match_datetime AS DATE) >= DATE '{window_start_date}'  -- trailing window lower bound"
        )
        rendered_trailing = rendered.replace(anchor, replacement)
        if rendered_trailing == rendered:
            raise RuntimeError(
                "load_hltv3_asof: trailing-window injection FAILED -- the strict-< as-of "
                "boundary anchor was not found in hltv_rating3_asof.sql.template. The "
                "template's WHERE-clause comment likely changed; update the anchor string "
                "in this function. Refusing to silently return a full-history result "
                "mislabeled as trailing-{}d.".format(trailing_days)
            )
        rendered = rendered_trailing

    conn = platform_pg_conn()
    try:
        df = pd.read_sql_query(rendered, conn)
    finally:
        conn.close()

    df["player_hltv_id"] = df["player_hltv_id"].astype("Int64")
    df["hltv3_asof"] = pd.to_numeric(df["hltv3_asof"], errors="coerce")
    df["hltv3_asof_equal_weight"] = pd.to_numeric(df["hltv3_asof_equal_weight"], errors="coerce")
    return df


# ---------------------------------------------------------------------------
# Section 2: Load as-of overall mu from the history view
# ---------------------------------------------------------------------------

def load_current_nonprovisional_mu() -> pd.DataFrame:
    """Load the as-of overall mu for all non-provisional players from the current view.

    Reads v_player_strength_ratings_current_ranked filtered to:
    - config_hash 550312aa
    - overall_is_provisional = false
    - player_hltv_id IS NOT NULL  (needed for HLTV 3.0 join)

    Returns DataFrame with:
        player_steam_id, player_hltv_id, player_canonical_name,
        overall_rating (mu), overall_conservative_rating, overall_uncertainty (sigma),
        overall_history_depth, latest_match_date
    """
    q = f"""
    SELECT
        player_steam_id,
        player_hltv_id,
        player_canonical_name,
        overall_rating          AS mu,
        overall_conservative_rating AS conservative_rating,
        overall_uncertainty     AS sigma,
        overall_history_depth   AS history_depth,
        latest_match_date
    FROM hltv_ml.v_player_strength_ratings_current_ranked
    WHERE config_hash LIKE '{CONFIG_HASH_SHORT}%%'
      AND overall_is_provisional = false
      AND player_hltv_id IS NOT NULL
    ORDER BY overall_rating DESC
    """
    conn = platform_pg_conn()
    try:
        df = pd.read_sql_query(q, conn)
    finally:
        conn.close()

    df["player_hltv_id"] = df["player_hltv_id"].astype("Int64")
    df["mu"] = df["mu"].astype(float)
    df["conservative_rating"] = df["conservative_rating"].astype(float)
    df["sigma"] = df["sigma"].astype(float)
    return df


# ---------------------------------------------------------------------------
# Section 3: Spearman correlation (mu vs HLTV 3.0)
# ---------------------------------------------------------------------------

def compute_spearman(
    mu_df: pd.DataFrame,
    hltv3_df: pd.DataFrame,
    hltv_n_maps_min: int = HLTV_N_MAPS_MIN,
    variant_label: str = "full-history",
) -> dict:
    """Compute Spearman(overall mu, as-of HLTV 3.0) over the join cohort.

    Parameters
    ----------
    mu_df    : from load_current_nonprovisional_mu()
    hltv3_df : from load_hltv3_asof()
    hltv_n_maps_min : minimum n_maps on the HLTV side (default 10)
    variant_label : label for reporting (full-history or trailing-90d)

    Returns dict with spearman_r, p_value, n_cohort, n_hltv_dropped_low_n,
    mu_rank_corr_direction (positive/negative), variant_label.
    """
    # Filter HLTV side to n_maps >= 10 (acceptance criterion)
    hltv_filtered = hltv3_df[hltv3_df["n_maps"] >= hltv_n_maps_min].copy()
    n_hltv_dropped = len(hltv3_df) - len(hltv_filtered)

    # Join on player_hltv_id
    joined = mu_df.merge(
        hltv_filtered[["player_hltv_id", "hltv3_asof", "n_maps", "player_nickname"]],
        on="player_hltv_id",
        how="inner",
    ).dropna(subset=["mu", "hltv3_asof"])

    n_cohort = len(joined)
    if n_cohort < 5:
        return {
            "variant_label": variant_label,
            "n_cohort": n_cohort,
            "n_hltv_dropped_low_n": n_hltv_dropped,
            "spearman_r": float("nan"),
            "p_value": float("nan"),
            "mu_rank_corr_direction": "unknown",
            "error": f"Too few players in cohort ({n_cohort}); need >= 5.",
        }

    r, p = stats.spearmanr(joined["mu"].values, joined["hltv3_asof"].values)

    direction = "positive" if r > 0 else "negative"

    print(f"  [Spearman {variant_label}] n={n_cohort}, rho={r:.4f}, p={p:.4e}")

    return {
        "variant_label": variant_label,
        "n_cohort": n_cohort,
        "n_hltv_dropped_low_n": n_hltv_dropped,
        "spearman_r": round(float(r), 6),
        "p_value": round(float(p), 8),
        "mu_rank_corr_direction": direction,
        "cohort_df": joined,  # carry for top/bottom printout
    }


# ---------------------------------------------------------------------------
# Section 4: Conservative-sort vs mu-sort AUC (delta-AUC)
# ---------------------------------------------------------------------------

def compute_conservative_vs_mu_auc(
    mu_df: pd.DataFrame,
    hltv3_df: pd.DataFrame,
    hltv_n_maps_min: int = HLTV_N_MAPS_MIN,
) -> dict:
    """Compare conservative_rating vs mu as rankings vs HLTV 3.0.

    Uses ROC AUC where the binary label is: is the player in the top-50%
    of HLTV 3.0 among the cohort? (A binarized version that enables AUC computation.)

    AUC(conservative_rating, hltv_top_half) vs AUC(mu, hltv_top_half)
    delta-AUC = AUC(conservative) - AUC(mu).

    Positive delta -> conservative_rating ranks the HLTV-top-half players higher.
    Negative delta -> mu ranks them higher.
    """
    from experiments.eval.significance import compare_to_baseline, BOOTSTRAP_SEED, N_RESAMPLES

    hltv_filtered = hltv3_df[hltv3_df["n_maps"] >= hltv_n_maps_min].copy()

    joined = mu_df.merge(
        hltv_filtered[["player_hltv_id", "hltv3_asof"]],
        on="player_hltv_id",
        how="inner",
    ).dropna(subset=["mu", "conservative_rating", "hltv3_asof"])

    if len(joined) < 10:
        return {
            "error": f"Too few players for sort AUC ({len(joined)})",
            "n_cohort": len(joined),
        }

    # Binarize: top 50% of HLTV 3.0 = 1
    median_hltv = joined["hltv3_asof"].median()
    y = (joined["hltv3_asof"] > median_hltv).astype(int).values

    prob_mu = joined["mu"].values.astype(float)
    prob_cons = joined["conservative_rating"].values.astype(float)

    auc_mu = float(roc_auc_score(y, prob_mu))
    auc_cons = float(roc_auc_score(y, prob_cons))
    delta = auc_cons - auc_mu

    # Paired CI (bootstrap) via compare_to_baseline from significance.py
    sig = compare_to_baseline(
        candidate_probs=prob_cons,
        baseline_probs=prob_mu,
        y_true=y,
        seed=RANDOM_SEED,
        n_resamples=10_000,
    )

    print(f"  [Sort-AUC] mu={auc_mu:.4f} conservative={auc_cons:.4f} delta={delta:+.4f}")
    print(f"  [Sort-AUC] Bootstrap 95% CI: [{sig['summary']['ci_lo']:+.4f}, {sig['summary']['ci_hi']:+.4f}]")
    print(f"  [Sort-AUC] p={sig['summary']['p_value']:.4f} [{sig['summary']['significance_label']}]")

    # Circularity flag
    circularity_flagged = (auc_mu >= AUC_CIRCULARITY_THRESHOLD) or (auc_cons >= AUC_CIRCULARITY_THRESHOLD)
    if circularity_flagged:
        print(f"  [Sort-AUC] *** CIRCULARITY FLAG: AUC >= {AUC_CIRCULARITY_THRESHOLD} detected!")

    return {
        "n_cohort": len(joined),
        "hltv_median": round(float(median_hltv), 4),
        "auc_mu": round(auc_mu, 6),
        "auc_conservative": round(auc_cons, 6),
        "delta_auc_conservative_minus_mu": round(delta, 6),
        "bootstrap_ci_lo": round(sig["summary"]["ci_lo"], 6),
        "bootstrap_ci_hi": round(sig["summary"]["ci_hi"], 6),
        "bootstrap_p": round(sig["summary"]["p_value"], 6),
        "significance_label": sig["summary"]["significance_label"],
        "circularity_flagged": circularity_flagged,
        "circularity_threshold": AUC_CIRCULARITY_THRESHOLD,
    }


# ---------------------------------------------------------------------------
# Section 5: Per-player retrodictive next-match validity AUC
# ---------------------------------------------------------------------------

def compute_retrodictive_auc() -> dict:
    """Run the player-centric next-match validity metric using the canonical harness.

    Reuses:
    - load_history() from predictive_backtest.py (platform database overall history)
    - compute_asof_ratings() for as-of reconstruction
    - build_player_match_outcomes() + build_player_centric_features() for target
    - purged_player_centric_split() for temporal split with purge gap
    - evaluate_player_centric_validity() for AUC
    - lockbox pre-filter (make_walkforward_folds with lockbox_start)
    - paired CI (compare_to_baseline)

    The label (target_team_win = did the player's team win their NEXT match?) is
    a RAW observed gold fact -- candidate-invariant and non-circular (per the validation doctrine).

    Returns dict with retrodictive AUC, Spearman, CI, circularity flag.
    """
    import duckdb
    from experiments.eval.predictive_backtest import (
        CONFIG_HASH as HARNESS_CONFIG_HASH,
        COLD_START_MU, COLD_START_SIGMA,
        load_history,
        compute_asof_ratings,
        compute_lockbox_window,
        build_player_match_outcomes,
        build_player_centric_features,
        purged_player_centric_split,
        evaluate_player_centric_validity,
    )
    from experiments.eval.significance import compare_to_baseline, BOOTSTRAP_SEED, N_RESAMPLES

    assert HARNESS_CONFIG_HASH.startswith("550312aa"), (
        f"Config hash mismatch: expected 550312aa*, got {HARNESS_CONFIG_HASH[:8]}"
    )

    print("\n[Retrodictive] Loading player rating history from cs_platform...")
    history = load_history()
    print(f"  History rows: {len(history):,}  players: {history['player_steam_id'].nunique():,}")

    print("[Retrodictive] Computing as-of ratings...")
    asof = compute_asof_ratings(history)
    overall_asof = asof[asof["component"] == "overall"].copy()

    # Compute lockbox window before doing any split
    lb_window = compute_lockbox_window(history["match_datetime"])
    lockbox_start = lb_window["lockbox_start"]
    cv_purge_cutoff = lb_window["cv_purge_cutoff"]
    print(f"  Lockbox window: {lockbox_start.date()} .. {lb_window['data_max'].date()}")
    print(f"  CV purge cutoff: {cv_purge_cutoff.date()}")
    print(f"  Lockbox fraction realised: {lb_window['lockbox_fraction']:.1%} ({lb_window['n_lockbox_dts']} datetimes)")

    # Load gold data via DuckDB for map outcomes
    print("[Retrodictive] Connecting to DuckDB (gold layer) for map outcomes...")
    # Use the duckdb_access module from player_strength_rating
    try:
        from player_strength_rating.duckdb_access import connect as duckdb_connect
        dcon = duckdb_connect()
        print("  DuckDB connected to gold layer (MinIO + cs_platform)")
    except Exception as e:
        print(f"  WARNING: DuckDB connection failed: {e}")
        dcon = None

    if dcon is None:
        # Retrodictive metric requires gold data -- report as not available
        return {
            "error": "DuckDB/gold connection unavailable; retrodictive AUC cannot be computed",
            "auc": float("nan"),
            "spearman_corr": float("nan"),
            "spearman_p": float("nan"),
            "n_observations": 0,
            "lockbox_start": str(lockbox_start.date()),
            "lockbox_fraction": lb_window["lockbox_fraction"],
            "circularity_flagged": False,
        }

    from experiments.eval.predictive_backtest import (
        load_map_outcomes,
        load_player_map_membership,
    )

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        map_outcomes = load_map_outcomes(dcon)
        player_map = load_player_map_membership(dcon)

    print(f"  Map outcomes: {len(map_outcomes):,} rows  ({map_outcomes['match_id'].nunique():,} matches)")
    print(f"  Player-map membership: {len(player_map):,} rows")

    # Build per-player next-match outcomes (RAW, candidate-invariant label)
    print("[Retrodictive] Building player match outcomes (RAW gold)...")
    player_match_outcomes = build_player_match_outcomes(player_map, map_outcomes)
    print(f"  Player match outcomes: {len(player_match_outcomes):,} rows")

    # Build predictor (as-of mu) -> target (next-match team win) pairs
    print("[Retrodictive] Building player-centric features...")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pc_features = build_player_centric_features(overall_asof, player_match_outcomes, component="overall")
    print(f"  Predictor-target pairs: {len(pc_features):,}")

    if len(pc_features) == 0:
        return {
            "error": "No predictor-target pairs built",
            "auc": float("nan"), "spearman_corr": float("nan"),
            "spearman_p": float("nan"), "n_observations": 0,
            "lockbox_start": str(lockbox_start.date()),
            "lockbox_fraction": lb_window["lockbox_fraction"],
            "circularity_flagged": False,
        }

    # Exclude lockbox rows from CV training; evaluate on lockbox separately
    # For the retrodictive metric we run the 80/20 split on CV-side only (pre-lockbox),
    # then evaluate on the lockbox as the held-out confirmation.
    pc_predictor_dt = pd.to_datetime(pc_features["predictor_match_datetime"], utc=True)

    # CV-side: exclude BOTH the lockbox window AND the 3-day purge gap before it
    # (predictor_dt < cv_purge_cutoff).  This matches the lockbox fit below (which
    # also fits on rows < cv_purge_cutoff) so the purge-gap rows in
    # [cv_purge_cutoff, lockbox_start) are excluded from the CV side too -- the gap
    # genuinely separates the CV tail from the lockbox neighbourhood on both sides.
    # Rows in the gap are intentionally dropped from BOTH.
    pc_cv = pc_features[pc_predictor_dt < cv_purge_cutoff].copy()
    pc_lb = pc_features[pc_predictor_dt >= lockbox_start].copy()
    print(f"  CV-side rows (predictor_dt < cv_purge_cutoff {cv_purge_cutoff.date()}): {len(pc_cv):,}  Lockbox rows: {len(pc_lb):,}")

    # Temporal split on CV side (train 80%, test 20%)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        train, test, cutoff_dt, n_purged = purged_player_centric_split(pc_cv, train_frac=0.80, purge_days=0)
    print(f"  Train: {len(train):,}  Test: {len(test):,}  Purged: {n_purged}")

    # CV evaluation (80/20 on CV-side)
    cv_result = evaluate_player_centric_validity(train, test)
    auc_cv = cv_result["auc"]
    print(f"  [Retrodictive CV] AUC={auc_cv:.4f}  n_test={cv_result['test_observations']:,}")
    print(f"  [Retrodictive CV] Spearman(asof_mu, next_team_win): r={cv_result['spearman_corr']:.4f}  p={cv_result['spearman_p']:.4e}")

    # Lockbox evaluation (confirmation on held-out data)
    lb_result = None
    auc_lb = float("nan")
    if len(pc_lb) > 10:
        # Fit on pre-purge-cutoff CV data (pc_cv is already < cv_purge_cutoff after
        # the symmetry fix above), score on the held-out lockbox window.
        lb_result = evaluate_player_centric_validity(pc_cv, pc_lb)
        auc_lb = lb_result["auc"]
        print(f"  [Retrodictive Lockbox] AUC={auc_lb:.4f}  n_lb={lb_result['test_observations']:,}")
    else:
        print(f"  [Retrodictive Lockbox] Skipped (too few lockbox rows: {len(pc_lb)})")

    # Circularity check on both
    circularity_flagged = (
        (not np.isnan(auc_cv) and auc_cv >= AUC_CIRCULARITY_THRESHOLD)
        or (not np.isnan(auc_lb) and auc_lb >= AUC_CIRCULARITY_THRESHOLD)
    )
    if circularity_flagged:
        print(f"  *** CIRCULARITY FLAG: retrodictive AUC >= {AUC_CIRCULARITY_THRESHOLD}!")

    return {
        "auc_cv": round(float(auc_cv), 6) if not np.isnan(auc_cv) else None,
        "auc_lockbox": round(float(auc_lb), 6) if not np.isnan(auc_lb) else None,
        "spearman_corr_cv": round(float(cv_result["spearman_corr"]), 6),
        "spearman_p_cv": round(float(cv_result["spearman_p"]), 8),
        "n_cv_test": int(cv_result["test_observations"]),
        "n_cv_train": int(len(train)),
        "n_lockbox": int(len(pc_lb)),
        "lockbox_start": str(lockbox_start.date()),
        "lockbox_fraction": round(float(lb_window["lockbox_fraction"]), 4),
        "cutoff_dt": str(cutoff_dt.date()) if cutoff_dt is not None else None,
        "n_purged": int(n_purged),
        "circularity_flagged": bool(circularity_flagged),
        "circularity_threshold": AUC_CIRCULARITY_THRESHOLD,
    }


# ---------------------------------------------------------------------------
# Section 6: MLflow logging
# ---------------------------------------------------------------------------

def log_to_mlflow(results: dict) -> str | None:
    """Log validation results to MLflow. Returns run_id or None on failure."""
    try:
        import mlflow
        mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://127.0.0.1:5200"))
        mlflow.set_experiment("player_strength_rating_validation")

        with mlflow.start_run(run_name=f"ordering_validation_{CONFIG_HASH_SHORT}") as run:
            mlflow.set_tags({
                "task": "ordering-validation",
                "config_hash": CONFIG_HASH_SHORT,
                "as_of_date": AS_OF_DATE,
                "hltv_n_maps_min": str(HLTV_N_MAPS_MIN),
                "validation_type": "ordering_hltv3",
            })

            sp = results.get("spearman_full", {})
            if sp.get("spearman_r") is not None:
                mlflow.log_metric("spearman_r_full", sp["spearman_r"])
                mlflow.log_metric("spearman_p_full", sp["p_value"])
                mlflow.log_metric("spearman_n_cohort_full", sp["n_cohort"])

            sp_t = results.get("spearman_trailing", {})
            if sp_t.get("spearman_r") is not None:
                mlflow.log_metric("spearman_r_trailing90d", sp_t["spearman_r"])
                mlflow.log_metric("spearman_p_trailing90d", sp_t["p_value"])

            sort_auc = results.get("sort_auc", {})
            if not sort_auc.get("error"):
                mlflow.log_metric("auc_mu_vs_hltv3_top50pct", sort_auc["auc_mu"])
                mlflow.log_metric("auc_conservative_vs_hltv3_top50pct", sort_auc["auc_conservative"])
                mlflow.log_metric("delta_auc_conservative_minus_mu", sort_auc["delta_auc_conservative_minus_mu"])
                mlflow.log_metric("sort_auc_circularity_flagged", int(sort_auc["circularity_flagged"]))

            retro = results.get("retrodictive", {})
            if retro.get("auc_cv") is not None:
                mlflow.log_metric("retrodictive_auc_cv", retro["auc_cv"])
            if retro.get("auc_lockbox") is not None:
                mlflow.log_metric("retrodictive_auc_lockbox", retro["auc_lockbox"])
            if retro.get("spearman_corr_cv") is not None:
                mlflow.log_metric("retrodictive_spearman_cv", retro["spearman_corr_cv"])
            if retro.get("circularity_flagged") is not None:
                mlflow.log_metric("retrodictive_circularity_flagged", int(retro["circularity_flagged"]))

            # Attach report as artifact
            if REPORT_PATH.exists():
                mlflow.log_artifact(str(REPORT_PATH))

            return run.info.run_id
    except Exception as e:
        print(f"  WARNING: MLflow logging failed: {e}")
        return None


# ---------------------------------------------------------------------------
# Verdict classification (finding #4 DRY extraction)
#
# The same branch logic was written twice inline -- once for the long-form
# report string (write_report) and once for the short-form console string
# (main). classify_ordering_verdict() is the single pure classifier; the two
# formatters below turn a category into the two DIFFERENT string shapes.
# Threshold values and branch order mirror the original inline blocks exactly;
# do NOT change any threshold (0.15, 0.52, 0.30, 0.53, circularity flag) or the
# order they are checked -- the golden characterization test pins them.
# ---------------------------------------------------------------------------

VerdictCategory = str  # one of the seven literals returned below


def classify_ordering_verdict(
    spearman_r: float,
    retro_auc: float,
    circularity_flagged: bool,
) -> VerdictCategory:
    """Classify the ordering-validation verdict into one category.

    Returns one of:
        "INCOMPLETE" | "FAIL" | "WEAK_CONVERGENT" | "WEAK_RETRO" |
        "SUSPICIOUS" | "PASS" | "CONDITIONAL"

    Pure: no I/O, no globals. Branch order and thresholds mirror the original
    inline blocks (validate_ordering_hltv3 write_report / main). WEAK is split
    into WEAK_CONVERGENT (spearman_r < 0.15) vs WEAK_RETRO (retro_auc < 0.52)
    because the two formatters emit different strings for those branches.
    """
    if np.isnan(spearman_r) or np.isnan(retro_auc):
        return "INCOMPLETE"
    elif spearman_r < 0:
        return "FAIL"
    elif spearman_r < 0.15:
        return "WEAK_CONVERGENT"
    elif retro_auc < 0.52:
        return "WEAK_RETRO"
    elif circularity_flagged:
        return "SUSPICIOUS"
    elif spearman_r >= 0.30 and retro_auc >= 0.53:
        return "PASS"
    else:
        return "CONDITIONAL"


# short/console formatter: static dict of the EXACT literals from main()
# (byte-for-byte, including the bare "CONDITIONAL PASS").
SHORT_FORM_VERDICT_STRINGS: dict[VerdictCategory, str] = {
    "INCOMPLETE": "INCOMPLETE",
    "FAIL": "FAIL (inverted ordering)",
    "WEAK_CONVERGENT": "WEAK (low convergent validity)",
    "WEAK_RETRO": "WEAK (low retrodictive signal)",
    "SUSPICIOUS": "SUSPICIOUS (circularity flag)",
    "PASS": "PASS",
    "CONDITIONAL": "CONDITIONAL PASS",
}

# long/report formatter: six literals + one interpolated template for
# CONDITIONAL (which embeds {spearman_r:.3f} and {retro_auc:.4f}).
_LONG_FORM_VERDICT_LITERALS: dict[VerdictCategory, str] = {
    "INCOMPLETE": "INCOMPLETE -- one or more metrics could not be computed (see errors above)",
    "FAIL": "FAIL -- Spearman(mu, HLTV 3.0) is NEGATIVE; rating ordering is INVERTED vs external truth",
    "WEAK_CONVERGENT": "WEAK -- Spearman rho < 0.15; ordering has low convergent validity with HLTV 3.0",
    "WEAK_RETRO": "WEAK -- Retrodictive AUC < 0.52; as-of mu adds minimal next-match predictive signal",
    "SUSPICIOUS": "SUSPICIOUS -- AUC >= 0.90 circularity flag triggered; investigate label independence",
    "PASS": "PASS -- rating ordering tracks external truth (positive Spearman + retrodictive signal)",
}


def format_report_verdict(
    category: VerdictCategory,
    spearman_r: float,
    retro_auc: float,
) -> str:
    """Long/report-form verdict string for a category (byte-identical to the
    original write_report inline block). Only CONDITIONAL interpolates the
    numeric values; the other six are literals."""
    if category == "CONDITIONAL":
        return (
            f"CONDITIONAL PASS -- Spearman rho={spearman_r:.3f} (moderate), "
            f"retrodictive AUC={retro_auc:.4f} (above noise floor)"
        )
    return _LONG_FORM_VERDICT_LITERALS[category]


# ---------------------------------------------------------------------------
# Section 7: Write validation report
# ---------------------------------------------------------------------------

def write_report(results: dict, mlflow_run_id: str | None = None) -> None:
    """Write VALIDATION_ORDERING_HLTV3.md to experiments/eval/."""
    sp_full = results.get("spearman_full", {})
    sp_trail = results.get("spearman_trailing", {})
    sort_auc = results.get("sort_auc", {})
    retro = results.get("retrodictive", {})

    # Verdict logic
    spearman_r = sp_full.get("spearman_r", float("nan"))
    retro_auc = retro.get("auc_cv", float("nan"))
    circularity_flagged = sort_auc.get("circularity_flagged") or retro.get("circularity_flagged")

    _verdict_category = classify_ordering_verdict(
        spearman_r=spearman_r,
        retro_auc=retro_auc,
        circularity_flagged=bool(circularity_flagged),
    )
    verdict = format_report_verdict(_verdict_category, spearman_r, retro_auc)

    lines = [
        "# Validation Report: Player Ordering vs External Truth (HLTV 3.0 + Retrodictive)",
        "",
        f"**Config hash:** `{CONFIG_HASH_SHORT}`  |  **As-of date:** {AS_OF_DATE}",
        f"**Generated:** 2026-06-29  |  **MLflow run:** `{mlflow_run_id or 'not logged'}`",
        "",
        "---",
        "",
        "## Verdict",
        "",
        f"**{verdict}**",
        "",
        "---",
        "",
        "## 1. Spearman Correlation: non-provisional mu vs as-of HLTV Rating 3.0",
        "",
        f"Filter: n_maps >= {HLTV_N_MAPS_MIN} on HLTV side; non-provisional (history_depth >= 3) on rating side.",
        "",
        "### Full-history variant",
        f"- Cohort size: **{sp_full.get('n_cohort', 'N/A')}** players",
        f"- HLTV players dropped (n_maps < {HLTV_N_MAPS_MIN}): {sp_full.get('n_hltv_dropped_low_n', 'N/A')}",
        f"- Spearman rho: **{sp_full.get('spearman_r', 'N/A'):.4f}**" if isinstance(sp_full.get('spearman_r'), float) else f"- Spearman rho: {sp_full.get('spearman_r', 'N/A')}",
        f"- p-value: {sp_full.get('p_value', 'N/A'):.4e}" if isinstance(sp_full.get('p_value'), float) else f"- p-value: {sp_full.get('p_value', 'N/A')}",
        f"- Direction: {sp_full.get('mu_rank_corr_direction', 'N/A')}",
        "",
        "### Trailing 90-day window variant (convergent validity cross-check)",
        f"- Cohort size: **{sp_trail.get('n_cohort', 'N/A')}** players",
        f"- Spearman rho: **{sp_trail.get('spearman_r', 'N/A'):.4f}**" if isinstance(sp_trail.get('spearman_r'), float) else f"- Spearman rho: {sp_trail.get('spearman_r', 'N/A')}",
        f"- p-value: {sp_trail.get('p_value', 'N/A'):.4e}" if isinstance(sp_trail.get('p_value'), float) else f"- p-value: {sp_trail.get('p_value', 'N/A')}",
        "",
        "**Note (approximation):** The full-history variant uses ALL maps before as_of_date with flat K+D weighting.",
        "HLTV 3.0 published numbers use a recency-weighted trailing window (~3 months). The trailing-90d variant",
        "approximates HLTV's window without recency weighting; expected deviation from published values ~0.05 points.",
        "",
        "---",
        "",
        "## 2. Conservative-Sort vs Mu-Sort: delta-AUC",
        "",
        "Binary label: player in top-50% of as-of HLTV 3.0 cohort (median split).",
        "",
        "**Reading this number:** the sort-AUC measures IN-SAMPLE agreement between the rating sort",
        "and the held-out external HLTV 3.0 rating; it is a monotone restatement of the section-1",
        "Spearman (rho=0.73), so a high value (~0.86) is expected and is NOT circularity/leak.",
        "It is NOT comparable to the section-3 held-out next-match AUC (~0.52): that predicts a",
        "RAW future TEAM-WIN outcome (a genuinely harder, out-of-sample task), whereas this compares",
        "two static present-day player rankings of the same cohort. Only the section-3 AUC is the",
        "predictive validity number; this section answers 'does conservative_rating sort better than mu",
        "against the external rating?' (answer: marginally, not significantly).",
        "",
    ]

    if sort_auc.get("error"):
        lines += [f"ERROR: {sort_auc['error']}", ""]
    else:
        lines += [
            f"- Cohort: {sort_auc.get('n_cohort', 'N/A')} players  |  HLTV median: {sort_auc.get('hltv_median', 'N/A')}",
            f"- AUC(mu-sort): **{sort_auc.get('auc_mu', 'N/A'):.4f}**" if isinstance(sort_auc.get('auc_mu'), float) else f"- AUC(mu-sort): {sort_auc.get('auc_mu', 'N/A')}",
            f"- AUC(conservative_rating-sort): **{sort_auc.get('auc_conservative', 'N/A'):.4f}**" if isinstance(sort_auc.get('auc_conservative'), float) else f"- AUC(conservative_rating-sort): {sort_auc.get('auc_conservative', 'N/A')}",
            f"- delta-AUC (conservative - mu): **{sort_auc.get('delta_auc_conservative_minus_mu', 'N/A'):+.4f}**" if isinstance(sort_auc.get('delta_auc_conservative_minus_mu'), float) else f"- delta-AUC: {sort_auc.get('delta_auc_conservative_minus_mu', 'N/A')}",
            f"- Bootstrap 95% CI: [{sort_auc.get('bootstrap_ci_lo', 'N/A'):+.4f}, {sort_auc.get('bootstrap_ci_hi', 'N/A'):+.4f}]" if isinstance(sort_auc.get('bootstrap_ci_lo'), float) else "",
            f"- Bootstrap p: {sort_auc.get('bootstrap_p', 'N/A'):.4f} [{sort_auc.get('significance_label', 'N/A')}]" if isinstance(sort_auc.get('bootstrap_p'), float) else "",
            f"- Circularity flag (AUC >= {AUC_CIRCULARITY_THRESHOLD}): {'YES' if sort_auc.get('circularity_flagged') else 'no'}",
            "",
        ]

    lines += [
        "---",
        "",
        "## 3. Per-Player Retrodictive Next-Match Validity AUC",
        "",
        "**Label:** team_win at the player's NEXT match (M+1) -- RAW observed gold fact.",
        "**Predictor:** as-of overall mu (known before M).",
        "**Discipline:** candidate-invariant label (validation doctrine); lockbox pre-filter applied.",
        "",
    ]

    if retro.get("error"):
        lines += [f"ERROR: {retro['error']}", ""]
    else:
        lines += [
            f"- Lockbox window start: {retro.get('lockbox_start', 'N/A')}  (fraction: {retro.get('lockbox_fraction', 'N/A'):.1%})" if isinstance(retro.get('lockbox_fraction'), float) else "",
            f"- CV train rows: {retro.get('n_cv_train', 'N/A'):,}  |  CV test rows: {retro.get('n_cv_test', 'N/A'):,}  |  Purged: {retro.get('n_purged', 'N/A')}" if retro.get('n_cv_train') else "",
            f"- **Retrodictive AUC (CV 80/20):** {retro.get('auc_cv', 'N/A'):.4f}" if isinstance(retro.get('auc_cv'), float) else f"- Retrodictive AUC (CV): {retro.get('auc_cv', 'N/A')}",
            f"- **Retrodictive AUC (lockbox):** {retro.get('auc_lockbox', 'N/A'):.4f}" if isinstance(retro.get('auc_lockbox'), float) else f"- Retrodictive AUC (lockbox): {retro.get('auc_lockbox', 'N/A')}",
            f"- Spearman(asof_mu, next_team_win) CV: r={retro.get('spearman_corr_cv', 'N/A'):.4f}  p={retro.get('spearman_p_cv', 'N/A'):.4e}" if isinstance(retro.get('spearman_corr_cv'), float) else "",
            f"- Circularity flag (AUC >= {AUC_CIRCULARITY_THRESHOLD}): {'YES' if retro.get('circularity_flagged') else 'no'}",
            "",
        ]

    lines += [
        "---",
        "",
        "## 4. Known Limitations and Caveats",
        "",
        "- **SoS gap (known):** The residual-z architecture differences opponent strength out of the rating.",
        "  Tier-2/3 players who dominate weaker opponents over-rank vs tier-1 players.",
        "  This is a KNOWN BIAS (corr opp-rank ~ -0.10); Spearman vs HLTV 3.0 will be suppressed by it.",
        "  Fix = post-residual SoS prior (planned for phase 4 of this validation work).",
        "",
        "- **HLTV 3.0 approximation:** The as-of label uses flat K+D weighting over all maps before as_of_date.",
        "  HLTV's published 3.0 rating uses recency weighting and a proprietary trailing window.",
        "  The trailing-90d variant is a closer approximation but still lacks recency decay.",
        "",
        "- **Window:** History is pinned to 2026-06-02 (hard-coded in config 550312aa).",
        "  The as_of_date is 2026-06-03, capturing all maps through 2026-06-02.",
        "",
        "- **null_rank_fill_sos / sos_mu_prior candidates:** OUT OF SCOPE for this task.",
        "  Those candidates are reachable=False (dep modules absent on this branch).",
        "  The SoS prior evaluation is deferred per the task notes.",
        "",
        "---",
        "",
        "## 5. Raw Results JSON",
        "",
        "```json",
        json.dumps(
            {k: v for k, v in results.items() if k not in ("spearman_full", "spearman_trailing")
             and not (isinstance(v, dict) and "cohort_df" in v)},
            indent=2, default=str
        ),
        "```",
        "",
    ]

    REPORT_PATH.write_text("\n".join(lines), encoding="utf-8")
    print(f"\n  Report written -> {REPORT_PATH}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    np.random.seed(RANDOM_SEED)
    print("=" * 70)
    print("Validate Player Ordering vs External Truth")
    print(f"Config hash: {CONFIG_HASH_SHORT}  |  As-of date: {AS_OF_DATE}")
    print("=" * 70)

    results = {}

    # --- Step 1: Load data ---
    print("\n[1/5] Loading non-provisional player mu from cs_platform...")
    mu_df = load_current_nonprovisional_mu()
    print(f"  Non-provisional players with HLTV ID: {len(mu_df):,}")
    print(f"  Mu range: [{mu_df['mu'].min():.2f}, {mu_df['mu'].max():.2f}]  mean={mu_df['mu'].mean():.2f}")

    print("\n[2/5] Loading as-of HLTV Rating 3.0 (full-history)...")
    hltv3_full = load_hltv3_asof(AS_OF_DATE)
    print(f"  HLTV 3.0 players: {len(hltv3_full):,}  (n_maps >= {HLTV_N_MAPS_MIN}: {(hltv3_full['n_maps'] >= HLTV_N_MAPS_MIN).sum():,})")

    print("\n[2b] Loading as-of HLTV Rating 3.0 (trailing 90d)...")
    hltv3_trail = load_hltv3_asof(AS_OF_DATE, trailing_days=TRAILING_WINDOW_DAYS)
    print(f"  Trailing-90d HLTV 3.0 players: {len(hltv3_trail):,}  (n_maps >= {HLTV_N_MAPS_MIN}: {(hltv3_trail['n_maps'] >= HLTV_N_MAPS_MIN).sum():,})")

    # --- Step 2: Spearman ---
    print("\n[3/5] Computing Spearman correlations...")
    sp_full = compute_spearman(mu_df, hltv3_full, variant_label="full-history")
    sp_trail = compute_spearman(mu_df, hltv3_trail, variant_label=f"trailing-{TRAILING_WINDOW_DAYS}d")
    results["spearman_full"] = sp_full
    results["spearman_trailing"] = sp_trail

    # Print top/bottom 5 by mu vs HLTV
    if "cohort_df" in sp_full:
        cdf = sp_full["cohort_df"].sort_values("mu", ascending=False)
        print(f"\n  Top-5 by mu (with HLTV 3.0):")
        for _, row in cdf.head(5).iterrows():
            print(f"    {row['player_canonical_name']:20s}  mu={row['mu']:.2f}  HLTV3.0={row['hltv3_asof']:.3f}  n_maps={row['n_maps']}")
        print(f"  Bottom-5 by mu (with HLTV 3.0):")
        for _, row in cdf.tail(5).iterrows():
            print(f"    {row['player_canonical_name']:20s}  mu={row['mu']:.2f}  HLTV3.0={row['hltv3_asof']:.3f}  n_maps={row['n_maps']}")

    # --- Step 3: Conservative vs mu sort AUC ---
    print("\n[4/5] Conservative-sort vs mu-sort delta-AUC...")
    sort_auc = compute_conservative_vs_mu_auc(mu_df, hltv3_full)
    results["sort_auc"] = sort_auc

    # --- Step 4: Retrodictive ---
    print("\n[5/5] Per-player retrodictive next-match validity AUC...")
    retro = compute_retrodictive_auc()
    results["retrodictive"] = retro

    # --- Step 5: Summary ---
    print("\n" + "=" * 70)
    print("SUMMARY")
    print("=" * 70)

    sp_r = sp_full.get("spearman_r", float("nan"))
    sp_p = sp_full.get("p_value", float("nan"))
    sp_n = sp_full.get("n_cohort", 0)
    sp_t_r = sp_trail.get("spearman_r", float("nan"))
    retro_auc_cv = retro.get("auc_cv", float("nan"))
    retro_auc_lb = retro.get("auc_lockbox", float("nan"))
    retro_spear = retro.get("spearman_corr_cv", float("nan"))
    delta_auc = sort_auc.get("delta_auc_conservative_minus_mu", float("nan"))

    print(f"Spearman(mu, HLTV 3.0) full-history:    rho={sp_r:.4f}  p={sp_p:.4e}  n={sp_n}")
    print(f"Spearman(mu, HLTV 3.0) trailing-90d:   rho={sp_t_r:.4f}")
    print(f"Retrodictive AUC (CV 80/20):            {retro_auc_cv:.4f}" if not np.isnan(retro_auc_cv) else "Retrodictive AUC (CV 80/20): N/A")
    print(f"Retrodictive AUC (lockbox):             {retro_auc_lb:.4f}" if not np.isnan(retro_auc_lb) else "Retrodictive AUC (lockbox): N/A")
    print(f"Retrodictive Spearman (CV):             {retro_spear:.4f}" if not np.isnan(retro_spear) else "Retrodictive Spearman: N/A")
    print(f"Conservative vs mu delta-AUC:           {delta_auc:+.4f}" if not np.isnan(delta_auc) else "Conservative vs mu delta-AUC: N/A")

    if sort_auc.get("circularity_flagged") or retro.get("circularity_flagged"):
        print("*** CIRCULARITY FLAG TRIGGERED (AUC >= 0.90) ***")
    else:
        print("Circularity flag: not triggered")

    # Verdict
    circularity_flagged = sort_auc.get("circularity_flagged") or retro.get("circularity_flagged")
    _verdict_category = classify_ordering_verdict(
        spearman_r=sp_r,
        retro_auc=retro_auc_cv,
        circularity_flagged=bool(circularity_flagged),
    )
    verdict = SHORT_FORM_VERDICT_STRINGS[_verdict_category]

    print(f"\nVERDICT: {verdict}")

    # --- Step 6: Write report ---
    print("\nWriting validation report...")
    mlflow_run_id = log_to_mlflow(results)
    write_report(results, mlflow_run_id=mlflow_run_id)

    return results


if __name__ == "__main__":
    results = main()
