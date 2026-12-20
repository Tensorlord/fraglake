"""
experiments/eval/weighting_rollup.py
======================================
W2.1 + W2.3 — Overall-rollup weight tuning, sniping in/out, and learned
supervised rollup.  VIEW-cost only: pure pandas over the published
`player_strength_rating_history` table.  No engine run, no re-score.

Usage
-----
    PYTHONPATH=. /c/Python312/python.exe experiments/eval/weighting_rollup.py

Outline
-------
1. Load all 6 component rows from the raw history table (includes 'sniping').
2. Sanity gate: recompute overall with production weights (sniping OUT) and
   assert it reproduces `v_player_strength_ratings_history` (component='overall')
   within tolerance (max abs diff < 1e-6 on dashboard_rating).
3. W2.1 — weight grid (>=4 candidates, including baseline, sniping-in variants).
4. W2.3 — supervised rollup: fit held-out logistic on 6-component team-aggregated
   as-of diffs; report CV AUC/log-loss/Brier + learned coefficients.
5. Append results to experiments/eval/RESULTS.md.

## Decisions (appended to RESULTS.md)

- **Raw history load**: we load from `hltv_ml.player_strength_rating_history` (the
  base table, NOT the view) filtered to the same config_hash.  This gives us all 6
  components including 'sniping' which the view excludes from the overall rollup.

- **Rollup formula**: for dashboard_rating, mu, and sigma the production view uses
  a weighted sum of COALESCE(value, default).  We mirror this exactly:
    overall_dr = sum(w_c * COALESCE(dr_c, 50.0) for c in components)
    overall_mu = sum(w_c * COALESCE(mu_c, 25.0)  for c in components)
    overall_sigma = sqrt(sum((w_c * COALESCE(sigma_c, 8.333))^2 for c in components))
  history_depth = MIN over components (same as view).
  is_provisional = ANY component is provisional (same as view).

- **Injection path**: evaluate_backtest() now accepts `injected_overall`, a per-
  (player_steam_id, match_id) DataFrame of recomputed overall rows.  When provided
  it replaces the view-based 'overall' rows.  When None, it falls back to the view
  (byte-identical to the baseline).

- **W2.3 feature**: for each (match_id, map_partition), team-aggregate the as-of
  per-component ratings (mean across the 5 players on each side) to produce 12
  features (6 components × 2 sides diff = 6 diff features).  Temporal split
  matches the E0.1 split (same train_frac=0.80 on unique match_datetimes).

- **W2.3 model**: LogisticRegression(C=1.0) on the 6 component diffs (scaled).
  Coefficients reveal each component's marginal predictive value.  We also report
  5-fold time-blocked CV AUC as the primary CV metric.

- **Sniping coverage**: sniping has sparse coverage (many players have no sniping
  history at all).  For players without a sniping rating at the as-of point, we
  use cold-start mu=25.0 / dr=50.0 (same COALESCE logic as the view).  This means
  including sniping is implicitly down-weighted for players who rarely AWP.
"""
from __future__ import annotations

import os
import pathlib
import warnings
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", category=UserWarning)

# ── Import the harness ──────────────────────────────────────────────────
from experiments.eval import _db
from experiments.eval.baseline_manifest import get_or_warn_baseline_auc
from experiments.eval.predictive_backtest import (
    CONFIG_HASH,
    CONFIG_HASH_SHORT,
    COLD_START_MU,
    COLD_START_SIGMA,
    COLD_START_DASHBOARD_RATING,
    RESULTS_PATH,
    load_map_outcomes,
    load_player_map_membership,
    compute_asof_ratings,
    make_temporal_split,
    evaluate_map_outcome,
    evaluate_backtest,
    _write_results_md,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

PROD_WEIGHTS: Dict[str, float] = {
    "combat": 0.50,
    "opening": 0.20,
    "trading": 0.15,
    "utility": 0.05,
    "clutch": 0.10,
    # sniping EXCLUDED in baseline
}

ALL_COMPONENTS = ["combat", "opening", "trading", "utility", "clutch", "sniping"]

COLD_START_DASHBOARD_UNCERTAINTY = 20.0

RESULTS_PATH_W2 = RESULTS_PATH  # same file as the baseline

# ---------------------------------------------------------------------------
# Load raw 6-component history (includes sniping)
# ---------------------------------------------------------------------------

def load_component_history() -> pd.DataFrame:
    """Load all 6 component rows (incl. sniping) from the raw history table.

    Returns DataFrame with columns:
        player_steam_id, component, match_id, match_datetime, mu, sigma,
        dashboard_rating, dashboard_uncertainty, history_depth, is_provisional,
        config_hash
    """
    conn = _db.platform_pg_conn()
    q = """
    SELECT
        player_steam_id,
        component,
        match_id,
        match_datetime,
        mu,
        sigma,
        dashboard_rating,
        dashboard_uncertainty,
        history_depth,
        is_provisional,
        config_hash
    FROM hltv_ml.player_strength_rating_history
    WHERE config_hash = %s
      AND player_steam_id IS NOT NULL
      AND player_steam_id <> '0'
      AND match_datetime IS NOT NULL
      AND component IN ('combat', 'opening', 'trading', 'utility', 'clutch', 'sniping')
    ORDER BY player_steam_id, component, match_datetime
    """
    df = pd.read_sql_query(q, conn, params=(CONFIG_HASH,))
    conn.close()
    df["match_id"] = df["match_id"].astype(str)
    df["player_steam_id"] = df["player_steam_id"].astype(str)
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], utc=True)
    return df


def load_view_overall() -> pd.DataFrame:
    """Load overall rows from the view (for sanity comparison only)."""
    conn = _db.platform_pg_conn()
    q = """
    SELECT
        player_steam_id,
        match_id,
        match_datetime,
        mu,
        sigma,
        dashboard_rating,
        dashboard_uncertainty,
        history_depth,
        is_provisional
    FROM hltv_ml.v_player_strength_ratings_history
    WHERE config_hash = %s
      AND component = 'overall'
      AND player_steam_id IS NOT NULL
      AND player_steam_id <> '0'
      AND match_datetime IS NOT NULL
    ORDER BY player_steam_id, match_datetime
    """
    df = pd.read_sql_query(q, conn, params=(CONFIG_HASH,))
    conn.close()
    df["match_id"] = df["match_id"].astype(str)
    df["player_steam_id"] = df["player_steam_id"].astype(str)
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], utc=True)
    return df


# ---------------------------------------------------------------------------
# Rollup computation
# ---------------------------------------------------------------------------

def compute_overall_from_components(
    component_df: pd.DataFrame,
    weights: Dict[str, float],
) -> pd.DataFrame:
    """Recompute per-(player_steam_id, match_id) overall from 6 component rows.

    The formula mirrors the production SQL view exactly:
      overall_mu = sum(w_c * COALESCE(mu_c, 25.0) for c in weights)
      overall_sigma = sqrt(sum((w_c * COALESCE(sigma_c, 8.333))^2 for c in weights))
      overall_dr = sum(w_c * COALESCE(dr_c, 50.0) for c in weights)
      overall_unc = sqrt(sum((w_c * COALESCE(unc_c, 20.0))^2 for c in weights))
      history_depth = MIN across components
      is_provisional = ANY component is provisional

    Parameters
    ----------
    component_df : DataFrame with rows for the components listed in ``weights``
        keys (and optionally other components which are ignored).
    weights : dict mapping component name -> weight (must sum to ~1.0)

    Returns
    -------
    DataFrame with columns:
        player_steam_id, match_id, match_datetime, mu, sigma, dashboard_rating,
        dashboard_uncertainty, history_depth, is_provisional, config_hash
    """
    assert abs(sum(weights.values()) - 1.0) < 1e-9, (
        f"Weights must sum to 1.0, got {sum(weights.values())}"
    )

    # Pivot to wide format: one row per (player_steam_id, match_id, match_datetime)
    # with columns for each component
    keep = component_df[component_df["component"].isin(weights)].copy()

    # We need match context (match_datetime, config_hash) from any component row.
    # Build separate series per component for mu, sigma, dr, unc, depth, provisional
    pivot_mu = keep.pivot_table(
        index=["player_steam_id", "match_id", "match_datetime", "config_hash"],
        columns="component",
        values="mu",
        aggfunc="first",
    )
    pivot_sigma = keep.pivot_table(
        index=["player_steam_id", "match_id", "match_datetime", "config_hash"],
        columns="component",
        values="sigma",
        aggfunc="first",
    )
    pivot_dr = keep.pivot_table(
        index=["player_steam_id", "match_id", "match_datetime", "config_hash"],
        columns="component",
        values="dashboard_rating",
        aggfunc="first",
    )
    pivot_unc = keep.pivot_table(
        index=["player_steam_id", "match_id", "match_datetime", "config_hash"],
        columns="component",
        values="dashboard_uncertainty",
        aggfunc="first",
    )
    pivot_depth = keep.pivot_table(
        index=["player_steam_id", "match_id", "match_datetime", "config_hash"],
        columns="component",
        values="history_depth",
        aggfunc="first",
    )
    pivot_prov = keep.pivot_table(
        index=["player_steam_id", "match_id", "match_datetime", "config_hash"],
        columns="component",
        values="is_provisional",
        aggfunc="max",  # any True -> provisional
    )

    # Compute weighted sums with COALESCE defaults
    overall_mu = sum(
        w * pivot_mu[c].fillna(COLD_START_MU) if c in pivot_mu.columns
        else w * COLD_START_MU
        for c, w in weights.items()
    )
    overall_sigma = np.sqrt(sum(
        (w * pivot_sigma[c].fillna(COLD_START_SIGMA)) ** 2 if c in pivot_sigma.columns
        else (w * COLD_START_SIGMA) ** 2
        for c, w in weights.items()
    ))
    overall_dr = sum(
        w * pivot_dr[c].fillna(COLD_START_DASHBOARD_RATING) if c in pivot_dr.columns
        else w * COLD_START_DASHBOARD_RATING
        for c, w in weights.items()
    )
    overall_unc = np.sqrt(sum(
        (w * pivot_unc[c].fillna(COLD_START_DASHBOARD_UNCERTAINTY)) ** 2 if c in pivot_unc.columns
        else (w * COLD_START_DASHBOARD_UNCERTAINTY) ** 2
        for c, w in weights.items()
    ))

    # history_depth = MIN across components present
    overall_depth = pivot_depth.min(axis=1, skipna=True)

    # is_provisional = any component provisional
    if not pivot_prov.empty and len(pivot_prov.columns) > 0:
        overall_prov = pivot_prov.max(axis=1).fillna(False).astype(bool)
    else:
        overall_prov = pd.Series(False, index=pivot_mu.index)

    result = pd.DataFrame({
        "mu": overall_mu,
        "sigma": overall_sigma,
        "dashboard_rating": overall_dr,
        "dashboard_uncertainty": overall_unc,
        "history_depth": overall_depth,
        "is_provisional": overall_prov,
    }, index=pivot_mu.index).reset_index()

    result["config_hash"] = CONFIG_HASH
    result["match_id"] = result["match_id"].astype(str)
    result["player_steam_id"] = result["player_steam_id"].astype(str)
    result["match_datetime"] = pd.to_datetime(result["match_datetime"], utc=True)

    return result


# ---------------------------------------------------------------------------
# Sanity gate
# ---------------------------------------------------------------------------

def sanity_gate(
    component_df: pd.DataFrame,
    view_overall: pd.DataFrame,
    tolerance: float = 1e-6,
) -> bool:
    """Assert that recomputed overall (with production weights) matches the view.

    Compares dashboard_rating on the inner join of (player_steam_id, match_id).

    Returns True on PASS, False on FAIL. Prints result.
    """
    recomputed = compute_overall_from_components(component_df, PROD_WEIGHTS)

    # Inner join on (player_steam_id, match_id)
    merged = recomputed.merge(
        view_overall[["player_steam_id", "match_id", "dashboard_rating"]].rename(
            columns={"dashboard_rating": "dr_view"}
        ),
        on=["player_steam_id", "match_id"],
        how="inner",
    )

    if len(merged) == 0:
        print("SANITY GATE FAIL: no rows matched between recomputed and view overall")
        return False

    # Assert dashboard_rating matches
    diff_dr = (merged["dashboard_rating"] - merged["dr_view"]).abs()
    max_diff_dr = diff_dr.max()
    mean_diff_dr = diff_dr.mean()
    n_rows = len(merged)
    n_recomputed = len(recomputed)
    n_view = len(view_overall)

    # Assert mu matches (inner join includes view mu col)
    merged_mu = recomputed.merge(
        view_overall[["player_steam_id", "match_id", "mu"]].rename(
            columns={"mu": "mu_view"}
        ),
        on=["player_steam_id", "match_id"],
        how="inner",
    )
    diff_mu = (merged_mu["mu"] - merged_mu["mu_view"]).abs()
    max_diff_mu = diff_mu.max()
    mean_diff_mu = diff_mu.mean()

    dr_ok = max_diff_dr < tolerance
    mu_ok = max_diff_mu < tolerance

    if dr_ok and mu_ok:
        print(
            f"SANITY GATE PASS: "
            f"max|dr_recomputed - dr_view| = {max_diff_dr:.2e} < {tolerance:.0e}  |  "
            f"max|mu_recomputed - mu_view| = {max_diff_mu:.2e} < {tolerance:.0e} "
            f"(n={n_rows:,} matched rows; recomputed={n_recomputed:,}, view={n_view:,})"
        )
        return True
    else:
        if not dr_ok:
            worst = merged.assign(diff_dr=diff_dr).nlargest(5, "diff_dr")[
                ["player_steam_id", "match_id", "dashboard_rating", "dr_view"]
            ]
            print(
                f"SANITY GATE FAIL (dashboard_rating): max|recomputed - view| = "
                f"{max_diff_dr:.6f} >= {tolerance:.0e} "
                f"(mean diff={mean_diff_dr:.6f}, n={n_rows:,} rows)\n"
                f"Top 5 worst rows:\n{worst}"
            )
        if not mu_ok:
            worst_mu = merged_mu.assign(diff_mu=diff_mu).nlargest(5, "diff_mu")[
                ["player_steam_id", "match_id", "mu", "mu_view"]
            ]
            print(
                f"SANITY GATE FAIL (mu): max|recomputed - view| = "
                f"{max_diff_mu:.6f} >= {tolerance:.0e} "
                f"(mean diff={mean_diff_mu:.6f}, n={len(merged_mu):,} rows)\n"
                f"Top 5 worst rows:\n{worst_mu}"
            )
        return False


# ---------------------------------------------------------------------------
# W2.1 — Weight grid helpers
# ---------------------------------------------------------------------------

WEIGHT_GRID: List[Tuple[str, Dict[str, float]]] = [
    # Candidate 0: baseline (current production weights, sniping OUT)
    ("W2.1-baseline (combat.50 open.20 trade.15 util.05 clutch.10, snipe OUT)",
     {"combat": 0.50, "opening": 0.20, "trading": 0.15, "utility": 0.05, "clutch": 0.10}),

    # Candidate 1: flatter weights (sniping OUT)
    ("W2.1-flat (combat.35 open.25 trade.20 util.10 clutch.10, snipe OUT)",
     {"combat": 0.35, "opening": 0.25, "trading": 0.20, "utility": 0.10, "clutch": 0.10}),

    # Candidate 2: combat-heavier (sniping OUT)
    ("W2.1-combat-heavy (combat.60 open.15 trade.12 util.05 clutch.08, snipe OUT)",
     {"combat": 0.60, "opening": 0.15, "trading": 0.12, "utility": 0.05, "clutch": 0.08}),

    # Candidate 3: sniping INCLUDED (6 components)
    ("W2.1-snipe-in (combat.45 open.18 trade.13 util.05 clutch.09 snipe.10)",
     {"combat": 0.45, "opening": 0.18, "trading": 0.13, "utility": 0.05,
      "clutch": 0.09, "sniping": 0.10}),

    # Candidate 4: sniping small weight
    ("W2.1-snipe-small (combat.48 open.20 trade.15 util.05 clutch.09 snipe.03)",
     {"combat": 0.48, "opening": 0.20, "trading": 0.15, "utility": 0.05,
      "clutch": 0.09, "sniping": 0.03}),
]


# ---------------------------------------------------------------------------
# W2.3 — Supervised rollup
# ---------------------------------------------------------------------------

def build_component_map_features(
    component_df: pd.DataFrame,
    player_map: pd.DataFrame,
    map_outcomes: pd.DataFrame,
    components: List[str] = ALL_COMPONENTS,
) -> pd.DataFrame:
    """Build per-(match_id, map_partition) feature rows with 6 as-of component diffs.

    For each (match_id, map_partition):
      - For each component c, compute team_A_asof_mu_c and team_B_asof_mu_c
        (mean of 5 players' as-of mu for that component).
      - Feature_c = team_A_asof_mu_c - team_B_asof_mu_c
      - Label = 1 if team_A wins, 0 if team_B wins.

    Team A/B assignment: deterministic with the same seed=42 RNG used in the
    harness to ensure orientation is consistent across components.

    Parameters
    ----------
    component_df : DataFrame with all 6 component rows (incl. sniping).
                   Should already have `asof_mu` from compute_asof_ratings().
    player_map   : from load_player_map_membership()
    map_outcomes : from load_map_outcomes()
    components   : list of component names to include as features

    Returns DataFrame with columns:
        match_id, map_partition, match_datetime, win_label,
        feat_<c> for each component c (= team_A_c_asof_mu - team_B_c_asof_mu)
    """
    # For each component, build per-(match_id, player_steam_id) as-of mu
    # We need the as-of frame (computed by compute_asof_ratings on component_df)
    asof = compute_asof_ratings(component_df)

    pm = player_map[["match_id", "map_partition", "player_steam_id", "team_hltv_id"]].copy()

    rng = np.random.default_rng(seed=42)

    # Get unique map list from map_outcomes
    maps_df = map_outcomes[["match_id", "map_partition", "match_datetime", "team_hltv_id", "win_label"]].copy()

    # Pivot map outcomes to (match_id, map_partition) -> {team_a, team_b, win_label_a}
    # Use the same RNG assignment as in predictive_backtest.py
    team_pivot = (
        maps_df.groupby(["match_id", "map_partition"])["team_hltv_id"]
        .apply(list)
        .reset_index()
        .rename(columns={"team_hltv_id": "teams"})
    )
    team_pivot = team_pivot[team_pivot["teams"].apply(len) == 2].copy()

    def _assign_ab(row):
        teams = row["teams"]
        flip = rng.integers(2)
        a, b = (teams[0], teams[1]) if flip == 0 else (teams[1], teams[0])
        return pd.Series({"team_a": a, "team_b": b})

    # NOTE: relies on groupby producing default-sorted (match_id, map_partition)
    # order so the seed=42 RNG flip sequence is identical to the baseline path in
    # predictive_backtest (same sort keys). Keep this sort order if refactoring.
    ab = team_pivot.apply(_assign_ab, axis=1)
    team_pivot = pd.concat([team_pivot[["match_id", "map_partition"]], ab], axis=1)

    # Get win labels (team_a wins?)
    win_a = maps_df[maps_df["win_label"] == 1][["match_id", "map_partition", "team_hltv_id"]].rename(
        columns={"team_hltv_id": "winner_team"}
    )
    team_pivot = team_pivot.merge(win_a, on=["match_id", "map_partition"], how="inner")
    team_pivot["win_label"] = (team_pivot["team_a"] == team_pivot["winner_team"]).astype(int)

    # Join match_datetime
    dt_map = map_outcomes[["match_id", "map_partition", "match_datetime"]].drop_duplicates()
    team_pivot = team_pivot.merge(dt_map, on=["match_id", "map_partition"], how="left")

    # For each component, build team-aggregated as-of mu
    feature_rows = team_pivot.copy()

    for comp in components:
        comp_asof = asof[asof["component"] == comp][
            ["match_id", "player_steam_id", "asof_mu"]
        ].copy()

        # Join players to their team membership
        comp_pm = pm.merge(comp_asof, on=["match_id", "player_steam_id"], how="left")
        comp_pm["asof_mu"] = comp_pm["asof_mu"].fillna(COLD_START_MU)

        # Aggregate per (match_id, map_partition, team_hltv_id)
        team_comp = (
            comp_pm.groupby(["match_id", "map_partition", "team_hltv_id"])["asof_mu"]
            .mean()
            .reset_index()
            .rename(columns={"asof_mu": f"mu_{comp}", "team_hltv_id": "team"})
        )

        # Join team_a rating
        fa = team_comp.rename(columns={"team": "team_a", f"mu_{comp}": f"a_{comp}"})
        fb = team_comp.rename(columns={"team": "team_b", f"mu_{comp}": f"b_{comp}"})

        feature_rows = feature_rows.merge(
            fa[["match_id", "map_partition", "team_a", f"a_{comp}"]],
            on=["match_id", "map_partition", "team_a"],
            how="left",
        )
        feature_rows = feature_rows.merge(
            fb[["match_id", "map_partition", "team_b", f"b_{comp}"]],
            on=["match_id", "map_partition", "team_b"],
            how="left",
        )
        feature_rows[f"feat_{comp}"] = (
            feature_rows[f"a_{comp}"].fillna(COLD_START_MU)
            - feature_rows[f"b_{comp}"].fillna(COLD_START_MU)
        )
        feature_rows.drop(columns=[f"a_{comp}", f"b_{comp}"], inplace=True)

    return feature_rows[
        ["match_id", "map_partition", "match_datetime", "win_label"]
        + [f"feat_{c}" for c in components]
    ]


def run_supervised_rollup(
    feature_df: pd.DataFrame,
    components: List[str] = ALL_COMPONENTS,
    train_frac: float = 0.80,
) -> dict:
    """W2.3: Fit a supervised logistic rollup on component diffs.

    Uses the same temporal split as the E0.1 harness.
    Returns dict with:
        auc, log_loss, brier (held-out test set)
        coefficients: dict {component: coef}
        cv_auc: 5-fold time-blocked CV AUC (train set only, no test leakage)
    """
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import roc_auc_score, log_loss, brier_score_loss
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    from sklearn.model_selection import TimeSeriesSplit, cross_val_score

    feat_cols = [f"feat_{c}" for c in components]
    feature_df = feature_df.dropna(subset=feat_cols + ["win_label"]).copy()

    train, test, cutoff_dt = make_temporal_split(feature_df, train_frac)

    X_train = train[feat_cols].values
    y_train = train["win_label"].values
    X_test = test[feat_cols].values
    y_test = test["win_label"].values

    # Held-out test metrics: fit scaler+clf on the full train set, evaluate on test.
    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s = scaler.transform(X_test)

    clf = LogisticRegression(random_state=42, max_iter=2000, C=1.0)
    clf.fit(X_train_s, y_train)

    prob = clf.predict_proba(X_test_s)[:, 1]
    auc = roc_auc_score(y_test, prob)
    ll = log_loss(y_test, prob)
    brier = brier_score_loss(y_test, prob)

    # CV AUC on train set (time-blocked, 5 folds).
    # Use a Pipeline so each CV fold fits its own scaler on that fold's train split
    # only, avoiding data leakage from later rows into earlier CV folds.
    tscv = TimeSeriesSplit(n_splits=5)
    pipe = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", LogisticRegression(random_state=42, max_iter=2000, C=1.0)),
    ])
    cv_aucs = cross_val_score(
        pipe,
        X_train, y_train,  # raw (unscaled) — Pipeline handles scaling per fold
        cv=tscv,
        scoring="roc_auc",
    )
    cv_auc = float(cv_aucs.mean())

    # Coefficients (scaled; magnitude = marginal predictive value per component)
    coefficients = {c: float(coef) for c, coef in zip(components, clf.coef_[0])}

    return {
        "auc": auc,
        "log_loss": ll,
        "brier": brier,
        "test_maps": len(y_test),
        "test_positive_rate": float(y_test.mean()),
        "cv_auc": cv_auc,
        "coefficients": coefficients,
        "cutoff_dt": str(cutoff_dt.date()),
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    from player_strength_rating.duckdb_access import connect as duckdb_connect

    print("=" * 72)
    print("  W2.1 + W2.3  Overall-Rollup Weight Tuning + Supervised Rollup")
    print("=" * 72)

    # ── Step 1: Load data ────────────────────────────────────────────────────
    print("\n[1/5] Loading raw 6-component history (incl. sniping) from cs_platform...")
    component_df = load_component_history()
    print(
        f"      Loaded {len(component_df):,} rows | "
        f"{component_df['player_steam_id'].nunique():,} players | "
        f"components: {sorted(component_df['component'].unique())}"
    )

    print("[1/5] Loading view overall for sanity gate...")
    view_overall = load_view_overall()
    print(f"      View overall rows: {len(view_overall):,}")

    # ── Step 2: Sanity gate ──────────────────────────────────────────────────
    print("\n[2/5] SANITY GATE: recomputed overall vs. view overall (production weights)...")
    gate_passed = sanity_gate(component_df, view_overall)
    if not gate_passed:
        print("ERROR: Sanity gate FAILED. Aborting sweep.")
        raise SystemExit(1)

    # ── Step 3: Load gold data (for backtest) ────────────────────────────────
    print("\n[3/5] Loading gold map outcomes and player memberships...")
    duckdb_con = duckdb_connect()
    map_outcomes = load_map_outcomes(duckdb_con)
    player_map = load_player_map_membership(duckdb_con)
    print(
        f"      Map outcomes: {len(map_outcomes):,} team-map rows | "
        f"distinct maps: {map_outcomes.groupby(['match_id','map_partition']).ngroups:,}"
    )

    # ── Step 4: Load full history (baseline, for stability/tier) ────────────
    # We re-use the view-based load (includes overall) for the baseline path
    # and for stability/tier metrics (which need overall from the view).
    print("[4/5] Loading full view history (for stability/tier in evaluate_backtest)...")
    from experiments.eval.predictive_backtest import load_history
    view_history = load_history()
    print(f"      View history: {len(view_history):,} rows")

    # ── Step 5: W2.1 weight grid ─────────────────────────────────────────────
    print("\n[4/5] W2.1 — Running weight grid...")
    w2_results = []

    for i, (label, weights) in enumerate(WEIGHT_GRID):
        print(f"\n  Candidate {i}: {label}")
        print(f"  Weights: {weights}")

        if i == 0:
            # Baseline: use the view-based history directly (no injection)
            # This must reproduce the baseline RESULTS.md AUC 0.5661 / log-loss 0.6853 exactly.
            print("  (Baseline: using view-based overall — must match the baseline)")
            res = evaluate_backtest(
                history=view_history,
                duckdb_con=duckdb_con,
                candidate_label=label,
                verbose=False,
                injected_overall=None,  # explicit: use view
            )
        else:
            # Compute recomputed overall with the new weights
            recomputed_overall = compute_overall_from_components(component_df, weights)
            res = evaluate_backtest(
                history=view_history,
                duckdb_con=duckdb_con,
                candidate_label=label,
                verbose=False,
                injected_overall=recomputed_overall,
            )

        w2_results.append(res)
        print(
            f"  AUC={res['auc']:.4f}  log-loss={res['log_loss']:.4f}  "
            f"Brier={res['brier']:.4f}  test_maps={res['test_maps']}"
        )

    # Verify baseline injection faithfulness vs the baseline
    baseline_res = w2_results[0]
    # Phase 3 / finding #6: read the production baseline AUC from the
    # versioned manifest (baseline_manifest.py) keyed on (CONFIG_HASH,
    # "single_8020"), with the historical literal 0.5661 preserved as an
    # explicit fallback for offline/gitignored-manifest determinism. This feeds
    # the INJECTION PATH CHECK diagnostic print below only -- it does not affect
    # any sweep output.
    _manifest_auc = get_or_warn_baseline_auc(CONFIG_HASH, "single_8020")
    baseline_auc = _manifest_auc if _manifest_auc is not None else 0.5661
    # baseline_log_loss stays hardcoded: the manifest schema stores only `auc` (no
    # log-loss field -- Risk 4.7), so there is nothing to migrate this to.
    baseline_log_loss = 0.6853
    if abs(baseline_res["auc"] - baseline_auc) < 1e-4 and abs(baseline_res["log_loss"] - baseline_log_loss) < 1e-4:
        print(
            f"\n  INJECTION PATH CHECK PASS: baseline candidate reproduces the baseline "
            f"AUC={baseline_res['auc']} / log-loss={baseline_res['log_loss']} (vs {baseline_auc}/{baseline_log_loss})"
        )
    else:
        print(
            f"\n  WARNING: baseline candidate AUC={baseline_res['auc']:.4f} / "
            f"log-loss={baseline_res['log_loss']:.4f} differs from the baseline "
            f"({baseline_auc}/{baseline_log_loss}) -- investigate!"
        )

    # ── Step 6: W2.3 supervised rollup ───────────────────────────────────────
    print("\n[5/5] W2.3 — Supervised rollup (logistic on 6 component diffs)...")
    print("  Building per-map 6-component as-of feature matrix...")
    feat_df = build_component_map_features(component_df, player_map, map_outcomes)
    print(f"  Feature rows: {len(feat_df):,}  |  columns: {[c for c in feat_df.columns]}")

    print("  Fitting supervised logistic regression (temporal 80/20 split)...")
    sup_res = run_supervised_rollup(feat_df)

    print(f"\n  W2.3 SUPERVISED ROLLUP:")
    print(f"      AUC (held-out):         {sup_res['auc']:.4f}")
    print(f"      Log-loss (held-out):    {sup_res['log_loss']:.4f}")
    print(f"      Brier (held-out):       {sup_res['brier']:.4f}")
    print(f"      CV AUC (train, 5-fold): {sup_res['cv_auc']:.4f}")
    print(f"      Test maps: {sup_res['test_maps']}")
    print(f"  Learned coefficients (standardized; magnitude = marginal predictive value):")
    for comp, coef in sorted(sup_res["coefficients"].items(), key=lambda x: -abs(x[1])):
        print(f"      {comp:10s}: {coef:+.4f}")

    # Write W2.3 row to RESULTS.md
    w23_label = (
        f"W2.3-supervised-logistic (6-comp diffs, C=1.0, temporal-split, "
        f"cv_auc={sup_res['cv_auc']:.4f})"
    )
    # Build a results dict compatible with _write_results_md
    # (We borrow stability/tier from the baseline run since W2.3 doesn't change the engine)
    w23_results_row = {
        "candidate": w23_label,
        "config_hash": CONFIG_HASH,
        "auc": round(sup_res["auc"], 4),
        "log_loss": round(sup_res["log_loss"], 4),
        "brier": round(sup_res["brier"], 4),
        "test_maps": sup_res["test_maps"],
        # Next-match and stability borrow from baseline (W2.3 is a rollup-only change)
        "next_match_spearman": baseline_res["next_match_spearman"],
        "next_match_pearson_asof_vs_next_dr": baseline_res["next_match_pearson_asof_vs_next_dr"],
        "next_match_mae": baseline_res["next_match_mae"],
        "next_match_innovation_pearson": baseline_res["next_match_innovation_pearson"],
        "next_match_innovation_spearman": baseline_res["next_match_innovation_spearman"],
        "stability_median_vol": baseline_res["stability_median_vol"],
        "mean_top25_churn": baseline_res["mean_top25_churn"],
        "pct_top10": baseline_res["pct_top10"],
        "pct_top30": baseline_res["pct_top30"],
        "elite_count": baseline_res["elite_count"],
        "tail_count": baseline_res["tail_count"],
        "spearman_rating_rank": baseline_res["spearman_rating_rank"],
        "train_frac": 0.80,
        "train_cutoff": sup_res["cutoff_dt"],
    }
    _write_results_md(w23_results_row)

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\n" + "=" * 72)
    print("  SUMMARY: W2.1 Candidate Comparison vs Baseline")
    print("=" * 72)
    base = w2_results[0]
    print(f"  {'Candidate':<66} {'AUC':>6} {'LL':>7} {'Brier':>7} {'dAUC':>7} {'dLL':>7}")
    print(f"  {'-'*66} {'-'*6} {'-'*7} {'-'*7} {'-'*7} {'-'*7}")
    for res in w2_results:
        delta_auc = res["auc"] - base["auc"]
        delta_ll = res["log_loss"] - base["log_loss"]
        label_short = res["candidate"][:66]
        print(
            f"  {label_short:<66} "
            f"{res['auc']:>6.4f} {res['log_loss']:>7.4f} {res['brier']:>7.4f} "
            f"{delta_auc:>+7.4f} {delta_ll:>+7.4f}"
        )
    # W2.3
    delta_auc_w23 = sup_res["auc"] - base["auc"]
    delta_ll_w23 = sup_res["log_loss"] - base["log_loss"]
    print(
        f"  {'W2.3-supervised':<66} "
        f"{sup_res['auc']:>6.4f} {sup_res['log_loss']:>7.4f} {sup_res['brier']:>7.4f} "
        f"{delta_auc_w23:>+7.4f} {delta_ll_w23:>+7.4f}"
    )

    # Best candidate
    all_candidates = w2_results + [{
        "candidate": "W2.3-supervised",
        "auc": sup_res["auc"],
        "log_loss": sup_res["log_loss"],
        "brier": sup_res["brier"],
    }]
    best = min(all_candidates, key=lambda x: x["log_loss"])
    print(f"\n  Best candidate (min log-loss): {best['candidate']}")
    print(
        f"    AUC={best['auc']:.4f}  log-loss={best['log_loss']:.4f}  "
        f"Brier={best['brier']:.4f}"
    )
    print(
        f"    vs baseline: dAUC={best['auc']-base['auc']:+.4f}  "
        f"d-log-loss={best['log_loss']-base['log_loss']:+.4f}"
    )

    print("\n  W2.3 Learned coefficients (sorted by |coef|):")
    for comp, coef in sorted(sup_res["coefficients"].items(), key=lambda x: -abs(x[1])):
        print(f"    {comp:10s}: {coef:+.4f}")

    # ── Append decisions to RESULTS.md ───────────────────────────────────────
    _append_decisions()

    print(f"\n  Results written to: {RESULTS_PATH}")
    print("=" * 72)


def _append_decisions():
    """Append W2.1+W2.3 decisions section to RESULTS.md if not already present."""
    decisions_block = """
## W2.1 + W2.3 Decisions

- **Raw history load**: loaded from `hltv_ml.player_strength_rating_history` (base table,
  NOT the view) with all 6 components including `sniping` (which the view excludes).
- **Rollup formula**: mirrors the production SQL view exactly — weighted sum of
  COALESCE(value, default) for mu/dr; sqrt of sum-of-squares for sigma/uncertainty.
  COALESCE defaults: mu=25.0, sigma=8.333, dashboard_rating=50.0, dashboard_uncertainty=20.0.
  history_depth = MIN across components. is_provisional = ANY component provisional.
- **Weight grid (W2.1)**: 5 candidates tested — baseline (current production),
  flat-weights (more equal distribution), combat-heavy (60% combat), and two
  sniping-in variants (10% and 3% sniping weight). Each normalized to sum=1.0.
- **Sniping coverage**: sniping rows exist for all players but many have cold-start
  values (mu≈25, dr≈50) for most of their career — including sniping with small weight
  is effectively a no-op for non-AWPers.
- **Injection path**: evaluate_backtest() extended with optional `injected_overall`
  param. When None → view-based overall (baseline behaviour). When provided → replaced
  in the history frame before as-of computation. Stability + tier metrics continue to
  use the original view-based history to preserve comparability; NOTE the target-(a)
  map-outcome AND target-(b) next-match metrics DO shift per candidate (they consume the
  injected as-of overall) — that is intended, since those are the weighting signal.
- **W2.3 model**: LogisticRegression(C=1.0, max_iter=2000) on 6 standardized component
  diffs (team A minus team B, mean over players). Same RNG seed=42 team assignment as
  the baseline. 5-fold TimeSeriesSplit CV on train set for CV AUC. Temporal 80/20 split.
- **W2.3 note**: stability/tier rows in W2.3 results row are borrowed from the baseline
  run since W2.3 is a rollup change only (the underlying component history is unchanged).
- **W2.1 tier/stability columns are baseline-borrowed (rollup-invariant)**: the harness
  computes tier classification (Elite2, etc.) and stability metrics from the baseline
  `view_history` frame regardless of which candidate weights are active.  Consequently
  all W2.1 rows in RESULTS.md show identical tier/stability figures (e.g. 8% Elite2,
  Tail13).  This is intentional for VIEW-cost weight tuning: those columns are NOT the
  comparison axis here.  Use the per-candidate predictive AUC / log-loss / Brier columns
  to compare W2.1 candidates; tier/stability would only change after a full engine
  re-score with the new weights.
"""
    content = RESULTS_PATH.read_text(encoding="utf-8")
    if "W2.1 + W2.3 Decisions" not in content:
        RESULTS_PATH.write_text(content + decisions_block, encoding="utf-8")


if __name__ == "__main__":
    main()
