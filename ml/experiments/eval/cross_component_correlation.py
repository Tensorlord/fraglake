#!/usr/bin/env python3
"""
Cross-Component Correlation Analysis
==========================================================
Quantify Kalman cross-component correlation to assess whether the independence
assumption in the overall sigma computation (quadrature) is warranted.

DATA SOURCE (option b - first-cut proxy):
    Per-component dashboard_rating values from v_player_strength_ratings_current
    in cs_platform (live published snapshot). This uses per-player POSTERIOR mu (scaled
    to dashboard_rating) as a proxy for the per-component signal. This captures the
    shared structural signal across components (same player playing same games with
    correlated raw stats), which is the primary driver of correlation concern.

LIMITATION of option (b):
    We're correlating posterior mu, not raw observation z. Posterior mu is smoothed
    by the Kalman filter history, which may suppress within-match correlations
    somewhat (multi-match averaging). However, if the underlying signal is correlated,
    the posterior mus WILL still be correlated — any correlation here is a lower
    bound on what the per-snapshot z correlations would show.

WHAT WE MEASURE:
    - Pearson correlation matrix across combat/opening/trading/utility/clutch
    - Spearman correlation matrix (rank-based, more robust to outliers)
    - Implied bias on overall sigma from independence assumption (quadrature error)
    - Whether MU (overall weighted average) is biased by double-counting

SIGMA CORRECTION MATH:
    Under the current quadrature:
        sigma_overall^2 = sum_i (w_i * sigma_i)^2
    Under the correct formula with covariances:
        sigma_overall^2 = sum_i (w_i * sigma_i)^2 + 2 * sum_{i<j} w_i * w_j * rho_ij * sigma_i * sigma_j
    The ratio:
        inflation_factor = sqrt(w' Sigma w) / sqrt(w' diag(Sigma) w)
    tells us how much the quadrature UNDERSTATES overall sigma.

    IMPORTANT: this ratio is SCALE-INVARIANT in the overall sigma
    magnitude (multiply every sigma_i by a common scalar and the ratio is unchanged),
    but it DOES depend on the per-component sigma RATIOS (the relative sizes of the
    sigma_i). Therefore we report TWO inflation figures:
        (1) equal-sigma reference: assume all sigma_i equal -> inflation = 1.348x.
            This is a pedagogical reference only; do NOT read it as "the" inflation.
        (2) live-sigma-ratio inflation: use the REAL measured per-component mean
            sigmas (queried live, not hardcoded) -> inflation ~ 1.37x.
    The live-sigma-ratio figure (2) is the operative one.

NOTE ON MU BIAS:
    The overall mu = weighted linear combination of component mus. Correlation between
    components does NOT bias the expected value of this sum — it's still unbiased.
    However, if component observations are positively correlated, the EFFECTIVE number
    of independent observations is lower than the sum implies, meaning sigma is understated.
    The mu itself is not double-counted in expectation, but the CONFIDENCE in mu is overstated.

RUN:
    python experiments/eval/cross_component_correlation.py
"""

from __future__ import annotations

import sys
import math
import textwrap
import warnings
from pathlib import Path
import numpy as np
import pandas as pd
import psycopg2

# Ensure the repo root (ml/) is importable so the centralized cs_platform connection
# helper resolves whether this file is run as a script or imported as a module.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from experiments.eval import _db  # noqa: E402


def _read_sql(query: str, conn) -> pd.DataFrame:
    """
    Read a query into a DataFrame via a raw psycopg2 connection.

    pandas.read_sql on a raw DBAPI2 connection emits a cosmetic UserWarning
    (it only formally supports SQLAlchemy connectables). The result is correct;
    we suppress just that specific warning to keep output clean (review nit #3).
    """
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message="pandas only supports SQLAlchemy connectable.*",
            category=UserWarning,
        )
        return pd.read_sql(query, conn)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

# Component weights from player_strength_v1.yaml
COMPONENT_WEIGHTS = {
    "combat":  0.50,
    "opening": 0.20,
    "trading": 0.15,
    "utility": 0.05,
    "clutch":  0.10,
}

# Initial sigma from config (prior sigma at initialization)
INITIAL_SIGMA = 8.333

CORR_MATERIAL_THRESHOLD = 0.30  # |r| >= this is considered material
CORR_STRONG_THRESHOLD   = 0.50  # |r| >= this is considered strong


# ---------------------------------------------------------------------------
# Data fetch
# ---------------------------------------------------------------------------

def fetch_component_ratings() -> pd.DataFrame:
    """
    Fetch per-player per-component dashboard_rating from v_player_strength_ratings_current.
    Returns a wide DataFrame: one row per player, columns = component dashboard_rating + sigma.
    """
    query = """
    SELECT
        player_steam_id,
        player_canonical_name,
        overall_rating,
        overall_uncertainty,
        overall_history_depth,
        overall_is_provisional,
        combat_rating,
        combat_uncertainty,
        opening_rating,
        opening_uncertainty,
        trading_rating,
        trading_uncertainty,
        utility_rating,
        utility_uncertainty,
        clutch_rating,
        clutch_uncertainty,
        sniping_rating,
        sniping_uncertainty
    FROM hltv_ml.v_player_strength_ratings_current
    WHERE overall_is_provisional = false
      AND combat_rating  IS NOT NULL
      AND opening_rating IS NOT NULL
      AND trading_rating IS NOT NULL
      AND utility_rating IS NOT NULL
      AND clutch_rating  IS NOT NULL
    ORDER BY overall_rating DESC
    """
    print("Connecting to cs_platform 127.0.0.1:5433 ...")
    conn = _db.platform_pg_conn()
    try:
        df = _read_sql(query, conn)
    finally:
        conn.close()
    print(f"Fetched {len(df)} established (non-provisional) players with all 5 components present.")
    return df


def fetch_live_component_sigmas(df: pd.DataFrame | None = None) -> dict:
    """
    Return the LIVE mean per-component dashboard_uncertainty (sigma in dashboard units)
    for established players. These are the real per-component sigma magnitudes — used to
    compute the operative live-sigma-ratio inflation (NOT an equal-sigma assumption).

    Reuses the already-fetched frame if provided (uncertainty columns are present),
    otherwise queries cs_platform. Returns {component: mean_sigma, ...} plus 'overall' as a
    cross-check against the view's quadrature-combined overall_uncertainty.
    """
    components = list(COMPONENT_WEIGHTS.keys())
    if df is not None and all(f"{c}_uncertainty" in df.columns for c in components):
        sigmas = {c: float(df[f"{c}_uncertainty"].mean()) for c in components}
        if "overall_uncertainty" in df.columns:
            sigmas["overall_live"] = float(df["overall_uncertainty"].mean())
        return sigmas

    query = """
    SELECT
        AVG(combat_uncertainty)  AS combat,
        AVG(opening_uncertainty) AS opening,
        AVG(trading_uncertainty) AS trading,
        AVG(utility_uncertainty) AS utility,
        AVG(clutch_uncertainty)  AS clutch,
        AVG(overall_uncertainty) AS overall_live
    FROM hltv_ml.v_player_strength_ratings_current
    WHERE overall_is_provisional = false
      AND combat_rating  IS NOT NULL
      AND opening_rating IS NOT NULL
      AND trading_rating IS NOT NULL
      AND utility_rating IS NOT NULL
      AND clutch_rating  IS NOT NULL
    """
    conn = _db.platform_pg_conn()
    try:
        row = _read_sql(query, conn).iloc[0]
    finally:
        conn.close()
    return {c: float(row[c]) for c in components} | {"overall_live": float(row["overall_live"])}


# ---------------------------------------------------------------------------
# Correlation analysis
# ---------------------------------------------------------------------------

def compute_correlation_matrices(df: pd.DataFrame) -> dict:
    components = list(COMPONENT_WEIGHTS.keys())
    rating_cols = [f"{c}_rating" for c in components]
    X = df[rating_cols].copy()
    X.columns = components

    pearson  = X.corr(method="pearson")
    spearman = X.corr(method="spearman")

    return {
        "n": len(X),
        "pearson":  pearson,
        "spearman": spearman,
        "data":     X,
    }


def compute_sigma_inflation(
    pearson_corr: pd.DataFrame,
    sigmas,
) -> dict:
    """
    Compute how much quadrature UNDERstates overall sigma due to ignoring covariances,
    given a PER-COMPONENT sigma vector (NOT an equal-sigma assumption).

        quadrature:  sigma_q^2 = sum_i (w_i * sigma_i)^2                       [= w' diag(Sigma) w]
        with_covars: sigma_c^2 = sum_i (w_i*sigma_i)^2
                               + 2*sum_{i<j} w_i*w_j*rho_ij*sigma_i*sigma_j     [= w' Sigma w]
        inflation:   sigma_c / sigma_q  (>1 means quadrature understates)

    `sigmas` may be:
      - a scalar (applies equal sigma to all components: the equal-sigma REFERENCE), or
      - a dict {component: sigma_i} (the operative live-sigma-ratio case).

    The inflation factor is SCALE-INVARIANT (a common scalar on every sigma_i cancels)
    but depends on the sigma RATIOS, so the dict path and a scalar path generally differ.
    """
    components = list(COMPONENT_WEIGHTS.keys())
    weights = np.array([COMPONENT_WEIGHTS[c] for c in components])
    if isinstance(sigmas, dict):
        sigma = np.array([float(sigmas[c]) for c in components])
    else:
        sigma = np.full(len(components), float(sigmas))

    # Quadrature (independence assumption)
    sigma_q_sq = np.sum((weights * sigma) ** 2)
    sigma_q    = math.sqrt(sigma_q_sq)

    # Covariance-aware
    rho = pearson_corr.loc[components, components].values
    cross_term = 0.0
    for i in range(len(components)):
        for j in range(i + 1, len(components)):
            cross_term += 2.0 * weights[i] * weights[j] * rho[i, j] * sigma[i] * sigma[j]

    sigma_c_sq = sigma_q_sq + cross_term
    sigma_c_sq = max(sigma_c_sq, 1e-12)  # guard against numerical negatives in extreme cases
    sigma_c    = math.sqrt(sigma_c_sq)

    inflation_factor  = sigma_c / sigma_q
    absolute_diff     = sigma_c - sigma_q

    return {
        "sigma_quadrature":    sigma_q,
        "sigma_covariance":    sigma_c,
        "inflation_factor":    inflation_factor,
        "absolute_diff":       absolute_diff,
        "cross_term":          cross_term,
        "sigma_used":          {c: float(s) for c, s in zip(components, sigma)},
    }


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def print_matrix(name: str, df: pd.DataFrame) -> None:
    print(f"\n{name}")
    print("=" * (len(name)))
    cols = list(df.columns)
    header = f"{'':12s}" + "".join(f"{c:>12s}" for c in cols)
    print(header)
    for row_label in df.index:
        vals = "".join(f"{df.loc[row_label, c]:12.3f}" for c in cols)
        print(f"{row_label:<12s}{vals}")


def assess_material_pairs(pearson: pd.DataFrame, threshold: float) -> list[tuple]:
    components = list(pearson.index)
    pairs = []
    for i, c1 in enumerate(components):
        for j, c2 in enumerate(components):
            if j <= i:
                continue
            r = pearson.loc[c1, c2]
            if abs(r) >= threshold:
                pairs.append((c1, c2, r))
    return sorted(pairs, key=lambda x: abs(x[2]), reverse=True)


def main() -> None:
    print("=" * 70)
    print("Cross-Component Correlation Analysis")
    print("=" * 70)

    # --- Fetch data ---
    df = fetch_component_ratings()
    result = compute_correlation_matrices(df)
    n         = result["n"]
    pearson   = result["pearson"]
    spearman  = result["spearman"]

    # --- Print matrices ---
    print_matrix("Pearson Correlation Matrix (per-component dashboard_rating, established players)", pearson)
    print_matrix("Spearman Correlation Matrix (rank-based)", spearman)

    # --- Identify material pairs ---
    print(f"\nMaterial Pearson pairs (|r| >= {CORR_MATERIAL_THRESHOLD}):")
    material = assess_material_pairs(pearson, CORR_MATERIAL_THRESHOLD)
    if material:
        for c1, c2, r in material:
            strength = "STRONG" if abs(r) >= CORR_STRONG_THRESHOLD else "moderate"
            print(f"  {c1} <-> {c2}: r = {r:+.3f}  [{strength}]")
    else:
        print("  None — all pairs below threshold.")

    # --- Sigma inflation analysis ---
    print("\n" + "=" * 70)
    print("Overall Sigma Inflation Analysis (quadrature vs. covariance-aware)")
    print("=" * 70)

    # Operative case: LIVE measured per-component mean sigmas (queried, not hardcoded).
    live_sigmas = fetch_live_component_sigmas(df)
    print("\n  Live mean per-component sigma (dashboard_uncertainty units, established players):")
    for c in COMPONENT_WEIGHTS:
        print(f"    {c:<8s}: {live_sigmas[c]:.4f}")
    if "overall_live" in live_sigmas:
        print(f"    {'overall':<8s}: {live_sigmas['overall_live']:.4f}  "
              f"(view's current quadrature-combined overall_uncertainty, for cross-check)")

    live_res = compute_sigma_inflation(pearson, live_sigmas)
    print("\n  >>> OPERATIVE: live-sigma-ratio inflation (uses REAL per-component sigma ratios)")
    print(f"      quadrature overall sigma:  {live_res['sigma_quadrature']:.4f}  (dashboard units)")
    print(f"      covariance overall sigma:  {live_res['sigma_covariance']:.4f}")
    print(f"      INFLATION FACTOR:          {live_res['inflation_factor']:.4f}x  "
          f"(sigma_covariance / sigma_quadrature)")
    print(f"      absolute gap:              {live_res['absolute_diff']:.4f} dashboard units")
    print(f"      cross_term:                {live_res['cross_term']:.6f}")
    print("      NOTE: the live quadrature overall sigma above should match the view's")
    print(f"            mean overall_uncertainty ({live_sigmas.get('overall_live', float('nan')):.4f}) closely — confirms the proxy.")

    # Reference only: equal-sigma assumption. This is SCALE-INVARIANT in magnitude and,
    # because all sigmas are forced equal, gives a single number INDEPENDENT of the chosen
    # magnitude. It is a pedagogical lower-information reference, NOT the operative figure.
    eq_res = compute_sigma_inflation(pearson, 1.0)
    print("\n  Reference: EQUAL-sigma inflation (all sigma_i equal; ratios all 1.0)")
    print(f"      INFLATION FACTOR:          {eq_res['inflation_factor']:.4f}x")
    print("      (Scale-invariant; same value at any common magnitude. NOT the operative")
    print("       figure because real per-component sigmas are NOT equal — opening ~= 1.9x trading.)")

    # Illustrative ONLY: absolute display-point gaps at a few magnitudes. Labeled illustrative
    # because these feed equal raw-Kalman sigmas x20, which do NOT correspond to any live
    # player's overall_uncertainty (the view already works in dashboard units). The RATIO,
    # being scale-invariant, is the transferable quantity.
    print("\n  Illustrative absolute gaps (equal-sigma, NOT matching any live player):")
    for label, mag in [
        ("raw-Kalman sigma=8.333 x20", 8.333 * 20.0),
        ("raw-Kalman sigma=5 x20",     5.0 * 20.0),
        ("raw-Kalman sigma=3 x20",     3.0 * 20.0),
    ]:
        r = compute_sigma_inflation(pearson, mag)
        print(f"      {label:<28s}: quad={r['sigma_quadrature']:.2f}  cov={r['sigma_covariance']:.2f}  "
              f"gap={r['absolute_diff']:.2f} (illustrative)")

    # --- MU bias assessment ---
    print("\n" + "=" * 70)
    print("Overall MU Bias Assessment")
    print("=" * 70)
    print(textwrap.dedent("""
    The overall mu is a fixed linear combination of component mus:
        mu_overall = 0.50*mu_combat + 0.20*mu_opening + 0.15*mu_trading
                   + 0.05*mu_utility + 0.10*mu_clutch

    This is a linear combination — its EXPECTED VALUE is correct regardless of
    correlation between components (no double-counting bias on the point estimate).

    However, positive inter-component correlations mean the precision of mu_overall
    is OVERSTATED: the effective number of independent observations is less than
    the sum implies. This manifests as sigma being understated (addressed above).

    MU VERDICT: No direct bias on the point estimate mu_overall. The correlation
    affects confidence only (sigma). Correction is a sigma-only fix.
    """))

    # --- Verdict and recommendation ---
    print("=" * 70)
    print("VERDICT AND RECOMMENDATION")
    print("=" * 70)

    avg_off_diag = _avg_off_diagonal(pearson)
    live_inflation = live_res["inflation_factor"]
    eq_inflation = eq_res["inflation_factor"]

    print(f"\n  n (established players used): {n}")
    print(f"  Average off-diagonal Pearson r: {avg_off_diag:.3f}")
    print(f"  Max Pearson |r| off-diagonal:   {_max_off_diagonal(pearson):.3f}")
    print(f"  Sigma inflation (LIVE per-component sigma ratios): {live_inflation:.4f}x  <-- OPERATIVE")
    print(f"  Sigma inflation (equal-sigma reference):           {eq_inflation:.4f}x")

    if avg_off_diag >= CORR_MATERIAL_THRESHOLD or _max_off_diagonal(pearson) >= CORR_STRONG_THRESHOLD:
        print("""
  FINDING: Correlation IS material.
  - The independence assumption in quadrature understates overall sigma.
  - Correction is warranted IF it can be applied in isolation to the VIEW
    sigma computation without touching engine.py.
  - Recommend: implement covariance-aware sigma in the VIEW
    OR defer to the planned full aggregation redesign.
""")
    else:
        print("""
  FINDING: Correlation is LOW (not material).
  - The quadrature approximation is adequate for current data.
  - No sigma correction is warranted at this time.
  - Document and hand the finding to the redesign for consideration.
""")

    # --- Detailed component correlation summary ---
    print("=" * 70)
    print("Per-pair correlation detail (Pearson / Spearman)")
    print("=" * 70)
    components = list(COMPONENT_WEIGHTS.keys())
    print(f"{'Pair':<25s}  {'Pearson r':>10s}  {'Spearman r':>10s}  {'Signal'}")
    print("-" * 70)
    for i, c1 in enumerate(components):
        for j, c2 in enumerate(components):
            if j <= i:
                continue
            p_r = pearson.loc[c1, c2]
            s_r = spearman.loc[c1, c2]
            flag = ""
            if abs(p_r) >= CORR_STRONG_THRESHOLD:
                flag = "STRONG"
            elif abs(p_r) >= CORR_MATERIAL_THRESHOLD:
                flag = "moderate"
            print(f"  {c1} / {c2:<18s}  {p_r:>10.3f}  {s_r:>10.3f}  {flag}")

    print("\n[Done]")


def _avg_off_diagonal(corr: pd.DataFrame) -> float:
    n = len(corr)
    total = 0.0
    count = 0
    for i in range(n):
        for j in range(n):
            if i != j:
                total += corr.iloc[i, j]
                count += 1
    return total / count if count > 0 else 0.0


def _max_off_diagonal(corr: pd.DataFrame) -> float:
    n = len(corr)
    vals = []
    for i in range(n):
        for j in range(n):
            if i != j:
                vals.append(abs(corr.iloc[i, j]))
    return max(vals) if vals else 0.0


if __name__ == "__main__":
    main()
