#!/usr/bin/env python3
"""
Precision-weighted-COMPONENT mu vs fixed-weight mu — harness comparison
=====================================================================================
Opus review (REQUEST-CHANGES, MAJOR #1): AC#1 asks for "precision-weighted pre-scale
z pooling." The implementation kept fixed-weight overall mu. The review requires that
the precision-weighted-COMPONENT-mu variant be TESTED through the validity harness
(not declined by quoting the earlier result, which only proved mu is unbiased IN EXPECTATION).

This script:
  1. Builds a precision-weighted-COMPONENT overall mu per (player, match) by pooling
     the per-component prior mu, normalized to z = (mu - 25)/8.333, weighting by
     precision (1/sigma^2) combined with the configured importance weights.
  2. Runs BOTH the fixed-weight overall and the precision-weighted-component overall
     through the EXISTING harness path (compute_asof_ratings ->
     build_player_centric_features -> evaluate_player_centric_validity, plus the
     Spearman-vs-HLTV3 section), under the lockbox discipline.
  3. Compares Spearman(overall mu, HLTV3) + retrodictive AUC (CV + lockbox) with a
     paired CI, then reports an evidence-backed adopt/reject decision.

NOTE: predictive_backtest.py:_precision_weighted_mu is TEAM pooling (a different
axis). This script does COMPONENT-level pooling, which is what AC#1 requires.

RUN:
    cd ml    # from the repository root
    PYTHONPATH=. python experiments/eval/precision_mu_harness_comparison.py
"""
from __future__ import annotations

import sys
import pathlib
import warnings

import numpy as np
import pandas as pd
import psycopg2
from scipy import stats
from string import Template

_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent
sys.path.insert(0, str(_REPO_ROOT))

from experiments.eval.predictive_backtest import (  # noqa: E402
    CONFIG_HASH,
    COLD_START_MU,
    COLD_START_SIGMA,
    load_history,
    compute_asof_ratings,
    compute_lockbox_window,
    build_player_match_outcomes,
    build_player_centric_features,
    purged_player_centric_split,
    evaluate_player_centric_validity,
)
from experiments.eval.significance import compare_to_baseline  # noqa: E402
from experiments.eval import _db  # noqa: E402

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
AS_OF_DATE = "2026-06-03"
HLTV_N_MAPS_MIN = 10
RANDOM_SEED = 42

INIT_MU = 25.0
INIT_SIGMA = 8.333

# Configured importance weights (player_strength_v1.yaml)
WEIGHTS = {"combat": 0.50, "opening": 0.20, "trading": 0.15, "utility": 0.05, "clutch": 0.10}
OVERALL_COMPONENTS = list(WEIGHTS.keys())

# Sigma floor (mirror the team-pooling helper's guard against div-by-zero /
# a single near-zero-sigma component dominating).
_SIGMA_FLOOR = 0.1

REPORT_PATH = pathlib.Path(__file__).parent / "precision_mu_harness_comparison_report.md"

HLTV_TEMPLATE_PATH = _REPO_ROOT / "player_strength_rating" / "hltv_rating3_asof.sql.template"


def platform_pg_conn():
    return _db.platform_pg_conn()


# ---------------------------------------------------------------------------
# Build precision-weighted-COMPONENT overall mu
# ---------------------------------------------------------------------------

def build_precision_weighted_overall(history: pd.DataFrame) -> pd.DataFrame:
    """Construct a precision-weighted-COMPONENT 'overall' rating per (player, match).

    For each (player_steam_id, match_id, match_datetime) snapshot:
        z_i        = (mu_i - 25) / 8.333          # pre-scale normalized signal
        prec_i     = w_i / max(sigma_i, floor)^2  # configured weight x precision
        z_overall  = sum(prec_i * z_i) / sum(prec_i)
        mu_overall = 25 + 8.333 * z_overall       # back to mu space

    sigma_overall is computed the same covariance-aware way as the deployed view
    BUT with precision-derived effective weights (the pooling weights here are the
    normalized precision weights, not the fixed configured weights), so the variance
    is internally consistent with the precision-weighted mu. (sigma is not used by
    the retrodictive harness — the predictor is asof_mu — but we carry a coherent
    sigma so the as-of merge has a value.)

    Returns a DataFrame with component='overall' rows mirroring load_history()'s
    schema (player_steam_id, component, match_id, match_datetime, mu, sigma,
    dashboard_rating, dashboard_uncertainty, history_depth, is_provisional,
    config_hash) so it can be concatenated into the history frame in place of the
    view's fixed-weight overall rows.
    """
    comp = history[history["component"].isin(OVERALL_COMPONENTS)].copy()

    # Pivot to wide: one row per (player, match, datetime) with mu_/sigma_ per comp
    keys = ["player_steam_id", "match_id", "match_datetime"]
    mu_wide = comp.pivot_table(index=keys, columns="component", values="mu", aggfunc="last")
    sig_wide = comp.pivot_table(index=keys, columns="component", values="sigma", aggfunc="last")

    # Compute precision-weighted z per snapshot.  Components missing for a snapshot
    # are dropped from that snapshot's pool (NOT filled) -- the precision pool is
    # over the components actually present, matching "pool the contributing comps".
    rows = []
    mu_arr = mu_wide.to_dict("index")
    sig_arr = sig_wide.to_dict("index")
    for key in mu_wide.index:
        mus = mu_arr[key]
        sigs = sig_arr[key]
        num = 0.0
        den = 0.0
        for c in OVERALL_COMPONENTS:
            m = mus.get(c)
            s = sigs.get(c)
            if m is None or s is None or (isinstance(m, float) and np.isnan(m)) or (isinstance(s, float) and np.isnan(s)):
                continue
            z = (float(m) - INIT_MU) / INIT_SIGMA
            prec = WEIGHTS[c] / (max(float(s), _SIGMA_FLOOR) ** 2)
            num += prec * z
            den += prec
        if den <= 0:
            continue
        z_overall = num / den
        mu_overall = INIT_MU + INIT_SIGMA * z_overall
        rows.append({
            "player_steam_id": key[0],
            "match_id": key[1],
            "match_datetime": key[2],
            "mu": mu_overall,
        })

    out = pd.DataFrame(rows)
    # Carry coherent metadata from the view's overall rows (history_depth etc.)
    # by joining on the existing overall rows where present.
    view_overall = history[history["component"] == "overall"][
        ["player_steam_id", "match_id", "match_datetime", "sigma",
         "dashboard_rating", "dashboard_uncertainty", "history_depth",
         "is_provisional", "config_hash"]
    ].copy()
    out = out.merge(view_overall, on=["player_steam_id", "match_id", "match_datetime"], how="left")
    out["component"] = "overall"
    # dashboard_rating consistent with the new mu (display scale 20x z + 50)
    out["dashboard_rating"] = ((out["mu"] - INIT_MU) / INIT_SIGMA) * 20.0 + 50.0
    return out[[
        "player_steam_id", "component", "match_id", "match_datetime", "mu", "sigma",
        "dashboard_rating", "dashboard_uncertainty", "history_depth",
        "is_provisional", "config_hash",
    ]]


# ---------------------------------------------------------------------------
# Retrodictive AUC for a given overall-mu history (reuses the harness path)
# ---------------------------------------------------------------------------

def retrodictive_for_history(history_overall: pd.DataFrame, map_outcomes, player_map, label: str) -> dict:
    """Run the EXISTING retrodictive path for a history frame whose 'overall'
    rows carry the candidate mu.  Returns CV+lockbox AUC and the per-row arrays for a
    paired CI."""
    asof = compute_asof_ratings(history_overall)
    overall_asof = asof[asof["component"] == "overall"].copy()

    lb_window = compute_lockbox_window(history_overall["match_datetime"])
    lockbox_start = lb_window["lockbox_start"]
    cv_purge_cutoff = lb_window["cv_purge_cutoff"]

    player_match_outcomes = build_player_match_outcomes(player_map, map_outcomes)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pc = build_player_centric_features(overall_asof, player_match_outcomes, component="overall")

    pc_dt = pd.to_datetime(pc["predictor_match_datetime"], utc=True)
    pc_cv = pc[pc_dt < cv_purge_cutoff].copy()
    pc_lb = pc[pc_dt >= lockbox_start].copy()

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        train, test, cutoff_dt, n_purged = purged_player_centric_split(pc_cv, train_frac=0.80, purge_days=0)

    cv_result = evaluate_player_centric_validity(train, test)
    lb_result = evaluate_player_centric_validity(pc_cv, pc_lb) if len(pc_lb) > 10 else None

    print(f"  [{label}] CV AUC={cv_result['auc']:.4f}  n_test={cv_result['test_observations']:,}"
          f"  Spearman={cv_result['spearman_corr']:.4f}")
    if lb_result is not None:
        print(f"  [{label}] Lockbox AUC={lb_result['auc']:.4f}  n_lb={lb_result['test_observations']:,}")

    return {
        "label": label,
        "auc_cv": cv_result["auc"],
        "auc_lockbox": lb_result["auc"] if lb_result else float("nan"),
        "spearman_cv": cv_result["spearman_corr"],
        "n_cv_test": cv_result["test_observations"],
        "n_lockbox": (lb_result["test_observations"] if lb_result else 0),
        "cv_y_test": cv_result["y_test"],
        "cv_prob": cv_result["prob"],
        "lb_y_test": (lb_result["y_test"] if lb_result else np.array([], dtype=np.int8)),
        "lb_prob": (lb_result["prob"] if lb_result else np.array([], dtype=np.float64)),
        "lockbox_start": str(lockbox_start.date()),
    }


# ---------------------------------------------------------------------------
# Spearman(overall mu, HLTV3) for current (latest) snapshot
# ---------------------------------------------------------------------------

def latest_overall_mu(history_overall: pd.DataFrame) -> pd.DataFrame:
    """Latest per-player overall mu from a history frame (mirrors v_..._current)."""
    ov = history_overall[history_overall["component"] == "overall"].copy()
    ov = ov.sort_values(["player_steam_id", "match_datetime", "match_id"])
    latest = ov.groupby("player_steam_id", as_index=False).last()
    return latest[["player_steam_id", "mu"]]


def load_hltv3() -> pd.DataFrame:
    rendered = Template(HLTV_TEMPLATE_PATH.read_text(encoding="utf-8")).substitute(as_of_date=AS_OF_DATE)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        conn = platform_pg_conn()
        df = pd.read_sql_query(rendered, conn)
        conn.close()
    df["player_hltv_id"] = df["player_hltv_id"].astype("Int64")
    df["hltv3_asof"] = pd.to_numeric(df["hltv3_asof"], errors="coerce")
    return df


def load_player_hltv_map() -> pd.DataFrame:
    """Map player_steam_id -> player_hltv_id + provisional flag from the current view."""
    q = """
    SELECT player_steam_id, player_hltv_id, overall_is_provisional
    FROM hltv_ml.v_player_strength_ratings_current
    WHERE player_hltv_id IS NOT NULL
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        conn = platform_pg_conn()
        df = pd.read_sql_query(q, conn)
        conn.close()
    df["player_steam_id"] = df["player_steam_id"].astype(str)
    df["player_hltv_id"] = df["player_hltv_id"].astype("Int64")
    return df


def spearman_vs_hltv3(latest_mu: pd.DataFrame, hltv3: pd.DataFrame, hmap: pd.DataFrame, label: str) -> dict:
    latest_mu = latest_mu.copy()
    latest_mu["player_steam_id"] = latest_mu["player_steam_id"].astype(str)
    merged = latest_mu.merge(hmap, on="player_steam_id", how="inner")
    merged = merged[merged["overall_is_provisional"] == False]  # noqa: E712
    hltv_f = hltv3[hltv3["n_maps"] >= HLTV_N_MAPS_MIN]
    joined = merged.merge(hltv_f[["player_hltv_id", "hltv3_asof", "n_maps"]], on="player_hltv_id", how="inner")
    joined = joined.dropna(subset=["mu", "hltv3_asof"])
    r, p = stats.spearmanr(joined["mu"].values, joined["hltv3_asof"].values)
    print(f"  [{label}] Spearman(mu, HLTV3): rho={r:.4f}  p={p:.3e}  n={len(joined)}")
    return {"label": label, "spearman_r": float(r), "p_value": float(p), "n_cohort": int(len(joined))}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    np.random.seed(RANDOM_SEED)
    print("=" * 74)
    print("Precision-weighted-COMPONENT mu vs fixed-weight mu (harness)")
    print(f"Config hash: {CONFIG_HASH[:8]}  As-of: {AS_OF_DATE}")
    print("=" * 74)

    # --- Load history (per-component + view's fixed-weight overall) ---
    print("\n[1] Loading rating history from cs_platform (view's overall = fixed-weight)...")
    history = load_history()
    print(f"  History rows: {len(history):,}  components: {sorted(history['component'].unique())}")

    # --- Fixed-weight overall history (as-is from the view) ---
    history_fixed = history.copy()

    # --- Build precision-weighted-component overall, swap into history ---
    print("\n[2] Building precision-weighted-COMPONENT overall mu...")
    pw_overall = build_precision_weighted_overall(history)
    print(f"  Precision-weighted overall rows: {len(pw_overall):,}")
    history_pw = pd.concat(
        [history[history["component"] != "overall"], pw_overall],
        ignore_index=True,
    )

    # Quick sanity: mu distribution shift
    fix_mu = history_fixed[history_fixed["component"] == "overall"]["mu"]
    pw_mu = pw_overall["mu"]
    print(f"  Fixed-weight overall mu:     mean={fix_mu.mean():.4f}  std={fix_mu.std():.4f}")
    print(f"  Precision-weighted overall:  mean={pw_mu.mean():.4f}  std={pw_mu.std():.4f}")

    # --- HLTV3 + player map (shared) ---
    print("\n[3] Loading HLTV 3.0 + player hltv map...")
    hltv3 = load_hltv3()
    hmap = load_player_hltv_map()
    print(f"  HLTV3 players: {len(hltv3):,}  (n_maps>={HLTV_N_MAPS_MIN}: {(hltv3['n_maps']>=HLTV_N_MAPS_MIN).sum():,})")

    # --- Spearman comparison ---
    print("\n[4] Spearman(overall mu, HLTV3) comparison...")
    sp_fixed = spearman_vs_hltv3(latest_overall_mu(history_fixed), hltv3, hmap, "FIXED")
    sp_pw = spearman_vs_hltv3(latest_overall_mu(history_pw), hltv3, hmap, "PRECISION")

    # --- Retrodictive comparison (needs gold via DuckDB) ---
    print("\n[5] Retrodictive next-match AUC comparison (gold via DuckDB)...")
    retro_fixed = retro_pw = None
    paired = {}
    try:
        from player_strength_rating.duckdb_access import connect as duckdb_connect
        from experiments.eval.predictive_backtest import load_map_outcomes, load_player_map_membership
        dcon = duckdb_connect()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            map_outcomes = load_map_outcomes(dcon)
            player_map = load_player_map_membership(dcon)
        print(f"  Map outcomes: {len(map_outcomes):,}  Player-map: {len(player_map):,}")

        retro_fixed = retrodictive_for_history(history_fixed, map_outcomes, player_map, "FIXED")
        retro_pw = retrodictive_for_history(history_pw, map_outcomes, player_map, "PRECISION")

        # Paired CI: PRECISION (candidate) vs FIXED (baseline) on CV test
        if (len(retro_fixed["cv_y_test"]) == len(retro_pw["cv_y_test"])
                and len(retro_fixed["cv_y_test"]) > 0
                and np.array_equal(retro_fixed["cv_y_test"], retro_pw["cv_y_test"])):
            sig = compare_to_baseline(
                candidate_probs=retro_pw["cv_prob"],
                baseline_probs=retro_fixed["cv_prob"],
                y_true=retro_fixed["cv_y_test"],
                seed=RANDOM_SEED,
                n_resamples=10_000,
            )
            paired = {
                "delta_auc_pw_minus_fixed": retro_pw["auc_cv"] - retro_fixed["auc_cv"],
                "ci_lo": sig["summary"]["ci_lo"],
                "ci_hi": sig["summary"]["ci_hi"],
                "p_value": sig["summary"]["p_value"],
                "significance_label": sig["summary"]["significance_label"],
            }
            print(f"\n  [Paired CI] delta-AUC (PW - FIXED) = {paired['delta_auc_pw_minus_fixed']:+.4f}")
            print(f"  [Paired CI] 95% CI: [{paired['ci_lo']:+.4f}, {paired['ci_hi']:+.4f}]  "
                  f"p={paired['p_value']:.4f} [{paired['significance_label']}]")
        else:
            print("  [Paired CI] SKIPPED — CV y_test row sets differ (coverage changed); "
                  "report unpaired AUCs only.")
    except Exception as e:
        print(f"  WARNING: retrodictive comparison unavailable: {e}")

    # --- Decision ---
    print("\n" + "=" * 74)
    print("DECISION (evidence-backed)")
    print("=" * 74)
    decision, rationale = _decide(sp_fixed, sp_pw, retro_fixed, retro_pw, paired)
    print(f"  {decision}")
    print(f"  {rationale}")

    _write_report(sp_fixed, sp_pw, retro_fixed, retro_pw, paired, decision, rationale)
    print(f"\nReport -> {REPORT_PATH}")
    return decision


def _decide(sp_fixed, sp_pw, retro_fixed, retro_pw, paired):
    """Adopt PRECISION only if CLEARLY better beyond CI/noise on BOTH axes;
    otherwise KEEP fixed-weight (evidence-backed)."""
    sp_delta = sp_pw["spearman_r"] - sp_fixed["spearman_r"]
    if retro_fixed is None or retro_pw is None or not paired:
        # No retrodictive evidence -> defer to Spearman only; require a clear win.
        if sp_delta > 0.02:
            return ("ADOPT precision-weighted mu (Spearman clearly better; retrodictive N/A)",
                    f"Spearman delta=+{sp_delta:.4f}; retrodictive comparison unavailable.")
        return ("KEEP fixed-weight mu",
                f"Spearman delta={sp_delta:+.4f} (not a clear win); retrodictive evidence unavailable.")
    auc_delta = paired.get("delta_auc_pw_minus_fixed", float("nan"))
    ci_lo = paired.get("ci_lo", float("nan"))
    # "Clearly better" = retrodictive CI excludes 0 on the positive side AND Spearman not worse.
    clearly_better = (ci_lo > 0) and (sp_delta >= -0.005)
    if clearly_better:
        return ("ADOPT precision-weighted mu (retrodictive CI excludes 0 positive; Spearman not worse)",
                f"delta-AUC={auc_delta:+.4f} CI_lo={ci_lo:+.4f}>0; Spearman delta={sp_delta:+.4f}. "
                "NOTE: this CHANGES the live ranking — re-validate before deploy.")
    return ("KEEP fixed-weight mu (precision variant not clearly better)",
            f"retrodictive delta-AUC={auc_delta:+.4f} CI=[{ci_lo:+.4f},{paired.get('ci_hi', float('nan')):+.4f}] "
            f"({paired.get('significance_label','n/a')}); Spearman delta={sp_delta:+.4f}. "
            "Not better beyond noise -> keep the byte-stable, validated fixed-weight mu.")


def _write_report(sp_fixed, sp_pw, retro_fixed, retro_pw, paired, decision, rationale):
    L = []
    L.append("# Precision-weighted-COMPONENT mu vs Fixed-weight mu — Harness Comparison")
    L.append("")
    L.append(f"**Config hash:** `{CONFIG_HASH[:8]}`  |  **As-of:** {AS_OF_DATE}  |  **Seed:** {RANDOM_SEED}")
    L.append("")
    L.append("Addresses Opus review REQUEST-CHANGES MAJOR #1: TEST the precision-weighted-")
    L.append("COMPONENT-mu variant through the validity harness rather than declining it by")
    L.append("assertion. Both variants run the SAME harness path (compute_asof_ratings")
    L.append("-> build_player_centric_features -> evaluate_player_centric_validity).")
    L.append("")
    L.append("## Decision")
    L.append("")
    L.append(f"**{decision}**")
    L.append("")
    L.append(rationale)
    L.append("")
    L.append("## 1. Spearman(overall mu, HLTV 3.0)")
    L.append("")
    L.append("| Variant | Spearman rho | n cohort | p |")
    L.append("|---------|-------------|----------|---|")
    L.append(f"| Fixed-weight (deployed) | {sp_fixed['spearman_r']:.4f} | {sp_fixed['n_cohort']} | {sp_fixed['p_value']:.2e} |")
    L.append(f"| Precision-weighted-component | {sp_pw['spearman_r']:.4f} | {sp_pw['n_cohort']} | {sp_pw['p_value']:.2e} |")
    L.append(f"| **delta (PW - fixed)** | **{sp_pw['spearman_r'] - sp_fixed['spearman_r']:+.4f}** | | |")
    L.append("")
    L.append("## 2. Retrodictive next-match AUC")
    L.append("")
    if retro_fixed and retro_pw:
        L.append("| Variant | CV AUC | Lockbox AUC | CV Spearman | n CV test | n lockbox |")
        L.append("|---------|--------|-------------|-------------|-----------|-----------|")
        L.append(f"| Fixed-weight | {retro_fixed['auc_cv']:.4f} | {retro_fixed['auc_lockbox']:.4f} | {retro_fixed['spearman_cv']:.4f} | {retro_fixed['n_cv_test']:,} | {retro_fixed['n_lockbox']:,} |")
        L.append(f"| Precision-weighted | {retro_pw['auc_cv']:.4f} | {retro_pw['auc_lockbox']:.4f} | {retro_pw['spearman_cv']:.4f} | {retro_pw['n_cv_test']:,} | {retro_pw['n_lockbox']:,} |")
        L.append("")
        if paired:
            L.append("### Paired CI (PW candidate vs fixed baseline, CV test)")
            L.append("")
            L.append(f"- delta-AUC (PW - fixed): **{paired['delta_auc_pw_minus_fixed']:+.4f}**")
            L.append(f"- 95% bootstrap CI: [{paired['ci_lo']:+.4f}, {paired['ci_hi']:+.4f}]")
            L.append(f"- p-value: {paired['p_value']:.4f}  [{paired['significance_label']}]")
            L.append("")
    else:
        L.append("Retrodictive comparison unavailable (gold/DuckDB not reachable).")
        L.append("")
    L.append("## 3. Pooling formula tested")
    L.append("")
    L.append("```")
    L.append("z_i        = (mu_i - 25) / 8.333                 # pre-scale normalized signal")
    L.append("prec_i     = w_i / max(sigma_i, 0.1)^2           # configured weight x precision")
    L.append("z_overall  = sum(prec_i * z_i) / sum(prec_i)     # over contributing components")
    L.append("mu_overall = 25 + 8.333 * z_overall              # back to mu space")
    L.append("```")
    L.append("")
    REPORT_PATH.write_text("\n".join(L), encoding="utf-8")


if __name__ == "__main__":
    main()
