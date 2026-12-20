#!/usr/bin/env python3
"""
Re-validate the conservative sort under the NEW wider-sigma conservative_rating
===============================================================================
Opus review (REQUEST-CHANGES, MAJOR #2): the live _ranked view sorts by
conservative_rating, which now DROPS with the wider covariance-aware sigma.
Re-run the conservative-vs-mu delta-AUC against the NEW conservative_rating
(applied in a throwaway schema), and confirm the deployed conservative ranking is
equal-or-better. Report delta-AUC + CI.

Approach:
  - Apply the NEW platform_pg views into a throwaway schema (hltv_ml_conservative_sort_test), reading
    the live base table read-only. Drop the schema after.
  - Pull (mu, conservative_rating) for OLD (live hltv_ml) and NEW (throwaway) from
    each _ranked view.
  - Run the EXACT compute_conservative_vs_mu_auc for both, against HLTV3.
  - Compare: is the NEW conservative sort equal-or-better than OLD?

RUN:
    cd ml    # from the repository root
    PYTHONPATH=. python experiments/eval/conservative_sort_revalidation.py
"""
from __future__ import annotations

import re
import sys
import pathlib
import warnings

import numpy as np
import pandas as pd
import psycopg2
from string import Template

_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent
sys.path.insert(0, str(_REPO_ROOT))

from experiments.eval.validate_ordering_hltv3 import (  # noqa: E402
    compute_conservative_vs_mu_auc,
    CONFIG_HASH,
    AS_OF_DATE,
    HLTV_N_MAPS_MIN,
)
from experiments.eval import _db  # noqa: E402

PLATFORM_PG_SQL = _REPO_ROOT / "player_strength_rating" / "player_strength_views_platform_pg.sql"
HLTV_TEMPLATE_PATH = _REPO_ROOT / "player_strength_rating" / "hltv_rating3_asof.sql.template"
REPORT_PATH = pathlib.Path(__file__).parent / "conservative_sort_revalidation_report.md"

TEST_SCHEMA = "hltv_ml_conservative_sort_test"
LIVE_SCHEMA = "hltv_ml"


def platform_pg_conn():
    conn = _db.platform_pg_conn()
    conn.autocommit = True  # avoid implicit transactions; DDL needs autocommit
    return conn


def apply_new_views_to_test_schema(conn):
    """Create the NEW views in TEST_SCHEMA, reading the live base table."""
    new_sql = PLATFORM_PG_SQL.read_text(encoding="utf-8")
    test_sql = new_sql
    test_sql = test_sql.replace(f"CREATE OR REPLACE VIEW {LIVE_SCHEMA}.", f"CREATE OR REPLACE VIEW {TEST_SCHEMA}.")
    test_sql = test_sql.replace(f"{LIVE_SCHEMA}.v_player_strength_ratings_history", f"{TEST_SCHEMA}.v_player_strength_ratings_history")
    test_sql = test_sql.replace(f"{LIVE_SCHEMA}.v_player_strength_ratings_current", f"{TEST_SCHEMA}.v_player_strength_ratings_current")
    # base table hltv_ml.player_strength_rating_history stays live (read-only)

    cur = conn.cursor()
    cur.execute(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE")
    cur.execute(f"CREATE SCHEMA {TEST_SCHEMA}")
    view_pattern = re.compile(
        r"(CREATE\s+OR\s+REPLACE\s+VIEW\s+.*?)(?=\n\n--|\nCREATE\s+OR\s+REPLACE|\Z)",
        re.DOTALL | re.IGNORECASE,
    )
    for m in view_pattern.finditer(test_sql):
        cur.execute(m.group(0).strip().rstrip(";"))


def load_ranked(conn, schema: str) -> pd.DataFrame:
    q = f"""
    SELECT player_steam_id, player_hltv_id,
           overall_rating AS mu,
           overall_conservative_rating AS conservative_rating,
           overall_uncertainty AS sigma
    FROM {schema}.v_player_strength_ratings_current_ranked
    WHERE config_hash LIKE '{CONFIG_HASH[:8]}%%'
      AND player_hltv_id IS NOT NULL
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = pd.read_sql_query(q, conn)
    df["player_hltv_id"] = df["player_hltv_id"].astype("Int64")
    for c in ("mu", "conservative_rating", "sigma"):
        df[c] = df[c].astype(float)
    return df


def load_hltv3(conn) -> pd.DataFrame:
    rendered = Template(HLTV_TEMPLATE_PATH.read_text(encoding="utf-8")).substitute(as_of_date=AS_OF_DATE)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = pd.read_sql_query(rendered, conn)
    df["player_hltv_id"] = df["player_hltv_id"].astype("Int64")
    df["hltv3_asof"] = pd.to_numeric(df["hltv3_asof"], errors="coerce")
    return df


def rank_shift(old_df: pd.DataFrame, new_df: pd.DataFrame) -> dict:
    """Quantify how the conservative-sort ranking moved between old and new."""
    o = old_df.copy()
    n = new_df.copy()
    o["old_rank"] = o["conservative_rating"].rank(ascending=False, method="first")
    n["new_rank"] = n["conservative_rating"].rank(ascending=False, method="first")
    m = o[["player_steam_id", "old_rank"]].merge(n[["player_steam_id", "new_rank"]], on="player_steam_id", how="inner")
    moves = (m["new_rank"] - m["old_rank"]).abs()
    from scipy import stats
    sp = stats.spearmanr(m["old_rank"], m["new_rank"])[0]
    return {
        "n": int(len(m)),
        "max_abs_rank_move": int(moves.max()),
        "mean_abs_rank_move": float(moves.mean()),
        "spearman_old_vs_new": float(sp),
    }


def main():
    print("=" * 74)
    print("Conservative-sort re-validation (NEW wider-sigma conservative_rating)")
    print(f"Config hash: {CONFIG_HASH[:8]}  As-of: {AS_OF_DATE}")
    print("=" * 74)

    conn = platform_pg_conn()
    try:
        # OLD (live) ranked
        print("\n[1] Loading OLD conservative_rating from LIVE hltv_ml...")
        old_df = load_ranked(conn, LIVE_SCHEMA)
        print(f"  OLD ranked players: {len(old_df):,}  mean conservative={old_df['conservative_rating'].mean():.4f}")

        # Apply NEW views to throwaway schema
        print(f"\n[2] Applying NEW views to throwaway schema {TEST_SCHEMA}...")
        apply_new_views_to_test_schema(conn)
        new_df = load_ranked(conn, TEST_SCHEMA)
        print(f"  NEW ranked players: {len(new_df):,}  mean conservative={new_df['conservative_rating'].mean():.4f}")

        # Rank shift
        print("\n[3] Rank-shift between OLD and NEW conservative sort...")
        shift = rank_shift(old_df, new_df)
        print(f"  n={shift['n']}  max |rank move|={shift['max_abs_rank_move']}  "
              f"mean |rank move|={shift['mean_abs_rank_move']:.2f}  "
              f"Spearman(old,new)={shift['spearman_old_vs_new']:.4f}")

        # HLTV3
        print("\n[4] Loading HLTV 3.0...")
        hltv3 = load_hltv3(conn)
        print(f"  HLTV3 players: {len(hltv3):,}  (n_maps>={HLTV_N_MAPS_MIN}: {(hltv3['n_maps']>=HLTV_N_MAPS_MIN).sum():,})")

        # conservative-vs-mu delta-AUC: OLD and NEW
        print("\n[5] OLD conservative-vs-mu delta-AUC...")
        old_auc = compute_conservative_vs_mu_auc(old_df, hltv3)
        print("\n[6] NEW conservative-vs-mu delta-AUC...")
        new_auc = compute_conservative_vs_mu_auc(new_df, hltv3)

        # Decision
        print("\n" + "=" * 74)
        print("RESULT")
        print("=" * 74)
        old_d = old_auc.get("delta_auc_conservative_minus_mu", float("nan"))
        new_d = new_auc.get("delta_auc_conservative_minus_mu", float("nan"))
        old_consauc = old_auc.get("auc_conservative", float("nan"))
        new_consauc = new_auc.get("auc_conservative", float("nan"))
        print(f"  OLD: AUC(conservative)={old_consauc:.4f}  delta(cons-mu)={old_d:+.4f}  "
              f"CI=[{old_auc.get('bootstrap_ci_lo')}, {old_auc.get('bootstrap_ci_hi')}]")
        print(f"  NEW: AUC(conservative)={new_consauc:.4f}  delta(cons-mu)={new_d:+.4f}  "
              f"CI=[{new_auc.get('bootstrap_ci_lo')}, {new_auc.get('bootstrap_ci_hi')}]")
        auc_change = new_consauc - old_consauc
        verdict = ("EQUAL-OR-BETTER" if auc_change >= -0.002 else "REGRESSION")
        print(f"\n  Conservative-sort AUC change (NEW - OLD): {auc_change:+.4f}  -> {verdict}")

        _write_report(old_df, new_df, shift, old_auc, new_auc, auc_change, verdict)
        print(f"\nReport -> {REPORT_PATH}")
        return verdict
    finally:
        cur = conn.cursor()
        cur.execute(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE")
        conn.close()
        print(f"Throwaway schema {TEST_SCHEMA} dropped.")


def _write_report(old_df, new_df, shift, old_auc, new_auc, auc_change, verdict):
    L = []
    L.append("# Conservative-Sort Re-validation (wider-sigma conservative_rating)")
    L.append("")
    L.append(f"**Config hash:** `{CONFIG_HASH[:8]}`  |  **As-of:** {AS_OF_DATE}")
    L.append("")
    L.append("Addresses Opus review REQUEST-CHANGES MAJOR #2: the deployed `_ranked` view")
    L.append("sorts by `conservative_rating = dashboard_rating - 1.0*dashboard_uncertainty`,")
    L.append("which now DROPS with the wider covariance-aware sigma. This re-runs the")
    L.append("conservative-vs-mu delta-AUC against the NEW conservative_rating (throwaway")
    L.append("schema) to confirm the deployed conservative ranking is equal-or-better.")
    L.append("")
    L.append(f"## Verdict: {verdict}")
    L.append("")
    L.append(f"Conservative-sort AUC change (NEW - OLD): **{auc_change:+.4f}**")
    L.append("")
    L.append("## 1. Conservative_rating distribution shift")
    L.append("")
    L.append("| | Mean conservative | Mean mu | Mean sigma |")
    L.append("|---|---|---|---|")
    L.append(f"| OLD (live, quadrature sigma) | {old_df['conservative_rating'].mean():.4f} | {old_df['mu'].mean():.4f} | {old_df['sigma'].mean():.4f} |")
    L.append(f"| NEW (covariance sigma) | {new_df['conservative_rating'].mean():.4f} | {new_df['mu'].mean():.4f} | {new_df['sigma'].mean():.4f} |")
    L.append("")
    L.append("## 2. Rank-shift (conservative sort, OLD vs NEW)")
    L.append("")
    L.append(f"- n players: {shift['n']}")
    L.append(f"- Max |rank move|: {shift['max_abs_rank_move']} positions")
    L.append(f"- Mean |rank move|: {shift['mean_abs_rank_move']:.2f} positions")
    L.append(f"- Spearman(old rank, new rank): {shift['spearman_old_vs_new']:.4f}")
    L.append("")
    L.append("## 3. Conservative-vs-mu delta-AUC (vs HLTV 3.0 top-50%)")
    L.append("")
    L.append("| Variant | AUC(mu) | AUC(conservative) | delta (cons-mu) | 95% CI | p |")
    L.append("|---------|---------|-------------------|-----------------|--------|---|")
    L.append(f"| OLD | {old_auc.get('auc_mu')} | {old_auc.get('auc_conservative')} | {old_auc.get('delta_auc_conservative_minus_mu'):+.6f} | [{old_auc.get('bootstrap_ci_lo')}, {old_auc.get('bootstrap_ci_hi')}] | {old_auc.get('bootstrap_p')} |")
    L.append(f"| NEW | {new_auc.get('auc_mu')} | {new_auc.get('auc_conservative')} | {new_auc.get('delta_auc_conservative_minus_mu'):+.6f} | [{new_auc.get('bootstrap_ci_lo')}, {new_auc.get('bootstrap_ci_hi')}] | {new_auc.get('bootstrap_p')} |")
    L.append("")
    L.append("Note: AUC(mu) is identical across OLD/NEW (mu is unchanged). The")
    L.append("conservative-sort AUC is what shifts as sigma widens.")
    L.append("")
    REPORT_PATH.write_text("\n".join(L), encoding="utf-8")


if __name__ == "__main__":
    main()
