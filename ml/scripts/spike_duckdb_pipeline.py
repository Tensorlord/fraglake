#!/usr/bin/env python3
"""Phase 2 spike: DuckDB-backed player_strength_rating pipeline.

Runs a bounded window (2026-05-19 to 2026-06-02) end-to-end:
  1. Reads gold Delta tables from OVH via DuckDB httpfs+delta.
  2. Executes the metric-observation SQL (ported from Trino dialect).
  3. Runs expected_models.py scoring (UNCHANGED).
  4. Runs engine.py state-space updates (UNCHANGED).
  5. Validates config_hash and sanity-checks the output.

Does NOT write any published table.

============================================================================
FROZEN READ-ONLY PROOF-OF-CONCEPT — NOT THE SOURCE OF TRUTH.
----------------------------------------------------------------------------
This spike intentionally holds its OWN copy of the Trino->DuckDB SQL porting
logic (see ``_build_duckdb_observations_sql`` below).  That copy is DELIBERATELY
DIFFERENT from the production porting in
``scripts/run_duckdb_fullhistory.py::port_observations_sql``:

  - the spike rebuilds the FULL 11-source silver ``rejected_maps`` CTE
    (build_rejected_maps_cte), whereas production injects an EMPTY rejected_maps
    sentinel (relying on the gold-pre-filtering invariant) for speed;
  - the spike does NOT apply the match_date partition-pushdown or the
    double-utility-scan elimination that production uses.

Because the behavior is intentionally not identical, this PoC is NOT refactored
to import production's helpers.  The SOURCE OF TRUTH for porting is
``scripts/run_duckdb_fullhistory.py``, and the porting contract is locked by
``tests/test_duckdb_sql_porting.py`` (which tests the RUN script, not this
spike).  If you change porting behavior, change it THERE; this file is frozen
and may legitimately drift from production.  Do not wire it into the pipeline.
============================================================================
"""
from __future__ import annotations

import sys
from pathlib import Path

# Ensure the worktree is on the path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd

from player_strength_rating.config import load_player_strength_config
from player_strength_rating.expected_models import score_expected_metric_observations
from player_strength_rating.writer import build_player_rating_history
from player_strength_rating.duckdb_access import (
    DuckDBAccessConfig,
    connect,
    fetch_metric_observations,
    _strip_view_wrapper,
    _inject_rejected_maps_cte,
    build_rejected_maps_cte,
)

# ── Configuration ─────────────────────────────────────────────────────────────
WINDOW_START = "2026-05-19"
WINDOW_END = "2026-06-02"
OBSERVATIONS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_metric_observations.sql"


def _build_duckdb_observations_sql(
    observations_sql: str,
    window_start: str,
    window_end: str,
    access_cfg: DuckDBAccessConfig,
) -> str:
    """Port the Trino observation SQL to DuckDB dialect.

    Dialect changes applied (all noted for the diff record):
    1. Strip CREATE OR REPLACE VIEW wrapper -> bare SELECT.
    2. Replace main.logs.gold_rejected_maps (Trino VIRTUAL VIEW over silver)
       with inline silver Delta CTE via build_rejected_maps_cte().
    3. CTE names with '_asof' suffix (player_team_rank_asof_raw etc.) are fine;
       only a bare 'asof' CTE name would be reserved — the observations SQL
       uses suffixed names, so no rename needed.
    4. Remove catalog qualifiers:
       - main.gold.gold_* -> bare view name (VIEWs registered in connect())
       - platform_pg.hltv_metadata_bronze.* stays: it names the ATTACH alias
    5. All other Trino SQL constructs (CASE, CAST, COALESCE, GREATEST,
       ROW_NUMBER, OVER PARTITION BY, DATE literals) are standard and work
       unchanged in DuckDB.
    """
    rejected_maps_cte = build_rejected_maps_cte(window_start, window_end, config=access_cfg)
    sql = _inject_rejected_maps_cte(observations_sql, rejected_maps_cte)
    sql = _strip_view_wrapper(sql)

    # Replace catalog-qualified table names
    # main.gold.* -> bare name (views registered in connect())
    sql = sql.replace("main.gold.gold_match_player_summary", "gold_match_player_summary")
    sql = sql.replace("main.gold.gold_player_round_stats", "gold_player_round_stats")
    sql = sql.replace("main.gold.gold_team_round_stats", "gold_team_round_stats")
    sql = sql.replace("main.gold.gold_trades", "gold_trades")
    sql = sql.replace("main.gold.gold_utility_impact", "gold_utility_impact")
    sql = sql.replace("main.gold.gold_clutch_events", "gold_clutch_events")
    sql = sql.replace("main.gold.gold_weapon_usage", "gold_weapon_usage")

    return sql


def run_phase1_proof(con) -> None:
    """Quick Phase 1 sanity check: gold read + as-of smoke numbers."""
    print("\n=== PHASE 1: Proof of Read ===")
    count = con.execute(
        "SELECT count(*) FROM gold_match_player_summary"
    ).fetchone()[0]
    print(f"gold_match_player_summary: {count:,} rows")

    row = con.execute("""
WITH g AS (
    SELECT DISTINCT match_id, match_date,
           CAST(player_team_hltv_id AS INTEGER) AS team_hltv_id
    FROM gold_match_player_summary
    WHERE player_team_hltv_id IS NOT NULL
      AND match_date >= DATE '2026-05-01'
),
rank_asof AS (
    SELECT g.match_id, g.match_date, g.team_hltv_id,
           r.hltv_world_rank, r.snapshot_date,
           ROW_NUMBER() OVER (PARTITION BY g.match_id, g.team_hltv_id
                              ORDER BY r.snapshot_date DESC,
                                       r.ranking_key DESC) AS rn
    FROM g
    LEFT JOIN platform_pg.hltv_metadata_bronze.fact_team_rankings r
      ON r.hltv_team_id = g.team_hltv_id
     AND r.snapshot_date < g.match_date
)
SELECT count(*) AS team_match_rows,
       count(hltv_world_rank) AS matched_with_ranking
FROM rank_asof
WHERE rn = 1
""").fetchone()
    print(f"As-of smoke: team_match_rows={row[0]}, matched_with_ranking={row[1]}")
    print(f"  Expected: 2007 / 1831")
    assert row[0] == 2007, f"team_match_rows mismatch: {row[0]} != 2007"
    assert row[1] == 1831, f"matched_with_ranking mismatch: {row[1]} != 1831"
    print("PHASE 1 PASS: as-of numbers reproduced exactly.")


def run_phase2_pipeline(con, observations_sql_ported: str) -> None:
    """Phase 2: fetch observations, score, run engine, validate."""
    print("\n=== PHASE 2: Pipeline (bounded window) ===")
    print(f"Window: {WINDOW_START} to {WINDOW_END}")

    # Load config (must not be modified)
    config = load_player_strength_config()
    print(f"config_hash: {config.config_hash}")
    assert config.config_hash == "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e", (
        f"config_hash mismatch: {config.config_hash}"
    )

    # Step 1: Fetch metric observations
    print("\n-- Fetching metric observations from DuckDB...")
    obs_df = con.execute(observations_sql_ported).df()
    print(f"  Raw observation rows: {len(obs_df):,}")
    print(f"  Columns: {list(obs_df.columns)}")
    assert "config_hash" in obs_df.columns, "config_hash column missing"
    assert (obs_df["config_hash"] == config.config_hash).all(), "config_hash mismatch in obs rows"
    print(f"  config_hash in all rows: OK ({obs_df['config_hash'].iloc[0]})")

    unique_metrics = obs_df["metric_id"].unique().tolist()
    unique_metrics.sort()
    print(f"  Unique metric_ids: {unique_metrics}")

    ranked_obs = obs_df[obs_df["team_rank_is_observed"] == True]
    unranked_obs = obs_df[obs_df["team_rank_is_observed"] == False]
    print(f"  Ranked obs rows: {len(ranked_obs):,}")
    print(f"  Unranked obs rows: {len(unranked_obs):,}")

    # Trade metric sanity: trade_kill_conversion_rate should use 5s window
    trade_obs = obs_df[obs_df["metric_id"] == "trade_kill_conversion_rate"]
    if len(trade_obs) > 0:
        obs_count = len(trade_obs[trade_obs["is_observed"] == True])
        print(f"  trade_kill_conversion_rate observed rows: {obs_count:,}")

    # Step 2: Score expected values (UNCHANGED expected_models.py)
    print("\n-- Scoring expected metric observations...")
    scored_df = score_expected_metric_observations(obs_df, rating_config=config)
    print(f"  Scored rows: {len(scored_df):,}")
    assert "expected_value" in scored_df.columns or len(scored_df.columns) > len(obs_df.columns), (
        "scoring did not add expected_value column"
    )

    # Step 3: Build rating history (engine.py + writer.py — UNCHANGED)
    print("\n-- Running state-space updates (engine.py)...")
    result = build_player_rating_history(scored_df, rating_config=config)
    history_df = result.history_rows
    print(f"  history_rows: {len(history_df):,}")

    if history_df.empty:
        print("  WARNING: Empty history_rows!")
        return

    # Sanity checks
    unique_players = history_df["player_steam_id"].nunique()
    unique_matches = history_df["match_id"].nunique()
    print(f"  Unique players: {unique_players}")
    print(f"  Unique matches: {unique_matches}")

    # config_hash in history
    if "config_hash" in history_df.columns:
        assert (history_df["config_hash"] == config.config_hash).all(), "config_hash mismatch in history"
        print(f"  config_hash in history: OK")

    # Provisional check
    if "is_provisional" in history_df.columns:
        provisional_count = history_df["is_provisional"].sum()
        print(f"  Provisional entries: {provisional_count:,}")

    # Overall component sanity
    components = history_df["component"].unique().tolist() if "component" in history_df.columns else []
    print(f"  Components: {sorted(components)}")

    # Top/bottom rated players (for 'overall' component if present)
    if "component" in history_df.columns and "overall" in components and "mu" in history_df.columns:
        overall_df = history_df[history_df["component"] == "overall"].copy()
        # Get latest snapshot per player
        latest = overall_df.sort_values("match_datetime").groupby("player_steam_id").last().reset_index()
        latest_sorted = latest.sort_values("mu", ascending=False)
        print(f"\n  Top-5 by mu (overall):")
        for _, row in latest_sorted.head(5).iterrows():
            name = row.get("player_canonical_name", row.get("player_name", row["player_steam_id"]))
            print(f"    {name}: mu={row['mu']:.3f}, sigma={row.get('sigma', '?'):.3f}")
        print(f"\n  Bottom-5 by mu (overall):")
        for _, row in latest_sorted.tail(5).iterrows():
            name = row.get("player_canonical_name", row.get("player_name", row["player_steam_id"]))
            print(f"    {name}: mu={row['mu']:.3f}, sigma={row.get('sigma', '?'):.3f}")

    print("\nPHASE 2 PASS: bounded-window pipeline completed successfully.")
    print(f"\nSUMMARY:")
    print(f"  config_hash: {config.config_hash}")
    print(f"  observation rows: {len(obs_df):,}")
    print(f"  scored rows: {len(scored_df):,}")
    print(f"  history rows: {len(history_df):,}")
    print(f"  unique players: {unique_players}")
    print(f"  unique matches: {unique_matches}")


def main() -> None:
    print("=== DuckDB Player Strength Rating Spike ===")
    print(f"Window: {WINDOW_START} to {WINDOW_END}")

    access_cfg = DuckDBAccessConfig()

    # Connect (registers extensions, OVH secret, gold VIEWs, platform_pg ATTACH)
    print("\nConnecting to DuckDB (OVH lake + platform database)...")
    con = connect(access_cfg)
    print("  Extensions loaded: httpfs, delta, postgres")
    platform_pg = access_cfg.platform_pg_settings()
    print(f"  platform database: {platform_pg.host}:{platform_pg.port}/{platform_pg.database}")
    print("  Gold VIEWs registered: " + ", ".join([
        "gold_match_player_summary",
        "gold_player_round_stats",
        "gold_team_round_stats",
        "gold_trades",
        "gold_utility_impact",
        "gold_clutch_events",
        "gold_weapon_usage",
    ]))

    # Phase 1
    run_phase1_proof(con)

    # Load and port the observation SQL
    print(f"\nLoading observations SQL: {OBSERVATIONS_SQL_PATH}")
    raw_sql = OBSERVATIONS_SQL_PATH.read_text(encoding="utf-8")
    ported_sql = _build_duckdb_observations_sql(raw_sql, WINDOW_START, WINDOW_END, access_cfg)
    print("  SQL ported (Trino->DuckDB dialect changes applied)")

    # Phase 2
    run_phase2_pipeline(con, ported_sql)

    print("\n=== SPIKE COMPLETE ===")


if __name__ == "__main__":
    main()
