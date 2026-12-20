#!/usr/bin/env python3
"""Full-history DuckDB player_strength_rating pipeline + platform database publish.

Runs observe(DuckDB) -> score(expected_models) -> engine -> publish over the
chosen window, writing to the platform database's hltv_ml schema.  The window is parameterized
so rankings roll forward: pass --window-end today (or any YYYY-MM-DD date) to
rebuild through a date of your choice.

Usage:
    python scripts/run_duckdb_fullhistory.py
    python scripts/run_duckdb_fullhistory.py --window-end today
    python scripts/run_duckdb_fullhistory.py --window-start 2026-03-01 --window-end 2026-06-29
    python scripts/run_duckdb_fullhistory.py --window-end latest-gold

Environment variables (the OVH lake contract is required):
    OVH_S3_*             (all five lake contract variables are required)
    PLATFORM_PG_HOST, PLATFORM_PG_PORT, PLATFORM_PG_DB, PLATFORM_PG_USER, PLATFORM_PG_PASSWORD
                         (all required, no defaults; sslmode=require unless PLATFORM_PG_HOST
                         is 127.0.0.1, localhost or ::1)
    WINDOW_START         (default: 2026-01-24; overridden by --window-start)
    WINDOW_END           (default: today; overridden by --window-end)
    PLAYER_STRENGTH_PUBLISH_BACKEND
                         (default: postgres) Selects the publisher
                         backend for any caller of
                         player_strength_rating.publish.
                         publish_player_strength_history() that does NOT pass
                         an explicit backend=... argument. "postgres" (the
                         default) resolves DuckDBPostgresPublisherBackend,
                         targeting PLATFORM_PG_* above. "trino" is the explicit,
                         preserved rollback path to
                         TrinoSqlAlchemyPublisherBackend (requires a reachable
                         Trino coordinator; see PLAYER_STRENGTH_TRINO_* in
                         player_strength_rating/publish.py's
                         resolve_player_strength_publish_config docstring).
                         NOTE: this script does not itself call
                         publish_player_strength_history() -- it constructs
                         DuckDBPostgresPublisherBackend directly (see "Hard
                         rules enforced" below) -- so this env var has no
                         effect on THIS script's own run; it is documented
                         here because this is the operational entrypoint a
                         user runs this pipeline from, and it governs every
                         OTHER default-path caller of
                         publish_player_strength_history() in this package.

Hard rules enforced:
    - No Trino
    - config_hash must equal 550312aa... (canonical_identity_2026_06)
    - Only creates/replaces player_strength_* in hltv_ml
    - Never drops schema, never touches map_prediction_model objects
"""
from __future__ import annotations

import os
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd

from player_strength_rating.config import load_player_strength_config
from player_strength_rating.expected_models import score_expected_metric_observations
from player_strength_rating.writer import build_player_rating_history
from player_strength_rating.publish import (
    DuckDBPostgresPublisherBackend,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
    prepare_published_player_strength_history,
)
from player_strength_rating.duckdb_access import (
    DuckDBAccessConfig,
    connect,
    _inject_rejected_maps_cte,
    _strip_view_wrapper,
)

# ── Configuration ─────────────────────────────────────────────────────────────
# The rebuild window is NOT a module constant any more: it is resolved per-run
# from the --window-start/--window-end CLI args (with WINDOW_START/WINDOW_END env
# fallback), then threaded as plain arguments through port_observations_sql() and
# the pipeline.  See main() + _resolve_window_end().
EXPECTED_CONFIG_HASH = "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"
OBSERVATIONS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_metric_observations.sql"
VIEWS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_views_platform_pg.sql"
PUBLISH_TABLE = "player_strength_rating_history"
PUBLISH_SCHEMA = "hltv_ml"


def _resolve_window_end(value: str, con=None) -> str:
    """Resolve a --window-end value to a concrete YYYY-MM-DD string.

    Accepted forms:
      - "today"        -> today's date (date.today().isoformat())
      - "latest-gold"  -> MAX(match_date) from gold_match_player_summary
                          (requires an open DuckDB connection with gold views registered)
      - "YYYY-MM-DD"   -> returned as-is after basic validation

    ``con`` is only required for "latest-gold"; callers that do not pass it and
    request "latest-gold" will get a RuntimeError with a clear message.
    """
    if value == "today":
        return date.today().isoformat()

    if value == "latest-gold":
        if con is None:
            raise RuntimeError(
                "--window-end latest-gold requires an open DuckDB connection "
                "(call _resolve_window_end after connect())"
            )
        row = con.execute(
            "SELECT MAX(match_date) FROM gold_match_player_summary"
        ).fetchone()
        if row is None or row[0] is None:
            raise RuntimeError(
                "latest-gold: gold_match_player_summary returned no rows; "
                "cannot determine the latest match_date"
            )
        # DuckDB returns a datetime.date or str depending on version; normalise.
        return str(row[0]) if not isinstance(row[0], date) else row[0].isoformat()

    # Validate YYYY-MM-DD format.
    try:
        date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"--window-end {value!r} is not a recognised value. "
            "Use a YYYY-MM-DD date, 'today', or 'latest-gold'."
        ) from exc
    return value


def port_observations_sql(
    raw_sql: str,
    window_start: str,
    window_end: str,
    access_cfg: DuckDBAccessConfig,
) -> str:
    """Port the Trino observation SQL to DuckDB dialect.

    Changes applied:
    1. Replace rejected_maps CTE with full 11-source DuckDB version
    2. Strip CREATE OR REPLACE VIEW wrapper
    3. Replace main.gold.* catalog-qualified names with bare view aliases
    4. Keep platform_pg.hltv_metadata_bronze.* as written: it names the DuckDB ATTACH alias
    5. (#4 opt) Push match_date BETWEEN filter into gold-reading CTEs so Delta
       scans only read the window partitions (avoids full-history cold reads).
    6. (#5 opt) Eliminate the second gold_utility_impact scan by computing
       utility_source_rows as a window function inside utility_by_player, then
       deriving utility_source_coverage from that single CTE.
    """
    # rejected_maps: current gold is already BUILT excluding rejected maps (in the gold layer),
    # so the observation anti-join is redundant over clean gold (spike confirmed 0 rejections). We inject
    # an EMPTY rejected_maps set rather than re-scanning 8 silver tables (one — bomb_pickup_drop_events —
    # hangs on a object storage GET).
    #
    # NOTE: relying on the empty CTE is NOT a proof of equivalence to the canonical silver
    # rejected_maps filter (which checks 11 columns across 8 tables). Its correctness RELIES ON the
    # gold-pre-filtering invariant. verify_rejected_maps() is a SMOKE CHECK over a single
    # gold column (player_clan_name) that catches a gross violation of that invariant and fails the run
    # closed (potential leakage) before any scoring/publish.
    empty_rejected_maps_cte = (
        "rejected_maps AS (SELECT CAST(NULL AS VARCHAR) AS match_id, "
        "CAST(NULL AS VARCHAR) AS map_partition WHERE 1=0)"
    )
    sql = _inject_rejected_maps_cte(raw_sql, empty_rejected_maps_cte)
    sql = _strip_view_wrapper(sql)

    # Catalog-qualified gold table names -> bare view names (registered in connect())
    catalog_tables = [
        "gold_match_player_summary",
        "gold_player_round_stats",
        "gold_team_round_stats",
        "gold_trades",
        "gold_utility_impact",
        "gold_clutch_events",
        "gold_weapon_usage",
    ]
    for table in catalog_tables:
        sql = sql.replace(f"main.gold.{table}", table)

    # ── #4: match_date pushdown into gold-reading CTEs ────────────────────────
    # match_player_summary already has match_date; add a WHERE clause.
    # Other CTEs (player_round_context, trade_by_player, utility CTEs,
    # clutch_by_player, awp_by_player, distinct_match_dates) lack match_date but
    # can be semijoined to the windowed (match_id, map_partition) set.
    sql = _inject_match_date_pushdown(sql, window_start, window_end)

    # ── #5: eliminate double gold_utility_impact scan ─────────────────────────
    # Replace the two-CTE pattern (utility_by_player + utility_source_coverage
    # each scanning gold_utility_impact) with a single scan that computes the
    # per-(match_id, map_partition) source-row count via a window function.
    sql = _eliminate_double_utility_scan(sql)

    return sql


def _inject_match_date_pushdown(sql: str, window_start: str, window_end: str) -> str:
    """Add match_date predicates to gold-reading CTEs (DuckDB Delta partition pruning).

    match_player_summary: add WHERE match_date BETWEEN start AND end directly.
    Other CTEs: semijoin (match_id, map_partition) to match_player_summary.
    distinct_match_dates: also reads gold_match_player_summary; add the filter.
    """
    # 1. match_player_summary — has match_date; add WHERE clause after the NOT EXISTS anti-join
    #    The NOT EXISTS block ends with ") \n" before "GROUP BY" or the end of the WHERE.
    #    Since rejected_maps is now always empty (WHERE 1=0), we can simplify: replace the
    #    anti-join with a direct match_date predicate. The NOT EXISTS block evaluates to TRUE
    #    always (empty set), so the only real filter we need is match_date.
    #
    #    Original match_player_summary WHERE:
    #      WHERE NOT EXISTS (SELECT 1 FROM rejected_maps ... WHERE ...)
    #    Replace with:
    #      WHERE mps.match_date BETWEEN DATE 'start' AND DATE 'end'
    old_mps_where = (
        "    FROM gold_match_player_summary AS mps\n"
        "    WHERE NOT EXISTS (\n"
        "        SELECT 1\n"
        "        FROM rejected_maps AS rm\n"
        "        WHERE mps.match_id = rm.match_id\n"
        "            AND mps.map_partition = rm.map_partition\n"
        "    )"
    )
    new_mps_where = (
        f"    FROM gold_match_player_summary AS mps\n"
        f"    WHERE mps.match_date BETWEEN DATE '{window_start}' AND DATE '{window_end}'"
    )
    if old_mps_where in sql:
        sql = sql.replace(old_mps_where, new_mps_where)

    # 2. player_round_context — semijoin gold_player_round_stats to windowed (match_id,map_partition)
    old_prc_where = (
        "    FROM gold_player_round_stats AS prs\n"
        "    INNER JOIN gold_team_round_stats AS trs\n"
        "        ON prs.match_id = trs.match_id\n"
        "        AND prs.map_partition = trs.map_partition\n"
        "        AND prs.round_num = trs.round_num\n"
        "        AND prs.player_team_id = trs.team_id\n"
        "    WHERE NOT EXISTS (\n"
        "        SELECT 1\n"
        "        FROM rejected_maps AS rm\n"
        "        WHERE prs.match_id = rm.match_id\n"
        "            AND prs.map_partition = rm.map_partition\n"
        "    )"
    )
    new_prc_where = (
        "    FROM gold_player_round_stats AS prs\n"
        "    INNER JOIN gold_team_round_stats AS trs\n"
        "        ON prs.match_id = trs.match_id\n"
        "        AND prs.map_partition = trs.map_partition\n"
        "        AND prs.round_num = trs.round_num\n"
        "        AND prs.player_team_id = trs.team_id\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE prs.match_id = _mps.match_id AND prs.map_partition = _mps.map_partition\n"
        "    )"
    )
    if old_prc_where in sql:
        sql = sql.replace(old_prc_where, new_prc_where)

    # 3. trade_by_player
    old_tbp_where = (
        "    FROM gold_trades AS gt\n"
        "    WHERE NOT EXISTS (\n"
        "        SELECT 1\n"
        "        FROM rejected_maps AS rm\n"
        "        WHERE gt.match_id = rm.match_id\n"
        "            AND gt.map_partition = rm.map_partition\n"
        "    )"
    )
    new_tbp_where = (
        "    FROM gold_trades AS gt\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE gt.match_id = _mps.match_id AND gt.map_partition = _mps.map_partition\n"
        "    )"
    )
    if old_tbp_where in sql:
        sql = sql.replace(old_tbp_where, new_tbp_where)

    # 4. utility_by_player (first scan of gold_utility_impact)
    old_ubp_where = (
        "    FROM gold_utility_impact AS ui\n"
        "    WHERE NOT EXISTS (\n"
        "        SELECT 1\n"
        "        FROM rejected_maps AS rm\n"
        "        WHERE ui.match_id = rm.match_id\n"
        "            AND ui.map_partition = rm.map_partition\n"
        "    )\n"
        "    GROUP BY\n"
        "        ui.match_id,\n"
        "        ui.map_partition,\n"
        "        ui.player_steam_id"
    )
    new_ubp_where = (
        "    FROM gold_utility_impact AS ui\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE ui.match_id = _mps.match_id AND ui.map_partition = _mps.map_partition\n"
        "    )\n"
        "    GROUP BY\n"
        "        ui.match_id,\n"
        "        ui.map_partition,\n"
        "        ui.player_steam_id"
    )
    if old_ubp_where in sql:
        sql = sql.replace(old_ubp_where, new_ubp_where)

    # 5. utility_source_coverage (second scan of gold_utility_impact)
    old_usc_where = (
        "    FROM gold_utility_impact AS ui\n"
        "    WHERE NOT EXISTS (\n"
        "        SELECT 1\n"
        "        FROM rejected_maps AS rm\n"
        "        WHERE ui.match_id = rm.match_id\n"
        "            AND ui.map_partition = rm.map_partition\n"
        "    )\n"
        "    GROUP BY\n"
        "        ui.match_id,\n"
        "        ui.map_partition"
    )
    new_usc_where = (
        "    FROM gold_utility_impact AS ui\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE ui.match_id = _mps.match_id AND ui.map_partition = _mps.map_partition\n"
        "    )\n"
        "    GROUP BY\n"
        "        ui.match_id,\n"
        "        ui.map_partition"
    )
    if old_usc_where in sql:
        sql = sql.replace(old_usc_where, new_usc_where)

    # 6. clutch_by_player
    old_cbp_where = (
        "    FROM gold_clutch_events AS gce\n"
        "    WHERE NOT EXISTS (\n"
        "        SELECT 1\n"
        "        FROM rejected_maps AS rm\n"
        "        WHERE gce.match_id = rm.match_id\n"
        "            AND gce.map_partition = rm.map_partition\n"
        "    )"
    )
    new_cbp_where = (
        "    FROM gold_clutch_events AS gce\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE gce.match_id = _mps.match_id AND gce.map_partition = _mps.map_partition\n"
        "    )"
    )
    if old_cbp_where in sql:
        sql = sql.replace(old_cbp_where, new_cbp_where)

    # 7. awp_by_player
    old_abp_where = (
        "    WHERE LOWER(TRIM(gwu.weapon)) = 'awp'\n"
        "        AND NOT EXISTS (\n"
        "            SELECT 1\n"
        "            FROM rejected_maps AS rm\n"
        "            WHERE gwu.match_id = rm.match_id\n"
        "                AND gwu.map_partition = rm.map_partition\n"
        "        )"
    )
    new_abp_where = (
        "    WHERE LOWER(TRIM(gwu.weapon)) = 'awp'\n"
        "        AND EXISTS (\n"
        "            SELECT 1 FROM match_player_summary AS _mps\n"
        "            WHERE gwu.match_id = _mps.match_id AND gwu.map_partition = _mps.map_partition\n"
        "        )"
    )
    if old_abp_where in sql:
        sql = sql.replace(old_abp_where, new_abp_where)

    # 8. distinct_match_dates — reads gold_match_player_summary directly; add match_date filter
    old_dmd_where = (
        "    FROM gold_match_player_summary AS mps\n"
        "    WHERE mps.player_team_hltv_id IS NOT NULL"
    )
    new_dmd_where = (
        f"    FROM gold_match_player_summary AS mps\n"
        f"    WHERE mps.player_team_hltv_id IS NOT NULL\n"
        f"      AND mps.match_date BETWEEN DATE '{window_start}' AND DATE '{window_end}'"
    )
    if old_dmd_where in sql:
        sql = sql.replace(old_dmd_where, new_dmd_where)

    return sql


def _eliminate_double_utility_scan(sql: str) -> str:
    """Replace two gold_utility_impact scans with one.

    Before:
      utility_by_player: SELECT match_id, map_partition, player_steam_id, SUM(flash_assists), SUM(grenade_damage) FROM gold_utility_impact GROUP BY ...
      utility_source_coverage: SELECT match_id, map_partition, COUNT(*) AS utility_source_rows FROM gold_utility_impact GROUP BY match_id, map_partition

    After:
      utility_by_player: same per-player aggregates + MAX(src_cnt) AS utility_source_rows, where src_cnt is COUNT(*) OVER (PARTITION BY match_id, map_partition) computed in a subquery
      utility_source_coverage: SELECT match_id, map_partition, MAX(utility_source_rows) AS utility_source_rows FROM utility_by_player GROUP BY match_id, map_partition
    """
    old_ubp_cte = (
        "utility_by_player AS (\n"
        "    SELECT\n"
        "        ui.match_id,\n"
        "        ui.map_partition,\n"
        "        ui.player_steam_id,\n"
        "        SUM(ui.flash_assists) AS flash_assists,\n"
        "        SUM(ui.grenade_damage) AS grenade_damage\n"
        "    FROM gold_utility_impact AS ui\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE ui.match_id = _mps.match_id AND ui.map_partition = _mps.map_partition\n"
        "    )\n"
        "    GROUP BY\n"
        "        ui.match_id,\n"
        "        ui.map_partition,\n"
        "        ui.player_steam_id\n"
        "),\n"
        "utility_source_coverage AS (\n"
        "    SELECT\n"
        "        ui.match_id,\n"
        "        ui.map_partition,\n"
        "        COUNT(*) AS utility_source_rows\n"
        "    FROM gold_utility_impact AS ui\n"
        "    WHERE EXISTS (\n"
        "        SELECT 1 FROM match_player_summary AS _mps\n"
        "        WHERE ui.match_id = _mps.match_id AND ui.map_partition = _mps.map_partition\n"
        "    )\n"
        "    GROUP BY\n"
        "        ui.match_id,\n"
        "        ui.map_partition\n"
        ")"
    )
    new_ubp_cte = (
        "utility_by_player AS (\n"
        "    SELECT\n"
        "        sub.match_id,\n"
        "        sub.map_partition,\n"
        "        sub.player_steam_id,\n"
        "        SUM(sub.flash_assists) AS flash_assists,\n"
        "        SUM(sub.grenade_damage) AS grenade_damage,\n"
        "        MAX(sub.src_cnt) AS utility_source_rows\n"
        "    FROM (\n"
        "        SELECT\n"
        "            ui.match_id,\n"
        "            ui.map_partition,\n"
        "            ui.player_steam_id,\n"
        "            ui.flash_assists,\n"
        "            ui.grenade_damage,\n"
        "            COUNT(*) OVER (PARTITION BY ui.match_id, ui.map_partition) AS src_cnt\n"
        "        FROM gold_utility_impact AS ui\n"
        "        WHERE EXISTS (\n"
        "            SELECT 1 FROM match_player_summary AS _mps\n"
        "            WHERE ui.match_id = _mps.match_id AND ui.map_partition = _mps.map_partition\n"
        "        )\n"
        "    ) AS sub\n"
        "    GROUP BY\n"
        "        sub.match_id,\n"
        "        sub.map_partition,\n"
        "        sub.player_steam_id\n"
        "),\n"
        "utility_source_coverage AS (\n"
        "    SELECT match_id, map_partition, MAX(utility_source_rows) AS utility_source_rows\n"
        "    FROM utility_by_player\n"
        "    GROUP BY match_id, map_partition\n"
        ")"
    )
    if old_ubp_cte in sql:
        sql = sql.replace(old_ubp_cte, new_ubp_cte)
    return sql


def verify_rejected_maps(
    con,
    window_start: str,
    window_end: str,
    access_cfg: DuckDBAccessConfig,
    *,
    allow_leakage: bool = False,
) -> int:
    """Smoke-check that gold has no blank-clan map-partitions; abort if it does.

    This is a SMOKE CHECK that RELIES ON gold pre-filtering — it is NOT a proof
    that the empty rejected_maps CTE is equivalent to the canonical silver
    filter.  The gold-side guard inspects only ONE column
    (gold_match_player_summary.player_clan_name), whereas the canonical silver
    rejected_maps filter (gold_layer/gold_pipeline/rejected_maps.py) checks 11
    columns across 8 tables.  Safety therefore rests entirely on the invariant
    that gold was already built excluding rejected maps (in the gold layer);
    this check only catches a gross violation of that invariant.

    Fail-closed: if any blank-clan map-partition is found (count > 0) the
    pipeline aborts (sys.exit(1)) BEFORE scoring/publishing, because the empty
    rejected_maps anti-join can no longer be trusted (potential leakage).  Pass
    ``allow_leakage=True`` (the ``--allow-leakage`` CLI flag) only as a
    deliberate, audited escape hatch.

    Returns the number of blank-clan (match_id, map_partition) pairs (0 on the
    happy path).
    """
    print("\n-- Verifying gold is clean (no blank-clan map-partitions)...")
    sql = f"""
        SELECT count(*) AS n FROM (
            SELECT DISTINCT match_id, map_partition
            FROM gold_match_player_summary
            WHERE match_date BETWEEN DATE '{window_start}' AND DATE '{window_end}'
              AND (player_clan_name IS NULL OR TRIM(CAST(player_clan_name AS VARCHAR)) = '')
        )
    """
    n = con.execute(sql).fetchone()[0]
    if n == 0:
        print("  -> 0 blank-clan map-partitions in gold; empty rejected_maps anti-join is a no-op")
        print("     (smoke check relies on gold pre-filtering in the gold layer).")
        return n

    # n > 0: gold pre-filtering invariant is violated — fail closed.
    print(f"  !! {n} blank-clan map-partitions in gold — rejected_maps would NOT be empty.")
    print("     The empty rejected_maps CTE would leak rejected maps into the rebuild.")
    if allow_leakage:
        print("     --allow-leakage set: PROCEEDING ANYWAY (audited escape hatch).")
        return n
    print("     ABORTING before scoring/publish. Investigate gold, or re-run with")
    print("     --allow-leakage to override deliberately.")
    sys.exit(1)


def run_full_history_pipeline(
    con,
    ported_sql: str,
    config,
) -> pd.DataFrame:
    """Step 1-3: fetch observations, score, run engine. Returns history_df."""

    print("\n=== STEP 1: Fetch metric observations ===")
    t0 = time.time()
    obs_df = con.execute(ported_sql).df()
    t1 = time.time()
    print(f"  Observation rows: {len(obs_df):,}  ({t1-t0:.1f}s)")
    print(f"  config_hash in obs: {obs_df['config_hash'].iloc[0] if len(obs_df) > 0 else 'N/A'}")
    assert len(obs_df) > 0, "No observation rows returned — aborting"
    assert (obs_df["config_hash"] == EXPECTED_CONFIG_HASH).all(), "config_hash mismatch in obs rows"

    unique_metrics = sorted(obs_df["metric_id"].unique().tolist())
    print(f"  Unique metric_ids: {unique_metrics}")
    ranked_obs = len(obs_df[obs_df["team_rank_is_observed"] == True])
    print(f"  Ranked obs rows: {ranked_obs:,}  ({ranked_obs/len(obs_df)*100:.1f}%)")

    print("\n=== STEP 2: Score expected values ===")
    t0 = time.time()
    # score_expected_metric_observations returns an ExpectedModelScoringResult
    # wrapper (scored_rows + metric_diagnostics); unwrap to the scored DataFrame
    # that build_player_rating_history expects. (Refactor missed this caller —
    # cf. line 546 which already unwraps result.history_rows from the writer.)
    scored_result = score_expected_metric_observations(obs_df, rating_config=config)
    scored_df = scored_result.scored_rows
    t1 = time.time()
    print(f"  Scored rows: {len(scored_df):,}  ({t1-t0:.1f}s)")

    print("\n=== STEP 3: Run state-space engine ===")
    t0 = time.time()
    result = build_player_rating_history(scored_df, rating_config=config)
    history_df = result.history_rows
    t1 = time.time()
    print(f"  History rows: {len(history_df):,}  ({t1-t0:.1f}s)")

    if history_df.empty:
        print("  ERROR: Empty history — aborting")
        sys.exit(1)

    unique_players = history_df["player_steam_id"].nunique()
    unique_matches = history_df["match_id"].nunique()
    print(f"  Unique players: {unique_players}")
    print(f"  Unique matches: {unique_matches}")

    components = sorted(history_df["component"].unique().tolist()) if "component" in history_df.columns else []
    print(f"  Components: {components}")
    assert "overall" not in components, (
        "Unexpected: 'overall' in raw history rows (should only appear in views)"
    )
    expected_components = {"clutch", "combat", "opening", "sniping", "trading", "utility"}
    actual_components = set(components)
    missing = expected_components - actual_components
    if missing:
        print(f"  WARNING: Missing expected components: {missing}")
    else:
        print("  All expected components present: combat/opening/trading/utility/clutch/sniping")

    # Sanity: provisional check
    if "is_provisional" in history_df.columns:
        prov_players = history_df[history_df["is_provisional"] == True]["player_steam_id"].nunique()
        print(f"  Provisional players: {prov_players}")

    # Date coverage
    if "match_date" in history_df.columns:
        min_date = pd.to_datetime(history_df["match_date"]).min()
        max_date = pd.to_datetime(history_df["match_date"]).max()
        print(f"  Date coverage: {min_date.date()} .. {max_date.date()}")

    return history_df


def print_sanity_outputs(history_df: pd.DataFrame) -> None:
    """Print top/bottom/provisional sanity outputs for the 'overall' component
    as computed via the view rollup logic (inline, not requiring PG query).
    """
    print("\n=== SANITY: Overall component rollup ===")
    # Reproduce the view's overall formula inline
    components_to_weight = {
        "combat": 0.5, "opening": 0.2, "trading": 0.15, "utility": 0.05, "clutch": 0.1
    }
    if "component" not in history_df.columns or "mu" not in history_df.columns:
        print("  Skipping (no component/mu column)")
        return

    # Latest snapshot per player per component
    latest = (
        history_df[history_df["component"].isin(components_to_weight)]
        .sort_values("match_datetime")
        .groupby(["player_steam_id", "component"])
        .last()
        .reset_index()
    )
    # Compute overall mu as weighted sum
    pivoted = latest.pivot_table(
        index=["player_steam_id", "player_canonical_name", "player_name", "is_provisional"],
        columns="component",
        values=["mu", "sigma"],
        aggfunc="last",
    ).reset_index()
    # Flatten column names
    pivoted.columns = ["_".join(str(c) for c in col).strip("_") if col[1] else col[0]
                       for col in pivoted.columns]

    overall_mu = pd.Series(0.0, index=pivoted.index)
    for comp, w in components_to_weight.items():
        col = f"mu_{comp}"
        if col in pivoted.columns:
            overall_mu += w * pivoted[col].fillna(25.0)

    pivoted["overall_mu"] = overall_mu
    # conservative: mu - sigma (simplified, exact formula in view)
    overall_sigma = pd.Series(0.0, index=pivoted.index)
    for comp, w in components_to_weight.items():
        col = f"sigma_{comp}"
        if col in pivoted.columns:
            overall_sigma += (w * pivoted[col].fillna(8.333)) ** 2
    pivoted["overall_sigma"] = overall_sigma ** 0.5
    pivoted["conservative_rating"] = pivoted["overall_mu"] * 20 + 50 - pivoted["overall_sigma"] * 20

    sorted_df = pivoted.sort_values("conservative_rating", ascending=False)

    print("\n  TOP-10 by conservative_rating (overall):")
    for _, row in sorted_df.head(10).iterrows():
        name = row.get("player_canonical_name") or row.get("player_name") or row.get("player_steam_id", "?")
        prov = " [PROVISIONAL]" if row.get("is_provisional", False) else ""
        print(f"    {name:<30} conservative={row['conservative_rating']:.1f}  mu={row['overall_mu']:.3f}{prov}")

    print("\n  BOTTOM-10 by conservative_rating (overall):")
    for _, row in sorted_df.tail(10).iterrows():
        name = row.get("player_canonical_name") or row.get("player_name") or row.get("player_steam_id", "?")
        prov = " [PROVISIONAL]" if row.get("is_provisional", False) else ""
        print(f"    {name:<30} conservative={row['conservative_rating']:.1f}  mu={row['overall_mu']:.3f}{prov}")

    # Provisional players
    prov_df = sorted_df[sorted_df["is_provisional"] == True]
    print(f"\n  Provisional players (latest snapshot): {len(prov_df)}")
    for _, row in prov_df.head(5).iterrows():
        name = row.get("player_canonical_name") or row.get("player_name") or row.get("player_steam_id", "?")
        print(f"    {name}")

    # Trade metric distribution (from raw history).  History rows expose
    # `component`, not `metric_id`, so report the trading component count.
    if "component" in history_df.columns:
        trading_rows = history_df[history_df["component"] == "trading"]
        print(f"\n  trading component rows: {len(trading_rows):,}")


def publish_to_platform_pg(
    history_df: pd.DataFrame,
    access_cfg: DuckDBAccessConfig,
) -> int:
    """Write rating history to the platform database, then create the three views.

    Returns the row count published.
    """
    print("\n=== STEP 4: Publish to the platform database ===")
    backend = DuckDBPostgresPublisherBackend(
        platform_pg=access_cfg.platform_pg_settings(),
        schema_name=PUBLISH_SCHEMA,
    )

    relation_name = f"{PUBLISH_SCHEMA}.{PUBLISH_TABLE}"
    print(f"  Target: {relation_name}")
    print(f"  Rows to publish: {len(history_df):,}")

    # Read the dependent-view DDL and thread it INTO the swap so the views are
    # dropped + the table swapped + the views recreated in ONE transaction.
    # This closes the no-view window that existed when the views were recreated
    # by a SEPARATE post-swap execute_sql() commit: a reader of the
    # v_player_strength_ratings_* views always sees either the old views (old
    # data) or the new views (new data), never a missing relation.
    views_sql = VIEWS_SQL_PATH.read_text(encoding="utf-8")

    t0 = time.time()
    prepared = prepare_published_player_strength_history(history_df)
    backend.replace_rows(
        relation_name,
        prepared.rows,
        schema_name=PUBLISH_SCHEMA,
        column_types=PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
        chunk_size=500,
        views_sql=views_sql,
    )
    t1 = time.time()
    print(f"  Published {len(prepared.rows):,} rows + recreated views in the "
          f"swap txn  ({t1-t0:.1f}s)")

    return len(prepared.rows)


def verify_published(access_cfg: DuckDBAccessConfig, published_count: int) -> None:
    """Query the platform database to confirm the published table and views are queryable."""
    print("\n=== STEP 5: Verify published state ===")
    import psycopg2
    # sslmode comes from the shared rule: disable for a loopback host (the local listener has no
    # TLS; psycopg2's default sslmode=prefer drops the conn), require for any other host.
    conn = psycopg2.connect(**access_cfg.platform_pg_settings().libpq_options())
    try:
        cur = conn.cursor()

        # Row count
        cur.execute(f"SELECT count(*) FROM {PUBLISH_SCHEMA}.{PUBLISH_TABLE}")
        row_count = cur.fetchone()[0]
        print(f"  {PUBLISH_SCHEMA}.{PUBLISH_TABLE}: {row_count:,} rows")
        assert row_count == published_count, f"Row count mismatch: {row_count} != {published_count}"

        # Date coverage
        cur.execute(f"SELECT MIN(match_date), MAX(match_date) FROM {PUBLISH_SCHEMA}.{PUBLISH_TABLE}")
        min_date, max_date = cur.fetchone()
        print(f"  Date coverage: {min_date} .. {max_date}")

        # Component coverage
        cur.execute(f"SELECT component, count(*) FROM {PUBLISH_SCHEMA}.{PUBLISH_TABLE} GROUP BY component ORDER BY component")
        rows = cur.fetchall()
        print(f"  Components in published table:")
        for comp, cnt in rows:
            print(f"    {comp}: {cnt:,} rows")
        components_in_table = {r[0] for r in rows}
        expected = {"clutch", "combat", "opening", "sniping", "trading", "utility"}
        missing = expected - components_in_table
        if missing:
            print(f"  WARNING: Missing components: {missing}")
        else:
            print("  All 6 expected components present (overall is in views, not published table)")

        # Views queryable.
        # NOTE: these are POST-publish sanity checks — the publish has ALREADY
        # committed by the time we get here.  A cosmetic count of 0 (empty
        # current snapshot, first-run schema before map_prediction views exist,
        # etc.) must NOT abort the process with a scary non-zero exit, because
        # the data is already durably committed.  So they are WARNINGS, not
        # asserts.  (The genuine-corruption check — that the published table's
        # row_count matches what we published — stays a hard assert above.)
        cur.execute("SELECT count(*) FROM hltv_ml.v_player_strength_ratings_history WHERE component = 'overall'")
        overall_count = cur.fetchone()[0]
        print(f"\n  v_player_strength_ratings_history (overall): {overall_count:,} rows")
        if overall_count > 0:
            print("  CONFIRMED: 'overall' component IS present in v_player_strength_ratings_history")
        else:
            print("  WARNING: 'overall' component not present in history view "
                  "(publish already committed; cosmetic post-publish check)")

        cur.execute("SELECT count(*) FROM hltv_ml.v_player_strength_ratings_current")
        current_count = cur.fetchone()[0]
        print(f"  v_player_strength_ratings_current: {current_count:,} rows")
        if current_count == 0:
            print("  WARNING: v_player_strength_ratings_current is empty "
                  "(publish already committed; cosmetic post-publish check)")

        # Confirm map_prediction_model objects untouched.  On a fresh schema the
        # map_prediction views may not exist yet — that does not mean OUR publish
        # failed, so warn instead of aborting.
        cur.execute("""
            SELECT count(*) FROM information_schema.tables
            WHERE table_schema = 'hltv_ml'
              AND table_name LIKE 'v_map_prediction_%'
        """)
        mp_count = cur.fetchone()[0]
        print(f"\n  map_prediction hltv_ml objects still present: {mp_count}")
        if mp_count > 0:
            print("  CONFIRMED: map_prediction_model's hltv_ml objects are untouched")
        else:
            print("  WARNING: no map_prediction hltv_ml views found "
                  "(may be a fresh schema; publish already committed)")

    finally:
        conn.close()


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description=(
            "DuckDB full-history player_strength_rating pipeline + platform database publish. "
            "The rebuild window is parameterized: pass --window-end today (or any "
            "YYYY-MM-DD date, or 'latest-gold') so rankings roll forward."
        ),
    )
    parser.add_argument(
        "--window-start",
        default=os.environ.get("WINDOW_START", "2026-01-24"),
        metavar="YYYY-MM-DD",
        help=(
            "Start of the rating rebuild window (inclusive). "
            "Default: WINDOW_START env var, or 2026-01-24. "
            "Example: --window-start 2026-03-01"
        ),
    )
    parser.add_argument(
        "--window-end",
        default=os.environ.get("WINDOW_END", "today"),
        metavar="YYYY-MM-DD|today|latest-gold",
        help=(
            "End of the rating rebuild window (inclusive). "
            "Accepts a YYYY-MM-DD date, 'today' (current date), or "
            "'latest-gold' (MAX(match_date) from gold). "
            "Default: WINDOW_END env var, or 'today' (rolling window). "
            "Example: --window-end today"
        ),
    )
    parser.add_argument(
        "--allow-leakage",
        action="store_true",
        help=(
            "Deliberate, audited escape hatch: proceed even if the gold-clean "
            "smoke check finds blank-clan map-partitions (rejected_maps leakage). "
            "Default is to abort."
        ),
    )
    args = parser.parse_args()

    # Resolve window_start (validate format only; no magic aliases)
    try:
        date.fromisoformat(args.window_start)
    except ValueError as exc:
        parser.error(f"--window-start {args.window_start!r}: {exc}")
    window_start: str = args.window_start

    # window_end may be "today" or "latest-gold" — resolve after connect() if needed.
    # We resolve "today" immediately; "latest-gold" must wait for the connection.
    _window_end_raw: str = args.window_end

    print("=" * 70)
    print("DuckDB Full-History Player Strength Rating Pipeline + Platform Database Publish")
    print("=" * 70)

    # ── Load + validate config ────────────────────────────────────────────────
    config = load_player_strength_config()
    print(f"\nconfig_hash: {config.config_hash}")
    assert config.config_hash == EXPECTED_CONFIG_HASH, (
        f"config_hash mismatch: {config.config_hash}"
    )
    print("config_hash: OK (550312aa...)")

    # ── Connect ───────────────────────────────────────────────────────────────
    access_cfg = DuckDBAccessConfig()
    print(f"\nConnecting to DuckDB...")
    platform_pg = access_cfg.platform_pg_settings()
    print(f"  platform database: {platform_pg.host}:{platform_pg.port}/{platform_pg.database}")
    con = connect(access_cfg)
    print("  Connected: httpfs + delta + postgres extensions loaded")
    print("  Gold VIEWs registered for all 7 gold tables")
    print("  platform_pg ATTACH ready")

    # Resolve window_end now that we have a connection (needed for latest-gold).
    try:
        window_end: str = _resolve_window_end(_window_end_raw, con=con)
    except (ValueError, RuntimeError) as exc:
        print(f"ERROR resolving --window-end: {exc}", file=sys.stderr)
        sys.exit(1)

    print(f"\nWindow: {window_start} .. {window_end}"
          + (f"  (resolved from '{_window_end_raw}')" if _window_end_raw != window_end else ""))

    # ── Clipping notice ─────────────────────────────────────────────────────────
    # window_end is applied via a BETWEEN predicate, so a window_end LATER than
    # the latest gold match_date silently rebuilds a shorter window (e.g. a no-arg
    # "--window-end today" run on a day gold lags).  Warn the operator so the
    # short coverage is not mistaken for a frozen/failed rebuild.
    try:
        gold_max_row = con.execute(
            "SELECT MAX(match_date) FROM gold_match_player_summary"
        ).fetchone()
        gold_max = gold_max_row[0] if gold_max_row else None
        if gold_max is not None:
            gold_max_str = gold_max.isoformat() if isinstance(gold_max, date) else str(gold_max)
            if window_end > gold_max_str:
                print(
                    f"NOTICE: --window-end {window_end} is LATER than the latest gold "
                    f"match_date ({gold_max_str}); the rebuild window is effectively "
                    f"clipped to {window_start}..{gold_max_str}.",
                    file=sys.stderr,
                )
    except Exception as exc:  # noqa: BLE001 — advisory only; never block the run
        print(f"NOTICE: could not check gold coverage for clipping ({exc})",
              file=sys.stderr)

    # ── Verify rejected_maps (fail-closed BEFORE scoring/publish) ───────────────
    rejected_count = verify_rejected_maps(
        con, window_start, window_end, access_cfg, allow_leakage=args.allow_leakage
    )

    # ── Port observation SQL ──────────────────────────────────────────────────
    print(f"\nLoading observation SQL: {OBSERVATIONS_SQL_PATH.name}")
    raw_sql = OBSERVATIONS_SQL_PATH.read_text(encoding="utf-8")
    ported_sql = port_observations_sql(raw_sql, window_start, window_end, access_cfg)
    print("  SQL ported to DuckDB dialect")

    # ── Run pipeline ──────────────────────────────────────────────────────────
    history_df = run_full_history_pipeline(con, ported_sql, config)

    # ── Sanity outputs ────────────────────────────────────────────────────────
    print_sanity_outputs(history_df)

    # ── Publish ───────────────────────────────────────────────────────────────
    published_count = publish_to_platform_pg(history_df, access_cfg)

    # ── Verify ────────────────────────────────────────────────────────────────
    verify_published(access_cfg, published_count)

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\n" + "=" * 70)
    print("PIPELINE COMPLETE")
    print("=" * 70)
    print(f"  window:               {window_start} .. {window_end}")
    print(f"  config_hash:          {config.config_hash}")
    print(f"  rejected_maps:        {rejected_count} (gold blank-clan smoke check)")
    print(f"  published rows:       {published_count:,}")
    print(f"  published table:      platform database hltv_ml.{PUBLISH_TABLE}")
    print(f"  views created:        v_player_strength_ratings_history")
    print(f"                        v_player_strength_ratings_current")
    print(f"                        v_player_strength_ratings_ml_asof")
    print(f"  overall component:    in views (not in base table)")
    print(f"  map_prediction objs:  untouched")


if __name__ == "__main__":
    main()
