#!/usr/bin/env python3
"""T6 post-run spot check — identity-coverage regression gate.

Runnable on the VPS (or anywhere with the OVH/lake credentials in the env) after
the T6 reprocess wrappers have re-built the 9 T3/T4 marts + dims over all windows.
For every reprocessed mart it computes, via DuckDB ``delta_scan`` directly against
the gold bucket:

  * ``player_canonical_name`` / ``team_canonical_name`` non-null rates,
  * actor hltv-id non-null rates,
  * (for every id column) the dangling rate — non-NULL ids that do NOT join the
    corresponding dim (``dim_players`` for player ids, ``dim_team`` for team ids),
  * match-level ``team1_hltv_id`` / ``team2_hltv_id`` non-null rates,

and compares every rate against the T0/T2-derived thresholds (constants below,
each with its citation). Any breach prints a ``BREACH`` line and makes the
process exit non-zero (``1``); a fatal runtime problem (missing env var, query
error) exits ``2``. ``0`` means every checked rate is inside its threshold.

Credentials NEVER appear in output: the connection comes from
``cs_platform_common.lake_access`` (secrets are redacted objects, the S3 secret DDL is
only handed to DuckDB), and error messages name the env-var NAMES, never their values.

Env-var contract (docs/development.md#configuration-and-secrets): the five
``OVH_S3_*`` variables, all required, no defaults (a missing or blank one exits 2
naming the variable). The environment is read in ``main()`` only, by
``LakeSettings.from_environment`` (the lake contract) and ``gold_prefix`` (the key prefix);
nothing is read at import time.

  OVH_S3_ENDPOINT_URL, OVH_S3_ACCESS_KEY_ID, OVH_S3_SECRET_ACCESS_KEY,
  OVH_S3_BUCKET, OVH_S3_REGION

The gold tables are under ``GOLD_PREFIX`` (default ``warehouse/gold``, the same rule as the
build: ``gold_pipeline.duckdb_paths.gold_prefix``) of that bucket.
On the VPS source ``/etc/cs-platform/ovh-s3.env`` with ``set -a`` before running, or
use ``scripts/with_lake_secrets.sh``. Install the shared package first:
``python -m pip install -e common``.

Usage::

    python scripts/t6_postrun_spot_check.py

Run from anywhere; no dbt, no Airflow, no service other than the object store
is contacted. Requires the ``duckdb`` wheel with httpfs+delta support (the
agent image has it; locally ``pip install duckdb``).
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)

from cs_platform_common.lake_access import (  # noqa: E402
    LakeConnectionError,
    LakeSettings,
    LakeSettingsError,
    connect,
)

# --------------------------------------------------------------------------- #
# T0/T2 thresholds — constants, each with its citation.
#
# Source: gold/docs/reports/identity_coverage_report.md (
# measured 2026-08-13 on live OVH gold) section 6 "T5 threshold derivation" —
# theta = measured rate minus 5pp MARGIN. The T2 derivation-basis
# note (section 4.2 / 6) extends the player band to the NEW actor columns T3/T4
# added to trades/clutch/objective: "apply the RULE mechanically to the max of
# the section-4.2 band (2.12-2.30% null -> theta_nonnull = 100 - 2.30 - 5 =
# 92.7; 0.08-0.09% dangling -> theta_dangling = 0.09 + 5 = 5.09; band max gives
# the strictest bound)". These are REGRESSION floors, not targets — see
# section 6 rationale 1-4.
# --------------------------------------------------------------------------- #

# Player-hltv-id non-null floor: max measured null across the player marts is
# 2.30% (band 2.12-2.30%; gold_match_player_summary measured 2.3) ->
# theta = 100 - 2.30 - 5 = 92.7%. Applied to player_canonical_name and every
# per-actor player hltv-id column (T2 derivation basis, section 4.2).
PLAYER_NONNULL_THETA_PCT: float = 92.7

# Dangling ceiling: max measured dangling 0.09% + 5pp = 5.09% (report section 6,
# row "gold_player_round_stats player_hltv_id theta_dangling 5.09"; also the
# section-4.2 band max). Applied to every player-actor id column vs dim_players.
PLAYER_DANGLING_CEILING_PCT: float = 5.09

# Team-canonical non-null floor: the per-row PLAYER's TEAM id
# (player_team_hltv_id) is the weakest canonical link — measured null
# 9.32% (player_round_stats) / 9.5% (match_player_summary) -> team canonical
# non-null theta approx 100 - 9.4 - 5 = 85.6%. Applied to team_canonical_name
# and every per-actor team hltv-id column.
TEAM_NONNULL_THETA_PCT: float = 85.6

# Team dangling ceiling: all team id columns measured 0.0% dangling ->
# theta = 0.0 + 5 = 5.0% (report section 6 instantiation, e.g. player_team_hltv_id).
TEAM_DANGLING_CEILING_PCT: float = 5.0

# Match-level team ids: team1_hltv_id / team2_hltv_id measured 0.0% null in
# ALL 10 marts ("100% populated", report section 4.1) -> theta = 100 - 0 - 5 = 95.0%.
MATCH_LEVEL_NONNULL_THETA_PCT: float = 95.0

# Dims are the join authority: built DISTINCT from platform database authority + observed
# names (report section 2), so their key columns must be 100% non-NULL — a NULL
# id in a dim would be an unusable join key.
DIM_ID_NONNULL_THETA_PCT: float = 100.0

# --------------------------------------------------------------------------- #
# Lake location. The connection (endpoint, credentials, bucket, region) comes from
# cs_platform_common.lake_access; the key prefix of the gold tables follows the shared
# GOLD_PREFIX rule of gold_pipeline.duckdb_paths (same name, same default as the build).
# --------------------------------------------------------------------------- #
# Bounded memory footprint on a shared host (mirrors the agent client).
MEMORY_LIMIT = "1500MB"
THREADS = 4
# The delta extension ignores the httpfs timeouts (about 180 s on a dead endpoint), so the
# connection builder checks reachability first.
PREFLIGHT_TIMEOUT_SECONDS = 10.0


def _gold_prefix(environ: Mapping[str, str] | None) -> str:
    """The gold key prefix by the ``gold_pipeline.duckdb_paths`` rule (``GOLD_PREFIX``)."""
    if _PROJECT_ROOT not in sys.path:
        # Run as a script, sys.path holds scripts/, not the gold project root that holds gold_pipeline.
        sys.path.insert(0, _PROJECT_ROOT)
    from gold_pipeline.duckdb_paths import gold_prefix

    return gold_prefix(environ)


def _gold_url(settings: LakeSettings, prefix: str) -> str:
    return f"s3://{settings.bucket}/{prefix}"


def _sql_quote(value: str) -> str:
    """DuckDB standard-conforming string literal escape ('' doubling)."""
    return str(value).replace("'", "''")

# --------------------------------------------------------------------------- #
# Per-mart check specification.
#
# Each entry: (column, kind, theta_pct, dangling_ceiling_pct | None,
#              where_predicate | None)
# kind in {"player_canonical", "team_canonical", "player_id", "team_id",
#          "match_team_id"}. Canonical-name checks count blank-or-null as
# unresolved (TRIM(COALESCE(col,'')) = ''); id checks count NULL; player_id /
# team_id checks additionally measure dangling vs dim_players / dim_team.
# Column names are the schema-contract names (schema_*.yml), verified against
# the mart final selects.
#
# where_predicate: optional SQL filter applied to the check's denominator AND
# numerator (the source table is aliased s). Used ONLY where the identity
# columns are meaningful on a subpopulation, matching the T0 measurement
# definition exactly: gold_objective_events actor columns are measured over
# ATTEMPTED rows only (identity_coverage_queries.sql Q19: planting over
# plant_attempts/successful_plants > 0, defusing over
# defuse_attempts/successful_defuses > 0) because the mart also carries
# non-attempted rows whose actor ids are structurally absent. All other
# checks measure over ALL rows (as T0 did).
# --------------------------------------------------------------------------- #
# fmt: off
MART_CHECKS: dict[str, list[tuple[str, str, float, float | None, str | None]]] = {
    "gold_player_round_stats": [
        ("player_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("player_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("player_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_match_player_summary": [
        ("player_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("player_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("player_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_opening_duels": [
        ("opening_killer_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("opening_victim_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("opening_killer_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("opening_victim_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("opening_killer_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("opening_victim_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("opening_killer_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("opening_victim_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_trades": [
        ("traded_player_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("original_killer_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("trade_killer_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("traded_player_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("original_killer_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("trade_killer_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("traded_player_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("original_killer_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("trade_killer_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("traded_player_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("original_killer_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("trade_killer_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_clutch_events": [
        ("player_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("player_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("player_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_utility_impact": [
        ("player_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("player_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("player_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_weapon_usage": [
        ("player_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None, None),
        ("team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("player_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT, None),
        ("player_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_objective_events": [
        ("planting_actor_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None,
         "COALESCE(plant_attempts, 0) > 0 OR COALESCE(successful_plants, 0) > 0"),
        ("defusing_actor_canonical_name", "player_canonical", PLAYER_NONNULL_THETA_PCT, None,
         "COALESCE(defuse_attempts, 0) > 0 OR COALESCE(successful_defuses, 0) > 0"),
        ("planting_actor_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT,
         "COALESCE(plant_attempts, 0) > 0 OR COALESCE(successful_plants, 0) > 0"),
        ("defusing_actor_hltv_id", "player_id", PLAYER_NONNULL_THETA_PCT, PLAYER_DANGLING_CEILING_PCT,
         "COALESCE(defuse_attempts, 0) > 0 OR COALESCE(successful_defuses, 0) > 0"),
        ("planting_actor_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None,
         "COALESCE(plant_attempts, 0) > 0 OR COALESCE(successful_plants, 0) > 0"),
        ("defusing_actor_team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None,
         "COALESCE(defuse_attempts, 0) > 0 OR COALESCE(successful_defuses, 0) > 0"),
        ("planting_actor_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT,
         "COALESCE(plant_attempts, 0) > 0 OR COALESCE(successful_plants, 0) > 0"),
        ("defusing_actor_team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT,
         "COALESCE(defuse_attempts, 0) > 0 OR COALESCE(successful_defuses, 0) > 0"),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
    "gold_economy_round": [
        ("team_canonical_name", "team_canonical", TEAM_NONNULL_THETA_PCT, None, None),
        ("team_hltv_id", "team_id", TEAM_NONNULL_THETA_PCT, TEAM_DANGLING_CEILING_PCT, None),
        ("team1_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
        ("team2_hltv_id", "match_team_id", MATCH_LEVEL_NONNULL_THETA_PCT, None, None),
    ],
}
# fmt: on

DIM_CHECKS: dict[str, list[tuple[str, str, float]]] = {
    "dim_players": [("hltv_player_id", "dim_id", DIM_ID_NONNULL_THETA_PCT)],
    "dim_team": [("hltv_team_id", "dim_id", DIM_ID_NONNULL_THETA_PCT)],
}


@dataclass(frozen=True)
class CheckResult:
    table: str
    column: str
    kind: str
    total_rows: int
    null_rows: int
    nonnull_pct: float
    theta_pct: float
    dangling_rows: int | None
    dangling_pct: float | None
    dangling_ceiling_pct: float | None

    @property
    def breached(self) -> bool:
        if self.nonnull_pct < self.theta_pct:
            return True
        if (
            self.dangling_ceiling_pct is not None
            and self.dangling_pct is not None
            and self.dangling_pct > self.dangling_ceiling_pct
        ):
            return True
        return False


def _build_checks_sql(
    table: str,
    checks: list[tuple[str, str, float, float | None, str | None]],
    gold_url: str,
) -> str:
    """One SQL statement: materialize the mart once, then one UNION-ALL row per check.

    ``_src`` is a TEMP table so the mart's delta_scan runs exactly ONCE per
    mart (dims too), keeping the spot check single-scan per table. A check's
    optional ``where_predicate`` (5th tuple element) is applied to BOTH the
    member body AND the total-rows subquery, so nonnull_pct / dangling_pct
    are measured over the same subpopulation T0 measured (attempted-rows only
    for objective actor columns -- see the MART_CHECKS docstring).
    """
    mart_path = f"{gold_url}/{table}"
    needs_players = any(kind == "player_id" for _, kind, _, _, _ in checks)
    needs_teams = any(kind == "team_id" for _, kind, _, _, _ in checks)
    lines = [
        f"CREATE OR REPLACE TEMP TABLE _src AS SELECT * FROM delta_scan('{_sql_quote(mart_path)}');",
    ]
    if needs_players:
        lines.append(
            "CREATE OR REPLACE TEMP TABLE _dp AS SELECT DISTINCT CAST(hltv_player_id AS BIGINT) AS id "
            f"FROM delta_scan('{_sql_quote(gold_url + '/dim_players')}');"
        )
    if needs_teams:
        lines.append(
            "CREATE OR REPLACE TEMP TABLE _dt AS SELECT DISTINCT CAST(hltv_team_id AS BIGINT) AS id "
            f"FROM delta_scan('{_sql_quote(gold_url + '/dim_team')}');"
        )
    members = []
    for column, kind, theta, ceiling, where_pred in checks:
        denom = (
            f"(SELECT COUNT(*) FROM _src WHERE {where_pred})"
            if where_pred is not None else "(SELECT COUNT(*) FROM _src)"
        )
        body_where = f" WHERE {where_pred}" if where_pred is not None else ""
        if kind in ("player_canonical", "team_canonical"):
            unresolved = f"TRIM(COALESCE(CAST(s.{column} AS VARCHAR), '')) = ''"
            members.append(
                "SELECT "
                f"  '{table}' AS table_name, '{column}' AS column_name, '{kind}' AS kind,"
                f"  {denom} AS total_rows,"
                f"  COUNT_IF({unresolved}) AS unresolved_rows,"
                "  ROUND(100.0 * (1.0 - COUNT_IF("
                f"{unresolved}) / NULLIF({denom}, 0)), 2) AS nonnull_pct,"
                f"  {theta} AS theta_pct,"
                "  NULL AS dangling_rows, NULL AS dangling_pct, NULL AS dangling_ceiling_pct"
                f"  FROM _src s{body_where}"
            )
        elif kind in ("player_id", "team_id"):
            dim = "_dp" if kind == "player_id" else "_dt"
            members.append(
                "SELECT "
                f"  '{table}' AS table_name, '{column}' AS column_name, '{kind}' AS kind,"
                f"  {denom} AS total_rows,"
                f"  COUNT_IF(s.{column} IS NULL) AS unresolved_rows,"
                "  ROUND(100.0 * (1.0 - COUNT_IF("
                f"s.{column} IS NULL) / NULLIF({denom}, 0)), 2) AS nonnull_pct,"
                f"  {theta} AS theta_pct,"
                f"  COUNT_IF(s.{column} IS NOT NULL AND d.id IS NULL) AS dangling_rows,"
                "  ROUND(100.0 * COUNT_IF(s."
                f"{column} IS NOT NULL AND d.id IS NULL) / NULLIF({denom}, 0), 2)"
                "  AS dangling_pct,"
                f"  {ceiling} AS dangling_ceiling_pct"
                f"  FROM _src s LEFT JOIN {dim} d ON d.id = CAST(s.{column} AS BIGINT){body_where}"
            )
        else:  # match_team_id
            members.append(
                "SELECT "
                f"  '{table}' AS table_name, '{column}' AS column_name, '{kind}' AS kind,"
                f"  {denom} AS total_rows,"
                f"  COUNT_IF(s.{column} IS NULL) AS unresolved_rows,"
                "  ROUND(100.0 * (1.0 - COUNT_IF("
                f"s.{column} IS NULL) / NULLIF({denom}, 0)), 2) AS nonnull_pct,"
                f"  {theta} AS theta_pct,"
                "  NULL AS dangling_rows, NULL AS dangling_pct, NULL AS dangling_ceiling_pct"
                f"  FROM _src s{body_where}"
            )
    lines.append("\nUNION ALL\n".join(members) + ";")
    return "\n".join(lines)


def _build_dim_sql(
    table: str, checks: list[tuple[str, str, float]], gold_url: str
) -> str:
    members = []
    for column, kind, theta in checks:
        members.append(
            "SELECT "
            f"  '{table}' AS table_name, '{column}' AS column_name, '{kind}' AS kind,"
            "  (SELECT COUNT(*) FROM _src) AS total_rows,"
            f"  COUNT_IF(s.{column} IS NULL) AS unresolved_rows,"
            "  ROUND(100.0 * (1.0 - COUNT_IF("
            f"s.{column} IS NULL) / NULLIF((SELECT COUNT(*) FROM _src), 0)), 2) AS nonnull_pct,"
            f"  {theta} AS theta_pct,"
            "  NULL AS dangling_rows, NULL AS dangling_pct, NULL AS dangling_ceiling_pct"
            f"  FROM _src s"
        )
    return (
        f"CREATE OR REPLACE TEMP TABLE _src AS SELECT * FROM delta_scan('{_sql_quote(gold_url + '/' + table)}');\n"
        + "\nUNION ALL\n".join(members)
        + ";"
    )


def main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    duckdb_module: Any | None = None,
) -> int:
    """Run the spot check. ``environ`` and ``duckdb_module`` are injection points for tests."""
    try:
        # The lake contract is read here; the gold prefix is read after the connection is built.
        settings = LakeSettings.from_environment(environ)
    except LakeSettingsError as exc:
        # The message names the variable, never a value.
        print(f"FATAL: {exc}", file=sys.stderr)
        return 2
    try:
        conn = connect(
            settings,
            extensions=("delta",),
            threads=THREADS,
            memory_limit=MEMORY_LIMIT,
            preflight_timeout_seconds=PREFLIGHT_TIMEOUT_SECONDS,
            duckdb_module=duckdb_module,
        )
    except LakeConnectionError as exc:
        print(f"FATAL: DuckDB S3 bootstrap failed: {exc}", file=sys.stderr)
        print(
            "  Credentials come from the OVH_S3_* env vars (never hardcoded, never "
            "printed); see docs/development.md#configuration-and-secrets.",
            file=sys.stderr,
        )
        return 2
    prefix = _gold_prefix(environ)
    gold_url = _gold_url(settings, prefix)

    results: list[CheckResult] = []
    try:
        for table, checks in MART_CHECKS.items():
            rows = conn.execute(_build_checks_sql(table, checks, gold_url)).fetchall()
            for r in rows:
                results.append(
                    CheckResult(
                        table=str(r[0]), column=str(r[1]), kind=str(r[2]),
                        total_rows=int(r[3]), null_rows=int(r[4]),
                        nonnull_pct=float(r[5]), theta_pct=float(r[6]),
                        dangling_rows=int(r[7]) if r[7] is not None else None,
                        dangling_pct=float(r[8]) if r[8] is not None else None,
                        dangling_ceiling_pct=float(r[9]) if r[9] is not None else None,
                    )
                )
        for table, checks in DIM_CHECKS.items():
            rows = conn.execute(_build_dim_sql(table, checks, gold_url)).fetchall()
            for r in rows:
                results.append(
                    CheckResult(
                        table=str(r[0]), column=str(r[1]), kind=str(r[2]),
                        total_rows=int(r[3]), null_rows=int(r[4]),
                        nonnull_pct=float(r[5]), theta_pct=float(r[6]),
                        dangling_rows=None, dangling_pct=None, dangling_ceiling_pct=None,
                    )
                )
    except Exception as exc:  # noqa: BLE001
        print(
            f"FATAL: spot-check query failed: {exc}\n"
            "  No credentials are printed by this script; check the env-var NAMES "
            "(OVH_S3_*) and the table paths.",
            file=sys.stderr,
        )
        return 2
    finally:
        conn.close()

    # ---- compact per-mart table ----
    breaches: list[CheckResult] = []
    current_table: str | None = None
    for r in results:
        if r.table != current_table:
            current_table = r.table
            print(f"\n{r.table}")
            print(
                f"  {'column':<42} {'kind':<16} {'nonnull%':>9} {'theta%':>7} "
                f"{'dangling%':>10} {'ceiling%':>9}  status"
            )
        status = "OK" if not r.breached else "BREACH"
        if r.breached:
            breaches.append(r)
        dang = "n/a" if r.dangling_pct is None else f"{r.dangling_pct:.2f}"
        ceil = "n/a" if r.dangling_ceiling_pct is None else f"{r.dangling_ceiling_pct:.2f}"
        print(
            f"  {r.column:<42} {r.kind:<16} {r.nonnull_pct:>9.2f} {r.theta_pct:>7.2f} "
            f"{dang:>10} {ceil:>9}  {status}"
        )

    print()
    if breaches:
        print(f"SPOT-CHECK FAILED: {len(breaches)} breach(es):")
        for r in breaches:
            detail = f"nonnull {r.nonnull_pct:.2f}% < theta {r.theta_pct:.2f}%"
            if (
                r.dangling_ceiling_pct is not None
                and r.dangling_pct is not None
                and r.dangling_pct > r.dangling_ceiling_pct
            ):
                detail += (
                    f"; dangling {r.dangling_pct:.2f}% > ceiling "
                    f"{r.dangling_ceiling_pct:.2f}%"
                )
            print(f"  - {r.table}.{r.column}: {detail}")
        print("  STOP: do NOT proceed; investigate before re-running the reprocess.")
        return 1

    print(
        f"SPOT-CHECK PASSED: {len(results)} checks, all within the T0/T2 thresholds. "
        f"bucket={settings.bucket} prefix={prefix} endpoint={settings.endpoint_host}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
