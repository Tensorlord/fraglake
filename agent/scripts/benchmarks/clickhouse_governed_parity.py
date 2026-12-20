#!/usr/bin/env python3
"""Run or block ClickHouse governed W01-W08 parity evidence.

The runner evaluates ClickHouse native-ingest and Delta-access as separate
profiles. It executes W01-W08 only when an approved source mapping and a live
ClickHouse client are available; otherwise it writes exact blockers that keep
Trino as the deployment baseline.
"""
# ruff: noqa: E402,I001

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = PROJECT_ROOT / "src"
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))
# Extracted distributions: contracts, registry, and
# compiler all left src/ for packages/*, so a standalone run needs every
# first-party src root on sys.path (L4 imports L2/L3 at module import time).
for _pkg_src in (
    PROJECT_ROOT / "packages" / "cs2-metric-contracts" / "src",
    PROJECT_ROOT / "packages" / "cs2-semantic-registry" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-compiler" / "src",
):
    if str(_pkg_src) not in sys.path:
        sys.path.insert(0, str(_pkg_src))

from scripts.benchmarks.query_engine_benchmark_manifest import (
    Probe,
    approved_materialized_gold_fallback_probe,
    build_compiled_workload_manifest,
    gold_delta_root_probe,
    http_probe,
    package_probe,
    scan_data_root,
    sha256_text,
    write_json,
)


CLICKHOUSE_PROFILES = ("clickhouse_native_ingest", "clickhouse_delta_access")

TRINO_BASELINE_FROM_PILOT: dict[str, dict[str, Any]] = {
    "W01": {
        "row_count": 25,
        "status": "pass",
        "query_id": "20260523_113709_00003_hf8uh",
        "elapsed_ms": 10640,
    },
    "W02": {
        "row_count": 100,
        "status": "pass",
        "query_id": "20260523_113720_00004_hf8uh",
        "elapsed_ms": 7140,
    },
    "W03": {
        "row_count": 25,
        "status": "pass",
        "query_id": "20260523_113727_00005_hf8uh",
        "elapsed_ms": 7810,
    },
    "W04": {
        "row_count": 100,
        "status": "pass",
        "query_id": "20260523_113735_00006_hf8uh",
        "elapsed_ms": 1190,
    },
    "W05": {
        "row_count": 100,
        "status": "pass",
        "query_id": "20260523_113736_00007_hf8uh",
        "elapsed_ms": 600,
    },
    "W06": {
        "row_count": 100,
        "status": "pass",
        "query_id": "20260523_113737_00008_hf8uh",
        "elapsed_ms": 5920,
    },
    "W07": {
        "row_count": 0,
        "status": "pass",
        "query_id": "20260523_113743_00009_hf8uh",
        "elapsed_ms": 1420,
    },
    "W08": {
        "row_count": 7,
        "status": "pass",
        "query_id": "20260523_113744_00010_hf8uh",
        "elapsed_ms": 4800,
    },
}

REQUIRED_SURFACES_BY_WORKLOAD: dict[str, tuple[str, ...]] = {
    "W01": ("main.evidence_views.v_player_opening_metrics",),
    "W02": ("main.evidence_views.v_player_utility_metrics",),
    "W03": ("main.evidence_views.v_player_trading_metrics",),
    "W04": ("main.evidence_views.v_team_round_combat",),
    "W05": (
        "main.gold_powerbi.v_objective_events",
        "main.gold_powerbi.v_team_round_stats",
    ),
    "W06": ("main.evidence_views.v_player_sniping_metrics",),
    "W07": ("main.evidence_views.v_team_round_combat",),
    "W08": ("main.gold_powerbi.v_semantic_contract_validation_summary",),
}

REQUIRED_COLUMNS_BY_WORKLOAD: dict[str, dict[str, tuple[str, ...]]] = {
    "W01": {
        "main.evidence_views.v_player_opening_metrics": (
            "match_date",
            "player_name",
            "team_name",
            "opening_kills",
            "opening_attempts",
            "player_rounds",
        ),
    },
    "W02": {
        "main.evidence_views.v_player_utility_metrics": (
            "match_date",
            "player_name",
            "team_name",
            "map_name",
            "enemy_flashes",
            "flash_assists",
            "player_rounds",
        ),
    },
    "W03": {
        "main.evidence_views.v_player_trading_metrics": (
            "match_date",
            "player_name",
            "team_name",
            "trade_kills",
            "traded_teammate_events",
        ),
    },
    "W04": {
        "main.evidence_views.v_team_round_combat": (
            "match_date",
            "team_name",
            "map_name",
            "buy_type",
            "round_won",
        ),
    },
    "W05": {
        "main.gold_powerbi.v_objective_events": (
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "bomb_site",
            "plant_attempts",
            "successful_plants",
            "defuse_attempts",
            "successful_defuses",
        ),
        "main.gold_powerbi.v_team_round_stats": (
            "match_id",
            "map_partition",
            "round_num",
            "team_side",
            "team_name",
        ),
    },
    "W06": {
        "main.evidence_views.v_player_sniping_metrics": (
            "match_date",
            "event_name",
            "map_name",
            "team_name",
            "player_name",
            "player_side",
            "player_rounds",
            "awp_opening_kills",
            "ssg08_opening_kills",
        ),
    },
    "W07": {
        "main.evidence_views.v_team_round_combat": (
            "match_date",
            "team_name",
            "map_name",
            "team_side",
            "round_won",
        ),
    },
    "W08": {
        "main.gold_powerbi.v_semantic_contract_validation_summary": (),
    },
}

CLICKHOUSE_NATIVE_DATABASE_BY_SCHEMA = {
    "evidence_views": "bench_evidence_views",
    "gold_powerbi": "bench_gold_powerbi",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run ClickHouse W01-W08 governed parity or write exact blockers.",
    )
    parser.add_argument(
        "--output-dir",
        default="artifacts/benchmarks/clickhouse_w01_w08_parity",
        help="Directory for ClickHouse parity artifacts.",
    )
    parser.add_argument("--data-root", help="True gold Delta or materialized fallback root.")
    parser.add_argument(
        "--materialized-gold-manifest",
        help=(
            "Approved materialized fallback manifest for native-ingest source input. "
            "This never satisfies the ClickHouse Delta-access profile."
        ),
    )
    parser.add_argument(
        "--delta-compatibility-evidence",
        help="Optional JSON evidence approving ClickHouse Delta compatibility.",
    )
    parser.add_argument(
        "--trino-baseline-summary",
        default="artifacts/benchmarks/trino_w01_w08_pilot/summary.json",
        help="Optional Trino baseline summary artifact from the Trino pilot run.",
    )
    parser.add_argument(
        "--report-output",
        default="docs/reports/clickhouse_governed_parity.md",
        help="Curated Markdown report path.",
    )
    parser.add_argument(
        "--clickhouse-url",
        default=os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123/ping"),
        help="HTTP health URL used before any ClickHouse execution attempt.",
    )
    parser.add_argument("--clickhouse-host", default=os.getenv("CLICKHOUSE_HOST", "127.0.0.1"))
    parser.add_argument(
        "--clickhouse-port",
        type=int,
        default=int(os.getenv("CLICKHOUSE_PORT", "8123")),
    )
    parser.add_argument("--clickhouse-user", default=os.getenv("CLICKHOUSE_USER", "default"))
    parser.add_argument("--clickhouse-password", default=os.getenv("CLICKHOUSE_PASSWORD", ""))
    parser.add_argument("--clickhouse-database", default=os.getenv("CLICKHOUSE_DB", "default"))
    parser.add_argument(
        "--fail-on-blockers",
        action="store_true",
        help="Exit 2 when ClickHouse W01-W08 parity cannot be accepted.",
    )
    return parser.parse_args()


def load_trino_baseline(path: Path) -> dict[str, dict[str, Any]]:
    baseline = {
        workload_id: {
            **record,
            "result_hash": None,
            "source": "docs/reports/query_engine_evaluation.md",
            "artifact_available": False,
        }
        for workload_id, record in TRINO_BASELINE_FROM_PILOT.items()
    }
    if not path.exists():
        return baseline

    try:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
    except json.JSONDecodeError:
        return baseline

    for workload in _iter_baseline_workload_records(payload):
        workload_id = str(workload.get("id") or workload.get("workload_id") or "")
        if workload_id not in baseline:
            continue
        baseline[workload_id].update(
            {
                "row_count": _first_present(workload, ("row_count", "rows", "result_rows")),
                "result_hash": _first_present(
                    workload,
                    ("result_hash", "hash", "result_sha256"),
                ),
                "sql_hash": _first_present(workload, ("sql_hash", "query_hash")),
                "query_id": _first_present(workload, ("query_id", "trino_query_id")),
                "status": workload.get("status", baseline[workload_id]["status"]),
                "source": str(path),
                "artifact_available": True,
            }
        )
    return baseline


def _iter_baseline_workload_records(payload: object) -> list[Mapping[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, Mapping)]
    if not isinstance(payload, Mapping):
        return []
    for key in ("workloads", "results", "workload_results", "items"):
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, Mapping)]
        if isinstance(value, Mapping):
            return [
                {"id": workload_id, **record}
                for workload_id, record in value.items()
                if isinstance(record, Mapping)
            ]
    return []


def _first_present(record: Mapping[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in record:
            return record[key]
    return None


def load_mapping_manifest(manifest_path: Path | None) -> dict[str, Any]:
    if manifest_path is None or not manifest_path.exists():
        return {}
    payload = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    approval = payload.get("approval", {})
    surface = payload.get("surface", {})
    semantics = payload.get("semantics", {})
    workload_ids = (
        set(semantics.get("workload_ids", []))
        if isinstance(semantics, Mapping)
        else set()
    )
    expected_workload_ids = set(REQUIRED_SURFACES_BY_WORKLOAD)
    if not isinstance(approval, Mapping) or approval.get("status") != "approved":
        return {}
    if not isinstance(surface, Mapping) or surface.get("kind") != "materialized_gold_fallback":
        return {}
    if not isinstance(semantics, Mapping):
        return {}
    if semantics.get("governed_metric_semantics_changed") is not False:
        return {}
    if not expected_workload_ids.issubset(workload_ids):
        return {}
    mappings = semantics.get("source_surface_mappings", {})
    return dict(mappings) if isinstance(mappings, Mapping) else {}


def delta_compatibility_probe(evidence_path: Path | None) -> Probe:
    if evidence_path is None:
        return Probe(
            "clickhouse_delta_compatibility",
            "not_run",
            "No --delta-compatibility-evidence JSON was supplied.",
            {},
        )
    if not evidence_path.exists():
        return Probe(
            "clickhouse_delta_compatibility",
            "missing",
            f"ClickHouse Delta compatibility evidence does not exist: {evidence_path}",
            {"path": str(evidence_path)},
        )
    try:
        payload = json.loads(evidence_path.read_text(encoding="utf-8-sig"))
    except json.JSONDecodeError as exc:
        return Probe(
            "clickhouse_delta_compatibility",
            "error",
            f"ClickHouse Delta compatibility evidence is not valid JSON: {exc}",
            {"path": str(evidence_path)},
        )

    approval = payload.get("approval", {}) if isinstance(payload, Mapping) else {}
    semantics = payload.get("semantics", {}) if isinstance(payload, Mapping) else {}
    blockers: list[str] = []
    if not isinstance(approval, Mapping) or approval.get("status") != "approved":
        blockers.append("approval.status must be 'approved'")
    if not isinstance(semantics, Mapping):
        blockers.append("semantics must be an object")
    elif semantics.get("clickhouse_delta_compatible") is not True:
        blockers.append("semantics.clickhouse_delta_compatible must be true")
    if blockers:
        return Probe(
            "clickhouse_delta_compatibility",
            "missing",
            "ClickHouse Delta compatibility evidence is present but not accepted.",
            {"path": str(evidence_path), "blockers": blockers, "payload": payload},
        )
    return Probe(
        "clickhouse_delta_compatibility",
        "available",
        "ClickHouse Delta compatibility evidence is approved.",
        {"path": str(evidence_path), "payload": payload},
    )


def parameter_binding_probe(
    *,
    package_status: str,
    http_status: str,
    host: str,
    port: int,
    username: str,
    password: str,
    database: str,
) -> Probe:
    if package_status != "available" or http_status != "available":
        return Probe(
            "clickhouse_parameter_binding",
            "not_run",
            (
                "ClickHouse runtime parameter probe was not run because the "
                "clickhouse-connect package or HTTP endpoint is unavailable. "
                "Compiled SQL uses :p001-style bind names and ClickHouseQueryClient "
                "passes parameters as a dict to clickhouse-connect."
            ),
            {
                "sample_sql": "SELECT :p001 AS bound_value",
                "sample_parameters": {"p001": 1},
                "clickhouse_connect_parameters_shape": "dict[str, JsonValue]",
            },
        )
    try:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=username,
            password=password or None,
            database=database,
        )
        result = client.query("SELECT :p001 AS bound_value", parameters={"p001": 1})
        rows = list(getattr(result, "result_rows", ()))
    except Exception as exc:  # pragma: no cover - runtime diagnostic path
        return Probe(
            "clickhouse_parameter_binding",
            "error",
            "clickhouse-connect did not execute the :p001-style binding probe.",
            {
                "sample_sql": "SELECT :p001 AS bound_value",
                "sample_parameters": {"p001": 1},
                "error_class": exc.__class__.__name__,
                "error_hash": sha256_text(str(exc)),
                "detail": str(exc)[:500],
            },
        )
    return Probe(
        "clickhouse_parameter_binding",
        "available",
        "clickhouse-connect executed a :p001-style parameter binding probe.",
        {
            "sample_sql": "SELECT :p001 AS bound_value",
            "sample_parameters": {"p001": 1},
            "rows": rows,
        },
    )


def build_source_surface_checks(
    *,
    profile: str,
    data_root: Path | None,
    materialized_manifest: Path | None,
    delta_probe: Probe,
    fallback_probe: Probe,
    delta_compatibility: Probe,
) -> list[dict[str, Any]]:
    mappings = load_mapping_manifest(materialized_manifest)
    checks: list[dict[str, Any]] = []
    for workload_id, surfaces in REQUIRED_SURFACES_BY_WORKLOAD.items():
        for surface in surfaces:
            mapping = _surface_mapping(
                surface,
                data_root,
                mappings if profile == "clickhouse_native_ingest" else {},
            )
            required_columns = REQUIRED_COLUMNS_BY_WORKLOAD[workload_id][surface]
            blockers = _mapping_blockers(
                profile=profile,
                mapping=mapping,
                required_columns=required_columns,
                delta_probe=delta_probe,
                fallback_probe=fallback_probe,
                delta_compatibility=delta_compatibility,
            )
            checks.append(
                {
                    "profile": profile,
                    "workload_id": workload_id,
                    "surface": surface,
                    "required_columns": list(required_columns),
                    "source_database_table_mapping": _clickhouse_surface_mapping(
                        profile,
                        surface,
                        mapping,
                    ),
                    "mapping": mapping,
                    "status": "available" if not blockers else "blocked",
                    "blockers": blockers,
                }
            )
    return checks


def _surface_mapping(
    surface: str,
    data_root: Path | None,
    mappings: Mapping[str, Any],
) -> dict[str, Any]:
    explicit = mappings.get(surface)
    if isinstance(explicit, str):
        explicit = {"path": explicit}
    if isinstance(explicit, Mapping):
        path_value = explicit.get("path")
        path = _resolve_mapping_path(data_root, path_value)
        return {
            "mode": "manifest",
            "path": str(path) if path is not None else None,
            "format": explicit.get("format", "parquet"),
            "columns": list(explicit.get("columns", []))
            if isinstance(explicit.get("columns"), list)
            else [],
            "declared_row_count": explicit.get("row_count"),
        }

    discovered = _discover_surface_path(data_root, surface)
    discovered_is_delta = discovered is not None and (discovered / "_delta_log").exists()
    if discovered is not None and not discovered_is_delta:
        return {
            "mode": "unapproved_discovered_parquet",
            "path": str(discovered),
            "format": "parquet",
            "columns": [],
            "declared_row_count": None,
        }
    return {
        "mode": "discovered_delta" if discovered is not None else "missing",
        "path": str(discovered) if discovered is not None else None,
        "format": "delta" if discovered_is_delta else "parquet",
        "columns": [],
        "declared_row_count": None,
    }


def _resolve_mapping_path(data_root: Path | None, path_value: object) -> Path | None:
    if not isinstance(path_value, str) or not path_value:
        return None
    path = Path(path_value)
    if path.is_absolute():
        return path
    if data_root is None:
        return path
    return (data_root / path).resolve()


def _discover_surface_path(data_root: Path | None, surface: str) -> Path | None:
    if data_root is None or not data_root.exists():
        return None
    parts = surface.split(".")
    candidates = [
        data_root.joinpath(*parts),
        data_root.joinpath(*parts[1:]),
        data_root / parts[-1],
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate.resolve()
    return None


def _mapping_blockers(
    *,
    profile: str,
    mapping: Mapping[str, Any],
    required_columns: Sequence[str],
    delta_probe: Probe,
    fallback_probe: Probe,
    delta_compatibility: Probe,
) -> list[str]:
    blockers: list[str] = []
    mode = mapping.get("mode")
    if profile == "clickhouse_delta_access":
        if delta_probe.status != "available":
            blockers.append("Delta-access requires a true Delta root with _delta_log")
        if delta_compatibility.status != "available":
            blockers.append(
                "Delta-access requires approved ClickHouse Delta compatibility evidence"
            )
        if mode == "manifest":
            blockers.append("materialized fallback mappings cannot satisfy Delta-access")
    elif mode == "unapproved_discovered_parquet":
        return [
            (
                "missing approved Delta root/materialized fallback mapping; "
                "matching parquet directories do not approve a governed source surface"
            )
        ]
    elif mode != "discovered_delta" and fallback_probe.status != "available":
        blockers.append("native-ingest requires an approved source mapping or true Delta root")

    path_value = mapping.get("path")
    if not isinstance(path_value, str) or not path_value:
        blockers.append("missing source path for governed surface")
    else:
        path = Path(path_value)
        if not path.exists():
            blockers.append(f"mapped source path does not exist: {path}")
        elif not _path_has_supported_files(path, str(mapping.get("format", "parquet"))):
            blockers.append(f"mapped source path has no supported data files: {path}")

    declared_columns = {
        str(column).lower()
        for column in mapping.get("columns", [])
        if isinstance(column, str)
    }
    if required_columns and declared_columns:
        missing_columns = [
            column for column in required_columns if column.lower() not in declared_columns
        ]
        if missing_columns:
            blockers.append("missing required columns: " + ", ".join(missing_columns))
    elif required_columns and mode == "manifest":
        blockers.append("manifest mapping does not declare required surface columns")
    return blockers


def _path_has_supported_files(path: Path, source_format: str) -> bool:
    if source_format == "delta":
        return (path / "_delta_log").exists()
    if path.is_file():
        return path.suffix.lower() == ".parquet"
    return any(path.rglob("*.parquet"))


def _clickhouse_surface_mapping(
    profile: str,
    surface: str,
    source_mapping: Mapping[str, Any],
) -> dict[str, Any]:
    parts = surface.split(".")
    if len(parts) != 3:
        return {"source_surface": surface, "status": "invalid_surface_name"}
    catalog, schema, table = parts
    if profile == "clickhouse_native_ingest":
        database = CLICKHOUSE_NATIVE_DATABASE_BY_SCHEMA.get(schema, f"bench_{schema}")
        return {
            "source_surface": surface,
            "source_catalog": catalog,
            "source_schema": schema,
            "source_table": table,
            "clickhouse_database": database,
            "clickhouse_table": table,
            "access_mode": "native_table_after_approved_ingest",
            "source_path": source_mapping.get("path"),
        }
    return {
        "source_surface": surface,
        "source_catalog": catalog,
        "source_schema": schema,
        "source_table": table,
        "clickhouse_expression": (
            "deltaLake(<approved_delta_root_for_surface>) after compatibility proof"
        ),
        "access_mode": "delta_table_function_or_engine",
        "source_path": source_mapping.get("path"),
    }


def build_dialect_gap_checks(
    compiled_manifest: Sequence[Mapping[str, Any]],
    parameter_probe: Probe,
) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    for workload in compiled_manifest:
        workload_id = str(workload["id"])
        rendering = workload["dialect_renderings"]["clickhouse"]
        sql = str(rendering["internal_sql"])
        normalized = sql.lower()
        notes = list(rendering.get("dialect_gap_notes", []))
        bind_parameters = dict(rendering.get("bind_parameters", {}))
        if bind_parameters:
            notes.append(
                ":p001-style parameter binding must be accepted by clickhouse-connect "
                "before runtime parity can pass."
            )
        if "cross join unnest" in normalized and not any("UNNEST" in note for note in notes):
            notes.append("UNNEST semantics require ClickHouse arrayJoin validation.")
        if "cast(null as varchar)" in normalized and not any("varchar" in note for note in notes):
            notes.append("varchar/null casts require ClickHouse Nullable(String) validation.")
        if workload_id == "W05":
            notes.append(
                "Objective-union semantics must preserve plant/defuse attribution before "
                "ClickHouse can be accepted."
            )
        if workload_id == "W08":
            notes.append(
                "W08 semantic contract must pass before any ClickHouse profile can be "
                "recommended as a deployment target."
            )
        checks.append(
            {
                "workload_id": workload_id,
                "metric_ids": workload.get("metric_ids", []),
                "source_views": workload.get("source_views", []),
                "clickhouse_sql_hash": rendering["sql_hash"],
                "bind_parameter_names": sorted(bind_parameters),
                "parameter_binding_probe": asdict(parameter_probe),
                "status": (
                    "resolved"
                    if parameter_probe.status == "available" and not notes
                    else "blocked"
                ),
                "notes": notes,
            }
        )
    return checks


def rewrite_clickhouse_catalog_references(
    sql: str,
    *,
    profile: str,
) -> tuple[str, list[dict[str, str]]]:
    rewritten = sql
    notes: list[dict[str, str]] = []
    if profile != "clickhouse_native_ingest":
        return rewritten, notes
    for source in sorted(_all_required_surfaces(), key=len, reverse=True):
        parts = source.split(".")
        if len(parts) != 3:
            continue
        catalog, schema, table = parts
        database = CLICKHOUSE_NATIVE_DATABASE_BY_SCHEMA.get(schema, f"bench_{schema}")
        source_name = (
            f'"{_escape_identifier(catalog)}"."{_escape_identifier(schema)}".'
            f'"{_escape_identifier(table)}"'
        )
        target_name = f'"{_escape_identifier(database)}"."{_escape_identifier(table)}"'
        if source_name not in rewritten:
            continue
        rewritten = rewritten.replace(source_name, target_name)
        notes.append(
            {
                "surface": source,
                "from": source_name,
                "to": target_name,
                "reason": (
                    "ClickHouse native-ingest tables are mapped by schema to benchmark "
                    "databases after source-surface approval; metric SQL semantics are "
                    "unchanged."
                ),
            }
        )
    return rewritten, notes


def _all_required_surfaces() -> set[str]:
    return {
        surface
        for surfaces in REQUIRED_SURFACES_BY_WORKLOAD.values()
        for surface in surfaces
    }


def _escape_identifier(identifier: str) -> str:
    return identifier.replace('"', '""')


def run_clickhouse_workloads(
    *,
    profile: str,
    compiled_manifest: Sequence[Mapping[str, Any]],
    host: str,
    port: int,
    username: str,
    password: str,
    database: str,
    output_dir: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    import clickhouse_connect

    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=username,
        password=password or None,
        database=database,
    )
    results: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    engine_version = None
    try:
        server_version = client.server_version
        engine_version = str(server_version) if server_version is not None else None
    except Exception:  # pragma: no cover - best-effort metadata only
        engine_version = None

    for workload in compiled_manifest:
        workload_id = str(workload["id"])
        rendering = workload["dialect_renderings"]["clickhouse"]
        sql, rewrite_notes = rewrite_clickhouse_catalog_references(
            str(rendering["internal_sql"]),
            profile=profile,
        )
        parameters = dict(rendering["bind_parameters"])
        query_started = time.perf_counter()
        try:
            result = client.query(sql, parameters=parameters)
            columns = [str(column) for column in getattr(result, "column_names", ())]
            rows = [
                {
                    column: _json_safe_value(value)
                    for column, value in zip(columns, row, strict=False)
                }
                for row in getattr(result, "result_rows", ())
            ]
            results.append(
                {
                    "profile": profile,
                    "workload_id": workload_id,
                    "status": "pass",
                    "row_count": len(rows),
                    "result_hash": _hash_rows(rows),
                    "elapsed_ms": round((time.perf_counter() - query_started) * 1000, 2),
                    "sql_hash": rendering["sql_hash"],
                    "sql_rewrite_notes": rewrite_notes,
                    "engine": "clickhouse",
                    "engine_version": engine_version,
                    "query_id": getattr(result, "query_id", None),
                    "semantic_contract_rows_pass": _semantic_contract_rows_pass(rows)
                    if workload_id == "W08"
                    else None,
                }
            )
        except Exception as exc:  # pragma: no cover - runtime diagnostic path
            failures.append(
                {
                    "profile": profile,
                    "workload_id": workload_id,
                    "status": "error",
                    "elapsed_ms": round((time.perf_counter() - query_started) * 1000, 2),
                    "sql_hash": rendering["sql_hash"],
                    "sql_rewrite_notes": rewrite_notes,
                    "error_class": exc.__class__.__name__,
                    "error_hash": sha256_text(str(exc)),
                    "detail": str(exc)[:500],
                }
            )
    _write_jsonl(output_dir / f"{profile}_workload_results.jsonl", results)
    _write_jsonl(output_dir / f"failures_{profile}.jsonl", failures)
    return results, failures, "ClickHouse W01-W08 execution attempted."


def _semantic_contract_rows_pass(rows: Sequence[Mapping[str, object]]) -> bool:
    if not rows:
        return False
    candidate_fields = (
        "status",
        "result",
        "validation_status",
        "check_status",
        "passed",
        "is_pass",
    )
    for row in rows:
        matched_field = False
        for field in candidate_fields:
            if field not in row:
                continue
            matched_field = True
            value = row[field]
            if isinstance(value, bool):
                if not value:
                    return False
            elif str(value).lower() not in {"pass", "passed", "true", "1", "ok"}:
                return False
        if not matched_field:
            return False
    return True


def _json_safe_value(value: object) -> object:
    if value is None or isinstance(value, str | int | float | bool):
        return value
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return str(isoformat())
    return str(value)


def _hash_rows(rows: Sequence[Mapping[str, object]]) -> str:
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"))
    return sha256_text(canonical)


def compare_with_baseline(
    *,
    profile: str,
    compiled_manifest: Sequence[Mapping[str, Any]],
    clickhouse_results: Sequence[Mapping[str, Any]],
    clickhouse_failures: Sequence[Mapping[str, Any]],
    baseline: Mapping[str, Mapping[str, Any]],
    source_checks: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    results_by_id = {str(result["workload_id"]): result for result in clickhouse_results}
    failures_by_id = {str(failure["workload_id"]): failure for failure in clickhouse_failures}
    blockers_by_workload: dict[str, list[str]] = {}
    for check in source_checks:
        workload_id = str(check["workload_id"])
        if check["status"] == "available":
            continue
        for blocker in check["blockers"]:
            blockers_by_workload.setdefault(workload_id, []).append(
                f"{check['surface']}: {blocker}"
            )

    comparisons: list[dict[str, Any]] = []
    for workload in compiled_manifest:
        workload_id = str(workload["id"])
        clickhouse_result = results_by_id.get(workload_id)
        failure = failures_by_id.get(workload_id)
        baseline_record = dict(baseline.get(workload_id, {}))
        blockers = blockers_by_workload.get(workload_id, [])
        comparison_status = "blocked"
        if clickhouse_result is not None:
            comparison_status = _parity_status(clickhouse_result, baseline_record)
        elif failure is not None:
            comparison_status = "failed"
        comparisons.append(
            {
                "profile": profile,
                "workload_id": workload_id,
                "coverage": workload.get("family"),
                "metric_ids": workload.get("metric_ids", []),
                "source_views": workload.get("source_views", []),
                "clickhouse_sql_hash": workload["dialect_renderings"]["clickhouse"]["sql_hash"],
                "clickhouse_result": clickhouse_result,
                "clickhouse_failure": failure,
                "trino_baseline": baseline_record,
                "source_surface_blockers": blockers,
                "parity_status": comparison_status,
            }
        )
    return comparisons


def _parity_status(
    clickhouse_result: Mapping[str, Any],
    baseline_record: Mapping[str, Any],
) -> str:
    if clickhouse_result.get("row_count") != baseline_record.get("row_count"):
        return "row_count_mismatch"
    baseline_hash = baseline_record.get("result_hash")
    if baseline_hash is None:
        return "row_count_match_hash_unavailable"
    if clickhouse_result.get("result_hash") != baseline_hash:
        return "result_hash_mismatch"
    return "pass"


def semantic_contract_status(comparisons: Sequence[Mapping[str, Any]]) -> str:
    w08 = next(
        (comparison for comparison in comparisons if comparison["workload_id"] == "W08"),
        None,
    )
    if w08 is None:
        return "not_run"
    result = w08.get("clickhouse_result")
    if isinstance(result, Mapping) and result.get("semantic_contract_rows_pass") is False:
        return "fail"
    if result is not None and w08["parity_status"] in {"pass", "row_count_match_hash_unavailable"}:
        return "pass"
    if w08.get("clickhouse_failure") is not None:
        return "fail"
    return "not_run"


def profile_accepted(comparisons: Sequence[Mapping[str, Any]], semantic_status: str) -> bool:
    return bool(comparisons) and semantic_status == "pass" and all(
        comparison["parity_status"] == "pass" for comparison in comparisons
    )


def render_report(summary: Mapping[str, Any]) -> str:
    lines = [
        "# ClickHouse W01-W08 Governed Parity Evidence",
        "",
        f"Task: `{summary['task_id']}`",
        "",
        f"Status: {summary['status']}.",
        "",
        "ClickHouse remains a deployment optimization candidate only. Native-ingest and "
        "Delta-access were evaluated separately; neither profile may be accepted from a "
        "W01-only pilot or from changed governed metric semantics.",
        "",
        "## Profile Verdicts",
        "",
        "| Profile | Status | Accepted | W08 semantic contract | Execution note |",
        "| --- | --- | --- | --- | --- |",
    ]
    profiles = summary["profiles"]
    for profile_name in CLICKHOUSE_PROFILES:
        profile = profiles[profile_name]
        lines.append(
            "| {name} | {status} | {accepted} | {semantic} | {note} |".format(
                name=profile_name,
                status=profile["status"],
                accepted=str(profile["accepted"]).lower(),
                semantic=profile["semantic_contract_status"],
                note=profile["execution_note"],
            )
        )

    lines.extend(
        [
            "",
            "## Source Database/Table Mapping",
            "",
            "| Profile | Workload | Source surface | ClickHouse mapping | Status | Blockers |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
    )
    for profile_name in CLICKHOUSE_PROFILES:
        for check in profiles[profile_name]["source_surface_checks"]:
            mapping = check["source_database_table_mapping"]
            if profile_name == "clickhouse_native_ingest":
                target = (
                    f"{mapping.get('clickhouse_database')}.{mapping.get('clickhouse_table')}"
                )
            else:
                target = str(mapping.get("clickhouse_expression"))
            lines.append(
                (
                    "| {profile} | {workload} | `{surface}` | `{target}` | "
                    "{status} | {blockers} |"
                ).format(
                    profile=profile_name,
                    workload=check["workload_id"],
                    surface=check["surface"],
                    target=target,
                    status=check["status"],
                    blockers="; ".join(check.get("blockers") or []),
                )
            )

    lines.extend(
        [
            "",
            "## Workload Comparison",
            "",
            (
                "| Profile | Workload | ClickHouse status | ClickHouse rows | Trino rows "
                "| Parity | Blocker |"
            ),
            "| --- | --- | --- | ---: | ---: | --- | --- |",
        ]
    )
    for profile_name in CLICKHOUSE_PROFILES:
        for comparison in profiles[profile_name]["workload_comparisons"]:
            clickhouse_result = comparison.get("clickhouse_result") or {}
            clickhouse_failure = comparison.get("clickhouse_failure") or {}
            clickhouse_status = (
                clickhouse_result.get("status") or clickhouse_failure.get("status") or "not_run"
            )
            clickhouse_rows = clickhouse_result.get("row_count", "")
            trino_rows = comparison["trino_baseline"].get("row_count", "")
            blockers = "; ".join(comparison.get("source_surface_blockers") or [])
            lines.append(
                "| {profile} | {workload} | {status} | {rows} | {trino_rows} | "
                "{parity} | {blockers} |".format(
                    profile=profile_name,
                    workload=comparison["workload_id"],
                    status=clickhouse_status,
                    rows=clickhouse_rows,
                    trino_rows=trino_rows,
                    parity=comparison["parity_status"],
                    blockers=blockers,
                )
            )

    lines.extend(
        [
            "",
            "## SQL Dialect and Parameter Notes",
            "",
            "| Workload | Bind names | Status | Notes |",
            "| --- | --- | --- | --- |",
        ]
    )
    for gap in summary["dialect_gap_checks"]:
        lines.append(
            "| {workload} | `{binds}` | {status} | {notes} |".format(
                workload=gap["workload_id"],
                binds=", ".join(gap["bind_parameter_names"]),
                status=gap["status"],
                notes="; ".join(gap["notes"]),
            )
        )

    parameter_probe = summary["parameter_binding_probe"]
    lines.extend(
        [
            "",
            "## Parameter Binding Evidence",
            "",
            f"- Probe status: {parameter_probe['status']} - {parameter_probe['detail']}",
            "- `ClickHouseQueryClient` passes a parameter dictionary to "
            "`clickhouse-connect`; this helper records whether the compiled "
            "`:p001` placeholder style has runtime proof.",
            "",
            "## Operator Commands",
            "",
            "```powershell",
            *summary["operator_commands"],
            "```",
            "",
            "## Artifact Notes",
            "",
            f"- Trino baseline artifact available: {summary['trino_baseline_artifact_available']}",
            "- Trino remains the deployment baseline unless a ClickHouse profile executes "
            "W01-W08, matches Trino row counts and result hashes, and W08 passes.",
        ]
    )
    return "\n".join(lines) + "\n"


def _write_jsonl(path: Path, records: Sequence[Mapping[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = "\n".join(json.dumps(record, sort_keys=True) for record in records)
    path.write_text(payload + ("\n" if payload else ""), encoding="utf-8")


def main() -> int:
    args = parse_args()
    output_dir = Path(args.output_dir)
    data_root = Path(args.data_root).resolve() if args.data_root else None
    fallback_manifest = (
        Path(args.materialized_gold_manifest).resolve()
        if args.materialized_gold_manifest
        else None
    )
    delta_evidence = (
        Path(args.delta_compatibility_evidence).resolve()
        if args.delta_compatibility_evidence
        else None
    )
    baseline_path = Path(args.trino_baseline_summary)

    data_root_probe = scan_data_root(data_root)
    delta_root_probe = gold_delta_root_probe(data_root_probe)
    fallback_probe = approved_materialized_gold_fallback_probe(fallback_manifest, data_root)
    delta_compat_probe = delta_compatibility_probe(delta_evidence)
    package = package_probe("clickhouse_connect")
    http = http_probe("clickhouse_http", args.clickhouse_url)
    parameter_probe = parameter_binding_probe(
        package_status=package.status,
        http_status=http.status,
        host=args.clickhouse_host,
        port=args.clickhouse_port,
        username=args.clickhouse_user,
        password=args.clickhouse_password,
        database=args.clickhouse_database,
    )

    compiled_manifest = build_compiled_workload_manifest()
    baseline = load_trino_baseline(baseline_path)
    profiles: dict[str, dict[str, Any]] = {}
    for profile in CLICKHOUSE_PROFILES:
        source_checks = build_source_surface_checks(
            profile=profile,
            data_root=data_root,
            materialized_manifest=fallback_manifest,
            delta_probe=delta_root_probe,
            fallback_probe=fallback_probe,
            delta_compatibility=delta_compat_probe,
        )
        source_blockers = [check for check in source_checks if check["status"] != "available"]
        results: list[dict[str, Any]] = []
        failures: list[dict[str, Any]] = []
        execution_note = (
            f"{profile} W01-W08 not executed because source-surface blockers exist."
        )
        if not source_blockers and package.status != "available":
            execution_note = (
                "ClickHouse W01-W08 not executed because clickhouse-connect is missing."
            )
        elif not source_blockers and http.status != "available":
            execution_note = "ClickHouse W01-W08 not executed because HTTP readiness failed."
        elif not source_blockers and parameter_probe.status != "available":
            execution_note = (
                "ClickHouse W01-W08 not executed because :p001 parameter binding "
                "is not verified."
            )
        elif not source_blockers:
            results, failures, execution_note = run_clickhouse_workloads(
                profile=profile,
                compiled_manifest=compiled_manifest,
                host=args.clickhouse_host,
                port=args.clickhouse_port,
                username=args.clickhouse_user,
                password=args.clickhouse_password,
                database=args.clickhouse_database,
                output_dir=output_dir,
            )

        comparisons = compare_with_baseline(
            profile=profile,
            compiled_manifest=compiled_manifest,
            clickhouse_results=results,
            clickhouse_failures=failures,
            baseline=baseline,
            source_checks=source_checks,
        )
        semantic_status = semantic_contract_status(comparisons)
        accepted = profile_accepted(comparisons, semantic_status)
        profile_status = "accepted" if accepted else "blocked"
        if failures:
            profile_status = "failed"
        profiles[profile] = {
            "status": profile_status,
            "accepted": accepted,
            "semantic_contract_status": semantic_status,
            "execution_note": execution_note,
            "source_surface_checks": source_checks,
            "workload_comparisons": comparisons,
            "query_engine_metadata": {
                "engine": "clickhouse",
                "dialect": "clickhouse",
                "profile": profile,
                "query_ids": [
                    result.get("query_id") for result in results if result.get("query_id")
                ],
            },
        }

    accepted_profiles = [
        profile for profile, result in profiles.items() if result["accepted"]
    ]
    status = "accepted" if accepted_profiles else "blocked"
    probes = [
        data_root_probe,
        delta_root_probe,
        fallback_probe,
        delta_compat_probe,
        package,
        http,
        parameter_probe,
    ]
    attempted_command = (
        "python scripts\\benchmarks\\clickhouse_governed_parity.py --output-dir "
        + str(output_dir)
    )
    if data_root is not None:
        attempted_command += f" --data-root {data_root}"
    if fallback_manifest is not None:
        attempted_command += f" --materialized-gold-manifest {fallback_manifest}"
    if delta_evidence is not None:
        attempted_command += f" --delta-compatibility-evidence {delta_evidence}"
    operator_commands = [
        attempted_command,
        (
            "python scripts\\benchmarks\\clickhouse_governed_parity.py "
            "--output-dir artifacts\\benchmarks\\clickhouse_w01_w08_parity "
            "--data-root <CS2_GOLD_ROOT_OR_MATERIALIZED_ROOT> "
            "--materialized-gold-manifest <CS2_MATERIALIZED_GOLD_MANIFEST> "
            "--delta-compatibility-evidence <CLICKHOUSE_DELTA_COMPATIBILITY_JSON>"
        ),
    ]
    summary = {
        "task_id": "clickhouse-governed-parity",
        "status": status,
        "accepted_profiles": accepted_profiles,
        "generated_at_epoch": int(time.time()),
        "profiles": profiles,
        "dialect_gap_checks": build_dialect_gap_checks(compiled_manifest, parameter_probe),
        "parameter_binding_probe": asdict(parameter_probe),
        "trino_baseline_artifact_path": str(baseline_path),
        "trino_baseline_artifact_available": baseline_path.exists(),
        "operator_commands": operator_commands,
        "probes": [asdict(probe) for probe in probes],
    }
    write_json(output_dir / "summary.json", summary)
    write_json(
        output_dir / "source_surface_mapping.json",
        {
            profile: profiles[profile]["source_surface_checks"]
            for profile in CLICKHOUSE_PROFILES
        },
    )
    write_json(
        output_dir / "dialect_gap_checks.json",
        summary["dialect_gap_checks"],
    )
    write_json(
        output_dir / "parity_clickhouse_vs_trino.json",
        {
            profile: profiles[profile]["workload_comparisons"]
            for profile in CLICKHOUSE_PROFILES
        },
    )
    report_path = Path(args.report_output)
    if not report_path.is_absolute():
        report_path = PROJECT_ROOT / report_path
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(render_report(summary), encoding="utf-8")
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 2 if args.fail_on_blockers and not accepted_profiles else 0


if __name__ == "__main__":
    raise SystemExit(main())
