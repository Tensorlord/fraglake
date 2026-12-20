#!/usr/bin/env python3
"""Dry-run helper for gold-only Trino restore validation.

The helper does not connect to Trino and does not mutate data. It records the
approved restore surface, optionally inventories a candidate CS2_GOLD_ROOT, and
emits SQL that operators can run after restoring the target file-metastore
objects.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

APPROVED_SCHEMAS = ("gold", "evidence_views", "gold_powerbi")
FORBIDDEN_PATH_PARTS = {"bronze", "silver"}


@dataclass(frozen=True)
class RequiredSurface:
    workload_id: str
    purpose: str
    surface: str
    date_column: str | None = "match_date"
    required_columns: tuple[str, ...] = ()


REQUIRED_SURFACES: tuple[RequiredSurface, ...] = (
    RequiredSurface("W01", "opening", "main.evidence_views.v_player_opening_metrics"),
    RequiredSurface("W02", "utility", "main.evidence_views.v_player_utility_metrics"),
    RequiredSurface("W03", "trading", "main.evidence_views.v_player_trading_metrics"),
    RequiredSurface("W04/W07", "team round combat", "main.evidence_views.v_team_round_combat"),
    RequiredSurface(
        "W05",
        "objective events",
        "main.gold_powerbi.v_objective_events",
        required_columns=(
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
            "objective_outcome",
            "round_end_reason_name",
        ),
    ),
    RequiredSurface(
        "W05",
        "objective round-team context",
        "main.gold_powerbi.v_team_round_stats",
        required_columns=(
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "team_side",
            "team_name",
            "round_won",
            "round_end_reason_name",
            "objective",
        ),
    ),
    RequiredSurface("W06", "sniping", "main.evidence_views.v_player_sniping_metrics"),
    RequiredSurface(
        "W08",
        "semantic contract",
        "main.gold_powerbi.v_semantic_contract_validation_summary",
        date_column=None,
    ),
)

OBJECTIVE_REQUIRED_SURFACES: dict[str, tuple[str, ...]] = {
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
}


def validate_objective_restore_contract(
    surfaces: Mapping[str, Sequence[str]],
) -> list[str]:
    """Return blockers for governed objective restore inputs declared in a manifest."""
    blockers: list[str] = []
    for surface, required_columns in OBJECTIVE_REQUIRED_SURFACES.items():
        declared_columns = surfaces.get(surface)
        if declared_columns is None:
            blockers.append(f"{surface}: missing required objective restore surface")
            continue
        declared = {str(column).lower() for column in declared_columns}
        missing = [
            column for column in required_columns if column.lower() not in declared
        ]
        if missing:
            blockers.append(f"{surface}: missing required columns {', '.join(missing)}")
    return blockers

OBJECTIVE_DERIVED_FIELDS = (
    "objective_type",
    "side",
    "opponent",
    "team",
    "site",
    "map",
    "match",
    "date",
)

OBJECTIVE_DERIVED_DOMAINS: dict[str, tuple[str, ...]] = {
    "objective_type": ("plant", "defuse", "retake"),
    "side": ("T", "CT"),
}


def write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def write_json(path: Path, payload: Any) -> None:
    write_text(path, json.dumps(payload, indent=2, sort_keys=True) + "\n")


def surface_parts(surface: str) -> tuple[str, str, str]:
    parts = surface.split(".")
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"Expected catalog.schema.table surface, got: {surface}")
    return parts[0], parts[1], parts[2]


def scan_gold_root(gold_root: Path | None) -> dict[str, Any]:
    if gold_root is None:
        return {
            "status": "not_run",
            "detail": "No --gold-root supplied; filesystem inventory was skipped.",
        }
    if not gold_root.exists():
        return {
            "status": "missing",
            "detail": f"Gold root does not exist: {gold_root}",
            "path": str(gold_root),
            "blockers": ["candidate root does not exist"],
        }

    total_bytes = 0
    file_count = 0
    parquet_files = 0
    top_level_bytes: dict[str, int] = {}
    approved_schema_bytes = {schema: 0 for schema in APPROVED_SCHEMAS}
    forbidden_paths: list[str] = []
    unexpected_top_level: set[str] = set()

    for path in gold_root.rglob("*"):
        relative = path.relative_to(gold_root)
        lower_parts = tuple(part.lower() for part in relative.parts)
        if any(part in FORBIDDEN_PATH_PARTS for part in lower_parts):
            forbidden_paths.append(str(relative))
        if relative.parts:
            root_part = relative.parts[0]
            top_level_bytes.setdefault(root_part, 0)
            if root_part.lower() not in {"main", *APPROVED_SCHEMAS}:
                unexpected_top_level.add(root_part)
        if not path.is_file():
            continue
        try:
            size = path.stat().st_size
        except OSError:
            continue
        total_bytes += size
        file_count += 1
        if path.suffix.lower() == ".parquet":
            parquet_files += 1
        if relative.parts:
            top_level_bytes[relative.parts[0]] = top_level_bytes.get(relative.parts[0], 0) + size
        schema = _schema_from_relative_parts(relative.parts)
        if schema in approved_schema_bytes:
            approved_schema_bytes[schema] += size

    blockers: list[str] = []
    if forbidden_paths:
        blockers.append("candidate root contains bronze/silver path parts")
    if unexpected_top_level:
        blockers.append("candidate root contains unexpected top-level entries")
    if file_count == 0:
        blockers.append("candidate root contains no files")

    return {
        "status": "blocked" if blockers else "available",
        "detail": "Candidate gold root inventory completed.",
        "path": str(gold_root),
        "total_bytes": total_bytes,
        "file_count": file_count,
        "parquet_files": parquet_files,
        "top_level_bytes": dict(sorted(top_level_bytes.items())),
        "approved_schema_bytes": approved_schema_bytes,
        "forbidden_paths": sorted(forbidden_paths),
        "unexpected_top_level": sorted(unexpected_top_level),
        "blockers": blockers,
    }


def _schema_from_relative_parts(parts: tuple[str, ...]) -> str | None:
    if not parts:
        return None
    if len(parts) >= 2 and parts[0].lower() == "main":
        return parts[1].lower()
    candidate = parts[0].lower()
    return candidate if candidate in APPROVED_SCHEMAS else None


def build_manifest(gold_root: Path | None, target_location_uri: str) -> dict[str, Any]:
    return {
        "generated_at_epoch": int(time.time()),
        "engine": "trino",
        "target_catalog": "main",
        "target_location_uri": target_location_uri.rstrip("/"),
        "approved_logical_surface": [
            "main.gold",
            "main.evidence_views",
            "main.gold_powerbi",
        ],
        "forbidden_scope": ["bronze", "silver"],
        "required_w01_w08_surfaces": [asdict(surface) for surface in REQUIRED_SURFACES],
        "objective_restore_contract": {
            "required_surfaces": [
                asdict(surface)
                for surface in REQUIRED_SURFACES
                if surface.workload_id == "W05"
            ],
            "derived_output_fields": list(OBJECTIVE_DERIVED_FIELDS),
            "derived_domains": {
                name: list(values) for name, values in OBJECTIVE_DERIVED_DOMAINS.items()
            },
        },
        "filesystem_inventory": scan_gold_root(gold_root),
        "storage_footprint_policy": (
            "Record observed bytes and object counts as operational context only; "
            "do not treat them as a VPS sizing simulation gate."
        ),
    }


def build_validation_sql(target_location_uri: str) -> str:
    target = target_location_uri.rstrip("/")
    lines = [
        "-- Gold-only Trino restore validation SQL.",
        "-- Run after replaying the approved main.gold, main.evidence_views, and",
        "-- main.gold_powerbi target DDL into the Trino file metastore.",
        "",
        "-- Expected target schema locations:",
        f"-- main.gold -> {target}/main/gold",
        f"-- main.evidence_views -> {target}/main/evidence_views",
        f"-- main.gold_powerbi -> {target}/main/gold_powerbi",
        "",
        "-- 1. Confirm only approved schemas are required by this restore.",
        "SELECT catalog_name, schema_name",
        "FROM main.information_schema.schemata",
        "WHERE schema_name IN ('gold', 'evidence_views', 'gold_powerbi')",
        "ORDER BY schema_name;",
        "",
        "-- 2. Confirm W01-W08 source surfaces exist in the target catalog.",
        (
            "WITH required_surfaces(workload_id, purpose, table_catalog, "
            "table_schema, table_name) AS ("
        ),
        _values_sql(
            (
                surface.workload_id,
                surface.purpose,
                *surface_parts(surface.surface),
            )
            for surface in REQUIRED_SURFACES
        ),
        ")",
        "SELECT",
        "  r.workload_id,",
        "  r.purpose,",
        "  r.table_catalog || '.' || r.table_schema || '.' || r.table_name AS surface,",
        "  COALESCE(t.table_type, 'MISSING') AS table_type",
        "FROM required_surfaces r",
        "LEFT JOIN main.information_schema.tables t",
        "  ON t.table_catalog = r.table_catalog",
        " AND t.table_schema = r.table_schema",
        " AND t.table_name = r.table_name",
        "ORDER BY r.workload_id;",
        "",
        "-- 3. Row-count validation for W01-W08 inputs.",
        _union_count_sql(REQUIRED_SURFACES),
        "",
        "-- 4. Date-range validation for W01-W07 inputs with match_date.",
        _union_date_range_sql(surface for surface in REQUIRED_SURFACES if surface.date_column),
        "",
        "-- 5. Objective restore contract for W05 side/opponent/retake derivation.",
        (
            "WITH required_objective_columns(workload_id, purpose, table_catalog, "
            "table_schema, table_name, column_name) AS ("
        ),
        _objective_required_columns_sql(),
        "),",
        "actual_columns AS (",
        "  SELECT",
        "    lower(table_catalog) AS table_catalog,",
        "    lower(table_schema) AS table_schema,",
        "    lower(table_name) AS table_name,",
        "    lower(column_name) AS column_name",
        "  FROM main.information_schema.columns",
        "  WHERE lower(table_schema) IN ('gold_powerbi')",
        ")",
        "SELECT",
        "  r.workload_id,",
        "  r.purpose,",
        "  r.table_catalog || '.' || r.table_schema || '.' || r.table_name AS surface,",
        "  r.column_name,",
        "  CASE WHEN a.column_name IS NULL THEN 'MISSING' ELSE 'present' END AS column_status",
        "FROM required_objective_columns r",
        "LEFT JOIN actual_columns a",
        "  ON a.table_catalog = lower(r.table_catalog)",
        " AND a.table_schema = lower(r.table_schema)",
        " AND a.table_name = lower(r.table_name)",
        " AND a.column_name = lower(r.column_name)",
        "ORDER BY surface, r.column_name;",
        "",
        "-- Expected derived objective output fields:",
        "-- objective_type, side, opponent, team, site, map, match, date",
        "-- Expected derived domains:",
        "-- objective_type IN ('plant', 'defuse', 'retake')",
        "-- side IN ('T', 'CT')",
        "",
        "-- 6. Semantic contract rows. The application health check runs this same surface.",
        "SELECT *",
        "FROM main.gold_powerbi.v_semantic_contract_validation_summary;",
        "",
        "-- Optional stricter contract check when the surface exposes validation_status.",
        "SELECT COUNT(*) AS semantic_contract_failed_rows",
        "FROM main.gold_powerbi.v_semantic_contract_validation_summary",
        "WHERE lower(CAST(validation_status AS varchar)) <> 'pass';",
        "",
        "-- 7. Dependency hygiene for restored views. Any bronze/silver reference is a blocker.",
        "SELECT table_schema, table_name, view_definition",
        "FROM main.information_schema.views",
        "WHERE table_schema IN ('evidence_views', 'gold_powerbi')",
        "  AND regexp_like(lower(view_definition), '\\\\b(bronze|silver)\\\\b')",
        "ORDER BY table_schema, table_name;",
        "",
    ]
    return "\n".join(lines)


def _values_sql(rows: Iterable[tuple[str, ...]]) -> str:
    rendered = []
    for row in rows:
        rendered.append("  (" + ", ".join(_sql_string(value) for value in row) + ")")
    return "VALUES\n" + ",\n".join(rendered)


def _union_count_sql(surfaces: Iterable[RequiredSurface]) -> str:
    statements = [
        (
            f"SELECT {_sql_string(surface.workload_id)} AS workload_id, "
            f"{_sql_string(surface.surface)} AS surface, COUNT(*) AS row_count\n"
            f"FROM {surface.surface}"
        )
        for surface in surfaces
    ]
    return "\nUNION ALL\n".join(statements) + "\nORDER BY workload_id;"


def _union_date_range_sql(surfaces: Iterable[RequiredSurface]) -> str:
    statements = [
        (
            f"SELECT {_sql_string(surface.workload_id)} AS workload_id, "
            f"{_sql_string(surface.surface)} AS surface, "
            f"MIN({surface.date_column}) AS min_match_date, "
            f"MAX({surface.date_column}) AS max_match_date\n"
            f"FROM {surface.surface}"
        )
        for surface in surfaces
        if surface.date_column is not None
    ]
    return "\nUNION ALL\n".join(statements) + "\nORDER BY workload_id;"


def _objective_required_columns_sql() -> str:
    rows = []
    for surface in REQUIRED_SURFACES:
        if surface.workload_id != "W05":
            continue
        catalog, schema, table = surface_parts(surface.surface)
        for column in surface.required_columns:
            rows.append((surface.workload_id, surface.purpose, catalog, schema, table, column))
    return _values_sql(rows)


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Create a dry-run manifest and Trino validation SQL for the gold-only "
            "VPS restore procedure."
        ),
    )
    parser.add_argument("--gold-root", help="Optional candidate CS2_GOLD_ROOT to inventory.")
    parser.add_argument(
        "--output-dir",
        default="artifacts/migration/gold_only_restore_validation",
        help="Directory for generated manifest and validation SQL.",
    )
    parser.add_argument(
        "--target-location-uri",
        default="file:///data/cs2-gold",
        help="Target URI used in restore DDL and validation comments.",
    )
    parser.add_argument(
        "--fail-on-blockers",
        action="store_true",
        help="Exit 2 if the optional filesystem inventory detects gold-only blockers.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    gold_root = Path(args.gold_root).resolve() if args.gold_root else None
    output_dir = Path(args.output_dir)

    manifest = build_manifest(gold_root, args.target_location_uri)
    validation_sql = build_validation_sql(args.target_location_uri)

    write_json(output_dir / "gold_only_restore_manifest.json", manifest)
    write_text(output_dir / "restore_validation.sql", validation_sql)

    print(json.dumps(manifest, indent=2, sort_keys=True))
    inventory = manifest["filesystem_inventory"]
    blockers = inventory.get("blockers", []) if isinstance(inventory, dict) else []
    return 2 if args.fail_on_blockers and blockers else 0


if __name__ == "__main__":
    raise SystemExit(main())
