"""Apply the checked-in Delta table properties to every silver table.

Usage (run each stage in order, from the repo root, with
PYTHONPATH pointed at the repo root):

    python -m silver.maintenance.set_silver_table_properties apply
    python -m silver.maintenance.set_silver_table_properties verify

`apply` is a metadata-only commit per table (DeltaTable.alter.set_table_properties):
it adds one new Delta log entry carrying `configuration`, and touches zero
data files. `verify` re-opens every table, asserts `configuration` now matches
the checked-in manifest and that row counts are unchanged versus the
baseline manifest (the primary safety gate for this task).

The property VALUES themselves are not hardcoded here -- they are loaded from
silver/pipeline/delta_table_properties.yaml, the single source of truth this
script, the compaction step and the recurring maintenance job all read.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml
from cs_platform_common.lake_access import writer_post_commit_properties

from silver.maintenance.delta_backend import resolve_delta_config
from silver.maintenance.delta_ops import (
    DeltaStorageConfig,
    build_duckdb_connection,
    build_s3_client,
    list_silver_tables,
    open_delta_table,
    row_count_via_duckdb,
)

MANIFEST_DIR = Path(__file__).parent / "manifests"
PROPERTIES_MANIFEST = Path(__file__).parent.parent / "pipeline" / "delta_table_properties.yaml"
BASELINE_MANIFEST = MANIFEST_DIR / "vacuum_orphans_baseline.json"


def load_properties(path: Path = PROPERTIES_MANIFEST) -> dict[str, str]:
    """The single source of truth for Delta table properties."""
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    return dict(payload["properties"])


def _write_json(name: str, payload: dict) -> Path:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    out = MANIFEST_DIR / name
    out.write_text(json.dumps(payload, indent=2, sort_keys=False), encoding="utf-8")
    return out


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def cmd_apply(config: DeltaStorageConfig, tables: list[str]) -> None:
    properties = load_properties()
    results: dict[str, dict] = {}
    for table in sorted(tables):
        dt = open_delta_table(config, table)
        version_before = dt.version()
        dt.alter.set_table_properties(
            properties, post_commithook_properties=writer_post_commit_properties()
        )
        dt2 = open_delta_table(config, table)
        results[table] = {
            "version_before": version_before,
            "version_after": dt2.version(),
            "configuration": dict(dt2.metadata().configuration),
        }
        print(f"{table:<26} version {version_before} -> {dt2.version()} configuration={dt2.metadata().configuration}")
    payload = {
        "applied_at": _now_iso(),
        "properties_manifest": str(PROPERTIES_MANIFEST),
        "properties": properties,
        "tables": results,
    }
    path = _write_json("table_properties_apply_result.json", payload)
    print(f"apply result written to {path}")


def cmd_verify(config: DeltaStorageConfig, tables: list[str]) -> None:
    if not BASELINE_MANIFEST.exists():
        print(f"ERROR: no baseline manifest at {BASELINE_MANIFEST}; cannot check row-count parity.", file=sys.stderr)
        sys.exit(2)
    baseline = json.loads(BASELINE_MANIFEST.read_text(encoding="utf-8"))
    expected_properties = load_properties()

    con = build_duckdb_connection(config)
    results: dict[str, dict] = {}
    config_mismatches: list[str] = []
    row_mismatches: list[str] = []
    for table in sorted(tables):
        dt = open_delta_table(config, table)
        configuration = dict(dt.metadata().configuration)
        row_count = row_count_via_duckdb(con, config, table)
        base_rows = baseline["tables"][table]["row_count"]

        config_ok = configuration != {} and all(
            configuration.get(k) == v for k, v in expected_properties.items()
        )
        rows_ok = row_count == base_rows
        if not config_ok:
            config_mismatches.append(table)
        if not rows_ok:
            row_mismatches.append(table)

        results[table] = {
            "configuration": configuration,
            "configuration_matches_manifest": config_ok,
            "row_count": row_count,
            "baseline_row_count": base_rows,
            "row_count_matches_baseline": rows_ok,
        }
        print(
            f"{table:<26} configuration_nonempty={configuration != {}} "
            f"matches_manifest={config_ok} rows={row_count:,} baseline_rows={base_rows:,} rows_ok={rows_ok}"
        )

    payload = {
        "verified_at": _now_iso(),
        "baseline_manifest": str(BASELINE_MANIFEST),
        "properties_manifest": str(PROPERTIES_MANIFEST),
        "expected_properties": expected_properties,
        "tables": results,
        "configuration_mismatches": config_mismatches,
        "row_count_mismatches": row_mismatches,
    }
    path = _write_json("table_properties_verify.json", payload)
    print(f"verify manifest written to {path}")
    if config_mismatches:
        print(f"CONFIGURATION MISMATCHES: {config_mismatches}", file=sys.stderr)
    if row_mismatches:
        print(f"ROW COUNT MISMATCHES: {row_mismatches}", file=sys.stderr)
    if config_mismatches or row_mismatches:
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "stage",
        choices=["apply", "verify"],
        help="Which stage of the table-properties workflow to run.",
    )
    parser.add_argument(
        "--tables",
        nargs="*",
        default=None,
        help="Restrict to specific table names (default: every table under silver/).",
    )
    args = parser.parse_args()

    config = resolve_delta_config()
    if args.tables:
        tables = args.tables
    else:
        s3 = build_s3_client(config)
        tables = list_silver_tables(s3, config)

    dispatch = {
        "apply": cmd_apply,
        "verify": cmd_verify,
    }
    dispatch[args.stage](config, tables)


if __name__ == "__main__":
    main()
