"""Vacuum orphaned parquet out of every silver Delta table.

Usage (run each stage in order, from the repo root, with
PYTHONPATH pointed at the repo root):

    python -m silver.maintenance.vacuum_silver_orphans baseline
    python -m silver.maintenance.vacuum_silver_orphans dryrun
    python -m silver.maintenance.vacuum_silver_orphans vacuum
    python -m silver.maintenance.vacuum_silver_orphans verify

Each stage writes a JSON manifest under silver/maintenance/manifests/ so the
next stage (and a human/reviewer) can inspect exactly what happened without
re-running the expensive parts. The full=True flag at 168h retention is
load-bearing -- see the task brief for why Lite vacuum under-detects orphans
on player_states, whose old removes have aged out of an 11611-version log.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from silver.maintenance.delta_backend import resolve_delta_config
from silver.maintenance.delta_ops import (
    DeltaStorageConfig,
    build_duckdb_connection,
    build_s3_client,
    capture_inventory,
    dry_run_vacuum,
    list_silver_tables,
    open_delta_table,
    run_vacuum,
)

RETENTION_HOURS = 168
MANIFEST_DIR = Path(__file__).parent / "manifests"


def _player_states_last_key(name: str) -> tuple:
    """Sort key placing player_states last (largest blast radius, 27.83 GiB)."""
    return (name == "player_states", name)


def _write_json(name: str, payload: dict) -> Path:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    path = MANIFEST_DIR / name
    path.write_text(json.dumps(payload, indent=2, sort_keys=False), encoding="utf-8")
    return path


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def cmd_baseline(config: DeltaStorageConfig, tables: list[str]) -> None:
    s3 = build_s3_client(config)
    con = build_duckdb_connection(config)
    inventories: dict[str, dict] = {}
    for table in sorted(tables):
        inv = capture_inventory(s3, con, config, table)
        inventories[table] = inv.to_dict()
        print(
            f"{table:<26} ver={inv.version:<7} phys_n={inv.physical_file_count:<7} "
            f"phys_GiB={inv.physical_bytes / 1024**3:>8.2f} act_n={inv.active_file_count:<7} "
            f"act_GiB={inv.active_bytes / 1024**3:>8.2f} orphan_GiB={inv.orphan_bytes / 1024**3:>8.2f} "
            f"rows={inv.row_count:,}"
        )
    tot_phys = sum(v["physical_bytes"] for v in inventories.values())
    tot_act = sum(v["active_bytes"] for v in inventories.values())
    tot_log = sum(v["delta_log_bytes"] for v in inventories.values())
    payload = {
        "captured_at": _now_iso(),
        "retention_hours": RETENTION_HOURS,
        "tables": inventories,
        "totals": {
            "physical_bytes": tot_phys,
            "active_bytes": tot_act,
            "delta_log_bytes": tot_log,
            "orphan_bytes": tot_phys - tot_act,
        },
    }
    path = _write_json("vacuum_orphans_baseline.json", payload)
    print(f"TOTAL physical={tot_phys/1024**3:.2f} GiB active={tot_act/1024**3:.2f} GiB "
          f"orphan={(tot_phys-tot_act)/1024**3:.2f} GiB log={tot_log/1024**3:.2f} GiB")
    print(f"baseline written to {path}")


def cmd_dryrun(config: DeltaStorageConfig, tables: list[str]) -> None:
    results: dict[str, dict] = {}
    for table in sorted(tables):
        dt = open_delta_table(config, table)
        lite_files = dry_run_vacuum(dt, RETENTION_HOURS, full=False)
        full_files = dry_run_vacuum(dt, RETENTION_HOURS, full=True)
        results[table] = {
            "lite_count": len(lite_files),
            "full_count": len(full_files),
            "full_files": full_files,
        }
        flag = "" if len(lite_files) == len(full_files) else "  DIFFERS from lite"
        print(f"{table:<26} lite={len(lite_files):<8} full={len(full_files):<8}{flag}")
    payload = {
        "captured_at": _now_iso(),
        "retention_hours": RETENTION_HOURS,
        "tables": results,
    }
    path = _write_json("vacuum_orphans_dryrun.json", payload)
    print(f"dry-run manifest written to {path}")


def cmd_vacuum(config: DeltaStorageConfig, tables: list[str]) -> None:
    ordered = sorted(tables, key=_player_states_last_key)
    print(f"vacuum order (player_states last): {ordered}")
    results: dict[str, dict] = {}
    for table in ordered:
        dt = open_delta_table(config, table)
        removed = run_vacuum(dt, RETENTION_HOURS, full=True)
        results[table] = {"removed_count": len(removed), "removed_files": removed}
        print(f"{table:<26} removed={len(removed):,} files")
    payload = {
        "executed_at": _now_iso(),
        "retention_hours": RETENTION_HOURS,
        "order": ordered,
        "tables": results,
    }
    path = _write_json("vacuum_orphans_result.json", payload)
    print(f"vacuum result written to {path}")


def cmd_verify(config: DeltaStorageConfig, tables: list[str]) -> None:
    baseline_path = MANIFEST_DIR / "vacuum_orphans_baseline.json"
    if not baseline_path.exists():
        print(f"ERROR: no baseline manifest at {baseline_path}; run baseline first.", file=sys.stderr)
        sys.exit(2)
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))

    s3 = build_s3_client(config)
    con = build_duckdb_connection(config)
    post: dict[str, dict] = {}
    mismatches: list[str] = []
    for table in sorted(tables):
        inv = capture_inventory(s3, con, config, table)
        post[table] = inv.to_dict()
        base_rows = baseline["tables"][table]["row_count"]
        status = "OK" if inv.row_count == base_rows else "MISMATCH"
        if status == "MISMATCH":
            mismatches.append(table)
        print(
            f"{table:<26} baseline_rows={base_rows:,} post_rows={inv.row_count:,} "
            f"phys_GiB={inv.physical_bytes/1024**3:>8.2f} [{status}]"
        )

    uri = f"s3://{config.bucket}/silver/player_states/"
    probe_sql = (
        "SELECT COUNT(*) AS n_rows, COUNT(DISTINCT steam_id_64) AS distinct_steam, "
        "AVG(health) AS avg_health FROM delta_scan(" + repr(uri) + ") "
        "WHERE match_date = DATE " + repr("2026-01-24")
    )
    probe_row = con.execute(probe_sql).fetchone()
    probe = {"n_rows": probe_row[0], "distinct_steam": probe_row[1], "avg_health": probe_row[2]}

    tot_phys_before = baseline["totals"]["physical_bytes"]
    tot_phys_after = sum(v["physical_bytes"] for v in post.values())
    reclaimed = tot_phys_before - tot_phys_after

    payload = {
        "verified_at": _now_iso(),
        "baseline_manifest": str(baseline_path),
        "tables": post,
        "row_count_mismatches": mismatches,
        "ac6_probe": probe,
        "totals": {
            "physical_bytes_before": tot_phys_before,
            "physical_bytes_after": tot_phys_after,
            "reclaimed_bytes": reclaimed,
        },
    }
    path = _write_json("vacuum_orphans_post_vacuum_verify.json", payload)
    print(f"AC6 probe: {probe}")
    print(
        f"TOTAL physical before={tot_phys_before/1024**3:.2f} GiB after={tot_phys_after/1024**3:.2f} GiB "
        f"reclaimed={reclaimed/1024**3:.2f} GiB"
    )
    if mismatches:
        print(f"ROW COUNT MISMATCHES: {mismatches}", file=sys.stderr)
    print(f"verify manifest written to {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "stage",
        choices=["baseline", "dryrun", "vacuum", "verify"],
        help="Which stage of the vacuum workflow to run.",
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
        "baseline": cmd_baseline,
        "dryrun": cmd_dryrun,
        "vacuum": cmd_vacuum,
        "verify": cmd_verify,
    }
    dispatch[args.stage](config, tables)


if __name__ == "__main__":
    main()
