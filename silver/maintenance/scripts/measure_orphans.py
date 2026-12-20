"""Standalone orphan measurement across silver tables on OVH.

A thin driver over :mod:`silver.maintenance.delta_ops`: boto3 listing (physical
bytes), the Delta add-actions (active bytes) and a DuckDB ``delta_scan`` row
count, all on the lake settings of the ``OVH_S3_*`` contract
(``CS2_DELTA_TARGET`` must be ``ovh``; nothing here has a default).

Run from the repository root:

    python -m silver.maintenance.scripts.measure_orphans
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone

from silver.maintenance.delta_backend import resolve_delta_config
from silver.maintenance.delta_ops import (
    build_duckdb_connection,
    build_s3_client,
    capture_inventory,
    list_silver_tables,
)


def main() -> None:
    config = resolve_delta_config()
    print(
        f"# target={config.target} bucket={config.bucket} endpoint={config.endpoint}",
        file=sys.stderr,
    )
    s3 = build_s3_client(config)
    con = build_duckdb_connection(config)
    tables = list_silver_tables(s3, config)
    print(f"# tables={len(tables)}", file=sys.stderr)

    inventories = {}
    for table in tables:
        print(f"# measuring {table} ...", file=sys.stderr)
        inventories[table] = capture_inventory(s3, con, config, table).to_dict()

    total_orphan = sum(inv["orphan_bytes"] for inv in inventories.values())
    total_physical = sum(inv["physical_bytes"] for inv in inventories.values())
    total_active = sum(inv["active_bytes"] for inv in inventories.values())

    result = {
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "target": config.target,
        "bucket": config.bucket,
        "endpoint": config.endpoint,
        "tables": inventories,
        "totals": {
            "physical_bytes": total_physical,
            "active_bytes": total_active,
            "orphan_bytes": total_orphan,
            "orphan_gib": round(total_orphan / (1024**3), 6),
        },
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
