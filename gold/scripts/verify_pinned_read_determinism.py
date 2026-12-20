#!/usr/bin/env python3
"""Determinism probe for version-pinned reads.

Runs the canonical probe query (``pinned_reads.canonical_probe_sql``) against
manifest-pinned tables and prints one ``sha256`` line per table plus a
combined hash over all of them. The acceptance gate is a DOUBLE COLD RUN —
invoke this script twice in two separate processes and compare stdout byte
for byte::

    python gold/scripts/verify_pinned_read_determinism.py > run1.txt
    python gold/scripts/verify_pinned_read_determinism.py > run2.txt
    diff run1.txt run2.txt   # must be empty

Determinism is asserted as run1 == run2, never against a hardcoded literal
hash (repo rule). Output contains only table names, versions, row counts and
hashes — never credentials.

Table selection: with no ``--table``, probes EVERY table in the manifest
(both layers). Probe scans read at most one column (``match_date``) plus a
count, so even the ~2.1M-row facts stay bounded.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from pathlib import Path
from typing import Sequence

# scripts/ is not a package: make gold/ importable so gold_pipeline resolves
# both for direct invocation and for test_scripts_importable's file-path load.
_GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(_GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(_GOLD_ROOT))

from gold_pipeline.pinned_reads import (  # noqa: E402
    canonical_probe_sql,
    canonical_result_bytes,
    iter_manifest_tables,
    load_manifest,
    register_pinned_table,
)

DEFAULT_MANIFEST = (
    _GOLD_ROOT / "models" / "marts" / "gold_v2" / "pins" / "parity_snapshot_manifest.json"
)


def probe_table(con, *, layer: str, table_name: str, entry) -> str:
    """Probe one pinned table; return its canonical-result sha256 line."""
    register_pinned_table(
        con,
        table_name,
        version=entry["delta_version"],
        layer=layer,
    )
    try:
        schema_names = con.execute("SELECT * FROM pinned_src LIMIT 0").description
        sql = canonical_probe_sql([col[0] for col in schema_names])
        rows = con.execute(sql).fetchall()
    finally:
        con.execute("DROP VIEW pinned_src")
    digest = hashlib.sha256(canonical_result_bytes(rows)).hexdigest()
    return (
        f"{layer}/{table_name} version={entry['delta_version']} "
        f"probe_rows={len(rows)} sha256={digest}"
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument(
        "--table",
        action="append",
        default=None,
        help="Restrict to this table name (repeatable); default probes all.",
    )
    args = parser.parse_args(argv)

    import duckdb  # lazy: keeps module import CI-safe

    manifest = load_manifest(args.manifest)
    wanted = set(args.table) if args.table else None

    con = duckdb.connect()
    try:
        lines: list[str] = []
        for layer, table_name, entry in iter_manifest_tables(manifest):
            if wanted is not None and table_name not in wanted:
                continue
            line = probe_table(con, layer=layer, table_name=table_name, entry=entry)
            lines.append(line)
            print(line, flush=True)
    finally:
        con.close()

    if not lines:
        print("no tables selected — nothing probed", flush=True)
        return 1
    combined = hashlib.sha256("".join(lines).encode("utf-8")).hexdigest()
    print(f"combined tables={len(lines)} sha256={combined}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
