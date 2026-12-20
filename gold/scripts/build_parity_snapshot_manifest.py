#!/usr/bin/env python3
"""Build the M4.3 parity snapshot manifest.

Enumerates every Delta table actually present under the legacy
``warehouse/gold/`` prefix (frozen per the 08-18 re-scope) and the
``warehouse/gold_v2/`` prefix, pins each table's head Delta version +
row count + ``max(match_date)`` via ``gold_pipeline.pinned_reads``, and
writes:

* ``pins/parity_snapshot_manifest.json`` — the machine-readable artifact the
  M4.3 parity harness consumes via ``pinned_reads.load_manifest``.
* ``pins/parity_snapshot_manifest.md`` — the human-readable companion in the
  tone of ``pins/known_deltas.md``, regenerated from the same in-memory
  manifest so the two can never drift apart.

Reads are bounded (Delta metadata + single-column aggregates, never
``SELECT *``) and READ-ONLY against both prefixes. OVH creds come from the
``OVH_S3_*`` environment (the shared ``cs_platform_common.lake_access``
contract); the bucket resolves via ``pinned_reads.pinned_read_bucket``
(``OVH_S3_BUCKET``, required, no default).

Run::

    python gold/scripts/build_parity_snapshot_manifest.py
    python gold/scripts/build_parity_snapshot_manifest.py --out-dir <dir>
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Mapping, Sequence

# scripts/ is not a package: make gold/ importable so gold_pipeline resolves
# both for direct invocation and for test_scripts_importable's file-path load.
_GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(_GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(_GOLD_ROOT))

from gold_pipeline.pinned_reads import (  # noqa: E402
    build_manifest,
    iter_manifest_tables,
    write_manifest,
)

DEFAULT_OUT_DIR = _GOLD_ROOT / "models" / "marts" / "gold_v2" / "pins"
JSON_NAME = "parity_snapshot_manifest.json"
MD_NAME = "parity_snapshot_manifest.md"

_MD_HEADER = """# Parity snapshot manifest — pinned Delta versions (P0.3b, DD14)

Pinned {generated_at_utc} by `gold/scripts/build_parity_snapshot_manifest.py`
against the lake bucket (`OVH_S3_BUCKET`) of that run. This is the **version pin
input for the M4.3 parity harness**: every comparison reads a table at
the Delta version recorded here, never at floating head.

- Legacy `warehouse/gold/` is FROZEN (08-18 re-scope; ML reads it directly), so
  its head versions are a stable parity baseline — the pin is belt-and-braces
  against any accidental write, and is the mechanism of record for gold_v2,
  whose head **does** move.
- Read mechanism (DD14): delta-rs `DeltaTable(path, version=N)` → pyarrow
  dataset → registered into the harness DuckDB process
  (`gold_pipeline.pinned_reads.register_pinned_table`). DuckDB's `delta_scan`
  has no version parameter (verified DuckDB 1.4.3) and is not used for pinned
  reads.
- Row counts are Delta-metadata counts; `max_match_date` is a single-column
  aggregate (`null` for tables with no `match_date` column, e.g. dims). No
  `SELECT *` was run against any table.
- Retention caveat (observed during the verification): pinned versions
  are only readable while their data files survive VACUUM — legacy
  `warehouse/gold/dim_team` version 0 already 404s because its files were
  vacuumed, while recent versions read fine. Frozen legacy gold gets no new
  writes/vacuums, so its pins are stable; gold_v2 maintenance must NOT vacuum
  away a pinned version's files while M4.3 is consuming this manifest.
- Determinism proof for the pin mechanism:
  `gold/scripts/verify_pinned_read_determinism.py` (double cold-run, run1 ==
  run2 — never asserted against hardcoded literals).

## Pinned tables

| Layer | Table | Delta version | Row count | max(match_date) |
|---|---|---|---|---|
"""


def render_manifest_md(manifest: Mapping) -> str:
    """Render the human-readable pins doc from the manifest (same source of
    truth as the JSON, so the two cannot drift)."""
    lines = [
        _MD_HEADER.format(generated_at_utc=manifest["generated_at_utc"])
    ]
    for layer, table_name, entry in iter_manifest_tables(manifest):
        lines.append(
            f"| `{layer}` | `{table_name}` | {entry['delta_version']} "
            f"| {entry['row_count']:,} | {entry['max_match_date'] or '—'} |\n"
        )
    return "".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="Directory for parity_snapshot_manifest.{json,md} "
        "(default: the gold_v2 pins dir).",
    )
    args = parser.parse_args(argv)

    manifest = build_manifest()
    json_path = args.out_dir / JSON_NAME
    md_path = args.out_dir / MD_NAME
    write_manifest(manifest, json_path)
    md_path.write_text(render_manifest_md(manifest), encoding="utf-8")

    total_rows = 0
    for layer, table_name, entry in iter_manifest_tables(manifest):
        total_rows += entry["row_count"]
        print(
            f"[{layer}] {table_name}: version={entry['delta_version']} "
            f"rows={entry['row_count']:,} max_match_date={entry['max_match_date']}",
            flush=True,
        )
    print(
        f"manifest: {len(manifest['layers'])} layers, "
        f"{sum(len(s['tables']) for s in manifest['layers'].values())} tables, "
        f"{total_rows:,} total rows",
        flush=True,
    )
    print(f"wrote {json_path}", flush=True)
    print(f"wrote {md_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
