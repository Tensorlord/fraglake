#!/usr/bin/env python3
"""Repair identity dictionary rows that older reruns moved back.

Replays, per affected ``player_steam_identities`` row, the newest and the earliest
promotable evidence observation through the dictionary writer
(``postgres_repository/observation_replay.py``). Report-only by default: the replay
runs in a transaction that is rolled back. ``--apply`` writes ``backup.json`` (the
affected rows before the change) and then commits the replay in one transaction.

Output, in ``--output-dir`` (created; must be empty):
- ``summary.json``: rows, per-column change counts, exclusion counts.
- ``before_after.csv``: one line per replayed row, stored columns before and after.
- ``excluded.csv``: rows left alone, with the reason.
- ``backup.json`` (``--apply`` only): ``to_jsonb`` of every affected row, written
  before the first change.

The DSN comes from ``IDENTITY_RESOLUTION_POSTGRES_DSN``; there is no default.
Exit codes: 0 done, 2 bad invocation (no DSN, output dir not empty).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path
from typing import Any, Sequence

# Make cs_data_pipeline importable when the script is run directly.
_PIPELINE_DIR = Path(__file__).resolve().parent.parent
if str(_PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(_PIPELINE_DIR))

from cs_data_pipeline.identity_resolution import PostgresIdentityRepository  # noqa: E402
from cs_data_pipeline.identity_resolution.postgres_repository import (  # noqa: E402
    REPAIR_COLUMNS,
    PlayerDictionaryRepair,
)

DSN_ENV = "IDENTITY_RESOLUTION_POSTGRES_DSN"
EXIT_OK = 0
EXIT_USAGE = 2

SUMMARY_FILE = "summary.json"
BEFORE_AFTER_FILE = "before_after.csv"
EXCLUDED_FILE = "excluded.csv"
BACKUP_FILE = "backup.json"


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    dsn = os.environ.get(DSN_ENV)
    if not dsn:
        print(f"{DSN_ENV} is not set", file=sys.stderr)
        return EXIT_USAGE
    output_dir = Path(args.output_dir)
    if output_dir.exists() and any(output_dir.iterdir()):
        print(f"{output_dir} is not empty; give a new directory per run", file=sys.stderr)
        return EXIT_USAGE
    output_dir.mkdir(parents=True, exist_ok=True)

    import psycopg2

    repository = PostgresIdentityRepository(lambda: psycopg2.connect(dsn))
    result = repository.repair_player_dictionary(
        apply=args.apply,
        write_backup=(lambda rows: _write_json(output_dir / BACKUP_FILE, rows))
        if args.apply
        else None,
    )
    _write_report(output_dir, result)
    print(json.dumps(_summary(result), indent=2))
    return EXIT_OK


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--output-dir",
        required=True,
        help="new or empty directory for the report (and the backup with --apply)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="back up the affected rows, then commit the replay (default: report only)",
    )
    return parser.parse_args(argv)


def _summary(result: PlayerDictionaryRepair) -> dict[str, Any]:
    return {
        "applied": result.applied,
        "rows": len(result.rows),
        "rows_changed": sum(1 for row in result.rows if row.changed_columns),
        "changed_columns": result.changed_column_counts(),
        "excluded": result.excluded_counts(),
    }


def _write_report(output_dir: Path, result: PlayerDictionaryRepair) -> None:
    _write_json(output_dir / SUMMARY_FILE, _summary(result))

    columns = [column for names in REPAIR_COLUMNS.values() for column in names]
    with open(output_dir / BEFORE_AFTER_FILE, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            ["steam_id_64", "hltv_player_id", "changed_columns"]
            + [f"before_{column}" for column in columns]
            + [f"after_{column}" for column in columns]
        )
        for row in result.rows:
            writer.writerow(
                [row.steam_id_64, row.before.get("hltv_player_id"), " ".join(row.changed_columns)]
                + [row.before.get(column) for column in columns]
                + [row.after.get(column) for column in columns]
            )

    with open(output_dir / EXCLUDED_FILE, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["steam_id_64", "reason", "last_seen_behind", "first_seen_behind"])
        for row in result.excluded:
            writer.writerow(
                [row.steam_id_64, row.reason, row.last_seen_behind, row.first_seen_behind]
            )


def _write_json(path: Path, value: Any) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(value, handle, indent=2, sort_keys=True, default=str)
        handle.flush()
        os.fsync(handle.fileno())


if __name__ == "__main__":
    sys.exit(main())
