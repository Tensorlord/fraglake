"""Read-only export of the replay's HLTV inputs from the ranking Postgres.

``python -m silver.groundtruth_replay.hltv_export --output-dir <dir>`` writes the three CSV files
that ``config.yaml`` reads, from one read-only snapshot. The connection string comes from
``IDENTITY_RESOLUTION_POSTGRES_DSN``; it is never printed. Exit 0 exported, 2 not exported.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any, Callable, List, Mapping, Optional

DSN_VARIABLE = "IDENTITY_RESOLUTION_POSTGRES_DSN"

# The queries that export the ground-truth replay's inputs, per exported file.
QUERIES = {
    "player_map_performances.csv": (
        "select match_hltv_id, map_order, map_name, team_hltv_id, player_hltv_id, player_nickname, kd "
        "from hltv_metadata_bronze.player_map_performances"
    ),
    "matches.csv": (
        "select hltv_match_id, best_of, team1_hltv_id, team2_hltv_id, team1_score, team2_score, "
        "match_datetime from hltv_metadata_bronze.dim_matches"
    ),
    "player_steam_identities.csv": (
        "select steam_id_64, hltv_player_id, status from identity_resolution.player_steam_identities"
    ),
}


def export_hltv(connection: Any, output_dir: Path) -> List[Path]:
    """Write every file of ``QUERIES`` into ``output_dir`` from one read-only snapshot."""

    connection.set_session(readonly=True, isolation_level="REPEATABLE READ")
    output_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for name, query in QUERIES.items():
        path = output_dir / name
        with connection.cursor() as cursor, path.open("wb") as handle:
            cursor.copy_expert(f"COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)", handle)
        written.append(path)
    return written


def _connect(dsn: str) -> Any:
    import psycopg2

    return psycopg2.connect(dsn)


def main(
    argv: Optional[List[str]] = None,
    *,
    environ: Optional[Mapping[str, str]] = None,
    connect: Callable[[str], Any] = _connect,
) -> int:
    parser = argparse.ArgumentParser(
        prog="silver.groundtruth_replay.hltv_export", description=__doc__.splitlines()[0]
    )
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args(argv)
    dsn = (os.environ if environ is None else environ).get(DSN_VARIABLE, "").strip()
    if not dsn:
        print(f"{DSN_VARIABLE} is required", file=sys.stderr)
        return 2
    try:
        connection = connect(dsn)
        try:
            written = export_hltv(connection, args.output_dir)
        finally:
            connection.close()
    except (
        Exception
    ) as exc:  # a driver message can quote the connection string: report the type only
        print(f"HLTV export failed: {type(exc).__name__}", file=sys.stderr)
        return 2
    for path in written:
        print(f"exported {path.name} ({path.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
