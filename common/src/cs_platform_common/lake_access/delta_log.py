"""Delta snapshot identity from the object listing alone.

``delta_log_versions`` names the version of every Delta table under a root as the highest commit
file in the table's ``_delta_log`` directory.  It lists object names only, so neither the Delta
reader nor the table data is loaded; a connection built without the ``delta`` extension is enough.
"""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from cs_platform_common.lake_access.duckdb_connection import sql_string_literal


class DeltaLogMissingError(LookupError):
    """A table has no commit file in its ``_delta_log``; ``table`` and ``root`` say where."""

    def __init__(self, table: str, root: str) -> None:
        super().__init__(f"table {table} has no Delta log under {root}")
        self.table = table
        self.root = root


def delta_log_versions(connection: Any, root: str, tables: Sequence[str]) -> dict[str, str]:
    """Latest Delta version of every table under ``root``: the highest commit file of its log.

    ``connection`` is a DuckDB connection that can list ``root`` (``glob``).  Each table is one
    listing; the listings run concurrently because each costs a network round trip.  Raises
    ``DeltaLogMissingError`` for the first table (in ``tables`` order) that has no commit file.
    """

    def latest(table: str) -> str:
        cursor = connection.cursor()
        try:
            pattern = sql_string_literal(f"{root}/{table}/_delta_log/*.json")
            files = cursor.execute(f"SELECT file FROM glob({pattern})").fetchall()
        finally:
            cursor.close()
        if not files:
            raise DeltaLogMissingError(table, root)
        return str(max(int(Path(row[0]).name.split(".", 1)[0]) for row in files))

    if not tables:
        return {}
    with ThreadPoolExecutor(max_workers=len(tables)) as pool:
        return dict(zip(tables, pool.map(latest, tables), strict=True))
