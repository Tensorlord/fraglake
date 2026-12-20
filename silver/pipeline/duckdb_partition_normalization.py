"""Shared DuckDB SQL helpers for map partition normalization."""

from __future__ import annotations

import re
from typing import List, Optional


def normalized_map_partition_projection_sql(
    source_expr: str = "map_partition",
    alias: str = "map_partition",
) -> str:
    """Return the canonical DuckDB projection for silver map partition keys."""

    return (
        f"CAST(CASE WHEN {source_expr} = 0 THEN 1 "
        f"ELSE {source_expr} END AS BIGINT) AS {alias}"
    )


def normalize_map_partition_projection_exprs(
    source_columns: List[str],
    projection_exprs: Optional[List[str]] = None,
) -> Optional[List[str]]:
    """Replace raw map_partition projections with the canonical normalized form."""

    if "map_partition" not in source_columns:
        return projection_exprs

    if projection_exprs is None:
        return [
            "* EXCLUDE (map_partition)",
            normalized_map_partition_projection_sql(),
        ]

    return [_normalize_projection_expr(expr) for expr in projection_exprs]


def _normalize_projection_expr(expr: str) -> str:
    stripped = expr.strip()
    if stripped == normalized_map_partition_projection_sql():
        return expr

    if stripped.lower() == "map_partition":
        return normalized_map_partition_projection_sql()

    match = re.match(
        r"(?P<source>.+?)\s+AS\s+map_partition$",
        stripped,
        flags=re.IGNORECASE,
    )
    if match:
        return normalized_map_partition_projection_sql(
            match.group("source").strip(),
            "map_partition",
        )

    return expr
