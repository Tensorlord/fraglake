"""DuckDB silver map-name repair helpers."""

from __future__ import annotations

import ast
import json
import logging
import re
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import duckdb

from .config_loader import PipelineConfig
from .identity_resolution import resolve_configured_postgres_dsn
from .shared_package_path import ensure_shared_package_path

logger = logging.getLogger(__name__)

MAP_NAME_REPAIR_REFERENCE_TABLE = "_map_name_repair_reference"

_ALIAS_INPUTS = (
    "ancient",
    "anubis",
    "cache",
    "cobblestone",
    "dust",
    "inferno",
    "mirage",
    "nuke",
    "overpass",
    "train",
    "vertigo",
    "dust2",
    "dust_2",
    "dustii",
    "de_dust2",
    "de_ancient",
    "de_anubis",
    "de_cache",
    "de_cobblestone",
    "de_dust",
    "de_inferno",
    "de_mirage",
    "de_nuke",
    "de_overpass",
    "de_train",
    "de_vertigo",
)


def ensure_shared_map_package_path(
    shared_package_path_env: str = "CS_IDENTITY_PACKAGE_PATH",
) -> Optional[str]:
    """Add the cs_data_pipeline package root to sys.path when available.

    Resolution order: the ``shared_package_path_env`` environment variable
    (default ``CS_IDENTITY_PACKAGE_PATH``) first, then a parent-walk from this
    module's own file looking for the directory that holds the package (see
    :func:`silver.pipeline.shared_package_path.ensure_shared_package_path`).
    There is no hardcoded absolute-path fallback. If the layout differs from
    what the parent-walk expects, operators must set
    ``CS_IDENTITY_PACKAGE_PATH`` to the shared package root explicitly.
    Returns ``None`` when nothing resolves.

    Thin wrapper: the implementation now lives in
    :func:`silver.pipeline.shared_package_path.ensure_shared_package_path`. This
    module's ``__file__`` is passed through so the parent-walk anchors on
    ``map_name_repair.py`` exactly as before.
    """
    return ensure_shared_package_path(
        shared_package_path_env,
        module_file=__file__,
    )


def import_shared_canonicalize(config: Optional[PipelineConfig] = None):
    """Import the shared parser canonical map-name function."""
    cfg = getattr(config, "map_name_repair", None)
    env_name = getattr(cfg, "shared_package_path_env", "CS_IDENTITY_PACKAGE_PATH")
    ensure_shared_map_package_path(env_name)

    from cs_data_pipeline.utils.map_metadata import canonicalize_map_name

    return canonicalize_map_name


def canonical_map_case_sql(column_sql: str, config: Optional[PipelineConfig] = None) -> str:
    """Build a DuckDB CASE expression equivalent to shared canonical map rules."""
    canonicalize = import_shared_canonicalize(config)
    alias_pairs = [
        (_normalize_sql_token_input(alias), canonicalize(alias))
        for alias in _ALIAS_INPUTS
    ]
    alias_pairs = [(alias, canonical) for alias, canonical in alias_pairs if canonical]

    token_sql = (
        "trim(BOTH '_' FROM "
        "regexp_replace("
        "regexp_replace("
        f"regexp_replace(lower(trim(CAST({column_sql} AS VARCHAR))), '\\\\.dem$', ''), "
        "'[^a-z0-9_]+', '_', 'g'"
        "), '_+', '_', 'g'"
        ")"
        ")"
    )
    when_sql = "\n            ".join(
        f"WHEN {token_sql} = '{_sql_quote(alias)}' THEN '{_sql_quote(canonical)}'"
        for alias, canonical in alias_pairs
    )
    return f"""CASE
            {when_sql}
            ELSE NULL
        END"""


def expand_maps_played_rows(
    match_rows: Iterable[Tuple[Any, Any]],
    config: Optional[PipelineConfig] = None,
) -> List[Tuple[int, int, str, str]]:
    """Expand dim_matches maps_played into one canonical row per match/map."""
    canonicalize = import_shared_canonicalize(config)
    rows: List[Tuple[int, int, str, str]] = []
    for match_id_raw, maps_played in match_rows:
        try:
            match_id = int(match_id_raw)
        except (TypeError, ValueError):
            continue

        for index, raw_map_name in enumerate(_coerce_maps_played(maps_played), start=1):
            canonical = canonicalize(raw_map_name)
            if not canonical:
                continue
            rows.append((match_id, index, str(raw_map_name), canonical))
    return rows


def register_map_name_repair_reference(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    source_relation: str,
) -> Dict[str, Any]:
    """Register _map_name_repair_reference for match IDs present in source_relation."""
    cfg = getattr(config, "map_name_repair", None)
    stats: Dict[str, Any] = {
        "enabled": bool(getattr(cfg, "enabled", True)),
        "reference_table": MAP_NAME_REPAIR_REFERENCE_TABLE,
    }

    if not stats["enabled"]:
        _register_reference_rows(con, [])
        stats.update({"skipped": True, "reason": "disabled", "reference_rows": 0})
        return stats

    match_ids = _load_source_match_ids(con, source_relation)
    stats["source_match_ids"] = len(match_ids)
    if not match_ids:
        _register_reference_rows(con, [])
        stats.update({"skipped": True, "reason": "no_source_match_ids", "reference_rows": 0})
        return stats

    dsn, dsn_source = resolve_configured_postgres_dsn(cfg)
    if not dsn:
        _register_reference_rows(con, [])
        reason = dsn_source
        if bool(getattr(cfg, "strict", False)):
            raise RuntimeError(f"map_name_repair_failed:{reason}")
        stats.update({"skipped": True, "reason": reason, "reference_rows": 0})
        return stats

    try:
        match_rows = _fetch_match_maps_played(config, dsn, match_ids)
        repair_rows = expand_maps_played_rows(match_rows, config)
        _register_reference_rows(con, repair_rows)
        stats.update(
            {
                "skipped": False,
                "dsn_source": dsn_source,
                "matches_loaded": len(match_rows),
                "reference_rows": len(repair_rows),
            }
        )
        return stats
    except Exception as exc:
        _register_reference_rows(con, [])
        if bool(getattr(cfg, "strict", False)):
            raise RuntimeError(f"map_name_repair_failed:{exc}") from exc
        logger.warning("Skipping map_name repair reference load: %s", exc)
        stats.update({"skipped": True, "reason": f"load_failed:{exc}", "reference_rows": 0})
        return stats


def _load_source_match_ids(con: duckdb.DuckDBPyConnection, source_relation: str) -> List[int]:
    rows = con.execute(
        f"""
        SELECT DISTINCT CAST(match_id AS BIGINT) AS match_id
        FROM {source_relation}
        WHERE match_id IS NOT NULL
        ORDER BY match_id
        """
    ).fetchall()
    return [int(row[0]) for row in rows]


def _fetch_match_maps_played(
    config: PipelineConfig,
    dsn: str,
    match_ids: Sequence[int],
) -> List[Tuple[Any, Any]]:
    import psycopg2  # type: ignore

    schema = _safe_identifier(getattr(config.postgres, "schema", "hltv_metadata_bronze"))
    table = _safe_identifier(getattr(config.postgres, "match_table", "dim_matches"))

    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT hltv_match_id, maps_played
                FROM {schema}.{table}
                WHERE hltv_match_id = ANY(%s)
                """,
                (list(match_ids),),
            )
            return list(cur.fetchall())
    finally:
        conn.close()


def _register_reference_rows(
    con: duckdb.DuckDBPyConnection,
    rows: Sequence[Tuple[int, int, str, str]],
) -> None:
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE {MAP_NAME_REPAIR_REFERENCE_TABLE} (
            match_id BIGINT,
            map_partition BIGINT,
            hltv_map_name VARCHAR,
            canonical_map_name VARCHAR
        )
        """
    )
    if rows:
        con.executemany(
            f"INSERT INTO {MAP_NAME_REPAIR_REFERENCE_TABLE} VALUES (?, ?, ?, ?)",
            list(rows),
        )


def _coerce_maps_played(maps_played: Any) -> Iterable[Any]:
    if maps_played is None:
        return []

    if isinstance(maps_played, str):
        text = maps_played.strip()
        if not text:
            return []
        parsed = _parse_maps_played_string(text)
        return parsed if parsed is not None else [text]

    if isinstance(maps_played, Sequence):
        return list(maps_played)

    return []


def _parse_maps_played_string(text: str) -> Optional[List[Any]]:
    if text.startswith("["):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            try:
                parsed = ast.literal_eval(text)
            except (SyntaxError, ValueError):
                parsed = None
        if isinstance(parsed, list):
            return parsed

    if text.startswith("{") and text.endswith("}"):
        inner = text[1:-1].strip()
        if not inner:
            return []
        return [part.strip().strip('"').strip("'") for part in inner.split(",")]

    if "," in text:
        return [part.strip().strip('"').strip("'") for part in text.split(",")]

    return None


def _normalize_sql_token_input(value: str) -> str:
    text = str(value).strip().lower()
    text = re.sub(r"\.dem$", "", text)
    text = re.sub(r"[^a-z0-9_]+", "_", text)
    text = re.sub(r"_+", "_", text).strip("_")
    return text


def _safe_identifier(value: str) -> str:
    text = str(value or "").strip()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", text):
        raise ValueError(f"unsafe postgres identifier:{value!r}")
    return text


def _sql_quote(value: str) -> str:
    return value.replace("'", "''")
