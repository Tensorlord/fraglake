"""DuckDB adapter for shared CS2 identity resolution."""

from __future__ import annotations

import importlib
import logging
import os
from dataclasses import dataclass
from numbers import Number

# NOTE: ``Path`` is retained (though this module no longer uses it directly
# since the package-path resolver body moved to shared_package_path)
# because test_identity_package_path_resolver.py monkeypatches
# ``identity_resolution.Path.exists`` — i.e. it depends on this module exposing
# ``Path`` as ``pathlib.Path``. Do not drop this import.
from pathlib import Path  # noqa: F401  (kept for test monkeypatch; see note above)
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import duckdb
import pyarrow as pa

from . import window_sources
from .config_loader import PipelineConfig
from .duckdb_partition_normalization import normalize_map_partition_projection_exprs
from .retry_utils import retry_with_backoff
from .shared_package_path import ensure_shared_package_path
from .steam_id_map_repair import (
    create_steam_id_repaired_view,
    register_map_steam_id_repair_lookup,
    repair_summary,
)

logger = logging.getLogger(__name__)

STEAM_ID_REFERENCE_ENTITY = "player_states"
STEAM_ID_REFERENCE_TABLE = "_identity_steam_id_reference"

PLAYER_IDENTITY_MAP_TABLE = "_identity_player_map"
TEAM_IDENTITY_MAP_TABLE = "_identity_team_alias_map"
# What the resolver was given: one row per observed Steam ID of a map.
IDENTITY_OBSERVATIONS_TABLE = "_identity_observations"
# In an event relation that was grouped before it was handed over: how many silver rows a row stands for.
EVIDENCE_ROW_COUNT_COLUMN = "identity_row_count"

PLAYER_IDENTITY_ROLE_MAPPINGS: Dict[str, Tuple[Tuple[str, str], ...]] = {
    "bomb_events": (("player_steam_id", "player_hltv_id"),),
    "bomb_defuses": (("player_steam_id", "player_hltv_id"),),
    "bomb_pickup_drop_events": (("player_steam_id", "player_hltv_id"),),
    "bomb_plant_events": (("player_steam_id", "player_hltv_id"),),
    "economy_events": (("player_steam_id", "player_hltv_id"),),
    "kill_events": (
        ("killer_steam_id", "killer_hltv_id"),
        ("victim_steam_id", "victim_hltv_id"),
        ("assister_steam_id", "assister_hltv_id"),
    ),
    "damage_events": (
        ("attacker_steam_id", "attacker_hltv_id"),
        ("victim_steam_id", "victim_hltv_id"),
    ),
    "flash_events": (
        ("flasher_steam_id", "flasher_hltv_id"),
        ("flashed_steam_id", "flashed_hltv_id"),
    ),
    "grenade_events": (("thrower_steam_id", "thrower_hltv_id"),),
    "player_event_states": (("steam_id_64", "player_hltv_id"),),
    "player_states": (("steam_id_64", "player_hltv_id"),),
    "weapon_fire_events": (("shooter_steam_id", "shooter_hltv_id"),),
}


@dataclass(frozen=True)
class SharedIdentityApi:
    DOMINANT_CLAN_MIN_RATIO_TO_SECOND: Any
    DOMINANT_CLAN_MIN_ROUND_NUM: Any
    DOMINANT_CLAN_MIN_ROWS: Any
    DOMINANT_CLAN_MIN_SHARE: Any
    EVENT_ROLE_IDENTITY_SOURCES: Any
    ExpectedPlayer: Any
    ExpectedTeam: Any
    IdentityResolver: Any
    ManualPlayerOverride: Any
    ManualTeamOverride: Any
    MatchIdentityContext: Any
    ObservedPlayer: Any
    ObservedTeam: Any
    PostgresIdentityRepository: Any
    event_role_source_table_names: Any
    normalize_clan_evidence_key: Any
    normalize_clan_evidence_key_sql: Any
    normalize_clan_name_sql: Any
    normalize_team_alias: Any
    normalize_team_alias_sql: Any
    select_dominant_clan_name: Any


def ensure_shared_identity_package_path(
    shared_package_path_env: str = "CS_IDENTITY_PACKAGE_PATH",
) -> Optional[str]:
    """Add the shared resolver package root to sys.path when it is available.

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
    ``identity_resolution.py`` exactly as before.
    """

    return ensure_shared_package_path(
        shared_package_path_env,
        module_file=__file__,
    )


def import_shared_identity_api(config: Optional[PipelineConfig] = None) -> SharedIdentityApi:
    cfg = getattr(config, "identity_resolution", None)
    env_name = getattr(cfg, "shared_package_path_env", "CS_IDENTITY_PACKAGE_PATH")
    ensure_shared_identity_package_path(env_name)
    module = importlib.import_module("cs_data_pipeline.identity_resolution")
    return SharedIdentityApi(
        DOMINANT_CLAN_MIN_RATIO_TO_SECOND=module.DOMINANT_CLAN_MIN_RATIO_TO_SECOND,
        DOMINANT_CLAN_MIN_ROUND_NUM=module.DOMINANT_CLAN_MIN_ROUND_NUM,
        DOMINANT_CLAN_MIN_ROWS=module.DOMINANT_CLAN_MIN_ROWS,
        DOMINANT_CLAN_MIN_SHARE=module.DOMINANT_CLAN_MIN_SHARE,
        EVENT_ROLE_IDENTITY_SOURCES=module.EVENT_ROLE_IDENTITY_SOURCES,
        ExpectedPlayer=module.ExpectedPlayer,
        ExpectedTeam=module.ExpectedTeam,
        IdentityResolver=module.IdentityResolver,
        ManualPlayerOverride=module.ManualPlayerOverride,
        ManualTeamOverride=module.ManualTeamOverride,
        MatchIdentityContext=module.MatchIdentityContext,
        ObservedPlayer=module.ObservedPlayer,
        ObservedTeam=module.ObservedTeam,
        PostgresIdentityRepository=module.PostgresIdentityRepository,
        event_role_source_table_names=module.event_role_source_table_names,
        normalize_clan_evidence_key=module.normalize_clan_evidence_key,
        normalize_clan_evidence_key_sql=module.normalize_clan_evidence_key_sql,
        normalize_clan_name_sql=module.normalize_clan_name_sql,
        normalize_team_alias=module.normalize_team_alias,
        normalize_team_alias_sql=module.normalize_team_alias_sql,
        select_dominant_clan_name=module.select_dominant_clan_name,
    )


def resolve_configured_postgres_dsn(
    cfg: Any,
    *,
    default_env: str = "IDENTITY_RESOLUTION_POSTGRES_DSN",
) -> Tuple[Optional[str], str]:
    """Resolve a Postgres DSN from config first, then the legacy environment var."""

    configured_dsn = str(getattr(cfg, "postgres_dsn", "") or "").strip()
    if configured_dsn:
        return configured_dsn, "config"

    dsn_env = getattr(cfg, "postgres_dsn_env", default_env)
    env_dsn = os.getenv(dsn_env, "").strip()
    if env_dsn:
        return env_dsn, f"env:{dsn_env}"

    return None, f"missing_dsn:{dsn_env}"


def identity_team_alias_normalize_sql(column_sql: str) -> str:
    """DuckDB SQL equivalent of shared normalize_team_alias().

    The expression is built by the shared package from the same constants the
    Python normaliser uses (``normalize_team_alias_sql``), so the two cannot
    drift in their rules. Engine-level differences are pinned by
    tests/test_team_alias_normalizer_parity.py.
    """
    return import_shared_identity_api().normalize_team_alias_sql(column_sql)


def identity_clan_evidence_normalize_sql(column_sql: str) -> str:
    """DuckDB SQL equivalent of shared normalize_clan_evidence_key()."""

    return import_shared_identity_api().normalize_clan_evidence_key_sql(column_sql)


def identity_clan_name_normalize_sql(
    column_sql: str, config: Optional[PipelineConfig] = None
) -> str:
    """DuckDB SQL of the shared clan name rule, for the relabel and stamping votes.

    Unlike the evidence key, NULL stays NULL and placeholder words stay names.
    """
    return import_shared_identity_api(config).normalize_clan_name_sql(column_sql)


def build_identity_repository(
    config: PipelineConfig,
    *,
    read_only: bool = False,
) -> Tuple[Optional[Any], Dict[str, Any]]:
    """Build the shared PostgresIdentityRepository from a DSN env var.

    ``read_only``: for a caller that must write nothing to the identity database. The schema is not applied and
    every connection is a read-only session, so the server refuses a write.
    """

    cfg = config.identity_resolution
    stats: Dict[str, Any] = {"enabled": bool(cfg.enabled)}
    if not cfg.enabled:
        stats.update({"skipped": True, "reason": "disabled"})
        return None, stats

    dsn, dsn_source = resolve_configured_postgres_dsn(cfg)
    if not dsn:
        stats.update(
            {
                "skipped": True,
                "reason": dsn_source,
            }
        )
        return None, stats

    api = import_shared_identity_api(config)
    try:
        import psycopg2  # type: ignore
    except Exception as exc:
        stats.update({"skipped": True, "reason": f"missing_psycopg2:{exc}"})
        return None, stats

    # Bounded retry/backoff around psycopg2.connect so a transient
    # OperationalError (momentary DB unavailability) is retried instead of
    # aborting identity resolution. connect() is side-effect-free (opens a fresh
    # connection), so retrying is idempotent; happy path is an identical pass-through.
    @retry_with_backoff()
    def _connect() -> Any:
        connection = psycopg2.connect(dsn)
        if read_only:
            connection.set_session(readonly=True)
        return connection

    repository = api.PostgresIdentityRepository(_connect)
    if not read_only:
        repository.ensure_schema()
    stats.update({"skipped": False, "repository": "postgres", "dsn_source": dsn_source})
    return repository, stats


def _sql_quote(value: str) -> str:
    return value.replace("'", "''")


def _normalize_s3_path(path: str) -> str:
    return path.replace("s3a://", "s3://")


def _build_date_window_where(
    match_date_start: Optional[str],
    match_date_end: Optional[str],
) -> str:
    clauses: List[str] = []
    # NOTE: do NOT wrap match_date in CAST(... AS VARCHAR). match_date is the
    # Delta partition column (type DATE); casting the *column* defeats partition
    # pruning, so delta_scan HEADs every file across all partitions instead of
    # only the requested window — a HEAD storm that exhausts the MinIO/httpfs
    # connection ("Could not connect to server"). Comparing the bare column to a
    # quoted ISO literal prunes correctly whether match_date is DATE or VARCHAR
    # (ISO dates sort lexically == chronologically).
    if match_date_start:
        clauses.append(f"match_date >= '{_sql_quote(match_date_start)}'")
    if match_date_end:
        clauses.append(f"match_date <= '{_sql_quote(match_date_end)}'")
    return " AND ".join(clauses)


def _create_bronze_source_view(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    entity_name: str,
    view_name: str,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
) -> str:
    path = _normalize_s3_path(config.get_bronze_table_path(entity_name))
    # The window's rows of the table read for this run, when the run has them; else the lake.
    relation = (
        window_sources.source_relation(con, path, match_date_start, match_date_end)
        if window_sources.is_active(con, match_date_start, match_date_end)
        and window_sources.is_bronze_path(config.bronze.base_path, path)
        else None
    )
    scan = relation if relation is not None else f"delta_scan('{_sql_quote(path)}')"
    rows = con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
    source_columns = [str(row[0]) for row in rows]
    projection_exprs = normalize_map_partition_projection_exprs(source_columns)
    select_body = ",\n    ".join(projection_exprs) if projection_exprs else "*"
    where_sql = _build_date_window_where(match_date_start, match_date_end)
    where_clause = f"\nWHERE {where_sql}" if where_sql else ""
    con.execute(
        f"""
CREATE OR REPLACE TEMP VIEW {view_name} AS
SELECT
    {select_body}
FROM {scan}{where_clause}
""".strip()
    )
    return view_name


def _relation_columns(
    con: duckdb.DuckDBPyConnection,
    relation: str,
) -> set[str]:
    rows = con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    return {str(row[0]) for row in rows}


def _available_event_role_sources(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    api: SharedIdentityApi,
    columns_by_relation: Dict[str, set[str]],
) -> List[Any]:
    """The event-role sources whose columns the relations have; ``columns_by_relation`` gets what was described."""
    available_sources: List[Any] = []
    for source in api.EVENT_ROLE_IDENTITY_SOURCES:
        relation = event_relations.get(source.table_name)
        if not relation:
            continue
        try:
            if relation not in columns_by_relation:
                columns_by_relation[relation] = _relation_columns(con, relation)
            relation_columns = columns_by_relation[relation]
        except Exception as exc:
            logger.warning(
                "Identity event source %s unavailable for relation %s: %s",
                source.table_name,
                relation,
                exc,
            )
            continue

        required_columns = {
            "match_id",
            "map_partition",
            "round_num",
            source.steam_id_column,
            source.player_name_column,
            source.clan_name_column,
        }
        if required_columns.issubset(relation_columns):
            available_sources.append(source)
        else:
            logger.debug(
                "Skipping identity role source %s.%s; missing columns: %s",
                source.table_name,
                source.source_role,
                sorted(required_columns - relation_columns),
            )
    return available_sources


def _build_event_role_evidence_cte_sql(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    api: SharedIdentityApi,
    require_clan: bool = True,
) -> Optional[str]:
    clan_filter = (
        """
              AND role_values.clan_name_value IS NOT NULL
              AND trim(CAST(role_values.clan_name_value AS VARCHAR)) <> ''"""
        if require_clan
        else ""
    )
    source_selects: List[str] = []
    sources_by_table: Dict[Tuple[str, str], List[Any]] = {}
    columns_by_relation: Dict[str, set[str]] = {}
    for source in _available_event_role_sources(con, event_relations, api, columns_by_relation):
        sources_by_table.setdefault(
            (source.table_name, event_relations[source.table_name]),
            [],
        ).append(source)

    for (table_name, relation), sources in sources_by_table.items():
        role_values = ",\n                ".join(
            (
                f"('{_sql_quote(source.source_role)}', "
                f"{source.steam_id_column}, "
                f"{source.player_name_column}, "
                f"{source.clan_name_column})"
            )
            for source in sources
        )
        row_count = (
            f"CAST(SUM(src.{EVIDENCE_ROW_COUNT_COLUMN}) AS BIGINT)"
            if EVIDENCE_ROW_COUNT_COLUMN in columns_by_relation[relation]
            else "COUNT(*)"
        )
        # Pre-aggregate per source scan: apply the row-local eligibility filters
        # (round_num gate, non-null/non-zero steam id, non-empty name/clan) BEFORE
        # grouping, then collapse to one row per evidence key with COUNT(*) AS cnt.
        # DuckDB streams a partial hash-agg off each delta scan so the raw event-role
        # rows never materialise. The group key carries every column any downstream
        # step DISTINCTs/groups on (player_name, clan_name, source_table); round_num
        # is filtered per-row here and is not needed past the eligibility gate, and
        # source_role is unused downstream so it is dropped from the key.
        source_selects.append(
            f"""
            SELECT
                src.match_id AS match_id,
                src.map_partition AS map_partition,
                TRY_CAST(role_values.steam_id_value AS BIGINT) AS steam_id_64,
                CAST(role_values.player_name_value AS VARCHAR) AS player_name,
                CAST(role_values.clan_name_value AS VARCHAR) AS clan_name,
                '{_sql_quote(table_name)}' AS source_table,
                {row_count} AS cnt
            FROM {relation} AS src
            CROSS JOIN LATERAL (
                VALUES
                {role_values}
            ) AS role_values(
                source_role,
                steam_id_value,
                player_name_value,
                clan_name_value
            )
            WHERE src.match_id IS NOT NULL
              AND src.map_partition IS NOT NULL
              AND TRY_CAST(src.round_num AS BIGINT) > {int(api.DOMINANT_CLAN_MIN_ROUND_NUM)}
              AND TRY_CAST(role_values.steam_id_value AS BIGINT) IS NOT NULL
              AND TRY_CAST(role_values.steam_id_value AS BIGINT) <> 0
              AND role_values.player_name_value IS NOT NULL
              AND trim(CAST(role_values.player_name_value AS VARCHAR)) <> ''{clan_filter}
            GROUP BY 1, 2, 3, 4, 5, 6
            """
        )

    if not source_selects:
        return None

    # event_role_rows is already grouped per source; re-aggregate across sources so a
    # key appearing in multiple source tables collapses to a single cnt. Downstream
    # COUNT(*) over event-role rows becomes SUM(cnt).
    return f"""
event_role_rows AS (
    {' UNION ALL '.join(source_selects)}
),
eligible_event_role_rows AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        player_name,
        clan_name,
        source_table,
        SUM(cnt) AS cnt
    FROM event_role_rows
    GROUP BY 1, 2, 3, 4, 5, 6
)
""".strip()


def _event_relation_stats(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    api: SharedIdentityApi,
) -> Dict[str, Any]:
    configured_sources = sorted(api.event_role_source_table_names())
    source_stats: Dict[str, Any] = {}
    for table_name, relation in sorted(event_relations.items()):
        stats: Dict[str, Any] = {"relation": relation}
        try:
            columns = _relation_columns(con, relation)
            stats["rows"] = int(
                con.execute(f"SELECT COUNT(*) FROM {relation}").fetchone()[0] or 0
            )
            if {"match_id", "map_partition"}.issubset(columns):
                stats["distinct_maps"] = int(
                    con.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM (
                            SELECT DISTINCT match_id, map_partition
                            FROM {relation}
                            WHERE match_id IS NOT NULL
                              AND map_partition IS NOT NULL
                        ) AS maps
                        """
                    ).fetchone()[0]
                    or 0
                )
            else:
                stats["distinct_maps"] = None
                stats["warning"] = "missing_match_map_columns"
        except Exception as exc:
            stats["error"] = str(exc)
        source_stats[table_name] = stats

    return {
        "configured_event_role_sources": configured_sources,
        "event_role_sources": sorted(event_relations),
        "event_role_missing_sources": sorted(
            set(configured_sources) - set(event_relations)
        ),
        "event_role_source_stats": source_stats,
    }


def _dominant_clan_cte_sql(api: SharedIdentityApi) -> str:
    min_rows = int(api.DOMINANT_CLAN_MIN_ROWS)
    min_share = float(api.DOMINANT_CLAN_MIN_SHARE)
    min_ratio = float(api.DOMINANT_CLAN_MIN_RATIO_TO_SECOND)
    return f"""
normalized_event_role_rows AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        {identity_clan_evidence_normalize_sql("clan_name")} AS normalized_clan,
        clan_name AS raw_clan_name,
        cnt
    FROM eligible_event_role_rows
),
raw_clan_counts AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        normalized_clan,
        raw_clan_name,
        SUM(cnt) AS raw_rows
    FROM normalized_event_role_rows
    WHERE normalized_clan <> ''
    GROUP BY 1, 2, 3, 4, 5
),
normalized_clan_counts AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        normalized_clan,
        SUM(raw_rows) AS clan_rows
    FROM raw_clan_counts
    GROUP BY 1, 2, 3, 4
),
raw_clan_ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, map_partition, steam_id_64, normalized_clan
            ORDER BY raw_rows DESC, raw_clan_name ASC
        ) AS raw_rank
    FROM raw_clan_counts
),
ranked_clans AS (
    SELECT
        counts.match_id,
        counts.map_partition,
        counts.steam_id_64,
        counts.normalized_clan,
        counts.clan_rows,
        raw.raw_clan_name,
        SUM(counts.clan_rows) OVER (
            PARTITION BY counts.match_id, counts.map_partition, counts.steam_id_64
        ) AS total_rows,
        ROW_NUMBER() OVER (
            PARTITION BY counts.match_id, counts.map_partition, counts.steam_id_64
            ORDER BY counts.clan_rows DESC, counts.normalized_clan ASC
        ) AS clan_rank,
        LEAD(counts.clan_rows) OVER (
            PARTITION BY counts.match_id, counts.map_partition, counts.steam_id_64
            ORDER BY counts.clan_rows DESC, counts.normalized_clan ASC
        ) AS second_count
    FROM normalized_clan_counts AS counts
    INNER JOIN raw_clan_ranked AS raw
        ON counts.match_id = raw.match_id
       AND counts.map_partition = raw.map_partition
       AND counts.steam_id_64 = raw.steam_id_64
       AND counts.normalized_clan = raw.normalized_clan
       AND raw.raw_rank = 1
),
accepted_clans AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        raw_clan_name,
        clan_rows,
        total_rows,
        second_count,
        CAST(clan_rows AS DOUBLE) / NULLIF(total_rows, 0) AS top_share,
        true AS accepted
    FROM ranked_clans
    WHERE clan_rank = 1
      AND clan_rows >= {min_rows}
      AND CAST(clan_rows AS DOUBLE) / NULLIF(total_rows, 0) >= {min_share}
      AND (second_count IS NULL OR clan_rows >= {min_ratio} * second_count)
),
top_clans AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        raw_clan_name,
        clan_rows,
        total_rows,
        second_count,
        CAST(clan_rows AS DOUBLE) / NULLIF(total_rows, 0) AS top_share,
        clan_rows >= {min_rows}
            AND CAST(clan_rows AS DOUBLE) / NULLIF(total_rows, 0) >= {min_share}
            AND (second_count IS NULL OR clan_rows >= {min_ratio} * second_count)
            AS accepted
    FROM ranked_clans
    WHERE clan_rank = 1
),
source_tables AS (
    SELECT
        match_id,
        map_partition,
        steam_id_64,
        list(DISTINCT source_table) AS source_tables
    FROM eligible_event_role_rows
    GROUP BY 1, 2, 3
)
""".strip()


def _dominant_clan_evidence_dict(
    *,
    accepted: bool,
    selected_clan: Any,
    top_clan: Any,
    total_count: Any,
    top_count: Any,
    second_count: Any,
    top_share: Any,
    source_tables: Any,
    api: SharedIdentityApi,
) -> Dict[str, Any]:
    selected_text = str(selected_clan) if selected_clan else None
    top_text = str(top_clan) if top_clan else None
    return {
        "accepted": accepted,
        "selected_clan": selected_text if accepted else None,
        "selected_clan_normalized": (
            api.normalize_clan_evidence_key(selected_text)
            if accepted and selected_text
            else None
        ),
        "top_clan": top_text,
        "top_clan_normalized": (
            api.normalize_clan_evidence_key(top_text) if top_text else None
        ),
        "total_count": int(total_count or 0),
        "top_count": int(top_count or 0),
        "second_count": int(second_count) if second_count is not None else None,
        "top_share": round(float(top_share or 0.0), 6),
        "source_tables": tuple(str(value) for value in (source_tables or []) if value),
        "thresholds": {
            "min_rows": int(api.DOMINANT_CLAN_MIN_ROWS),
            "min_share": float(api.DOMINANT_CLAN_MIN_SHARE),
            "min_ratio_to_second": float(api.DOMINANT_CLAN_MIN_RATIO_TO_SECOND),
            "min_round_num_exclusive": int(api.DOMINANT_CLAN_MIN_ROUND_NUM),
        },
    }


def collect_observed_players(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    api: Optional[SharedIdentityApi] = None,
) -> Dict[Tuple[int, int], List[Any]]:
    """Group observed players by match/map using event-role aliases and dominant clans."""

    api = api or import_shared_identity_api()
    evidence_cte_sql = _build_event_role_evidence_cte_sql(con, event_relations, api)
    if evidence_cte_sql is None:
        return {}

    rows = con.execute(
        f"""
WITH
{evidence_cte_sql},
{_dominant_clan_cte_sql(api)},
aliases AS (
SELECT
    match_id,
    map_partition,
    steam_id_64,
    list(DISTINCT player_name) FILTER (
        WHERE player_name IS NOT NULL AND trim(CAST(player_name AS VARCHAR)) <> ''
    ) AS aliases
FROM eligible_event_role_rows
GROUP BY 1, 2, 3
)
SELECT
    aliases.match_id,
    aliases.map_partition,
    aliases.steam_id_64,
    aliases.aliases AS aliases,
    accepted_clans.raw_clan_name AS dominant_clan_name,
    top_clans.raw_clan_name AS top_clan_name,
    top_clans.clan_rows AS top_count,
    top_clans.second_count,
    top_clans.total_rows,
    top_clans.top_share,
    COALESCE(top_clans.accepted, false) AS dominant_clan_accepted,
    source_tables.source_tables
FROM aliases
LEFT JOIN accepted_clans
    ON aliases.match_id = accepted_clans.match_id
   AND aliases.map_partition = accepted_clans.map_partition
   AND aliases.steam_id_64 = accepted_clans.steam_id_64
LEFT JOIN top_clans
    ON aliases.match_id = top_clans.match_id
   AND aliases.map_partition = top_clans.map_partition
   AND aliases.steam_id_64 = top_clans.steam_id_64
LEFT JOIN source_tables
    ON aliases.match_id = source_tables.match_id
   AND aliases.map_partition = source_tables.map_partition
   AND aliases.steam_id_64 = source_tables.steam_id_64
ORDER BY 1, 2, 3
"""
    ).fetchall()

    grouped: Dict[Tuple[int, int], List[Any]] = {}
    for (
        match_id,
        map_partition,
        steam_id_64,
        aliases,
        dominant_clan_name,
        top_clan_name,
        top_count,
        second_count,
        total_rows,
        top_share,
        dominant_clan_accepted,
        source_tables,
    ) in rows:
        key = (int(match_id), int(map_partition))
        dominant_evidence = _dominant_clan_evidence_dict(
            accepted=bool(dominant_clan_accepted),
            selected_clan=dominant_clan_name,
            top_clan=top_clan_name,
            total_count=total_rows,
            top_count=top_count,
            second_count=second_count,
            top_share=top_share,
            source_tables=source_tables,
            api=api,
        )
        grouped.setdefault(key, []).append(
            api.ObservedPlayer(
                steam_id_64=str(steam_id_64),
                aliases=tuple(str(alias) for alias in (aliases or []) if alias),
                clan_names=(str(dominant_clan_name),) if dominant_clan_name else (),
                evidence={"dominant_clan": dominant_evidence},
            )
        )
    return grouped


def collect_clanless_players(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    covered_keys: Iterable[Tuple[int, int]],
    api: Optional[SharedIdentityApi] = None,
) -> Dict[Tuple[int, int], List[Any]]:
    """Observed players of maps that carry no clan evidence at all.

    The main collection needs a non-blank clan on the same event row, so a map
    whose clans are blank would get no identity run and no audit row. Such a
    map is still resolved from player names and roster alone (no team context,
    no observed teams); `covered_keys` are the maps the main collection found.
    """

    api = api or import_shared_identity_api()
    evidence_cte_sql = _build_event_role_evidence_cte_sql(
        con, event_relations, api, require_clan=False
    )
    if evidence_cte_sql is None:
        return {}
    covered = set(covered_keys)
    rows = con.execute(
        f"""
WITH
{evidence_cte_sql}
SELECT
    match_id,
    map_partition,
    steam_id_64,
    list(DISTINCT player_name) AS aliases
FROM eligible_event_role_rows
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""
    ).fetchall()
    grouped: Dict[Tuple[int, int], List[Any]] = {}
    for match_id, map_partition, steam_id_64, aliases in rows:
        key = (int(match_id), int(map_partition))
        if key in covered:
            continue
        grouped.setdefault(key, []).append(
            api.ObservedPlayer(
                steam_id_64=str(steam_id_64),
                aliases=tuple(str(alias) for alias in (aliases or []) if alias),
                clan_names=(),
                evidence={"clan_evidence": "none"},
            )
        )
    return grouped


def collect_observed_teams_from_players(
    observed_players: Mapping[Tuple[int, int], Sequence[Any]],
    api: Optional[SharedIdentityApi] = None,
) -> Dict[Tuple[int, int], List[Any]]:
    """Collect team aliases from accepted dominant player clans."""

    api = api or import_shared_identity_api()
    grouped_by_raw: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for key, players in observed_players.items():
        for player in players:
            for raw_name in getattr(player, "clan_names", ()) or ():
                raw_name_str = str(raw_name)
                if not api.normalize_team_alias(raw_name_str):
                    continue
                grouped_by_raw.setdefault(key, {}).setdefault(
                    raw_name_str,
                    api.ObservedTeam(raw_name=raw_name_str),
                )

    return {
        key: list(raw_teams.values())
        for key, raw_teams in grouped_by_raw.items()
    }


def collect_observed_teams(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    api: Optional[SharedIdentityApi] = None,
) -> Dict[Tuple[int, int], List[Any]]:
    """Collect team aliases from dominant clans in event-role evidence."""

    api = api or import_shared_identity_api()
    observed_players = collect_observed_players(con, event_relations, api=api)
    return collect_observed_teams_from_players(observed_players, api=api)


def _arrow_table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    columns = {}
    for field in schema:
        values = [row.get(field.name) for row in rows]
        columns[field.name] = pa.array(values, type=field.type)
    return pa.table(columns, schema=schema)


def register_identity_map_tables(
    con: duckdb.DuckDBPyConnection,
    player_rows: Sequence[Mapping[str, Any]],
    team_rows: Sequence[Mapping[str, Any]],
) -> None:
    """Register resolved identity maps as DuckDB temp tables."""

    player_schema = pa.schema(
        [
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("steam_id_64", pa.int64()),
            ("hltv_player_id", pa.int32()),
            ("hltv_team_id", pa.int32()),
            ("canonical_nickname", pa.string()),
            ("status", pa.string()),
            ("method", pa.string()),
            ("score", pa.float64()),
        ]
    )
    team_schema = pa.schema(
        [
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("raw_name_normalized", pa.string()),
            ("hltv_team_id", pa.int32()),
            ("canonical_team_name", pa.string()),
            ("status", pa.string()),
            ("method", pa.string()),
            ("score", pa.float64()),
        ]
    )

    for table_name, source_name, rows, schema in (
        (
            PLAYER_IDENTITY_MAP_TABLE,
            "_identity_player_map_source",
            player_rows,
            player_schema,
        ),
        (
            TEAM_IDENTITY_MAP_TABLE,
            "_identity_team_alias_map_source",
            team_rows,
            team_schema,
        ),
    ):
        try:
            con.unregister(source_name)
        except Exception:
            pass
        con.register(source_name, _arrow_table_from_rows(rows, schema))
        con.execute(f"DROP TABLE IF EXISTS {table_name}")
        if table_name == PLAYER_IDENTITY_MAP_TABLE:
            con.execute(
                f"""
CREATE TEMP TABLE {table_name} AS
SELECT *
FROM {source_name}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY match_id, map_partition, steam_id_64
    ORDER BY hltv_player_id IS NULL, score DESC
) = 1
""".strip()
            )
        else:
            con.execute(
                f"""
CREATE TEMP TABLE {table_name} AS
SELECT *
FROM {source_name}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY match_id, map_partition, raw_name_normalized
    ORDER BY hltv_team_id IS NULL, score DESC
) = 1
""".strip()
            )
        con.unregister(source_name)


def register_identity_observations(
    con: duckdb.DuckDBPyConnection,
    observed_players: Mapping[Tuple[int, int], Sequence[Any]],
    map_names: Mapping[Tuple[int, int], str],
) -> None:
    """Register the observed players of every map, with its map name, as a DuckDB temp table."""

    schema = pa.schema(
        [
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("steam_id_64", pa.int64()),
            ("aliases", pa.list_(pa.string())),
            ("clan_names", pa.list_(pa.string())),
            ("map_name", pa.string()),
        ]
    )
    rows = [
        {
            "match_id": key[0],
            "map_partition": key[1],
            "steam_id_64": int(player.steam_id_64),
            "aliases": list(player.aliases),
            "clan_names": list(player.clan_names),
            "map_name": map_names.get(key),
        }
        for key, players in sorted(observed_players.items())
        for player in players
    ]
    source_name = "_identity_observations_source"
    con.register(source_name, _arrow_table_from_rows(rows, schema))
    con.execute(f"CREATE OR REPLACE TEMP TABLE {IDENTITY_OBSERVATIONS_TABLE} AS SELECT * FROM {source_name}")
    con.unregister(source_name)


def drop_identity_map_tables(con: duckdb.DuckDBPyConnection) -> None:
    for table_name in (PLAYER_IDENTITY_MAP_TABLE, TEAM_IDENTITY_MAP_TABLE, IDENTITY_OBSERVATIONS_TABLE):
        try:
            con.execute(f"DROP TABLE IF EXISTS {table_name}")
        except Exception:
            logger.debug("Failed to drop identity temp table %s", table_name, exc_info=True)


def _result_to_map_rows(
    match_id: int,
    map_partition: int,
    result: Any,
    normalize_team_alias: Any,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    player_rows: List[Dict[str, Any]] = []
    team_rows: List[Dict[str, Any]] = []
    for resolution in result.player_resolutions:
        try:
            steam_id = int(resolution.steam_id_64)
        except (TypeError, ValueError):
            continue
        player_rows.append(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "steam_id_64": steam_id,
                "hltv_player_id": resolution.hltv_player_id,
                "hltv_team_id": resolution.hltv_team_id,
                "canonical_nickname": resolution.canonical_nickname,
                "status": resolution.status,
                "method": resolution.method,
                "score": float(resolution.score or 0.0),
            }
        )
    for resolution in result.team_resolutions:
        team_rows.append(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "raw_name_normalized": normalize_team_alias(resolution.raw_name),
                "hltv_team_id": resolution.hltv_team_id,
                "canonical_team_name": resolution.canonical_name,
                "status": resolution.status,
                "method": resolution.method,
                "score": float(resolution.score or 0.0),
            }
        )
    return player_rows, team_rows


def collect_map_names(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    keys: Sequence[Tuple[int, int]],
) -> Dict[Tuple[int, int], str]:
    """Return the demo map name of each (match, map partition) key.

    The HLTV roster of a map is matched by map name, so the repository needs the
    name the demo carries. Relations are read in name order until every key has
    one; a key without a name is simply absent from the result.
    """

    wanted = set(keys)
    names: Dict[Tuple[int, int], str] = {}
    for _table_name, relation in sorted(event_relations.items()):
        if wanted.issubset(names):
            break
        try:
            if not {"match_id", "map_partition", "map_name"}.issubset(
                _relation_columns(con, relation)
            ):
                continue
            rows = con.execute(
                f"""
                SELECT DISTINCT
                    CAST(match_id AS BIGINT),
                    CAST(map_partition AS BIGINT),
                    lower(trim(CAST(map_name AS VARCHAR)))
                FROM {relation}
                WHERE match_id IS NOT NULL
                  AND map_partition IS NOT NULL
                  AND map_name IS NOT NULL
                  AND trim(CAST(map_name AS VARCHAR)) <> ''
                ORDER BY 1, 2, 3
                """
            ).fetchall()
        except Exception as exc:
            logger.warning("Map names unavailable from %s: %s", relation, exc)
            continue
        for match_id, map_partition, map_name in rows:
            key = (int(match_id), int(map_partition))
            if key in wanted:
                names.setdefault(key, str(map_name))
    return names


def identity_must_succeed(cfg: Any) -> bool:
    """Whether a run fails rather than continue with partial or no identity results.

    Strict mode asks for it, and so does deferral: a match nobody judged must not be published unmarked.
    """

    return bool(cfg.strict) or getattr(cfg, "defer_unresolved_matches", None) is True


def _collect_map_observations(
    con: duckdb.DuckDBPyConnection,
    event_relations: Mapping[str, str],
    api: SharedIdentityApi,
) -> Tuple[Dict[Tuple[int, int], List[Any]], Dict[Tuple[int, int], List[Any]], int]:
    """Observed players and teams of every map, and the number of maps without clan evidence."""

    observed_players = collect_observed_players(con, event_relations, api=api)
    observed_teams = collect_observed_teams_from_players(observed_players, api=api)
    clanless_players = collect_clanless_players(
        con,
        event_relations,
        set(observed_players).union(observed_teams),
        api=api,
    )
    observed_players.update(clanless_players)
    return observed_players, observed_teams, len(clanless_players)


def _resolution_requests(
    repository: Any,
    keys: Sequence[Tuple[int, int]],
    observed_players: Mapping[Tuple[int, int], Sequence[Any]],
    observed_teams: Mapping[Tuple[int, int], Sequence[Any]],
    map_names: Mapping[Tuple[int, int], str],
) -> Dict[Tuple[int, int], Tuple[Any, Tuple[Any, ...], Tuple[Any, ...]]]:
    """What the resolver is asked for each map: its HLTV context, observed players and observed teams."""

    if hasattr(repository, "load_match_contexts"):
        contexts = (
            repository.load_match_contexts(keys, map_names=map_names)
            if map_names
            else repository.load_match_contexts(keys)
        )
    else:
        contexts = {
            (match_id, map_partition): (
                repository.load_match_context(
                    match_id,
                    map_partition,
                    map_names[(match_id, map_partition)],
                )
                if (match_id, map_partition) in map_names
                else repository.load_match_context(match_id, map_partition)
            )
            for match_id, map_partition in keys
        }

    return {
        key: (
            contexts[key],
            tuple(observed_players.get(key, ())),
            tuple(observed_teams.get(key, ())),
        )
        for key in keys
    }


def _register_resolutions(
    con: duckdb.DuckDBPyConnection,
    keys: Sequence[Tuple[int, int]],
    results: Mapping[Tuple[int, int], Any],
    observed_players: Mapping[Tuple[int, int], Sequence[Any]],
    map_names: Mapping[Tuple[int, int], str],
    api: SharedIdentityApi,
) -> Tuple[int, int]:
    """Register the identity maps and observations as temp tables; return the player and team row counts."""

    player_rows: List[Dict[str, Any]] = []
    team_rows: List[Dict[str, Any]] = []
    for match_id, map_partition in keys:
        current_player_rows, current_team_rows = _result_to_map_rows(
            match_id,
            map_partition,
            results[(match_id, map_partition)],
            api.normalize_team_alias,
        )
        player_rows.extend(current_player_rows)
        team_rows.extend(current_team_rows)
    register_identity_map_tables(con, player_rows, team_rows)
    register_identity_observations(con, observed_players, map_names)
    return len(player_rows), len(team_rows)


def register_unstored_identity_maps(
    con: duckdb.DuckDBPyConnection,
    repository: Any,
    event_relations: Mapping[str, str],
    map_name_relations: Mapping[str, str],
    api: SharedIdentityApi,
) -> None:
    """Resolve the identities of ``event_relations`` as a silver run does, storing nothing.

    Registers the same temp tables as ``resolve_and_register_identity_maps``. ``map_name_relations`` are the
    relations that give each map its name (``collect_map_names``).
    """

    observed_players, observed_teams, _clanless = _collect_map_observations(con, event_relations, api)
    keys = sorted(set(observed_players).union(observed_teams))
    map_names = collect_map_names(con, map_name_relations, keys)
    results = repository.resolve_many(
        _resolution_requests(repository, keys, observed_players, observed_teams, map_names)
    )
    _register_resolutions(con, keys, results, observed_players, map_names, api)


def resolve_and_register_identity_maps(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    repository: Any,
    event_relations: Mapping[str, str],
) -> Dict[str, Any]:
    """Resolve observed DuckDB identities and register temp map tables."""

    api = import_shared_identity_api(config)
    source_stats = _event_relation_stats(con, event_relations, api)
    strict = identity_must_succeed(config.identity_resolution)
    if strict:
        _require_readable_event_sources(source_stats)
    observed_players, observed_teams, clanless_maps = _collect_map_observations(con, event_relations, api)
    keys = sorted(set(observed_players).union(observed_teams))
    if not keys:
        logger.warning(
            "Identity resolution found no observed event-role identities. sources=%s missing=%s",
            source_stats.get("event_role_sources"),
            source_stats.get("event_role_missing_sources"),
        )

    summary_counts: Dict[str, Any] = {}

    map_names = collect_map_names(con, event_relations, keys)
    requests = _resolution_requests(repository, keys, observed_players, observed_teams, map_names)
    if hasattr(repository, "run_and_persist_many"):
        results = repository.run_and_persist_many(
            requests,
            config.identity_resolution.source_layer,
            config.identity_resolution.resolver_version,
        )
    else:
        results = {
            key: repository.run_and_persist(
                context,
                observed_players_for_key,
                observed_teams_for_key,
                config.identity_resolution.source_layer,
                config.identity_resolution.resolver_version,
            )
            for key, (
                context,
                observed_players_for_key,
                observed_teams_for_key,
            ) in requests.items()
        }

    if strict:
        unaudited = sorted(set(keys) - set(results))
        if unaudited:
            raise RuntimeError(
                f"identity_audit_missing_maps:{len(unaudited)} first={unaudited[:5]}"
            )

    for key in keys:
        for name, value in dict(results[key].summary_counts).items():
            _merge_summary_value(summary_counts, name, value)

    player_row_count, team_row_count = _register_resolutions(
        con, keys, results, observed_players, map_names, api
    )
    return {
        "enabled": True,
        "skipped": False,
        "source_layer": config.identity_resolution.source_layer,
        "resolver_version": config.identity_resolution.resolver_version,
        **source_stats,
        "maps_resolved": len(keys),
        "maps_discovered": len(keys),
        "maps_audited": len(results),
        "maps_without_clan_evidence": clanless_maps,
        "observed_players": sum(len(players) for players in observed_players.values()),
        "observed_teams": sum(len(teams) for teams in observed_teams.values()),
        "player_map_rows": player_row_count,
        "team_alias_map_rows": team_row_count,
        "summary_counts": summary_counts,
    }


def _require_readable_event_sources(source_stats: Mapping[str, Any]) -> None:
    """Strict mode: identity evidence needs at least one readable event source,
    and a source that fails to scan is an error, not a smaller evidence set."""

    per_source = source_stats.get("event_role_source_stats") or {}
    failed = sorted(name for name, stats in per_source.items() if "error" in stats)
    if failed:
        raise RuntimeError(
            "identity_event_sources_unreadable:" + ",".join(failed)
        )
    if not source_stats.get("event_role_sources"):
        raise RuntimeError("identity_event_sources_unavailable")


def _merge_summary_value(summary_counts: Dict[str, Any], key: str, value: Any) -> None:
    """Merge resolver summary fields without assuming all values are counts."""

    if isinstance(value, Number) and not isinstance(value, bool):
        summary_counts[key] = summary_counts.get(key, 0) + value
        return

    existing = summary_counts.get(key)
    if existing is None or existing == value:
        summary_counts[key] = value
        return

    if isinstance(existing, list):
        if value not in existing:
            existing.append(value)
        return

    summary_counts[key] = [existing, value]


def _register_steam_id_reference(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
) -> int:
    """Materialise the real steam ids of every map in the window (bronze player_states).

    ``player_states.steam_id_64`` never went through the nullable float path, so
    it is the reference the rounded ids of the event tables are repaired to.
    """

    raw_view = _create_bronze_source_view(
        con,
        config,
        STEAM_ID_REFERENCE_ENTITY,
        f"_identity_bronze_{STEAM_ID_REFERENCE_ENTITY}",
        match_date_start,
        match_date_end,
    )
    con.execute(
        f"""
CREATE OR REPLACE TEMP TABLE {STEAM_ID_REFERENCE_TABLE} AS
SELECT DISTINCT
    match_id,
    map_partition,
    CAST(steam_id_64 AS BIGINT) AS steam_id_64
FROM {raw_view}
WHERE match_id IS NOT NULL
  AND map_partition IS NOT NULL
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
""".strip()
    )
    return int(con.execute(f"SELECT COUNT(*) FROM {STEAM_ID_REFERENCE_TABLE}").fetchone()[0])


def _create_event_role_source_views(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    api: SharedIdentityApi,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
) -> Tuple[Dict[str, str], Dict[str, Any]]:
    """Create the bronze event-role views with rounded steam ids repaired by map.

    Evidence must never be built from the unrepaired ids: a rounded id would
    become a ghost identity of its own. When the reference of real ids cannot be
    built, this raises and no evidence is produced. In strict mode a configured
    event-role source that cannot be opened raises too; otherwise it is left out
    with a warning.
    """

    # The reference table and every event-role table are read together, so their reads overlap.
    window_sources.prefetch(
        con,
        [
            _normalize_s3_path(config.get_bronze_table_path(name))
            for name in (STEAM_ID_REFERENCE_ENTITY, *api.event_role_source_table_names())
        ],
        match_date_start,
        match_date_end,
    )
    try:
        reference_ids = _register_steam_id_reference(
            con, config, match_date_start, match_date_end
        )
        lookup_rows = register_map_steam_id_repair_lookup(con, STEAM_ID_REFERENCE_TABLE)
    except Exception as exc:
        raise RuntimeError(f"steam_id_reference_unavailable:{exc}") from exc

    steam_columns_by_table: Dict[str, List[str]] = {}
    for source in api.EVENT_ROLE_IDENTITY_SOURCES:
        steam_columns_by_table.setdefault(source.table_name, []).append(
            source.steam_id_column
        )

    event_relations: Dict[str, str] = {}
    repaired_columns: Dict[str, List[str]] = {}
    unreadable_sources: List[str] = []
    for table_name in api.event_role_source_table_names():
        view_name = f"_identity_bronze_{table_name}"
        raw_view_name = f"{view_name}_unrepaired"
        try:
            _create_bronze_source_view(
                con,
                config,
                table_name,
                raw_view_name,
                match_date_start,
                match_date_end,
            )
            repaired_columns[table_name] = create_steam_id_repaired_view(
                con,
                raw_view_name,
                steam_columns_by_table.get(table_name, ()),
                view_name,
            )
            event_relations[table_name] = view_name
        except Exception as exc:
            unreadable_sources.append(table_name)
            logger.warning(
                "Identity resolution event source %s unavailable: %s",
                table_name,
                exc,
            )
    if unreadable_sources and identity_must_succeed(config.identity_resolution):
        # Evidence from fewer roles would resolve the day's identity from a
        # smaller set and write it: strict mode refuses before any entity is.
        raise RuntimeError(
            "identity_event_sources_unreadable:" + ",".join(sorted(unreadable_sources))
        )
    return event_relations, repair_summary(reference_ids, lookup_rows, repaired_columns)


def initialize_duckdb_identity_resolution(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    match_date_start: Optional[str] = None,
    match_date_end: Optional[str] = None,
    repository: Optional[Any] = None,
    player_states_relation: Optional[str] = None,
    team_states_relation: Optional[str] = None,
    event_relations: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    """Initialize identity resolution maps for a DuckDB silver run."""

    cfg = config.identity_resolution
    if not cfg.enabled:
        drop_identity_map_tables(con)
        return {"enabled": False, "skipped": True, "reason": "disabled"}

    try:
        resolved_repository = repository
        repo_stats: Dict[str, Any] = {"repository": "injected"}
        if resolved_repository is None:
            resolved_repository, repo_stats = build_identity_repository(config)
        if resolved_repository is None:
            drop_identity_map_tables(con)
            if identity_must_succeed(cfg):
                raise RuntimeError(repo_stats.get("reason", "identity_repository_unavailable"))
            return {**repo_stats, "enabled": True}

        api = import_shared_identity_api(config)
        resolved_event_relations = dict(event_relations or {})
        steam_id_repair: Dict[str, Any] = {
            "enabled": False,
            "reason": "event_relations_injected",
        }
        if not resolved_event_relations:
            resolved_event_relations, steam_id_repair = _create_event_role_source_views(
                con,
                config,
                api,
                match_date_start,
                match_date_end,
            )
        if player_states_relation or team_states_relation:
            logger.debug(
                "Ignoring legacy identity relations player_states=%s team_states=%s; "
                "event-role evidence is authoritative",
                player_states_relation,
                team_states_relation,
            )

        return {
            **repo_stats,
            **resolve_and_register_identity_maps(
                con,
                config,
                resolved_repository,
                resolved_event_relations,
            ),
            "steam_id_repair": steam_id_repair,
        }
    except Exception as exc:
        drop_identity_map_tables(con)
        if identity_must_succeed(cfg):
            raise RuntimeError(f"identity_resolution_failed:{exc}") from exc
        logger.warning("Skipping silver identity resolution: %s", exc)
        return {
            "enabled": True,
            "skipped": True,
            "reason": f"identity_resolution_failed:{exc}",
        }
