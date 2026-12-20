"""Parameterized SQL builders for the identity mapping review UI."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

from cs_data_pipeline.identity_resolution import (
    METHOD_MANUAL_OVERRIDE,
    normalize_team_alias,
)
from cs_data_pipeline.identity_resolution.postgres_repository import (
    DEACTIVATE_DO_NOT_MAP_SQL,
    UPSERT_DO_NOT_MAP_SQL,
)


DEFAULT_LIMIT = 200
MAX_LIMIT = 1000
REVIEW_STATUSES = ("needs_review", "unresolved")


@dataclass(frozen=True)
class PlayerAuditFilters:
    match_id: int | None = None
    map_partition: int | None = None
    source_layer: str | None = None
    statuses: Sequence[str] = field(default_factory=tuple)
    methods: Sequence[str] = field(default_factory=tuple)
    steam_id_64: str | None = None
    hltv_player_id: int | None = None
    limit: int = DEFAULT_LIMIT


@dataclass(frozen=True)
class TeamAuditFilters:
    match_id: int | None = None
    map_partition: int | None = None
    source_layer: str | None = None
    statuses: Sequence[str] = field(default_factory=tuple)
    methods: Sequence[str] = field(default_factory=tuple)
    raw_name: str | None = None
    hltv_team_id: int | None = None
    limit: int = DEFAULT_LIMIT


@dataclass(frozen=True)
class LogFilters:
    match_id: int | None = None
    map_partition: int | None = None
    source_layer: str | None = None
    levels: Sequence[str] = field(default_factory=tuple)
    event_type: str | None = None
    stage: str | None = None
    limit: int = DEFAULT_LIMIT


PLAYER_AUDIT_COLUMNS = """
    resolution_run_id,
    match_id,
    map_partition,
    source_layer,
    resolver_version,
    steam_id_64,
    hltv_player_id,
    hltv_team_id,
    canonical_nickname,
    raw_aliases,
    score,
    status,
    method,
    candidates,
    evidence,
    updated_at
"""

TEAM_AUDIT_COLUMNS = """
    resolution_run_id,
    match_id,
    map_partition,
    source_layer,
    resolver_version,
    raw_name,
    raw_name_normalized,
    hltv_team_id,
    canonical_team_name,
    score,
    status,
    method,
    candidates,
    evidence,
    updated_at
"""


PLAYER_IDENTITY_CONFLICT_COLUMNS = """
    steam_id_64,
    stored_hltv_player_id,
    stored_canonical_nickname,
    stored_status,
    stored_source,
    stored_last_seen_match_id,
    stored_last_seen_map_partition,
    observed_hltv_player_id,
    observed_canonical_nickname,
    observed_status,
    observed_method,
    observed_score,
    match_id,
    map_partition,
    source_layer,
    resolver_version,
    resolution_run_id,
    observation_is_older,
    observed_at
"""


LOG_COLUMNS = """
    log_id,
    resolution_run_id,
    match_id,
    map_partition,
    source_layer,
    resolver_version,
    stage,
    level,
    event_type,
    message,
    payload,
    created_at,
    run_status
"""


def build_player_audit_query(filters: PlayerAuditFilters) -> tuple[str, tuple[Any, ...]]:
    where, params = _base_audit_where(filters)
    if filters.steam_id_64:
        where.append("steam_id_64 = %s")
        params.append(filters.steam_id_64.strip())
    if filters.hltv_player_id is not None:
        where.append("hltv_player_id = %s")
        params.append(filters.hltv_player_id)

    return _audit_query(
        "identity_resolution.v_player_resolution_audit",
        PLAYER_AUDIT_COLUMNS,
        where,
        params,
        filters.limit,
    )


def build_team_audit_query(filters: TeamAuditFilters) -> tuple[str, tuple[Any, ...]]:
    where, params = _base_audit_where(filters)
    if filters.raw_name:
        where.append("raw_name ILIKE %s")
        params.append(f"%{filters.raw_name.strip()}%")
    if filters.hltv_team_id is not None:
        where.append("hltv_team_id = %s")
        params.append(filters.hltv_team_id)

    return _audit_query(
        "identity_resolution.v_team_resolution_audit",
        TEAM_AUDIT_COLUMNS,
        where,
        params,
        filters.limit,
    )


def build_log_query(filters: LogFilters) -> tuple[str, tuple[Any, ...]]:
    where: list[str] = []
    params: list[Any] = []
    if filters.match_id is not None:
        where.append("match_id = %s")
        params.append(filters.match_id)
    if filters.map_partition is not None:
        where.append("map_partition = %s")
        params.append(filters.map_partition)
    if filters.source_layer:
        where.append("source_layer = %s")
        params.append(filters.source_layer.strip())
    _add_in_filter(where, params, "level", filters.levels)
    if filters.event_type:
        where.append("event_type ILIKE %s")
        params.append(f"%{filters.event_type.strip()}%")
    if filters.stage:
        where.append("stage = %s")
        params.append(filters.stage.strip())

    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    safe_limit = max(1, min(int(filters.limit or DEFAULT_LIMIT), MAX_LIMIT))
    return (
        f"""
        SELECT
            {LOG_COLUMNS}
        FROM identity_resolution.v_identity_resolution_logs
        {where_sql}
        ORDER BY created_at DESC, log_id DESC
        LIMIT %s
        """,
        (*params, safe_limit),
    )


def build_player_identity_conflicts_query(
    limit: int = DEFAULT_LIMIT,
    *,
    include_manual_overrides: bool = False,
) -> tuple[str, tuple[Any, ...]]:
    """Stored steam ids that a confirmed or auto-confident observation gives to another
    player (``v_player_identity_conflicts``), most recently observed first.

    Conflicts whose observation came from a manual override (``observed_method``) are
    left out unless ``include_manual_overrides`` is set: a reviewer already chose the
    player for those steam ids, and they would crowd out the rest of the list."""

    where_sql = ""
    params: list[Any] = []
    if not include_manual_overrides:
        where_sql = "WHERE observed_method IS DISTINCT FROM %s"
        params.append(METHOD_MANUAL_OVERRIDE)
    safe_limit = max(1, min(int(limit or DEFAULT_LIMIT), MAX_LIMIT))
    return (
        f"""
        SELECT
            {PLAYER_IDENTITY_CONFLICT_COLUMNS}
        FROM identity_resolution.v_player_identity_conflicts
        {where_sql}
        ORDER BY observed_at DESC, steam_id_64, resolution_run_id DESC
        LIMIT %s
        """,
        (*params, safe_limit),
    )


def build_active_player_overrides_query() -> tuple[str, tuple[Any, ...]]:
    return (
        """
        SELECT
            override_id,
            match_id,
            map_partition,
            steam_id_64,
            hltv_player_id,
            reason,
            author,
            updated_at
        FROM identity_resolution.player_identity_overrides
        WHERE is_active = true
        ORDER BY updated_at DESC, override_id DESC
        LIMIT %s
        """,
        (MAX_LIMIT,),
    )


def build_active_team_overrides_query() -> tuple[str, tuple[Any, ...]]:
    return (
        """
        SELECT
            override_id,
            match_id,
            map_partition,
            alias,
            alias_normalized,
            hltv_team_id,
            reason,
            author,
            updated_at
        FROM identity_resolution.team_identity_overrides
        WHERE is_active = true
        ORDER BY updated_at DESC, override_id DESC
        LIMIT %s
        """,
        (MAX_LIMIT,),
    )


def build_insert_player_override_query(
    *,
    steam_id_64: str,
    hltv_player_id: int,
    reason: str,
    author: str,
    match_id: int | None = None,
    map_partition: int | None = None,
    is_global: bool = False,
) -> tuple[str, tuple[Any, ...]]:
    scoped_match_id, scoped_map_partition = _override_scope(
        match_id,
        map_partition,
        is_global=is_global,
    )
    steam_id = _required_text(steam_id_64, "steam_id_64")
    player_id = _required_int(hltv_player_id, "hltv_player_id")
    validated_reason = _required_text(reason, "reason")
    validated_author = _required_text(author, "author")
    return (
        """
        INSERT INTO identity_resolution.player_identity_overrides (
            match_id,
            map_partition,
            steam_id_64,
            hltv_player_id,
            reason,
            author,
            is_active,
            updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, true, now())
        ON CONFLICT ON CONSTRAINT uq_player_identity_overrides_scope
        DO UPDATE SET
            hltv_player_id = EXCLUDED.hltv_player_id,
            reason = EXCLUDED.reason,
            author = EXCLUDED.author,
            is_active = true,
            updated_at = now()
        RETURNING override_id
        """,
        (
            scoped_match_id,
            scoped_map_partition,
            steam_id,
            player_id,
            validated_reason,
            validated_author,
        ),
    )


def build_insert_team_override_query(
    *,
    alias: str,
    hltv_team_id: int,
    reason: str,
    author: str,
    match_id: int | None = None,
    map_partition: int | None = None,
    is_global: bool = False,
) -> tuple[str, tuple[Any, ...]]:
    scoped_match_id, scoped_map_partition = _override_scope(
        match_id,
        map_partition,
        is_global=is_global,
    )
    raw_alias = _required_text(alias, "alias")
    alias_normalized = normalize_team_alias(raw_alias)
    if not alias_normalized:
        raise ValueError("alias must normalize to a non-empty value")
    team_id = _required_int(hltv_team_id, "hltv_team_id")
    validated_reason = _required_text(reason, "reason")
    validated_author = _required_text(author, "author")
    return (
        """
        INSERT INTO identity_resolution.team_identity_overrides (
            match_id,
            map_partition,
            alias,
            alias_normalized,
            hltv_team_id,
            reason,
            author,
            is_active,
            updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, true, now())
        ON CONFLICT ON CONSTRAINT uq_team_identity_overrides_scope
        DO UPDATE SET
            alias = EXCLUDED.alias,
            hltv_team_id = EXCLUDED.hltv_team_id,
            reason = EXCLUDED.reason,
            author = EXCLUDED.author,
            is_active = true,
            updated_at = now()
        RETURNING override_id
        """,
        (
            scoped_match_id,
            scoped_map_partition,
            raw_alias,
            alias_normalized,
            team_id,
            validated_reason,
            validated_author,
        ),
    )


def build_deactivate_player_override_query(
    override_id: int,
) -> tuple[str, tuple[Any, ...]]:
    return _deactivate_override_query("player_identity_overrides", override_id)


def build_deactivate_team_override_query(override_id: int) -> tuple[str, tuple[Any, ...]]:
    return _deactivate_override_query("team_identity_overrides", override_id)


def build_active_do_not_map_query() -> tuple[str, tuple[Any, ...]]:
    return (
        """
        SELECT
            steam_id_64,
            entity_type,
            reason,
            author,
            hltv_person_id,
            created_at
        FROM identity_resolution.player_do_not_map
        WHERE is_active = true
        ORDER BY created_at DESC, steam_id_64
        LIMIT %s
        """,
        (MAX_LIMIT,),
    )


def build_do_not_map_entity_types_query() -> tuple[str, tuple[Any, ...]]:
    """The entity types the table holds, those of deactivated entries included."""
    return (
        """
        SELECT DISTINCT entity_type
        FROM identity_resolution.player_do_not_map
        ORDER BY entity_type
        """,
        (),
    )


def build_insert_do_not_map_query(
    *,
    steam_id_64: str,
    entity_type: str,
    reason: str,
    author: str,
) -> tuple[str, tuple[Any, ...]]:
    """The identity package's upsert: a deactivated entry is switched on again.

    The form names no HLTV person, so a stored ``hltv_person_id`` is kept."""
    return (
        UPSERT_DO_NOT_MAP_SQL,
        (
            _required_text(steam_id_64, "steam_id_64"),
            None,
            _required_text(entity_type, "entity_type"),
            _required_text(reason, "reason"),
            _required_text(author, "author"),
        ),
    )


def build_deactivate_do_not_map_query(steam_id_64: str) -> tuple[str, tuple[Any, ...]]:
    return (DEACTIVATE_DO_NOT_MAP_SQL, (_required_text(steam_id_64, "steam_id_64"),))


def _base_audit_where(
    filters: PlayerAuditFilters | TeamAuditFilters,
) -> tuple[list[str], list[Any]]:
    where: list[str] = []
    params: list[Any] = []
    if filters.match_id is not None:
        where.append("match_id = %s")
        params.append(filters.match_id)
    if filters.map_partition is not None:
        where.append("map_partition = %s")
        params.append(filters.map_partition)
    if filters.source_layer:
        where.append("source_layer = %s")
        params.append(filters.source_layer.strip())
    _add_in_filter(where, params, "status", filters.statuses)
    _add_in_filter(where, params, "method", filters.methods)
    return where, params


def _audit_query(
    table_name: str,
    columns: str,
    where: Sequence[str],
    params: list[Any],
    limit: int,
) -> tuple[str, tuple[Any, ...]]:
    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    safe_limit = max(1, min(int(limit or DEFAULT_LIMIT), MAX_LIMIT))
    return (
        f"""
        SELECT
            {columns}
        FROM {table_name}
        {where_sql}
        ORDER BY updated_at DESC, resolution_run_id DESC
        LIMIT %s
        """,
        (*params, safe_limit),
    )


def _add_in_filter(
    where: list[str],
    params: list[Any],
    column_name: str,
    values: Iterable[str],
) -> None:
    cleaned = [value.strip() for value in values if value and value.strip()]
    if not cleaned:
        return
    placeholders = ", ".join(["%s"] * len(cleaned))
    where.append(f"{column_name} IN ({placeholders})")
    params.extend(cleaned)


def _deactivate_override_query(
    table_name: str,
    override_id: int,
) -> tuple[str, tuple[Any, ...]]:
    validated_id = _required_int(override_id, "override_id")
    return (
        f"""
        UPDATE identity_resolution.{table_name}
        SET is_active = false,
            updated_at = now()
        WHERE override_id = %s
        """,
        (validated_id,),
    )


def _override_scope(
    match_id: int | None,
    map_partition: int | None,
    *,
    is_global: bool,
) -> tuple[int | None, int | None]:
    if is_global:
        if match_id is not None or map_partition is not None:
            raise ValueError("global override cannot include match_id or map_partition")
        return None, None
    if match_id is None:
        raise ValueError("match_id is required unless global override is explicit")
    if map_partition is not None:
        return _required_int(match_id, "match_id"), _required_int(
            map_partition,
            "map_partition",
        )
    return _required_int(match_id, "match_id"), None


def _required_text(value: object, field_name: str) -> str:
    text = "" if value is None else str(value).strip()
    if not text:
        raise ValueError(f"{field_name} is required")
    return text


def _required_int(value: object, field_name: str) -> int:
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be an integer") from exc
