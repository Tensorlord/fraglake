"""Postgres persistence for CS2 identity resolution decisions.

The SQL below assumes the existing HLTV metadata schema exposes:
- ``hltv_metadata_bronze.dim_matches`` with match/team columns
- ``hltv_metadata_bronze.dim_teams`` with ``hltv_team_id`` and ``team_name``
- ``hltv_metadata_bronze.dim_players`` with ``player_key``, ``hltv_player_id``,
  and ``nickname``
- ``hltv_metadata_bronze.player_map_performances`` with map-level player rows
- ``hltv_metadata_bronze.bridge_team_players`` with active roster rows keyed by
  ``player_key`` and ``hltv_team_id``

Those query assumptions are intentionally centralized (in
``postgres_repository._sql``) so Task 3 can adjust them without changing
resolver behavior.

``PostgresIdentityRepository`` was split from a single ~1,200-line
god class into cohesive collaborators (schema manager, context loader, run
tracker, result writer) behind a thin facade. That implementation now lives in
the sibling :mod:`postgres_repository` package. This module re-exports the same
public surface so existing imports (notably the package ``__init__``) keep
working unchanged.
"""

from __future__ import annotations

from .postgres_repository import (
    IDENTITY_SCHEMA,
    KNOWN_STEAM_MAPPINGS_BATCH_SQL,
    KNOWN_STEAM_MAPPINGS_SQL,
    LOG_LEVELS,
    MAP_PERFORMANCE_COMPLETE_PLAYER_COUNT,
    MAP_PERFORMANCE_COMPLETE_TEAM_COUNT,
    MAP_PERFORMANCE_ROSTER_BATCH_SQL,
    MAP_PERFORMANCE_ROSTER_SQL,
    MATCH_SCOREBOARD_ROSTER_BATCH_SQL,
    MATCH_SCOREBOARD_ROSTER_SQL,
    MATCH_ROSTER_BATCH_SQL,
    MATCH_ROSTER_SQL,
    MATCH_TEAMS_BATCH_SQL,
    MATCH_TEAMS_SQL,
    METADATA_SCHEMA,
    MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL,
    PLAYER_OVERRIDES_BATCH_SQL,
    PLAYER_OVERRIDES_SQL,
    PROMOTABLE_STATUSES,
    REVIEW_STATUSES,
    ROSTER_SOURCE_BRIDGE,
    ROSTER_SOURCE_COMPLETED,
    ROSTER_SOURCE_MAP_PERFORMANCE,
    ROSTER_SOURCE_MATCH_PERFORMANCE,
    ROSTER_SOURCE_MATCH_SCOREBOARD,
    ROSTER_SOURCE_NONE,
    TEAM_OVERRIDES_BATCH_SQL,
    TEAM_OVERRIDES_SQL,
    ConnectionFactory,
    ConnectionProtocol,
    ContextLoader,
    CursorProtocol,
    PostgresIdentityRepository,
    ResultWriter,
    RunTracker,
    SchemaManager,
    schema_sql,
)

__all__ = [
    "ConnectionFactory",
    "ConnectionProtocol",
    "ContextLoader",
    "CursorProtocol",
    "IDENTITY_SCHEMA",
    "KNOWN_STEAM_MAPPINGS_BATCH_SQL",
    "KNOWN_STEAM_MAPPINGS_SQL",
    "LOG_LEVELS",
    "MAP_PERFORMANCE_COMPLETE_PLAYER_COUNT",
    "MAP_PERFORMANCE_COMPLETE_TEAM_COUNT",
    "MAP_PERFORMANCE_ROSTER_BATCH_SQL",
    "MAP_PERFORMANCE_ROSTER_SQL",
    "MATCH_SCOREBOARD_ROSTER_BATCH_SQL",
    "MATCH_SCOREBOARD_ROSTER_SQL",
    "MATCH_ROSTER_BATCH_SQL",
    "MATCH_ROSTER_SQL",
    "MATCH_TEAMS_BATCH_SQL",
    "MATCH_TEAMS_SQL",
    "METADATA_SCHEMA",
    "MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL",
    "PLAYER_OVERRIDES_BATCH_SQL",
    "PLAYER_OVERRIDES_SQL",
    "PROMOTABLE_STATUSES",
    "PostgresIdentityRepository",
    "REVIEW_STATUSES",
    "ROSTER_SOURCE_BRIDGE",
    "ROSTER_SOURCE_COMPLETED",
    "ROSTER_SOURCE_MAP_PERFORMANCE",
    "ROSTER_SOURCE_MATCH_PERFORMANCE",
    "ROSTER_SOURCE_MATCH_SCOREBOARD",
    "ROSTER_SOURCE_NONE",
    "ResultWriter",
    "RunTracker",
    "SchemaManager",
    "TEAM_OVERRIDES_BATCH_SQL",
    "TEAM_OVERRIDES_SQL",
    "schema_sql",
]
