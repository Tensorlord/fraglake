"""Postgres identity-resolution repository package.

``PostgresIdentityRepository`` was split from a ~1,200-line god
class into cohesive collaborators behind a thin facade:

- :class:`SchemaManager` -- DDL surface (``schema_sql`` / ``ensure_schema``).
- :class:`ContextLoader` -- match-context and manual-override loading.
- :class:`RunTracker` -- run lifecycle and structured operational logging.
- :class:`ResultWriter` -- evidence persistence and dictionary promotion.
- :class:`ObservationReplayer` -- repair of dictionary rows from stored evidence.
- :class:`DoNotMapList` -- Steam ids declared not to be an HLTV player.

The public surface (facade + ``schema_sql`` + the exported SQL/roster constants)
is preserved byte-for-byte; ``cs_data_pipeline.identity_resolution.postgres``
re-exports from here so existing imports keep working unchanged.
"""

from __future__ import annotations

from ._common import (
    IDENTITY_SCHEMA,
    LOG_LEVELS,
    MAP_PERFORMANCE_COMPLETE_PLAYER_COUNT,
    MAP_PERFORMANCE_COMPLETE_TEAM_COUNT,
    METADATA_SCHEMA,
    PROMOTABLE_STATUSES,
    REVIEW_STATUSES,
    ROSTER_SOURCE_BRIDGE,
    ROSTER_SOURCE_COMPLETED,
    ROSTER_SOURCE_MAP_PERFORMANCE,
    ROSTER_SOURCE_MATCH_PERFORMANCE,
    ROSTER_SOURCE_MATCH_SCOREBOARD,
    ROSTER_SOURCE_NONE,
    ConnectionFactory,
    ConnectionProtocol,
    CursorProtocol,
)
from ._sql import (
    DEACTIVATE_DO_NOT_MAP_SQL,
    KNOWN_STEAM_MAPPINGS_BATCH_SQL,
    KNOWN_STEAM_MAPPINGS_SQL,
    MAP_PERFORMANCE_ROSTER_BATCH_SQL,
    MAP_PERFORMANCE_ROSTER_SQL,
    MATCH_SCOREBOARD_ROSTER_BATCH_SQL,
    MATCH_SCOREBOARD_ROSTER_SQL,
    MATCH_ROSTER_BATCH_SQL,
    MATCH_ROSTER_SQL,
    MATCH_TEAMS_BATCH_SQL,
    MATCH_TEAMS_SQL,
    MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL,
    PLAYER_OVERRIDES_BATCH_SQL,
    PLAYER_OVERRIDES_SQL,
    TEAM_OVERRIDES_BATCH_SQL,
    TEAM_OVERRIDES_SQL,
    UPSERT_DO_NOT_MAP_SQL,
    schema_sql,
)
from .context import ContextLoader
from .do_not_map import DoNotMapList
from .facade import PostgresIdentityRepository
from .observation_replay import (
    EXCLUSION_REASONS,
    REPAIR_COLUMNS,
    ExcludedRow,
    ObservationReplayer,
    PlayerDictionaryRepair,
    RepairedRow,
)
from .results import ResultWriter
from .runs import RunTracker
from .schema import SchemaManager

__all__ = [
    "ConnectionFactory",
    "ConnectionProtocol",
    "ContextLoader",
    "CursorProtocol",
    "DEACTIVATE_DO_NOT_MAP_SQL",
    "DoNotMapList",
    "EXCLUSION_REASONS",
    "ExcludedRow",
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
    "ObservationReplayer",
    "PLAYER_OVERRIDES_BATCH_SQL",
    "PLAYER_OVERRIDES_SQL",
    "PROMOTABLE_STATUSES",
    "PlayerDictionaryRepair",
    "PostgresIdentityRepository",
    "REPAIR_COLUMNS",
    "REVIEW_STATUSES",
    "ROSTER_SOURCE_BRIDGE",
    "ROSTER_SOURCE_COMPLETED",
    "ROSTER_SOURCE_MAP_PERFORMANCE",
    "ROSTER_SOURCE_MATCH_PERFORMANCE",
    "ROSTER_SOURCE_MATCH_SCOREBOARD",
    "ROSTER_SOURCE_NONE",
    "RepairedRow",
    "ResultWriter",
    "RunTracker",
    "SchemaManager",
    "TEAM_OVERRIDES_BATCH_SQL",
    "TEAM_OVERRIDES_SQL",
    "UPSERT_DO_NOT_MAP_SQL",
    "schema_sql",
]
