"""Shared foundation for the Postgres identity-resolution repository.

Holds the DB-API protocols, connection handling, schema/table-name constants,
and the low-level helpers shared by the repository collaborators (schema
manager, context loader, run tracker, result writer). Keeping these here lets
the collaborators live in focused modules without importing one another or the
thin ``PostgresIdentityRepository`` facade.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Any, Callable, Iterator, Protocol, Sequence

from ..constants import (
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    STATUS_UNRESOLVED,
)

IDENTITY_SCHEMA = "identity_resolution"
METADATA_SCHEMA = "hltv_metadata_bronze"
# Steam ids declared not to be an HLTV player, keyed by steam id.
DO_NOT_MAP_TABLE = "player_do_not_map"

PROMOTABLE_STATUSES = frozenset({STATUS_CONFIRMED, STATUS_AUTO_CONFIDENT})
REVIEW_STATUSES = (STATUS_NEEDS_REVIEW, STATUS_UNRESOLVED)
ROSTER_SOURCE_BRIDGE = "bridge_team_players"
ROSTER_SOURCE_MAP_PERFORMANCE = "player_map_performances"
ROSTER_SOURCE_MATCH_PERFORMANCE = "player_map_performances_other_maps"
ROSTER_SOURCE_MATCH_SCOREBOARD = "player_match_performances"
ROSTER_SOURCE_COMPLETED = "completed_roster"
ROSTER_SOURCE_NONE = "none"
MAP_PERFORMANCE_COMPLETE_PLAYER_COUNT = 10
MAP_PERFORMANCE_COMPLETE_TEAM_COUNT = 2
LOG_LEVELS = ("debug", "info", "warning", "error")


class CursorProtocol(Protocol):
    description: Sequence[Sequence[Any]] | None

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> Any: ...

    def fetchone(self) -> Any: ...

    def fetchall(self) -> Sequence[Any]: ...


class ConnectionProtocol(Protocol):
    def cursor(self) -> CursorProtocol: ...

    def commit(self) -> Any: ...

    def rollback(self) -> Any: ...


ConnectionFactory = Callable[[], ConnectionProtocol]


class _ConnectionManager:
    """Own the connection-or-factory and hand out connections uniformly.

    This preserves the exact acquisition contract the repository relied on: a
    callable is treated as a factory (caller owns closing), while an
    already-open connection is reused and never closed.
    """

    def __init__(self, connection: ConnectionProtocol | ConnectionFactory) -> None:
        self._connection_or_factory = connection

    def connect(self) -> tuple[ConnectionProtocol, bool]:
        if callable(self._connection_or_factory):
            return self._connection_or_factory(), True
        return self._connection_or_factory, False


class _CollaboratorBase:
    """Base for repository collaborators that share one connection manager."""

    def __init__(self, connections: _ConnectionManager) -> None:
        self._connections = connections

    def _connect(self) -> tuple[ConnectionProtocol, bool]:
        return self._connections.connect()


def _json_dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _coerce_optional_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@contextmanager
def _cursor(conn: ConnectionProtocol) -> Iterator[CursorProtocol]:
    cur = conn.cursor()
    try:
        yield cur
    finally:
        close = getattr(cur, "close", None)
        if callable(close):
            close()


def _rollback(conn: ConnectionProtocol) -> None:
    rollback = getattr(conn, "rollback", None)
    if callable(rollback):
        rollback()


def _close_if_needed(conn: ConnectionProtocol, should_close: bool) -> None:
    if not should_close:
        return
    close = getattr(conn, "close", None)
    if callable(close):
        close()
