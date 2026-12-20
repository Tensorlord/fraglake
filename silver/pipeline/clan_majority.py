"""Majority clan per player and map, pooled over the tables of a run.

The clan relabel gives every row of a player the player's majority clan on the map.
The vote counts the clan columns of ALL entity tables that carry a player and a clan
(``CLAN_CLEANING_*_COLUMNS``), so a player has one clan in every row of every table of
the map, and a stand-in who is tied over the pooled counts keeps the clans of his rows.

The pooled counts are a run-global registry of plain TEMP TABLEs on the run connection
(prior art: ``round_instances``), built once from BRONZE before any table is relabelled
and rebuilt when the signature (date window and bronze location) changes:

* ``_clan_vote_counts``   per (scope, player, normalised clan): the pooled row count;
* ``_clan_vote_ranked``   the same with the rank of each clan and the number of clans tied
  for the top count;
* ``_clan_majority``      the keys: one row per scope and player whose top count is unique.
  A tie for the top count has no majority and the player is left out.

This module only aggregates. The pipeline passes one SQL per entity table that yields
``(scope..., vote_player, clan_norm, clan_raw, n)`` for the rows that table keeps (same data
quality filter, round-instance filter and deduplication as the table itself).
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

import duckdb

logger = logging.getLogger(__name__)

VOTE_COUNTS_TABLE = "_clan_vote_counts"
RANKED_TABLE = "_clan_vote_ranked"
MAJORITY_TABLE = "_clan_majority"
SOURCES_TABLE = "_clan_majority_sources"
_STAGING_TABLE = "_clan_vote_staging"
_SIGNATURE_TABLE = "_clan_majority_signature"

_ALL_TABLES = (
    VOTE_COUNTS_TABLE,
    RANKED_TABLE,
    MAJORITY_TABLE,
    SOURCES_TABLE,
    _STAGING_TABLE,
    _SIGNATURE_TABLE,
)


@dataclass(frozen=True)
class ClanRegistry:
    """Outcome of building (or finding) the registry.

    ``entities`` are the tables whose rows voted; a table outside it is relabelled
    from its own rows only (its bronze could not be read when the registry was built).
    """

    ready: bool
    reason: Optional[str] = None
    entities: Tuple[str, ...] = ()
    skipped: Dict[str, str] = field(default_factory=dict)
    build_seconds: float = 0.0
    vote_rows: int = 0
    players: int = 0
    maps: int = 0
    reused: bool = False

    def covers(self, entity_name: str) -> bool:
        return self.ready and entity_name in self.entities


def group_columns(scope_columns: Sequence[str]) -> List[str]:
    return ["vote_player", *scope_columns]


def ranked_counts_sql(counts_relation: str, scope_columns: Sequence[str]) -> str:
    """Rank the clans of each (player, scope) by count; ``top_candidates`` is the number
    of clans tied for the top count (``clan_rank`` 1 is then an arbitrary one of them)."""
    group_sql = ", ".join(group_columns(scope_columns))
    return f"""
SELECT
    *,
    ROW_NUMBER() OVER (
        PARTITION BY {group_sql}
        ORDER BY clan_occurrences DESC, clan_norm
    ) AS clan_rank,
    SUM(is_top) OVER (PARTITION BY {group_sql}) AS top_candidates
FROM (
    SELECT
        *,
        CASE WHEN clan_occurrences = MAX(clan_occurrences) OVER (PARTITION BY {group_sql})
             THEN 1 ELSE 0 END AS is_top
    FROM {counts_relation}
)
""".strip()


def majority_keys_sql(ranked_relation: str, scope_columns: Sequence[str]) -> str:
    """One majority clan per player and scope. A tie for the top count has no majority:
    those players are left out and keep their clans, so a stand-in is never moved to a
    team by an arbitrary tiebreak."""
    select_sql = ",\n    ".join(
        ["vote_player AS k_player"]
        + [f"{column} AS k_scope_{i}" for i, column in enumerate(scope_columns)]
        + ["clan_norm AS k_clan_norm", "clan_raw AS k_clan_raw"]
    )
    return f"""
SELECT
    {select_sql}
FROM {ranked_relation}
WHERE clan_rank = 1 AND top_candidates = 1
""".strip()


def _relation_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    try:
        con.execute(f"DESCRIBE SELECT * FROM {name}")
        return True
    except Exception:
        return False


def _quote(value: str) -> str:
    return value.replace("'", "''")


def find_registry(con: duckdb.DuckDBPyConnection, signature: str) -> Optional[ClanRegistry]:
    """The registry built earlier on this connection for *signature*, if any."""
    if not (_relation_exists(con, _SIGNATURE_TABLE) and _relation_exists(con, MAJORITY_TABLE)):
        return None
    row = con.execute(f"SELECT signature FROM {_SIGNATURE_TABLE}").fetchone()
    if not row or row[0] != signature:
        return None
    entities = tuple(r[0] for r in con.execute(f"SELECT entity FROM {SOURCES_TABLE} ORDER BY entity").fetchall())
    return ClanRegistry(ready=bool(entities), reason=None if entities else "no_sources",
                        entities=entities, reused=True)


def ensure_registry(
    con: duckdb.DuckDBPyConnection,
    *,
    vote_sql_by_entity: Dict[str, Optional[str]],
    scope_columns: Sequence[str],
    signature: str,
) -> ClanRegistry:
    """Build (or reuse) the pooled registry. Idempotent per signature.

    ``vote_sql_by_entity`` maps an entity to the SQL yielding its votes, or ``None`` when its
    bronze table cannot be read; an entity whose SQL fails to run is skipped the same way.
    Entities are processed in sorted order, but the result does not depend on the order.
    """
    existing = find_registry(con, signature)
    if existing is not None:
        return existing

    started = time.perf_counter()
    for table in _ALL_TABLES:
        con.execute(f"DROP TABLE IF EXISTS {table}")

    group_sql = ", ".join(group_columns(scope_columns))
    staged: List[str] = []
    skipped: Dict[str, str] = {}
    for entity in sorted(vote_sql_by_entity):
        sql = vote_sql_by_entity[entity]
        if sql is None:
            skipped[entity] = "bronze_unreadable"
            continue
        try:
            if not staged:
                con.execute(f"CREATE TEMP TABLE {_STAGING_TABLE} AS {sql}")
            else:
                con.execute(f"INSERT INTO {_STAGING_TABLE} {sql}")
        except Exception as exc:  # a table that cannot be scanned does not vote
            logger.warning("clan registry: %s skipped (%s)", entity, exc)
            skipped[entity] = f"vote_failed: {exc}"
            continue
        staged.append(entity)

    if not staged:
        return ClanRegistry(False, "no_readable_source", skipped=skipped,
                            build_seconds=time.perf_counter() - started)

    con.execute(
        f"""
CREATE TEMP TABLE {VOTE_COUNTS_TABLE} AS
SELECT {group_sql}, clan_norm, MIN(clan_raw) AS clan_raw, SUM(n) AS clan_occurrences
FROM {_STAGING_TABLE}
GROUP BY {group_sql}, clan_norm
"""
    )
    con.execute(
        f"CREATE TEMP TABLE {RANKED_TABLE} AS {ranked_counts_sql(VOTE_COUNTS_TABLE, scope_columns)}"
    )
    con.execute(
        f"CREATE TEMP TABLE {MAJORITY_TABLE} AS {majority_keys_sql(RANKED_TABLE, scope_columns)}"
    )
    con.execute(f"CREATE TEMP TABLE {SOURCES_TABLE} (entity VARCHAR)")
    for entity in staged:
        con.execute(f"INSERT INTO {SOURCES_TABLE} VALUES ('{_quote(entity)}')")
    vote_rows = int(con.execute(f"SELECT COALESCE(SUM(n), 0) FROM {_STAGING_TABLE}").fetchone()[0])
    players = int(con.execute(f"SELECT COUNT(*) FROM {RANKED_TABLE} WHERE clan_rank = 1").fetchone()[0])
    scope_sql = ", ".join(scope_columns)
    maps = int(con.execute(f"SELECT COUNT(*) FROM (SELECT DISTINCT {scope_sql} FROM {RANKED_TABLE})").fetchone()[0])
    con.execute(f"DROP TABLE IF EXISTS {_STAGING_TABLE}")
    con.execute(f"CREATE TEMP TABLE {_SIGNATURE_TABLE} AS SELECT '{_quote(signature)}' AS signature")
    return ClanRegistry(
        True,
        entities=tuple(sorted(staged)),
        skipped=skipped,
        build_seconds=time.perf_counter() - started,
        vote_rows=vote_rows,
        players=players,
        maps=maps,
    )
