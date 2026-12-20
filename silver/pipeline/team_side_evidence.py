"""Which clan stands on which side in a round, as the players show it.

Team rows carry a clan label for each side, and that label is wrong for whole rounds
on some maps (a late or inverted clan update at a half, a second demo part with
inverted labels). The players are the evidence the stamp (``team_stamping``) decides
from: the side a player is on and the player's clan on the map (the pooled majority of
``clan_majority``, one clan per player and map).

The evidence is one run-global TEMP TABLE on the run connection (prior art:
``clan_majority``), built once from BRONZE ``player_states``:

* ``_team_side_evidence``: per (match, map, round, round instance, side, clan), the
  number of distinct players on that side in that instance whose majority clan is the
  clan. Players without a majority clan (a tie) are not counted.

A player's side is read from the same rows the silver ``player_states`` keeps, with
the same round numbers (instance filter, dedup and round renumbering), so a round of
the team tables and the same round here are the same round.

This module only aggregates. The pipeline passes the SQL of the player rows, as one
statement or as one statement per group of whole matches (``plan_match_chunks``): the
evidence is per match, so the chunks add up to the evidence of one statement and a heavy
day is never held in memory at once.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence, Tuple, Union

import duckdb

EVIDENCE_TABLE = "_team_side_evidence"
_SIGNATURE_TABLE = "_team_side_evidence_signature"

# Signature of evidence that was registered by the caller instead of built from bronze.
REGISTERED_SIGNATURE = "<registered>"

EVIDENCE_COLUMNS = (
    "match_id",
    "map_partition",
    "round_num",
    "round_instance_ordinal",
    "team",
    "clan_norm",
    "players",
)


@dataclass(frozen=True)
class EvidenceStatus:
    """Outcome of building (or finding) the evidence."""

    ready: bool
    reason: Optional[str] = None
    rows: int = 0
    maps: int = 0
    build_seconds: float = 0.0
    reused: bool = False


def plan_match_chunks(
    match_row_counts: Iterable[Tuple[object, int]], max_rows: int
) -> List[Tuple[int, int]]:
    """Inclusive ``(first, last)`` match id ranges that cover every match once, in id order.

    Consecutive matches (by id) share a range while their rows stay within *max_rows*; a
    match with more rows than that has a range of its own. Matches without an id are left
    out (the evidence joins on the match id). Empty when an id is not an integer: the
    caller then builds one statement.
    """
    counts: Dict[int, int] = {}
    for match_id, rows in match_row_counts:
        if match_id is None:
            continue
        if isinstance(match_id, bool) or not isinstance(match_id, int):
            return []
        counts[match_id] = counts.get(match_id, 0) + int(rows)
    ranges: List[Tuple[int, int]] = []
    first: Optional[int] = None
    last = 0
    held = 0
    for match_id in sorted(counts):
        if first is not None and held + counts[match_id] > max_rows:
            ranges.append((first, last))
            first, held = None, 0
        if first is None:
            first = match_id
        last = match_id
        held += counts[match_id]
    if first is not None:
        ranges.append((first, last))
    return ranges


def _relation_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    try:
        con.execute(f"DESCRIBE SELECT * FROM {name}")
        return True
    except Exception:
        return False


def _quote(value: str) -> str:
    return value.replace("'", "''")


def _summary(con: duckdb.DuckDBPyConnection, *, build_seconds: float, reused: bool) -> EvidenceStatus:
    rows, maps = con.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT (match_id, map_partition)) FROM {EVIDENCE_TABLE}"
    ).fetchone()
    return EvidenceStatus(
        True, rows=int(rows), maps=int(maps), build_seconds=build_seconds, reused=reused
    )


def find(con: duckdb.DuckDBPyConnection, signature: str) -> Optional[EvidenceStatus]:
    """The evidence built earlier on this connection for *signature*, or registered by the caller."""
    if not (_relation_exists(con, _SIGNATURE_TABLE) and _relation_exists(con, EVIDENCE_TABLE)):
        return None
    row = con.execute(f"SELECT signature FROM {_SIGNATURE_TABLE}").fetchone()
    if not row or row[0] not in (signature, REGISTERED_SIGNATURE):
        return None
    return _summary(con, build_seconds=0.0, reused=True)


def _drop(con: duckdb.DuckDBPyConnection) -> None:
    for table in (EVIDENCE_TABLE, _SIGNATURE_TABLE):
        con.execute(f"DROP TABLE IF EXISTS {table}")


def ensure(
    con: duckdb.DuckDBPyConnection,
    *,
    player_rows_sql: Union[str, Sequence[str]],
    majority_table: str,
    scope_columns: Sequence[str],
    signature: str,
) -> EvidenceStatus:
    """Build (or reuse) the evidence. Idempotent per signature.

    ``player_rows_sql`` yields ``(scope..., round_num, round_instance_ordinal, team,
    vote_player)`` for the player rows of the run window, or is a sequence of such
    statements that hold whole matches each (their rows together are the window's).
    ``majority_table`` is the
    pooled majority-clan table of ``clan_majority`` (``k_player``, ``k_scope_<i>``,
    ``k_clan_norm``); ``scope_columns`` must hold ``match_id`` and ``map_partition``.
    """
    existing = find(con, signature)
    if existing is not None:
        return existing
    if not {"match_id", "map_partition"} <= set(scope_columns):
        return EvidenceStatus(False, "scope_without_match_and_map")

    started = time.perf_counter()
    _drop(con)
    join_sql = " AND ".join(
        [f"m.k_player = r.vote_player"]
        + [f"m.k_scope_{i} = r.{column}" for i, column in enumerate(scope_columns)]
    )
    statements = [player_rows_sql] if isinstance(player_rows_sql, str) else list(player_rows_sql)
    if not statements:
        return EvidenceStatus(False, "no_player_rows_statement")
    try:
        _build(con, statements, majority_table, join_sql)
    except Exception:
        _drop(con)
        raise
    con.execute(f"CREATE TEMP TABLE {_SIGNATURE_TABLE} AS SELECT '{_quote(signature)}' AS signature")
    return _summary(con, build_seconds=time.perf_counter() - started, reused=False)


def _build(
    con: duckdb.DuckDBPyConnection, statements: Sequence[str], majority_table: str, join_sql: str
) -> None:
    for index, rows_sql in enumerate(statements):
        evidence_sql = f"""
SELECT
    r.match_id, r.map_partition, r.round_num, r.round_instance_ordinal, r.team,
    m.k_clan_norm AS clan_norm,
    COUNT(DISTINCT r.vote_player) AS players
FROM ({rows_sql}) AS r
JOIN {majority_table} AS m ON {join_sql}
GROUP BY r.match_id, r.map_partition, r.round_num, r.round_instance_ordinal, r.team, m.k_clan_norm
"""
        if index == 0:
            con.execute(f"CREATE TEMP TABLE {EVIDENCE_TABLE} AS {evidence_sql}")
        else:
            con.execute(f"INSERT INTO {EVIDENCE_TABLE} {evidence_sql}")


def register(con: duckdb.DuckDBPyConnection, rows: Sequence[Dict[str, object]]) -> EvidenceStatus:
    """Use *rows* (``EVIDENCE_COLUMNS``) as the evidence of this connection.

    For callers that know the sides from another source (and for the tests of the
    stamp); ``ensure`` does not replace registered evidence.
    """
    _drop(con)
    con.execute(
        f"""
CREATE TEMP TABLE {EVIDENCE_TABLE} (
    match_id BIGINT, map_partition BIGINT, round_num INTEGER, round_instance_ordinal SMALLINT,
    team INTEGER, clan_norm VARCHAR, players BIGINT
)
"""
    )
    if rows:
        con.executemany(
            f"INSERT INTO {EVIDENCE_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)",
            [[row[column] for column in EVIDENCE_COLUMNS] for row in rows],
        )
    con.execute(f"CREATE TEMP TABLE {_SIGNATURE_TABLE} AS SELECT '{REGISTERED_SIGNATURE}' AS signature")
    return _summary(con, build_seconds=0.0, reused=False)
