"""Kills of each played attempt of a round.

A restored or restarted round keeps its round number, so the kill rows of one round number can hold
several attempts. One attempt is ``(round_num, round_start_tick, segment between restore bursts)``:
a restart has its own round start tick, a restore does not and is told by its burst
(``cs_platform_common.restore_burst``). The World self-kill rows of a burst are not kills, and the
rows of round 1 from before its live start are not part of the map.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Sequence

import pyarrow as pa
from cs_platform_common.restore_burst import restore_burst_ticks_sql, world_self_kill_sql

_KILL_SCHEMA = pa.schema(
    [
        ("round_num", pa.int64()),
        ("tick", pa.int64()),
        ("round_start_tick", pa.int64()),
        ("weapon_type", pa.int64()),
        ("killer_steam_id", pa.int64()),
        ("victim_steam_id", pa.int64()),
        ("killer_name", pa.string()),
        ("victim_name", pa.string()),
    ]
)
# Without a value here a kill row cannot be placed in an attempt.
_PLACING_COLUMNS = ("tick", "round_start_tick")
_ATTEMPT_COLUMNS = ("round_num", "round_start_tick")


class KillCountInputError(ValueError):
    """The kill rows lack something the per-attempt count needs."""

    def __init__(self, detail: str) -> None:
        super().__init__(f"Kill count input missing: {detail}")


def _live_start_tick(round_event_rows: Sequence[Mapping[str, Any]]) -> int | None:
    """Start tick of the round 1 that was played to its end; None when the map shows none.

    "Ended" is ``end_tick > start_tick``: the parser writes end tick 0 for a round start without an
    end, and a merge of parts shifts that 0 by the part's tick offset along with the start tick.
    """
    starts = [
        row["start_tick"]
        for row in round_event_rows
        if row.get("round_num") == 1
        and row.get("start_tick") is not None
        and (row.get("end_tick") or 0) > row["start_tick"]
    ]
    return max(starts, default=None)


def most_kills_in_one_attempt(
    kill_rows: Sequence[Mapping[str, Any]],
    round_event_rows: Sequence[Mapping[str, Any]],
) -> Dict[int, int]:
    """For each round number with kills, the kill count of its attempt with the most kills.

    Rows with no positive round_num belong to no round and are ignored. Raises
    `KillCountInputError` when a column is absent or a row cannot be placed in an attempt.
    """
    rows = [row for row in kill_rows if (row.get("round_num") or 0) > 0]
    absent = [name for name in _KILL_SCHEMA.names if any(name not in row for row in rows)]
    if absent:
        raise KillCountInputError(f"kill_events has no column(s) {absent}")
    empty = [name for name in _PLACING_COLUMNS if any(row[name] is None for row in rows)]
    if empty:
        raise KillCountInputError(f"kill_events has rows without a value in {empty}")

    live_start = _live_start_tick(round_event_rows)
    if live_start is not None:
        rows = [
            row for row in rows if row["round_num"] != 1 or row["round_start_tick"] >= live_start
        ]
    if not rows:
        return {}

    import duckdb

    same_attempt_start = " AND ".join(f"b.{name} = k.{name}" for name in _ATTEMPT_COLUMNS)
    query = f"""
WITH bursts AS ({restore_burst_ticks_sql("kill_rows", _ATTEMPT_COLUMNS)}),
flagged AS (
    SELECT round_num, round_start_tick, tick,
           COALESCE({world_self_kill_sql()}, FALSE) AS is_world_self_kill
    FROM kill_rows
),
placed AS (
    SELECT k.round_num, k.round_start_tick,
           (SELECT COUNT(*) FROM bursts AS b
            WHERE {same_attempt_start} AND b.tick < k.tick) AS segment
    FROM flagged AS k
    WHERE NOT (k.is_world_self_kill AND EXISTS (
        SELECT 1 FROM bursts AS b WHERE {same_attempt_start} AND b.tick = k.tick))
),
attempts AS (
    SELECT round_num, COUNT(*) AS kills
    FROM placed
    GROUP BY round_num, round_start_tick, segment
)
SELECT round_num, MAX(kills) FROM attempts GROUP BY round_num
"""
    with duckdb.connect(database=":memory:") as connection:
        connection.register("kill_rows", pa.Table.from_pylist(rows, schema=_KILL_SCHEMA))
        return {int(round_num): int(kills) for round_num, kills in connection.execute(query).fetchall()}
