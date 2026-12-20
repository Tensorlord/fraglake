"""Refuse to land a demo whose kill sequence another map key already holds in a bronze ``kill_events`` table.

"The same kill sequence" is the definition of ``kill_sequence``, which silver's rejected-maps rule reads too.
"Team names" of a demo are how many of its match's two HLTV team names its clans carry (``count_teams_among_clans``).

A demo (the kill rows of one map key about to be landed) is

- landed again when its own key already holds the sequence: a reprocessing of what is there;
- landed over the keys that hold its sequence when it carries more team names than every one of them: they are
  a foreign copy that landed first. Bronze then holds the game under both keys, silver's ``duplicate_recording``
  rule rejects the copy with fewer team names when its date is rebuilt, and the landing is reported
  (``DuplicateCheck.landed_over``) so that someone reruns silver for that date;
- refused when the table holds its sequence under another key and it carries equally many or fewer team names;
- refused when another demo of the same batch is the same game and carries more team names. Demos of a batch that
  carry equally many are all landed: silver decides between them with more evidence.

The check reads before the write, so two runs that land the same game at the same moment can both pass it.
Silver's rule rejects one of the two maps then.
"""

from __future__ import annotations

import logging
import operator
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import reduce
from typing import Any

from cs_data_pipeline.identity_resolution.normalization import count_teams_among_clans
from cs_data_pipeline.utils.kill_sequence import KILL_SEQUENCE_COLUMNS, kill_sequences_sql, map_partition_key_sql

logger = logging.getLogger(__name__)

KILL_EVENTS_TABLE = "kill_events"
# Columns the check reads, of the incoming demos and of the landed table.
CHECK_COLUMNS = (*KILL_SEQUENCE_COLUMNS, "killer_clan_name", "victim_clan_name", "team1_name", "team2_name")
# The landed rows also give the date of a holder that a demo lands over: the silver date to rebuild.
LANDED_COLUMNS = (*CHECK_COLUMNS, "match_date")
# Searching the landed table touches every one of its files (hundreds of small ones) and is latency-bound,
# so many files are in flight at once, on as many Arrow I/O threads.
_READ_IO_THREADS = 48
_READ_FILES = 64
# Up to this many candidate matches are filtered as equalities (see _match_filter). Comparing every file and
# row with each id costs more the more ids there are: beyond some tens, reading all files with isin is faster.
_MAX_EQUALITY_MATCHES = 20

MapKey = tuple[int, int]


@dataclass(frozen=True)
class DuplicateCheck:
    """What the check decided for the incoming map keys; a key in neither mapping is landed without a note.

    ``refused``: the keys that must not be landed, each with why. ``landed_over``: the keys that are landed
    although other landed keys hold their game, each with a note naming those keys and their dates.
    """

    refused: dict[MapKey, str]
    landed_over: dict[MapKey, str]


@dataclass(frozen=True)
class CheckedResults:
    """Per-demo processing results after the check, and the notes of the demos landed over a holder by map key."""

    results: list[dict[str, Any]]
    landed_over: dict[MapKey, str]


def open_landed_kills(table_uri: str, storage_options: Mapping[str, str]) -> Any | None:
    """The bronze ``kill_events`` table as a pyarrow dataset; None when nothing was landed there yet."""
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    try:
        table = DeltaTable(table_uri, storage_options=dict(storage_options))
    except TableNotFoundError:
        return None
    return table.to_pyarrow_dataset()


def _read(dataset: Any, columns: Sequence[str], row_filter: Any) -> Any:
    import pyarrow as pa

    io_threads = pa.io_thread_count()
    pa.set_io_thread_count(max(io_threads, _READ_IO_THREADS))
    try:
        return dataset.to_table(columns=list(columns), filter=row_filter, fragment_readahead=_READ_FILES)
    finally:
        pa.set_io_thread_count(io_threads)


def _match_filter(match_ids: Sequence[int]) -> Any:
    """The rows of ``match_ids``, written so that the read skips the files that cannot hold them.

    pyarrow 16.1.0, which the Airflow stack pins, skips no file on ``isin`` and downloads the columns of all of
    them. It does compare equalities with the min/max values of each file.
    """
    import pyarrow.dataset as ds

    field = ds.field("match_id")
    if len(match_ids) > _MAX_EQUALITY_MATCHES:
        return field.isin(match_ids)
    return reduce(operator.or_, (field == match_id for match_id in match_ids))


def _sequences(con: Any, relation: str) -> list[tuple[MapKey, str]]:
    return [
        ((match_id, map_partition), sequence)
        for match_id, map_partition, sequence in con.execute(
            f"SELECT match_id, map_partition, kill_sequence FROM ({kill_sequences_sql(relation)}) AS copies "
            "ORDER BY match_id, map_partition, kill_sequence"
        ).fetchall()
    ]


def _teams_carried(con: Any, relation: str, key: MapKey) -> int:
    """How many of the HLTV team names of map ``key`` the clan names of its rows in ``relation`` carry."""
    where = f"WHERE CAST(match_id AS BIGINT) = ? AND {map_partition_key_sql()} = ?"
    teams = con.execute(
        f"SELECT ANY_VALUE(team1_name), ANY_VALUE(team2_name) FROM {relation} {where}", list(key)
    ).fetchone()
    clans = con.execute(
        f"SELECT killer_clan_name FROM {relation} {where} UNION SELECT victim_clan_name FROM {relation} {where}",
        [*key, *key],
    ).fetchall()
    return count_teams_among_clans(
        [name for name in teams if name is not None], [row[0] for row in clans if row[0] is not None]
    )


def _register_landed_candidates(con: Any, landed: Any, incoming: str) -> str | None:
    """Register the landed rows of every match that can hold an incoming sequence; None when there is none.

    Equal sequences share their first kill, so only the matches that hold the first ``(tick, victim)`` of an
    incoming copy are read in full.
    """
    import pyarrow.dataset as ds

    anchors = set(
        con.execute(
            f"""
SELECT arg_min(tick, (tick, victim_steam_id)), arg_min(victim_steam_id, (tick, victim_steam_id))
FROM {incoming}
WHERE tick IS NOT NULL AND victim_steam_id IS NOT NULL
GROUP BY match_id, map_partition, ingest_date
"""
        ).fetchall()
    )
    if not anchors:
        return None
    hits = _read(
        landed,
        ("match_id", "tick", "victim_steam_id"),
        ds.field("tick").isin(sorted({tick for tick, _ in anchors}))
        & ds.field("victim_steam_id").isin(sorted({victim for _, victim in anchors})),
    )
    match_ids = sorted(
        {
            match_id
            for match_id, tick, victim in zip(
                hits.column("match_id").to_pylist(),
                hits.column("tick").to_pylist(),
                hits.column("victim_steam_id").to_pylist(),
            )
            if (tick, victim) in anchors
        }
    )
    if not match_ids:
        return None
    con.register("landed_candidates", _read(landed, LANDED_COLUMNS, _match_filter(match_ids)))
    return "landed_candidates"


def _match_dates(con: Any, relation: str, key: MapKey) -> str:
    """The ``match_date`` values of map ``key``'s rows in ``relation``."""
    where = f"WHERE CAST(match_id AS BIGINT) = ? AND {map_partition_key_sql()} = ?"
    dates = con.execute(
        f"SELECT DISTINCT CAST(match_date AS VARCHAR) FROM {relation} {where} ORDER BY 1", list(key)
    ).fetchall()
    return ", ".join(str(row[0]) for row in dates) or "unknown"


def _refuse_within_batch(
    con: Any, keys: set[MapKey], carried: dict[MapKey, int], refused: dict[MapKey, str]
) -> list[MapKey]:
    """The keys of one game in a batch that may land: those carrying the most team names.

    The others go to ``refused``. ``carried`` holds the counts known so far and is completed.
    """
    if len(keys) < 2:
        return sorted(keys)
    for key in keys:
        if key not in carried:
            carried[key] = _teams_carried(con, "incoming", key)
    most = max(carried[key] for key in keys)
    kept = sorted(key for key in keys if carried[key] == most)
    for key in sorted(keys - set(kept)):
        refused[key] = (
            f"duplicate demo: match {key[0]} map {key[1]} has the same kill sequence as "
            f"{', '.join(f'match {m} map {p}' for m, p in kept)} of the same batch, whose clans carry "
            f"{most} of their match's 2 team names against {carried[key]} here. Not landed."
        )
    if len(kept) > 1:
        logger.warning(
            "Landing maps %s although they hold the same game: their team names do not decide between "
            "them, silver's rejected-maps rule will.",
            kept,
        )
    return kept


def check_duplicate_demos(incoming_kills: Any, landed: Any | None) -> DuplicateCheck:
    """Which map keys of the incoming kill rows are refused and which land over a holder of their game.

    ``incoming_kills`` is an Arrow table of the demos' ``kill_events`` rows (at least ``CHECK_COLUMNS``);
    ``landed`` is the target's ``open_landed_kills`` dataset (None: nothing landed yet).
    """
    import duckdb

    con = duckdb.connect()
    try:
        con.register("incoming", incoming_kills)
        incoming = _sequences(con, "incoming")
        if not incoming:
            return DuplicateCheck(refused={}, landed_over={})

        landed_keys: dict[str, set[MapKey]] = {}
        candidates = None if landed is None else _register_landed_candidates(con, landed, "incoming")
        if candidates:
            for key, sequence in _sequences(con, candidates):
                landed_keys.setdefault(sequence, set()).add(key)

        # The incoming keys of each game, without the reprocessings of a key that holds it already.
        games: dict[str, set[MapKey]] = {}
        for key, sequence in incoming:
            if key not in landed_keys.get(sequence, set()):
                games.setdefault(sequence, set()).add(key)

        refused: dict[MapKey, str] = {}
        landed_over: dict[MapKey, str] = {}
        for sequence, keys in games.items():
            holders = sorted(landed_keys.get(sequence, set()))
            carried: dict[MapKey, int] = {}
            held: dict[MapKey, int] = {}
            if holders:
                held = {holder: _teams_carried(con, candidates, holder) for holder in holders}
                most_held = max(held.values())
                others = ", ".join(
                    f"match {holder[0]} map {holder[1]} ({count} of 2 team names)" for holder, count in held.items()
                )
                for key in sorted(keys):
                    carried[key] = _teams_carried(con, "incoming", key)
                    if carried[key] > most_held:
                        continue
                    refused[key] = (
                        f"duplicate demo: match {key[0]} map {key[1]} has the same kill sequence as {others}, "
                        f"already in bronze; this demo's clans carry {carried[key]} of its match's 2 team names, "
                        "not more than every one of them. Not landed. If the landed map is the wrong one, delete "
                        "its bronze slice and reprocess this demo."
                    )
                keys = keys - set(refused)
            kept = _refuse_within_batch(con, keys, carried, refused)
            if not holders:
                continue
            superseded = ", ".join(
                f"match {holder[0]} map {holder[1]} ({count} of 2 team names, match_date "
                f"{_match_dates(con, candidates, holder)})"
                for holder, count in held.items()
            )
            for key in kept:
                landed_over[key] = (
                    f"match {key[0]} map {key[1]} ({carried[key]} of 2 team names) landed although {superseded} "
                    "holds the same kill sequence in bronze. Rebuild silver for that match_date so that its "
                    "duplicate_recording rule rejects the copy with fewer team names."
                )
        return DuplicateCheck(
            refused=refused, landed_over={key: note for key, note in landed_over.items() if key not in refused}
        )
    finally:
        con.close()


def refuse_duplicate_results(results: Iterable[Mapping[str, Any]], landed: Any | None) -> CheckedResults:
    """Per-demo processing results with every demo that must not be landed turned into a failed result.

    A result is checked when it succeeded and its ``parquet_files`` hold a ``kill_events`` file. Every other
    result is returned unchanged; a refused one gets ``success = False`` and the reason in ``error_message``.
    The notes of the demos that land over a holder of their game come with the results.
    """
    import duckdb

    checked = [dict(result) for result in results]
    kill_files: dict[int, str] = {}
    for index, result in enumerate(checked):
        if not result.get("success", True):
            continue
        for path in result.get("parquet_files") or []:
            if str(path).replace("\\", "/").rsplit("/", 1)[-1] == f"{KILL_EVENTS_TABLE}.parquet":
                kill_files[index] = str(path)

    if not kill_files:
        return CheckedResults(results=checked, landed_over={})
    con = duckdb.connect()
    try:
        # Read together: the demos of a batch are compared with each other, and their column types can differ.
        incoming = con.execute(
            f"SELECT {', '.join(CHECK_COLUMNS)} FROM read_parquet(?, union_by_name = true)",
            [list(kill_files.values())],
        ).fetch_arrow_table()
        check = check_duplicate_demos(incoming, landed)
        refused = check.refused
        for index, path in kill_files.items():
            keys = con.execute(
                f"SELECT DISTINCT CAST(match_id AS BIGINT), {map_partition_key_sql()} FROM read_parquet(?)",
                [path],
            ).fetchall()
            reasons = [refused[key] for key in sorted(keys) if key in refused]
            if reasons:
                logger.error("%s", " ".join(reasons))
                checked[index].update(success=False, error_message=" ".join(reasons))
    finally:
        con.close()
    landed_over = {key: check.landed_over[key] for key in sorted(check.landed_over)}
    for note in landed_over.values():
        logger.warning("Duplicate demo landed over a holder: %s", note)
    return CheckedResults(results=checked, landed_over=landed_over)
