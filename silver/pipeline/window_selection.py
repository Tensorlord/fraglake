"""Select the match_dates a silver run has to (re)build.

Selection follows new bronze data and matches released from deferral; there is no look-back setting.

Two modes, both without any write to the lake:

``incremental`` (scheduled runs)
    A date is selected when
      * a window run recorded it and did not finish (``unfinished_windows``), or
      * bronze holds a map for it that was ingested on or after the day silver
        last built that date (a late demo, a re-landed map), or
      * silver holds a map for the date that bronze no longer has under that
        date (the map moved to another date or vanished; the stale rows must
        go), or
      * silver never built the date and bronze ingested into it on or after the
        day of the latest silver build anywhere (a first demo for a date that
        had none yet). Dates older than that stay for backfill, so a first
        scheduled run on a partly built silver cannot turn into a full rebuild.

``backfill`` (operator run)
    The incremental selection plus every bronze date silver has no rows for.

Unfinished window runs: a window run records the dates of its window in ``unfinished_window_dates`` under its
output prefix before anything else and removes them when every commit and every step after the commits
succeeded. Both modes select the recorded dates of the compared prefix, whatever bronze and silver hold for
them. Not recorded, and so not selected for that reason: the dates of a window that never started (the later
windows after a failed one, a refused start) and of a run that died before it wrote its record.

``ingest_date`` is a calendar date, so "newer" means ``ingest_date >= the date
of the last silver build``: a demo landed later on the build day cannot be
ordered against the build and is taken. Rebuilding a date is idempotent and
bounded to that date, and the next run no longer selects it.

Deferred matches (``identity_resolution.defer_unresolved_matches``, see ``match_deferral``): the maps of
``deferred_match_maps`` under the compared prefix are judged again with the current identity data, without
storing evidence. In both modes the date of a released match is selected: no deferred map of it that bronze
still has under that date has a blocking ID. A date with deferral rows counts as built on the day they were
written, also when the date has no other silver row, and their maps count as silver maps. With deferral on
the selector needs the identity database and fails without it; with deferral off it reads neither.

``map_partition`` 0 is a single-map demo numbered 1 in bronze; both sides are
compared with partitions below 1 raised to 1.

With ``--match-date-from`` / ``--match-date-to`` the readers only read the
requested match_date range (both tables are partitioned by match_date), so the
cost follows the range, not the table. The one input that is not bounded by the
range, the day of the latest silver build anywhere (deferral rows included), is
read separately and only when the incremental rule needs it.

Reading from Delta metadata: the add actions of the bronze and silver logs (partition value, modification time and
the per-file statistics of ``ingest_date`` and ``transformation_timestamp``) are listed without reading any data
file. ``candidate_dates`` keeps the dates that could be selected: a date whose bronze files, by those statistics,
hold nothing ingested on or after the day silver built it and were not written since is left out without a read
(silver built it from those very files). The rule above then runs unchanged, with the map-set comparison, on the
candidates only. Whatever the metadata cannot show (no statistics for a column, a table not partitioned by
match_date) makes the date a candidate, or the run reads both tables as before. The day comparisons keep a
one-day margin, so a time zone or a rounding of a statistic cannot drop a date. ``--full-read`` skips the
metadata and compares every date of both tables; the metadata cannot show a file removed without a replacement
for a date that keeps other files, which only the full read finds.

The module can be run as ``python -m pipeline.window_selection``; it prints the
selection as one JSON line prefixed ``SILVER_SELECTION_JSON=``.
"""

from __future__ import annotations

import argparse
import functools
import importlib
import json
import logging
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Collection, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple

from cs_platform_common.lake_access import LakeSettings, LakeSettingsError
from cs_platform_common.lake_access import storage_options as lake_storage_options

MODE_INCREMENTAL = "incremental"
MODE_BACKFILL = "backfill"
MODES = (MODE_INCREMENTAL, MODE_BACKFILL)

SELECTION_OUTPUT_PREFIX = "SILVER_SELECTION_JSON="

BRONZE_TABLE = "round_events"
SILVER_TABLE = "match_metadata"

PARTITION_COLUMN = "partition.match_date"
# Day comparisons of statistics against the exact rule keep this margin: a time zone, a clock that runs apart
# from the writer's or the rounding of a timestamp statistic then cannot make a date look older than it is.
STATS_MARGIN = timedelta(days=1)
# "No statistics to tell": every ingest date counts as newer than it.
NO_STATISTICS_DAY = date.min

MapKey = Tuple[int, int]

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BronzeDateState:
    """What bronze holds for one match_date."""

    last_ingest_date: Optional[date]
    maps: FrozenSet[MapKey]


@dataclass(frozen=True)
class SilverDateState:
    """What silver holds for one match_date."""

    last_built_date: date
    maps: FrozenSet[MapKey]


@dataclass(frozen=True)
class DeferredMap:
    """One map of ``deferred_match_maps``: when it was deferred and whether it still has a blocking ID."""

    match_id: int
    map_partition: int
    match_date: date
    written_date: date
    blocked: bool


@dataclass(frozen=True)
class BronzeDateFiles:
    """What the add actions of the bronze log say about the files of one match_date."""

    last_written: date  # UTC day the newest file was added
    last_ingest_date: Optional[date]  # largest ingest_date of the files' statistics; None when a file has none


@dataclass(frozen=True)
class SilverDateFiles:
    """What the add actions of the silver log say about the files of one match_date."""

    # Day of the largest transformation_timestamp of the files' statistics, STATS_MARGIN earlier;
    # None when a file has none.
    last_built: Optional[date]


def _outside(day: date, date_from: Optional[date], date_to: Optional[date]) -> bool:
    return (date_from is not None and day < date_from) or (date_to is not None and day > date_to)


def released_matches(
    bronze: Mapping[date, BronzeDateState],
    deferred: Iterable[DeferredMap],
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
) -> List[Tuple[int, date]]:
    """The sorted ``(match_id, match_date)`` of the deferred matches that can be released now (pure function).

    A match is released when none of its deferred maps within the date limits that bronze still has under
    their date is blocked. A match bronze no longer has at all is not released: there is nothing to rebuild.
    """
    blocked: Dict[Tuple[int, date], bool] = {}
    for held in deferred:
        state = bronze.get(held.match_date)
        if _outside(held.match_date, date_from, date_to) or state is None:
            continue
        if (held.match_id, held.map_partition) not in state.maps:
            continue
        key = (held.match_id, held.match_date)
        blocked[key] = blocked.get(key, False) or held.blocked
    return sorted(key for key, is_blocked in blocked.items() if not is_blocked)


def _with_deferred(
    silver: Mapping[date, SilverDateState], deferred: Iterable[DeferredMap]
) -> Dict[date, SilverDateState]:
    """The silver state with the deferred maps in it: their date is built on the day they were written."""
    merged = dict(silver)
    for held in deferred:
        state = merged.get(held.match_date)
        built = held.written_date if state is None else max(state.last_built_date, held.written_date)
        maps = state.maps if state else frozenset()
        merged[held.match_date] = SilverDateState(built, maps | {(held.match_id, held.map_partition)})
    return merged


def select_dates(
    bronze: Mapping[date, BronzeDateState],
    silver: Mapping[date, SilverDateState],
    mode: str,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    latest_build_anywhere: Optional[Callable[[], Optional[date]]] = None,
    deferred: Sequence[DeferredMap] = (),
    unfinished: Iterable[date] = (),
) -> List[date]:
    """Return the sorted match_dates to process (pure function).

    ``latest_build_anywhere`` returns the day of the latest silver build over the whole table. Pass it when
    ``silver`` holds only the requested date range; it is called at most once, and only when a bronze date silver
    never built has to be compared with it. Without it, the latest build is taken from ``silver`` and
    ``deferred``. ``deferred`` are the judged maps of ``deferred_match_maps``. ``unfinished`` are the dates
    recorded by window runs that did not finish.
    """
    if mode not in MODES:
        raise ValueError(f"Unknown selection mode {mode!r}; expected one of {MODES}")

    latest_build_cache: List[Optional[date]] = []

    def latest_build() -> Optional[date]:
        if not latest_build_cache:
            if latest_build_anywhere is not None:
                latest_build_cache.append(latest_build_anywhere())
            else:
                latest_build_cache.append(max((s.last_built_date for s in silver.values()), default=None))
        return latest_build_cache[0]

    silver = _with_deferred(silver, deferred)
    selected = {day for _, day in released_matches(bronze, deferred, date_from, date_to)}
    selected.update(day for day in unfinished if not _outside(day, date_from, date_to))

    for day in set(bronze) | set(silver):
        if _outside(day, date_from, date_to):
            continue
        b = bronze.get(day)
        s = silver.get(day)
        bronze_maps = b.maps if b else frozenset()

        if s is not None and not s.maps <= bronze_maps:
            selected.add(day)  # stale rows: moved or vanished maps
        elif b is None:
            continue
        elif s is not None:
            if b.last_ingest_date is not None and b.last_ingest_date >= s.last_built_date:
                selected.add(day)
        elif mode == MODE_BACKFILL:
            selected.add(day)
        elif b.last_ingest_date is not None:
            latest = latest_build()
            if latest is not None and b.last_ingest_date >= latest:
                selected.add(day)

    return sorted(selected)


def to_ranges(days: Iterable[date]) -> List[Tuple[date, date]]:
    """Group dates into inclusive ranges of consecutive days (never spans a gap)."""
    ranges: List[Tuple[date, date]] = []
    for day in sorted(set(days)):
        if ranges and day == ranges[-1][1] + timedelta(days=1):
            ranges[-1] = (ranges[-1][0], day)
        else:
            ranges.append((day, day))
    return ranges


def candidate_dates(
    bronze: Mapping[date, BronzeDateFiles],
    silver: Mapping[date, SilverDateFiles],
    mode: str,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    latest_build: Callable[[], Optional[date]] = lambda: None,
    deferred_dates: Iterable[date] = (),
) -> List[date]:
    """The sorted match_dates that ``select_dates`` can select, from the files of the logs alone (pure function).

    Every date ``select_dates`` would select is in the result; a date may be in it without being selected, and the
    rule then decides on its rows. A date is left out only when silver built it from bronze files that have not
    changed since: nothing was ingested into it on or after the build day, no file was added after it, and silver
    holds no deferral row for it.

    ``latest_build`` returns a lower bound of the day of the latest silver build anywhere, deferral rows included
    (None: nothing was built; ``NO_STATISTICS_DAY``: unknown). It is called at most once, and only when a bronze
    date silver never built has to be compared with it.
    """
    if mode not in MODES:
        raise ValueError(f"Unknown selection mode {mode!r}; expected one of {MODES}")

    latest_build_cache: List[Optional[date]] = []

    def latest() -> Optional[date]:
        if not latest_build_cache:
            latest_build_cache.append(latest_build())
        return latest_build_cache[0]

    candidates = {day for day in deferred_dates if not _outside(day, date_from, date_to)}
    for day in set(bronze) | set(silver):
        if _outside(day, date_from, date_to):
            continue
        b = bronze.get(day)
        s = silver.get(day)
        if b is None:
            candidates.add(day)  # silver holds a date bronze no longer has: its rows are stale
        elif s is None:
            if mode == MODE_BACKFILL or b.last_ingest_date is None:
                candidates.add(day)
            else:
                built = latest()
                if built is not None and b.last_ingest_date >= built:
                    candidates.add(day)
        elif s.last_built is None or b.last_ingest_date is None:
            candidates.add(day)
        elif b.last_ingest_date >= s.last_built or b.last_written >= s.last_built:
            candidates.add(day)  # newly ingested, or a file added since the build (a file replaced)
    return sorted(candidates)


# ---------------------------------------------------------------------------
# Readers (DuckDB delta_scan over bronze and silver; read-only)
# ---------------------------------------------------------------------------

def _sql_quote(value: str) -> str:
    return value.replace("'", "''")


def _table_exists(path: str, storage_options: Optional[Dict[str, str]]) -> bool:
    from deltalake import DeltaTable

    return DeltaTable.is_deltatable(path, storage_options=storage_options)


def _match_date_filter(
    date_from: Optional[date], date_to: Optional[date], dates: Optional[Collection[date]] = None
) -> str:
    """SQL conjuncts limiting match_date to the inclusive range and to ``dates`` (partition filters).

    Empty without limits. ``dates`` must not be empty: the readers return before they build the filter.
    """
    conditions = []
    if date_from is not None:
        conditions.append(f"AND match_date >= DATE '{date_from.isoformat()}'")
    if date_to is not None:
        conditions.append(f"AND match_date <= DATE '{date_to.isoformat()}'")
    if dates is not None:
        ordered = sorted(dates)
        listed = ", ".join(f"DATE '{day.isoformat()}'" for day in ordered)
        conditions.append(
            f"AND match_date >= DATE '{ordered[0].isoformat()}' AND match_date <= DATE '{ordered[-1].isoformat()}'"
            f" AND match_date IN ({listed})"
        )
    return " ".join(conditions)


def read_bronze_state(
    con,
    bronze_table_path: str,
    storage_options: Optional[Dict[str, str]] = None,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    dates: Optional[Collection[date]] = None,
) -> Dict[date, BronzeDateState]:
    """Per match_date: last ingest_date and the (match_id, map_partition) set, within the date range if given.

    With ``dates`` only those match_dates are read.
    """
    if dates is not None and not dates:
        return {}
    if not _table_exists(bronze_table_path, storage_options):
        return {}
    path = _sql_quote(bronze_table_path)
    columns = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM delta_scan('{path}')").fetchall()}
    ingest = "max(ingest_date)" if "ingest_date" in columns else "NULL"
    rows = con.execute(
        f"""
        SELECT match_date, match_id, GREATEST(map_partition, 1) AS map_partition,
               CAST({ingest} AS DATE) AS last_ingest_date
        FROM delta_scan('{path}')
        WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND match_date IS NOT NULL
        {_match_date_filter(date_from, date_to, dates)}
        GROUP BY 1, 2, 3
        """
    ).fetchall()
    maps: Dict[date, set] = {}
    ingested: Dict[date, Optional[date]] = {}
    for day, match_id, partition, last_ingest in rows:
        maps.setdefault(day, set()).add((int(match_id), int(partition)))
        if last_ingest is not None and (ingested.get(day) is None or last_ingest > ingested[day]):
            ingested[day] = last_ingest
        ingested.setdefault(day, None)
    return {d: BronzeDateState(ingested.get(d), frozenset(m)) for d, m in maps.items()}


def read_silver_state(
    con,
    silver_table_path: str,
    storage_options: Optional[Dict[str, str]] = None,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    dates: Optional[Collection[date]] = None,
) -> Dict[date, SilverDateState]:
    """Per match_date: day of the last build and the (match_id, map_partition) set, within the date range if given.

    With ``dates`` only those match_dates are read.
    """
    if dates is not None and not dates:
        return {}
    if not _table_exists(silver_table_path, storage_options):
        return {}
    path = _sql_quote(silver_table_path)
    rows = con.execute(
        f"""
        SELECT match_date, match_id, GREATEST(map_partition, 1) AS map_partition,
               CAST(max(transformation_timestamp) AS DATE) AS built_date
        FROM delta_scan('{path}')
        WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND match_date IS NOT NULL
        {_match_date_filter(date_from, date_to, dates)}
        GROUP BY 1, 2, 3
        """
    ).fetchall()
    maps: Dict[date, set] = {}
    built: Dict[date, date] = {}
    for day, match_id, partition, built_date in rows:
        maps.setdefault(day, set()).add((int(match_id), int(partition)))
        if built_date is not None and (day not in built or built_date > built[day]):
            built[day] = built_date
    return {
        d: SilverDateState(built[d], frozenset(m)) for d, m in maps.items() if d in built
    }


def read_latest_silver_build(
    con,
    silver_table_path: str,
    storage_options: Optional[Dict[str, str]] = None,
    dates: Optional[Collection[date]] = None,
) -> Optional[date]:
    """Day of the latest silver build over the whole table (None for a missing or empty table).

    With ``dates`` only those match_dates are read: pass the dates that can hold the latest build.
    """
    if dates is not None and not dates:
        return None
    if not _table_exists(silver_table_path, storage_options):
        return None
    path = _sql_quote(silver_table_path)
    row = con.execute(
        f"""
        SELECT CAST(max(transformation_timestamp) AS DATE)
        FROM delta_scan('{path}')
        WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND match_date IS NOT NULL
        {_match_date_filter(None, None, dates)}
        """
    ).fetchone()
    return row[0] if row else None


def _day_of_epoch_us(microseconds: int) -> date:
    """The UTC date of a timestamp given in microseconds since the epoch."""
    return (datetime(1970, 1, 1) + timedelta(microseconds=microseconds)).date()


def _day_of_statistic(value: Any) -> Optional[date]:
    """The calendar day of a date or timestamp statistic (None when the file has none)."""
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else None


def _read_add_actions(path: str, storage_options: Optional[Dict[str, str]]) -> Dict[str, list]:
    """The flattened add actions of the table as lists per column; empty for a missing table or one without files."""
    if not _table_exists(path, storage_options):
        return {}
    import pyarrow as pa
    from deltalake import DeltaTable

    actions = pa.table(DeltaTable(path, storage_options=storage_options).get_add_actions(flatten=True))
    return actions.to_pydict() if actions.num_rows else {}


def _files_by_date(actions: Mapping[str, list], statistic: str) -> Optional[Dict[date, Tuple[date, Optional[date]]]]:
    """Per match_date: the UTC day of the newest file and the day of the largest ``statistic`` over its files.

    The statistic is None for a date when any file of it has none. None for the whole result when the table is
    not partitioned by match_date (the log then says nothing about dates).
    """
    days = actions.get(PARTITION_COLUMN)
    if days is None:
        return None
    statistics = actions.get(f"max.{statistic}") or [None] * len(days)
    newest: Dict[date, int] = {}
    largest: Dict[date, date] = {}
    unknown = set()
    for day, written_ms, value in zip(days, actions["modification_time"], statistics):
        if day is None:
            continue
        if isinstance(day, str):
            day = date.fromisoformat(day)
        newest[day] = max(newest.get(day, written_ms), written_ms)
        stat_day = _day_of_statistic(value)
        if stat_day is None:
            unknown.add(day)
        else:
            largest[day] = max(largest.get(day, stat_day), stat_day)
    return {
        day: (_day_of_epoch_us(written_ms * 1000), None if day in unknown else largest[day])
        for day, written_ms in newest.items()
    }


def read_bronze_files(
    bronze_table_path: str, storage_options: Optional[Dict[str, str]] = None
) -> Optional[Dict[date, BronzeDateFiles]]:
    """Per match_date: what the add actions of the bronze log say (no data file is read).

    None when the log cannot say it (the table is not partitioned by match_date); empty for a missing table.
    """
    actions = _read_add_actions(bronze_table_path, storage_options)
    if not actions:
        return {}
    per_date = _files_by_date(actions, "ingest_date")
    if per_date is None:
        return None
    return {day: BronzeDateFiles(written, ingested) for day, (written, ingested) in per_date.items()}


def read_silver_files(
    silver_table_path: str, storage_options: Optional[Dict[str, str]] = None
) -> Optional[Dict[date, SilverDateFiles]]:
    """Per match_date: what the add actions of the silver log say (no data file is read).

    None when the log cannot say it (the table is not partitioned by match_date); empty for a missing table.
    """
    actions = _read_add_actions(silver_table_path, storage_options)
    if not actions:
        return {}
    per_date = _files_by_date(actions, "transformation_timestamp")
    if per_date is None:
        return None
    return {
        day: SilverDateFiles(None if built is None else built - STATS_MARGIN)
        for day, (_, built) in per_date.items()
    }


def latest_build_from_files(silver: Mapping[date, SilverDateFiles]) -> Optional[date]:
    """A lower bound of the day of the latest silver build, from the log (None: no date; unknown: NO_STATISTICS_DAY)."""
    built = [files.last_built for files in silver.values()]
    if not built:
        return None
    if any(day is None for day in built):
        return NO_STATISTICS_DAY
    return max(built)


def latest_build_lower_bound(
    silver: Mapping[date, SilverDateFiles], latest_deferral: Optional[date]
) -> Optional[date]:
    """A lower bound of the day of the latest build anywhere: the silver files and the day of the latest deferral row.

    ``NO_STATISTICS_DAY`` when the files cannot tell, whatever the deferral says; None when nothing was built.
    """
    built = latest_build_from_files(silver)
    if built == NO_STATISTICS_DAY:
        return built
    return max((day for day in (built, latest_deferral) if day is not None), default=None)


def latest_build_dates(silver: Mapping[date, SilverDateFiles]) -> Optional[List[date]]:
    """The match_dates of silver that can hold the latest build (None: any of them, the log cannot tell).

    The statistics are within STATS_MARGIN of the exact day on either side, so a date whose lower bound is more
    than twice the margin below the newest lower bound cannot hold the latest build.
    """
    latest = latest_build_from_files(silver)
    if latest is None or latest == NO_STATISTICS_DAY:
        return None
    return sorted(day for day, files in silver.items() if files.last_built + 2 * STATS_MARGIN >= latest)


def read_deferred_rows(
    con,
    table_path: str,
    storage_options: Optional[Dict[str, str]] = None,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
) -> List[Dict[str, Any]]:
    """The ``deferred_match_maps`` rows within the date range, oldest first, as ``judge_stored_maps`` takes them.

    ``written_date`` is the UTC day the row was written. Empty for a missing table.
    """
    if not _table_exists(table_path, storage_options):
        return []
    path = _sql_quote(table_path)
    result = con.execute(
        f"""
        SELECT match_id, GREATEST(map_partition, 1) AS map_partition, match_date, map_name,
               has_event_states, observed_players, epoch_us(written_at) AS written_us
        FROM delta_scan('{path}')
        WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND match_date IS NOT NULL
        {_match_date_filter(date_from, date_to)}
        ORDER BY written_us, match_id, map_partition
        """
    )
    columns = [column[0] for column in result.description]
    rows = [dict(zip(columns, values)) for values in result.fetchall()]
    for row in rows:
        row["written_date"] = _day_of_epoch_us(row.pop("written_us"))
    return rows


def read_latest_deferral(
    con, table_path: str, storage_options: Optional[Dict[str, str]] = None
) -> Optional[date]:
    """Day of the latest deferral row over the whole table (None for a missing or empty table)."""
    if not _table_exists(table_path, storage_options):
        return None
    row = con.execute(
        f"SELECT max(epoch_us(written_at)) FROM delta_scan('{_sql_quote(table_path)}')"
    ).fetchone()
    return _day_of_epoch_us(row[0]) if row and row[0] is not None else None


def read_unfinished_dates(
    con,
    table_path: str,
    storage_options: Optional[Dict[str, str]] = None,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
) -> List[date]:
    """The sorted match_dates of ``unfinished_window_dates`` within the date range (empty for a missing table)."""
    if not _table_exists(table_path, storage_options):
        return []
    rows = con.execute(
        f"""
        SELECT DISTINCT match_date
        FROM delta_scan('{_sql_quote(table_path)}')
        WHERE match_date IS NOT NULL
        {_match_date_filter(date_from, date_to)}
        ORDER BY 1
        """
    ).fetchall()
    return [row[0] for row in rows]


def deferred_maps(rows: Sequence[Mapping[str, Any]], verdicts: Mapping[MapKey, Any]) -> List[DeferredMap]:
    """The rows of ``read_deferred_rows`` with their verdict of ``judge_stored_maps``."""
    return [
        DeferredMap(
            match_id=int(row["match_id"]),
            map_partition=int(row["map_partition"]),
            match_date=row["match_date"],
            written_date=row["written_date"],
            blocked=bool(verdicts[(int(row["match_id"]), int(row["map_partition"]))].blocking),
        )
        for row in rows
    ]


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Select the match_dates a silver run has to build (writes nothing to the lake)."
    )
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument("--config", default=None, help="Silver pipeline config (yaml)")
    parser.add_argument(
        "--output",
        default=None,
        help="Silver prefix to compare against (default: delta.silver_base_path of the config)",
    )
    parser.add_argument("--match-date-from", default=None)
    parser.add_argument("--match-date-to", default=None)
    parser.add_argument(
        "--full-read",
        action="store_true",
        help="Compare every date of both tables by reading them, without the Delta metadata shortcut",
    )
    parser.add_argument("--duckdb-threads", type=int, default=2)
    parser.add_argument("--duckdb-memory-limit", default=None)
    parser.add_argument("--duckdb-temp-directory", default=None)
    return parser


def _load_runtime_modules():
    """Import the DuckDB runtime through the package-qualified name.

    The silver image runs ``python -m pipeline.window_selection`` from ``/opt/silver``, where ``pipeline`` is the
    top-level package and the runtime modules' ``from ..enum_mappings`` imports fail. As ``local_runner`` does, put
    the silver directory and its parent on ``sys.path`` and import ``<silver dir name>.pipeline.*``.
    """
    silver_dir = Path(__file__).resolve().parent.parent
    for entry in (str(silver_dir.parent), str(silver_dir)):
        if entry not in sys.path:
            sys.path.insert(0, entry)
    package = silver_dir.name
    return tuple(
        importlib.import_module(f"{package}.pipeline.{name}")
        for name in (
            "config_loader",
            "duckdb_base_pipeline",
            "duckdb_runner",
            "identity_resolution",
            "match_deferral",
            "unfinished_windows",
        )
    )


def main(argv: Optional[List[str]] = None, *, environ: Optional[Mapping[str, str]] = None) -> int:
    """Print the selection. ``environ`` (default: the process environment) carries the ``OVH_S3_*`` contract.

    The identity database DSN is read as the silver run reads it (``build_identity_repository``).
    """
    args = build_argument_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)

    config_loader, base_pipeline, duckdb_runner, identity, match_deferral, unfinished_windows = (
        _load_runtime_modules()
    )
    load_config = config_loader.load_config
    _normalize_s3_path = base_pipeline._normalize_s3_path
    create_duckdb_connection = duckdb_runner.create_duckdb_connection
    try:
        settings = LakeSettings.from_environment(environ)
    except LakeSettingsError as exc:
        # The message names the variable, never a value.
        print(f"ERROR: lake settings are not configured: {exc}", file=sys.stderr)
        return 2

    silver_dir = Path(__file__).resolve().parent.parent

    config_path = args.config or str(silver_dir / "pipeline" / "config_local.yaml")
    config = load_config(config_path)
    # The same delta-rs options the pipelines use for their own reads (no unsafe rename).
    storage_options = lake_storage_options(settings, allow_unsafe_rename=False)

    silver_base = args.output or config.delta.silver_base_path
    if not silver_base:
        raise SystemExit("No silver prefix: pass --output or set delta.silver_base_path")
    repository = None
    if config.identity_resolution.defer_unresolved_matches is True:
        # Before any read: a run that cannot apply the rule must not select without it.
        repository, stats = identity.build_identity_repository(config)
        if repository is None:
            # The reason names a variable or a module, never a DSN.
            print(f"ERROR: deferral needs the identity repository: {stats.get('reason')}", file=sys.stderr)
            return 2
    bronze_path = _normalize_s3_path(config.get_bronze_table_path(BRONZE_TABLE))
    silver_path = _normalize_s3_path(silver_base.rstrip("/") + f"/{SILVER_TABLE}/")
    deferred_path = _normalize_s3_path(
        silver_base.rstrip("/") + f"/{match_deferral.DEFERRED_MATCH_MAPS_TABLE}/"
    )
    unfinished_path = _normalize_s3_path(
        silver_base.rstrip("/") + f"/{unfinished_windows.UNFINISHED_DATES_TABLE}/"
    )

    con = create_duckdb_connection(
        settings,
        threads=args.duckdb_threads,
        memory_limit=args.duckdb_memory_limit,
        temp_directory=args.duckdb_temp_directory,
    )
    date_from = date.fromisoformat(args.match_date_from) if args.match_date_from else None
    date_to = date.fromisoformat(args.match_date_to) if args.match_date_to else None
    deferred: List[DeferredMap] = []
    if repository is not None:
        rows = read_deferred_rows(con, deferred_path, storage_options, date_from, date_to)
        verdicts = match_deferral.judge_stored_maps(rows, repository, identity.import_shared_identity_api(config))
        deferred = deferred_maps(rows, verdicts)
    unfinished = read_unfinished_dates(con, unfinished_path, storage_options, date_from, date_to)

    @functools.lru_cache(maxsize=None)
    def latest_deferral() -> Optional[date]:
        return read_latest_deferral(con, deferred_path, storage_options)

    bronze_files = None if args.full_read else read_bronze_files(bronze_path, storage_options)
    silver_files = None if args.full_read else read_silver_files(silver_path, storage_options)
    from_metadata = bronze_files is not None and silver_files is not None
    bounded = date_from is not None or date_to is not None
    if from_metadata:

        def latest_build_by_files() -> Optional[date]:
            return latest_build_lower_bound(silver_files, latest_deferral() if repository is not None else None)

        candidates = candidate_dates(
            bronze_files,
            silver_files,
            args.mode,
            date_from,
            date_to,
            latest_build=latest_build_by_files,
            deferred_dates=[held.match_date for held in deferred],
        )
        bronze = read_bronze_state(con, bronze_path, storage_options, date_from, date_to, dates=candidates)
        silver = read_silver_state(con, silver_path, storage_options, date_from, date_to, dates=candidates)
        latest_dates = latest_build_dates(silver_files)
        logger.info(
            "Window selection from Delta metadata: %d dates to compare of %d bronze and %d silver dates",
            len(candidates), len(bronze_files), len(silver_files),
        )
    else:
        bronze = read_bronze_state(con, bronze_path, storage_options, date_from, date_to)
        silver = read_silver_state(con, silver_path, storage_options, date_from, date_to)
        latest_dates = None
    released = sorted({match_id for match_id, _ in released_matches(bronze, deferred, date_from, date_to)})

    def latest_build_of_the_table() -> Optional[date]:
        days_built = [read_latest_silver_build(con, silver_path, storage_options, dates=latest_dates)]
        if repository is not None:
            days_built.append(latest_deferral())
        return max((day for day in days_built if day is not None), default=None)

    days = select_dates(
        bronze,
        silver,
        args.mode,
        date_from,
        date_to,
        latest_build_anywhere=latest_build_of_the_table if bounded or from_metadata else None,
        deferred=deferred,
        unfinished=unfinished,
    )
    ranges = to_ranges(days)
    logger.info(
        "Window selection (%s): %d bronze dates, %d silver dates, %d deferred maps, %d released matches, "
        "%d unfinished dates -> %d dates in %d range(s)",
        args.mode, len(bronze), len(silver), len(deferred), len(released), len(unfinished), len(days), len(ranges),
    )
    payload = {
        "mode": args.mode,
        "dates": [d.isoformat() for d in days],
        "ranges": [[a.isoformat(), b.isoformat()] for a, b in ranges],
        "released_matches": released,
    }
    print(SELECTION_OUTPUT_PREFIX + json.dumps(payload), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
