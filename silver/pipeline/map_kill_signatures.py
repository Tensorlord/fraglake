"""Per-map kill signatures: what the duplicate-recording and map-name checks need to know about a map.

Both checks compare a map with every other map ever recorded: two map keys with an equal kill sequence hold one
game, and a map name is judged against the reference layout of its name over all maps. Reading all bronze kill rows
for that is slow, and what the checks use of a map is small. The signature of a map key holds exactly that, one row
per key (``SIGNATURE_SCHEMA``):

- the evidence of the duplicate rule: the match date, the HLTV team names, the clan names of the demo, and the
  digests of the kill sequences of its recorded copies (``kill_sequence.kill_sequences_sql``);
- the layout features of the map name (``map_layout.map_layout_features_sql``);
- ``definition``: a digest of the SQL that computes the signature. Rows computed by another definition are not
  comparable with the current ones, so a table that holds one is built again;
- ``bronze_files_digest``: a digest of the data files of bronze ``kill_events`` that held the row's ``match_date``
  when the signature was computed. Other files mean the date may hold other kill rows (a late demo, a new ingest
  copy, a removed map, a compaction), so its stored rows are not used as they are.

The signatures live in a silver Delta table partitioned by ``match_date``. The run that reads a window computes
the signatures of the window's maps from bronze and of every other stored date whose bronze files are not the ones
its rows were computed from, writes them to the table, drops the dates bronze no longer lists, and compares the
window's maps with the signatures of all dates (``refresh_map_signatures``). One command builds the whole table from
bronze (``python -m silver.pipeline.rebuild_map_kill_signatures``).

A map key is assumed to lie in one ``match_date`` partition of bronze, as it does in silver.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Collection, Mapping, Optional, Set, Tuple

import pyarrow as pa

from .duckdb_partition_normalization import normalized_map_partition_projection_sql
from .map_layout import LAYOUT_FEATURE_COLUMNS, map_layout_features_sql
from .shared_package_path import ensure_shared_package_path

logger = logging.getLogger(__name__)

# Name of the silver table that holds the signatures (a directory next to the silver entity tables).
SIGNATURE_TABLE_NAME = "map_kill_signatures"

# Columns of the bronze kill relation the signatures are computed from.
BRONZE_KILL_COLUMNS = (
    "match_id",
    "map_partition",
    "ingest_date",
    "match_date",
    "tick",
    "victim_steam_id",
    "killer_clan_name",
    "victim_clan_name",
    "team1_name",
    "team2_name",
    "map_name",
    "round_num",
    "victim_pos",
)

SIGNATURE_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("match_date", pa.date32()),
        ("team1_name", pa.string()),
        ("team2_name", pa.string()),
        ("clan_names", pa.list_(pa.string())),
        ("kill_sequences", pa.list_(pa.string())),
        ("map_name", pa.string()),
        *((name, pa.float64()) for name in LAYOUT_FEATURE_COLUMNS),
        ("definition", pa.string()),
        ("bronze_files_digest", pa.string()),
    ]
)

# The kill rows are registered under this name for the signature SQL.
_KILL_ROWS = "map_kill_signature_kill_rows"

# A list column that is empty in every row of a file of the stored table is read as NULL: delta-rs counts an empty list
# as a null in the file statistics. The signature SQL gives no NULL list, so a stored NULL is an empty list.
_STORED_LISTS_SQL = ", ".join(
    f"COALESCE({column.name}, []) AS {column.name}" for column in SIGNATURE_SCHEMA if pa.types.is_list(column.type)
)

KillSequencesSql = Callable[[str], str]
KillReader = Callable[[Optional[Set[date]]], pa.Table]


def load_kill_sequences_sql() -> KillSequencesSql:
    """The shared definition of "the same kill sequence" (``cs_data_pipeline.utils.kill_sequence``).

    Raises when the pipeline package cannot be imported (``CS_IDENTITY_PACKAGE_PATH`` unset in a deployment
    that needs it): a run that cannot apply the definition must not pass as one that found no duplicate.
    """
    ensure_shared_package_path(module_file=__file__)
    from cs_data_pipeline.utils.kill_sequence import kill_sequences_sql

    return kill_sequences_sql


def _signature_select_sql(kill_relation: str, kill_sequences_sql: KillSequencesSql) -> str:
    """The SELECT of the signature columns (without ``definition``) over the bronze kill rows of ``kill_relation``."""
    layout_columns = ", ".join(f"layout.{name}" for name in LAYOUT_FEATURE_COLUMNS)
    return f"""
WITH signature_kills AS (
    SELECT
        CAST(match_id AS BIGINT) AS match_id,
        {normalized_map_partition_projection_sql()},
        ingest_date,
        match_date,
        tick,
        victim_steam_id,
        killer_clan_name,
        victim_clan_name,
        team1_name,
        team2_name,
        map_name,
        round_num,
        victim_pos.x AS victim_x,
        victim_pos.y AS victim_y
    FROM {kill_relation}
    WHERE match_id IS NOT NULL AND map_partition IS NOT NULL
),
keys AS (
    SELECT match_id, map_partition, MIN(match_date) AS match_date, MIN(team1_name) AS team1_name,
           MIN(team2_name) AS team2_name
    FROM signature_kills
    GROUP BY match_id, map_partition
),
clans AS (
    SELECT match_id, map_partition, list_sort(list(DISTINCT clan_name)) AS clan_names
    FROM (
        SELECT match_id, map_partition, killer_clan_name AS clan_name FROM signature_kills
        UNION ALL
        SELECT match_id, map_partition, victim_clan_name FROM signature_kills
    ) AS names
    WHERE clan_name IS NOT NULL
    GROUP BY match_id, map_partition
),
sequences AS (
    SELECT match_id, map_partition, list_sort(list(DISTINCT kill_sequence)) AS kill_sequences
    FROM ({kill_sequences_sql("signature_kills")}) AS copies
    GROUP BY match_id, map_partition
),
layout AS (
    {map_layout_features_sql("signature_kills")}
)
SELECT
    keys.match_id,
    keys.map_partition,
    keys.match_date,
    keys.team1_name,
    keys.team2_name,
    COALESCE(clans.clan_names, CAST([] AS VARCHAR[])) AS clan_names,
    COALESCE(sequences.kill_sequences, CAST([] AS VARCHAR[])) AS kill_sequences,
    layout.map_name,
    {layout_columns}
FROM keys
LEFT JOIN clans USING (match_id, map_partition)
LEFT JOIN sequences USING (match_id, map_partition)
LEFT JOIN layout USING (match_id, map_partition)
ORDER BY keys.match_id, keys.map_partition
"""


def signature_definition(kill_sequences_sql: KillSequencesSql) -> str:
    """Digest of the SQL that computes the signatures: it changes with the kill-sequence or layout definition."""
    text = _signature_select_sql("kill_rows", kill_sequences_sql) + str(SIGNATURE_SCHEMA)
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def compute_map_signatures(con: Any, kills: pa.Table, kill_sequences_sql: KillSequencesSql) -> pa.Table:
    """The signatures (``SIGNATURE_SCHEMA``) of every map key of ``kills``, a table of ``BRONZE_KILL_COLUMNS``.

    ``bronze_files_digest`` is NULL: the kill rows do not say which files held them.
    """
    if kills.num_rows == 0:
        return SIGNATURE_SCHEMA.empty_table()
    definition = signature_definition(kill_sequences_sql)
    con.register(_KILL_ROWS, kills)
    try:
        computed = con.execute(
            f"SELECT *, '{definition}' AS definition, CAST(NULL AS VARCHAR) AS bronze_files_digest "
            f"FROM ({_signature_select_sql(_KILL_ROWS, kill_sequences_sql)})"
        ).arrow()
        # Read before the registration goes: a reader scans ``kills`` only when it is read.
        if isinstance(computed, pa.RecordBatchReader):
            computed = computed.read_all()
    finally:
        con.unregister(_KILL_ROWS)
    return computed.cast(SIGNATURE_SCHEMA)


@dataclass(frozen=True)
class MapSignatures:
    """The signatures a run compares and the rows it stores."""

    relation: str  # temp table with the signatures of all maps, ``SIGNATURE_SCHEMA``
    to_store: pa.Table  # the rows the run writes to the signature table
    replace_all: bool  # True: ``to_store`` replaces the whole table; False: the run's date window and ``outdated_dates``
    # Stored dates outside the window whose bronze files changed (``to_store`` holds their new rows) or that bronze
    # no longer lists (no row). Empty when ``replace_all``.
    outdated_dates: Tuple[date, ...]
    maps: int
    recomputed_dates: int  # dates read from bronze in this run
    rebuilt: Optional[str]  # why the whole table was built from bronze, None when the stored one was used


def in_window(day: date, window: Tuple[Optional[date], Optional[date]]) -> bool:
    start, end = window
    return (start is None or day >= start) and (end is None or day <= end)


def _files_digest(files: Collection[str]) -> str:
    return hashlib.md5("\n".join(sorted(files)).encode("utf-8")).hexdigest()


def _with_files_digests(signatures: pa.Table, digests: Mapping[date, str]) -> pa.Table:
    """``signatures`` with the ``bronze_files_digest`` of the date of each row (NULL for a date not listed)."""
    index = signatures.schema.get_field_index("bronze_files_digest")
    values = [digests.get(day) for day in signatures.column("match_date").to_pylist()]
    return signatures.set_column(index, SIGNATURE_SCHEMA.field(index), pa.array(values, pa.string()))


def _stored_is_current(stored: pa.Table, definition: str) -> Optional[str]:
    """None when ``stored`` can be compared with current signatures, else why it cannot."""
    if not set(SIGNATURE_SCHEMA.names) <= set(stored.column_names):
        return "the stored signatures lack columns of the current schema"
    if set(stored.column("definition").unique().to_pylist()) - {definition}:
        return "the stored signatures were computed by another definition"
    return None


def refresh_map_signatures(
    con: Any,
    relation: str,
    *,
    kill_sequences_sql: KillSequencesSql,
    bronze_files: Mapping[date, Collection[str]],
    read_kills: KillReader,
    stored: Optional[pa.Table],
    window: Tuple[Optional[date], Optional[date]],
) -> MapSignatures:
    """Create temp table ``relation`` with the signatures of all maps; say what to store.

    ``bronze_files`` are the data files of each ``match_date`` partition of bronze kill rows
    (``delta_snapshots.partition_files``), ``read_kills(dates)`` reads the bronze kill rows
    (``BRONZE_KILL_COLUMNS``) of those dates, or of all dates when ``dates`` is None. The rows it gives are those
    of the listed files or of later ones: a digest that is older than its rows only computes a date once more.
    ``stored`` is the signature table as it is (None when there is none) and ``window`` the run's inclusive
    date bounds (None = open).

    With a window and a usable stored table, the signatures of the window's dates are computed from bronze and
    replace the stored ones of the window. A stored date outside the window is used as it is while bronze lists
    the files its rows were computed from; with other files it is computed from bronze and stored again, and a
    date bronze no longer lists is dropped. A bronze date that the table does not hold yet (not read by any run
    so far) is computed too and compared, but not stored: its own window stores it. Without a window, without a
    table, or with a table of another definition or without the current columns, the signatures of all of bronze
    are computed and the whole table is replaced.
    """
    definition = signature_definition(kill_sequences_sql)
    digests = {day: _files_digest(files) for day, files in bronze_files.items()}
    windowed = window != (None, None)
    rebuilt: Optional[str] = None
    if stored is None:
        rebuilt = "there is no signature table"
    elif not windowed:
        rebuilt = "the run has no date window"
    elif not digests:
        rebuilt = "bronze lists no match_date partition of kill rows"
    else:
        rebuilt = _stored_is_current(stored, definition)

    all_dates = set(digests)
    outdated: Set[date] = set()
    if rebuilt is not None:
        history = SIGNATURE_SCHEMA.empty_table()
        to_read: Set[date] = all_dates
    else:
        assert stored is not None
        row_dates = stored.column("match_date").to_pylist()
        outdated = {
            day
            for day, digest in zip(row_dates, stored.column("bronze_files_digest").to_pylist())
            if day is not None and not in_window(day, window) and (day not in digests or digest != digests[day])
        }
        window_dates = {day for day in all_dates if in_window(day, window)}
        unseen = all_dates - set(row_dates) - window_dates
        to_read = window_dates | unseen | (outdated & all_dates)
        kept = [day is None or (not in_window(day, window) and day not in outdated) for day in row_dates]
        history = stored.select(SIGNATURE_SCHEMA.names).filter(pa.array(kept, pa.bool_())).cast(SIGNATURE_SCHEMA)
        if outdated:
            logger.info(
                "map signatures: %d stored date(s) outside the window have other bronze files than their rows "
                "were computed from (%d of them no longer in bronze)",
                len(outdated),
                len(outdated - all_dates),
            )

    kills = read_kills(None) if rebuilt is not None else (read_kills(to_read) if to_read else None)
    computed = (
        compute_map_signatures(con, kills, kill_sequences_sql) if kills is not None else SIGNATURE_SCHEMA.empty_table()
    )
    computed = _with_files_digests(computed, digests)

    con.register("_map_signature_history", history)
    con.register("_map_signature_computed", computed)
    try:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {relation} AS "
            f"SELECT * REPLACE ({_STORED_LISTS_SQL}) FROM _map_signature_history "
            "UNION ALL SELECT * FROM _map_signature_computed"
        )
    finally:
        con.unregister("_map_signature_history")
        con.unregister("_map_signature_computed")

    if rebuilt is not None:
        to_store = computed
    else:
        stored_again = [
            in_window(day, window) or day in outdated for day in computed.column("match_date").to_pylist()
        ]
        to_store = computed.filter(pa.array(stored_again, pa.bool_()))
    maps = con.execute(f"SELECT COUNT(*) FROM {relation}").fetchone()[0]
    if rebuilt is not None and stored is not None:
        logger.warning("map signatures: building the whole table from bronze: %s", rebuilt)
    return MapSignatures(
        relation=relation,
        to_store=to_store,
        replace_all=rebuilt is not None,
        outdated_dates=tuple(sorted(outdated)),
        maps=maps,
        recomputed_dates=len(to_read),
        rebuilt=rebuilt,
    )
