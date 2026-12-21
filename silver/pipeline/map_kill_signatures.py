"""Per-map kill signatures: what the duplicate-recording and map-name checks need to know about a map.

Both checks compare a map with every other map ever recorded: two map keys with an equal kill sequence hold one
game, and a map name is judged against the reference layout of its name over all maps. Reading all bronze kill rows
for that is slow, and what the checks use of a map is small. The signature of a map key holds exactly that, one row
per key (``SIGNATURE_SCHEMA``):

- the evidence of the duplicate rule: the match date, the HLTV team names, the clan names of the demo, and the
  digests of the kill sequences of its recorded copies (``kill_sequence.kill_sequences_sql``);
- the layout features of the map name (``map_layout.map_layout_features_sql``);
- ``definition``: a digest of the SQL that computes the signature. Rows computed by another definition are not
  comparable with the current ones, so a table that holds one is built again.

The signatures live in a silver Delta table partitioned by ``match_date``. The run that reads a window computes
the signatures of the window's maps from bronze, replaces the window's rows in the table, and compares the window's
maps with the signatures of all other dates held in the table (``refresh_map_signatures``). One command builds the
whole table from bronze (``python -m silver.pipeline.rebuild_map_kill_signatures``).

A map key is assumed to lie in one ``match_date`` partition of bronze, as it does in silver.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Collection, Optional, Set, Tuple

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
    """The signatures (``SIGNATURE_SCHEMA``) of every map key of ``kills``, a table of ``BRONZE_KILL_COLUMNS``."""
    if kills.num_rows == 0:
        return SIGNATURE_SCHEMA.empty_table()
    definition = signature_definition(kill_sequences_sql)
    con.register(_KILL_ROWS, kills)
    try:
        computed = con.execute(
            f"SELECT *, '{definition}' AS definition FROM ({_signature_select_sql(_KILL_ROWS, kill_sequences_sql)})"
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
    replace_all: bool  # True: ``to_store`` replaces the whole table; False: only the run's date window
    maps: int
    recomputed_dates: int  # dates read from bronze in this run
    rebuilt: Optional[str]  # why the whole table was built from bronze, None when the stored one was used


def in_window(day: date, window: Tuple[Optional[date], Optional[date]]) -> bool:
    start, end = window
    return (start is None or day >= start) and (end is None or day <= end)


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
    bronze_dates: Collection[date],
    read_kills: KillReader,
    stored: Optional[pa.Table],
    window: Tuple[Optional[date], Optional[date]],
) -> MapSignatures:
    """Create temp table ``relation`` with the signatures of all maps; say what to store.

    ``bronze_dates`` are the ``match_date`` partitions of bronze kill rows, ``read_kills(dates)`` reads the
    bronze kill rows (``BRONZE_KILL_COLUMNS``) of those dates, or of all dates when ``dates`` is None.
    ``stored`` is the signature table as it is (None when there is none) and ``window`` the run's inclusive
    date bounds (None = open).

    With a window and a usable stored table, the signatures of the window's dates are computed from bronze and
    replace the stored ones of the window; every other stored date is used as it is. A bronze date that the
    table does not hold yet (not read by any run so far) is computed too and compared, but not stored: its own
    window stores it. Without a window, without a table, or with a table of another definition, the signatures
    of all of bronze are computed and the whole table is replaced.
    """
    definition = signature_definition(kill_sequences_sql)
    windowed = window != (None, None)
    rebuilt: Optional[str] = None
    if stored is None:
        rebuilt = "there is no signature table"
    elif not windowed:
        rebuilt = "the run has no date window"
    elif not set(bronze_dates):
        rebuilt = "bronze lists no match_date partition of kill rows"
    else:
        rebuilt = _stored_is_current(stored, definition)

    all_dates = set(bronze_dates)
    if rebuilt is not None:
        history = SIGNATURE_SCHEMA.empty_table()
        to_read: Set[date] = all_dates
    else:
        assert stored is not None
        stored_dates = {day for day in stored.column("match_date").unique().to_pylist() if day is not None}
        window_dates = {day for day in all_dates if in_window(day, window)}
        unseen = all_dates - stored_dates - window_dates
        to_read = window_dates | unseen
        kept = [
            day is None or (not in_window(day, window) and day not in unseen)
            for day in stored.column("match_date").to_pylist()
        ]
        history = stored.select(SIGNATURE_SCHEMA.names).filter(pa.array(kept, pa.bool_())).cast(SIGNATURE_SCHEMA)

    kills = read_kills(None) if rebuilt is not None else (read_kills(to_read) if to_read else None)
    computed = (
        compute_map_signatures(con, kills, kill_sequences_sql) if kills is not None else SIGNATURE_SCHEMA.empty_table()
    )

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
        of_window = [in_window(day, window) for day in computed.column("match_date").to_pylist()]
        to_store = computed.filter(pa.array(of_window, pa.bool_()))
    maps = con.execute(f"SELECT COUNT(*) FROM {relation}").fetchone()[0]
    if rebuilt is not None and stored is not None:
        logger.warning("map signatures: building the whole table from bronze: %s", rebuilt)
    return MapSignatures(
        relation=relation,
        to_store=to_store,
        replace_all=rebuilt is not None,
        maps=maps,
        recomputed_dates=len(to_read),
        rebuilt=rebuilt,
    )
