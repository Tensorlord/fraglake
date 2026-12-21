"""Keep the rows of maps that are rejected for a reason that makes their rows unusable out of silver.

A map rejected as ``partition_out_of_range`` (a merged or mislabelled demo), ``no_usable_round`` (no round row
or only empty placeholders), ``foreign_demo`` (a demo that is not the match it is filed under),
``overlapping_recordings`` (bronze holds two recordings under the map key, so every sample exists twice),
``no_state_tables`` (bronze holds round rows but no team or player state rows, so no team or map grain can be built)
or ``duplicate_recording`` (the demo is filed under another map key that keeps it)
has no trustworthy rows in any silver table. The rejected-maps table keeps
the one row that records the verdict and the reason; no other silver table of the pipeline holds a row of the
map, so a consumer cannot read them by accident. A map rejected as
``blank_clan_identity`` keeps its rows: they are real events with a missing clan name, and consumers exclude
them through the rejected-maps table. A map rejected as ``mislabelled_map_name`` keeps its rows too: they are a real
game whose map name is wrong, kept for the relabel or partition swap that may follow. A map rejected as
``mislabelled_player_side`` keeps its rows as well: the demo is the right game and most of its rows are sound; only
the rows that depend on one player's side are wrong, and gold excludes the whole map.

A map rejected as ``unresolved_player`` belongs to a match held back until its players are mapped
(``match_deferral``): the rows of the whole match are removed, whichever of its maps a table holds.

The verdicts are detected by the rejected-maps run, the last entity of a silver run. A window run judges the rows
it still holds and leaves the rows of rejected maps out of the one commit of each table it writes
(``rows_kept``, applied by ``run_outputs``). Every build of a window repeats this, so a purged map is never
half-built. A table the run does not write (the rejected-maps entity run on its own, a table of an entity that did
not run or failed) and every table of a run without a date window are purged after the commits
(``purge_rejected_maps``).

A purge rewrites a partition without the purged maps instead of deleting them with a map predicate: delta-rs
refuses a delete predicate on a column outside the table's statistics columns (the first 32 columns), and
``map_partition`` lies beyond them in the wide tables (``kill_events``, ``damage_events`` ...).
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import pyarrow as pa
import pyarrow.compute as pc
from cs_platform_common.lake_access import writer_post_commit_properties

from .rejected_maps_dq import (
    DUPLICATE_RECORDING_REASON,
    FOREIGN_DEMO_REASON,
    NO_STATE_TABLES_REASON,
    NO_USABLE_ROUND_REASON,
    OVERLAPPING_RECORDINGS_REASON,
    PARTITION_OUT_OF_RANGE_REASON,
    UNRESOLVED_PLAYER_REASON,
)
from .retry_utils import retry_with_backoff

logger = logging.getLogger(__name__)

PURGED_REASONS: Tuple[str, ...] = (
    PARTITION_OUT_OF_RANGE_REASON,
    NO_USABLE_ROUND_REASON,
    FOREIGN_DEMO_REASON,
    OVERLAPPING_RECORDINGS_REASON,
    NO_STATE_TABLES_REASON,
    DUPLICATE_RECORDING_REASON,
    UNRESOLVED_PLAYER_REASON,
)

# Every silver table the window run writes, except the rejected-maps table itself (the entity list of
# ``config.yaml`` with ``bomb_events`` expanded into its three tables; a test keeps the two in step).
PURGED_SILVER_TABLES: Tuple[str, ...] = (
    "match_metadata",
    "event_index",
    "player_event_states",
    "team_event_states",
    "event_state_availability",
    "kill_events",
    "damage_events",
    "flash_events",
    "grenade_events",
    "weapon_fire_events",
    "economy_events",
    "player_states",
    "team_states",
    "bomb_pickup_drop_events",
    "bomb_plant_events",
    "bomb_defuses",
    "round_events",
    "freeze_events",
)

ROWS_PER_BATCH = 200_000

# map_partition None = every map of the match on that date.
MapKey = Tuple[object, Optional[int], date]


def purged_map_keys(rejected_rows: Iterable[Mapping[str, object]]) -> List[MapKey]:
    """(match_id, map_partition, match_date) of the rejected rows whose reason purges the rows.

    A deferred match gives one key with ``map_partition`` None per date, instead of keys of its maps.
    """
    keys: Set[MapKey] = set()
    matches: Set[Tuple[object, date]] = set()
    for row in rejected_rows:
        reason = row["rejection_reason"]
        if reason == UNRESOLVED_PLAYER_REASON:
            matches.add((row["match_id"], row["match_date"]))  # type: ignore[arg-type]
        elif reason in PURGED_REASONS:
            keys.add((row["match_id"], int(row["map_partition"]), row["match_date"]))  # type: ignore[arg-type]
    keys = {k for k in keys if (k[0], k[2]) not in matches}
    keys.update((match_id, None, day) for match_id, day in matches)
    return sorted(keys, key=lambda k: (str(k[0]), k[1] is not None, k[1] or 0, k[2]))


def _literal(value: object) -> str:
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def maps_predicate(keys: Sequence[MapKey]) -> str:
    """SQL condition that is true for the rows of the given maps (the keys of one match_date)."""
    return " OR ".join(
        f"(match_id = {_literal(match_id)})"
        if partition is None
        else f"(match_id = {_literal(match_id)} AND map_partition = {partition})"
        for match_id, partition, _ in keys
    )


def rows_kept(keys: Sequence[MapKey], rows: pa.RecordBatch) -> pa.Array:
    """Mask over ``rows`` that is true for the rows that are not of the maps of ``keys``.

    The pyarrow form of the rows the purge keeps (``NOT`` of ``maps_predicate`` on the key's date), for rows that
    are not written yet. ``keys`` must not be empty.
    """

    def equals(column: str, value: object) -> pa.Array:
        values = rows.column(column)
        return pc.equal(values, pa.scalar(value).cast(values.type))

    doomed = None
    for match_id, partition, day in keys:
        of_map = pc.and_kleene(equals("match_date", day), equals("match_id", match_id))
        if partition is not None:
            of_map = pc.and_kleene(of_map, equals("map_partition", partition))
        doomed = of_map if doomed is None else pc.or_kleene(doomed, of_map)
    return pc.invert(doomed)


def _sql_path(path: str) -> str:
    return path.replace("'", "''")


def purge_rejected_maps(
    con: Any,
    table_paths: Mapping[str, str],
    keys: Sequence[MapKey],
    storage_options: Optional[Dict[str, str]] = None,
) -> Dict[str, int]:
    """Remove the rows of ``keys`` from every table of ``table_paths``; return removed rows per table.

    ``con`` is a DuckDB connection that can ``delta_scan`` the tables. A table that does not exist yet, and a
    date partition without a row of the maps, are left alone, so a repeated purge writes nothing.
    """
    from deltalake import DeltaTable, write_deltalake

    removed: Dict[str, int] = {}
    if not keys:
        return removed
    by_day: Dict[date, List[MapKey]] = {}
    for key in keys:
        by_day.setdefault(key[2], []).append(key)
    for table_name, path in table_paths.items():
        if not DeltaTable.is_deltatable(path, storage_options=storage_options):
            continue
        total = 0
        for day, day_keys in sorted(by_day.items()):
            where = f"match_date = DATE '{day.isoformat()}'"
            source = f"delta_scan('{_sql_path(path)}')"
            hit = maps_predicate(day_keys)
            doomed = int(con.execute(f"SELECT count(*) FROM {source} WHERE {where} AND ({hit})").fetchone()[0])
            if not doomed:
                continue
            kept = int(con.execute(f"SELECT count(*) FROM {source} WHERE {where} AND NOT ({hit})").fetchone()[0])
            table = DeltaTable(path, storage_options=storage_options)
            if kept == 0:
                retry_with_backoff()(table.delete)(
                    f"match_date = '{day.isoformat()}'",
                    post_commithook_properties=writer_post_commit_properties(),
                )
            else:
                partition_by = table.metadata().partition_columns or None
                kept_sql = f"SELECT * FROM {source} WHERE {where} AND NOT ({hit})"

                def overwrite_partition(
                    path=path, day=day, kept_sql=kept_sql, partition_by=partition_by
                ) -> None:
                    # The reader is a one-shot stream: a retry that reused the first attempt's reader
                    # would commit an overwrite of the date with the rows it had left (none). Every
                    # attempt therefore opens its own reader.
                    batches = con.execute(kept_sql).fetch_record_batch(rows_per_batch=ROWS_PER_BATCH)
                    write_deltalake(
                        path,
                        batches,
                        mode="overwrite",
                        partition_by=partition_by,
                        storage_options=storage_options,
                        schema_mode="merge",
                        predicate=f"match_date = '{day.isoformat()}'",
                        post_commithook_properties=writer_post_commit_properties(),
                    )

                retry_with_backoff()(overwrite_partition)()
            total += doomed
        removed[table_name] = total
        if total:
            logger.info("Purged %d row(s) of rejected maps from %s", total, table_name)
    return removed
