"""
DuckDB entity pipeline subclasses — one per silver entity.

Each class extends DuckDBBaseEntityPipeline.  Most entities only need
to pass the entity name; the four that involve MAP fields, complex type
conversions, or multi-table splits override ``_build_transform_sql``.

Entities with custom SQL overrides:
  * KillEventsDuckDBPipeline     — inventory MAP (remove knife, id→name)
  * EconomyEventsDuckDBPipeline  — inventory MAP + item name/value
  * PlayerStatesDuckDBPipeline   — inventory STRUCT → JSON string
  * BombEventsDuckDBPipeline     — 3-table split (bomb_pickup_drop_events, bomb_plant_events,
                                   bomb_defuses)
  * FreezeEventsDuckDBPipeline   — freeze_state_change CASE expression

All others use the base class SQL builder driven by config YAML.
"""

from __future__ import annotations

import contextlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from functools import partial
import logging
import time
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from . import non_player_detection, round_instances
from .config_loader import PipelineConfig
from .duckdb_base_pipeline import AUTHORITATIVE_PLAYER_STATE_COLUMNS, DuckDBBaseEntityPipeline
from .duckdb_partition_normalization import (
    normalize_map_partition_projection_exprs,
    normalized_map_partition_projection_sql,
)
from .duckdb_type_helpers import (
    build_case_when_sql,
    map_remove_knife_sql,
    map_ids_to_names_sql,
    weapons_list_to_json_sql,
)
from ..item_values import item_value_by_id
from ..enum_mappings import (
    TEAM_MAP,
    WEAPON_TYPE_MAP,
    EQUIPMENT_CLASS_MAP,
    BOMB_SITE_MAP,
    ROUND_END_REASON_MAP,
)
from .duplicate_recordings import find_duplicate_recordings
from .map_kill_signatures import (
    BRONZE_KILL_COLUMNS,
    SIGNATURE_TABLE_NAME,
    MapSignatures,
    in_window,
    load_kill_sequences_sql,
    refresh_map_signatures,
)
from .delta_snapshots import partition_files
from .run_outputs import OutputTable, Replace
from .window_sources import WindowSourceTable
from .identity_resolution import (
    IDENTITY_OBSERVATIONS_TABLE,
    PLAYER_IDENTITY_MAP_TABLE,
    build_identity_repository,
    import_shared_identity_api,
)
from .map_name_repair import (
    MAP_NAME_REPAIR_REFERENCE_TABLE,
    canonical_map_case_sql,
    register_map_name_repair_reference,
)
from .match_deferral import (
    DEFERRED_MATCH_HISTORY_TABLE,
    DEFERRED_MATCH_MAPS_SCHEMA,
    DEFERRED_MATCH_MAPS_TABLE,
    WindowDeferral,
    defer_matches,
    event_state_flags_sql,
    held_matches,
    kill_participants_sql,
    record_history,
)
from .rejected_maps_dq import (
    CLAN_IDENTITY_SOURCE_COLUMNS,
    SOURCE_TABLE_NAMES as _DQ_SOURCE_TABLE_NAMES,
    build_dq_rejected_maps_select_sql,
    RECORDING_OVERLAP_BRONZE_COLUMNS,
    RECORDING_OVERLAP_METADATA_COLUMNS,
    STATE_TABLE_KEY_COLUMNS,
    UNRESOLVED_PLAYER_REASON,
    detection_columns,
    parse_manually_rejected_maps,
)
from .rejected_maps_purge import (
    PURGED_REASONS,
    PURGED_SILVER_TABLES,
    purge_rejected_maps,
    purged_map_keys,
    rows_kept,
)

logger = logging.getLogger(__name__)

# dq_rejected_maps reads the silver sources its run does not hold over S3: latency-bound, so the reads overlap.
_DQ_SOURCE_READ_WORKERS = 5
# Reading the bronze kill rows of a set of dates (the map signatures) reads many small files: the read is
# latency-bound, so many files are in flight at once, on as many Arrow I/O threads.
_BRONZE_KILL_READ_IO_THREADS = 24
_BRONZE_KILL_READ_FILES = 32


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _team_case(col: str) -> str:
    return build_case_when_sql(col, TEAM_MAP, "Unknown")


def _weapon_type_case(col: str) -> str:
    return build_case_when_sql(col, WEAPON_TYPE_MAP, "Unknown")


def _weapon_class_case(col: str) -> str:
    return build_case_when_sql(col, EQUIPMENT_CLASS_MAP, "Unknown")


def _bomb_site_case(col: str) -> str:
    return build_case_when_sql(col, BOMB_SITE_MAP, "Unknown")


def _round_end_reason_case(col: str) -> str:
    return build_case_when_sql(col, ROUND_END_REASON_MAP, "Unknown")


# ---------------------------------------------------------------------------
# Shared day-batch pipeline
# ---------------------------------------------------------------------------

class _ArrowDayChunkedEntityPipeline(DuckDBBaseEntityPipeline):
    """One transform query per ``match_date``, its result handed to the run's outputs in bounded batches.

    For the entities whose day is too large to hold twice. The bronze rows of the day are a view:
    over the run's window source when there is one, so no copy of the day is made in Python and the
    query spills to the run's temp directory under the DuckDB memory limit. The result streams out
    in tables of ``_RESULT_BATCH_ROWS`` rows (about 0.2 GB at 400 bytes per row), each moved to the
    run's output table on local disk, so the memory held for the output does not grow with the day.

    Every step of the transform (round instances, clan cleaning, dedup, round numbering) is scoped by
    ``match_id`` and ``map_partition``, so a day in one query gives the rows that one query per match
    would give.
    """

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, entity_name: str, **kw):
        super().__init__(con, config, entity_name, **kw)
        self._cached_chunk_specs: Optional[List[Tuple[str, str]]] = None
        self._authoritative_source_columns: Optional[List[str]] = None

    def _discover_chunk_specs(self) -> Tuple[List[Tuple[str, str]], int]:
        delta_table = self._get_delta_table()
        days = self._bronze_partition_days(delta_table, self._build_partition_filters())

        chunk_specs: List[Tuple[str, str]] = []
        bronze_count = 0
        for day in days:
            key_table = self._read_bronze_arrow(
                delta_table,
                partitions=[("match_date", "=", day)],
                columns=["match_date", "match_id"],
            )
            bronze_count += key_table.num_rows
            match_ids = sorted(
                str(value)
                for value in key_table.column("match_id").unique().to_pylist()
                if value is not None
            )
            chunk_specs.extend((day, match_id) for match_id in match_ids)
        return chunk_specs, bronze_count

    def _load_day_source(self, match_date_value: str) -> pa.Table:
        return self._read_bronze_arrow(
            self._get_delta_table(),
            partitions=[("match_date", "=", match_date_value)],
            columns=self._get_arrow_source_columns(),
        )

    def _get_authoritative_source_columns(self) -> List[str]:
        if self._authoritative_source_columns is None:
            self._authoritative_source_columns = self._table_column_names(
                self._get_authoritative_delta_table()
            )
        return list(self._authoritative_source_columns)

    def _load_authoritative_day(self, match_date_value: str) -> pa.Table:
        source_columns = self._get_authoritative_source_columns()
        authority_table = self._read_bronze_arrow(
            self._get_authoritative_delta_table(),
            partitions=[("match_date", "=", match_date_value)],
            columns=self._get_authoritative_arrow_columns(source_columns),
        )
        rename_map = self._get_authoritative_column_map()
        renamed_columns = [
            canonical_name
            for canonical_name in AUTHORITATIVE_PLAYER_STATE_COLUMNS
            if rename_map[canonical_name] in authority_table.column_names
        ]
        if "match_date" not in renamed_columns and "match_datetime" in authority_table.column_names:
            renamed_columns.append("match_date")

        renamed_arrays = []
        for canonical_name in renamed_columns:
            source_name = rename_map[canonical_name]
            if canonical_name == "match_date" and source_name not in authority_table.column_names:
                match_datetime_col = authority_table.column("match_datetime")
                renamed_arrays.append(
                    pa.array(
                        [
                            value.date() if value is not None else None
                            for value in match_datetime_col.to_pylist()
                        ],
                        type=pa.date32(),
                    )
                )
            elif canonical_name == "map_partition":
                renamed_arrays.append(
                    pa.array(
                        [
                            1 if value == 0 else value
                            for value in authority_table.column(source_name).to_pylist()
                        ],
                        type=pa.int64(),
                    )
                )
            else:
                renamed_arrays.append(authority_table.column(source_name))
        return pa.table(renamed_arrays, names=renamed_columns)

    def _get_source_projection_exprs(self, source_columns):
        return normalize_map_partition_projection_exprs(source_columns)

    def _build_projected_source_sql(self, source_relation: str) -> str:
        source_columns = self._get_arrow_source_columns()
        projection_exprs = self._get_source_projection_exprs(source_columns)
        select_body = ",\n        ".join(projection_exprs) if projection_exprs else "*"
        if "match_date" not in source_columns and "match_datetime" in source_columns:
            select_body = f"{select_body},\n        CAST(match_datetime AS DATE) AS match_date"
        return f"""
SELECT
        {select_body}
FROM {source_relation}
""".strip()

    def _build_day_source_sql(self, match_date_value: str, rows_relation: str) -> str:
        """SELECT of the transform source over ``rows_relation``, the bronze rows of one day."""
        return self._build_projected_source_sql(rows_relation)

    def _register_day_source(self, match_date_value: str) -> str:
        """View of the projected bronze rows of one ``match_date``; returns its name.

        Rows without a ``match_id`` belong to no match and are left out. The window source is
        queried in place; without one the day is read from the Delta table into Arrow.
        """
        arrow_view = f"_bronze_{self.entity_name}_day_arrow"
        rows_view = f"_bronze_{self.entity_name}_day_source_raw"
        day_source_view = f"_bronze_{self.entity_name}_day_source"
        self._clear_day_shared_views()

        table = self._get_delta_table()
        if isinstance(table, WindowSourceTable):
            rows_sql = table.rows_sql([("match_date", "=", match_date_value)])
        else:
            self.con.register(arrow_view, self._load_day_source(match_date_value))
            rows_sql = f"SELECT * FROM {arrow_view}"
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {rows_view} AS "
            f"SELECT * FROM ({rows_sql}) AS _day_rows WHERE match_id IS NOT NULL"
        )
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {day_source_view} AS "
            f"{self._build_day_source_sql(match_date_value, rows_view)}"
        )
        return day_source_view

    def _prepare_day_shared_state(
        self, match_date_value: str, day_source_view: Optional[str] = None
    ) -> None:
        """Build the steam-id and clan lookups of one day from ``day_source_view``.

        Without a view the day is read into Arrow and registered as ``_bronze_<entity>_day_source``.
        """
        if not (self._is_steam_id_repair_enabled() or self._is_clan_cleaning_enabled()):
            self._clear_shared_pre_transform_state()
            return

        if day_source_view is None:
            raw_day_source_view = f"_bronze_{self.entity_name}_day_source_raw"
            day_source_view = f"_bronze_{self.entity_name}_day_source"
            with contextlib.suppress(Exception):
                self.con.unregister(raw_day_source_view)
                self.con.unregister(day_source_view)
            self.con.register(raw_day_source_view, self._load_day_source(match_date_value))
            self.con.execute(
                f"CREATE OR REPLACE TEMP VIEW {day_source_view} AS {self._build_projected_source_sql(raw_day_source_view)}"
            )

        authoritative_view = None
        if self._is_steam_id_repair_enabled():
            authoritative_view = f"_authoritative_player_states_day_{self.entity_name}"
            with contextlib.suppress(Exception):
                self.con.unregister(authoritative_view)
            self.con.register(
                authoritative_view,
                self._load_authoritative_day(match_date_value),
            )

        self._prepare_shared_pre_transform_state(
            day_source_view,
            authoritative_view_override=authoritative_view,
        )

    def _clear_day_shared_views(self) -> None:
        for relation_name in (
            f"_bronze_{self.entity_name}_day_source",
            f"_bronze_{self.entity_name}_day_source_raw",
            f"_bronze_{self.entity_name}_day_arrow",
            f"_authoritative_player_states_day_{self.entity_name}",
        ):
            self._drop_temp_relation(relation_name)

    def read_bronze(self) -> str:
        empty_table = self._read_bronze_arrow(
            self._get_delta_table(),
            partitions=self._build_partition_filters(),
            columns=self._get_arrow_source_columns(),
            match_id=-1,
        )
        view_name = f"_bronze_{self.entity_name}"
        raw_view_name = f"{view_name}_raw"
        with contextlib.suppress(Exception):
            self.con.unregister(raw_view_name)
            self.con.unregister(view_name)
        self.con.register(raw_view_name, empty_table)
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {view_name} AS {self._build_projected_source_sql(raw_view_name)}"
        )

        chunk_specs, bronze_count = self._discover_chunk_specs()
        self._cached_chunk_specs = chunk_specs
        self.stats["bronze_record_count"] = bronze_count
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")
        return view_name

    def _use_chunked_execution(self) -> bool:
        return True

    def _stream_result(self, sql: str) -> Iterator[pa.Table]:
        """The rows of ``sql`` as tables of at most ``_RESULT_BATCH_ROWS`` rows.

        The connection holds the open result: no other statement may run on it until the last table.
        """
        for batch in self.con.execute(sql).fetch_record_batch(self._RESULT_BATCH_ROWS):
            yield pa.Table.from_batches([batch])

    def _record_result_statistics(self, table: pa.Table) -> None:
        """Statistics an entity takes from each table of its result."""

    def _run_chunked(
        self,
        source_view: str,
        write_output: bool,
        output_path: Optional[str],
    ) -> pa.Table:
        chunk_specs = self._cached_chunk_specs or []
        matches_by_day: Dict[str, List[str]] = {}
        for match_date_value, match_id_value in chunk_specs:
            matches_by_day.setdefault(match_date_value, []).append(match_id_value)

        self.stats["chunks_processed"] = len(matches_by_day)
        self.stats["silver_record_count"] = 0

        output = None
        if write_output:
            output = self._output_table(
                self._resolve_output_path(output_path=output_path), replace=Replace.DATES
            )

        preview_table: Optional[pa.Table] = None
        for match_date_value, match_ids in matches_by_day.items():
            logger.info(
                "  Processing %s match_date=%s (%d matches, per-day batch)",
                self.entity_name, match_date_value, len(match_ids),
            )
            try:
                day_source_view = self._register_day_source(match_date_value)
                self._prepare_day_shared_state(match_date_value, day_source_view)
                for table in self._stream_result(self._build_transform_sql(day_source_view)):
                    self.stats["silver_record_count"] += table.num_rows
                    self._record_result_statistics(table)
                    if preview_table is None:
                        preview_table = table.slice(0, 0)
                    if output is not None:
                        output.append(table)
            except Exception as exc:
                chunk_id = f"match_date={match_date_value}"
                self.stats["errors"].append(f"{chunk_id}: {exc}")
                raise RuntimeError(
                    f"DuckDB day chunk failed for {self.entity_name} ({chunk_id}): {exc}"
                ) from exc
            finally:
                self._clear_shared_pre_transform_state()
                self._clear_day_shared_views()

        self.stats["steps_completed"].append("transform")
        if preview_table is None:
            preview_table = self._schema_preview_table(self._build_transform_sql(source_view))
        if output is not None and not output.files:
            # No row at all: the columns alone make the run's result for the table empty.
            output.append(preview_table)
        return preview_table


class _ArrowDayBatchEntityPipeline(_ArrowDayChunkedEntityPipeline):
    """One transform query per ``match_date``, its result held and handed over as one table per date.

    For the entities whose day fits in memory as one Arrow table. The output does not depend on
    which matches share a query:
      * all pre-transform CTEs are scoped by match_id+map_partition so results
        are unaffected by whether data from multiple matches is present;
      * dedup QUALIFY uses a content-hash ORDER BY that is input-order-
        independent, so the same representative is chosen regardless of
        physical row order within the day.
    """

    def _run_chunked(
        self,
        source_view: str,
        write_output: bool,
        output_path,
    ):
        chunk_specs = self._cached_chunk_specs or []
        output = None
        if write_output:
            output = self._output_table(
                self._resolve_output_path(output_path=output_path), replace=Replace.DATES
            )
        if not chunk_specs:
            preview = self._schema_preview_table(self._build_transform_sql(source_view))
            if output is not None:
                output.append(preview)
            return preview

        # Group by day to know how many matches each day contains (for logging).
        chunks_by_day = {}
        for match_date_value, match_id_value in chunk_specs:
            chunks_by_day.setdefault(match_date_value, []).append(match_id_value)

        self.stats["chunks_processed"] = len(chunks_by_day)
        self.stats["silver_record_count"] = 0

        preview_table = None
        raw_day_view_name = f"_bronze_{self.entity_name}_day_raw"
        day_view_name = f"_bronze_{self.entity_name}_day_source"

        for match_date_value, match_ids in chunks_by_day.items():
            logger.info(
                "  Processing %s match_date=%s (%d matches, per-day batch)",
                self.entity_name, match_date_value, len(match_ids),
            )
            needs_manual_load = not (
                self._is_steam_id_repair_enabled()
                or self._is_clan_cleaning_enabled()
            )
            self._prepare_day_shared_state(match_date_value)
            try:
                # _prepare_day_shared_state registers day_view_name only when
                # steam-id repair or clan cleaning is active.  For entities with
                # neither, load the day source manually under the same name so
                # _build_transform_sql can reference it consistently.
                if needs_manual_load:
                    day_arrow = self._load_day_source(match_date_value)
                    with contextlib.suppress(Exception):
                        self.con.unregister(raw_day_view_name)
                        self.con.unregister(day_view_name)
                    self.con.register(raw_day_view_name, day_arrow)
                    self.con.execute(
                        f"CREATE OR REPLACE TEMP VIEW {day_view_name} AS "
                        f"{self._build_projected_source_sql(raw_day_view_name)}"
                    )

                sql = self._build_transform_sql(day_view_name)
                day_table = self._materialize_arrow_result(
                    self.con.execute(sql).arrow()
                )
                self.stats["silver_record_count"] += day_table.num_rows
                if preview_table is None:
                    preview_table = day_table.slice(0, 0)
                if output is not None:
                    output.append(day_table)
            except Exception as exc:
                chunk_id = f"match_date={match_date_value}"
                self.stats["errors"].append(f"{chunk_id}: {exc}")
                raise RuntimeError(
                    f"DuckDB day-batch chunk failed for {self.entity_name} ({chunk_id}): {exc}"
                ) from exc
            finally:
                self._clear_shared_pre_transform_state()
                self._clear_day_shared_views()
                if needs_manual_load:
                    with contextlib.suppress(Exception):
                        self.con.unregister(raw_day_view_name)
                        self.con.unregister(day_view_name)

        self.stats["steps_completed"].append("transform")
        return preview_table if preview_table is not None else self._schema_preview_table(
            self._build_transform_sql(source_view)
        )


class _ArrowBackedEntityPipeline(DuckDBBaseEntityPipeline):
    """Read the full bronze window (the run's window copy, else delta-rs) and register it in DuckDB."""

    def _get_source_projection_exprs(self, source_columns):
        return normalize_map_partition_projection_exprs(source_columns)

    def _build_projected_source_sql(self, source_relation: str) -> str:
        source_columns = self._get_arrow_source_columns()
        projection_exprs = self._get_source_projection_exprs(source_columns)
        select_body = ",\n        ".join(projection_exprs) if projection_exprs else "*"
        if "match_date" not in source_columns and "match_datetime" in source_columns:
            select_body = f"{select_body},\n        CAST(match_datetime AS DATE) AS match_date"
        return f"""
SELECT
        {select_body}
FROM {source_relation}
""".strip()

    def read_bronze(self) -> str:
        bronze_table = self._read_bronze_arrow(
            self._get_delta_table(),
            partitions=self._build_partition_filters(),
            columns=self._get_arrow_source_columns(),
        )
        view_name = f"_bronze_{self.entity_name}"
        raw_view_name = f"{view_name}_raw"
        with contextlib.suppress(Exception):
            self.con.unregister(raw_view_name)
            self.con.unregister(view_name)
        self.con.register(raw_view_name, bronze_table)
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {view_name} AS {self._build_projected_source_sql(raw_view_name)}"
        )
        self.stats["bronze_record_count"] = bronze_table.num_rows
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")
        return view_name


class _ArrowDayEntityPipeline(_ArrowBackedEntityPipeline):
    """Read bronze (the run's window copy, else delta-rs) and execute one match_date at a time."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, entity_name: str, **kw):
        super().__init__(con, config, entity_name, **kw)
        self._cached_day_specs: Optional[List[str]] = None

    def _discover_day_specs(self) -> Tuple[List[str], int]:
        delta_table = self._get_delta_table()
        days = self._bronze_partition_days(delta_table, self._build_partition_filters())

        bronze_count = 0
        for day in days:
            day_table = self._read_bronze_arrow(
                delta_table,
                partitions=[("match_date", "=", day)],
                columns=["match_date"],
            )
            bronze_count += day_table.num_rows
        return days, bronze_count

    def _load_day_source(self, match_date_value: str) -> pa.Table:
        return self._read_bronze_arrow(
            self._get_delta_table(),
            partitions=[("match_date", "=", match_date_value)],
            columns=self._get_arrow_source_columns(),
        )

    def read_bronze(self) -> str:
        empty_table = self._read_bronze_arrow(
            self._get_delta_table(),
            partitions=self._build_partition_filters(),
            columns=self._get_arrow_source_columns(),
            match_id=-1,
        )
        view_name = f"_bronze_{self.entity_name}"
        raw_view_name = f"{view_name}_raw"
        with contextlib.suppress(Exception):
            self.con.unregister(raw_view_name)
            self.con.unregister(view_name)
        self.con.register(raw_view_name, empty_table)
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {view_name} AS {self._build_projected_source_sql(raw_view_name)}"
        )

        day_specs, bronze_count = self._discover_day_specs()
        self._cached_day_specs = day_specs
        self.stats["bronze_record_count"] = bronze_count
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")
        return view_name

    def _use_chunked_execution(self) -> bool:
        return True

    def _run_chunked(
        self,
        source_view: str,
        write_output: bool,
        output_path: Optional[str],
    ) -> pa.Table:
        day_specs = self._cached_day_specs or []
        self.stats["chunks_processed"] = len(day_specs)
        self.stats["silver_record_count"] = 0

        output = None
        if write_output:
            output = self._output_table(
                self._resolve_output_path(output_path=output_path), replace=Replace.DATES
            )
        if not day_specs:
            preview = self._schema_preview_table(self._build_transform_sql(source_view))
            if output is not None:
                output.append(preview)
            return preview

        preview_table: Optional[pa.Table] = None
        raw_day_view_name = f"_bronze_{self.entity_name}_day_raw"
        day_view_name = f"_bronze_{self.entity_name}_day"
        for match_date_value in day_specs:
            try:
                day_arrow = self._load_day_source(match_date_value)
                with contextlib.suppress(Exception):
                    self.con.unregister(raw_day_view_name)
                    self.con.unregister(day_view_name)
                self.con.register(raw_day_view_name, day_arrow)
                self.con.execute(
                    f"CREATE OR REPLACE TEMP VIEW {day_view_name} AS {self._build_projected_source_sql(raw_day_view_name)}"
                )
                sql = self._build_transform_sql(day_view_name)
                day_table = self._materialize_arrow_result(self.con.execute(sql).arrow())
                self.stats["silver_record_count"] += day_table.num_rows
                if preview_table is None:
                    preview_table = day_table.slice(0, 0)
                if output is not None:
                    output.append(day_table)
            except Exception as exc:
                chunk_id = f"match_date={match_date_value}"
                self.stats["errors"].append(f"{chunk_id}: {exc}")
                raise RuntimeError(
                    f"DuckDB day chunk failed for {self.entity_name} ({chunk_id}): {exc}"
                ) from exc

        self.stats["steps_completed"].append("transform")
        return preview_table if preview_table is not None else self._schema_preview_table(
            self._build_transform_sql(source_view)
        )


# ---------------------------------------------------------------------------
# Standard entities (base class is sufficient)
# ---------------------------------------------------------------------------

class DamageEventsDuckDBPipeline(_ArrowDayBatchEntityPipeline):
    """damage_events — standard enum mappings + calculated fields from config."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "damage_events", **kw)

    def _get_pre_transform_dq_filter_exclusions(self) -> List[str]:
        return ["valid_damage_ranges"]

    def _build_transform_sql(self, source_table: str) -> str:
        exclude_cols, enum_exprs = self._build_enum_cols()
        calc_exprs = self._build_calc_field_exprs()
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        post_cap_damage_where = self._build_dq_where(
            include_filter_names=["valid_damage_ranges"]
        )
        post_cap_where_clause = (
            f"\n    WHERE {post_cap_damage_where}" if post_cap_damage_where else ""
        )

        exclude_clause = self._build_select_exclude_clause(exclude_cols)
        additional_sql = ",\n        ".join(enum_exprs + calc_exprs)
        if additional_sql:
            select_body = f"{exclude_clause},\n        {additional_sql}"
        else:
            select_body = exclude_clause

        return f"""
{pre_transform_ctes},
_victim_health AS (
    SELECT
        *,
        LAG(health_remaining, 1, 100) OVER (
            PARTITION BY match_id, map_partition, round_num, round_start_tick, victim_steam_id
            ORDER BY tick, COALESCE(attacker_steam_id, 0), weapon_type, health_damage, armor_damage, health_remaining, armor_remaining, md5(concat_ws('||', CAST(armor_damage AS VARCHAR), CAST(armor_remaining AS VARCHAR), CAST(attacker_steam_id AS VARCHAR), CAST(game_time AS VARCHAR), CAST(health_damage AS VARCHAR), CAST(health_remaining AS VARCHAR), CAST(hit_group AS VARCHAR), CAST(is_bomb_planted AS VARCHAR), CAST(map_partition AS VARCHAR), CAST(match_id AS VARCHAR), CAST(round_num AS VARCHAR), CAST(tick AS VARCHAR), CAST(victim_steam_id AS VARCHAR), CAST(weapon_type AS VARCHAR))) DESC
        ) AS _victim_health_before_hit
    FROM {source_relation}
),
_capped_damage AS (
    SELECT
        * EXCLUDE (health_damage, _victim_health_before_hit),
        LEAST(health_damage, _victim_health_before_hit) AS health_damage
    FROM _victim_health
),
_damage_range_filtered AS (
    SELECT *
    FROM _capped_damage{post_cap_where_clause}
),
_transformed AS (
    SELECT
        {select_body}
    FROM _damage_range_filtered
)
SELECT
    *
FROM _transformed
"""


class FlashEventsDuckDBPipeline(DuckDBBaseEntityPipeline):
    """flash_events with duration-aware team flash classification."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "flash_events", **kw)

    def _build_transform_sql(self, source_table: str) -> str:
        exclude_cols, enum_exprs = self._build_enum_cols()
        calc_exprs = [
            expr
            for expr in self._build_calc_field_exprs()
            if not expr.rstrip().endswith(" AS is_team_flash")
        ]
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        exclude_clause = self._build_select_exclude_clause(exclude_cols)
        additional_sql = ",\n        ".join(enum_exprs + calc_exprs)
        if additional_sql:
            select_body = f"{exclude_clause},\n        {additional_sql}"
        else:
            select_body = exclude_clause

        return f"""
{pre_transform_ctes},
_flash_base AS (
    SELECT
        {select_body}
    FROM {source_relation}
),
_transformed AS (
    SELECT
        *,
        (
            flasher_team_id = flashed_team_id
            AND flasher_team_id IN (2, 3)
            AND flashed_team_id IN (2, 3)
            AND flash_duration_raw >= 2.0
        ) AS is_team_flash
    FROM _flash_base
)
SELECT
    *
FROM _transformed
"""


class GrenadeEventsDuckDBPipeline(DuckDBBaseEntityPipeline):
    """grenade_events — standard enum mappings."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "grenade_events", **kw)


class WeaponFireEventsDuckDBPipeline(_ArrowDayBatchEntityPipeline):
    """weapon_fire_events — standard enum mappings."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "weapon_fire_events", **kw)


class RoundEventsDuckDBPipeline(DuckDBBaseEntityPipeline):
    """round_events — standard enum mappings + round_duration_seconds."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "round_events", **kw)


class _NonPlayerSourceMixin:
    """Non-players of a day (``non_player_detection``) for the entities that use them.

    ``_ensure_non_players(day)`` builds, once per ``match_date``, the temp table
    ``_non_players_<entity>`` ``(match_id, map_partition, steam_id_64)`` from bronze
    ``player_event_states`` (boundary events) and ``kill_events``. It is empty and
    ``_non_players_available`` is False when either bronze table cannot be read: the flag
    ``is_non_player`` is then NULL (unknown) and no id is left out of the team aggregates.

    Users: ``team_event_states`` and ``team_states`` (``_recompute_team_aggregates``, one
    aggregation for both) and the player tables (``_non_player_flag_sql``).
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._non_player_day: Optional[str] = None
        self._non_players_available = False

    @property
    def _non_player_table(self) -> str:
        return f"_non_players_{self.entity_name}"

    def _non_player_stats(self, day: str) -> Dict[str, Any]:
        return self.stats.setdefault("non_player_detection", {"days": {}})["days"].setdefault(day, {})

    def _bronze_day_rows(
        self, entity: str, day: str, columns: Tuple[str, ...], row_filter: Optional[ds.Expression] = None
    ) -> Tuple[Optional[pa.Table], str]:
        """``(rows of one match_date of a bronze table, "")`` or ``(None, reason)`` when the table
        is absent or lacks a column. Read errors other than an absent table propagate.

        ``row_filter`` is applied to each scanned batch, not pushed into the parquet scan. Pushed
        down, pyarrow prunes row groups on the statistics of each file in the file's own types,
        and a bronze file written with ``string_view`` columns (one file of player_event_states
        2026-07-19) makes that raise ``ArrowNotImplementedError`` (no ``greater_equal`` kernel for
        ``string_view``). The scanned batches carry the Delta schema's types, where the filter
        works for every file. Only the kept rows of each batch are held.
        """
        from .delta_snapshots import table_exists, table_for_read

        path = self._require_lake_settings_for(
            self._normalize_path(self.config.get_bronze_table_path(entity))
        )
        source = self._window_source_table(path)
        if source is not None:
            # The window's rows were read for the run once; filter them in memory (the batches carry the
            # Delta schema's types, as the lake scan below does).
            missing = sorted(set(columns) - set(self._table_column_names(source)))
            if missing:
                return None, f"bronze_{entity}_missing_columns:{','.join(missing)}"
            rows = self._read_bronze_arrow(
                source, partitions=[("match_date", "=", day)], columns=list(columns)
            )
            return (rows if row_filter is None else rows.filter(row_filter)), ""
        storage_options = self._get_storage_options()
        if not table_exists(path, storage_options=storage_options):
            return None, f"bronze_{entity}_missing"
        table = table_for_read(path, storage_options=storage_options)
        missing = sorted(set(columns) - {field.name for field in table.schema().fields})
        if missing:
            return None, f"bronze_{entity}_missing_columns:{','.join(missing)}"
        scanner = table.to_pyarrow_dataset(partitions=[("match_date", "=", day)]).scanner(
            columns=list(columns)
        )
        if row_filter is None:
            return scanner.to_table(), ""
        rows = pa.Table.from_batches(
            (batch.filter(row_filter) for batch in scanner.to_batches()),
            schema=scanner.projected_schema,
        )
        return rows, ""

    def _register_normalized(self, view: str, rows: pa.Table) -> None:
        """``view``: ``rows`` with the silver ``map_partition`` (bronze 0 -> 1)."""
        raw = f"{view}_raw"
        self.con.register(raw, rows)
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * EXCLUDE (map_partition), "
            f"{normalized_map_partition_projection_sql()} FROM {raw}"
        )

    def _drop_registered(self, *views: str) -> None:
        for view in views:
            with contextlib.suppress(Exception):
                self.con.execute(f"DROP VIEW IF EXISTS {view}")
            with contextlib.suppress(Exception):
                self.con.unregister(f"{view}_raw")

    def _ensure_non_players(self, day: str) -> None:
        """Build the non-player table of ``day`` (once per day and pipeline)."""
        if self._non_player_day == day:
            return
        table = self._non_player_table
        self.con.execute(
            f"CREATE OR REPLACE TEMP TABLE {table} "
            "(match_id BIGINT, map_partition BIGINT, steam_id_64 BIGINT)"
        )
        self._non_player_day = day
        self._non_players_available = False
        stats = self._non_player_stats(day)
        boundary, reason = self._bronze_day_rows(
            "player_event_states",
            day,
            non_player_detection.BOUNDARY_ROW_COLUMNS,
            ds.field("event_type").isin(list(non_player_detection.BOUNDARY_EVENT_TYPES)),
        )
        kills = None
        if boundary is not None:
            kills, reason = self._bronze_day_rows("kill_events", day, non_player_detection.KILL_ROW_COLUMNS)
        if boundary is None or kills is None:
            stats.update({"available": False, "reason": reason, "non_players": 0})
            logger.warning(
                "non-player detection unavailable for %s on %s (%s); is_non_player is NULL and "
                "no id is left out of the team aggregates",
                self.entity_name,
                day,
                reason,
            )
            return
        self._register_normalized("_np_boundary", boundary)
        self._register_normalized("_np_kills", kills)
        try:
            self.con.execute(
                f"INSERT INTO {table} "
                + non_player_detection.non_player_ids_sql("_np_boundary", "_np_kills")
            )
        finally:
            self._drop_registered("_np_boundary", "_np_kills")
        self._non_players_available = True
        stats.update(
            {"available": True, "non_players": int(self._fetch_scalar(f"SELECT COUNT(*) FROM {table}"))}
        )

    def _non_player_flag_sql(self, alias: str) -> str:
        """Expression of ``is_non_player`` for the rows of ``alias`` (NULL when unknown)."""
        if not self._non_players_available:
            return "CAST(NULL AS BOOLEAN)"
        return (
            f"EXISTS (SELECT 1 FROM {self._non_player_table} AS _np "
            f"WHERE _np.match_id = {alias}.match_id AND _np.map_partition = {alias}.map_partition "
            f"AND _np.steam_id_64 = {alias}.steam_id_64)"
        )

    def _recompute_team_aggregates(
        self,
        team_rows: pa.Table,
        day: str,
        player_entity: str,
        team_key: Tuple[str, ...],
    ) -> pa.Table:
        """``team_rows`` of ``day`` with money, equipment value and alive players summed over the
        bronze ``player_entity`` rows of the same key without non-players (spec S1).

        Unchanged when a bronze source is unavailable (recorded in the stats). The DQ filters
        run on the recomputed values and stay as guards.
        """
        aggregate_columns = set(non_player_detection.TEAM_AGGREGATE_COLUMNS)
        if team_rows.num_rows == 0 or not aggregate_columns <= set(team_rows.column_names):
            return team_rows
        self._ensure_non_players(day)
        player_columns = (
            "match_id",
            "map_partition",
            *team_key,
            *non_player_detection.PLAYER_AGGREGATE_COLUMNS,
        )
        players, reason = self._bronze_day_rows(player_entity, day, tuple(dict.fromkeys(player_columns)))
        stats = self._non_player_stats(day)
        stats["team_rows"] = team_rows.num_rows
        if players is None:
            stats["team_aggregates"] = f"unchanged: {reason}"
            logger.warning(
                "team aggregates of %s on %s keep the parser values (%s)", self.entity_name, day, reason
            )
            return team_rows
        self.con.register("_np_team_raw", team_rows)
        self._register_normalized("_np_players", players)
        try:
            sql = non_player_detection.recompute_team_aggregates_sql(
                "_np_team_raw", team_key, "_np_players", self._non_player_table
            )
            result = self._materialize_arrow_result(self.con.execute(sql).arrow())
        finally:
            self._drop_registered("_np_players")
            with contextlib.suppress(Exception):
                self.con.unregister("_np_team_raw")
        stats["team_aggregates"] = "recomputed"
        return result.cast(team_rows.schema)


class TeamStatesDuckDBPipeline(_NonPlayerSourceMixin, _ArrowDayEntityPipeline):
    """team_states — standard team enum mapping; money, equipment value and alive players
    without non-players (summed over the bronze ``player_states`` rows of the same tick)."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "team_states", **kw)

    def _load_day_source(self, match_date_value: str) -> pa.Table:
        return self._recompute_team_aggregates(
            super()._load_day_source(match_date_value),
            match_date_value,
            "player_states",
            ("round_num", "tick", "team"),
        )


class TeamEventStatesDuckDBPipeline(_NonPlayerSourceMixin, _ArrowDayBatchEntityPipeline):
    """team_event_states with event metadata and team identity fields preserved; money,
    equipment value and alive players without non-players (summed over the bronze
    ``player_event_states`` rows of the same event and side)."""

    _PRESERVED_METADATA_COLUMNS = {"event_key", "event_name"}

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "team_event_states", **kw)

    def _load_day_source(self, match_date_value: str) -> pa.Table:
        return self._recompute_team_aggregates(
            super()._load_day_source(match_date_value),
            match_date_value,
            "player_event_states",
            ("event_id", "team"),
        )

    def _get_centralized_metadata_columns(self):
        return [
            column
            for column in super()._get_centralized_metadata_columns()
            if column not in self._PRESERVED_METADATA_COLUMNS
        ]

    def _build_transform_sql(self, source_table: str) -> str:
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        team_case = _team_case("team")
        current_columns = self._current_transform_columns or set()
        identity_exprs = []
        for column_name, column_type in [
            ("team_hltv_id", "INTEGER"),
            ("team_canonical_name", "VARCHAR"),
            ("team_identity_status", "VARCHAR"),
        ]:
            if column_name not in current_columns:
                identity_exprs.append(f"CAST(NULL AS {column_type}) AS {column_name}")

        identity_sql = ""
        if identity_exprs:
            identity_sql = ",\n        " + ",\n        ".join(identity_exprs)

        return f"""
{pre_transform_ctes},
_transformed AS (
    SELECT
        {self._build_select_exclude_clause([
            "team",
        ])},
        team                        AS team_id,
        {team_case}                 AS team{identity_sql}
    FROM {source_relation}
)
SELECT
    *
FROM _transformed
"""


class EventStateAvailabilityDuckDBPipeline(DuckDBBaseEntityPipeline):
    """event_state_availability coverage metrics at match/map/date grain."""

    _ALLOWLIST_SOURCE_ORDER = (
        "event_index",
        "player_event_states",
        "team_event_states",
    )

    _SOURCE_ENTITIES = [
        "round_events",
        "event_index",
        "player_event_states",
        "team_event_states",
    ]
    BRONZE_SOURCE_ENTITIES = tuple(_SOURCE_ENTITIES)

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "event_state_availability", **kw)
        self._availability_source_views: Dict[str, str] = {}
        self._allowed_missing_source_maps = self._parse_allowed_missing_source_maps()

    def _coverage_quality_config(self) -> Dict[str, Any]:
        return (self.entity_config.data_quality or {}).get("event_state_capture", {})

    def _coverage_threshold(self, key: str, default: float) -> float:
        return float(self._coverage_quality_config().get(key, default))

    def _normalize_allowlist_match_date(self, value: Any) -> str:
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        if value is None:
            raise ValueError("allowed_missing_source_maps entries require match_date")

        try:
            return date.fromisoformat(str(value)).isoformat()
        except ValueError as exc:
            raise ValueError(
                "allowed_missing_source_maps match_date must be YYYY-MM-DD; "
                f"got {value!r}"
            ) from exc

    def _normalize_allowed_missing_sources(self, value: Any) -> str:
        if not isinstance(value, list) or not value:
            raise ValueError(
                "allowed_missing_source_maps entries require non-empty "
                "allowed_missing_sources"
            )

        allowed = set(self._ALLOWLIST_SOURCE_ORDER)
        sources = [str(source) for source in value]
        invalid = sorted(set(sources) - allowed)
        if invalid:
            raise ValueError(
                "allowed_missing_sources may only contain "
                f"{', '.join(self._ALLOWLIST_SOURCE_ORDER)}; invalid={invalid}"
            )
        if len(set(sources)) != len(sources):
            raise ValueError(
                "allowed_missing_sources contains duplicate source names: "
                f"{sources}"
            )

        return ",".join(source for source in self._ALLOWLIST_SOURCE_ORDER if source in sources)

    def _parse_allowed_missing_source_maps(self) -> List[Dict[str, Any]]:
        raw_entries = self._coverage_quality_config().get("allowed_missing_source_maps", [])
        if raw_entries is None:
            raw_entries = []
        if not isinstance(raw_entries, list):
            raise ValueError("allowed_missing_source_maps must be a list")

        normalized: List[Dict[str, Any]] = []
        seen = set()
        for index, entry in enumerate(raw_entries):
            if not isinstance(entry, dict):
                raise ValueError(
                    "allowed_missing_source_maps entries must be mappings; "
                    f"entry {index} is {type(entry).__name__}"
                )
            try:
                match_id = int(entry["match_id"])
                map_partition = int(entry["map_partition"])
            except KeyError as exc:
                raise ValueError(
                    "allowed_missing_source_maps entries require match_id and map_partition"
                ) from exc
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "allowed_missing_source_maps match_id and map_partition must be integers"
                ) from exc

            match_date = self._normalize_allowlist_match_date(entry.get("match_date"))
            key = (match_id, map_partition, match_date)
            if key in seen:
                raise ValueError(
                    "duplicate allowed_missing_source_maps key "
                    f"match_id={match_id}, map_partition={map_partition}, "
                    f"match_date={match_date}"
                )
            seen.add(key)

            reason = str(entry.get("reason", "")).strip()
            if not reason:
                raise ValueError(
                    "allowed_missing_source_maps entries require a non-empty reason"
                )

            normalized.append(
                {
                    "match_id": match_id,
                    "map_partition": map_partition,
                    "match_date": match_date,
                    "allowed_missing_sources": self._normalize_allowed_missing_sources(
                        entry.get("allowed_missing_sources")
                    ),
                    "reason": reason,
                }
            )

        return normalized

    def _build_allowlist_cte_sql(self) -> str:
        if not self._allowed_missing_source_maps:
            return """
allowed_missing_source_maps AS (
    SELECT
        CAST(NULL AS BIGINT) AS match_id,
        CAST(NULL AS BIGINT) AS map_partition,
        CAST(NULL AS DATE) AS match_date,
        CAST(NULL AS VARCHAR) AS event_state_capture_allowed_missing_sources,
        CAST(NULL AS VARCHAR) AS event_state_capture_exception_reason
    WHERE FALSE
)"""

        rows = []
        for entry in self._allowed_missing_source_maps:
            reason = self._sql_quote(entry["reason"])
            rows.append(
                "    SELECT "
                f"{entry['match_id']}::BIGINT AS match_id, "
                f"{entry['map_partition']}::BIGINT AS map_partition, "
                f"DATE '{entry['match_date']}' AS match_date, "
                f"'{entry['allowed_missing_sources']}' AS event_state_capture_allowed_missing_sources, "
                f"'{reason}' AS event_state_capture_exception_reason"
            )
        return "allowed_missing_source_maps AS (\n" + "\n    UNION ALL\n".join(rows) + "\n)"

    def _register_bronze_entity(self, entity_name: str) -> str:
        bronze_path = self._normalize_path(self.config.get_bronze_table_path(entity_name))
        source_columns = self._get_source_columns(bronze_path)
        source_sql = self._build_source_select_sql(bronze_path, source_columns)
        view_name = f"_bronze_event_state_availability_{entity_name}"
        self.con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS {source_sql}")
        return view_name

    def read_bronze(self) -> str:
        counts: Dict[str, int] = {}
        for entity_name in self._SOURCE_ENTITIES:
            view_name = self._register_bronze_entity(entity_name)
            self._availability_source_views[entity_name] = view_name
            counts[entity_name] = self._count_rows(f"SELECT * FROM {view_name}")

        self.stats["bronze_record_counts"] = counts
        self.stats["bronze_record_count"] = sum(counts.values())
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")
        return self._availability_source_views["round_events"]

    def _build_availability_sql(
        self,
        base_table: str,
        event_index_table: str,
        player_event_states_table: str,
        team_event_states_table: str,
    ) -> str:
        min_event_index = self._coverage_threshold("min_recent_event_index_coverage_pct", 100.0)
        min_player = self._coverage_threshold("min_recent_player_event_id_coverage_pct", 95.0)
        min_team = self._coverage_threshold("min_recent_team_event_id_coverage_pct", 95.0)
        allowlist_cte = self._build_allowlist_cte_sql()

        return f"""
WITH
{allowlist_cte},
base_maps AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        match_date
    FROM {base_table}
    WHERE match_id IS NOT NULL
      AND map_partition IS NOT NULL
      AND match_date IS NOT NULL
),
event_index_counts AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        COUNT(DISTINCT event_id) AS event_index_event_ids
    FROM {event_index_table}
    WHERE event_id IS NOT NULL
    GROUP BY 1, 2, 3
),
player_event_counts AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        COUNT(DISTINCT event_id) AS player_event_state_event_ids
    FROM {player_event_states_table}
    WHERE event_id IS NOT NULL
    GROUP BY 1, 2, 3
),
team_event_counts AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        COUNT(DISTINCT event_id) AS team_event_state_event_ids
    FROM {team_event_states_table}
    WHERE event_id IS NOT NULL
    GROUP BY 1, 2, 3
),
availability_counts AS (
    SELECT
        base_maps.match_id,
        base_maps.map_partition,
        base_maps.match_date,
        COALESCE(event_index_counts.event_index_event_ids, 0) AS event_index_event_ids,
        COALESCE(player_event_counts.player_event_state_event_ids, 0) AS player_event_state_event_ids,
        COALESCE(team_event_counts.team_event_state_event_ids, 0) AS team_event_state_event_ids
    FROM base_maps
    LEFT JOIN event_index_counts USING (match_id, map_partition, match_date)
    LEFT JOIN player_event_counts USING (match_id, map_partition, match_date)
    LEFT JOIN team_event_counts USING (match_id, map_partition, match_date)
),
coverage AS (
    SELECT
        *,
        GREATEST(
            event_index_event_ids,
            player_event_state_event_ids,
            team_event_state_event_ids
        ) AS observed_event_ids,
        event_index_event_ids > 0 AS has_event_index,
        player_event_state_event_ids > 0 AS has_player_event_states,
        team_event_state_event_ids > 0 AS has_team_event_states
    FROM availability_counts
),
coverage_percentages AS (
    SELECT
        *,
        ROUND(
            CASE
                WHEN observed_event_ids > 0
                    THEN event_index_event_ids * 100.0 / observed_event_ids
                ELSE 0.0
            END,
            2
        ) AS event_index_coverage_pct,
        ROUND(
            CASE
                WHEN event_index_event_ids > 0
                    THEN player_event_state_event_ids * 100.0 / event_index_event_ids
                ELSE 0.0
            END,
            2
        ) AS player_event_id_coverage_pct,
        ROUND(
            CASE
                WHEN event_index_event_ids > 0
                    THEN team_event_state_event_ids * 100.0 / event_index_event_ids
                ELSE 0.0
            END,
            2
        ) AS team_event_id_coverage_pct
    FROM coverage
),
statused AS (
    SELECT
        *,
        TRIM(BOTH ',' FROM CONCAT(
            CASE WHEN NOT has_event_index THEN 'event_index,' ELSE '' END,
            CASE WHEN NOT has_player_event_states THEN 'player_event_states,' ELSE '' END,
            CASE WHEN NOT has_team_event_states THEN 'team_event_states,' ELSE '' END
        )) AS event_state_missing_sources,
        CASE
            WHEN NOT has_event_index
             AND NOT has_player_event_states
             AND NOT has_team_event_states
                THEN 'unavailable'
            WHEN has_event_index
             AND has_player_event_states
             AND has_team_event_states
             AND event_index_coverage_pct >= {min_event_index}
             AND player_event_id_coverage_pct >= {min_player}
             AND team_event_id_coverage_pct >= {min_team}
                THEN 'captured'
            ELSE 'partial'
        END AS event_state_capture_status
    FROM coverage_percentages
)
SELECT
    statused.match_id,
    statused.map_partition,
    statused.match_date,
    statused.has_event_index,
    statused.has_player_event_states,
    statused.has_team_event_states,
    statused.event_index_event_ids,
    statused.player_event_state_event_ids,
    statused.team_event_state_event_ids,
    statused.observed_event_ids,
    statused.event_index_coverage_pct,
    statused.player_event_id_coverage_pct,
    statused.team_event_id_coverage_pct,
    statused.event_state_missing_sources,
    statused.event_state_capture_status,
    allowed_missing_source_maps.event_state_capture_allowed_missing_sources,
    allowed_missing_source_maps.event_state_capture_exception_reason,
    COALESCE((
        statused.event_state_capture_status <> 'captured'
        AND statused.event_state_missing_sources
            = allowed_missing_source_maps.event_state_capture_allowed_missing_sources
    ), FALSE) AS event_state_capture_exception_allowed
FROM statused
LEFT JOIN allowed_missing_source_maps
  ON statused.match_id = allowed_missing_source_maps.match_id
 AND statused.map_partition = allowed_missing_source_maps.map_partition
 AND statused.match_date = allowed_missing_source_maps.match_date
"""

    def _build_transform_sql(self, source_table: str) -> str:
        event_index_view = self._availability_source_views.get("event_index", "event_index")
        player_view = self._availability_source_views.get("player_event_states", "player_event_states")
        team_view = self._availability_source_views.get("team_event_states", "team_event_states")
        return self._build_availability_sql(
            source_table,
            event_index_view,
            player_view,
            team_view,
        )

    def _validate_event_state_coverage(self, sql: str) -> None:
        quality_config = self._coverage_quality_config()
        capture_start = quality_config.get("recent_match_date_start", "2026-05-02")
        mode = quality_config.get("mode", "fail")
        capture_start_sql = self._sql_quote(str(capture_start))

        checked_count = self._count_rows(
            f"""
SELECT *
FROM ({sql}) AS availability
WHERE match_date >= DATE '{capture_start_sql}'
"""
        )
        non_captured_count = self._count_rows(
            f"""
SELECT *
FROM ({sql}) AS availability
WHERE match_date >= DATE '{capture_start_sql}'
  AND event_state_capture_status <> 'captured'
"""
        )
        allowed_exception_count = self._count_rows(
            f"""
SELECT *
FROM ({sql}) AS availability
WHERE match_date >= DATE '{capture_start_sql}'
  AND event_state_capture_status <> 'captured'
  AND COALESCE(event_state_capture_exception_allowed, FALSE) = TRUE
"""
        )
        failure_count = self._count_rows(
            f"""
SELECT *
FROM ({sql}) AS availability
WHERE match_date >= DATE '{capture_start_sql}'
  AND event_state_capture_status <> 'captured'
  AND COALESCE(event_state_capture_exception_allowed, FALSE) = FALSE
"""
        )
        self.stats["event_state_coverage"] = {
            "enabled": True,
            "mode": mode,
            "recent_match_date_start": capture_start,
            "rows_checked": checked_count,
            "non_captured_rows": non_captured_count,
            "allowed_exception_rows": allowed_exception_count,
            "failed_rows": failure_count,
            "passed": failure_count == 0,
        }
        self.stats["steps_completed"].append("event_state_coverage_dq")

        if failure_count and mode == "fail":
            sample = self.con.execute(
                f"""
SELECT
    match_id,
    map_partition,
    match_date,
    event_state_capture_status,
    event_state_missing_sources,
    event_state_capture_allowed_missing_sources,
    event_state_capture_exception_reason,
    event_index_coverage_pct,
    player_event_id_coverage_pct,
    team_event_id_coverage_pct
FROM ({sql}) AS availability
WHERE match_date >= DATE '{capture_start_sql}'
  AND event_state_capture_status <> 'captured'
  AND COALESCE(event_state_capture_exception_allowed, FALSE) = FALSE
LIMIT 10
"""
            ).fetchall()
            raise ValueError(
                "event_state_availability recent coverage DQ failed: "
                f"{failure_count} rows on or after {capture_start} are not captured; "
                f"sample={sample}"
            )

    def _execute(self, write_output: bool, output_path: Optional[str]) -> pa.Table:
        import time as _time

        t0 = _time.time()
        logger.info("=" * 60)
        logger.info("DuckDB pipeline: event_state_availability")
        logger.info("=" * 60)

        try:
            base_view = self.read_bronze()
            sql = self._build_transform_sql(base_view)
            self._validate_event_state_coverage(sql)
            result = self._run_single_sql(
                sql=sql,
                write_output=write_output,
                output_path=output_path,
            )
            self.stats["duration_seconds"] = _time.time() - t0
            return result
        except Exception as exc:
            logger.error("DuckDB event_state_availability pipeline failed: %s", exc)
            self.stats["errors"].append(str(exc))
            raise


class EventIndexDuckDBPipeline(DuckDBBaseEntityPipeline):
    """event_index - event-grain lookup keyed by match/map/event_id."""

    _PRESERVED_METADATA_COLUMNS = {"event_key", "event_name"}

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "event_index", **kw)

    def _get_centralized_metadata_columns(self):
        return [
            column
            for column in super()._get_centralized_metadata_columns()
            if column not in self._PRESERVED_METADATA_COLUMNS
        ]

    def _build_dedup_qualify(self, available_columns=None) -> str:
        # event_index orders by tick and its identifying text columns first; the
        # content hash of the whole row is appended so that rows equal on all of
        # those but different elsewhere still have a total order.
        order_terms = [
            "tick DESC NULLS LAST",
            "source_table ASC NULLS LAST",
            "event_type ASC NULLS LAST",
            "event_subtype ASC NULLS LAST",
            "event_key ASC NULLS LAST",
            "event_name ASC NULLS LAST",
        ]
        content_hash = self._build_dedup_content_hash_term(available_columns)
        if content_hash:
            order_terms.append(content_hash)
        return (
            "ROW_NUMBER() OVER ("
            "PARTITION BY match_id, map_partition, event_id "
            f"ORDER BY {', '.join(order_terms)}"
            ") = 1"
        )

    def _record_deduplication_stats(self, source_table: str) -> None:
        dq_where = self._build_dq_where(
            exclude_filter_names=self._get_pre_transform_dq_filter_exclusions()
        )
        where_clause = f"WHERE {dq_where}" if dq_where else ""
        rows = self.con.execute(
            f"""
SELECT
    COUNT(*) AS input_records,
    COUNT(DISTINCT (match_id, map_partition, event_id)) AS distinct_keys,
    SUM(CASE WHEN event_id IS NULL THEN 1 ELSE 0 END) AS null_event_id_records
FROM {source_table}
{where_clause}
"""
        ).fetchone()
        duplicate_key_count = self.con.execute(
            f"""
SELECT COUNT(*)
FROM (
    SELECT match_id, map_partition, event_id
    FROM {source_table}
    {where_clause}
    GROUP BY match_id, map_partition, event_id
    HAVING COUNT(*) > 1
) AS duplicate_keys
"""
        ).fetchone()[0]
        input_records = int(rows[0] or 0)
        distinct_keys = int(rows[1] or 0)
        self.stats["deduplication"] = {
            "enabled": True,
            "key_columns": ["match_id", "map_partition", "event_id"],
            "sequence_by": "tick",
            "tie_breaker_columns": [
                "source_table",
                "event_type",
                "event_subtype",
                "event_key",
                "event_name",
            ],
            "deterministic": True,
            "input_records": input_records,
            "distinct_keys": distinct_keys,
            "duplicate_keys": int(duplicate_key_count or 0),
            "duplicate_records_removed": input_records - distinct_keys,
            "null_event_id_records": int(rows[2] or 0),
        }

    def _build_transform_sql(self, source_table: str) -> str:
        self._record_deduplication_stats(source_table)
        return super()._build_transform_sql(source_table)


# ---------------------------------------------------------------------------
# kill_events — inventory MAP transforms + kill classifications
# ---------------------------------------------------------------------------

class KillEventsDuckDBPipeline(_ArrowDayBatchEntityPipeline):
    """kill_events with inventory MAP transforms and kill classifications."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "kill_events", **kw)

    def _build_transform_sql(self, source_table: str) -> str:  # noqa: C901
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        killer_team_case = _team_case("killer_team")
        victim_team_case = _team_case("victim_team")
        weapon_case = _weapon_type_case("weapon_type")
        weapon_class_case = _weapon_class_case("weapon_class")

        killer_inv_no_knife = map_remove_knife_sql("killer_inventory_snapshot")
        victim_inv_no_knife = map_remove_knife_sql("victim_inventory_snapshot")
        killer_inv_names = map_ids_to_names_sql("_killer_inv_clean", WEAPON_TYPE_MAP)
        victim_inv_names = map_ids_to_names_sql("_victim_inv_clean", WEAPON_TYPE_MAP)

        return f"""
{pre_transform_ctes},
_enum AS (
    SELECT
        {self._build_select_exclude_clause([
            "killer_team",
            "victim_team",
            "weapon_type",
            "weapon_class",
            "killer_inventory_snapshot",
            "victim_inventory_snapshot",
        ])},
        -- Team renames
        killer_team                            AS killer_team_id,
        {killer_team_case}                     AS killer_team,
        victim_team                            AS victim_team_id,
        {victim_team_case}                     AS victim_team,
        -- Weapon renames
        weapon_type                            AS weapon_type_id,
        {weapon_case}                          AS weapon,
        weapon_class                           AS weapon_class_id,
        {weapon_class_case}                    AS weapon_class,
        -- Wallbang flag
        (penetrated_objects > 0)               AS is_wallbang,
        -- Inventory MAP: remove knife
        {killer_inv_no_knife}                  AS _killer_inv_clean,
        {victim_inv_no_knife}                  AS _victim_inv_clean
    FROM {source_relation} AS src
),
_classified AS (
    SELECT
        * EXCLUDE (_killer_inv_clean, _victim_inv_clean),
        -- Kill type flags (can reference aliases from _enum)
        (killer_steam_id = victim_steam_id)                               AS is_suicide,
        (killer_team_id = victim_team_id AND killer_steam_id != victim_steam_id) AS is_team_kill,
        (weapon_type_id = 405)                                            AS is_knife_kill,
        CASE
            WHEN killer_steam_id = victim_steam_id              THEN 'Suicide'
            WHEN killer_team_id  = victim_team_id               THEN 'TeamKill'
            WHEN weapon_type_id  = 405                          THEN 'KnifeKill'
            ELSE 'NormalKill'
        END                                                               AS kill_type,
        -- Inventory: knife-removed MAP (ID keys)
        _killer_inv_clean                                                 AS killer_inventory_snapshot,
        _victim_inv_clean                                                 AS victim_inventory_snapshot,
        -- Inventory: name-keyed MAP
        {killer_inv_names}                                                AS killer_inventory_snapshot_name,
        {victim_inv_names}                                                AS victim_inventory_snapshot_name
    FROM _enum
)
SELECT
    *
FROM _classified
"""


# ---------------------------------------------------------------------------
# economy_events — inventory MAP + item name/value
# ---------------------------------------------------------------------------

class EconomyEventsDuckDBPipeline(_ArrowDayChunkedEntityPipeline):
    """economy_events with chunked inventory MAP transforms, item name, and item value."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "economy_events", **kw)

    def _build_transform_sql(self, source_table: str) -> str:
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        player_team_case = _team_case("player_team")
        item_name_case = build_case_when_sql("item_type", WEAPON_TYPE_MAP, "Unknown")
        item_class_case = build_case_when_sql("item_class", EQUIPMENT_CLASS_MAP, "Unknown")

        inv_no_knife = map_remove_knife_sql("inventory_snapshot")
        inv_names = map_ids_to_names_sql("_inv_id", WEAPON_TYPE_MAP)

        # item_value: prices come from cs_platform_common.weapon_prices via WEAPON_TYPE_MAP names
        # (silver/item_values.py); ids outside WEAPON_TYPE_MAP (item_name 'Unknown') get 0.
        price_cases = " ".join(
            f"WHEN {k} THEN {v}" for k, v in sorted(item_value_by_id().items())
        )
        item_value_sql = f"CASE item_type {price_cases} ELSE 0 END"

        return f"""
{pre_transform_ctes},
_enum AS (
    SELECT
        {self._build_select_exclude_clause(["player_team", "inventory_snapshot"])},
        player_team                     AS player_team_id,
        {player_team_case}              AS player_team,
        {item_name_case}                AS item_name,
        {item_class_case}               AS item_class_name,
        {item_value_sql}                AS item_value,
        (tick - round_start_tick) / 64.0 AS round_time,
        -- Inventory: remove knife, keep ID-keyed version
        {inv_no_knife}                  AS _inv_id
    FROM {source_relation}
),
_inv_named AS (
    SELECT
        * EXCLUDE (_inv_id),
        _inv_id                         AS inventory_snapshot_id,
        {inv_names}                     AS inventory_snapshot,
        COALESCE(cardinality(_inv_id), 0) AS inventory_size
    FROM _enum
)
SELECT
    *
FROM _inv_named
"""


class PlayerEventStatesDuckDBPipeline(_NonPlayerSourceMixin, _ArrowDayChunkedEntityPipeline):
    """player_event_states with event metadata and inventory string preserved.

    The heaviest entity per day (millions of wide rows on the densest day), so its result is
    streamed to the writer and never held as one table.
    """

    _PRESERVED_METADATA_COLUMNS = {"event_key", "event_name"}

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "player_event_states", **kw)

    def _get_centralized_metadata_columns(self):
        return [
            column
            for column in super()._get_centralized_metadata_columns()
            if column not in self._PRESERVED_METADATA_COLUMNS
        ]

    def _prepare_day_shared_state(
        self, match_date_value: str, day_source_view: Optional[str] = None
    ) -> None:
        self._ensure_non_players(match_date_value)
        super()._prepare_day_shared_state(match_date_value, day_source_view)

    def _build_transform_sql(self, source_table: str) -> str:
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        team_case = _team_case("team")
        current_columns = self._current_transform_columns or set()
        identity_exprs = []
        for column_name, column_type in [
            ("player_hltv_id", "INTEGER"),
            ("player_canonical_name", "VARCHAR"),
            ("player_team_hltv_id", "INTEGER"),
            ("player_identity_status", "VARCHAR"),
        ]:
            if column_name not in current_columns:
                identity_exprs.append(f"CAST(NULL AS {column_type}) AS {column_name}")

        identity_sql = ""
        if identity_exprs:
            identity_sql = ",\n        " + ",\n        ".join(identity_exprs)

        return f"""
{pre_transform_ctes},
_transformed AS (
    SELECT
        {self._build_select_exclude_clause([
            "team",
            "inventory",
        ])},
        team                        AS team_id,
        {team_case}                 AS team,
        CASE
            WHEN inventory IS NULL THEN NULL
            ELSE CAST(inventory AS VARCHAR)
        END                         AS inventory,
        {self._non_player_flag_sql("src")} AS is_non_player{identity_sql}
    FROM {source_relation} AS src
)
SELECT
    *
FROM _transformed
"""


# ---------------------------------------------------------------------------
# player_states — inventory STRUCT → JSON string
# ---------------------------------------------------------------------------

_ROUND_TIME_COLUMN = "round_time_from_freeze_end"
_ROUND_TIME_SOURCE_COLUMN = "round_time_from_freeze_end_source"
_TEAM_ROUND_TIME_RAW_VIEW = "_bronze_team_states_round_time_raw"
_TEAM_ROUND_TIME_TABLE = "_team_states_round_time_day"


class PlayerStatesDuckDBPipeline(_NonPlayerSourceMixin, _ArrowDayChunkedEntityPipeline):
    """player_states with inventory STRUCT converted to JSON string.

    Round time: the parser's periodic player sampler never sets
    ``round_time_from_freeze_end`` (bronze holds 0.0 with an empty source), while
    the same tick's team snapshot carries the round clock. Per day the source view
    joins bronze ``team_states`` on the raw key ``(match_id, map_partition, round_num,
    tick)`` (before round renumbering and instance stamping, which use the raw
    bronze keys) and takes the team value for every row whose own source is
    empty. The team value is used only when all team rows of the tick agree on
    value and source and the source is non-empty; otherwise the row gets NULL
    instead of the placeholder 0.0. A value the parser did set (non-empty source)
    is never replaced.
    """

    BRONZE_SOURCE_ENTITIES = ("player_states", "team_states")

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "player_states", **kw)
        self._team_states_delta_table: Any = None
        self._team_round_time_ready: Optional[bool] = None

    # -- round time from team_states -----------------------------------------

    def _team_round_time_available(self) -> bool:
        """True when bronze team_states can supply round time for player_states rows.

        Always False when bronze player_states lacks the round time columns (nothing to
        repair). When only team_states is missing or unreadable the reason is recorded
        and the lookup stays empty: rows with an empty source then get NULL, never 0.0.
        """
        if self._team_round_time_ready is not None:
            return self._team_round_time_ready
        stats = self.stats.setdefault("team_round_time", {})

        def unavailable(reason: str) -> bool:
            stats.update({"enabled": False, "reason": reason})
            logger.warning("player_states round time from team_states unavailable: %s", reason)
            self._team_round_time_ready = False
            return False

        try:
            from deltalake import DeltaTable

            team_path = self._normalize_path(self.config.get_bronze_table_path("team_states"))
            self._team_states_delta_table = self._window_source_table(team_path) or DeltaTable(
                team_path, storage_options=self._get_storage_options()
            )
            team_columns = set(self._table_column_names(self._team_states_delta_table))
        except Exception as exc:  # noqa: BLE001 - bronze team_states missing or unreadable
            return unavailable(f"bronze_team_states_unreadable: {exc}")
        required = {"match_id", "map_partition", "round_num", "tick", _ROUND_TIME_COLUMN, _ROUND_TIME_SOURCE_COLUMN}
        missing = sorted(required - team_columns)
        if missing:
            return unavailable(f"bronze_team_states_missing_columns: {','.join(missing)}")
        stats.update({"enabled": True})
        self._team_round_time_ready = True
        return True

    def _player_states_have_round_time_columns(self) -> bool:
        return {_ROUND_TIME_COLUMN, _ROUND_TIME_SOURCE_COLUMN} <= set(self._get_arrow_source_columns())

    def _register_team_round_time(self, match_date_value: str) -> bool:
        """Build the per-tick team round-time lookup of one day.

        Returns False when bronze player_states has no round time columns (the
        projection is left as is). Otherwise the lookup table holds one row per
        ``(match_id, map_partition, round_num, tick)`` whose team rows all carry the same
        non-empty source and the same value; keys with disagreeing, NULL or empty
        team values are absent, so the player rows of that tick end up with NULL. When
        team_states is unavailable the lookup is empty.
        """
        if not self._player_states_have_round_time_columns():
            return False
        self.stats.setdefault("team_round_time", {}).setdefault("rows_without_round_time", 0)
        partition_sql = normalized_map_partition_projection_sql("map_partition", "_tr_map_partition")
        if not self._team_round_time_available():
            self.con.execute(
                f"""
CREATE OR REPLACE TEMP TABLE {_TEAM_ROUND_TIME_TABLE} AS
SELECT CAST(NULL AS BIGINT) AS _tr_match_id, CAST(NULL AS BIGINT) AS _tr_map_partition,
       CAST(NULL AS BIGINT) AS _tr_round_num, CAST(NULL AS BIGINT) AS _tr_tick,
       CAST(NULL AS DOUBLE) AS _tr_round_time, CAST(NULL AS VARCHAR) AS _tr_source
WHERE FALSE
"""
            )
            return True
        team_table = self._read_bronze_arrow(
            self._team_states_delta_table,
            partitions=[("match_date", "=", match_date_value)],
            columns=[
                "match_id", "map_partition", "round_num", "tick",
                _ROUND_TIME_COLUMN, _ROUND_TIME_SOURCE_COLUMN,
            ],
        )
        with contextlib.suppress(Exception):
            self.con.unregister(_TEAM_ROUND_TIME_RAW_VIEW)
        self.con.register(_TEAM_ROUND_TIME_RAW_VIEW, team_table)
        self.con.execute(
            f"""
CREATE OR REPLACE TEMP TABLE {_TEAM_ROUND_TIME_TABLE} AS
SELECT
    match_id AS _tr_match_id,
    {partition_sql},
    round_num AS _tr_round_num,
    tick AS _tr_tick,
    MIN({_ROUND_TIME_COLUMN}) AS _tr_round_time,
    MIN({_ROUND_TIME_SOURCE_COLUMN}) AS _tr_source
FROM {_TEAM_ROUND_TIME_RAW_VIEW}
GROUP BY 1, 2, 3, 4
HAVING COUNT(*) = COUNT({_ROUND_TIME_COLUMN})
   AND COUNT(*) = COUNT({_ROUND_TIME_SOURCE_COLUMN})
   AND MIN({_ROUND_TIME_COLUMN}) = MAX({_ROUND_TIME_COLUMN})
   AND MIN({_ROUND_TIME_SOURCE_COLUMN}) = MAX({_ROUND_TIME_SOURCE_COLUMN})
   AND MIN({_ROUND_TIME_SOURCE_COLUMN}) <> ''
"""
        )
        return True

    def _release_team_round_time(self) -> None:
        with contextlib.suppress(Exception):
            self.con.execute(f"DROP TABLE IF EXISTS {_TEAM_ROUND_TIME_TABLE}")
        with contextlib.suppress(Exception):
            self.con.unregister(_TEAM_ROUND_TIME_RAW_VIEW)

    def _build_day_source_sql(self, match_date_value: str, rows_relation: str) -> str:
        with_team_round_time = self._register_team_round_time(match_date_value)
        return self._build_projected_source_sql(rows_relation, with_team_round_time)

    def _prepare_day_shared_state(
        self, match_date_value: str, day_source_view: Optional[str] = None
    ) -> None:
        # No shared steam-id or clan state: the transform builds those CTEs itself and takes the
        # clan majority from the run's pooled registry.
        self._ensure_non_players(match_date_value)

    def _clear_day_shared_views(self) -> None:
        super()._clear_day_shared_views()
        self._release_team_round_time()

    def _record_result_statistics(self, table: pa.Table) -> None:
        if self._player_states_have_round_time_columns():
            self.stats["team_round_time"]["rows_without_round_time"] += (
                table.column(_ROUND_TIME_COLUMN).null_count
            )

    def _get_source_projection_exprs(self, source_columns):
        projection_exprs = []
        for column in source_columns:
            if column == "inventory":
                projection_exprs.append("inventory.weapons AS inventory_weapons")
            else:
                projection_exprs.append(column)
        return normalize_map_partition_projection_exprs(source_columns, projection_exprs)

    def _build_projected_source_sql(self, source_relation: str, with_team_round_time: bool = False) -> str:
        source_columns = self._get_arrow_source_columns()
        projection_exprs = self._get_source_projection_exprs(source_columns)
        from_sql = f"FROM {source_relation}"
        if with_team_round_time:
            # Rows with an empty source take the agreed team value (NULL when there is none,
            # never the parser placeholder 0.0); a parser-set value stays. The lookup holds
            # one row per key, so the join never multiplies player rows.
            empty_source = f"COALESCE({_ROUND_TIME_SOURCE_COLUMN}, '') = ''"
            replacements = {
                _ROUND_TIME_COLUMN: (
                    f"CASE WHEN {empty_source} THEN _tr_round_time ELSE {_ROUND_TIME_COLUMN} END"
                    f" AS {_ROUND_TIME_COLUMN}"
                ),
                _ROUND_TIME_SOURCE_COLUMN: (
                    f"CASE WHEN {empty_source} AND _tr_source IS NOT NULL THEN _tr_source"
                    f" ELSE {_ROUND_TIME_SOURCE_COLUMN} END AS {_ROUND_TIME_SOURCE_COLUMN}"
                ),
            }
            projection_exprs = [
                replacements.get(expr.strip(), expr) for expr in (projection_exprs or [])
            ]
            join_partition = normalized_map_partition_projection_sql("map_partition", "_unused").rsplit(
                " AS ", 1
            )[0]
            from_sql = f"""FROM {source_relation}
LEFT JOIN {_TEAM_ROUND_TIME_TABLE}
    ON match_id = _tr_match_id
   AND {join_partition} = _tr_map_partition
   AND round_num = _tr_round_num
   AND tick = _tr_tick"""
        select_body = ",\n        ".join(projection_exprs) if projection_exprs else "*"
        if "match_date" not in source_columns and "match_datetime" in source_columns:
            select_body = f"{select_body},\n        CAST(match_datetime AS DATE) AS match_date"
        return f"""
SELECT
        {select_body}
{from_sql}
""".strip()

    def _build_transform_sql(self, source_table: str) -> str:
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        team_case = _team_case("team")
        inv_json = weapons_list_to_json_sql("inventory_weapons")

        return f"""
{pre_transform_ctes},
_transformed AS (
    SELECT
        {self._build_select_exclude_clause([
            "team",
            "inventory_weapons",
            "is_defusing",
            "is_planting",
            "is_scoped",
        ])},
        team                        AS team_id,
        {team_case}                 AS team,
        -- Inventory: remove Knife from projected weapons list, then convert to JSON
        {inv_json}                  AS inventory,
        {self._non_player_flag_sql("src")} AS is_non_player
    FROM {source_relation} AS src
)
SELECT
    *
FROM _transformed
"""


# ---------------------------------------------------------------------------
# freeze_events — freeze_state_change CASE + round_time
# ---------------------------------------------------------------------------

class FreezeEventsDuckDBPipeline(DuckDBBaseEntityPipeline):
    """freeze_events with freeze_state_change and round_time calculated fields."""

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "freeze_events", **kw)

    def _build_transform_sql(self, source_table: str) -> str:
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        return f"""
{pre_transform_ctes},
_transformed AS (
    SELECT
        {self._build_select_exclude_clause()},
        CASE
            WHEN new_is_freezetime = TRUE  THEN 'started'
            WHEN new_is_freezetime = FALSE THEN 'ended'
            ELSE 'unknown'
        END                                         AS freeze_state_change,
        COALESCE(
            round_time_from_freeze_end,
            ((tick - round_start_tick) / 64.0)
        )                                           AS round_time
    FROM {source_relation}
)
SELECT
    *
FROM _transformed
"""


class MatchMetadataDuckDBPipeline(DuckDBBaseEntityPipeline):
    """match_metadata synthesized from enriched bronze round_events rows."""

    _MATCH_METADATA_COLUMNS = [
        "match_id",
        "map_partition",
        "match_date",
        "map_name",
        "match_key",
        "match_date_key",
        "match_datetime",
        "event_key",
        "event_name",
        "team1_key",
        "team2_key",
        "team1_name",
        "team2_name",
        "team1_hltv_id",
        "team2_hltv_id",
        "ingest_date",
    ]

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "match_metadata", **kw)

    def read_bronze(self) -> str:
        bronze_table = self._read_bronze_arrow(
            self._get_delta_table(),
            partitions=self._build_partition_filters(),
            columns=self._get_arrow_source_columns(),
        )
        view_name = f"_bronze_{self.entity_name}"
        raw_view_name = f"{view_name}_raw"
        with contextlib.suppress(Exception):
            self.con.unregister(raw_view_name)
            self.con.unregister(view_name)
        self.con.register(raw_view_name, bronze_table)
        # Same partition normalisation as every other silver table (0 -> 1), applied
        # before the map-name repair join and the (match_id, map_partition) dedup.
        projection = normalize_map_partition_projection_exprs(bronze_table.column_names)
        select_body = ", ".join(projection) if projection else "*"
        self.con.execute(
            f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT {select_body} FROM {raw_view_name}"
        )
        self.stats["bronze_record_count"] = bronze_table.num_rows
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")
        return view_name

    def _register_map_name_repair_reference(self, source_table: str) -> None:
        self.stats["map_name_repair"] = register_map_name_repair_reference(
            self.con,
            self.config,
            source_table,
        )

    def _build_transform_sql(self, source_table: str) -> str:
        repair_enabled = bool(getattr(getattr(self.config, "map_name_repair", None), "enabled", True))
        if repair_enabled:
            self._register_map_name_repair_reference(source_table)
            bronze_map_name_sql = canonical_map_case_sql("src.map_name", self.config)
            source_repair_cte = f"""
_source_repaired AS (
    SELECT
        src.* EXCLUDE (map_name),
        COALESCE({bronze_map_name_sql}, map_ref.canonical_map_name) AS map_name
    FROM {source_table} AS src
    LEFT JOIN {MAP_NAME_REPAIR_REFERENCE_TABLE} AS map_ref
        ON CAST(src.match_id AS BIGINT) = map_ref.match_id
       AND CAST(src.map_partition AS BIGINT) = map_ref.map_partition
),
"""
            base_source_table = "_source_repaired"
        else:
            self.stats["map_name_repair"] = {
                "enabled": False,
                "skipped": True,
                "reason": "disabled",
            }
            source_repair_cte = ""
            base_source_table = source_table
        completeness_score = " + ".join(
            f"(CASE WHEN {column_name} IS NOT NULL THEN 1 ELSE 0 END)"
            for column_name in self._MATCH_METADATA_COLUMNS
            if column_name not in {"match_id", "map_partition"}
        )
        metadata_projection = ",\n        ".join(self._MATCH_METADATA_COLUMNS)
        # Candidates equal on score, match_datetime and round_num are ordered by the
        # content hash of the projected row, so the survivor does not depend on input
        # order.
        order_terms = [
            "_metadata_score DESC",
            "match_datetime DESC NULLS LAST",
            "round_num DESC NULLS LAST",
        ]
        content_hash = self._build_dedup_content_hash_term(self._MATCH_METADATA_COLUMNS)
        if content_hash:
            order_terms.append(content_hash)
        match_metadata_order_by = ",\n            ".join(order_terms)

        # Map-level round-instance facts: the live start tick (NULL when the
        # decided round 1 is missing) and whether the tick base resets inside the map.
        if self._ensure_round_instance_registry().ready:
            map_columns_sql = "m.live_start_tick AS live_start_tick, m.tick_base_reset AS tick_base_reset"
            map_join_sql = f"""LEFT JOIN {round_instances.MAPS_TABLE} AS m
    ON d.match_id = m.match_id AND d.map_partition = m.map_partition"""
        else:
            map_columns_sql = (
                "CAST(NULL AS BIGINT) AS live_start_tick, CAST(NULL AS BOOLEAN) AS tick_base_reset"
            )
            map_join_sql = ""

        return f"""
WITH
{source_repair_cte}
_base AS (
    SELECT
        *,
        {completeness_score} AS _metadata_score
    FROM {base_source_table}
    WHERE match_id IS NOT NULL
      AND map_partition IS NOT NULL
      AND match_date IS NOT NULL
),
_deduped AS (
    SELECT
        {metadata_projection}
    FROM _base
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition
        ORDER BY
            {match_metadata_order_by}
    ) = 1
)
SELECT
    d.*,
    {map_columns_sql},
    current_timestamp AS transformation_timestamp,
    '{self.config.version}' AS pipeline_version,
    '{self.config.environment}' AS pipeline_environment
FROM _deduped AS d
{map_join_sql}
"""


# ---------------------------------------------------------------------------
# bomb_events — split into 3 silver tables
# ---------------------------------------------------------------------------

class BombEventsDuckDBPipeline(_ArrowBackedEntityPipeline):
    """bomb_events: reads one bronze table, writes 3 silver Delta tables.

    Silver tables produced:
      * bomb_pickup_drop_events — bomb carrier state (pickup / drop events)
      * bomb_plant_events — plant attempt lifecycle (start / complete / abort)
      * bomb_defuses      — defuse attempt lifecycle (start / defused)
    """

    _PLANT_EVENTS = ("plant_start", "plant", "plant_aborted")
    _DEFUSE_EVENTS = ("defuse_start", "defuse", "defuse_aborted")
    _PICKUP_EVENTS = ("pickup", "drop")

    @property
    def output_table_names(self):
        return ("bomb_pickup_drop_events", "bomb_plant_events", "bomb_defuses")

    def __init__(self, con: duckdb.DuckDBPyConnection, config: PipelineConfig, **kw):
        super().__init__(con, config, "bomb_events", **kw)

    def _output_split_table(
        self,
        arrow: pa.Table,
        table_name: str,
        output_path: Optional[str],
    ) -> None:
        if output_path:
            path = self._normalize_path(output_path.rstrip("/") + f"/{table_name}/")
        else:
            base = self.config.delta.silver_base_path or ""
            path = self._normalize_path(base.rstrip("/") + f"/{table_name}/")
        self._require_lake_settings_for(path)
        self._output_table(path, replace=Replace.TABLE).append(arrow)

    def _execute(self, write_output: bool, output_path: Optional[str]) -> pa.Table:
        import time as _time

        t0 = _time.time()
        logger.info("=" * 60)
        logger.info("DuckDB pipeline: bomb_events (3-table split)")
        logger.info("=" * 60)

        try:
            view_name = self.read_bronze()
            self._validate_schema(view_name)

            pre_transform_ctes, source_relation = self._build_pre_transform_ctes(view_name)

            player_team_case = _team_case("player_team")
            bomb_site_case = _bomb_site_case("bomb_site_code")

            base_sql = f"""
{pre_transform_ctes},
_enum AS (
    SELECT
        {self._build_select_exclude_clause(["player_team"])},
        player_team                     AS player_team_id,
        {player_team_case}              AS player_team,
        {bomb_site_case}                AS bomb_site,
        (tick - round_start_tick) / 64.0 AS round_time
    FROM {source_relation}
)
"""

            pickup_types = ", ".join(f"'{t}'" for t in self._PICKUP_EVENTS)
            plant_event_types = ", ".join(f"'{t}'" for t in self._PLANT_EVENTS)
            defuse_types = ", ".join(f"'{t}'" for t in self._DEFUSE_EVENTS)

            plants_sql = base_sql + f"SELECT * FROM _enum WHERE event_type IN ({pickup_types})"
            plant_events_sql = (
                base_sql + f"SELECT * FROM _enum WHERE event_type IN ({plant_event_types})"
            )
            defuses_sql = base_sql + f"SELECT * FROM _enum WHERE event_type IN ({defuse_types})"

            plants_arrow = self._materialize_arrow_result(self.con.execute(plants_sql).arrow())
            plant_events_arrow = self._materialize_arrow_result(self.con.execute(plant_events_sql).arrow())
            defuses_arrow = self._materialize_arrow_result(self.con.execute(defuses_sql).arrow())

            plants_count = plants_arrow.num_rows
            plant_events_count = plant_events_arrow.num_rows
            defuses_count = defuses_arrow.num_rows

            if write_output:
                # A table without a row is handed over too: the run's result for it is empty.
                self._output_split_table(plants_arrow, "bomb_pickup_drop_events", output_path)
                self._output_split_table(plant_events_arrow, "bomb_plant_events", output_path)
                self._output_split_table(defuses_arrow, "bomb_defuses", output_path)

            self.stats.update({
                "silver_record_count": plants_count + plant_events_count + defuses_count,
                "bomb_pickup_drop_events": plants_count,
                "bomb_plant_events": plant_events_count,
                "bomb_defuses": defuses_count,
                "duration_seconds": _time.time() - t0,
            })
            self.stats["steps_completed"].append("transform")

            logger.info(
                "bomb_events split complete — plants:%d plant_events:%d defuses:%d",
                plants_count,
                plant_events_count,
                defuses_count,
            )
            return plants_arrow.slice(0, 0)

        except Exception as exc:
            logger.error("DuckDB bomb_events pipeline failed: %s", exc)
            self.stats["errors"].append(str(exc))
            raise


# ---------------------------------------------------------------------------
# dq_rejected_maps — blank-clan-identity quarantine, computed once per run
# ---------------------------------------------------------------------------

class DuckDBRejectedMapsPipeline(DuckDBBaseEntityPipeline):
    """silver.dq_rejected_maps — blank-clan-identity quarantine artifact.

    Reads the ~10 SILVER event source tables that contribute clan-name columns,
    applies the EXACT canonical 15-leg detection from pipeline/rejected_maps_dq.py,
    and writes DISTINCT (match_id, map_partition, match_date, rejection_reason)
    to s3://example-legacy-lake-bucket/silver/dq_rejected_maps (Delta, partitioned by match_date).

    IMPORTANT — sources are SILVER, not bronze.  The canonical detection in
    gold_pipeline/rejected_maps.py is defined over the SILVER tables, and several
    eligibility-predicate columns are DERIVED during the silver transform and do
    NOT exist in bronze, e.g.:
      * kill_events.is_suicide / is_team_kill        (duckdb_entity_pipelines.py ~1610-1611)
      * damage_events.is_world_damage / is_self_damage / is_team_damage
    Reading bronze would either error (column not found) or silently drop the
    eligibility filter → a DIFFERENT rejected-map set than the canonical silver
    definition.  Reading the silver Delta outputs preserves byte-identical parity.

    Pattern mirrors EventStateAvailabilityDuckDBPipeline (multi-source registration
    + own flow), but the source paths resolve to the SILVER Delta outputs via
    config.get_silver_table_path(...). A source that an earlier entity of the same run
    writes is read from the rows the run holds for it (``run_outputs``).

    It also defers matches (``match_deferral``) when ``identity_resolution.defer_unresolved_matches`` is on:
    every map of a deferred match gets an ``unresolved_player`` row, which marks the match and removes none of its
    rows, and ``deferred_match_maps`` (second output table) holds what blocks it.

    The verdicts are computed before anything is committed, so in a window run the rows of maps rejected for a
    reason that purges are left out of the commit of every table the run holds (``rejected_maps_purge``).
    ``deferred_match_maps``, this table and the signature table are committed with those tables; after every commit
    succeeded come the purge of the tables the run does not write, then the history of held matches, which records
    every match with a rejected map, with deferral on or off.

    Run ordering: MUST run AFTER all silver event tables of the window are built (held by this run) or written.
    Run order follows CONFIG INSERTION ORDER (config.get_enabled_entities()), NOT
    DUCKDB_PIPELINE_REGISTRY order.  Two safeguards enforce last-position:
      1. duckdb_runner.run_pipeline_duckdb() force-APPENDS dq_rejected_maps to the
         end of the entity list (mirrors how match_metadata is force-prepended).
      2. The dq_rejected_maps block is placed last in config.yaml / config_local.yaml.
    If an expected silver table is still not present for the window, its legs are
    skipped with a WARNING (recorded in stats["skipped_sources"]) — not a silent
    omission — so under-detection is visible in the logs.
    """

    # Ordered list of silver table names read by the detection query.
    # Matches SOURCE_TABLE_NAMES from rejected_maps_dq.py.  Each name maps directly
    # to a silver Delta directory ({silver_base_path}/{table_name}/), including the
    # three bomb sub-tables (bomb_pickup_drop_events, bomb_plant_events, bomb_defuses).
    _SOURCE_TABLE_NAMES = _DQ_SOURCE_TABLE_NAMES

    # Its rows come from silver; the bronze tables it reads are the window's round rows and the map keys of the
    # two state tables (the kill rows of the map signatures are read apart: ``_read_signature_kills``).
    BRONZE_SOURCE_ENTITIES = ("round_events", "team_states", "player_states")

    def __init__(
        self,
        con: duckdb.DuckDBPyConnection,
        config: PipelineConfig,
        identity_repository: Optional[Any] = None,
        **kw,
    ):
        super().__init__(con, config, "dq_rejected_maps", **kw)
        # Built from the config when deferral is on and none is given.
        self._identity_repository = identity_repository
        self._deferral = WindowDeferral()
        self._source_views: Dict[str, str] = {}
        self._skipped_sources: List[str] = []
        self._verdict_rows: List[Dict[str, Any]] = []
        self._materialized_sources: List[str] = []
        self._prefetched_sources: Dict[str, Any] = {}
        self._recording_overlap_views: Dict[str, str] = {}
        self._state_table_views: Dict[str, str] = {}
        self._duplicate_recording_views: Dict[str, str] = {}
        self._map_signatures: Optional[MapSignatures] = None
        # Output root of the current run (``run(output_path=...)``): where the other entities of the run
        # wrote, so where the detection reads and the purge deletes. None = the configured silver prefix.
        self._silver_root: Optional[str] = None
        self._manual_rejections = parse_manually_rejected_maps(
            (self.entity_config.data_quality or {}).get("manually_rejected_maps")
        )

    @property
    def output_table_names(self) -> Tuple[str, ...]:
        # The history of held matches is not listed: it is kept across windows, never cleared by date.
        return (self.entity_name, DEFERRED_MATCH_MAPS_TABLE)

    @property
    def _defers_matches(self) -> bool:
        return self.config.identity_resolution.defer_unresolved_matches is True

    def _require_identity_results(self) -> None:
        """Fail before any write when deferral is on and the run has nothing to judge the matches with."""
        if not (
            self._relation_exists(PLAYER_IDENTITY_MAP_TABLE) and self._relation_exists(IDENTITY_OBSERVATIONS_TABLE)
        ):
            raise RuntimeError(
                "dq_rejected_maps: identity_resolution.defer_unresolved_matches is on but the run has no "
                "identity map; refusing to publish matches that were not judged"
            )
        if self._identity_repository is None:
            repository, stats = build_identity_repository(self.config)
            if repository is None:
                raise RuntimeError(
                    "dq_rejected_maps: deferral needs the identity repository: "
                    f"{stats.get('reason', 'unavailable')}"
                )
            self._identity_repository = repository

    def _resolve_silver_source_path(self, table_name: str) -> str:
        """Resolve the silver Delta path for a source table.

        A run with an output path reads (and purges) under that path, the prefix the
        run's other entities wrote to; a scratch run never touches the configured
        silver prefix. Raises ValueError if neither is available (the dq artifact
        cannot be built without its silver inputs).
        """
        if self._silver_root:
            return self._normalize_path(f"{self._silver_root.rstrip('/')}/{table_name}/")
        silver_path = self.config.get_silver_table_path(table_name)
        if not silver_path:
            raise ValueError(
                "dq_rejected_maps requires delta.silver_base_path to be configured; "
                f"cannot resolve silver source path for {table_name!r}"
            )
        return self._normalize_path(silver_path)

    def _register_source_entity(self, table_name: str) -> str:
        """Register one SILVER source table as a DuckDB temp view and return the view name.

        Uses the same read-back idiom as the rest of the pipeline
        (_get_source_columns + _build_source_select_sql), but pointed at the silver
        output (the rows the run holds for it, else delta_scan of the Delta table)
        rather than bronze parquet — so derived silver columns
        (is_suicide, is_team_kill, is_world_damage, ...) are present for the
        canonical eligibility predicates.
        """
        silver_path = self._resolve_silver_source_path(table_name)
        source_columns = self._get_source_columns(silver_path)
        source_sql = self._build_source_select_sql(silver_path, source_columns)
        view_name = f"_dq_rejmaps_src_{table_name}"
        self.con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS {source_sql}")
        return view_name

    def _source_window_select_sql(self, table_name: str) -> str:
        """SELECT of the detection columns of one silver source, over the run's date window."""
        silver_path = self._resolve_silver_source_path(table_name)
        select_list = ", ".join(
            normalized_map_partition_projection_sql() if column == "map_partition" else column
            for column in detection_columns(table_name)
        )
        return (
            f"SELECT {select_list} FROM {self._scan_source_sql(silver_path)} "
            f"WHERE {self._build_date_window_where_sql()}"
        )

    def _prefetch_source_windows(self, table_names: List[str]) -> None:
        """Read the window of every silver source in parallel, one DuckDB cursor per read.

        A source the run holds is read from its held rows. Binding any other silver table is a
        Delta snapshot load over S3 (about 1-3 s), and the sources are independent, so the loads
        overlap instead of queueing. The rows (window columns only) are kept as Arrow tables until
        ``_materialize_source_window`` turns each into its local temp table; a source that cannot
        be read keeps its error, raised there so the caller falls back to the view as for a
        sequential read.
        """
        self._prefetched_sources = {}

        def read(table_name: str):
            try:
                cursor = self.con.cursor()
                sql = self._source_window_select_sql(table_name)
                return table_name, self._materialize_arrow_result(cursor.execute(sql).arrow()), None
            except Exception as exc:  # noqa: BLE001 - re-raised per source in _materialize_source_window
                return table_name, None, exc

        with ThreadPoolExecutor(max_workers=min(_DQ_SOURCE_READ_WORKERS, len(table_names))) as pool:
            for table_name, table, error in pool.map(read, table_names):
                self._prefetched_sources[table_name] = (table, error)

    def _materialize_source_window(self, table_name: str) -> str:
        """Read the run's date window of one SILVER source table once into a local temp table.

        The temp table holds only the columns the detection reads (``detection_columns``),
        with the map partition normalised exactly as the ``_register_source_entity`` view
        does, and takes the place of that view's name. The silver table is bound once, so
        the detection (which uses each source several times) loads no further Delta snapshot.
        Raises when the table lacks a needed column or ``match_date``; the caller then
        falls back to the view.
        """
        relation = f"_dq_rejmaps_src_{table_name}"
        prefetched = self._prefetched_sources.pop(table_name, None)
        self.con.execute(f"DROP VIEW IF EXISTS {relation}")
        if prefetched is None:
            self.con.execute(f"CREATE OR REPLACE TEMP TABLE {relation} AS {self._source_window_select_sql(table_name)}")
        else:
            window_rows, error = prefetched
            if error is not None:
                raise error
            holder = f"_dq_rejmaps_rows_{table_name}"
            self.con.register(holder, window_rows)
            try:
                self.con.execute(f"CREATE OR REPLACE TEMP TABLE {relation} AS SELECT * FROM {holder}")
            finally:
                self.con.unregister(holder)
        self._materialized_sources.append(relation)
        return relation

    def _materialize_recording_overlap_sources(self) -> None:
        """Read the two inputs of the overlapping-recordings check into local temp tables.

        The decided round rows come from BRONZE ``round_events`` (silver keeps one row per round, which
        hides the overlap), the tick base flag from the SILVER ``match_metadata`` of the same run. When
        either cannot be read the check is skipped with a warning and ``stats["recording_overlap"]`` says
        why; the map-level verdicts of the other reasons are unaffected.
        """
        self._recording_overlap_views = {}
        window = f"WHERE {self._build_date_window_where_sql()}" if self._has_date_window() else ""
        bronze_path = self._normalize_path(self.config.get_bronze_table_path("round_events"))
        metadata_path = self._resolve_silver_source_path("match_metadata")
        bronze_relation = "_dq_rejmaps_recording_rounds"
        metadata_relation = "_dq_rejmaps_recording_metadata"
        try:
            if not self._bronze_scan_available(bronze_path):
                raise RuntimeError("bronze round_events cannot be scanned on this connection")
            bronze_select = ", ".join(
                normalized_map_partition_projection_sql() if column == "map_partition" else column
                for column in RECORDING_OVERLAP_BRONZE_COLUMNS
            )
            decided = f"{'AND' if window else 'WHERE'} start_tick > 0 AND end_tick > 0 AND round_num IS NOT NULL"
            self.con.execute(
                f"CREATE OR REPLACE TEMP TABLE {bronze_relation} AS "
                f"SELECT DISTINCT {bronze_select} FROM {self._scan_source_sql(bronze_path)} {window} {decided}"
            )
            self._materialized_sources.append(bronze_relation)
            metadata_select = ", ".join(
                normalized_map_partition_projection_sql() if column == "map_partition" else column
                for column in RECORDING_OVERLAP_METADATA_COLUMNS
            )
            self.con.execute(
                f"CREATE OR REPLACE TEMP TABLE {metadata_relation} AS "
                f"SELECT {metadata_select} FROM {self._scan_source_sql(metadata_path)} {window}"
            )
            self._materialized_sources.append(metadata_relation)
        except Exception as exc:
            logger.warning(
                "dq_rejected_maps: the overlapping-recordings check is skipped (%s); maps that hold two "
                "recordings under one key are not rejected in this run.",
                exc,
            )
            self.stats["recording_overlap"] = {"checked": False, "reason": str(exc)}
            return
        self._recording_overlap_views = {
            "bronze_round_events_view": bronze_relation,
            "match_metadata_view": metadata_relation,
        }
        self.stats["recording_overlap"] = {
            "checked": True,
            "bronze_decided_rounds": self._count_rows(f"SELECT * FROM {bronze_relation}"),
        }

    def _materialize_state_table_sources(self) -> None:
        """Read the map keys of bronze ``team_states`` and ``player_states`` into local temp tables.

        The check of the maps without state tables (``no_state_tables``) judges the maps of silver
        ``round_events`` against what BRONZE holds, so it does not depend on which silver entities this run
        wrote. When either table cannot be read the check is skipped with a warning and
        ``stats["state_tables"]`` says why. When both hold no row in the window the check is skipped too: a
        window without any state row cannot tell a map that lost its state slices from a window bronze has
        not been loaded for, and rejecting every map would purge the whole window.
        """
        self._state_table_views = {}
        window = f"WHERE {self._build_date_window_where_sql()}" if self._has_date_window() else ""
        relations = {
            "team_states": "_dq_rejmaps_state_keys_team",
            "player_states": "_dq_rejmaps_state_keys_player",
        }
        counts: Dict[str, int] = {}
        try:
            select_list = ", ".join(
                normalized_map_partition_projection_sql() if column == "map_partition" else column
                for column in STATE_TABLE_KEY_COLUMNS
            )
            for table_name, relation in relations.items():
                bronze_path = self._normalize_path(self.config.get_bronze_table_path(table_name))
                if not self._bronze_scan_available(bronze_path):
                    raise RuntimeError(f"bronze {table_name} cannot be scanned on this connection")
                self.con.execute(
                    f"CREATE OR REPLACE TEMP TABLE {relation} AS "
                    f"SELECT DISTINCT {select_list} FROM {self._scan_source_sql(bronze_path)} {window}"
                )
                self._materialized_sources.append(relation)
                counts[table_name] = self._count_rows(f"SELECT * FROM {relation}")
            if not any(counts.values()):
                raise RuntimeError("bronze team_states and player_states hold no row in the window")
        except Exception as exc:
            logger.warning(
                "dq_rejected_maps: the no-state-tables check is skipped (%s); maps without state tables "
                "are not rejected in this run.",
                exc,
            )
            self.stats["state_tables"] = {"checked": False, "reason": str(exc)}
            return
        self._state_table_views = {
            "bronze_team_states_view": relations["team_states"],
            "bronze_player_states_view": relations["player_states"],
        }
        self.stats["state_tables"] = {"checked": True, "bronze_map_keys": counts}

    def _materialize_duplicate_recording_sources(self) -> None:
        """Choose the duplicate recordings from the map signatures of all dates (``duplicate_recordings``).

        The two keys of one game can lie in different date windows, so the window's maps are compared with the
        signatures of every date (``map_kill_signatures``): the ones computed from the window's bronze kill rows,
        the stored ones of the other dates and, for the dates whose bronze files changed since their rows were
        stored, ones computed again (``refresh_map_signatures``). Only the verdicts are scoped to the window.
        The same signatures feed the check of the map names against the kill layout: a map whose name it rejects
        and that is not a rejected duplicate gets the ``mislabelled_map_name`` verdict, which keeps its rows.
        When bronze cannot be read both are skipped with a warning and
        ``stats["duplicate_recordings"]`` says why.
        """
        self._duplicate_recording_views = {}
        self._map_signatures = None
        signatures_relation = "_dq_rejmaps_map_signatures"
        rejected_relation = "_dq_rejmaps_duplicate_keys"
        mislabelled_relation = "_dq_rejmaps_mislabelled_keys"
        started = time.perf_counter()
        try:
            bronze_table = self._open_bronze_kill_table()
            bronze_files = partition_files(bronze_table)
            stored = self._read_stored_map_signatures()
        except Exception as exc:
            self._skip_duplicate_recording_checks(exc)
            return
        # Outside the guard: a run that cannot apply the definition of "the same game" must fail.
        kill_sequences_sql = load_kill_sequences_sql()
        try:
            signatures = refresh_map_signatures(
                self.con,
                signatures_relation,
                kill_sequences_sql=kill_sequences_sql,
                bronze_files=bronze_files,
                read_kills=lambda dates: self._read_signature_kills(bronze_table, dates),
                stored=stored,
                window=self._signature_window(),
            )
        except Exception as exc:
            self._skip_duplicate_recording_checks(exc)
            return
        self._materialized_sources.append(signatures_relation)
        report = find_duplicate_recordings(
            self.con,
            signatures_relation,
            rejected_relation,
            mislabelled_relation,
            self._match_date_start,
            self._match_date_end,
        )
        self._map_signatures = signatures
        self._materialized_sources.extend([rejected_relation, mislabelled_relation])
        self._duplicate_recording_views = {
            "duplicate_keys_view": rejected_relation,
            "mislabelled_keys_view": mislabelled_relation,
        }
        seconds = round(time.perf_counter() - started, 1)
        logger.info(
            "dq_rejected_maps: checked %d map signatures (%d bronze dates read) for duplicate recordings and "
            "map names in %ss",
            signatures.maps,
            signatures.recomputed_dates,
            seconds,
        )
        self.stats["duplicate_recordings"] = {
            "checked": True,
            "signature_maps": signatures.maps,
            "signature_dates_read": signatures.recomputed_dates,
            "signatures_rebuilt": signatures.rebuilt,
            "seconds": seconds,
            **report,
        }

    def _signature_window(self) -> Tuple[Optional[date], Optional[date]]:
        return (
            date.fromisoformat(self._match_date_start) if self._match_date_start else None,
            date.fromisoformat(self._match_date_end) if self._match_date_end else None,
        )

    def _skip_duplicate_recording_checks(self, exc: Exception) -> None:
        logger.warning(
            "dq_rejected_maps: the duplicate-recording and map-name checks are skipped (%s); maps that "
            "hold another map's demo are not rejected in this run.",
            exc,
        )
        self.stats["duplicate_recordings"] = {"checked": False, "reason": str(exc)}

    def _read_stored_map_signatures(self) -> Optional[pa.Table]:
        """The signature table (``SIGNATURE_TABLE_NAME`` under the run's silver root); None when there is none."""
        from .delta_snapshots import open_table

        table = open_table(
            self._resolve_silver_source_path(SIGNATURE_TABLE_NAME), self._get_storage_options()
        )
        return table.to_pyarrow_table() if table is not None else None

    def _open_bronze_kill_table(self) -> Any:
        """Bronze ``kill_events``: in a window run that copies its rows, as opened before the copy was read.

        The files it lists are stored with the signatures, so they must not be newer than the rows the
        signatures are computed from.
        """
        from deltalake import DeltaTable

        snapshot = self._window_source_snapshot(self._bronze_kill_path())
        if snapshot is not None:
            return snapshot
        bronze_path = self._require_lake_settings_for(self._bronze_kill_path())
        return DeltaTable(bronze_path, storage_options=self._get_storage_options())

    def _bronze_kill_path(self) -> str:
        return self._normalize_path(self.config.get_bronze_table_path("kill_events"))

    def _read_signature_kills(self, bronze_table: Any, dates: Optional[Set[date]]) -> pa.Table:
        """The bronze kill rows of ``dates`` (all rows when None) for the map signatures.

        A window run has read the kill rows of its window already (``window_sources``): the dates of the window
        come from that copy, when ``bronze_table`` was opened before it was read. The lake is read for the other
        dates, and for all of bronze when the signature table is built.
        """
        path = self._bronze_kill_path()
        copied = dates is not None and bronze_table is self._window_source_snapshot(path)
        # Raw rows: a signature describes the demo as bronze holds it, without team names filled by the run.
        source = self._window_source_table(path, raw=True) if copied else None
        if source is None:
            return self._read_bronze_kills(bronze_table, dates)
        held = source.read_arrow(columns=BRONZE_KILL_COLUMNS)
        window = self._signature_window()
        other_dates = {day for day in dates if not in_window(day, window)}
        if not other_dates:
            return held
        return pa.concat_tables([held, self._read_bronze_kills(bronze_table, other_dates).cast(held.schema)])

    @staticmethod
    def _read_bronze_kills(bronze_table: Any, dates: Optional[Set[date]]) -> pa.Table:
        """``BRONZE_KILL_COLUMNS`` of the bronze ``kill_events`` rows of ``dates`` (all rows when None).

        Through the delta-rs dataset, not ``delta_scan``: over the object store DuckDB needed about 9 minutes
        for the whole table, the delta-rs dataset with many files in flight about 40 seconds. Only the files
        of the given ``match_date`` partitions are read.
        """
        import pyarrow.dataset as ds

        dataset = bronze_table.to_pyarrow_dataset()
        io_threads = pa.io_thread_count()
        pa.set_io_thread_count(max(io_threads, _BRONZE_KILL_READ_IO_THREADS))
        try:
            return dataset.to_table(
                columns=list(BRONZE_KILL_COLUMNS),
                filter=None if dates is None else ds.field("match_date").isin(sorted(dates)),
                fragment_readahead=_BRONZE_KILL_READ_FILES,
            )
        finally:
            pa.set_io_thread_count(io_threads)

    def _output_map_signatures(self, output_path: Optional[str]) -> None:
        """Replace the rows of the signature table that the run computed again.

        Those are the window's dates and the outdated dates outside it; the whole table after a build from bronze.
        """
        signatures = self._map_signatures
        if signatures is None:
            return
        self._output_table(
            self._resolve_output_path(entity_name=SIGNATURE_TABLE_NAME, output_path=output_path),
            partition_by=["match_date"],
            replace=Replace.TABLE,
            keep_empty=True,
            replace_schema=signatures.replace_all,
            extra_dates=signatures.outdated_dates,
        ).append(signatures.to_store)
        self.stats["steps_completed"].append("write_map_signatures")

    def rebuild_map_signatures(self, output_path: Optional[str] = None) -> int:
        """Build the whole signature table from all of bronze ``kill_events``, replacing the stored one.

        Returns the number of maps stored. ``output_path`` is the silver root (the configured prefix when None).
        """
        relation = "_dq_rejmaps_map_signatures_rebuild"
        bronze_table = self._open_bronze_kill_table()
        try:
            signatures = refresh_map_signatures(
                self.con,
                relation,
                kill_sequences_sql=load_kill_sequences_sql(),
                bronze_files=partition_files(bronze_table),
                read_kills=lambda dates: self._read_bronze_kills(bronze_table, dates),
                stored=None,
                window=(None, None),
            )
            self._map_signatures = signatures
            with self._collecting_outputs():
                self._output_map_signatures(output_path)
        finally:
            self.con.execute(f"DROP TABLE IF EXISTS {relation}")
        return signatures.maps

    def _materialize_deferral_sources(self) -> Dict[str, str]:
        """Read what deferral needs from the silver tables of the run, before the purge removes rows.

        Three temp tables over the whole window: the maps silver holds, the non-player flag of every
        ``player_event_states`` id and the killers and victims of ``kill_events``. A table that does not exist
        contributes no row; one that exists and cannot be read fails the run.
        """
        from deltalake import DeltaTable

        window = f" WHERE {self._build_date_window_where_sql()}" if self._has_date_window() else ""
        partition = normalized_map_partition_projection_sql()

        def silver_rows(table_name: str, select_sql: str, empty_columns: str, optional: Tuple[str, ...] = ()) -> str:
            path = self._resolve_silver_source_path(table_name)
            if self._run_output_relation(path) is None and not DeltaTable.is_deltatable(
                path, storage_options=self._get_storage_options()
            ):
                return f"SELECT {empty_columns} WHERE false"
            source = f"{self._scan_source_sql(path)}{window}"
            available = set(self._get_source_columns(path)) if optional else set()
            missing = [f"CAST(NULL AS BOOLEAN) AS {column}" for column in optional if column not in available]
            if missing:
                source = f"(SELECT *, {', '.join(missing)} FROM {source})"
            return select_sql.format(source=source)

        def materialize(name: str, sql: str) -> str:
            relation = f"_dq_rejmaps_deferral_{name}"
            self.con.execute(f"CREATE OR REPLACE TEMP TABLE {relation} AS {sql}")
            self._materialized_sources.append(relation)
            return relation

        no_key = "CAST(NULL AS BIGINT) AS match_id, CAST(NULL AS BIGINT) AS map_partition"
        no_id = f"{no_key}, CAST(NULL AS DATE) AS match_date, CAST(NULL AS BIGINT) AS steam_id_64"
        states = materialize(
            "states",
            silver_rows(
                "player_event_states",
                event_state_flags_sql("{source}", partition),
                f"{no_id}, CAST(NULL AS BOOLEAN) AS is_non_player",
                optional=("is_non_player",),
            ),
        )
        kills = materialize(
            "kills",
            silver_rows("kill_events", kill_participants_sql("{source}", partition), no_id),
        )
        map_selects = [
            silver_rows(
                "match_metadata",
                f"SELECT match_id, {partition}, match_date FROM {{source}}",
                f"{no_key}, CAST(NULL AS DATE) AS match_date",
            ),
            f"SELECT match_id, map_partition, match_date FROM {states}",
        ]
        map_selects.extend(
            f"SELECT match_id, map_partition, match_date FROM {view}" for view in self._source_views.values()
        )
        maps = materialize("maps", " UNION ".join(map_selects))
        return {"maps_relation": maps, "states_relation": states, "kills_relation": kills}

    def _judge_deferrals(self, verdict_rows: List[Dict[str, Any]]) -> WindowDeferral:
        """The matches the run defers, judged on the tables as they are before the purge."""
        excluded = {
            (int(row["match_id"]), int(row["map_partition"]))
            for row in verdict_rows
            if row["rejection_reason"] in PURGED_REASONS
        }
        return defer_matches(
            self.con,
            self._identity_repository,
            excluded_maps=excluded,
            team_key=import_shared_identity_api(self.config).normalize_clan_evidence_key,
            written_at=datetime.now(timezone.utc),
            **self._materialize_deferral_sources(),
        )

    def _refresh_deferred_match_maps(self, output_path: Optional[str]) -> None:
        """Replace the window of ``deferred_match_maps``, also with no row, so a released match leaves it.

        With deferral off the table is only emptied for the window, and never created.
        """
        from .delta_snapshots import table_exists

        target_path = self._resolve_output_path(entity_name=DEFERRED_MATCH_MAPS_TABLE, output_path=output_path)
        storage_options = self._get_storage_options()
        if not self._defers_matches and not table_exists(target_path, storage_options=storage_options):
            return
        # Without file statistics: ``non_player_steam_ids`` is often empty in every row and must read as [].
        self._output_table(
            target_path, partition_by=["match_date"], replace=Replace.TABLE, keep_empty=True, file_statistics=False
        ).append(pa.Table.from_pylist(list(self._deferral.map_rows), schema=DEFERRED_MATCH_MAPS_SCHEMA))

    def _record_held_matches(self, output_path: Optional[str]) -> None:
        record_history(
            self._resolve_output_path(entity_name=DEFERRED_MATCH_HISTORY_TABLE, output_path=output_path),
            held_matches(self._verdict_rows, self._deferral.deferred),
            date.fromisoformat(self._match_date_start) if self._match_date_start else None,
            date.fromisoformat(self._match_date_end) if self._match_date_end else None,
            datetime.now(timezone.utc),
            self._get_storage_options(),
        )

    def _release_materialized_sources(self) -> None:
        for relation in self._materialized_sources:
            self.con.execute(f"DROP TABLE IF EXISTS {relation}")
        self._materialized_sources = []

    def read_bronze(self) -> str:
        """Register all SILVER source tables; return the first relation name.

        Method name kept as read_bronze() to satisfy the base-class run() protocol,
        but the reads target the SILVER outputs (see class docstring): a source the run
        holds is read from its held rows, only others from the lake. With a date
        window each source's window is read once into a local temp table
        (``_materialize_source_window``); without a window, or when that read fails,
        the source is a temp view over the same rows or ``delta_scan``.
        """
        counts: Dict[str, int] = {}
        if self._has_date_window():
            self._prefetch_source_windows(list(self._SOURCE_TABLE_NAMES))
        for table_name in self._SOURCE_TABLE_NAMES:
            try:
                view_name = None
                if self._has_date_window():
                    try:
                        view_name = self._materialize_source_window(table_name)
                    except Exception:
                        view_name = None
                if view_name is None:
                    view_name = self._register_source_entity(table_name)
                self._source_views[table_name] = view_name
                counts[table_name] = self._count_rows(f"SELECT * FROM {view_name}")
            except Exception as exc:
                # Non-fatal: if a silver source table doesn't exist yet for this
                # window, its legs are omitted from the detection UNION ALL.  This
                # is logged as a WARNING (not silent) so under-detection from a
                # missing expected source is visible.
                self._skipped_sources.append(table_name)
                logger.warning(
                    "dq_rejected_maps: skipping SILVER source %s (not available for "
                    "this window): %s — its blank-clan-identity legs are omitted, "
                    "which may UNDER-detect rejected maps. Ensure the silver event "
                    "tables are run, or already written, before dq_rejected_maps runs.",
                    table_name,
                    exc,
                )

        self._materialize_recording_overlap_sources()
        self._materialize_state_table_sources()
        self._materialize_duplicate_recording_sources()
        self._prefetched_sources = {}
        self.stats["source_table_counts"] = counts
        self.stats["skipped_sources"] = list(self._skipped_sources)
        self.stats["silver_source_record_count"] = sum(counts.values())
        # Back-compat alias for existing stats consumers.
        self.stats["bronze_record_count"] = sum(counts.values())
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")

        # Return any registered view (unused by _build_transform_sql but required
        # by the base class protocol for run() overrides that call read_bronze directly)
        return next(iter(self._source_views.values()), "__dq_no_sources__")

    def _build_run_predicate(self) -> Optional[str]:
        """Build the date-window WHERE predicate for the detection SQL."""
        clauses: List[str] = []
        if self._match_date_start is not None:
            clauses.append(f"match_date >= '{self._match_date_start}'")
        if self._match_date_end is not None:
            clauses.append(f"match_date <= '{self._match_date_end}'")
        return " AND ".join(clauses) or None

    def _build_transform_sql(self, source_table: str) -> str:
        """Build the UNION ALL detection SELECT using registered source views."""
        run_predicate = self._build_run_predicate()
        return build_dq_rejected_maps_select_sql(
            source_views=self._source_views,
            run_predicate=run_predicate,
            source_columns=CLAN_IDENTITY_SOURCE_COLUMNS,
            manual_rejections=self._manual_rejections,
            **self._recording_overlap_views,
            **self._state_table_views,
            **self._duplicate_recording_views,
        )

    def _refresh_window(
        self,
        sql: str,
        write_output: bool,
        output_path: Optional[str],
    ) -> pa.Table:
        """Overwrite the rejected-maps rows of the run's date window, even when empty.

        The table holds a complete verdict for every date of the window: rows of
        window dates that are no longer rejected are removed, rows outside the
        window are untouched. A run without a date window replaces the whole table.
        The generic window writer cannot do this: it derives the dates to replace
        from the result rows and skips the write when the result is empty.
        """
        result = self._materialize_arrow_result(self.con.execute(sql).arrow())
        self.stats["steps_completed"].append("transform")
        if not write_output:
            self.stats["silver_record_count"] = result.num_rows
            return result.slice(0, 0)

        self._output_map_signatures(output_path)
        self._deferral = WindowDeferral()
        if self._defers_matches:
            self._deferral = self._judge_deferrals(result.to_pylist())
            if self._deferral.rejected_maps:
                held_rows = [
                    {
                        "match_id": match_id,
                        "map_partition": partition,
                        "match_date": day,
                        "rejection_reason": UNRESOLVED_PLAYER_REASON,
                    }
                    for match_id, partition, day in self._deferral.rejected_maps
                ]
                result = pa.concat_tables([result, pa.Table.from_pylist(held_rows, schema=result.schema)])
            counts = {
                "deferred_matches": len(self._deferral.deferred),
                "blocking_steam_ids": len(self._deferral.blocking_steam_ids),
                "surplus_ids_let_through": len(self._deferral.surplus_steam_ids),
            }
            self.stats["deferral"] = counts
            logger.info(
                "Deferral: %d match(es) deferred, %d blocking Steam ID(s), %d surplus ID(s) let through",
                counts["deferred_matches"],
                counts["blocking_steam_ids"],
                counts["surplus_ids_let_through"],
            )

        self.stats["silver_record_count"] = result.num_rows
        self._verdict_rows = result.to_pylist()
        # Committed in the same phase as the run's silver tables: the run records what blocks.
        self._refresh_deferred_match_maps(output_path)
        target_path = self._resolve_output_path(output_path=output_path)
        predicate = self._build_run_predicate()
        logger.info(
            "Refreshing %s for %s (%d rejected maps)",
            target_path,
            predicate or "the full snapshot",
            result.num_rows,
        )
        self._output_table(target_path, replace=Replace.TABLE, keep_empty=True).append(result)
        self.stats["steps_completed"].append("write_silver")
        return result.slice(0, 0)

    def _leave_rejected_maps_out(self) -> Dict[str, OutputTable]:
        """Keep the rows of purged maps out of the commits of the silver tables the run holds.

        Returns those tables by name; a run without a date window has none (``RunOutputs.filter_rows``).
        """
        keys = purged_map_keys(self._verdict_rows)
        if not keys:
            return {}
        held: Dict[str, OutputTable] = {}
        for name in PURGED_SILVER_TABLES:
            table = self._run_outputs.filter_rows(
                self._resolve_silver_source_path(name), partial(rows_kept, keys), owner=self.entity_name
            )
            if table is not None:
                held[name] = table
        return held

    def _purge_rejected_maps(self, held: Dict[str, OutputTable]) -> None:
        """After the commits: delete the rows of purged maps from the silver tables not in ``held``, and report.

        ``held`` were committed, and copied by a run that keeps its window, without those rows
        (``_leave_rejected_maps_out``).
        """
        keys = purged_map_keys(self._verdict_rows)
        table_paths = {
            name: self._resolve_silver_source_path(name) for name in PURGED_SILVER_TABLES if name not in held
        }
        deleted = purge_rejected_maps(self.con, table_paths, keys, self._get_storage_options())
        # A local copy of the window the run keeps is read in place of these tables.
        copies = self._run_outputs.window_copy_paths(table_paths)
        if copies:
            purge_rejected_maps(self.con, copies, keys, None)
        deleted.update({name: table.filtered_rows for name, table in held.items()})
        self.stats["purged_maps"] = len(keys)
        self.stats["purged_rows_by_table"] = deleted
        self.stats["steps_completed"].append("purge_rejected_maps")

    def _execute(self, write_output: bool, output_path: Optional[str]) -> pa.Table:
        import time as _time

        t0 = _time.time()
        logger.info("=" * 60)
        logger.info("DuckDB pipeline: dq_rejected_maps")
        logger.info("=" * 60)

        self._silver_root = output_path or None
        try:
            if write_output and self._defers_matches:
                self._require_identity_results()
            self.read_bronze()
            if not self._source_views:
                # With no readable silver source the detection is empty by
                # construction; refreshing from it would erase real rejections.
                raise RuntimeError(
                    "dq_rejected_maps: no silver source table is readable for this "
                    "run; refusing to refresh the rejected-maps table from nothing "
                    f"(skipped: {', '.join(self._skipped_sources)})"
                )
            sql = self._build_transform_sql("")
            try:
                result = self._refresh_window(
                    sql=sql,
                    write_output=write_output,
                    output_path=output_path,
                )
            finally:
                self._release_materialized_sources()
            if write_output:
                # The last thing handed over: a failure before it leaves the other tables complete.
                held = self._leave_rejected_maps_out()

                # Both need the committed tables, so they wait for the run's commits.
                def finish_refresh() -> None:
                    self._purge_rejected_maps(held)
                    # Last: the history says what a finished run held.
                    self._record_held_matches(output_path)

                self._run_outputs.after_commit(self.entity_name, finish_refresh)
            self.stats["duration_seconds"] = _time.time() - t0
            return result
        except Exception as exc:
            logger.error("DuckDB dq_rejected_maps pipeline failed: %s", exc)
            self.stats["errors"].append(str(exc))
            raise


# ---------------------------------------------------------------------------
# Registry mapping entity name → DuckDB pipeline class
# ---------------------------------------------------------------------------

DUCKDB_PIPELINE_REGISTRY = {
    "match_metadata": MatchMetadataDuckDBPipeline,
    "kill_events": KillEventsDuckDBPipeline,
    "damage_events": DamageEventsDuckDBPipeline,
    "flash_events": FlashEventsDuckDBPipeline,
    "grenade_events": GrenadeEventsDuckDBPipeline,
    "weapon_fire_events": WeaponFireEventsDuckDBPipeline,
    "economy_events": EconomyEventsDuckDBPipeline,
    "player_states": PlayerStatesDuckDBPipeline,
    "player_event_states": PlayerEventStatesDuckDBPipeline,
    "event_state_availability": EventStateAvailabilityDuckDBPipeline,
    "team_states": TeamStatesDuckDBPipeline,
    "team_event_states": TeamEventStatesDuckDBPipeline,
    "event_index": EventIndexDuckDBPipeline,
    "bomb_events": BombEventsDuckDBPipeline,
    "round_events": RoundEventsDuckDBPipeline,
    "freeze_events": FreezeEventsDuckDBPipeline,
    # DQ artifact — reads SILVER event tables (derived eligibility columns live in
    # silver, not bronze), writes silver/dq_rejected_maps. Registry order does NOT
    # determine run order; the runner force-appends this entity LAST and the config
    # block is placed last (see duckdb_runner.run_pipeline_duckdb).
    "dq_rejected_maps": DuckDBRejectedMapsPipeline,
}
