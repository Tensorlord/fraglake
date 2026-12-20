"""
Base DuckDB pipeline class — parallel to BaseEntityPipeline for Spark.

Uses DuckDB for transformations and delta-rs (deltalake Python library)
for reading/writing Delta tables.  Requires no running Spark or JVM.

Dependencies (additive — do not touch existing requirements):
    duckdb >= 0.10
    deltalake >= 0.17
    pyarrow >= 14
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import fields as dataclass_fields
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

import duckdb
import pyarrow as pa
from cs_platform_common.lake_access import LAKE_SECRET_NAME, LakeSettings
from cs_platform_common.lake_access import storage_options as lake_storage_options
from cs_platform_common.lake_access import writer_post_commit_properties

from . import boundary_row_guard, clan_majority, round_instances, team_side_evidence, team_stamping
from .config_loader import PipelineConfig
from .duckdb_type_helpers import (
    build_case_when_sql,
    spark_filter_to_sql,
    spark_expr_to_sql,
)
from .duckdb_partition_normalization import (
    normalize_map_partition_projection_exprs,
    normalized_map_partition_projection_sql,
)
from .retry_utils import retry_with_backoff
from .round_numbering import (
    ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE,
    ROUND_NUMBERING_CLAN_COLUMNS,
    ROUND_NUMBERING_CORRECTION_TABLE,
    ROUND_NUMBERING_INSTANCES_TABLE,
    ROUND_NUMBERING_MAPS_TABLE,
    ROUND_NUMBERING_REQUIRED_COLUMNS,
    ROUND_NUMBERING_ROUNDS_TABLE,
    build_source_rows_sql,
    create_round_instances_table,
    create_round_numbering_tables,
    numbering_by_map,
)
from .run_options import RunOptions
from .steam_id_map_repair import register_map_steam_id_repair_lookup
from .identity_resolution import (
    PLAYER_IDENTITY_MAP_TABLE,
    PLAYER_IDENTITY_ROLE_MAPPINGS,
    TEAM_IDENTITY_MAP_TABLE,
    identity_team_alias_normalize_sql,
)
from ..enum_mappings import (
    TEAM_MAP,
    HIT_GROUP_MAP,
    BOMB_SITE_MAP,
    WEAPON_TYPE_MAP,
    EQUIPMENT_CLASS_MAP,
    ROUND_END_REASON_MAP,
    GRENADE_TYPE_MAP,
)

logger = logging.getLogger(__name__)

CENTRALIZED_MATCH_METADATA_SOURCE_COLUMNS = [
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

STEAM_ID_REPAIR_KEY_COLUMNS = ["match_id", "map_partition", "match_date"]

# Round numbering: every silver table that carries round_num is
# renumbered from the score progression of bronze round_events. These entities
# have no round grain (match grain or a derived coverage table).
ROUND_NUMBERING_EXCLUDED_ENTITIES = frozenset({
    "match_metadata",
    "event_state_availability",
    "dq_rejected_maps",
})
AUTHORITATIVE_PLAYER_STATE_COLUMNS = [
    "match_id",
    "map_partition",
    "match_date",
    "player_name",
    "clan_name",
    "steam_id_64",
]
STEAM_ID_AUTHORITY_SOURCE_SPECS = {
    "player_states": {
        "entity_name": "player_states",
        "column_map": {
            "match_id": "match_id",
            "map_partition": "map_partition",
            "match_date": "match_date",
            "player_name": "player_name",
            "clan_name": "clan_name",
            "steam_id_64": "steam_id_64",
        },
    },
    "economy_events": {
        "entity_name": "economy_events",
        "column_map": {
            "match_id": "match_id",
            "map_partition": "map_partition",
            "match_date": "match_date",
            "player_name": "player_name",
            "clan_name": "player_clan_name",
            "steam_id_64": "player_steam_id",
        },
    },
}
STEAM_ID_AUTHORITY_LAYERS = {"bronze", "silver"}
STEAM_ID_REPAIR_SPECS = {
    "kill_events": [
        {
            "field": "killer_steam_id",
            "name_col": "killer_name",
            "clan_col": "killer_clan_name",
        },
        {
            "field": "assister_steam_id",
            "name_col": "assister_name",
            "resolve_steam_from_player_states": True,
        },
    ],
    "damage_events": [
        {
            "field": "attacker_steam_id",
            "name_col": "attacker_name",
            "clan_col": "attacker_clan_name",
        },
    ],
    "bomb_events": [
        {
            "field": "player_steam_id",
            "name_col": "player_name",
            "clan_col": "player_clan_name",
        },
    ],
}

CLAN_CLEANING_PLAYER_COLUMNS = {
    "bomb_events": ["player_name"],
    "damage_events": ["attacker_name", "victim_name"],
    "economy_events": ["player_name"],
    "flash_events": ["flasher_name", "flashed_name"],
    "grenade_events": ["thrower_name"],
    "kill_events": ["killer_name", "victim_name"],
    "player_states": ["player_name"],
    "weapon_fire_events": ["shooter_name"],
}

CLAN_CLEANING_CLAN_COLUMNS = {
    "bomb_events": ["player_clan_name"],
    "damage_events": ["attacker_clan_name", "victim_clan_name"],
    "economy_events": ["player_clan_name"],
    "flash_events": ["flasher_clan_name", "flashed_clan_name"],
    "grenade_events": ["thrower_clan_name"],
    "kill_events": ["killer_clan_name", "victim_clan_name"],
    "player_states": ["clan_name"],
    "weapon_fire_events": ["shooter_clan_name"],
}


# ---------------------------------------------------------------------------
# Path / storage helpers
# ---------------------------------------------------------------------------

def _normalize_s3_path(path: str) -> str:
    """Convert s3a:// → s3:// for delta-rs (which does not understand s3a)."""
    return path.replace("s3a://", "s3://")


# ---------------------------------------------------------------------------
# Source-SQL builders
# ---------------------------------------------------------------------------

def _sql_quote(value: str) -> str:
    return value.replace("'", "''")


def _build_day_filter_sql(sql: str, day: str) -> str:
    day_sql = _sql_quote(day)
    # Bare match_date (no CAST) so the predicate pushes into delta_scan and
    # prunes to this one partition. CAST(match_date AS VARCHAR) here disables
    # Delta partition pruning -> delta_scan HEADs every partition's parquet
    # files (a HEAD storm that exhausts the MinIO/httpfs connection).
    return (
        f"SELECT * FROM ({sql}) AS _day_source "
        f"WHERE match_date = '{day_sql}'"
    )


def _build_date_window_where_sql(
    match_date_start: Optional[str],
    match_date_end: Optional[str],
) -> str:
    # Bare match_date (no CAST) so delta_scan partition-prunes to the window.
    # CAST(match_date AS VARCHAR) defeats pruning -> a full-table parquet HEAD
    # storm that exhausts the MinIO/httpfs connection ("Could not connect to
    # server"). match_date is DATE; ISO literals compare/sort correctly.
    clauses: List[str] = []
    if match_date_start is not None:
        clauses.append(
            f"match_date >= '{_sql_quote(match_date_start)}'"
        )
    if match_date_end is not None:
        clauses.append(
            f"match_date <= '{_sql_quote(match_date_end)}'"
        )
    return " AND ".join(clauses)


def _build_source_select_sql(
    bronze_path: str,
    source_columns: List[str],
    projection_exprs: Optional[List[str]],
    has_date_window: bool,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
    entity_name: str,
) -> str:
    projection_exprs = normalize_map_partition_projection_exprs(
        source_columns,
        projection_exprs,
    )
    derived_match_date = "match_date" not in source_columns and "match_datetime" in source_columns

    if projection_exprs:
        select_body = ",\n        ".join(projection_exprs)
    else:
        select_body = "*"

    if derived_match_date:
        if projection_exprs:
            select_body = (
                f"{select_body},\n        CAST(match_datetime AS DATE) AS match_date"
            )
        else:
            select_body = "*,\n        CAST(match_datetime AS DATE) AS match_date"

    path_sql = _sql_quote(bronze_path)
    source_sql = f"""
SELECT
        {select_body}
FROM delta_scan('{path_sql}')
"""

    if has_date_window:
        if "match_date" not in source_columns and not derived_match_date:
            raise ValueError(
                f"match_date missing from bronze_{entity_name}; date-based processing requires match_date"
            )
        date_where = _build_date_window_where_sql(match_date_start, match_date_end)
        source_sql = f"""
SELECT *
FROM (
{source_sql}
) AS _date_window
WHERE {date_where}
"""

    return source_sql.strip()


# ---------------------------------------------------------------------------
# Delta output-path resolution
# ---------------------------------------------------------------------------

def _resolve_output_path(
    config: PipelineConfig,
    default_entity_name: str,
    entity_name: Optional[str] = None,
    output_path: Optional[str] = None,
) -> str:
    ename = entity_name or default_entity_name
    if output_path:
        return _normalize_s3_path(output_path.rstrip("/") + f"/{ename}/")

    configured = config.get_silver_table_path(ename)
    if not configured:
        raise ValueError(
            f"No silver_base_path configured and no output_path given for {ename}"
        )
    return _normalize_s3_path(configured)


# ---------------------------------------------------------------------------
# Base pipeline
# ---------------------------------------------------------------------------

class DuckDBBaseEntityPipeline:
    """
    Base class for DuckDB-based silver layer transformations.

    Constructor takes a DuckDB connection and the shared PipelineConfig.
    Entity subclasses override ``_build_transform_sql`` to inject entity-specific
    CTE logic (MAP transforms, kill classifications, multi-table splits, etc.).

    The standard pipeline flow mirrors Spark's BaseEntityPipeline:
      1. Read bronze Delta table → Arrow → register in DuckDB
      2. Apply config DQ WHERE filters + QUALIFY deduplication
      3. Apply enum mappings (CASE WHEN)
      4. Apply calculated fields from config
      5. Inject entity-specific SQL (override hook)
      6. Add metadata columns
      7. Execute SQL → Arrow table
      8. Write Arrow table to silver Delta (merge or overwrite)
    """

    def __init__(
        self,
        con: duckdb.DuckDBPyConnection,
        config: PipelineConfig,
        entity_name: str,
        lake_settings: Optional[LakeSettings] = None,
        match_date_start: Optional[str] = None,
        match_date_end: Optional[str] = None,
        steam_id_authority_source: str = "player_states",
        steam_id_authority_layer: str = "bronze",
        run_options: Optional[RunOptions] = None,
    ) -> None:
        # The lake settings, the match_date window, and the
        # SteamID-authority cluster are bundled into RunOptions. Existing
        # callers keep passing the individual kwargs above unchanged -- those
        # are normalized into a RunOptions here (thin backward-compat shim).
        # A caller may instead pass a fully-populated `run_options=` object,
        # which then takes precedence over the individual kwargs in full (no
        # partial merge, to avoid silently ambiguous overrides).
        #
        # Reject the ambiguous combination of `run_options=` plus an
        # individual kwarg that differs from that kwarg's own default -- silently
        # dropping the kwarg in that case would mask the caller's real intent.
        # Passing `run_options=` alongside kwargs left at their defaults is
        # harmless (nothing would be dropped) and does not raise. The compared
        # defaults are read off `RunOptions` itself (not re-hardcoded here) so
        # this check can never itself drift from the dataclass.
        if run_options is not None:
            _individual_kwargs = {
                "lake_settings": lake_settings,
                "match_date_start": match_date_start,
                "match_date_end": match_date_end,
                "steam_id_authority_source": steam_id_authority_source,
                "steam_id_authority_layer": steam_id_authority_layer,
            }
            _field_defaults = {f.name: f.default for f in dataclass_fields(RunOptions)}
            _conflicting = sorted(
                name
                for name, value in _individual_kwargs.items()
                if value != _field_defaults[name]
            )
            if _conflicting:
                raise ValueError(
                    "DuckDBBaseEntityPipeline.__init__ received both `run_options=` "
                    f"and non-default individual kwarg(s) {_conflicting}; pass either "
                    "`run_options=` alone or the individual kwargs alone -- mixing an "
                    "explicit object with a non-default kwarg is ambiguous."
                )
        resolved_options = run_options if run_options is not None else RunOptions(
            lake_settings=lake_settings,
            match_date_start=match_date_start,
            match_date_end=match_date_end,
            steam_id_authority_source=steam_id_authority_source,
            steam_id_authority_layer=steam_id_authority_layer,
        )
        self.run_options = resolved_options

        self.con = con
        self.config = config
        self.entity_name = entity_name
        self.entity_config = config.get_entity_config(entity_name)
        self._lake_settings = resolved_options.lake_settings
        self._match_date_start = resolved_options.match_date_start
        self._match_date_end = resolved_options.match_date_end
        steam_id_authority_source = resolved_options.steam_id_authority_source
        steam_id_authority_layer = resolved_options.steam_id_authority_layer
        if steam_id_authority_source not in STEAM_ID_AUTHORITY_SOURCE_SPECS:
            valid_sources = ", ".join(sorted(STEAM_ID_AUTHORITY_SOURCE_SPECS))
            raise ValueError(
                f"Unsupported steam_id_authority_source='{steam_id_authority_source}'. "
                f"Expected one of: {valid_sources}"
            )
        if steam_id_authority_layer not in STEAM_ID_AUTHORITY_LAYERS:
            valid_layers = ", ".join(sorted(STEAM_ID_AUTHORITY_LAYERS))
            raise ValueError(
                f"Unsupported steam_id_authority_layer='{steam_id_authority_layer}'. "
                f"Expected one of: {valid_layers}"
            )
        self._steam_id_authority_source = steam_id_authority_source
        self._steam_id_authority_layer = steam_id_authority_layer
        self.stats: Dict[str, Any] = {
            "entity_name": entity_name,
            "steps_completed": [],
            "errors": [],
        }
        self.stats["steam_id_authority_source"] = steam_id_authority_source
        self.stats["steam_id_authority_layer"] = steam_id_authority_layer
        self.stats["clan_name_cleaning_enabled"] = self._is_clan_cleaning_enabled()
        self._authoritative_player_states_view_override: Optional[str] = None
        self._authoritative_player_states_view_name: Optional[str] = None
        self._authoritative_player_states_status: Optional[Dict[str, Any]] = None
        self._shared_state_signature: Optional[Tuple[str, Optional[str]]] = None
        self._shared_temp_relations: List[str] = []
        self._shared_authoritative_relations: Dict[str, str] = {}
        self._shared_clan_relations: List[Dict[str, Any]] = []
        self._current_transform_columns: Optional[set[str]] = None
        self._delta_table = None
        self._authoritative_delta_table = None
        self._source_columns: Optional[List[str]] = None
        # Round-instance registry status for this pipeline (None = not attempted yet).
        self._round_instance_status: Optional[round_instances.RegistryStatus] = None
        # (match_id, map_partition) -> boundary events removed there (boundary_row_guard)
        self._boundary_row_maps: Dict[Tuple[Any, Any], Tuple[Any, ...]] = {}
        # Lazy status of the run-global round-numbering TEMP TABLES
        # (None = not attempted, "ready", "unavailable", "not_applicable").
        self._round_numbering_status: Optional[str] = None
        # Pooled clan-majority registry (None = not attempted yet).
        self._clan_registry: Optional[clan_majority.ClanRegistry] = None
        self._team_side_status: Optional[team_side_evidence.EvidenceStatus] = None

    # ------------------------------------------------------------------
    # Storage helpers (instance-level)
    # ------------------------------------------------------------------

    def _get_storage_options(self) -> Dict[str, str]:
        """delta-rs storage options for the OVH lake (empty for local-only runs).

        ``allow_unsafe_rename=False``: the pipeline never set delta-rs's unsafe
        rename escape hatch (it is reserved for the maintenance job, the single
        writer that opts in explicitly), and this keeps that behaviour.
        """
        if self._lake_settings is None:
            return {}
        return lake_storage_options(self._lake_settings, allow_unsafe_rename=False)

    def _require_lake_settings_for(self, path: str) -> str:
        """Fail closed when an object-storage path is used without lake settings."""
        if self._lake_settings is None and path.lower().startswith(("s3://", "s3a://")):
            raise ValueError(
                f"lake settings are required to use the object-storage path {path!r}; "
                "build them with LakeSettings.from_environment() and pass lake_settings="
            )
        return path

    def _normalize_path(self, path: str) -> str:
        return _normalize_s3_path(path)

    def _get_delta_table(self):
        if self._delta_table is None:
            from deltalake import DeltaTable

            bronze_path = self._require_lake_settings_for(
                self._normalize_path(self.config.get_bronze_table_path(self.entity_name))
            )
            self._delta_table = DeltaTable(bronze_path, storage_options=self._get_storage_options())
        return self._delta_table

    def _get_authoritative_delta_table(self):
        """The SteamID authority table, opened once per pipeline and shared.

        Opening a Delta table replays its log (seconds on the object store), and
        both the up-front transform SQL build and the per-day authority loads of
        the chunked/batch path read it, so they share this one handle, the same
        way ``_get_delta_table`` shares the bronze handle. Within a run
        context (``delta_snapshots.run_with_open_tables``) the table is also
        shared with the other entities of the run.
        """
        if self._authoritative_delta_table is None:
            from .delta_snapshots import table_for_read

            authority_path = self._get_steam_id_authority_table_path()
            if authority_path is None:
                raise ValueError(
                    f"{self._steam_id_authority_layer} path is not configured for "
                    f"{self._get_steam_id_authority_entity_name()} SteamID authority"
                )
            self._authoritative_delta_table = table_for_read(
                self._require_lake_settings_for(authority_path),
                storage_options=self._get_storage_options(),
            )
        return self._authoritative_delta_table

    def _get_arrow_source_columns(self) -> List[str]:
        if self._source_columns is None:
            self._source_columns = [field.name for field in self._get_delta_table().schema().fields]
        return list(self._source_columns)

    def _build_partition_filters(self) -> Optional[List[Tuple[str, str, str]]]:
        filters: List[Tuple[str, str, str]] = []
        if self._match_date_start is not None:
            filters.append(("match_date", ">=", self._match_date_start))
        if self._match_date_end is not None:
            filters.append(("match_date", "<=", self._match_date_end))
        return filters or None

    def _materialize_arrow_result(self, result: Any) -> pa.Table:
        """Normalize DuckDB Arrow results to a materialized PyArrow table."""
        if isinstance(result, pa.Table):
            return result
        if isinstance(result, pa.RecordBatchReader):
            return result.read_all()
        raise TypeError(
            f"Unsupported DuckDB Arrow result type: {type(result).__name__}"
        )

    @property
    def output_table_names(self) -> Tuple[str, ...]:
        """Silver tables this entity writes (one per entity unless overridden)."""
        return (self.entity_name,)

    def _has_date_window(self) -> bool:
        return self._match_date_start is not None or self._match_date_end is not None

    def _sql_quote(self, value: str) -> str:
        return _sql_quote(value)

    def _resolve_date_batch_write_mode(self) -> str:
        return (
            getattr(self.entity_config, "date_batch_write_mode", None)
            or getattr(self.config.cdf, "date_batch_write_mode_default", "by_day")
        )

    def _coerce_match_date_value(self, value: Any) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        value_str = str(value)
        return value_str[:10] if len(value_str) >= 10 else value_str

    def _collect_match_dates(self, arrow_table: pa.Table) -> List[str]:
        if "match_date" not in arrow_table.column_names:
            return []
        touched_dates = {
            self._coerce_match_date_value(value)
            for value in arrow_table.column("match_date").to_pylist()
        }
        return sorted(day for day in touched_dates if day)

    def _filter_table_for_day(self, arrow_table: pa.Table, day: str) -> pa.Table:
        if "match_date" not in arrow_table.column_names:
            raise ValueError(
                f"match_date missing from {self.entity_name} batch; partition overwrite requires match_date"
            )
        day_mask = [
            self._coerce_match_date_value(value) == day
            for value in arrow_table.column("match_date").to_pylist()
        ]
        return arrow_table.filter(pa.array(day_mask, type=pa.bool_()))

    def _build_match_date_predicate(self, touched_dates: List[str]) -> str:
        if not touched_dates:
            raise ValueError(
                f"Cannot build overwrite predicate for {self.entity_name}: no match_date values"
            )
        predicates = [f"match_date = '{self._sql_quote(day)}'" for day in touched_dates]
        return " OR ".join(predicates)

    def _concat_arrow_tables(self, tables: List[pa.Table]) -> pa.Table:
        if not tables:
            raise ValueError(f"No buffered Arrow tables available for {self.entity_name}")
        if len(tables) == 1:
            return tables[0]
        return pa.concat_tables(tables)

    def _shared_relation_name(self, label: str) -> str:
        return f"_shared_{self.entity_name}_{label}"

    def _drop_temp_relation(self, relation_name: str) -> None:
        for ddl in (
            f"DROP VIEW IF EXISTS {relation_name}",
            f"DROP TABLE IF EXISTS {relation_name}",
        ):
            try:
                self.con.execute(ddl)
            except Exception:
                pass
        try:
            self.con.unregister(relation_name)
        except Exception:
            pass

    def _replace_temp_table(self, relation_name: str, sql: str) -> None:
        self._drop_temp_relation(relation_name)
        self.con.execute(f"CREATE TEMP TABLE {relation_name} AS {sql}")
        if relation_name not in self._shared_temp_relations:
            self._shared_temp_relations.append(relation_name)

    def _register_steam_id_map_repair_lookups(self, authoritative_view: str) -> Dict[str, str]:
        """Build the rounded-id lookups of ``steam_id_map_repair`` from the authority.

        The reference of real ids is the ``(match_id, map_partition, steam_id_64)``
        set of the authoritative view; the lookups map a rounded id of a map to
        its one real id, whatever clan or name the row carries.
        """

        reference_relation = self._shared_relation_name("steam_map_reference")
        lookup_relation = self._shared_relation_name("steam_map_lookup")
        window_lookup_relation = self._shared_relation_name("steam_map_window_lookup")
        self._replace_temp_table(
            reference_relation,
            f"""
SELECT DISTINCT
    match_id,
    map_partition,
    CAST(steam_id_64 AS BIGINT) AS steam_id_64
FROM {authoritative_view}
WHERE match_id IS NOT NULL
  AND map_partition IS NOT NULL
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
""".strip(),
        )
        register_map_steam_id_repair_lookup(
            self.con,
            reference_relation,
            lookup_relation,
            window_lookup_relation,
        )
        for relation_name in (lookup_relation, window_lookup_relation):
            if relation_name not in self._shared_temp_relations:
                self._shared_temp_relations.append(relation_name)
        return {
            "map_lookup": lookup_relation,
            "window_lookup": window_lookup_relation,
        }

    @staticmethod
    def _steam_id_map_repair_join_sql(
        field_name: str, map_lookup_relation: str, window_lookup_relation: str
    ) -> Tuple[str, str]:
        """Joins and the expression of the map-based repair of ``src.<field_name>``.

        The expression is NULL when the id has no unique real id on its map (or,
        for an id that is no reference id of any map, in the window).
        """

        join_sql = f"""
LEFT JOIN {map_lookup_relation} AS map_repair
    ON src.match_id = map_repair.match_id
   AND src.map_partition = map_repair.map_partition
   AND src.{field_name} = map_repair.observed_steam_id
LEFT JOIN {window_lookup_relation} AS window_repair
    ON src.{field_name} = window_repair.observed_steam_id""".strip()
        map_expr = "COALESCE(map_repair.repaired_steam_id, window_repair.repaired_steam_id)"
        return join_sql, map_expr

    def _clear_shared_pre_transform_state(self) -> None:
        for relation_name in reversed(self._shared_temp_relations):
            self._drop_temp_relation(relation_name)
        self._shared_temp_relations = []
        self._shared_state_signature = None
        self._shared_authoritative_relations = {}
        self._shared_clan_relations = []

    def _prepare_shared_pre_transform_state(
        self,
        source_table: str,
        authoritative_view_override: Optional[str] = None,
    ) -> None:
        signature = (source_table, authoritative_view_override)
        if self._shared_state_signature == signature:
            return

        self._clear_shared_pre_transform_state()
        self._shared_state_signature = signature

        if not (self._is_steam_id_repair_enabled() or self._is_clan_cleaning_enabled()):
            return

        dq_where = self._build_dq_where(
            exclude_filter_names=self._get_pre_transform_dq_filter_exclusions()
        )
        where_clause = f"\nWHERE {dq_where}" if dq_where else ""
        base_relation = self._shared_relation_name("base")
        self._replace_temp_table(
            base_relation,
            f"SELECT * FROM {source_table}{where_clause}",
        )
        current_relation = base_relation

        # Same round-instance filter as the per-chunk CTE path, so rows of
        # pre-live and voided instances do not vote in the clan majority. No statistics here:
        # the CTE path records them.
        base_types = self._describe_relation_columns(base_relation)
        instance_ctes: List[str] = []
        instance_relation = self._append_round_instance_ctes(
            instance_ctes,
            base_relation,
            set(base_types),
            base_types,
            record_statistics=False,
        )
        if instance_ctes:
            filtered_relation = self._shared_relation_name("round_instance_filtered")
            self._replace_temp_table(
                filtered_relation,
                "WITH\n"
                + ",\n".join(instance_ctes)
                + f"\nSELECT * FROM {instance_relation}",
            )
            current_relation = filtered_relation

        if self._is_steam_id_repair_enabled():
            current_columns = set(self._describe_relation_columns(source_table).keys())
            authoritative_view = authoritative_view_override or self._ensure_authoritative_player_states_view()
            if not authoritative_view:
                self.stats["steam_id_repair"] = {
                    "enabled": False,
                    "reason": (self._authoritative_player_states_status or {}).get(
                        "reason",
                        "authoritative_player_states_unavailable",
                    ),
                }
            else:
                unique_lookup_relation = self._shared_relation_name("authoritative_unique_lookup")
                ambiguous_lookup_relation = self._shared_relation_name("authoritative_ambiguous_lookup")
                unique_name_relation = self._shared_relation_name("authoritative_unique_name_steam")
                ambiguous_name_relation = self._shared_relation_name("authoritative_ambiguous_name_steam")

                self._replace_temp_table(
                    unique_lookup_relation,
                    f"""
SELECT
    match_id,
    map_partition,
    match_date,
    player_name,
    clan_name,
    MAX(steam_id_64) AS steam_id_64
FROM {authoritative_view}
WHERE match_id IS NOT NULL
  AND map_partition IS NOT NULL
  AND match_date IS NOT NULL
  AND player_name IS NOT NULL
  AND clan_name IS NOT NULL
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
GROUP BY 1, 2, 3, 4, 5
HAVING COUNT(DISTINCT steam_id_64) = 1
""".strip(),
                )
                self._replace_temp_table(
                    ambiguous_lookup_relation,
                    f"""
SELECT
    match_id,
    map_partition,
    match_date,
    player_name,
    clan_name,
    TRUE AS _authoritative_ambiguous
FROM {authoritative_view}
WHERE match_id IS NOT NULL
  AND map_partition IS NOT NULL
  AND match_date IS NOT NULL
  AND player_name IS NOT NULL
  AND clan_name IS NOT NULL
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
GROUP BY 1, 2, 3, 4, 5
HAVING COUNT(DISTINCT steam_id_64) <> 1
""".strip(),
                )
                self._replace_temp_table(
                    unique_name_relation,
                    f"""
SELECT
    match_id,
    map_partition,
    match_date,
    player_name,
    MAX(steam_id_64) AS steam_id_64
FROM {authoritative_view}
WHERE match_id IS NOT NULL
  AND map_partition IS NOT NULL
  AND match_date IS NOT NULL
  AND player_name IS NOT NULL
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
GROUP BY 1, 2, 3, 4
HAVING COUNT(DISTINCT steam_id_64) = 1
""".strip(),
                )
                self._replace_temp_table(
                    ambiguous_name_relation,
                    f"""
SELECT
    match_id,
    map_partition,
    match_date,
    player_name,
    TRUE AS _name_steam_ambiguous
FROM {authoritative_view}
WHERE match_id IS NOT NULL
  AND map_partition IS NOT NULL
  AND match_date IS NOT NULL
  AND player_name IS NOT NULL
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
GROUP BY 1, 2, 3, 4
HAVING COUNT(DISTINCT steam_id_64) <> 1
""".strip(),
                )
                self._shared_authoritative_relations = {
                    "unique_lookup": unique_lookup_relation,
                    "ambiguous_lookup": ambiguous_lookup_relation,
                    "unique_name_steam": unique_name_relation,
                    "ambiguous_name_steam": ambiguous_name_relation,
                    **self._register_steam_id_map_repair_lookups(authoritative_view),
                }

                repair_stats: Dict[str, Any] = {
                    "enabled": True,
                    "authoritative_source": (self._authoritative_player_states_status or {}).get(
                        "authoritative_source",
                        authoritative_view,
                    ),
                    "authoritative_layer": (self._authoritative_player_states_status or {}).get(
                        "authoritative_layer",
                        self._steam_id_authority_layer,
                    ),
                    "authoritative_source_entity": (self._authoritative_player_states_status or {}).get(
                        "authoritative_source_entity",
                        self._get_steam_id_authority_entity_name(),
                    ),
                    "key_columns": [
                        "match_id",
                        "map_partition",
                        "match_date",
                        "player_name",
                        "clan_name",
                    ],
                    "fields": {},
                }

                for spec in STEAM_ID_REPAIR_SPECS.get(self.entity_name, []):
                    field_name = spec["field"]
                    name_col = spec["name_col"]
                    clan_col = spec.get("clan_col")
                    resolve_name_steam = bool(spec.get("resolve_steam_from_player_states"))
                    status_col = f"_steam_id_repair_status_{field_name}"

                    if field_name not in current_columns or name_col not in current_columns:
                        repair_stats["fields"][field_name] = {
                            "enabled": False,
                            "reason": "missing_required_columns",
                        }
                        continue
                    missing_key_columns = [
                        column for column in STEAM_ID_REPAIR_KEY_COLUMNS if column not in current_columns
                    ]
                    if missing_key_columns:
                        repair_stats["fields"][field_name] = {
                            "enabled": False,
                            "reason": f"missing_key_columns:{','.join(missing_key_columns)}",
                        }
                        continue
                    if clan_col and clan_col not in current_columns:
                        repair_stats["fields"][field_name] = {
                            "enabled": False,
                            "reason": f"missing_clan_column:{clan_col}",
                        }
                        continue

                    missing_key_checks = [
                        "src.match_id IS NULL",
                        "src.map_partition IS NULL",
                        "src.match_date IS NULL",
                        f"src.{name_col} IS NULL",
                    ]
                    if clan_col and not resolve_name_steam:
                        missing_key_checks.append(f"src.{clan_col} IS NULL")
                    missing_key_expr = " OR ".join(missing_key_checks) or "FALSE"
                    ambiguous_expr = "name_amb._name_steam_ambiguous = TRUE" if resolve_name_steam else "amb_lookup._authoritative_ambiguous = TRUE"
                    authoritative_select_expr = "name_lookup.steam_id_64" if resolve_name_steam else "lookup.steam_id_64"

                    join_sql_parts: List[str] = []
                    if resolve_name_steam:
                        join_sql_parts.append(
                            f"""
LEFT JOIN {self._shared_authoritative_relations['unique_name_steam']} AS name_lookup
    ON src.match_id = name_lookup.match_id
   AND src.map_partition = name_lookup.map_partition
   AND src.match_date = name_lookup.match_date
   AND src.{name_col} = name_lookup.player_name
LEFT JOIN {self._shared_authoritative_relations['ambiguous_name_steam']} AS name_amb
    ON src.match_id = name_amb.match_id
   AND src.map_partition = name_amb.map_partition
   AND src.match_date = name_amb.match_date
   AND src.{name_col} = name_amb.player_name
""".strip()
                        )
                    else:
                        join_sql_parts.append(
                            f"""
LEFT JOIN {self._shared_authoritative_relations['unique_lookup']} AS lookup
    ON src.match_id = lookup.match_id
   AND src.map_partition = lookup.map_partition
   AND src.match_date = lookup.match_date
   AND src.{name_col} = lookup.player_name
   AND src.{clan_col} = lookup.clan_name
LEFT JOIN {self._shared_authoritative_relations['ambiguous_lookup']} AS amb_lookup
    ON src.match_id = amb_lookup.match_id
   AND src.map_partition = amb_lookup.map_partition
   AND src.match_date = amb_lookup.match_date
   AND src.{name_col} = amb_lookup.player_name
   AND src.{clan_col} = amb_lookup.clan_name
""".strip()
                        )

                    map_join_sql, map_expr = self._steam_id_map_repair_join_sql(
                        field_name,
                        self._shared_authoritative_relations["map_lookup"],
                        self._shared_authoritative_relations["window_lookup"],
                    )
                    join_sql_parts.append(map_join_sql)

                    repaired_relation = self._shared_relation_name(f"steam_repair_{field_name}")
                    self._replace_temp_table(
                        repaired_relation,
                        f"""
SELECT
    src.* EXCLUDE ({field_name}),
    CASE
        WHEN {authoritative_select_expr} IS NOT NULL THEN {authoritative_select_expr}
        ELSE COALESCE({map_expr}, src.{field_name})
    END AS {field_name},
    CASE
        WHEN src.{field_name} IS NULL THEN 'not_applicable'
        WHEN {authoritative_select_expr} IS NULL AND {map_expr} IS NOT NULL THEN 'repaired_by_map'
        WHEN {missing_key_expr} THEN 'skipped_missing_key'
        WHEN ({ambiguous_expr}) THEN 'skipped_ambiguous'
        WHEN {authoritative_select_expr} IS NOT NULL AND {authoritative_select_expr} = src.{field_name} THEN 'matched'
        WHEN {authoritative_select_expr} IS NOT NULL THEN 'repaired'
        ELSE 'unmatched'
    END AS {status_col}
FROM {current_relation} AS src
{chr(10).join(join_sql_parts)}
""".strip(),
                    )
                    current_relation = repaired_relation
                    current_columns.add(status_col)
                    repair_stats["fields"][field_name] = {"enabled": True}

                self.stats["steam_id_repair"] = repair_stats
                self.stats["steps_completed"].append("steam_id_repair")

        dedup_columns = list(self._describe_relation_columns(current_relation).keys())
        dedup_qualify = self._build_dedup_qualify(dedup_columns)
        qualify_clause = f"\nQUALIFY {dedup_qualify}" if dedup_qualify else ""
        deduped_relation = self._shared_relation_name("deduped")
        self._replace_temp_table(
            deduped_relation,
            f"SELECT * FROM {current_relation}{qualify_clause}",
        )
        current_relation = deduped_relation

        if self._is_clan_cleaning_enabled():
            scope_columns = self._get_clan_cleaning_scope_columns()
            pairs = self._get_clan_cleaning_pairs()
            rows_before_cleaning = deduped_relation
            cleaned_relation = self._shared_relation_name("clan_cleaned")
            pooled = self._ensure_clan_majority_registry().covers(self.entity_name)

            if pooled:
                # One vote per player and map over the clan columns of all tables.
                counts_relation = clan_majority.RANKED_TABLE
                keys_relation = clan_majority.MAJORITY_TABLE
            else:
                counts_relation = self._shared_relation_name("clan_counts")
                keys_relation = self._shared_relation_name("majority_clans")
                self._replace_temp_table(
                    counts_relation,
                    self._clan_relabel_counts_sql(current_relation, pairs, scope_columns),
                )
                self._replace_temp_table(
                    keys_relation,
                    self._clan_relabel_keys_sql(counts_relation, scope_columns),
                )
            relabeled_by_column: Dict[str, Dict[Tuple[Any, ...], int]] = {}
            for player_col, clan_col in pairs:
                relabeled_by_column[clan_col] = self._count_by_scope(
                    f"""
SELECT {self._scope_select_sql(scope_columns, 'src')},
       COUNT(*) FILTER (WHERE {self._clan_relabel_changed_sql(clan_col, 'keys')}) AS n
FROM {current_relation} AS src
LEFT JOIN {keys_relation} AS keys
    ON {self._clan_relabel_join_sql(player_col, scope_columns, 'keys')}
GROUP BY ALL
""".strip(),
                    len(scope_columns),
                )
            players_without_majority = self._count_by_scope(
                f"""
SELECT {', '.join(scope_columns)}, COUNT(*) AS n
FROM {counts_relation}
WHERE clan_rank = 1 AND top_candidates > 1
GROUP BY ALL
""".strip(),
                len(scope_columns),
            )
            self._replace_temp_table(
                cleaned_relation,
                self._clan_relabel_apply_sql(
                    current_relation, keys_relation, pairs, scope_columns
                ),
            )
            self._shared_clan_relations.append(
                {"relation_name": keys_relation, "pairs": pairs}
            )
            current_relation = cleaned_relation

            self._record_clan_cleaning_stats(
                rows_before_cleaning,
                current_relation,
                scope_columns,
                relabeled_by_column,
                players_without_majority,
            )

    # ------------------------------------------------------------------
    # Clan relabel: a row whose clan disagrees with the
    # player's majority clan on the map gets the majority clan; no row is deleted.
    # One majority per player and scope over all clan columns of the table (killer
    # and victim roles vote together), applied to every clan column.
    # ------------------------------------------------------------------

    def _clan_vote_union_sql(
        self,
        relation: str,
        pairs: List[Tuple[str, str]],
        scope_columns: List[str],
    ) -> str:
        """One vote row per (player, clan) column pair and row of *relation*."""
        scope_sql = ", ".join(scope_columns)
        return "\n        UNION ALL\n".join(
            f"""        SELECT {player_col} AS vote_player, {scope_sql},
               {self._normalize_clan_name_sql(clan_col)} AS clan_norm,
               {clan_col} AS clan_raw
        FROM {relation}
        WHERE {player_col} IS NOT NULL AND {clan_col} IS NOT NULL"""
            for player_col, clan_col in pairs
        )

    def _clan_relabel_counts_sql(
        self,
        relation: str,
        pairs: List[Tuple[str, str]],
        scope_columns: List[str],
    ) -> str:
        """Per player and scope: occurrences of each normalised clan over every
        (player, clan) column pair of *relation*, rank, and the number of clans tied
        for the top count. This is the vote of one table; with the pooled registry
        (``clan_majority``) the same ranking runs over the votes of all tables."""
        group_sql = ", ".join(clan_majority.group_columns(scope_columns))
        counts = f"""
SELECT
    {group_sql},
    clan_norm,
    MIN(clan_raw) AS clan_raw,
    COUNT(*) AS clan_occurrences
FROM (
{self._clan_vote_union_sql(relation, pairs, scope_columns)}
)
GROUP BY {group_sql}, clan_norm"""
        return clan_majority.ranked_counts_sql(f"({counts})", scope_columns)

    def _clan_relabel_keys_sql(
        self,
        counts_relation: str,
        scope_columns: List[str],
    ) -> str:
        """One majority clan per player and scope (see ``clan_majority.majority_keys_sql``)."""
        return clan_majority.majority_keys_sql(counts_relation, scope_columns)

    def _clan_relabel_join_sql(
        self, player_col: str, scope_columns: List[str], keys_alias: str
    ) -> str:
        conditions = [f"src.{player_col} = {keys_alias}.k_player"] + [
            f"src.{column} = {keys_alias}.k_scope_{i}" for i, column in enumerate(scope_columns)
        ]
        return " AND ".join(conditions)

    def _clan_relabel_changed_sql(self, clan_col: str, keys_alias: str) -> str:
        return (
            f"{keys_alias}.k_clan_norm IS NOT NULL AND src.{clan_col} IS NOT NULL "
            f"AND {self._normalize_clan_name_sql(f'src.{clan_col}')} <> {keys_alias}.k_clan_norm"
        )

    def _clan_relabel_apply_sql(
        self,
        relation: str,
        keys_relation: str,
        pairs: List[Tuple[str, str]],
        scope_columns: List[str],
    ) -> str:
        """Every clan column takes the player's single majority clan. The keys
        hold at most one row per player and scope, so the joins add no rows."""
        replaces = []
        joins = []
        for idx, (player_col, clan_col) in enumerate(pairs):
            alias = f"keys_{idx}"
            replaces.append(
                f"CASE WHEN {self._clan_relabel_changed_sql(clan_col, alias)}\n"
                f"         THEN {alias}.k_clan_raw ELSE src.{clan_col} END AS {clan_col}"
            )
            joins.append(
                f"LEFT JOIN {keys_relation} AS {alias}\n"
                f"    ON {self._clan_relabel_join_sql(player_col, scope_columns, alias)}"
            )
        replace_sql = ",\n    ".join(replaces)
        join_sql = "\n".join(joins)
        return f"""
SELECT src.* REPLACE (
    {replace_sql}
)
FROM {relation} AS src
{join_sql}
""".strip()

    @staticmethod
    def _scope_select_sql(scope_columns: List[str], alias: str) -> str:
        return ", ".join(f"{alias}.{column}" for column in scope_columns)

    def _count_by_scope(self, sql: str, scope_width: int) -> Dict[Tuple[Any, ...], int]:
        return {
            tuple(row[:scope_width]): int(row[scope_width] or 0)
            for row in self.con.execute(sql).fetchall()
        }

    def _record_clan_cleaning_stats(
        self,
        rows_before_relation: str,
        rows_after_relation: str,
        scope_columns: List[str],
        relabeled_by_column: Dict[str, Dict[Tuple[Any, ...], int]],
        players_without_majority: Dict[Tuple[Any, ...], int],
    ) -> None:
        """Per-map relabel and drop counts in ``stats["clan_cleaning"]``.

        ``rows_dropped`` is the row count lost between the relation before and
        after clan cleaning (always 0 for the cleaning step: it relabels and
        drops nothing). Maps are keyed by the scope values joined with ':' and
        overwritten on every preparation, so repeated runs do not double count.
        """
        scope_sql = ", ".join(scope_columns)
        rows_before = self._count_by_scope(
            f"SELECT {scope_sql}, COUNT(*) FROM {rows_before_relation} GROUP BY ALL",
            len(scope_columns),
        )
        rows_after = self._count_by_scope(
            f"SELECT {scope_sql}, COUNT(*) FROM {rows_after_relation} GROUP BY ALL",
            len(scope_columns),
        )
        summary = self.stats.setdefault("clan_cleaning", {"maps": {}})
        maps: Dict[str, Dict[str, Any]] = summary["maps"]
        for scope_key, before in rows_before.items():
            after = rows_after.get(scope_key, 0)
            maps[":".join(str(value) for value in scope_key)] = {
                "rows_in": before,
                "rows_out": after,
                "rows_dropped": before - after,
                "rows_relabeled": {
                    column: counts[scope_key]
                    for column, counts in relabeled_by_column.items()
                    if counts.get(scope_key)
                },
                "players_without_majority": players_without_majority.get(scope_key, 0),
            }
        summary["maps_with_relabels"] = sum(1 for e in maps.values() if e["rows_relabeled"])
        summary["rows_relabeled"] = sum(
            sum(e["rows_relabeled"].values()) for e in maps.values()
        )
        summary["rows_dropped"] = sum(e["rows_dropped"] for e in maps.values())
        if summary["rows_relabeled"] or summary["rows_dropped"]:
            logger.info(
                "%s clan cleaning: %d rows relabeled in %d maps, %d rows dropped",
                self.entity_name,
                summary["rows_relabeled"],
                summary["maps_with_relabels"],
                summary["rows_dropped"],
            )

    # ------------------------------------------------------------------
    # Pooled clan-majority registry (module ``clan_majority``)
    # ------------------------------------------------------------------

    def _clan_registry_signature(self, scope_columns: List[str]) -> str:
        return "|".join([self._round_instance_signature(), ",".join(scope_columns)])

    def _bronze_vote_source(self, vote_columns: set) -> Optional[Tuple[str, Dict[str, str]]]:
        """``(source, column types)`` of this table's bronze rows of the run window, or None
        when the bronze cannot be read or lacks a vote column."""
        bronze_path = self._normalize_path(self.config.get_bronze_table_path(self.entity_name))
        if not self._bronze_scan_available(bronze_path):
            return None
        try:
            source_columns = self._get_source_columns(bronze_path)
            if not vote_columns <= set(source_columns):
                return None
            source = f"({self._build_source_select_sql(bronze_path, source_columns)}) AS _clan_vote_source"
            return source, self._describe_relation_columns(source)
        except Exception as exc:
            logger.info("clan registry: %s bronze not readable (%s)", self.entity_name, exc)
            return None

    def _deduped_bronze_player_rows(
        self, vote_columns: set, match_id_range: Optional[Tuple[int, int]] = None
    ) -> Optional[Tuple[List[str], str, set, str]]:
        """CTEs of this table's bronze rows as the table keeps them, before round renumbering:
        data quality filter, round-instance filter and dedup (on the dedup key, the sequence
        column and *vote_columns*; steam id repair and identity resolution are not replayed).
        *match_id_range* ``(first, last)`` restricts the rows to those matches (every dedup
        and round-instance step works within one match, so the rows kept are the same).

        Returns ``(ctes, relation, columns, source)`` or None when the bronze cannot be read
        or lacks a vote column. Only the columns the vote needs are read unless a data quality
        filter needs more.
        """
        vote_source = self._bronze_vote_source(vote_columns)
        if vote_source is None:
            return None
        source, column_types = vote_source

        dq_where = self._build_dq_where(
            exclude_filter_names=self._get_pre_transform_dq_filter_exclusions()
        )
        if match_id_range is not None:
            first, last = (int(bound) for bound in match_id_range)
            range_where = f"match_id BETWEEN {first} AND {last}"
            dq_where = f"{range_where} AND ({dq_where})" if dq_where else range_where
        where_clause = f"\n    WHERE {dq_where}" if dq_where else ""
        ctes = [f"_base AS (\n    SELECT * FROM {source}{where_clause}\n)"]
        current_columns = set(column_types)
        relation = self._append_round_instance_ctes(
            ctes, "_base", current_columns, column_types, record_statistics=False
        )
        entity_cfg = self.entity_config
        key_columns = list(entity_cfg.deduplication_keys or entity_cfg.merge_keys or [])
        dedup_columns = [
            c
            for c in dict.fromkeys(
                [*key_columns, entity_cfg.merge_sequence_by or "tick", *sorted(vote_columns)]
            )
            if c in current_columns
        ]
        qualify = self._build_dedup_qualify(dedup_columns)
        qualify_clause = f"\n    QUALIFY {qualify}" if qualify else ""
        ctes.append(f"_deduped AS (\n    SELECT * FROM {relation}{qualify_clause}\n)")
        return ctes, "_deduped", current_columns, source

    def _clan_vote_rows_sql(self, scope_columns: List[str]) -> Optional[str]:
        """SQL of this table's pooled votes ``(scope..., vote_player, clan_norm, clan_raw, n)``,
        or None when its bronze cannot be read.

        The rows are the ones the table relabels: same data quality filter, round-instance
        filter and deduplication as ``_build_pre_transform_ctes``.
        """
        pairs = self._get_clan_cleaning_pairs()
        if not pairs:
            return None
        vote_columns = set(scope_columns) | {c for pair in pairs for c in pair}
        deduped = self._deduped_bronze_player_rows(vote_columns)
        if deduped is None:
            return None
        ctes, relation, _, _ = deduped
        group_sql = ", ".join(clan_majority.group_columns(scope_columns))
        cte_sql = ",\n".join(ctes)
        votes_sql = self._clan_vote_union_sql(relation, pairs, scope_columns)
        return f"""
WITH
{cte_sql}
SELECT {group_sql}, clan_norm, MIN(clan_raw) AS clan_raw, COUNT(*) AS n
FROM (
{votes_sql}
)
GROUP BY {group_sql}, clan_norm
""".strip()

    # Bronze rows held by one statement of the side evidence build. The statement runs the
    # round-instance join, the dedup window and the round renumbering over its rows (about
    # 200 bytes of working memory per row); built in one statement, the evidence of a heavy
    # day added 1.6-2.6 GiB at its peak.
    TEAM_SIDE_CHUNK_ROWS = 2_000_000

    def _team_side_rows_chunks_sql(self, scope_columns: List[str]) -> Optional[List[str]]:
        """``_team_side_rows_sql`` as one statement per group of whole matches (about
        ``TEAM_SIDE_CHUNK_ROWS`` bronze rows each), or None. The evidence is aggregated
        per match, so the union of the chunks is the evidence of one statement over the
        whole window."""
        whole = self._team_side_rows_sql(scope_columns)
        if whole is None:
            return None
        vote_source = self._bronze_vote_source({"match_id"})
        if vote_source is None:
            return [whole]
        try:
            counts = self.con.execute(
                f"SELECT match_id, COUNT(*) FROM {vote_source[0]} GROUP BY match_id"
            ).fetchall()
        except Exception as exc:
            logger.info("team side evidence: match row counts unavailable (%s)", exc)
            return [whole]
        ranges = team_side_evidence.plan_match_chunks(counts, self.TEAM_SIDE_CHUNK_ROWS)
        if len(ranges) <= 1:
            return [whole]
        chunks = [self._team_side_rows_sql(scope_columns, match_id_range=r) for r in ranges]
        return None if any(sql is None for sql in chunks) else chunks

    def _team_side_rows_sql(
        self, scope_columns: List[str], match_id_range: Optional[Tuple[int, int]] = None
    ) -> Optional[str]:
        """SQL of the player rows of this table that show a side:
        ``(scope..., round_num, round_instance_ordinal, team, vote_player)``, or None.

        The rows are the ones the table keeps, with the round numbers of the silver rows
        (round renumbering applied): a round here is the round of the team tables.
        *match_id_range* ``(first, last)`` restricts them to those matches.
        """
        pairs = self._get_clan_cleaning_pairs()
        if len(pairs) != 1:
            return None
        player_column = pairs[0][0]
        vote_columns = set(scope_columns) | {player_column, "team", "round_num"}
        deduped = self._deduped_bronze_player_rows(vote_columns, match_id_range)
        if deduped is None:
            return None
        ctes, relation, current_columns, source = deduped
        try:
            relation = self._append_round_numbering_ctes(ctes, relation, source, current_columns)
        except Exception as exc:
            logger.info("team side evidence: %s round numbering failed (%s)", self.entity_name, exc)
            return None
        scope_sql = ", ".join(scope_columns)
        side_filter = (
            f"team IN ({team_stamping.SIDE_T}, {team_stamping.SIDE_CT}) AND round_num >= 1 "
            f"AND {player_column} IS NOT NULL"
        )
        return f"""
WITH
{",\n".join(ctes)}
SELECT DISTINCT {scope_sql}, round_num, round_instance_ordinal, team, {player_column} AS vote_player
FROM {relation}
WHERE {side_filter}
""".strip()

    def _ensure_clan_majority_registry(self) -> clan_majority.ClanRegistry:
        """Build the run-global pooled clan registry once, lazily (see ``clan_majority``).

        Derived from BRONZE of every table in ``CLAN_CLEANING_PLAYER_COLUMNS`` (not from the
        silver output), so it does not depend on entity run order or subset runs. When this
        table's own bronze cannot be read (tests that feed a view), ``covers`` is False and
        the table is relabelled from its own rows.
        """
        if self._clan_registry is not None:
            return self._clan_registry
        scope_columns = self._get_clan_cleaning_scope_columns()
        signature = self._clan_registry_signature(scope_columns)
        registry = clan_majority.find_registry(self.con, signature)
        if registry is None:
            from .duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

            vote_sql: Dict[str, Optional[str]] = {}
            for entity in sorted(CLAN_CLEANING_PLAYER_COLUMNS):
                try:
                    if entity == self.entity_name:
                        voter = self
                    else:
                        voter = DUCKDB_PIPELINE_REGISTRY[entity](
                            con=self.con, config=self.config, run_options=self.run_options
                        )
                    vote_sql[entity] = voter._clan_vote_rows_sql(scope_columns)
                except Exception as exc:
                    logger.warning("clan registry: cannot plan votes of %s (%s)", entity, exc)
                    vote_sql[entity] = None
            try:
                registry = clan_majority.ensure_registry(
                    self.con,
                    vote_sql_by_entity=vote_sql,
                    scope_columns=scope_columns,
                    signature=signature,
                )
            except Exception as exc:
                logger.warning("clan registry could not be built: %s", exc)
                registry = clan_majority.ClanRegistry(False, f"build_failed: {exc}")
        self._clan_registry = registry
        summary = self.stats.setdefault("clan_cleaning", {"maps": {}})
        summary["registry"] = {
            "enabled": registry.covers(self.entity_name),
            "reason": registry.reason,
            "tables": list(registry.entities),
            "skipped_tables": dict(registry.skipped),
            "vote_rows": registry.vote_rows,
            "players": registry.players,
            "maps": registry.maps,
            "build_seconds": round(registry.build_seconds, 3),
            "reused": registry.reused,
        }
        if self._get_clan_cleaning_pairs() and not registry.covers(self.entity_name):
            logger.warning(
                "pooled clan registry unavailable for %s (%s); relabelling from its own rows",
                self.entity_name,
                registry.reason or "own bronze not readable",
            )
        return registry

    def _ensure_team_side_evidence(self) -> team_side_evidence.EvidenceStatus:
        """Build the run-global player side evidence once, lazily (see ``team_side_evidence``).

        Derived from BRONZE ``player_states`` and the pooled clan majority, so it does not
        depend on entity run order. Unavailable (every round then follows the side schedule)
        when clan cleaning is off, the pooled registry has no player_states votes, or the
        bronze cannot be read.
        """
        if self._team_side_status is not None:
            return self._team_side_status
        clan_cfg = self.config.data_quality.clan_name_cleaning or {}
        scope_columns = self._get_clan_cleaning_scope_columns()
        status: Optional[team_side_evidence.EvidenceStatus] = None
        if not clan_cfg.get("enabled"):
            status = team_side_evidence.EvidenceStatus(False, "clan_cleaning_disabled")
        else:
            signature = "|".join(["team_side", self._clan_registry_signature(scope_columns)])
            status = team_side_evidence.find(self.con, signature)
        if status is None:
            status = self._build_team_side_evidence(scope_columns, signature)
        self._team_side_status = status
        summary = self.stats.setdefault("team_stamp", {"maps": {}})
        summary["side_evidence"] = {
            "enabled": status.ready,
            "reason": status.reason,
            "rows": status.rows,
            "maps": status.maps,
            "build_seconds": round(status.build_seconds, 3),
            "reused": status.reused,
        }
        if not status.ready:
            logger.warning(
                "team side evidence unavailable for %s (%s); rounds follow the side schedule",
                self.entity_name,
                status.reason,
            )
        return status

    def _build_team_side_evidence(
        self, scope_columns: List[str], signature: str
    ) -> team_side_evidence.EvidenceStatus:
        registry = self._ensure_clan_majority_registry()
        if not (registry.ready and "player_states" in registry.entities):
            return team_side_evidence.EvidenceStatus(False, "player_clan_majority_unavailable")
        try:
            if self.entity_name == "player_states":
                voter = self
            else:
                from .duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

                voter = DUCKDB_PIPELINE_REGISTRY["player_states"](
                    con=self.con, config=self.config, run_options=self.run_options
                )
            rows_sql = voter._team_side_rows_chunks_sql(scope_columns)
            if rows_sql is None:
                return team_side_evidence.EvidenceStatus(False, "player_states_bronze_unreadable")
            return team_side_evidence.ensure(
                self.con,
                player_rows_sql=rows_sql,
                majority_table=clan_majority.MAJORITY_TABLE,
                scope_columns=scope_columns,
                signature=signature,
            )
        except Exception as exc:
            logger.warning("team side evidence could not be built: %s", exc)
            return team_side_evidence.EvidenceStatus(False, f"build_failed: {exc}")

    def _get_source_projection_exprs(self, source_columns: List[str]) -> Optional[List[str]]:
        return None

    def _get_centralized_metadata_columns(self) -> List[str]:
        return list(CENTRALIZED_MATCH_METADATA_SOURCE_COLUMNS)

    def _build_select_exclude_clause(self, extra_columns: Optional[List[str]] = None) -> str:
        exclude_columns = list(extra_columns or []) + self._get_centralized_metadata_columns()
        if self.stats.get("steam_id_repair", {}).get("enabled"):
            exclude_columns.extend(
                f"_steam_id_repair_status_{spec['field']}"
                for spec in STEAM_ID_REPAIR_SPECS.get(self.entity_name, [])
            )
        deduped_columns = list(dict.fromkeys(exclude_columns))
        if self._current_transform_columns is not None:
            deduped_columns = [
                column for column in deduped_columns
                if column in self._current_transform_columns
            ]
        if not deduped_columns:
            return "*"
        return f"* EXCLUDE ({', '.join(deduped_columns)})"

    def _relation_exists(self, relation_name: str) -> bool:
        try:
            self.con.execute(f"DESCRIBE SELECT * FROM {relation_name}")
            return True
        except Exception:
            return False

    def _identity_resolution_applies_to_entity(self) -> bool:
        cfg = getattr(self.config, "identity_resolution", None)
        if cfg is None or not bool(getattr(cfg, "enabled", False)):
            return False
        apply_to = getattr(cfg, "apply_to_entities", None)
        return not apply_to or self.entity_name in set(apply_to)

    def _select_with_exclusions(self, alias: str, exclusions: List[str]) -> str:
        deduped = list(dict.fromkeys(exclusions))
        if not deduped:
            return f"{alias}.*"
        return f"{alias}.* EXCLUDE ({', '.join(deduped)})"

    def _append_identity_resolution_ctes(
        self,
        ctes: List[str],
        current_relation: str,
        current_columns: set[str],
    ) -> str:
        if not self._identity_resolution_applies_to_entity():
            return current_relation

        player_map_available = self._relation_exists(PLAYER_IDENTITY_MAP_TABLE)
        team_map_available = self._relation_exists(TEAM_IDENTITY_MAP_TABLE)
        if not player_map_available and not team_map_available:
            return current_relation

        identity_stats: Dict[str, Any] = {
            "enabled": True,
            "player_map_available": player_map_available,
            "team_map_available": team_map_available,
            "fields": {},
        }

        key_columns_available = {"match_id", "map_partition"}.issubset(current_columns)
        if player_map_available and key_columns_available:
            enabled_role_mappings: List[Tuple[str, str]] = []
            for steam_id_col, hltv_id_col in PLAYER_IDENTITY_ROLE_MAPPINGS.get(self.entity_name, ()):
                if steam_id_col not in current_columns:
                    identity_stats["fields"][hltv_id_col] = {
                        "enabled": False,
                        "reason": f"missing_steam_id_column:{steam_id_col}",
                    }
                    continue

                enabled_role_mappings.append((steam_id_col, hltv_id_col))
                identity_stats["fields"][hltv_id_col] = {
                    "enabled": True,
                    "steam_id_column": steam_id_col,
                }

            if enabled_role_mappings:
                relation_name = "_identity_player_roles"
                exclusions = [
                    hltv_id_col
                    for _steam_id_col, hltv_id_col in enabled_role_mappings
                    if hltv_id_col in current_columns
                ]
                joins: List[str] = []
                resolved_exprs: List[str] = []
                for index, (steam_id_col, hltv_id_col) in enumerate(enabled_role_mappings):
                    alias = f"idmap_{index}"
                    existing_expr = (
                        f"src.{hltv_id_col}"
                        if hltv_id_col in current_columns
                        else "NULL::INTEGER"
                    )
                    joins.append(
                        f"""LEFT JOIN {PLAYER_IDENTITY_MAP_TABLE} AS {alias}
        ON src.match_id = {alias}.match_id
       AND src.map_partition = {alias}.map_partition
       AND CAST(src.{steam_id_col} AS BIGINT) = {alias}.steam_id_64"""
                    )
                    resolved_exprs.append(
                        f"""CASE
            WHEN {alias}.steam_id_64 IS NOT NULL THEN CAST({alias}.hltv_player_id AS INTEGER)
            ELSE {existing_expr}
        END AS {hltv_id_col}"""
                    )

                joins_sql = "\n    ".join(joins)
                resolved_exprs_sql = ",\n        ".join(resolved_exprs)
                ctes.append(
                    f"""{relation_name} AS (
    SELECT
        {self._select_with_exclusions("src", exclusions)},
        {resolved_exprs_sql}
    FROM {current_relation} AS src
    {joins_sql}
)"""
                )
                current_relation = relation_name
                current_columns.update(
                    hltv_id_col for _steam_id_col, hltv_id_col in enabled_role_mappings
                )

        if player_map_available and self.entity_name == "player_states" and key_columns_available:
            canonical_relation = "_identity_player_state_canonical"
            canonical_cols = [
                "player_canonical_name",
                "player_team_hltv_id",
                "player_identity_status",
            ]
            exclusions = [column for column in canonical_cols if column in current_columns]
            existing_name = (
                "src.player_canonical_name"
                if "player_canonical_name" in current_columns
                else "NULL::VARCHAR"
            )
            existing_team = (
                "src.player_team_hltv_id"
                if "player_team_hltv_id" in current_columns
                else "NULL::INTEGER"
            )
            existing_status = (
                "src.player_identity_status"
                if "player_identity_status" in current_columns
                else "NULL::VARCHAR"
            )
            ctes.append(
                f"""{canonical_relation} AS (
    SELECT
        {self._select_with_exclusions("src", exclusions)},
        COALESCE({existing_name}, idmap.canonical_nickname) AS player_canonical_name,
        COALESCE({existing_team}, CAST(idmap.hltv_team_id AS INTEGER)) AS player_team_hltv_id,
        COALESCE({existing_status}, idmap.status) AS player_identity_status
    FROM {current_relation} AS src
    LEFT JOIN {PLAYER_IDENTITY_MAP_TABLE} AS idmap
        ON src.match_id = idmap.match_id
       AND src.map_partition = idmap.map_partition
       AND CAST(src.steam_id_64 AS BIGINT) = idmap.steam_id_64
)"""
            )
            current_relation = canonical_relation
            current_columns.update(canonical_cols)
            identity_stats["player_state_canonical_fields"] = True

        # Team tables with the columns of the team stamp join the alias map
        # once, on the stamped clan, in _append_team_stamp_ctes.
        if (
            team_map_available
            and self.entity_name in team_stamping.TEAM_STAMP_ENTITIES
            and key_columns_available
            and not team_stamping.applies(self.entity_name, current_columns)
        ):
            if "clan_name" not in current_columns:
                identity_stats["team_state_canonical_fields"] = {
                    "enabled": False,
                    "reason": "missing_clan_name",
                }
            else:
                team_relation = "_identity_team_state_canonical"
                team_cols = [
                    "team_hltv_id",
                    "team_canonical_name",
                    "team_identity_status",
                ]
                exclusions = [column for column in team_cols if column in current_columns]
                existing_team_id = (
                    "src.team_hltv_id"
                    if "team_hltv_id" in current_columns
                    else "NULL::INTEGER"
                )
                existing_team_name = (
                    "src.team_canonical_name"
                    if "team_canonical_name" in current_columns
                    else "NULL::VARCHAR"
                )
                existing_team_status = (
                    "src.team_identity_status"
                    if "team_identity_status" in current_columns
                    else "NULL::VARCHAR"
                )
                ctes.append(
                    f"""{team_relation} AS (
    SELECT
        {self._select_with_exclusions("src", exclusions)},
        COALESCE({existing_team_id}, CAST(teammap.hltv_team_id AS INTEGER)) AS team_hltv_id,
        COALESCE({existing_team_name}, teammap.canonical_team_name) AS team_canonical_name,
        COALESCE({existing_team_status}, teammap.status) AS team_identity_status
    FROM {current_relation} AS src
    LEFT JOIN {TEAM_IDENTITY_MAP_TABLE} AS teammap
        ON src.match_id = teammap.match_id
       AND src.map_partition = teammap.map_partition
       AND {identity_team_alias_normalize_sql("src.clan_name")} = teammap.raw_name_normalized
)"""
                )
                current_relation = team_relation
                current_columns.update(team_cols)
                identity_stats["team_state_canonical_fields"] = True

        self.stats["identity_resolution"] = identity_stats
        if "identity_resolution" not in self.stats["steps_completed"]:
            self.stats["steps_completed"].append("identity_resolution")
        return current_relation

    # ------------------------------------------------------------------
    # Round-instance cleaning rules
    # ------------------------------------------------------------------

    def _bronze_scan_available(self, bronze_path: str) -> bool:
        """Cheap pre-check before attempting the bronze round_events delta_scan.

        Local filesystem paths are always scanable. Remote object-store paths
        (s3a://, http(s)://, ...) can only be scanned when the connection has an
        lake secret registered (the runner's ``lake_access.connect``); on a bare
        connection delta_scan would attempt a real network round-trip and stall
        for tens of seconds offline. The secret is looked up by its
        ``LAKE_SECRET_NAME`` (not "any s3 secret": a developer machine can carry
        persistent secrets that a bare connection also lists).
        """
        lowered = bronze_path.lower()
        if not any(
            lowered.startswith(prefix)
            for prefix in ("s3://", "s3a://", "gs://", "az://", "http://", "https://")
        ):
            return True
        try:
            row = self.con.execute(
                "SELECT count(*) FROM duckdb_secrets() WHERE name = ?", [LAKE_SECRET_NAME]
            ).fetchone()
        except Exception:
            return False
        return bool(row and row[0])

    def _round_instance_signature(self) -> str:
        return "|".join(
            [
                self._normalize_path(self.config.get_bronze_table_path("round_events")),
                str(self._match_date_start),
                str(self._match_date_end),
            ]
        )

    def _ensure_round_instance_registry(self) -> round_instances.RegistryStatus:
        """Build the run-global round-instance registry once, lazily (see round_instances).

        The registry is derived from BRONZE (not the silver output), so it is independent of
        entity run order and subset runs. When bronze round_events cannot be read (tests that
        only write one entity's fixture) it is unavailable and rows keep the former
        ``round_num > 0`` rule; the reason is reported in ``stats["round_instances"]``.
        """
        if self._round_instance_status is not None:
            return self._round_instance_status
        bronze_paths = {
            entity: self._normalize_path(self.config.get_bronze_table_path(entity))
            for entity in ("round_events", "event_index", "freeze_events", "kill_events")
        }
        date_where = self._build_date_window_where_sql() if self._has_date_window() else ""
        try:
            status = round_instances.ensure_registry(
                self.con,
                bronze_paths=bronze_paths,
                scan_available=self._bronze_scan_available,
                date_where=date_where,
                signature=self._round_instance_signature(),
            )
            if status.ready and round_instances.placement_for(self.entity_name) == "event_index":
                status = round_instances.ensure_event_index_map(
                    self.con,
                    event_index_path=bronze_paths["event_index"],
                    date_where=date_where,
                    signature=self._round_instance_signature(),
                )
        except Exception as exc:
            logger.warning("round-instance registry could not be built: %s", exc)
            status = round_instances.RegistryStatus(False, f"build_failed: {exc}")
        self._round_instance_status = status
        if not status.ready:
            logger.warning(
                "round-instance registry unavailable for %s (%s); falling back to round_num > 0",
                self.entity_name,
                status.reason,
            )
            self.stats["round_instances"] = {"enabled": False, "reason": status.reason}
        return status

    def _record_round_instance_statistics(self, ctes: List[str], classified_relation: str) -> None:
        stats = self.stats.setdefault(
            "round_instances",
            {"enabled": True, **{key: 0 for key in round_instances.STATISTIC_KEYS}},
        )
        row = self.con.execute(round_instances.statistics_sql(ctes, classified_relation)).fetchone()
        for key, value in zip(round_instances.STATISTIC_KEYS, row):
            stats[key] = stats.get(key, 0) + int(value or 0)

    def _append_round_instance_ctes(
        self,
        ctes: List[str],
        current_relation: str,
        current_columns: set[str],
        column_types: Dict[str, str],
        record_statistics: bool = True,
    ) -> str:
        """Append the round-instance filter CTEs and the columns they add."""
        if round_instances.placement_for(self.entity_name) is None:
            return current_relation
        status = self._ensure_round_instance_registry()
        if status.ready:
            new_ctes, out_relation, classified, reason = round_instances.build_filter_ctes(
                self.entity_name, current_relation, column_types
            )
            if reason:
                self.stats["round_instances"] = {"enabled": False, "reason": reason}
            elif record_statistics and self._should_collect_stats():
                self._record_round_instance_statistics(ctes + new_ctes[:-1], classified)
        else:
            new_ctes = [
                round_instances.build_unavailable_cte(
                    self.entity_name, current_relation, column_types
                )
            ]
            out_relation = "_round_instance"
        ctes.extend(new_ctes)
        current_columns.update(round_instances.output_columns(self.entity_name, column_types))
        return out_relation

    def _ensure_round_numbering_tables(self) -> None:
        """Build the run-global round-numbering tables once, lazily.

        The repair reads BRONZE round_events (date window and partition
        normalisation as for the entity read), so the result does not depend on
        entity run order or subset runs. Like the round-instance map it degrades
        to "unavailable" when bronze round_events cannot be scanned or lacks the
        score columns (tests that write one entity fixture only).
        """
        if self._round_numbering_status is not None:
            return
        if self.entity_name in ROUND_NUMBERING_EXCLUDED_ENTITIES:
            self._round_numbering_status = "not_applicable"
            return
        if self._relation_exists(ROUND_NUMBERING_ROUNDS_TABLE):
            self._round_numbering_status = "ready"
            return

        def unavailable(reason: str) -> None:
            self._round_numbering_status = "unavailable"
            self.stats["round_numbering"] = {"enabled": False, "reason": reason}
            logger.warning(
                "round numbering unavailable for %s (%s); round_num left as recorded",
                self.entity_name,
                reason,
            )

        bronze_path = self._normalize_path(self.config.get_bronze_table_path("round_events"))
        if not self._bronze_scan_available(bronze_path):
            unavailable("bronze_round_events_unavailable")
            return
        try:
            source_columns = self._get_source_columns(bronze_path)
        except Exception as exc:
            unavailable(f"bronze_round_events_unreadable:{exc}")
            return
        missing = [c for c in ROUND_NUMBERING_REQUIRED_COLUMNS if c not in source_columns]
        if missing:
            unavailable(f"bronze_round_events_missing_columns:{','.join(missing)}")
            return
        has_clans = all(c in source_columns for c in ROUND_NUMBERING_CLAN_COLUMNS)
        source_sql = _build_source_select_sql(
            bronze_path,
            source_columns,
            None,
            self._has_date_window(),
            self._match_date_start,
            self._match_date_end,
            "round_events",
        )
        rows = self.con.execute(build_source_rows_sql(source_sql, has_clans)).fetchall()
        counts = create_round_numbering_tables(self.con, numbering_by_map(rows))
        if self._ensure_round_instance_registry().ready:
            counts["merged_instance_rows"] = create_round_instances_table(
                self.con, round_instances.INSTANCES_TABLE
            )
        self._round_numbering_status = "ready"
        self.stats["round_numbering"] = {"enabled": True, **counts}
        logger.info("Built round-numbering tables from bronze round_events: %s", counts)

    def _has_affected_rounds(self) -> bool:
        """True when some round received a merged phantom or a dropped trailing round."""
        if not self._relation_exists(ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE):
            return False
        return bool(
            self.con.execute(f"SELECT COUNT(*) FROM {ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE}").fetchone()[0]
        )

    def _append_unplaced_row_ctes(self, ctes: List[str], current_relation: str, columns: Dict[str, str]) -> None:
        """CTE ``_round_numbering_unplaced``: ordinals of the start ticks the registry does not know.

        An unplaced row (``round_start_tick`` not in the registry, neutral flags from the
        round-instance filter) of a round that a phantom or trailing round was attached to
        gets an ordinal after every registry instance of that round, one per distinct start
        tick in start-tick order. Its post-round / aborted flag follows the dropped round it
        came from (applied in ``_round_renumbered``).
        """
        ctes.append(
            f"""_round_numbering_unplaced AS (
    SELECT
        match_id, map_partition, round_num, round_start_tick, backing_start_tick,
        CAST(last_ordinal + DENSE_RANK() OVER (
            PARTITION BY match_id, map_partition, round_num ORDER BY round_start_tick
        ) AS SMALLINT) AS new_ordinal
    FROM (
        SELECT DISTINCT
            src.match_id, src.map_partition, src.round_start_tick,
            _ar.round_num, _ar.last_ordinal, _ar.backing_start_tick
        FROM {current_relation} AS src
        LEFT JOIN {ROUND_NUMBERING_CORRECTION_TABLE} AS _rn
            ON src.match_id = _rn.match_id
           AND src.map_partition = _rn.map_partition
           AND src.round_num = _rn.old_round_num
        JOIN {ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE} AS _ar
            ON src.match_id = _ar.match_id
           AND src.map_partition = _ar.map_partition
           AND COALESCE(_rn.new_round_num, src.round_num) = _ar.round_num
        LEFT JOIN {ROUND_NUMBERING_INSTANCES_TABLE} AS _ni
            ON src.match_id = _ni.match_id
           AND src.map_partition = _ni.map_partition
           AND src.round_start_tick = _ni.round_start_tick
        WHERE src.round_start_tick IS NOT NULL AND _ni.round_start_tick IS NULL
    ) AS _unplaced_ticks
)"""
        )

    def _append_round_numbering_ctes(
        self,
        ctes: List[str],
        current_relation: str,
        source_table: str,
        current_columns: set[str],
    ) -> str:
        """Append the round-numbering CTE for this entity (after dedup).

        round_events is rebuilt round by round from the repaired map: dropped
        rows disappear, missing rounds are reconstructed, scores and winners
        follow the score progression, the recorded winner stays in
        ``winner_team_recorded``. Every other entity only has ``round_num``
        replaced through the correction table (rows of rounds without a
        round_events row keep their number). Rows of a phantom round start merged into
        the round that follows it become aborted instances and the instance ordinals of
        that round are recomputed (``_round_numbering_instances``).
        """
        columns = self._describe_relation_columns(source_table)
        if not {"match_id", "map_partition", "round_num"} <= set(columns):
            return current_relation
        self._ensure_round_numbering_tables()
        if self._round_numbering_status != "ready":
            return current_relation

        # The instance key of a round_events row is its own start tick.
        instance_columns = {
            "start_tick" if self.entity_name == "round_events" else "round_start_tick",
            "round_instance_ordinal",
            "is_aborted_instance",
        }
        if self.entity_name != "round_events":
            instance_columns.add("is_post_round")
        has_instances = instance_columns <= current_columns and self._relation_exists(
            ROUND_NUMBERING_INSTANCES_TABLE
        )

        if self.entity_name != "round_events":
            instance_replace = instance_join = ""
            if has_instances:
                instance_replace = """,
        COALESCE(_ni.new_ordinal, src.round_instance_ordinal) AS round_instance_ordinal,
        COALESCE(_ni.new_aborted, src.is_aborted_instance) AS is_aborted_instance,
        (src.is_post_round OR COALESCE(_ni.new_post_round, FALSE)) AS is_post_round"""
                instance_join = f"""
    LEFT JOIN {ROUND_NUMBERING_INSTANCES_TABLE} AS _ni
        ON src.match_id = _ni.match_id
       AND src.map_partition = _ni.map_partition
       AND src.round_start_tick = _ni.round_start_tick"""
            if has_instances and self._has_affected_rounds():
                self._append_unplaced_row_ctes(ctes, current_relation, columns)
                instance_replace = """,
        CAST(COALESCE(_ni.new_ordinal, _up.new_ordinal, src.round_instance_ordinal) AS SMALLINT)
            AS round_instance_ordinal,
        COALESCE(
            _ni.new_aborted,
            src.is_aborted_instance
            OR (_up.new_ordinal IS NOT NULL AND COALESCE(_rn.merged_phantom, FALSE)
                AND src.round_start_tick IS DISTINCT FROM _up.backing_start_tick)
        ) AS is_aborted_instance,
        (src.is_post_round OR COALESCE(_ni.new_post_round, FALSE)
            OR (_up.new_ordinal IS NOT NULL AND COALESCE(_rn.trailing_unfinished, FALSE))) AS is_post_round"""
                instance_join += """
    LEFT JOIN _round_numbering_unplaced AS _up
        ON src.match_id = _up.match_id
       AND src.map_partition = _up.map_partition
       AND src.round_start_tick = _up.round_start_tick
       AND COALESCE(_rn.new_round_num, src.round_num) = _up.round_num"""
            ctes.append(
                f"""_round_renumbered AS (
    SELECT src.* REPLACE (
        CAST(COALESCE(_rn.new_round_num, src.round_num) AS {columns['round_num']}) AS round_num{instance_replace}
    )
    FROM {current_relation} AS src
    LEFT JOIN {ROUND_NUMBERING_CORRECTION_TABLE} AS _rn
        ON src.match_id = _rn.match_id
       AND src.map_partition = _rn.map_partition
       AND src.round_num = _rn.old_round_num{instance_join}
)"""
            )
            return "_round_renumbered"

        def cast(expression: str, column: str) -> str:
            return f"CAST({expression} AS {columns[column]})"

        replaced = {
            "round_num": cast("r.round_num", "round_num"),
        }
        for column in ("ct_score", "t_score"):
            if column in columns:
                replaced[column] = cast(f"r.{column}", column)
        if "winner_team" in columns:
            replaced["winner_team"] = cast("r.winner_team", "winner_team")
        round_one_join = ""
        if "start_tick" in columns:
            # A reconstructed round 1 starts at the registry's decided round-1 instance (NULL
            # without one): the row that stands in for it is an empty restart row or a stale
            # row, whose start tick is not where round 1 started.
            if self._relation_exists(round_instances.INSTANCES_TABLE):
                start_expr = (
                    "CASE WHEN r.recorded THEN t.start_tick "
                    "WHEN r.round_num = 1 THEN _r1.round_start_tick "
                    "ELSE r.backing_start_tick END"
                )
                round_one_join = f"""
    LEFT JOIN {round_instances.INSTANCES_TABLE} AS _r1
        ON t.match_id = _r1.match_id
       AND t.map_partition = _r1.map_partition
       AND _r1.round_num = 1 AND _r1.is_decided"""
            else:
                start_expr = "CASE WHEN r.recorded THEN t.start_tick ELSE r.backing_start_tick END"
            replaced["start_tick"] = cast(start_expr, "start_tick")
        for column in ("end_tick", "round_end_reason", "objective", "event_id"):
            if column in columns:
                replaced[column] = f"CASE WHEN r.recorded THEN t.{column} END"
        if "round_instance_ordinal" in current_columns:
            # A reconstructed round has no instance of its own.
            replaced["round_instance_ordinal"] = (
                "CAST(CASE WHEN r.recorded THEN COALESCE(_ni.new_ordinal, t.round_instance_ordinal) "
                "ELSE 1 END AS SMALLINT)"
                if has_instances
                else "CAST(CASE WHEN r.recorded THEN t.round_instance_ordinal ELSE 1 END AS SMALLINT)"
            )
        if "is_aborted_instance" in current_columns:
            replaced["is_aborted_instance"] = "r.recorded AND t.is_aborted_instance"
        if "ct_clan_name" in columns and "t_clan_name" in columns:
            replaced["ct_clan_name"] = "CASE WHEN r.clan_swap THEN t.t_clan_name ELSE t.ct_clan_name END"
            replaced["t_clan_name"] = "CASE WHEN r.clan_swap THEN t.ct_clan_name ELSE t.t_clan_name END"
        replace_sql = ",\n        ".join(f"{expr} AS {name}" for name, expr in replaced.items())
        round_events_instance_join = (
            f"""
    LEFT JOIN {ROUND_NUMBERING_INSTANCES_TABLE} AS _ni
        ON t.match_id = _ni.match_id
       AND t.map_partition = _ni.map_partition
       AND t.start_tick = _ni.round_start_tick"""
            if has_instances
            else ""
        )
        recorded_winner = (
            "CASE WHEN r.recorded THEN t.winner_team ELSE r.recorded_winner_team END"
            if "winner_team" in columns
            else "CAST(NULL AS BIGINT)"
        )
        ctes.append(
            f"""_round_numbered AS (
    SELECT
        t.* REPLACE (
        {replace_sql}
        ),
        r.source_round_num AS source_round_num,
        {recorded_winner} AS winner_team_recorded,
        r.winner_source AS winner_source,
        m.map_incomplete AS map_incomplete,
        m.map_incomplete_reason AS map_incomplete_reason
    FROM {ROUND_NUMBERING_ROUNDS_TABLE} AS r
    JOIN {ROUND_NUMBERING_MAPS_TABLE} AS m
        ON r.match_id = m.match_id AND r.map_partition = m.map_partition
    JOIN {current_relation} AS t
        ON t.match_id = r.match_id
       AND t.map_partition = r.map_partition
       AND t.round_num = r.template_round_num{round_events_instance_join}{round_one_join}
    UNION ALL BY NAME
    SELECT
        src.*,
        CAST(NULL AS BIGINT) AS source_round_num,
        CAST(NULL AS BIGINT) AS winner_team_recorded,
        CAST(NULL AS VARCHAR) AS winner_source,
        COALESCE(m.map_incomplete, FALSE) AS map_incomplete,
        m.map_incomplete_reason AS map_incomplete_reason
    FROM {current_relation} AS src
    LEFT JOIN {ROUND_NUMBERING_MAPS_TABLE} AS m
        ON src.match_id = m.match_id AND src.map_partition = m.map_partition
    WHERE m.match_id IS NULL OR NOT m.usable
)"""
        )
        return "_round_numbered"

    def _use_chunked_execution(self) -> bool:
        return False

    def _fetch_scalar(self, sql: str) -> Any:
        return self.con.execute(sql).fetchone()[0]

    def _count_rows(self, sql: str) -> int:
        return int(self._fetch_scalar(f"SELECT COUNT(*) FROM ({sql}) AS _count_source"))

    def _schema_preview_table(self, sql: str) -> pa.Table:
        return self._materialize_arrow_result(
            self.con.execute(f"SELECT * FROM ({sql}) AS _preview_source LIMIT 0").arrow()
        )

    def _query_match_dates(self, sql: str) -> List[str]:
        rows = self.con.execute(
            f"""
SELECT DISTINCT CAST(match_date AS VARCHAR) AS match_date
FROM ({sql}) AS _match_dates
WHERE match_date IS NOT NULL
ORDER BY 1
"""
        ).fetchall()
        return [row[0] for row in rows if row and row[0]]

    def _should_collect_stats(self) -> bool:
        return bool(self.config.monitoring.track_metrics)

    def _normalize_type_name(self, type_name: Optional[str]) -> str:
        if type_name is None:
            return ""
        normalized = type_name.lower().strip()
        normalized = re.sub(r"\s+", "", normalized)
        replacements = {
            "int8": "bigint",
            "long": "bigint",
            "int4": "integer",
            "int": "integer",
            "int2": "smallint",
            "varchar": "string",
            "text": "string",
            "bool": "boolean",
            "timestamp_us": "timestamp",
            "timestamp_ms": "timestamp",
            "timestamp_ns": "timestamp",
            "timestamp_s": "timestamp",
        }
        return replacements.get(normalized, normalized)

    def _build_day_filter_sql(self, sql: str, day: str) -> str:
        return _build_day_filter_sql(sql, day)

    def _get_source_columns(self, bronze_path: str) -> List[str]:
        path_sql = self._sql_quote(bronze_path)
        rows = self.con.execute(
            f"DESCRIBE SELECT * FROM delta_scan('{path_sql}')"
        ).fetchall()
        return [row[0] for row in rows]

    def _build_date_window_where_sql(self) -> str:
        return _build_date_window_where_sql(
            self._match_date_start,
            self._match_date_end,
        )

    def _build_source_select_sql(self, bronze_path: str, source_columns: List[str]) -> str:
        return _build_source_select_sql(
            bronze_path,
            source_columns,
            self._get_source_projection_exprs(source_columns),
            self._has_date_window(),
            self._match_date_start,
            self._match_date_end,
            self.entity_name,
        )

    # ------------------------------------------------------------------
    # Bronze read
    # ------------------------------------------------------------------

    def read_bronze(self) -> str:
        """Read bronze Delta table via DuckDB ``delta_scan`` → register in DuckDB.

        Returns the DuckDB view name that subsequent SQL can SELECT from.

        NOTE: reads go through ``delta_scan`` (the DuckDB delta extension), NOT
        delta-rs. Read-retry therefore depends on ``delta_scan``'s httpfs retries
        (``http_retries`` etc., configured in duckdb_runner._configure_httpfs_resilience),
        which is why reads are intentionally NOT wrapped by retry_with_backoff.
        """
        bronze_path = self._normalize_path(self.config.get_bronze_table_path(self.entity_name))
        logger.info("Reading bronze Delta via DuckDB delta_scan: %s", bronze_path)
        source_columns = self._get_source_columns(bronze_path)
        source_sql = self._build_source_select_sql(bronze_path, source_columns)
        view_name = f"_bronze_{self.entity_name}"
        self.con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS {source_sql}")
        bronze_count = self._count_rows(f"SELECT * FROM {view_name}")

        self.stats["bronze_record_count"] = bronze_count
        if self._has_date_window():
            self.stats["match_date_start"] = self._match_date_start
            self.stats["match_date_end"] = self._match_date_end
        self.stats["steps_completed"].append("read_bronze")
        logger.info("Created bronze view '%s' with %d rows", view_name, bronze_count)
        return view_name

    # ------------------------------------------------------------------
    # SQL clause builders (used by _build_transform_sql)
    # ------------------------------------------------------------------

    def _get_pre_transform_dq_filter_exclusions(self) -> List[str]:
        return []

    def _build_dq_where(
        self,
        exclude_filter_names: Optional[List[str]] = None,
        include_filter_names: Optional[List[str]] = None,
    ) -> str:
        """Build SQL WHERE clause from config data_quality.filters."""
        dq_config = self.entity_config.data_quality or {}
        filters = dq_config.get("filters", [])
        if not filters:
            return ""
        excluded = set(exclude_filter_names or [])
        included = set(include_filter_names or []) if include_filter_names is not None else None
        clauses: List[str] = []
        for filter_def in filters:
            filter_name = filter_def.get("name")
            if filter_name in excluded:
                continue
            if included is not None and filter_name not in included:
                continue
            condition = filter_def.get("condition")
            if not condition:
                continue
            try:
                translated = spark_filter_to_sql(condition.strip())
            except ValueError as exc:
                filter_name = filter_def.get("name", "<unnamed>")
                raise ValueError(
                    f"Unsupported DuckDB data_quality filter for {self.entity_name}.{filter_name}: {condition}"
                ) from exc
            clauses.append(f"({translated})")
        return " AND ".join(clauses) if clauses else ""

    def _enforce_boundary_row_guard(self, source_relation: str) -> None:
        """Fail the run when a map loses too many boundary events.

        Called by ``_build_pre_transform_ctes`` with the relation an entity transform reads
        (a chunk, a day or the whole window, depending on the entity), before its rows are
        written. Counts, per map, the boundary events (``boundary_row_guard``) of live rounds
        that a DQ filter or the round-instance voiding removes, records them in
        ``stats["boundary_rows"]`` (a map is counted once, whatever number of times its rows
        are seen) and raises ``BoundaryRowGuardError`` above the configured threshold (or, for
        a map in ``accepted_maps``, above that entry's own limit).
        Entities without event-state columns are not checked.
        """
        columns = self._describe_relation_columns(source_relation)
        if not boundary_row_guard.applies(columns):
            return
        guard_config = boundary_row_guard.parse_config(self.config.data_quality.boundary_row_guard)

        ctes = [boundary_row_guard.source_cte(source_relation)]
        kept_relation = boundary_row_guard.SOURCE_CTE
        classified_relation: Optional[str] = None
        if round_instances.placement_for(self.entity_name) is not None:
            if self._ensure_round_instance_registry().ready:
                new_ctes, kept_relation, classified, reason = round_instances.build_filter_ctes(
                    self.entity_name, boundary_row_guard.SOURCE_CTE, columns
                )
                classified_relation = None if reason else (classified or None)
            else:
                new_ctes = [
                    round_instances.build_unavailable_cte(
                        self.entity_name, boundary_row_guard.SOURCE_CTE, columns
                    )
                ]
                kept_relation = "_round_instance"
            ctes.extend(new_ctes)
        else:
            ctes.append(
                f"_boundary_guard_flagged AS (SELECT *, FALSE AS is_aborted_instance, "
                f"FALSE AS is_post_round FROM {boundary_row_guard.SOURCE_CTE})"
            )
            kept_relation = "_boundary_guard_flagged"

        sql = boundary_row_guard.removed_events_sql(
            ctes,
            kept_relation,
            classified_relation,
            self._build_dq_where(exclude_filter_names=self._get_pre_transform_dq_filter_exclusions()),
            round_instances.VOIDED_PREDICATE_SQL,
        )
        for row in self.con.execute(sql).fetchall():
            self._boundary_row_maps[(row[0], row[1])] = row
        summary = boundary_row_guard.summarise(
            self.entity_name, self._boundary_row_maps.values(), guard_config
        )
        self.stats["boundary_rows"] = summary
        boundary_row_guard.enforce(summary)

    # Sentinel ``dedup_tiebreak`` term: expand to a deterministic fingerprint over the
    # full row content so that physical-duplicate rows sharing the partition key AND the
    # merge_sequence_by value resolve to a stable representative regardless of input
    # order. Volatile columns (ingestion timestamp) are excluded from the fingerprint.
    DEDUP_CONTENT_HASH_SENTINEL = "__deterministic_content_hash__"
    # Denylist of columns excluded from the content fingerprint.
    # INVARIANT: any run-varying column (load timestamp, ingest/batch UUID, file
    # name, processing date, etc.) that can differ between two runs over the *same*
    # source row MUST be added here. If such a column is left in the fingerprint the
    # md5 ordering becomes run-dependent and the dedup representative silently goes
    # nondeterministic again -- exactly the bug this sentinel exists to fix. Columns
    # that are functionally determined by the dedup partition key are safe to leave
    # in (they are constant across the tied rows, so they don't affect the ordering).
    _DEDUP_CONTENT_HASH_IGNORE_COLUMNS = ("ingest_date",)
    _DEDUP_NULL_MARKER_SQL = "chr(1)"
    # Sentinel ``dedup_tiebreak`` term for round rows: rows whose score
    # after the round is consistent with the round number sort first. ct_score and
    # t_score are the scores AFTER the round, so a consistent copy of round N has
    # ct_score + t_score = N. A row with a NULL score counts as inconsistent.
    DEDUP_ROUND_SCORE_SENTINEL = "__round_score_matches_round_num__"
    _DEDUP_ROUND_SCORE_COLUMNS = ("ct_score", "t_score", "round_num")

    def _build_dedup_qualify(self, available_columns: Optional[Iterable[str]] = None) -> str:
        """Build QUALIFY clause for deduplication using merge/deduplication keys.

        When ``dedup_tiebreak`` is configured, its terms are appended after
        ``merge_sequence_by`` so that rows sharing the same partition key AND the same
        merge_sequence_by value (a real tie) are resolved deterministically instead of by
        arbitrary input order. A term may be a raw SQL ORDER BY expression, or the
        ``DEDUP_CONTENT_HASH_SENTINEL`` which expands to a content fingerprint over
        ``available_columns`` (minus volatile columns).
        """
        keys = self.entity_config.deduplication_keys or self.entity_config.merge_keys
        seq_col = self.entity_config.merge_sequence_by or "tick"
        if not keys:
            return ""
        partition_by = ", ".join(keys)
        order_terms = [f"{seq_col} DESC"]
        for term in self.entity_config.dedup_tiebreak or []:
            if not term:
                continue
            if term == self.DEDUP_CONTENT_HASH_SENTINEL:
                expanded = self._build_dedup_content_hash_term(available_columns)
                if expanded:
                    order_terms.append(expanded)
            elif term == self.DEDUP_ROUND_SCORE_SENTINEL:
                order_terms.append(self._build_dedup_round_score_term(available_columns))
            else:
                order_terms.append(term)
        order_by = ", ".join(order_terms)
        return (
            f"ROW_NUMBER() OVER (PARTITION BY {partition_by} ORDER BY {order_by}) = 1"
        )

    def _build_dedup_round_score_term(
        self, available_columns: Optional[Iterable[str]]
    ) -> str:
        """Expand the round-score sentinel into an ORDER BY term (consistent rows first).

        Raises ``ValueError`` when ``available_columns`` is given and lacks a score
        column: silently dropping the rule would let an inconsistent copy of a round win.
        """
        if available_columns is not None:
            missing = [
                col for col in self._DEDUP_ROUND_SCORE_COLUMNS
                if col not in set(available_columns)
            ]
            if missing:
                raise ValueError(
                    f"dedup tiebreak {self.DEDUP_ROUND_SCORE_SENTINEL} for "
                    f"{self.entity_name} needs columns {missing}"
                )
        return "CASE WHEN ct_score + t_score = round_num THEN 0 ELSE 1 END ASC"

    def _build_dedup_content_hash_term(
        self, available_columns: Optional[Iterable[str]]
    ) -> str:
        """Expand the content-hash sentinel into a stable ORDER BY term.

        Builds ``md5(concat_ws('||', <per-column text>, ...)) DESC`` over every
        available column except the volatile ignore-list, giving a total, input-order-
        independent ordering of physical-duplicate rows. A NULL contributes a marker
        (``chr(1)``) instead of being skipped, because ``concat_ws`` alone skips NULLs
        and would give ``(NULL, 'x')`` and ``('x', NULL)`` the same fingerprint. Hashes
        of rows without NULLs are unchanged.

        Note: ``available_columns`` may include identity-applied ``*_hltv_id`` columns
        when dedup runs after identity resolution. That is safe: ``*_hltv_id`` is
        functionally determined by the dedup partition key (same player/team identity
        for every tied row sharing the key), so it is constant across the tied rows and
        therefore does not influence which representative wins.
        """
        if not available_columns:
            logger.warning(
                "dedup content-hash tiebreak requested for %s but no columns available; "
                "tiebreak skipped",
                self.entity_name,
            )
            return ""
        ignore = set(self._DEDUP_CONTENT_HASH_IGNORE_COLUMNS)
        # Sort for a deterministic concat order independent of the caller's set ordering.
        cols = sorted(col for col in available_columns if col not in ignore)
        if not cols:
            return ""
        cast_exprs = ", ".join(
            f"COALESCE(CAST({col} AS VARCHAR), {self._DEDUP_NULL_MARKER_SQL})" for col in cols
        )
        return f"md5(concat_ws('||', {cast_exprs})) DESC"

    def _build_enum_cols(self) -> Tuple[List[str], List[str]]:
        """Return (exclude_cols, new_select_expressions) for enum mappings.

        The *exclude_cols* list contains source column names that should be
        removed from ``*`` so they can be renamed or replaced.
        The *new_select_expressions* list contains SQL expressions to add.
        """
        enum_transforms = [
            t for t in (self.entity_config.transformations or [])
            if "enum_mappings" in t
        ]
        exclude: List[str] = []
        exprs: List[str] = []

        for transform in enum_transforms:
            for col in transform["enum_mappings"]:
                if "team" in col.lower():
                    # Rename pattern: col (INT) → col_id + col (STRING)
                    exclude.append(col)
                    exprs.append(f"{col} AS {col}_id")
                    exprs.append(
                        f"{build_case_when_sql(col, TEAM_MAP, 'Unknown')} AS {col}"
                    )
                elif col == "hit_group":
                    exprs.append(
                        f"{build_case_when_sql(col, HIT_GROUP_MAP, 'Unknown')} AS hit_group_name"
                    )
                elif col == "bomb_site_code":
                    exprs.append(
                        f"{build_case_when_sql(col, BOMB_SITE_MAP, 'Unknown')} AS bomb_site"
                    )
                elif col == "weapon_type":
                    exprs.append(
                        f"{build_case_when_sql(col, WEAPON_TYPE_MAP, 'Unknown')} AS weapon"
                    )
                elif col == "weapon_class":
                    exprs.append(
                        f"{build_case_when_sql(col, EQUIPMENT_CLASS_MAP, 'Unknown')} AS weapon_class_name"
                    )
                elif col == "grenade_type":
                    exprs.append(
                        f"{build_case_when_sql(col, WEAPON_TYPE_MAP, 'Unknown')} AS grenade_name"
                    )
                elif col == "item_class":
                    exprs.append(
                        f"{build_case_when_sql(col, EQUIPMENT_CLASS_MAP, 'Unknown')} AS equipment_class"
                    )
                elif col == "round_end_reason":
                    exprs.append(
                        f"{build_case_when_sql(col, ROUND_END_REASON_MAP, 'Unknown')} AS round_end_reason_name"
                    )
                else:
                    logger.warning("No enum mapping defined for column '%s' in DuckDB pipeline", col)

        return exclude, exprs

    def _build_calc_field_exprs(self) -> List[str]:
        """Return SQL expressions for calculated fields defined in config."""
        calc_transforms = [
            t for t in (self.entity_config.transformations or [])
            if "calculated_fields" in t
        ]
        exprs: List[str] = []
        for transform in calc_transforms:
            for field_def in transform.get("calculated_fields", []):
                field_name = field_def.get("field")
                expression = field_def.get("expression", "")
                sql = spark_expr_to_sql(expression)
                if sql is not None and field_name:
                    exprs.append(f"{sql} AS {field_name}")
                elif field_name:
                    logger.debug(
                        "Skipping when/otherwise calculated field '%s' — handle in entity subclass",
                        field_name,
                    )
        return exprs

    def set_authoritative_player_states_view(self, view_name: Optional[str]) -> None:
        self._authoritative_player_states_view_override = view_name
        self._authoritative_player_states_view_name = None
        self._authoritative_player_states_status = None

    def _is_steam_id_repair_enabled(self) -> bool:
        return bool(STEAM_ID_REPAIR_SPECS.get(self.entity_name))

    def _ensure_authoritative_player_states_view(self) -> Optional[str]:
        if self._authoritative_player_states_view_override:
            self._authoritative_player_states_status = {
                "enabled": True,
                "authoritative_source": self._authoritative_player_states_view_override,
                "authoritative_layer": self._steam_id_authority_layer,
                "authoritative_source_entity": self._get_steam_id_authority_entity_name(),
            }
            return self._authoritative_player_states_view_override

        if self._authoritative_player_states_view_name:
            return self._authoritative_player_states_view_name
        if self._authoritative_player_states_status and not self._authoritative_player_states_status.get("enabled", True):
            return None

        authority_entity = self._get_steam_id_authority_entity_name()
        authority_path = self._get_steam_id_authority_table_path()
        if authority_path is None:
            self._authoritative_player_states_status = {
                "enabled": False,
                "reason": f"authoritative_{authority_entity}_{self._steam_id_authority_layer}_path_unavailable",
                "authoritative_layer": self._steam_id_authority_layer,
                "authoritative_source_entity": authority_entity,
            }
            return None

        try:
            source_columns = self._get_source_columns(authority_path)
        except Exception as exc:
            self._authoritative_player_states_status = {
                "enabled": False,
                "reason": f"authoritative_{authority_entity}_unavailable:{exc}",
                "authoritative_layer": self._steam_id_authority_layer,
                "authoritative_source_entity": authority_entity,
            }
            return None

        projection_exprs = self._get_authoritative_projection_exprs(source_columns)
        projected_columns = {
            expr.rsplit(" AS ", 1)[1] if " AS " in expr else expr
            for expr in projection_exprs
        }
        missing = [column for column in AUTHORITATIVE_PLAYER_STATE_COLUMNS if column not in projected_columns]
        if missing:
            self._authoritative_player_states_status = {
                "enabled": False,
                "reason": f"authoritative_{authority_entity}_missing_columns:{','.join(missing)}",
                "authoritative_layer": self._steam_id_authority_layer,
                "authoritative_source_entity": authority_entity,
            }
            return None

        delta_table = self._get_authoritative_delta_table()
        partition_filters: List[Tuple[str, str, str]] = []
        if self._match_date_start is not None:
            partition_filters.append(("match_date", ">=", self._match_date_start))
        if self._match_date_end is not None:
            partition_filters.append(("match_date", "<=", self._match_date_end))

        arrow_columns = self._get_authoritative_arrow_columns(source_columns)
        raw_view_name = "_authoritative_player_states_raw"
        view_name = "_authoritative_player_states"
        try:
            self.con.unregister(raw_view_name)
        except Exception:
            pass
        self.con.register(
            raw_view_name,
            delta_table.to_pyarrow_table(
                partitions=partition_filters or None,
                columns=list(dict.fromkeys(arrow_columns)),
            ),
        )

        source_sql = self._build_authoritative_projection_sql(raw_view_name, source_columns)
        self.con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS {source_sql}")
        self._authoritative_player_states_view_name = view_name
        self._authoritative_player_states_status = {
            "enabled": True,
            "authoritative_source": authority_path,
            "authoritative_layer": self._steam_id_authority_layer,
            "authoritative_source_entity": authority_entity,
        }
        return view_name

    def _validate_schema(self, source_relation: str) -> Dict[str, Any]:
        entity_config = self.config.get_entity_config(self.entity_name)
        entity_schema = (entity_config.data_quality or {}).get("schema_validation", {})
        base_schema = self.config.data_quality.schema_validation or {}
        schema_config = {**base_schema, **entity_schema}

        if not schema_config.get("enabled", False):
            return {"enabled": False, "passed": True}

        describe_rows = self.con.execute(f"DESCRIBE SELECT * FROM {source_relation}").fetchall()
        actual_types = {
            row[0]: self._normalize_type_name(row[1])
            for row in describe_rows
            if row and len(row) >= 2 and row[0]
        }
        required_columns = list(schema_config.get("required_columns", []))
        type_checks = dict(schema_config.get("types", {}))
        missing_columns = [column for column in required_columns if column not in actual_types]
        type_mismatches = []
        for column_name, expected_type in type_checks.items():
            normalized_expected = self._normalize_type_name(expected_type)
            actual_type = actual_types.get(column_name)
            if actual_type is None:
                type_mismatches.append(
                    {"column": column_name, "expected": normalized_expected, "actual": None}
                )
            elif actual_type != normalized_expected:
                type_mismatches.append(
                    {"column": column_name, "expected": normalized_expected, "actual": actual_type}
                )

        passed = not missing_columns and not type_mismatches
        result = {
            "enabled": True,
            "passed": passed,
            "missing_columns": missing_columns,
            "type_mismatches": type_mismatches,
        }
        mode = schema_config.get("mode", "warn")
        if not passed and mode == "fail":
            raise ValueError(
                f"Schema validation failed for {self.entity_name}. Missing: {missing_columns}, type mismatches: {type_mismatches}"
            )
        if result["enabled"]:
            self.stats["schema_validation"] = result
            self.stats["steps_completed"].append("schema_validation")
        return result

    def _get_clan_cleaning_pairs(self) -> List[Tuple[str, str]]:
        player_columns = CLAN_CLEANING_PLAYER_COLUMNS.get(self.entity_name, [])
        clan_columns = CLAN_CLEANING_CLAN_COLUMNS.get(self.entity_name, [])
        return list(zip(player_columns, clan_columns))

    def _get_clan_cleaning_scope_columns(self) -> List[str]:
        clan_cfg = self.config.data_quality.clan_name_cleaning or {}
        return list(clan_cfg.get("scope_columns", []))

    def _normalize_clan_name_sql(self, expression: str) -> str:
        return (
            f"lower(trim(regexp_replace(CAST({expression} AS VARCHAR), '\\s+', ' ')))"
        )

    def _get_steam_id_authority_spec(self) -> Dict[str, Any]:
        return STEAM_ID_AUTHORITY_SOURCE_SPECS[self._steam_id_authority_source]

    def _get_steam_id_authority_entity_name(self) -> str:
        return self._get_steam_id_authority_spec()["entity_name"]

    def _get_steam_id_authority_table_path(self) -> Optional[str]:
        authority_entity = self._get_steam_id_authority_entity_name()
        if self._steam_id_authority_layer == "bronze":
            return self._normalize_path(self.config.get_bronze_table_path(authority_entity))

        silver_path = self.config.get_silver_table_path(authority_entity)
        if silver_path is None:
            return None
        return self._normalize_path(silver_path)

    def _get_authoritative_column_map(self) -> Dict[str, str]:
        return dict(self._get_steam_id_authority_spec()["column_map"])

    def _get_authoritative_arrow_columns(self, source_columns: List[str]) -> List[str]:
        column_map = self._get_authoritative_column_map()
        arrow_columns = [
            source_column
            for source_column in column_map.values()
            if source_column in source_columns
        ]
        match_date_source = column_map.get("match_date", "match_date")
        if match_date_source not in source_columns and "match_datetime" in source_columns:
            arrow_columns.append("match_datetime")
        return list(dict.fromkeys(arrow_columns))

    def _get_authoritative_projection_exprs(self, source_columns: List[str]) -> List[str]:
        column_map = self._get_authoritative_column_map()
        projection_exprs: List[str] = []
        for canonical_name in AUTHORITATIVE_PLAYER_STATE_COLUMNS:
            source_name = column_map[canonical_name]
            if source_name in source_columns:
                if canonical_name == "map_partition":
                    projection_exprs.append(
                        normalized_map_partition_projection_sql(
                            source_name,
                            canonical_name,
                        )
                    )
                elif source_name == canonical_name:
                    projection_exprs.append(canonical_name)
                else:
                    projection_exprs.append(f"{source_name} AS {canonical_name}")
            elif canonical_name == "match_date" and "match_datetime" in source_columns:
                projection_exprs.append("CAST(match_datetime AS DATE) AS match_date")
        return projection_exprs

    def _build_authoritative_projection_sql(
        self,
        source_relation: str,
        source_columns: List[str],
    ) -> str:
        select_body = ",\n        ".join(self._get_authoritative_projection_exprs(source_columns))
        return f"""
SELECT DISTINCT
        {select_body}
FROM {source_relation}
"""

    def _is_clan_cleaning_enabled(self) -> bool:
        clan_cfg = self.config.data_quality.clan_name_cleaning or {}
        return (
            bool(clan_cfg.get("enabled"))
            and bool(clan_cfg.get("auto_clean"))
            and not bool(clan_cfg.get("detection_only"))
            and bool(self._get_clan_cleaning_pairs())
        )

    def _build_pre_transform_ctes(self, source_table: str) -> Tuple[str, str]:
        self._enforce_boundary_row_guard(source_table)
        dq_where = self._build_dq_where(
            exclude_filter_names=self._get_pre_transform_dq_filter_exclusions()
        )

        where_clause = f"\n    WHERE {dq_where}" if dq_where else ""

        ctes = [
            f"""_base AS (
    SELECT * FROM {source_table}{where_clause}
)""",
        ]
        current_relation = "_base"
        source_column_types = self._describe_relation_columns(source_table)
        current_columns = set(source_column_types.keys())

        # Round-instance filter. Applied BEFORE dedup so rows of pre-live and
        # voided instances are gone before the dedup QUALIFY can collapse rows across
        # instances, and before clan cleaning so they do not vote in its majority.
        current_relation = self._append_round_instance_ctes(
            ctes,
            current_relation,
            current_columns,
            source_column_types,
        )

        if self._is_steam_id_repair_enabled():
            shared_authoritative = bool(self._shared_authoritative_relations)
            authoritative_view = None if shared_authoritative else self._ensure_authoritative_player_states_view()
            if not shared_authoritative and not authoritative_view:
                self.stats["steam_id_repair"] = {
                    "enabled": False,
                    "reason": (self._authoritative_player_states_status or {}).get(
                        "reason",
                        "authoritative_player_states_unavailable",
                    ),
                }
            else:
                collect_stats = self._should_collect_stats()
                repair_stats: Dict[str, Any] = {
                    "enabled": True,
                    "authoritative_source": (self._authoritative_player_states_status or {}).get(
                        "authoritative_source",
                        authoritative_view,
                    ),
                    "authoritative_layer": (self._authoritative_player_states_status or {}).get(
                        "authoritative_layer",
                        self._steam_id_authority_layer,
                    ),
                    "authoritative_source_entity": (self._authoritative_player_states_status or {}).get(
                        "authoritative_source_entity",
                        self._get_steam_id_authority_entity_name(),
                    ),
                    "key_columns": [
                        "match_id",
                        "map_partition",
                        "match_date",
                        "player_name",
                        "clan_name",
                    ],
                    "fields": {},
                }

                if shared_authoritative:
                    map_repair_relations = {
                        "map_lookup": self._shared_authoritative_relations["map_lookup"],
                        "window_lookup": self._shared_authoritative_relations["window_lookup"],
                    }
                else:
                    map_repair_relations = self._register_steam_id_map_repair_lookups(
                        authoritative_view
                    )
                    ctes.extend(
                        [
                            f"""_authoritative_player_states AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        match_date,
        player_name,
        clan_name,
        steam_id_64
    FROM {authoritative_view}
    WHERE match_id IS NOT NULL
      AND map_partition IS NOT NULL
      AND match_date IS NOT NULL
      AND player_name IS NOT NULL
      AND clan_name IS NOT NULL
      AND steam_id_64 IS NOT NULL
      AND steam_id_64 > 0
)""",
                        """_authoritative_full_key_counts AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        player_name,
        clan_name,
        COUNT(DISTINCT steam_id_64) AS _steam_id_candidate_count,
        MAX(steam_id_64) AS _authoritative_steam_id
    FROM _authoritative_player_states
    GROUP BY 1, 2, 3, 4, 5
)""",
                        """_authoritative_unique_lookup AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        player_name,
        clan_name,
        _authoritative_steam_id AS steam_id_64
    FROM _authoritative_full_key_counts
    WHERE _steam_id_candidate_count = 1
)""",
                        """_authoritative_ambiguous_lookup AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        player_name,
        clan_name,
        TRUE AS _authoritative_ambiguous
    FROM _authoritative_full_key_counts
    WHERE _steam_id_candidate_count <> 1
)""",
                        """_authoritative_name_steam_counts AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        player_name,
        COUNT(DISTINCT steam_id_64) AS _steam_candidate_count,
        MAX(steam_id_64) AS _resolved_steam_id
    FROM _authoritative_player_states
    GROUP BY 1, 2, 3, 4
)""",
                        """_authoritative_unique_name_steam AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        player_name,
        _resolved_steam_id AS steam_id_64
    FROM _authoritative_name_steam_counts
    WHERE _steam_candidate_count = 1
)""",
                        """_authoritative_ambiguous_name_steam AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        player_name,
        TRUE AS _name_steam_ambiguous
    FROM _authoritative_name_steam_counts
    WHERE _steam_candidate_count <> 1
)""",
                        ]
                    )

                for spec in STEAM_ID_REPAIR_SPECS.get(self.entity_name, []):
                    field_name = spec["field"]
                    name_col = spec["name_col"]
                    clan_col = spec.get("clan_col")
                    resolve_name_steam = bool(spec.get("resolve_steam_from_player_states"))
                    status_col = f"_steam_id_repair_status_{field_name}"

                    if field_name not in current_columns or name_col not in current_columns:
                        repair_stats["fields"][field_name] = {
                            "enabled": False,
                            "reason": "missing_required_columns",
                        }
                        continue
                    missing_key_columns = [column for column in STEAM_ID_REPAIR_KEY_COLUMNS if column not in current_columns]
                    if missing_key_columns:
                        repair_stats["fields"][field_name] = {
                            "enabled": False,
                            "reason": f"missing_key_columns:{','.join(missing_key_columns)}",
                        }
                        continue
                    if clan_col and clan_col not in current_columns:
                        repair_stats["fields"][field_name] = {
                            "enabled": False,
                            "reason": f"missing_clan_column:{clan_col}",
                        }
                        continue

                    relation_name = f"_steam_repair_{field_name}"
                    missing_key_checks = [
                        f"src.{field_name} IS NOT NULL",
                        "src.match_id IS NULL",
                        "src.map_partition IS NULL",
                        "src.match_date IS NULL",
                        f"src.{name_col} IS NULL",
                    ]
                    if clan_col:
                        if not resolve_name_steam:
                            missing_key_checks.append(f"src.{clan_col} IS NULL")
                    missing_key_expr = (
                        f"src.{field_name} IS NOT NULL AND ("
                        + " OR ".join(check.replace(f"src.{field_name} IS NOT NULL AND ", "") for check in missing_key_checks[1:])
                        + ")"
                    )
                    ambiguous_expr = "name_amb._name_steam_ambiguous = TRUE" if resolve_name_steam else "amb_lookup._authoritative_ambiguous = TRUE"
                    authoritative_select_expr = "lookup.steam_id_64"
                    lookup_join_sql = f"""
    LEFT JOIN {self._shared_authoritative_relations.get('unique_lookup', '_authoritative_unique_lookup')} AS lookup
        ON src.match_id = lookup.match_id
       AND src.map_partition = lookup.map_partition
       AND src.match_date = lookup.match_date
       AND src.{name_col} = lookup.player_name
       AND src.{clan_col} = lookup.clan_name"""
                    ambiguous_lookup_join_sql = f"""
    LEFT JOIN {self._shared_authoritative_relations.get('ambiguous_lookup', '_authoritative_ambiguous_lookup')} AS amb_lookup
        ON src.match_id = amb_lookup.match_id
       AND src.map_partition = amb_lookup.map_partition
       AND src.match_date = amb_lookup.match_date
       AND src.{name_col} = amb_lookup.player_name
       AND src.{clan_col} = amb_lookup.clan_name"""

                    name_lookup_join = ""
                    name_amb_join = ""
                    if resolve_name_steam:
                        name_lookup_join = f"""
    LEFT JOIN {self._shared_authoritative_relations.get('unique_name_steam', '_authoritative_unique_name_steam')} AS name_lookup
        ON src.match_id = name_lookup.match_id
       AND src.map_partition = name_lookup.map_partition
       AND src.match_date = name_lookup.match_date
       AND src.{name_col} = name_lookup.player_name"""
                        name_amb_join = f"""
    LEFT JOIN {self._shared_authoritative_relations.get('ambiguous_name_steam', '_authoritative_ambiguous_name_steam')} AS name_amb
        ON src.match_id = name_amb.match_id
       AND src.map_partition = name_amb.map_partition
       AND src.match_date = name_amb.match_date
       AND src.{name_col} = name_amb.player_name"""
                        authoritative_select_expr = "name_lookup.steam_id_64"
                        lookup_join_sql = ""
                        ambiguous_lookup_join_sql = ""
                    else:
                        pass

                    map_join_sql, map_expr = self._steam_id_map_repair_join_sql(
                        field_name,
                        map_repair_relations["map_lookup"],
                        map_repair_relations["window_lookup"],
                    )

                    ctes.append(
                        f"""{relation_name} AS (
    SELECT
        src.* EXCLUDE ({field_name}),
        CASE
            WHEN {authoritative_select_expr} IS NOT NULL THEN {authoritative_select_expr}
            ELSE COALESCE({map_expr}, src.{field_name})
        END AS {field_name},
        CASE
            WHEN src.{field_name} IS NULL THEN 'not_applicable'
            WHEN {authoritative_select_expr} IS NULL AND {map_expr} IS NOT NULL THEN 'repaired_by_map'
            WHEN {missing_key_expr} THEN 'skipped_missing_key'
            WHEN ({ambiguous_expr}) THEN 'skipped_ambiguous'
            WHEN {authoritative_select_expr} IS NOT NULL AND {authoritative_select_expr} = src.{field_name} THEN 'matched'
            WHEN {authoritative_select_expr} IS NOT NULL THEN 'repaired'
            ELSE 'unmatched'
        END AS {status_col}
    FROM {current_relation} AS src{name_lookup_join}{name_amb_join}{lookup_join_sql}{ambiguous_lookup_join_sql}
    {map_join_sql}
)"""
                    )
                    current_relation = relation_name
                    current_columns.add(status_col)

                    field_stats: Dict[str, Any] = {"enabled": True}
                    if collect_stats:
                        cte_sql = "WITH\n" + ",\n".join(ctes)
                        stats_sql = f"""
{cte_sql}
SELECT
    SUM(CASE WHEN {status_col} <> 'not_applicable' THEN 1 ELSE 0 END) AS rows_evaluated,
    SUM(CASE WHEN {status_col} = 'repaired' THEN 1 ELSE 0 END) AS rows_repaired,
    SUM(CASE WHEN {status_col} = 'matched' THEN 1 ELSE 0 END) AS rows_already_correct,
    SUM(CASE WHEN {status_col} = 'unmatched' THEN 1 ELSE 0 END) AS rows_unmatched,
    SUM(CASE WHEN {status_col} = 'skipped_missing_key' THEN 1 ELSE 0 END) AS skipped_missing_key,
    SUM(CASE WHEN {status_col} = 'skipped_ambiguous' THEN 1 ELSE 0 END) AS skipped_ambiguous,
    SUM(CASE WHEN {status_col} = 'repaired_by_map' THEN 1 ELSE 0 END) AS rows_repaired_by_map
FROM {current_relation}
"""
                        stats_row = self.con.execute(stats_sql).fetchone()
                        field_stats.update(
                            {
                                "rows_evaluated": int(stats_row[0] or 0),
                                "rows_repaired": int(stats_row[1] or 0),
                                "rows_already_correct": int(stats_row[2] or 0),
                                "rows_unmatched": int(stats_row[3] or 0),
                                "skipped_missing_key": int(stats_row[4] or 0),
                                "skipped_ambiguous": int(stats_row[5] or 0),
                                "rows_repaired_by_map": int(stats_row[6] or 0),
                            }
                        )
                    repair_stats["fields"][field_name] = field_stats

                self.stats["steam_id_repair"] = repair_stats
                self.stats["steps_completed"].append("steam_id_repair")

        current_relation = self._append_identity_resolution_ctes(
            ctes,
            current_relation,
            current_columns,
        )

        dedup_qualify = self._build_dedup_qualify(current_columns)
        qualify_clause = f"\n    QUALIFY {dedup_qualify}" if dedup_qualify else ""
        ctes.append(
            f"""_deduped AS (
    SELECT * FROM {current_relation}{qualify_clause}
)"""
        )
        current_relation = "_deduped"

        # Renumber rounds from the score progression (all entities
        # with round_num). Placed after dedup: the correction table is derived
        # from the deduplicated bronze round rows.
        current_relation = self._append_round_numbering_ctes(
            ctes, current_relation, source_table, current_columns
        )

        current_relation = self._append_team_stamp_ctes(ctes, current_relation, current_columns)

        if self._is_clan_cleaning_enabled():
            scope_columns = self._get_clan_cleaning_scope_columns()
            if self._shared_clan_relations:
                for idx, relation_info in enumerate(self._shared_clan_relations):
                    cleaned_relation = f"_clan_cleaned_{idx}"
                    apply_sql = self._clan_relabel_apply_sql(
                        current_relation,
                        relation_info["relation_name"],
                        relation_info["pairs"],
                        scope_columns,
                    )
                    ctes.append(f"{cleaned_relation} AS (\n    {apply_sql}\n)")
                    current_relation = cleaned_relation
            elif self._ensure_clan_majority_registry().covers(self.entity_name):
                # Per-chunk path with the pooled registry: no vote of its own.
                ctes.append(
                    f"_clan_cleaned_0 AS (\n    "
                    + self._clan_relabel_apply_sql(
                        current_relation,
                        clan_majority.MAJORITY_TABLE,
                        self._get_clan_cleaning_pairs(),
                        scope_columns,
                    )
                    + "\n)"
                )
                current_relation = "_clan_cleaned_0"
            else:
                pairs = self._get_clan_cleaning_pairs()
                counts_sql = self._clan_relabel_counts_sql(current_relation, pairs, scope_columns)
                keys_sql = self._clan_relabel_keys_sql("_clan_counts", scope_columns)
                apply_sql = self._clan_relabel_apply_sql(
                    current_relation, "_majority_clans", pairs, scope_columns
                )
                ctes.append(f"_clan_counts AS (\n    {counts_sql}\n)")
                ctes.append(f"_majority_clans AS (\n    {keys_sql}\n)")
                ctes.append(f"_clan_cleaned_0 AS (\n    {apply_sql}\n)")
                current_relation = "_clan_cleaned_0"

        self._current_transform_columns = set(current_columns)
        return "WITH\n" + ",\n".join(ctes), current_relation

    def _append_team_stamp_ctes(
        self,
        ctes: List[str],
        current_relation: str,
        current_columns: set[str],
    ) -> str:
        """Team stamping, after round numbering: see ``team_stamping``."""
        if not team_stamping.applies(self.entity_name, current_columns):
            return current_relation
        alias_map_available = (
            self._identity_resolution_applies_to_entity()
            and self._relation_exists(TEAM_IDENTITY_MAP_TABLE)
            and {"match_id", "map_partition"} <= current_columns
        )
        collect_stats = self._should_collect_stats()
        side_evidence = self._ensure_team_side_evidence()
        team_ctes, final_relation = team_stamping.build_ctes(
            current_relation,
            current_columns,
            self._normalize_clan_name_sql,
            alias_map_available,
            collect_stats,
            side_evidence_available=side_evidence.ready,
        )
        ctes.extend(team_ctes)
        if alias_map_available:
            identity_stats = self.stats.get("identity_resolution")
            if isinstance(identity_stats, dict):
                identity_stats["team_state_canonical_fields"] = True
        if collect_stats:
            self._record_team_stamp_stats(team_stamping.statistics_sql(ctes))
        return final_relation

    def _record_team_stamp_stats(self, stats_sql: str) -> None:
        """Per-map counts in ``stats["team_stamp"]`` (maps keyed ``match_id:map_partition``)."""
        summary = self.stats.setdefault("team_stamp", {"maps": {}})
        maps: Dict[str, Dict[str, Any]] = summary["maps"]
        for match_id, map_partition, restamped, off_schedule, no_evidence, resolved in self.con.execute(
            stats_sql
        ).fetchall():
            maps[f"{match_id}:{map_partition}"] = {
                "rows_restamped": int(restamped or 0),
                "rounds_off_schedule": int(off_schedule or 0),
                "rounds_without_player_evidence": int(no_evidence or 0),
                "slots_resolved": bool(resolved),
            }
        summary["maps_with_restamps"] = sum(1 for e in maps.values() if e["rows_restamped"])
        summary["rows_restamped"] = sum(e["rows_restamped"] for e in maps.values())
        summary["maps_without_slots"] = sum(1 for e in maps.values() if not e["slots_resolved"])

    def _describe_relation_columns(self, relation: str) -> Dict[str, str]:
        rows = self.con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
        return {
            row[0]: self._normalize_type_name(row[1])
            for row in rows
            if row and len(row) >= 2 and row[0]
        }

    # ------------------------------------------------------------------
    # Main SQL builder (override in subclasses for entity-specific logic)
    # ------------------------------------------------------------------

    def _build_transform_sql(self, source_table: str) -> str:
        """Build the complete transformation SQL for this entity.

        Subclasses with MAP transforms, multi-table splits, or complex
        expressions should override this method entirely.
        """
        exclude_cols, enum_exprs = self._build_enum_cols()
        calc_exprs = self._build_calc_field_exprs()
        pre_transform_ctes, source_relation = self._build_pre_transform_ctes(source_table)

        exclude_clause = self._build_select_exclude_clause(exclude_cols)

        all_additional = enum_exprs + calc_exprs
        if all_additional:
            additional_sql = ",\n        ".join(all_additional)
            select_body = f"{exclude_clause},\n        {additional_sql}"
        else:
            select_body = exclude_clause

        return f"""
{pre_transform_ctes},
_transformed AS (
    SELECT
        {select_body}
    FROM {source_relation}
)
SELECT
    *
FROM _transformed
"""

    def _resolve_output_path(
        self,
        entity_name: Optional[str] = None,
        output_path: Optional[str] = None,
    ) -> str:
        return self._require_lake_settings_for(
            _resolve_output_path(
                self.config,
                self.entity_name,
                entity_name=entity_name,
                output_path=output_path,
            )
        )

    def _write_query_to_delta(
        self,
        sql: str,
        entity_name: Optional[str] = None,
        output_path: Optional[str] = None,
        merge_keys_override: Optional[List[str]] = None,
    ) -> None:
        from deltalake import DeltaTable

        from .delta_snapshots import table_exists as snapshot_table_exists, write_deltalake

        # Wrap the idempotent (match_date partition-OVERWRITE) delta-rs
        # writes with bounded retry/backoff. Happy path is an identical
        # pass-through; a transient S3/commit blip is retried, a permanent error
        # (e.g. SchemaMismatchError) propagates. Reads/merges are left unwrapped.
        write_deltalake = retry_with_backoff()(write_deltalake)

        ename = entity_name or self.entity_name
        silver_path = self._resolve_output_path(entity_name=ename, output_path=output_path)
        storage_opts = self._get_storage_options()
        partition_cols = self.entity_config.partition_columns or []
        merge_keys = merge_keys_override or self.entity_config.merge_keys
        table_exists = snapshot_table_exists(silver_path, storage_options=storage_opts)

        if self._has_date_window():
            touched_dates = self._query_match_dates(sql)
            if not touched_dates:
                logger.info("Skipping date-window write for %s: no match_date values in batch", ename)
                return

            write_mode = self._resolve_date_batch_write_mode()
            if not table_exists:
                logger.info("Writing %s window to %s", ename, silver_path)
                write_deltalake(
                    silver_path,
                    self.con.execute(sql).arrow(),
                    mode="overwrite",
                    partition_by=partition_cols if partition_cols else None,
                    storage_options=storage_opts,
                    schema_mode="merge",
                )
            elif write_mode == "whole_window":
                logger.info("Overwriting %s match_date window %s", silver_path, touched_dates)
                write_deltalake(
                    silver_path,
                    self.con.execute(sql).arrow(),
                    mode="overwrite",
                    partition_by=partition_cols if partition_cols else None,
                    storage_options=storage_opts,
                    schema_mode="merge",
                    predicate=self._build_match_date_predicate(touched_dates),
                )
            else:
                for day in touched_dates:
                    day_sql = self._build_day_filter_sql(sql, day)
                    logger.info("Overwriting %s match_date=%s", silver_path, day)
                    write_deltalake(
                        silver_path,
                        self.con.execute(day_sql).arrow(),
                        mode="overwrite",
                        partition_by=partition_cols if partition_cols else None,
                        storage_options=storage_opts,
                        schema_mode="merge",
                        predicate=self._build_match_date_predicate([day]),
                    )

            self.stats["steps_completed"].append("write_silver")
            return

        if merge_keys and table_exists:
            logger.info("Merging %s into %s", ename, silver_path)
            predicate = " AND ".join([f"target.{k} = source.{k}" for k in merge_keys])
            dt = DeltaTable(silver_path, storage_options=storage_opts)
            (
                dt.merge(
                    self.con.execute(sql).arrow(),
                    predicate=predicate,
                    source_alias="source",
                    target_alias="target",
                    post_commithook_properties=writer_post_commit_properties(),
                )
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute()
            )
        else:
            logger.info("Writing %s to %s", ename, silver_path)
            write_deltalake(
                silver_path,
                self.con.execute(sql).arrow(),
                mode="overwrite",
                partition_by=partition_cols if partition_cols else None,
                storage_options=storage_opts,
                schema_mode="merge",
            )

        self.stats["steps_completed"].append("write_silver")

    def _run_single_sql(
        self,
        sql: str,
        write_output: bool,
        output_path: Optional[str],
        entity_name: Optional[str] = None,
        merge_keys_override: Optional[List[str]] = None,
    ) -> pa.Table:
        silver_count = self._count_rows(sql)
        self.stats["silver_record_count"] = silver_count
        self.stats["steps_completed"].append("transform")
        logger.info(
            "Transformed %d → %d rows",
            self.stats.get("bronze_record_count", "?"),
            silver_count,
        )

        preview_table = self._schema_preview_table(sql)
        if write_output and silver_count > 0:
            self._write_query_to_delta(
                sql,
                entity_name=entity_name,
                output_path=output_path,
                merge_keys_override=merge_keys_override,
            )
        return preview_table

    def _get_chunk_specs(self, source_view: str) -> List[Tuple[str, str]]:
        rows = self.con.execute(
            f"""
SELECT DISTINCT
    CAST(match_date AS VARCHAR) AS match_date,
    CAST(match_id AS VARCHAR) AS match_id
FROM {source_view}
WHERE match_date IS NOT NULL
  AND match_id IS NOT NULL
ORDER BY 1, 2
"""
        ).fetchall()
        return [(row[0], row[1]) for row in rows]

    def _run_chunked(
        self,
        source_view: str,
        write_output: bool,
        output_path: Optional[str],
    ) -> pa.Table:
        chunk_specs = self._get_chunk_specs(source_view)
        self.stats["chunks_processed"] = len(chunk_specs)
        self.stats["silver_record_count"] = 0

        if not chunk_specs:
            sql = self._build_transform_sql(source_view)
            return self._schema_preview_table(sql)

        preview_table: Optional[pa.Table] = None
        buffered_tables: List[pa.Table] = []
        buffered_day: Optional[str] = None
        write_mode = (
            self._resolve_date_batch_write_mode()
            if write_output and self._has_date_window()
            else None
        )

        def flush_buffered_chunks() -> None:
            nonlocal buffered_tables, buffered_day
            if not write_output or not buffered_tables:
                return
            buffered_output = self._concat_arrow_tables(buffered_tables)
            self._write_arrow_to_delta(buffered_output, output_path=output_path)
            buffered_tables = []
            buffered_day = None

        for match_date_value, match_id_value in chunk_specs:
            chunk_source = (
                f"(SELECT * FROM {source_view} "
                # Bare match_date (no CAST) so this per-chunk read partition-prunes
                # to one day instead of HEAD-storming every partition.
                f"WHERE match_date = '{self._sql_quote(match_date_value)}' "
                f"AND CAST(match_id AS VARCHAR) = '{self._sql_quote(match_id_value)}') AS _chunk_source"
            )
            sql = self._build_transform_sql(chunk_source)
            try:
                chunk_table = self._materialize_arrow_result(self.con.execute(sql).arrow())
                silver_count = chunk_table.num_rows
                self.stats["silver_record_count"] += silver_count
                if preview_table is None:
                    preview_table = chunk_table.slice(0, 0)
                if write_output and silver_count > 0:
                    if write_mode == "by_day":
                        if buffered_day is not None and match_date_value != buffered_day:
                            flush_buffered_chunks()
                        buffered_tables.append(chunk_table)
                        buffered_day = match_date_value
                    elif write_mode == "whole_window":
                        buffered_tables.append(chunk_table)
                    else:
                        self._write_arrow_to_delta(chunk_table, output_path=output_path)
            except Exception as exc:
                chunk_id = f"match_date={match_date_value}, match_id={match_id_value}"
                self.stats["errors"].append(f"{chunk_id}: {exc}")
                raise RuntimeError(
                    f"DuckDB chunk failed for {self.entity_name} ({chunk_id}): {exc}"
                ) from exc

        flush_buffered_chunks()
        self.stats["steps_completed"].append("transform")
        return preview_table or self._schema_preview_table(self._build_transform_sql(source_view))

    # ------------------------------------------------------------------
    # Delta write
    # ------------------------------------------------------------------

    def write_silver(
        self,
        arrow_table: pa.Table,
        entity_name: Optional[str] = None,
        output_path: Optional[str] = None,
    ) -> None:
        """Write an Arrow table to the silver Delta location.

        Uses merge (upsert) when merge_keys are configured and the table
        already exists; falls back to overwrite on initial write.

        Args:
            arrow_table: Data to write.
            entity_name: Override entity name for path resolution.
            output_path: Explicit output base path (overrides config).
        """
        from deltalake import DeltaTable

        from .delta_snapshots import table_exists as snapshot_table_exists, write_deltalake

        # Bounded retry/backoff around the idempotent partition-OVERWRITE
        # delta-rs writes (identical pass-through on success; permanent errors
        # propagate). The merge/upsert path and is_deltatable read are left as-is.
        write_deltalake = retry_with_backoff()(write_deltalake)

        ename = entity_name or self.entity_name
        storage_opts = self._get_storage_options()

        if output_path:
            silver_path = self._require_lake_settings_for(
                self._normalize_path(output_path.rstrip("/") + f"/{ename}/")
            )
        else:
            configured = self.config.get_silver_table_path(ename)
            if not configured:
                raise ValueError(
                    f"No silver_base_path configured and no output_path given for {ename}"
                )
            silver_path = self._require_lake_settings_for(self._normalize_path(configured))

        merge_keys = self.entity_config.merge_keys
        partition_cols = self.entity_config.partition_columns or []
        table_exists = snapshot_table_exists(silver_path, storage_options=storage_opts)

        if arrow_table.num_rows == 0 and self._has_date_window():
            logger.info(
                "Skipping date-window write for %s: no rows matched %s → %s",
                ename,
                self._match_date_start or "earliest",
                self._match_date_end or "latest",
            )
            return

        if self._has_date_window():
            touched_dates = self._collect_match_dates(arrow_table)
            if not touched_dates:
                logger.info("Skipping date-window write for %s: no match_date values in batch", ename)
                return

            write_mode = self._resolve_date_batch_write_mode()
            if not table_exists:
                logger.info("Writing %d rows to %s", arrow_table.num_rows, silver_path)
                write_deltalake(
                    silver_path,
                    arrow_table,
                    mode="overwrite",
                    partition_by=partition_cols if partition_cols else None,
                    storage_options=storage_opts,
                    schema_mode="merge",
                )
            elif write_mode == "whole_window":
                logger.info(
                    "Overwriting %s match_date window %s",
                    silver_path,
                    touched_dates,
                )
                write_deltalake(
                    silver_path,
                    arrow_table,
                    mode="overwrite",
                    partition_by=partition_cols if partition_cols else None,
                    storage_options=storage_opts,
                    schema_mode="merge",
                    predicate=self._build_match_date_predicate(touched_dates),
                )
            else:
                for day in touched_dates:
                    day_table = self._filter_table_for_day(arrow_table, day)
                    logger.info(
                        "Overwriting %s match_date=%s (%d rows)",
                        silver_path,
                        day,
                        day_table.num_rows,
                    )
                    write_deltalake(
                        silver_path,
                        day_table,
                        mode="overwrite",
                        partition_by=partition_cols if partition_cols else None,
                        storage_options=storage_opts,
                        schema_mode="merge",
                        predicate=self._build_match_date_predicate([day]),
                    )

            self.stats["steps_completed"].append("write_silver")
            return

        if merge_keys and table_exists:
            logger.info("Merging %d rows into %s", len(arrow_table), silver_path)
            predicate = " AND ".join(
                [f"target.{k} = source.{k}" for k in merge_keys]
            )
            dt = DeltaTable(silver_path, storage_options=storage_opts)
            (
                dt.merge(
                    arrow_table,
                    predicate=predicate,
                    source_alias="source",
                    target_alias="target",
                    post_commithook_properties=writer_post_commit_properties(),
                )
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute()
            )
        else:
            logger.info("Writing %d rows to %s", len(arrow_table), silver_path)
            write_deltalake(
                silver_path,
                arrow_table,
                mode="overwrite",
                partition_by=partition_cols if partition_cols else None,
                storage_options=storage_opts,
                schema_mode="merge",
            )

        self.stats["steps_completed"].append("write_silver")

    def _write_arrow_to_delta(
        self,
        arrow_table: pa.Table,
        entity_name: Optional[str] = None,
        output_path: Optional[str] = None,
    ) -> None:
        """Backward-compatible wrapper for Arrow-table writes."""
        self.write_silver(
            arrow_table=arrow_table,
            entity_name=entity_name,
            output_path=output_path,
        )

    # ------------------------------------------------------------------
    # Main run method
    # ------------------------------------------------------------------

    def run(
        self,
        write_output: bool = True,
        output_path: Optional[str] = None,
    ) -> pa.Table:
        """Execute the pipeline using DuckDB-native scan and streamed writes."""
        t0 = time.time()
        logger.info("=" * 60)
        logger.info("DuckDB pipeline: %s", self.entity_name)
        logger.info("=" * 60)

        try:
            view_name = self.read_bronze()
            self._validate_schema(view_name)
            sql = self._build_transform_sql(view_name)
            logger.debug("Transform SQL for %s:\n%s", self.entity_name, sql)

            if self._use_chunked_execution():
                result = self._run_chunked(
                    source_view=view_name,
                    write_output=write_output,
                    output_path=output_path,
                )
            else:
                result = self._run_single_sql(
                    sql=sql,
                    write_output=write_output,
                    output_path=output_path,
                )

            logger.info(
                "Transformed %d → %d rows",
                self.stats.get("bronze_record_count", "?"),
                self.stats.get("silver_record_count", 0),
            )
            self.stats["duration_seconds"] = time.time() - t0
            return result

        except Exception as exc:
            logger.error("DuckDB pipeline failed for %s: %s", self.entity_name, exc)
            self.stats["errors"].append(str(exc))
            raise

    def get_statistics(self) -> Dict[str, Any]:
        return self.stats
