from pathlib import Path
from datetime import date
import re
import sys

import dataclasses

import duckdb
import pyarrow as pa
import pytest
from fake_lake_settings import FAKE_LAKE_ENVIRONMENT, fake_lake_settings

from silver.pipeline.config_loader import load_config
from silver.pipeline import duckdb_runner as duckdb_runner_module
from silver.pipeline import local_runner as local_runner_module
from silver.pipeline.duckdb_base_pipeline import (
    AUTHORITATIVE_PLAYER_STATE_COLUMNS,
    DuckDBBaseEntityPipeline,
)
from silver.pipeline.duckdb_entity_pipelines import (
    BombEventsDuckDBPipeline,
    DamageEventsDuckDBPipeline,
    DUCKDB_PIPELINE_REGISTRY,
    EconomyEventsDuckDBPipeline,
    EventIndexDuckDBPipeline,
    EventStateAvailabilityDuckDBPipeline,
    KillEventsDuckDBPipeline,
    MatchMetadataDuckDBPipeline,
    PlayerEventStatesDuckDBPipeline,
    PlayerStatesDuckDBPipeline,
    TeamEventStatesDuckDBPipeline,
    TeamStatesDuckDBPipeline,
    WeaponFireEventsDuckDBPipeline,
    _ArrowDayChunkedEntityPipeline,
)
from silver.pipeline.duckdb_partition_normalization import (
    normalized_map_partition_projection_sql,
)
from silver.pipeline.duckdb_type_helpers import (
    spark_filter_to_sql,
)
from silver.pipeline.map_name_repair import (
    MAP_NAME_REPAIR_REFERENCE_TABLE,
)
from silver.pipeline.identity_resolution import (
    register_identity_map_tables,
)
from silver.pipeline.local_runner import build_argument_parser

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


class RecordingChunkedWritePipeline(DuckDBBaseEntityPipeline):
    def __init__(self, con, config, match_date_start="2026-04-11", match_date_end="2026-04-12"):
        super().__init__(
            con,
            config,
            "player_states",
            match_date_start=match_date_start,
            match_date_end=match_date_end,
        )
        self.recorded_writes = []

    def _use_chunked_execution(self) -> bool:
        return True

    def _build_transform_sql(self, source_table: str) -> str:
        return f"SELECT match_date, match_id, chunk_value FROM {source_table}"

    def _write_arrow_to_delta(
        self,
        arrow_table,
        entity_name=None,
        output_path=None,
    ) -> None:
        self.recorded_writes.append(
            {
                "rows": arrow_table.num_rows,
                "match_dates": self._collect_match_dates(arrow_table),
                "match_ids": sorted(set(arrow_table.column("match_id").to_pylist())),
                "chunk_values": arrow_table.column("chunk_value").to_pylist(),
            }
        )


class RecordingBombSplitPipeline(BombEventsDuckDBPipeline):
    def __init__(self, con, config):
        super().__init__(con, config)
        self.recorded_tables = {}

    def read_bronze(self):
        return "bomb_source"

    def _write_query_to_delta(self, query, entity_name=None, output_path=None):
        self.recorded_tables[entity_name] = self.con.execute(query).fetch_arrow_table()

    def _write_split_table(self, arrow, table_name, output_path):
        self.recorded_tables[table_name] = arrow


def _sql_int(value, type_name="INT"):
    return f"NULL::{type_name}" if value is None else f"{value}::{type_name}"


def _create_damage_events_source(con, rows, view_name="damage_source"):
    selects = []
    for row in rows:
        selects.append(
            f"""
SELECT
    {_sql_int(row.get("tick"), "BIGINT")} AS tick,
    {_sql_int(row.get("match_id", 303), "BIGINT")} AS match_id,
    {_sql_int(row.get("map_partition", 1), "BIGINT")} AS map_partition,
    DATE '{row.get("match_date", "2026-04-13")}' AS match_date,
    {_sql_int(row.get("round_num", 1), "INT")} AS round_num,
    {_sql_int(row.get("round_start_count", 1), "INT")} AS round_start_count,
    {_sql_int(row.get("round_start_tick", 0), "INT")} AS round_start_tick,
    {row.get("game_time", 10.0)}::DOUBLE AS game_time,
    {row.get("is_bomb_planted", False)}::BOOLEAN AS is_bomb_planted,
    {_sql_int(row.get("attacker_steam_id", 76561198020000000), "BIGINT")} AS attacker_steam_id,
    'attacker' AS attacker_name,
    'ClanA' AS attacker_clan_name,
    {_sql_int(row.get("attacker_team", 2), "INT")} AS attacker_team,
    {_sql_int(row.get("victim_steam_id", 76561198009999999), "BIGINT")} AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    {_sql_int(row.get("victim_team", 3), "INT")} AS victim_team,
    {_sql_int(row.get("weapon_type", 303), "INT")} AS weapon_type,
    {_sql_int(row.get("weapon_class", 4), "INT")} AS weapon_class,
    {_sql_int(row.get("hit_group", 1), "INT")} AS hit_group,
    {_sql_int(row.get("health_damage"), "INT")} AS health_damage,
    {_sql_int(row.get("armor_damage", 0), "INT")} AS armor_damage,
    {_sql_int(row.get("health_remaining"), "INT")} AS health_remaining,
    {_sql_int(row.get("armor_remaining", 100), "INT")} AS armor_remaining,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260413::INT AS match_date_key,
    TIMESTAMP '2026-04-13 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-14' AS ingest_date
""".strip()
        )
    con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS " + "\nUNION ALL\n".join(selects))


class FakeDeltaTable:
    def __init__(self, arrow_table):
        self._arrow_table = arrow_table
        self.calls = []

    def schema(self):
        return type(
            "FakeSchema",
            (),
            {
                "fields": [
                    type("FakeField", (), {"name": name})()
                    for name in self._arrow_table.column_names
                ]
            },
        )()

    def to_pyarrow_table(self, partitions=None, columns=None, filters=None):
        self.calls.append(
            {
                "partitions": partitions,
                "columns": columns,
                "filters": filters,
            }
        )
        row_indices = list(range(self._arrow_table.num_rows))

        def _matches_partition(value, op, expected):
            actual = value.isoformat() if hasattr(value, "isoformat") else value
            if op == "=":
                return actual == expected
            if op == ">=":
                return actual >= expected
            if op == "<=":
                return actual <= expected
            raise AssertionError(f"Unsupported partition operator: {op}")

        if partitions:
            for column_name, op, expected in partitions:
                values = self._arrow_table.column(column_name).to_pylist()
                row_indices = [
                    idx for idx in row_indices
                    if _matches_partition(values[idx], op, expected)
                ]

        if filters is not None:
            filter_sql = str(filters)
            match_id_equal = re.search(r"match_id\s*==\s*(-?\d+)", filter_sql)
            if match_id_equal:
                expected_match_id = int(match_id_equal.group(1))
                values = self._arrow_table.column("match_id").to_pylist()
                row_indices = [
                    idx for idx in row_indices
                    if values[idx] == expected_match_id
                ]

        filtered = self._arrow_table.take(row_indices) if row_indices else self._arrow_table.slice(0, 0)
        if columns is None:
            return filtered
        return filtered.select(columns)

    def file_uris(self, partition_filters=None):
        filtered = self.to_pyarrow_table(partitions=partition_filters, columns=["match_date"])
        days = sorted({value.isoformat() for value in filtered.column("match_date").to_pylist() if value is not None})
        return [
            f"s3://example-legacy-lake-bucket/bronze/fake/match_date={day}/part-00000.snappy.parquet"
            for day in days
        ]


def test_config_local_freeze_events_uses_bronze_override():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))

    assert config.delta.catalog == ""
    assert config.bronze.catalog == ""
    assert config.monitoring.track_metrics is False
    assert config.data_quality.enable_notebook_filters is False
    assert config.advanced.spark_conf["spark.default.parallelism"] == "2"
    assert config.cdf.date_batch_write_mode_default == "whole_window"
    assert config.get_entity_config("player_states").repartition_columns == []
    assert config.get_entity_config("player_states").repartition_partitions is None
    assert config.get_entity_config("player_states").date_batch_write_mode == "by_day"
    assert config.get_entity_config("player_states").write_repartition_columns == [
        "match_date",
        "match_id",
        "map_partition",
        "round_num",
    ]
    assert config.get_entity_config("player_states").write_repartition_partitions == 64
    assert config.get_entity_config("team_states").date_batch_write_mode == "whole_window"
    assert config.get_entity_config("team_states").write_repartition_columns == [
        "match_date",
        "match_id",
        "map_partition",
        "round_num",
    ]
    assert config.get_entity_config("team_states").write_repartition_partitions == 16
    assert config.get_entity_config("weapon_fire_events").date_batch_write_mode == "by_day"
    assert config.resolve_bronze_source_name("freeze_events") == "freeze_time_changed_events"
    assert config.get_bronze_table_name("freeze_events") == "bronze.freeze_time_changed_events"
    assert config.get_silver_table_name("freeze_events") == "silver.freeze_events"
    assert config.get_bronze_table_name("freeze_events").endswith(".freeze_time_changed_events")
    assert config.get_bronze_table_path("freeze_events").endswith("/freeze_time_changed_events/")


def test_config_main_freeze_events_uses_bronze_override():
    config = load_config(str(PIPELINE_DIR / "config.yaml"))

    assert config.resolve_bronze_source_name("freeze_events") == "freeze_time_changed_events"


def test_config_local_event_state_keys_include_match_map_context():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))

    event_index_keys = ["match_id", "map_partition", "event_id"]
    event_index_config = config.get_entity_config("event_index")
    assert event_index_config.grain == "one row per match_id, map_partition, and event_id"
    assert event_index_config.deduplication_keys == event_index_keys
    assert event_index_config.merge_keys == event_index_keys

    player_keys = ["match_id", "map_partition", "event_id", "steam_id_64"]
    player_config = config.get_entity_config("player_event_states")
    assert player_config.deduplication_keys == player_keys
    assert player_config.merge_keys == player_keys

    team_keys = ["match_id", "map_partition", "event_id", "team"]
    team_config = config.get_entity_config("team_event_states")
    assert team_config.deduplication_keys == team_keys
    assert team_config.merge_keys == team_keys


def test_local_runner_parser_accepts_date_range_flags():
    parser = build_argument_parser()
    args = parser.parse_args(
        [
            "--entities",
            "kill_events",
            "freeze_events",
            "--match-date-from",
            "2026-04-10",
            "--match-date-to",
            "2026-04-13",
            "--no-write",
        ]
    )

    assert args.entities == ["kill_events", "freeze_events"]
    assert args.match_date_from == "2026-04-10"
    assert args.match_date_to == "2026-04-13"
    assert args.match_date is None
    assert args.no_write is True


def test_local_runner_parser_defaults_to_duckdb_engine():
    args = build_argument_parser().parse_args([])

    assert args.engine == "duckdb"


def test_local_runner_parser_rejects_removed_spark_engine():
    with pytest.raises(SystemExit):
        build_argument_parser().parse_args(["--engine", "spark"])


def test_local_runner_parser_accepts_duckdb_controls():
    parser = build_argument_parser()
    args = parser.parse_args(
        [
            "--engine",
            "duckdb",
            "--steam-id-authority-source",
            "economy_events",
            "--steam-id-authority-layer",
            "silver",
            "--duckdb-memory-limit",
            "4GB",
            "--duckdb-temp-directory",
            "C:\\duckdb-tmp",
            "--duckdb-threads",
            "2",
        ]
    )

    assert args.engine == "duckdb"
    assert args.steam_id_authority_source == "economy_events"
    assert args.steam_id_authority_layer == "silver"
    assert args.duckdb_memory_limit == "4GB"
    assert args.duckdb_temp_directory == "C:\\duckdb-tmp"
    assert args.duckdb_threads == 2


def test_local_runner_parser_rejects_invalid_steam_id_authority_source():
    parser = build_argument_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "--engine",
                "duckdb",
                "--steam-id-authority-source",
                "invalid_source",
            ]
        )


def test_local_runner_parser_rejects_invalid_steam_id_authority_layer():
    parser = build_argument_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "--engine",
                "duckdb",
                "--steam-id-authority-layer",
                "invalid_layer",
            ]
        )


LAKE_VARIABLES = tuple(FAKE_LAKE_ENVIRONMENT)


def _set_lake_environment(monkeypatch):
    for name, value in FAKE_LAKE_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)


def test_local_runner_duckdb_engine_builds_lake_settings_from_the_environment(monkeypatch):
    captured = {}

    class DummyDuckDBRunnerModule:
        @staticmethod
        def run_pipeline_duckdb(**kwargs):
            captured.update(kwargs)
            return {"kill_events": {"status": "success"}}

    _set_lake_environment(monkeypatch)
    monkeypatch.setattr(local_runner_module, "_import_duckdb_runner", lambda: DummyDuckDBRunnerModule)
    monkeypatch.setattr(
        sys, "argv", ["local_runner.py", "--engine", "duckdb", "--entities", "kill_events", "--no-write"]
    )

    local_runner_module.main()

    settings = captured["settings"]
    assert settings.bucket == FAKE_LAKE_ENVIRONMENT["OVH_S3_BUCKET"]
    assert settings.region == FAKE_LAKE_ENVIRONMENT["OVH_S3_REGION"]
    assert "minio_endpoint" not in captured


def test_local_runner_duckdb_engine_fails_closed_naming_the_missing_variable(monkeypatch, capsys):
    class DummyDuckDBRunnerModule:
        @staticmethod
        def run_pipeline_duckdb(**kwargs):  # pragma: no cover - must not be reached
            raise AssertionError("the runner must not start without lake settings")

    for name in LAKE_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("OVH_S3_ENDPOINT_URL", FAKE_LAKE_ENVIRONMENT["OVH_S3_ENDPOINT_URL"])
    monkeypatch.setattr(local_runner_module, "_import_duckdb_runner", lambda: DummyDuckDBRunnerModule)
    monkeypatch.setattr(sys, "argv", ["local_runner.py", "--engine", "duckdb", "--no-write"])

    with pytest.raises(SystemExit) as excinfo:
        local_runner_module.main()

    assert excinfo.value.code == 2
    assert "OVH_S3_ACCESS_KEY_ID" in capsys.readouterr().err


def test_local_runner_threads_duckdb_authority_source(monkeypatch):
    captured = {}

    class DummyDuckDBRunnerModule:
        @staticmethod
        def run_pipeline_duckdb(**kwargs):
            captured.update(kwargs)
            return {"kill_events": {"status": "success"}}

    _set_lake_environment(monkeypatch)
    monkeypatch.setattr(local_runner_module, "_import_duckdb_runner", lambda: DummyDuckDBRunnerModule)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "local_runner.py",
            "--engine",
            "duckdb",
            "--entities",
            "kill_events",
            "--no-write",
            "--steam-id-authority-source",
            "economy_events",
            "--steam-id-authority-layer",
            "silver",
        ],
    )

    local_runner_module.main()

    assert captured["steam_id_authority_source"] == "economy_events"
    assert captured["steam_id_authority_layer"] == "silver"


def _run_main_capturing_output_path(monkeypatch, extra_argv):
    captured = {}

    class DummyDuckDBRunnerModule:
        @staticmethod
        def run_pipeline_duckdb(**kwargs):
            captured.update(kwargs)
            return {"kill_events": {"status": "success"}}

    _set_lake_environment(monkeypatch)
    monkeypatch.setattr(local_runner_module, "_import_duckdb_runner", lambda: DummyDuckDBRunnerModule)
    monkeypatch.setattr(sys, "argv", ["local_runner.py", "--entities", "kill_events", *extra_argv])
    local_runner_module.main()
    return captured


def test_local_runner_output_has_no_compiled_in_default(monkeypatch):
    # The documented write command passes no --output. A compiled-in lake root would send the
    # writes to a bucket the contract does not name; the runner chooses the root from the lake
    # settings instead.
    assert build_argument_parser().parse_args([]).output is None
    assert _run_main_capturing_output_path(monkeypatch, [])["output_path"] is None


def test_local_runner_passes_an_explicit_output_through(monkeypatch):
    captured = _run_main_capturing_output_path(monkeypatch, ["--output", "s3://scratch-bucket/seam"])

    assert captured["output_path"] == "s3://scratch-bucket/seam"


def _run_pipeline_recording_output_path(monkeypatch, settings, **run_kwargs):
    recorded = {"output_paths": []}

    class RecordingPipeline:
        def __init__(self, **kwargs):
            pass

        def run(self, write_output, output_path):
            recorded["output_paths"].append(output_path)
            return pa.table({"x": [1]})

        def get_statistics(self):
            return {}

    monkeypatch.setattr(duckdb_runner_module, "create_duckdb_connection", lambda *a, **k: duckdb.connect(":memory:"))
    monkeypatch.setattr(
        duckdb_runner_module, "initialize_duckdb_identity_resolution", lambda **k: {"skipped": True}
    )
    # match_metadata is prepended to every run; both entities resolve to the recorder so no
    # entity touches the network.
    monkeypatch.setattr(
        duckdb_runner_module,
        "DUCKDB_PIPELINE_REGISTRY",
        {"match_metadata": RecordingPipeline, "kill_events": RecordingPipeline},
    )
    results = duckdb_runner_module.run_pipeline_duckdb(
        config_path=str(PIPELINE_DIR / "config_local.yaml"),
        settings=settings,
        entity_names=["kill_events"],
        **run_kwargs,
    )
    assert {r["status"] for r in results.values()} == {"success"}
    assert len(set(recorded["output_paths"])) == 1
    return recorded["output_paths"][0]


def test_run_pipeline_duckdb_default_output_is_the_silver_prefix_of_the_settings_bucket(monkeypatch):
    settings = fake_lake_settings(OVH_S3_BUCKET="another-lake-bucket")

    output_path = _run_pipeline_recording_output_path(monkeypatch, settings)

    assert output_path == "s3://another-lake-bucket/silver"


def test_run_pipeline_duckdb_explicit_output_wins_over_the_settings_bucket(monkeypatch):
    output_path = _run_pipeline_recording_output_path(
        monkeypatch, fake_lake_settings(), output_path="s3://scratch-bucket/seam"
    )

    assert output_path == "s3://scratch-bucket/seam"


def test_player_states_duckdb_uses_chunking_and_projection():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = PlayerStatesDuckDBPipeline(
        con,
        config,
        match_date_start="2026-04-11",
        match_date_end="2026-04-12",
    )

    projection = pipeline._get_source_projection_exprs(
        ["match_datetime", "match_id", "map_partition", "team", "inventory", "is_alive"]
    )
    sql = pipeline._build_source_select_sql(
        "s3://bucket/player_states/",
        ["match_datetime", "match_id", "map_partition", "team", "inventory", "is_alive"],
    )

    assert pipeline._use_chunked_execution() is True
    assert "inventory.weapons AS inventory_weapons" in projection
    assert normalized_map_partition_projection_sql() in projection
    assert normalized_map_partition_projection_sql() in sql
    assert "CAST(match_datetime AS DATE) AS match_date" in sql
    # Bare match_date (no CAST) is intentional: it lets the predicate push into
    # delta_scan for Delta partition pruning. CAST(match_date AS VARCHAR) defeats
    # pruning and caused a full-table parquet HEAD storm against MinIO/httpfs
    # (see the commit "perf(silver): ... pruning & httpfs fixes").
    assert "match_date >= '2026-04-11'" in sql
    assert "match_date <= '2026-04-12'" in sql
    assert "CAST(match_date AS VARCHAR)" not in sql


def test_player_states_duckdb_drops_scoped_and_action_status_columns():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = PlayerStatesDuckDBPipeline(con, config)
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    1::INT AS round_num,
    1::INT AS round_start_count,
    100::BIGINT AS tick,
    10.0::DOUBLE AS game_time,
    76561198000000001::BIGINT AS steam_id_64,
    'player' AS player_name,
    'ClanA' AS clan_name,
    2::INT AS team,
    [] AS inventory_weapons,
    FALSE AS is_defusing,
    FALSE AS is_planting,
    FALSE AS is_scoped,
    'idle' AS action_status,
    'parser' AS source_system,
    '1.0.0' AS pipeline_version,
    'test' AS pipeline_environment,
    current_timestamp AS transformation_timestamp
"""
    )

    # The dedup content-hash tiebreak names every source column in its
    # ORDER BY, so check the projection without it.
    pipeline.entity_config = dataclasses.replace(pipeline.entity_config, dedup_tiebreak=[])
    sql = pipeline._build_transform_sql("source_view")

    assert "action_status" not in sql
    assert "source_system" not in sql
    assert "pipeline_version" not in sql
    assert "pipeline_environment" not in sql
    assert "transformation_timestamp" not in sql
    assert "is_defusing" in sql
    assert "is_planting" in sql
    assert "is_scoped" in sql


def test_player_states_chunked_by_day_writes_buffer_one_day_at_a_time():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = RecordingChunkedWritePipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW chunk_source AS
SELECT DATE '2026-04-11' AS match_date, 1001::BIGINT AS match_id, 1::INTEGER AS chunk_value
UNION ALL
SELECT DATE '2026-04-11' AS match_date, 1002::BIGINT AS match_id, 2::INTEGER AS chunk_value
UNION ALL
SELECT DATE '2026-04-12' AS match_date, 2001::BIGINT AS match_id, 3::INTEGER AS chunk_value
"""
    )

    pipeline._run_chunked("chunk_source", write_output=True, output_path=None)

    assert pipeline.stats["silver_record_count"] == 3
    assert pipeline.recorded_writes == [
        {
            "rows": 2,
            "match_dates": ["2026-04-11"],
            "match_ids": [1001, 1002],
            "chunk_values": [1, 2],
        },
        {
            "rows": 1,
            "match_dates": ["2026-04-12"],
            "match_ids": [2001],
            "chunk_values": [3],
        },
    ]


def test_player_states_chunked_whole_window_writes_buffer_full_window_once():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.get_entity_config("player_states").date_batch_write_mode = "whole_window"
    con = duckdb.connect(":memory:")
    pipeline = RecordingChunkedWritePipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW chunk_source AS
SELECT DATE '2026-04-11' AS match_date, 1001::BIGINT AS match_id, 1::INTEGER AS chunk_value
UNION ALL
SELECT DATE '2026-04-11' AS match_date, 1002::BIGINT AS match_id, 2::INTEGER AS chunk_value
UNION ALL
SELECT DATE '2026-04-12' AS match_date, 2001::BIGINT AS match_id, 3::INTEGER AS chunk_value
"""
    )

    pipeline._run_chunked("chunk_source", write_output=True, output_path=None)

    assert pipeline.stats["silver_record_count"] == 3
    assert pipeline.recorded_writes == [
        {
            "rows": 3,
            "match_dates": ["2026-04-11", "2026-04-12"],
            "match_ids": [1001, 1002, 2001],
            "chunk_values": [1, 2, 3],
        }
    ]


def test_duckdb_source_select_defaults_to_star_when_projection_not_overridden():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(
        con,
        config,
        match_date_start="2026-04-11",
        match_date_end="2026-04-12",
    )

    sql = pipeline._build_source_select_sql(
        "s3://bucket/damage_events/",
        ["match_date", "match_id", "tick"],
    )

    assert "FROM delta_scan('s3://bucket/damage_events/')" in sql
    assert "SELECT *" in sql
    # Bare match_date (no CAST) is intentional for Delta partition pruning; see
    # the commit "perf(silver): ... pruning & httpfs fixes".
    assert "match_date >= '2026-04-11'" in sql
    assert "match_date <= '2026-04-12'" in sql
    assert "CAST(match_date AS VARCHAR)" not in sql


def test_event_state_duckdb_registry_entries_are_wired():
    assert DUCKDB_PIPELINE_REGISTRY["event_index"] is EventIndexDuckDBPipeline
    assert DUCKDB_PIPELINE_REGISTRY["player_event_states"] is PlayerEventStatesDuckDBPipeline
    assert DUCKDB_PIPELINE_REGISTRY["team_event_states"] is TeamEventStatesDuckDBPipeline
    assert DUCKDB_PIPELINE_REGISTRY["event_state_availability"] is EventStateAvailabilityDuckDBPipeline


def test_event_state_duckdb_pipelines_use_arrow_day_chunking():
    assert issubclass(PlayerEventStatesDuckDBPipeline, _ArrowDayChunkedEntityPipeline)
    assert issubclass(TeamEventStatesDuckDBPipeline, _ArrowDayChunkedEntityPipeline)

    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")

    assert PlayerEventStatesDuckDBPipeline(con, config)._use_chunked_execution() is True
    assert TeamEventStatesDuckDBPipeline(con, config)._use_chunked_execution() is True


def test_weapon_fire_events_duckdb_pipeline_uses_arrow_day_chunking():
    assert issubclass(WeaponFireEventsDuckDBPipeline, _ArrowDayChunkedEntityPipeline)

    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")

    assert config.get_entity_config("weapon_fire_events").date_batch_write_mode == "by_day"
    assert WeaponFireEventsDuckDBPipeline(con, config)._use_chunked_execution() is True


def test_event_state_transforms_work_with_projected_chunk_views():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")

    player_pipeline = PlayerEventStatesDuckDBPipeline(con, config)
    player_source_columns = [
        "event_id",
        "match_id",
        "map_partition",
        "match_datetime",
        "tick",
        "steam_id_64",
        "player_name",
        "team",
        "inventory",
        "health",
        "armor",
        "money",
        "equipment_value",
        "event_key",
        "event_name",
    ]
    player_pipeline._source_columns = player_source_columns
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW raw_player_event_chunk AS
SELECT
    'event-1' AS event_id,
    101::BIGINT AS match_id,
    0::BIGINT AS map_partition,
    TIMESTAMP '2026-05-02 12:00:00' AS match_datetime,
    105::BIGINT AS tick,
    76561198000000001::BIGINT AS steam_id_64,
    'player one' AS player_name,
    2::INT AS team,
    '[{"name":"AK-47"}]' AS inventory,
    100::INT AS health,
    50::INT AS armor,
    1600::INT AS money,
    4200::INT AS equipment_value,
    77::BIGINT AS event_key,
    'Major' AS event_name
"""
    )
    con.execute(
        "CREATE OR REPLACE TEMP VIEW player_event_chunk AS "
        + player_pipeline._build_projected_source_sql("raw_player_event_chunk")
    )

    player_rows = con.execute(
        f"""
SELECT event_id, map_partition, match_date, team_id, team, inventory
FROM ({player_pipeline._build_transform_sql('player_event_chunk')}) AS player_event_states
"""
    ).fetchall()

    assert player_rows == [
        ("event-1", 1, date(2026, 5, 2), 2, "T", '[{"name":"AK-47"}]')
    ]

    team_pipeline = TeamEventStatesDuckDBPipeline(con, config)
    team_source_columns = [
        "event_id",
        "match_id",
        "map_partition",
        "match_datetime",
        "tick",
        "team",
        "clan_name",
        "money",
        "equipment_value",
        "alive_players",
        "event_key",
        "event_name",
    ]
    team_pipeline._source_columns = team_source_columns
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW raw_team_event_chunk AS
SELECT
    'event-2' AS event_id,
    101::BIGINT AS match_id,
    0::BIGINT AS map_partition,
    TIMESTAMP '2026-05-02 12:00:01' AS match_datetime,
    106::BIGINT AS tick,
    3::INT AS team,
    'ClanB' AS clan_name,
    2400::INT AS money,
    11800::INT AS equipment_value,
    3::INT AS alive_players,
    77::BIGINT AS event_key,
    'Major' AS event_name
"""
    )
    con.execute(
        "CREATE OR REPLACE TEMP VIEW team_event_chunk AS "
        + team_pipeline._build_projected_source_sql("raw_team_event_chunk")
    )

    team_rows = con.execute(
        f"""
SELECT event_id, map_partition, match_date, team_id, team, team_hltv_id
FROM ({team_pipeline._build_transform_sql('team_event_chunk')}) AS team_event_states
"""
    ).fetchall()

    assert team_rows == [
        ("event-2", 1, date(2026, 5, 2), 3, "CT", None)
    ]


def test_event_index_duckdb_dedupes_and_preserves_event_metadata():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = EventIndexDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW event_index_source AS
SELECT
    'event-1' AS event_id,
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-05-02' AS match_date,
    100::BIGINT AS tick,
    'grenade_events' AS source_table,
    'grenade' AS event_type,
    'throw' AS event_subtype,
    77::BIGINT AS event_key,
    'Major' AS event_name
UNION ALL
SELECT
    'event-1', 101, 1, DATE '2026-05-02', 101, 'bomb_events', 'bomb',
    'plant_start', 77, 'Major'
UNION ALL
SELECT
    'event-1', 101, 2, DATE '2026-05-02', 50, 'flash_events', 'flash',
    'detonate', 77, 'Major'
UNION ALL
SELECT
    'event-2', 101, 1, DATE '2026-05-02', 200, 'kill_events', 'kill',
    'normal', 77, 'Major'
"""
    )

    rows = con.execute(
        f"""
SELECT event_id, map_partition, tick, source_table, event_type, event_subtype, event_key, event_name
FROM ({pipeline._build_transform_sql('event_index_source')}) AS event_index
ORDER BY event_id, map_partition
"""
    ).fetchall()

    assert rows == [
        ("event-1", 1, 101, "bomb_events", "bomb", "plant_start", 77, "Major"),
        ("event-1", 2, 50, "flash_events", "flash", "detonate", 77, "Major"),
        ("event-2", 1, 200, "kill_events", "kill", "normal", 77, "Major"),
    ]
    assert pipeline.stats["deduplication"]["key_columns"] == [
        "match_id",
        "map_partition",
        "event_id",
    ]
    assert pipeline.stats["deduplication"]["distinct_keys"] == 3
    assert pipeline.stats["deduplication"]["duplicate_keys"] == 1
    assert pipeline.stats["deduplication"]["duplicate_records_removed"] == 1


def test_player_event_states_duckdb_applies_player_identity_and_casts_inventory():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [
            {
                "match_id": 101,
                "map_partition": 1,
                "steam_id_64": 76561198000000001,
                "hltv_player_id": 910,
                "hltv_team_id": 100,
                "canonical_nickname": "player-one",
                "status": "confirmed",
                "method": "fixture",
                "score": 1.0,
            }
        ],
        [],
    )
    pipeline = PlayerEventStatesDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW player_event_states_source AS
SELECT
    'event-1' AS event_id,
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-05-02' AS match_date,
    105::BIGINT AS tick,
    76561198000000001::BIGINT AS steam_id_64,
    'player one' AS player_name,
    2::INT AS team,
    '[{"name":"AK-47"}]' AS inventory,
    100::INT AS health,
    50::INT AS armor,
    1600::INT AS money,
    4200::INT AS equipment_value,
    77::BIGINT AS event_key,
    'Major' AS event_name
UNION ALL
SELECT
    'event-2', 101, 1, DATE '2026-05-02', 200,
    76561198000000002, 'player two', 3, '[]', NULL, NULL, NULL, NULL, 77, 'Major'
"""
    )

    rows = con.execute(
        f"""
SELECT
    event_id,
    team_id,
    team,
    inventory,
    player_hltv_id,
    player_canonical_name,
    player_team_hltv_id,
    player_identity_status,
    event_key,
    event_name
FROM ({pipeline._build_transform_sql('player_event_states_source')}) AS player_event_states
ORDER BY event_id
"""
    ).fetchall()

    assert rows == [
        ("event-1", 2, "T", '[{"name":"AK-47"}]', 910, None, None, None, 77, "Major"),
        ("event-2", 3, "CT", "[]", None, None, None, None, 77, "Major"),
    ]


def test_team_event_states_duckdb_preserves_event_metadata_and_identity_columns():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = TeamEventStatesDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW team_event_states_source AS
SELECT
    'event-1' AS event_id,
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-05-02' AS match_date,
    105::BIGINT AS tick,
    2::INT AS team,
    'ClanA' AS clan_name,
    2400::INT AS money,
    11800::INT AS equipment_value,
    3::INT AS alive_players,
    77::BIGINT AS event_key,
    'Major' AS event_name
UNION ALL
SELECT
    'event-2', 101, 1, DATE '2026-05-02', 200, 3, 'ClanB',
    NULL, NULL, NULL, 77, 'Major'
"""
    )

    rows = con.execute(
        f"""
SELECT
    event_id,
    team_id,
    team,
    money,
    team_hltv_id,
    team_canonical_name,
    team_identity_status,
    event_key,
    event_name
FROM ({pipeline._build_transform_sql('team_event_states_source')}) AS team_event_states
ORDER BY event_id
"""
    ).fetchall()

    assert rows == [
        ("event-1", 2, "T", 2400, None, None, None, 77, "Major"),
        ("event-2", 3, "CT", None, None, None, None, 77, "Major"),
    ]


def test_event_state_availability_duckdb_reports_captured_partial_and_unavailable():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = EventStateAvailabilityDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW round_events_source AS
SELECT 101::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
UNION ALL
SELECT 202::BIGINT, 1::BIGINT, DATE '2026-05-02'
UNION ALL
SELECT 303::BIGINT, 2::BIGINT, DATE '2026-04-01'
"""
    )
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW event_index_source AS
SELECT 'event-1' AS event_id, 101::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
UNION ALL
SELECT 'event-2', 101::BIGINT, 1::BIGINT, DATE '2026-05-02'
UNION ALL
SELECT 'event-3', 202::BIGINT, 1::BIGINT, DATE '2026-05-02'
UNION ALL
SELECT 'event-4', 202::BIGINT, 1::BIGINT, DATE '2026-05-02'
"""
    )
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW player_event_states_source AS
SELECT 'event-1' AS event_id, 101::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
UNION ALL
SELECT 'event-2', 101::BIGINT, 1::BIGINT, DATE '2026-05-02'
UNION ALL
SELECT 'event-3', 202::BIGINT, 1::BIGINT, DATE '2026-05-02'
"""
    )
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW team_event_states_source AS
SELECT 'event-1' AS event_id, 101::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
UNION ALL
SELECT 'event-2', 101::BIGINT, 1::BIGINT, DATE '2026-05-02'
"""
    )

    sql = pipeline._build_availability_sql(
        "round_events_source",
        "event_index_source",
        "player_event_states_source",
        "team_event_states_source",
    )
    rows = con.execute(
        f"""
SELECT
    match_id,
    has_event_index,
    has_player_event_states,
    has_team_event_states,
    event_index_coverage_pct,
    player_event_id_coverage_pct,
    team_event_id_coverage_pct,
    event_state_capture_status
FROM ({sql}) AS availability
ORDER BY match_id
"""
    ).fetchall()

    assert rows == [
        (101, True, True, True, 100.0, 100.0, 100.0, "captured"),
        (202, True, True, False, 100.0, 50.0, 0.0, "partial"),
        (303, False, False, False, 0.0, 0.0, 0.0, "unavailable"),
    ]


def _event_state_config_with_allowlist(entries):
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    capture_config = config.entities["event_state_availability"].data_quality[
        "event_state_capture"
    ]
    capture_config["recent_match_date_start"] = "2026-05-02"
    capture_config["allowed_missing_source_maps"] = entries
    return config


def _register_event_state_availability_views(con):
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW round_events_source AS
SELECT 999::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
"""
    )
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW event_index_source AS
SELECT 'event-1' AS event_id, 999::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
WHERE FALSE
"""
    )
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW player_event_states_source AS
SELECT 'event-1' AS event_id, 999::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
WHERE FALSE
"""
    )
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW team_event_states_source AS
SELECT 'event-1' AS event_id, 999::BIGINT AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-02' AS match_date
WHERE FALSE
"""
    )


def _event_state_availability_sql(pipeline):
    return pipeline._build_availability_sql(
        "round_events_source",
        "event_index_source",
        "player_event_states_source",
        "team_event_states_source",
    )


def test_event_state_availability_allowlisted_unavailable_map_passes_validation():
    reason = "known state-source gap; ordinary event tables exist"
    config = _event_state_config_with_allowlist(
        [
            {
                "match_id": "999",
                "map_partition": "1",
                "match_date": date(2026, 5, 2),
                "allowed_missing_sources": [
                    "team_event_states",
                    "event_index",
                    "player_event_states",
                ],
                "reason": reason,
            }
        ]
    )
    con = duckdb.connect(":memory:")
    pipeline = EventStateAvailabilityDuckDBPipeline(con, config)
    _register_event_state_availability_views(con)

    sql = _event_state_availability_sql(pipeline)
    pipeline._validate_event_state_coverage(sql)
    row = con.execute(
        f"""
SELECT
    event_state_capture_status,
    event_state_missing_sources,
    event_state_capture_allowed_missing_sources,
    event_state_capture_exception_reason,
    event_state_capture_exception_allowed
FROM ({sql}) AS availability
"""
    ).fetchone()

    assert row == (
        "unavailable",
        "event_index,player_event_states,team_event_states",
        "event_index,player_event_states,team_event_states",
        reason,
        True,
    )
    assert pipeline.stats["event_state_coverage"]["non_captured_rows"] == 1
    assert pipeline.stats["event_state_coverage"]["allowed_exception_rows"] == 1
    assert pipeline.stats["event_state_coverage"]["failed_rows"] == 0


def test_event_state_availability_unexpected_unavailable_map_still_raises():
    config = _event_state_config_with_allowlist([])
    con = duckdb.connect(":memory:")
    pipeline = EventStateAvailabilityDuckDBPipeline(con, config)
    _register_event_state_availability_views(con)

    with pytest.raises(ValueError, match="event_state_availability recent coverage DQ failed"):
        pipeline._validate_event_state_coverage(_event_state_availability_sql(pipeline))

    assert pipeline.stats["event_state_coverage"]["non_captured_rows"] == 1
    assert pipeline.stats["event_state_coverage"]["allowed_exception_rows"] == 0
    assert pipeline.stats["event_state_coverage"]["failed_rows"] == 1


def test_event_state_availability_wrong_allowed_source_set_still_raises():
    config = _event_state_config_with_allowlist(
        [
            {
                "match_id": 999,
                "map_partition": 1,
                "match_date": "2026-05-02",
                "allowed_missing_sources": ["event_index"],
                "reason": "mismatched allowlist entry",
            }
        ]
    )
    con = duckdb.connect(":memory:")
    pipeline = EventStateAvailabilityDuckDBPipeline(con, config)
    _register_event_state_availability_views(con)

    with pytest.raises(ValueError, match="event_state_availability recent coverage DQ failed"):
        pipeline._validate_event_state_coverage(_event_state_availability_sql(pipeline))

    assert pipeline.stats["event_state_coverage"]["allowed_exception_rows"] == 0
    assert pipeline.stats["event_state_coverage"]["failed_rows"] == 1


def test_event_state_availability_duplicate_allowlist_key_raises_clear_error():
    entry = {
        "match_id": 999,
        "map_partition": 1,
        "match_date": "2026-05-02",
        "allowed_missing_sources": [
            "event_index",
            "player_event_states",
            "team_event_states",
        ],
        "reason": "duplicate entry",
    }
    config = _event_state_config_with_allowlist([entry, dict(entry)])
    con = duckdb.connect(":memory:")

    with pytest.raises(ValueError, match="duplicate allowed_missing_source_maps key"):
        EventStateAvailabilityDuckDBPipeline(con, config)


def test_damage_events_duckdb_schema_keeps_only_entity_specific_metadata():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT
    10::BIGINT AS tick,
    1::BIGINT AS match_id,
    1::INT AS round_num,
    1::INT AS round_start_count,
    5.0::DOUBLE AS game_time,
    0::BIGINT AS round_start_tick,
    111::BIGINT AS attacker_steam_id,
    'attacker' AS attacker_name,
    2::INT AS attacker_team,
    'ClanA' AS attacker_clan_name,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS attacker_pos,
    123::INT AS attacker_hltv_id,
    222::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    3::INT AS victim_team,
    'ClanB' AS victim_clan_name,
    struct_pack(x := 1.0, y := 1.0, z := 1.0) AS victim_pos,
    456::INT AS victim_hltv_id,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    20::INT AS health_damage,
    0::INT AS armor_damage,
    80::INT AS health_remaining,
    50::INT AS armor_remaining,
    1::INT AS hit_group,
    'de_dust2' AS map_name,
    1::BIGINT AS map_partition,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    DATE '2026-04-11' AS match_date,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    FALSE AS is_bomb_planted,
    NULL::BIGINT AS bomb_plant_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant
"""
    )

    preview = pipeline._schema_preview_table(pipeline._build_transform_sql("source_view"))

    assert "match_id" in preview.column_names
    assert "map_partition" in preview.column_names
    assert "match_date" in preview.column_names
    assert "attacker_hltv_id" in preview.column_names
    assert "victim_hltv_id" in preview.column_names
    assert "map_name" not in preview.column_names
    assert "match_key" not in preview.column_names
    assert "event_key" not in preview.column_names
    assert "team1_name" not in preview.column_names
    assert "team1_hltv_id" not in preview.column_names
    assert "ingest_date" not in preview.column_names
    assert "transformation_timestamp" not in preview.column_names
    assert "pipeline_version" not in preview.column_names


def test_match_metadata_duckdb_pipeline_deduplicates_and_adds_pipeline_metadata():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = MatchMetadataDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'de_inferno' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    1::INT AS round_num
UNION ALL
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'de_inferno' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    2::INT AS round_num
"""
    )

    sql = pipeline._build_transform_sql("source_view")
    preview = pipeline._schema_preview_table(sql)

    assert pipeline._count_rows(sql) == 1
    assert con.execute(f"SELECT map_name FROM ({sql})").fetchone()[0] == "inferno"
    assert "transformation_timestamp" in preview.column_names
    assert "pipeline_version" in preview.column_names
    assert "pipeline_environment" in preview.column_names
    assert "source_system" not in preview.column_names


def test_match_metadata_duckdb_pipeline_repairs_invalid_map_names_from_reference():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = MatchMetadataDuckDBPipeline(con, config)

    def register_reference(_source_table: str) -> None:
        con.execute(
            f"""
CREATE OR REPLACE TEMP TABLE {MAP_NAME_REPAIR_REFERENCE_TABLE} AS
SELECT 1::BIGINT AS match_id, 3::BIGINT AS map_partition, 'Mirage' AS hltv_map_name, 'mirage' AS canonical_map_name
UNION ALL
SELECT 2::BIGINT AS match_id, 1::BIGINT AS map_partition, 'Inferno' AS hltv_map_name, 'inferno' AS canonical_map_name
UNION ALL
SELECT 4::BIGINT AS match_id, 1::BIGINT AS map_partition, 'Dust2' AS hltv_map_name, 'dust' AS canonical_map_name
"""
        )
        pipeline.stats["map_name_repair"] = {"enabled": True, "reference_rows": 3}

    pipeline._register_map_name_repair_reference = register_reference

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT
    match_id::BIGINT AS match_id,
    map_partition::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    2::INT AS round_num
FROM (
    VALUES
        (1, 3, 'p'),
        (2, 1, 'infeno'),
        (3, 1, 'unknown'),
        (4, 0, 'm')
) AS rows(match_id, map_partition, map_name)
"""
    )

    sql = pipeline._build_transform_sql("source_view")
    rows = {
        (match_id, map_partition): map_name
        for match_id, map_partition, map_name in con.execute(
            f"SELECT match_id, map_partition, map_name FROM ({sql}) ORDER BY match_id"
        ).fetchall()
    }

    assert rows[(1, 3)] == "mirage"
    assert rows[(2, 1)] == "inferno"
    assert rows[(3, 1)] is None
    assert rows[(4, 0)] is None


def test_damage_events_duckdb_clan_cleaning_relabels_minority_clan_rows_per_match_partition():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["scope_columns"] = ["match_id", "map_partition"]
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT
    10::BIGINT AS tick,
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    1::INT AS round_num,
    1::INT AS round_start_count,
    5.0::DOUBLE AS game_time,
    0::BIGINT AS round_start_tick,
    111::BIGINT AS attacker_steam_id,
    'attacker' AS attacker_name,
    2::INT AS attacker_team,
    'ClanA' AS attacker_clan_name,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS attacker_pos,
    123::INT AS attacker_hltv_id,
    222::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    3::INT AS victim_team,
    'ClanB' AS victim_clan_name,
    struct_pack(x := 1.0, y := 1.0, z := 1.0) AS victim_pos,
    456::INT AS victim_hltv_id,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    20::INT AS health_damage,
    0::INT AS armor_damage,
    80::INT AS health_remaining,
    50::INT AS armor_remaining,
    1::INT AS hit_group,
    DATE '2026-04-11' AS match_date,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    FALSE AS is_bomb_planted,
    NULL::BIGINT AS bomb_plant_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant
UNION ALL
SELECT
    11::BIGINT AS tick,
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    1::INT AS round_num,
    1::INT AS round_start_count,
    6.0::DOUBLE AS game_time,
    0::BIGINT AS round_start_tick,
    111::BIGINT AS attacker_steam_id,
    'attacker' AS attacker_name,
    2::INT AS attacker_team,
    'ClanA' AS attacker_clan_name,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS attacker_pos,
    123::INT AS attacker_hltv_id,
    333::BIGINT AS victim_steam_id,
    'victim2' AS victim_name,
    3::INT AS victim_team,
    'ClanC' AS victim_clan_name,
    struct_pack(x := 1.0, y := 1.0, z := 1.0) AS victim_pos,
    789::INT AS victim_hltv_id,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    15::INT AS health_damage,
    0::INT AS armor_damage,
    85::INT AS health_remaining,
    50::INT AS armor_remaining,
    1::INT AS hit_group,
    DATE '2026-04-11' AS match_date,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    FALSE AS is_bomb_planted,
    NULL::BIGINT AS bomb_plant_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant
UNION ALL
SELECT
    12::BIGINT AS tick,
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    1::INT AS round_num,
    1::INT AS round_start_count,
    7.0::DOUBLE AS game_time,
    0::BIGINT AS round_start_tick,
    111::BIGINT AS attacker_steam_id,
    'attacker' AS attacker_name,
    2::INT AS attacker_team,
    'ClanZ' AS attacker_clan_name,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS attacker_pos,
    123::INT AS attacker_hltv_id,
    444::BIGINT AS victim_steam_id,
    'victim3' AS victim_name,
    3::INT AS victim_team,
    'ClanD' AS victim_clan_name,
    struct_pack(x := 1.0, y := 1.0, z := 1.0) AS victim_pos,
    790::INT AS victim_hltv_id,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    18::INT AS health_damage,
    0::INT AS armor_damage,
    82::INT AS health_remaining,
    50::INT AS armor_remaining,
    1::INT AS hit_group,
    DATE '2026-04-11' AS match_date,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    FALSE AS is_bomb_planted,
    NULL::BIGINT AS bomb_plant_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant
"""
    )

    sql = pipeline._build_transform_sql("source_view")
    result = con.execute(
        f"""
SELECT tick, attacker_clan_name
FROM ({sql}) AS cleaned_damage_events
ORDER BY tick
"""
    ).fetchall()

    assert result == [(10, "ClanA"), (11, "ClanA"), (12, "ClanA")]


def test_duckdb_schema_validation_warns_on_missing_columns_and_type_mismatches():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.schema_validation = {
        "enabled": True,
        "mode": "warn",
        "required_columns": ["match_id", "tick"],
        "types": {"match_id": "string"},
    }
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)

    con.execute("CREATE OR REPLACE TEMP VIEW schema_source AS SELECT 1::BIGINT AS match_id")
    result = pipeline._validate_schema("schema_source")

    assert result["passed"] is False
    assert result["missing_columns"] == ["tick"]
    assert result["type_mismatches"] == [
        {"column": "match_id", "expected": "string", "actual": "bigint"}
    ]
    assert pipeline.stats["schema_validation"]["passed"] is False


def test_duckdb_schema_validation_fail_mode_raises():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.schema_validation = {
        "enabled": True,
        "mode": "fail",
        "required_columns": ["match_id", "tick"],
    }
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)

    con.execute("CREATE OR REPLACE TEMP VIEW schema_source AS SELECT 1::BIGINT AS match_id")

    with pytest.raises(ValueError, match="Schema validation failed"):
        pipeline._validate_schema("schema_source")


def test_duckdb_filter_translation_handles_spark_style_condition():
    translated = spark_filter_to_sql('~((col("weapon_class") == 5) & col("round_num").isin([0, 1]))')

    assert translated == "NOT ((weapon_class = 5) AND round_num IN (0, 1))"


def test_damage_events_duckdb_translates_config_filter_to_sql():
    config = load_config(str(PIPELINE_DIR / "config.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)

    where_sql = pipeline._build_dq_where()

    assert 'col("' not in where_sql
    assert ".isin(" not in where_sql
    assert "weapon_class = 5" in where_sql
    assert "round_num IN (0, 1)" in where_sql


def test_damage_events_duckdb_caps_high_raw_damage_to_victim_hp_before_hit():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)
    _create_damage_events_source(
        con,
        [
            {
                "tick": 100,
                "health_damage": 109,
                "health_remaining": 0,
            }
        ],
    )

    rows = con.execute(
        f"""
SELECT tick, health_damage
FROM ({pipeline._build_transform_sql('damage_source')}) AS damage_events
ORDER BY tick
"""
    ).fetchall()

    assert rows == [(100, 100)]


def test_damage_events_duckdb_caps_sequential_same_victim_hits():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)
    _create_damage_events_source(
        con,
        [
            {"tick": 100, "health_damage": 35, "health_remaining": 65},
            {"tick": 101, "health_damage": 35, "health_remaining": 30},
            {"tick": 102, "health_damage": 35, "health_remaining": 0},
        ],
    )

    rows = con.execute(
        f"""
SELECT tick, health_damage
FROM ({pipeline._build_transform_sql('damage_source')}) AS damage_events
ORDER BY tick
"""
    ).fetchall()

    assert rows == [(100, 35), (101, 35), (102, 30)]


def test_damage_events_duckdb_caps_using_prior_hit_from_other_attacker():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)
    _create_damage_events_source(
        con,
        [
            {
                "tick": 100,
                "attacker_steam_id": 76561198020000001,
                "health_damage": 70,
                "health_remaining": 30,
            },
            {
                "tick": 101,
                "attacker_steam_id": 76561198020000002,
                "health_damage": 50,
                "health_remaining": 0,
            },
        ],
    )

    rows = con.execute(
        f"""
SELECT attacker_steam_id, health_damage
FROM ({pipeline._build_transform_sql('damage_source')}) AS damage_events
ORDER BY tick
"""
    ).fetchall()

    assert rows == [(76561198020000001, 70), (76561198020000002, 30)]


def test_damage_events_duckdb_applies_damage_range_after_capping():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)
    _create_damage_events_source(
        con,
        [
            {"tick": 100, "health_damage": 109, "armor_damage": 0, "health_remaining": 0},
            {"tick": 101, "health_damage": 10, "armor_damage": 101, "health_remaining": 0},
        ],
    )

    rows = con.execute(
        f"""
SELECT tick, health_damage, armor_damage
FROM ({pipeline._build_transform_sql('damage_source')}) AS damage_events
ORDER BY tick
"""
    ).fetchall()

    assert rows == [(100, 100, 0)]


def test_duckdb_filter_translation_rejects_unsupported_spark_syntax():
    with pytest.raises(ValueError, match="Unsupported Spark filter syntax"):
        spark_filter_to_sql('col("weapon_class").between(1, 2)')


def test_kill_events_duckdb_repair_uses_authoritative_player_states():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_player_states AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_alpha' AS player_name,
    'Orions' AS clan_name,
    76561198000000001::BIGINT AS steam_id_64
UNION ALL
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_bravo' AS player_name,
    'Team Bravo' AS clan_name,
    76561198000000099::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_player_states")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW kill_source AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    100::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    76561198000000000::BIGINT AS killer_steam_id,
    'pl_alpha' AS killer_name,
    'Orions' AS killer_clan_name,
    76561198000000104::BIGINT AS assister_steam_id,
    'pl_bravo' AS assister_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    2::INT AS killer_team,
    3::INT AS victim_team,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1.5::DOUBLE AS distance,
    FALSE AS is_headshot,
    0::INT AS penetrated_objects,
    NULL::MAP(VARCHAR, BIGINT) AS killer_inventory_snapshot,
    NULL::MAP(VARCHAR, BIGINT) AS victim_inventory_snapshot,
    1::INT AS hit_group,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
"""
    )

    row = con.execute(
        f"SELECT killer_steam_id, assister_steam_id FROM ({pipeline._build_transform_sql('kill_source')}) AS repaired"
    ).fetchone()

    assert row == (76561198000000001, 76561198000000099)
    assert pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]["rows_repaired"] == 1
    assert pipeline.stats["steam_id_repair"]["fields"]["assister_steam_id"]["rows_repaired"] == 1


def test_kill_events_duckdb_repairs_assister_with_unique_steam_id_despite_clan_noise():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_player_states AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_charlie' AS player_name,
    'Orchid' AS clan_name,
    76561198990001097::BIGINT AS steam_id_64
UNION ALL
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_charlie' AS player_name,
    'Larkspur Academy' AS clan_name,
    76561198990001097::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_player_states")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW kill_source AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    100::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    76561198000000000::BIGINT AS killer_steam_id,
    'pl_alpha' AS killer_name,
    'Orions' AS killer_clan_name,
    76561198990001104::BIGINT AS assister_steam_id,
    'pl_charlie' AS assister_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    2::INT AS killer_team,
    3::INT AS victim_team,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1.5::DOUBLE AS distance,
    FALSE AS is_headshot,
    0::INT AS penetrated_objects,
    NULL::MAP(VARCHAR, BIGINT) AS killer_inventory_snapshot,
    NULL::MAP(VARCHAR, BIGINT) AS victim_inventory_snapshot,
    1::INT AS hit_group,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
"""
    )

    row = con.execute(
        f"SELECT assister_steam_id FROM ({pipeline._build_transform_sql('kill_source')}) AS repaired"
    ).fetchone()

    assert row == (76561198990001097,)
    assert pipeline.stats["steam_id_repair"]["fields"]["assister_steam_id"]["rows_repaired"] == 1


def test_kill_events_duckdb_repair_uses_authoritative_economy_events():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(
        con,
        config,
        steam_id_authority_source="economy_events",
    )

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_economy_events AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_alpha' AS player_name,
    'Orions' AS clan_name,
    76561198000000001::BIGINT AS steam_id_64
UNION ALL
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_bravo' AS player_name,
    'Team Bravo' AS clan_name,
    76561198000000099::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_economy_events")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW kill_source AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    100::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    76561198000000000::BIGINT AS killer_steam_id,
    'pl_alpha' AS killer_name,
    'Orions' AS killer_clan_name,
    76561198000000104::BIGINT AS assister_steam_id,
    'pl_bravo' AS assister_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    2::INT AS killer_team,
    3::INT AS victim_team,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1.5::DOUBLE AS distance,
    FALSE AS is_headshot,
    0::INT AS penetrated_objects,
    NULL::MAP(VARCHAR, BIGINT) AS killer_inventory_snapshot,
    NULL::MAP(VARCHAR, BIGINT) AS victim_inventory_snapshot,
    1::INT AS hit_group,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
"""
    )

    row = con.execute(
        f"SELECT killer_steam_id, assister_steam_id FROM ({pipeline._build_transform_sql('kill_source')}) AS repaired"
    ).fetchone()

    assert row == (76561198000000001, 76561198000000099)
    assert pipeline.stats["steam_id_authority_source"] == "economy_events"
    assert pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]["rows_repaired"] == 1
    assert pipeline.stats["steam_id_repair"]["fields"]["assister_steam_id"]["rows_repaired"] == 1


def test_kill_events_duckdb_economy_authority_ignores_zero_steam_id():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(
        con,
        config,
        steam_id_authority_source="economy_events",
    )

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_economy_events AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_alpha' AS player_name,
    'Orions' AS clan_name,
    0::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_economy_events")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW kill_source AS
SELECT
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    100::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    76561198000000000::BIGINT AS killer_steam_id,
    'pl_alpha' AS killer_name,
    'Orions' AS killer_clan_name,
    76561198000000104::BIGINT AS assister_steam_id,
    'pl_bravo' AS assister_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    2::INT AS killer_team,
    3::INT AS victim_team,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1.5::DOUBLE AS distance,
    FALSE AS is_headshot,
    0::INT AS penetrated_objects,
    NULL::MAP(VARCHAR, BIGINT) AS killer_inventory_snapshot,
    NULL::MAP(VARCHAR, BIGINT) AS victim_inventory_snapshot,
    1::INT AS hit_group,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
"""
    )

    row = con.execute(
        f"SELECT killer_steam_id FROM ({pipeline._build_transform_sql('kill_source')}) AS repaired"
    ).fetchone()

    assert row == (76561198000000000,)
    assert pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]["rows_repaired"] == 0


def test_damage_events_duckdb_repair_uses_authoritative_economy_events():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(
        con,
        config,
        steam_id_authority_source="economy_events",
    )

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_economy_events AS
SELECT
    303::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-13' AS match_date,
    'pl_delta' AS player_name,
    'Team Pinnacle' AS clan_name,
    76561198020000001::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_economy_events")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW damage_source AS
SELECT
    303::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-13' AS match_date,
    100::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    0::INT AS round_start_tick,
    10.0::DOUBLE AS game_time,
    FALSE AS is_bomb_planted,
    76561198020000000::BIGINT AS attacker_steam_id,
    'pl_delta' AS attacker_name,
    'Team Pinnacle' AS attacker_clan_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1::INT AS hit_group,
    20::INT AS health_damage,
    5::INT AS armor_damage,
    80::INT AS health_remaining,
    95::INT AS armor_remaining,
    2::INT AS attacker_team,
    3::INT AS victim_team,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260413::INT AS match_date_key,
    TIMESTAMP '2026-04-13 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-14' AS ingest_date
"""
    )

    row = con.execute(
        f"SELECT attacker_steam_id FROM ({pipeline._build_transform_sql('damage_source')}) AS repaired"
    ).fetchone()

    assert row == (76561198020000001,)
    assert pipeline.stats["steam_id_repair"]["fields"]["attacker_steam_id"]["rows_repaired"] == 1


def test_bomb_events_duckdb_repair_uses_authoritative_economy_events():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = BombEventsDuckDBPipeline(
        con,
        config,
        steam_id_authority_source="economy_events",
    )

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_economy_events AS
SELECT
    404::BIGINT AS match_id,
    3::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_echo' AS player_name,
    'Team Cobalt' AS clan_name,
    76561198030000001::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_economy_events")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW bomb_source AS
SELECT
    404::BIGINT AS match_id,
    3::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    1::INT AS round_num,
    1::INT AS round_start_count,
    100::BIGINT AS tick,
    10::BIGINT AS start_tick,
    20::BIGINT AS end_tick,
    'pickup' AS event_type,
    76561198030000016::BIGINT AS player_steam_id,
    'pl_echo' AS player_name,
    'Team Cobalt' AS player_clan_name,
    2::INT AS player_team,
    65::INT AS bomb_site_code,
    0::BIGINT AS round_start_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant,
    FALSE AS is_bomb_planted,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
"""
    )

    row = con.execute(
        f"SELECT player_steam_id FROM ({pipeline._build_transform_sql('bomb_source')}) AS repaired"
    ).fetchone()

    assert row == (76561198030000001,)
    assert pipeline.stats["steam_id_repair"]["fields"]["player_steam_id"]["rows_repaired"] == 1


def test_kill_events_duckdb_economy_authority_missing_columns_disable_repair(monkeypatch):
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(
        con,
        config,
        steam_id_authority_source="economy_events",
    )

    monkeypatch.setattr(
        pipeline,
        "_get_source_columns",
        lambda path: ["match_id", "map_partition", "match_date", "player_name", "player_clan_name"],
    )

    assert pipeline._ensure_authoritative_player_states_view() is None
    assert (
        pipeline._authoritative_player_states_status["reason"]
        == "authoritative_economy_events_missing_columns:steam_id_64"
    )


def test_kill_events_duckdb_economy_authority_loader_projects_canonical_view(monkeypatch):
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    # The authority table is an s3:// path (faked below), so the pipeline
    # needs lake settings; the faked DeltaTable never talks to the network.
    pipeline = KillEventsDuckDBPipeline(
        con,
        config,
        lake_settings=fake_lake_settings(),
        steam_id_authority_source="economy_events",
        match_date_start="2026-04-11",
        match_date_end="2026-04-11",
    )

    authoritative_table = pa.table(
        {
            "match_id": [101],
            "map_partition": [1],
            "match_date": [date(2026, 4, 11)],
            "player_name": ["pl_alpha"],
            "player_clan_name": ["Orions"],
            "player_steam_id": [76561198000000001],
        }
    )

    import deltalake

    monkeypatch.setattr(
        pipeline,
        "_get_source_columns",
        lambda path: authoritative_table.column_names,
    )
    monkeypatch.setattr(
        deltalake,
        "DeltaTable",
        lambda *args, **kwargs: FakeDeltaTable(authoritative_table),
    )

    view_name = pipeline._ensure_authoritative_player_states_view()
    rows = con.execute(
        f"SELECT match_id, map_partition, match_date, player_name, clan_name, steam_id_64 FROM {view_name}"
    ).fetchall()

    assert rows == [(101, 1, date(2026, 4, 11), "pl_alpha", "Orions", 76561198000000001)]
    assert "economy_events" in pipeline._authoritative_player_states_status["authoritative_source"]


def test_kill_events_duckdb_silver_economy_authority_uses_silver_path(monkeypatch):
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(
        con,
        config,
        lake_settings=fake_lake_settings(),
        steam_id_authority_source="economy_events",
        steam_id_authority_layer="silver",
        match_date_start="2026-04-11",
        match_date_end="2026-04-11",
    )

    authoritative_table = pa.table(
        {
            "match_id": [101],
            "map_partition": [1],
            "match_date": [date(2026, 4, 11)],
            "player_name": ["pl_alpha"],
            "player_clan_name": ["Orions"],
            "player_steam_id": [76561198000000001],
        }
    )
    captured = {}

    import deltalake

    monkeypatch.setattr(
        pipeline,
        "_get_source_columns",
        lambda path: authoritative_table.column_names,
    )

    def _fake_delta_table(path, **kwargs):
        captured["path"] = path
        return FakeDeltaTable(authoritative_table)

    monkeypatch.setattr(deltalake, "DeltaTable", _fake_delta_table)

    view_name = pipeline._ensure_authoritative_player_states_view()
    rows = con.execute(
        f"SELECT match_id, map_partition, match_date, player_name, clan_name, steam_id_64 FROM {view_name}"
    ).fetchall()

    assert captured["path"] == config.get_silver_table_path("economy_events").replace("s3a://", "s3://")
    assert rows == [(101, 1, date(2026, 4, 11), "pl_alpha", "Orions", 76561198000000001)]
    assert pipeline.stats["steam_id_authority_layer"] == "silver"
    assert pipeline._authoritative_player_states_status["authoritative_layer"] == "silver"
    assert pipeline._authoritative_player_states_status["authoritative_source_entity"] == "economy_events"


def test_kill_events_duckdb_rejects_invalid_steam_id_authority_layer():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")

    with pytest.raises(ValueError, match="steam_id_authority_layer"):
        KillEventsDuckDBPipeline(
            con,
            config,
            steam_id_authority_layer="invalid_layer",
        )


def test_kill_events_duckdb_economy_authority_day_loader_uses_canonical_columns():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(
        con,
        config,
        steam_id_authority_source="economy_events",
    )

    authoritative_table = pa.table(
        {
            "match_id": [101],
            "map_partition": [1],
            "match_date": [date(2026, 4, 11)],
            "player_name": ["pl_alpha"],
            "player_clan_name": ["Orions"],
            "player_steam_id": [76561198000000001],
        }
    )
    pipeline._authoritative_delta_table = FakeDeltaTable(authoritative_table)
    pipeline._authoritative_source_columns = authoritative_table.column_names

    loaded = pipeline._load_authoritative_day("2026-04-11")

    assert loaded.column_names == AUTHORITATIVE_PLAYER_STATE_COLUMNS
    assert loaded.to_pylist() == [
        {
            "match_id": 101,
            "map_partition": 1,
            "match_date": date(2026, 4, 11),
            "player_name": "pl_alpha",
            "clan_name": "Orions",
            "steam_id_64": 76561198000000001,
        }
    ]


def test_economy_events_arrow_chunk_projection_normalizes_zero_map_partition():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = EconomyEventsDuckDBPipeline(con, config)
    pipeline._source_columns = ["match_id", "map_partition", "match_date", "tick"]

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW raw_economy_source AS
SELECT
    101::BIGINT AS match_id,
    0::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    100::BIGINT AS tick
"""
    )

    sql = pipeline._build_projected_source_sql("raw_economy_source")
    rows = con.execute(
        f"""
SELECT map_partition
FROM ({sql}) AS economy_source
"""
    ).fetchall()

    assert normalized_map_partition_projection_sql() in sql
    assert rows == [(1,)]


def test_bomb_events_duckdb_repair_skips_missing_clan():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = BombEventsDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW authoritative_player_states AS
SELECT
    404::BIGINT AS match_id,
    3::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    'pl_echo' AS player_name,
    'Team Cobalt' AS clan_name,
    76561198030000001::BIGINT AS steam_id_64
"""
    )
    pipeline.set_authoritative_player_states_view("authoritative_player_states")

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW bomb_source AS
SELECT
    404::BIGINT AS match_id,
    3::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    1::INT AS round_num,
    1::INT AS round_start_count,
    100::BIGINT AS tick,
    10::BIGINT AS start_tick,
    20::BIGINT AS end_tick,
    'pickup' AS event_type,
    76561198030000016::BIGINT AS player_steam_id,
    'pl_echo' AS player_name,
    'Team Cobalt' AS player_clan_name,
    2::INT AS player_team,
    65::INT AS bomb_site_code,
    0::BIGINT AS round_start_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant,
    FALSE AS is_bomb_planted,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
UNION ALL
SELECT
    404::BIGINT AS match_id,
    3::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    1::INT AS round_num,
    1::INT AS round_start_count,
    101::BIGINT AS tick,
    10::BIGINT AS start_tick,
    20::BIGINT AS end_tick,
    'drop' AS event_type,
    76561198030000032::BIGINT AS player_steam_id,
    'pl_foxtrot' AS player_name,
    NULL AS player_clan_name,
    2::INT AS player_team,
    65::INT AS bomb_site_code,
    0::BIGINT AS round_start_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant,
    FALSE AS is_bomb_planted,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
"""
    )

    rows = con.execute(
        f"SELECT player_name, player_steam_id FROM ({pipeline._build_transform_sql('bomb_source')}) AS repaired ORDER BY tick"
    ).fetchall()

    assert rows == [("pl_echo", 76561198030000001), ("pl_foxtrot", 76561198030000032)]
    assert pipeline.stats["steam_id_repair"]["fields"]["player_steam_id"]["rows_repaired"] == 1
    assert pipeline.stats["steam_id_repair"]["fields"]["player_steam_id"]["skipped_missing_key"] == 1


def test_team_states_duckdb_read_bronze_uses_arrow_backed_reader():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = TeamStatesDuckDBPipeline(
        con,
        config,
        match_date_start="2026-04-11",
        match_date_end="2026-04-11",
    )

    bronze_table = pa.table(
        {
            "match_id": [101],
            "map_partition": [1],
            "match_date": [date(2026, 4, 11)],
            "round_num": [1],
            "team": [2],
        }
    )
    fake_delta = FakeDeltaTable(bronze_table)
    pipeline._delta_table = fake_delta
    pipeline._source_columns = bronze_table.column_names

    view_name = pipeline.read_bronze()
    rows = con.execute(f"SELECT match_id, map_partition, match_date FROM {view_name}").fetchall()

    assert rows == []
    assert pipeline._cached_day_specs == ["2026-04-11"]
    assert fake_delta.calls[0]["partitions"] == [("match_date", ">=", "2026-04-11"), ("match_date", "<=", "2026-04-11")]
    assert fake_delta.calls[0]["columns"] == bronze_table.column_names
    assert "match_id" in str(fake_delta.calls[0]["filters"])
    assert "-1" in str(fake_delta.calls[0]["filters"])
    assert fake_delta.calls[1] == {
        "partitions": [("match_date", ">=", "2026-04-11"), ("match_date", "<=", "2026-04-11")],
        "columns": ["match_date"],
        "filters": None,
    }
    assert fake_delta.calls[2] == {
        "partitions": [("match_date", "=", "2026-04-11")],
        "columns": ["match_date"],
        "filters": None,
    }
    assert pipeline.stats["bronze_record_count"] == 1


def test_weapon_fire_events_duckdb_read_bronze_discovers_day_match_chunks():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = WeaponFireEventsDuckDBPipeline(
        con,
        config,
        match_date_start="2026-04-11",
        match_date_end="2026-04-12",
    )

    bronze_table = pa.table(
        {
            "match_id": [101, 102, 201],
            "map_partition": [1, 1, 2],
            "match_date": [
                date(2026, 4, 11),
                date(2026, 4, 11),
                date(2026, 4, 12),
            ],
            "round_num": [1, 1, 2],
            "tick": [100, 120, 140],
            "shooter_steam_id": [
                76561198000000001,
                76561198000000002,
                76561198000000003,
            ],
            "weapon_type": [301, 302, 303],
            "ammo_in_clip": [30, 29, 28],
            "ammo_reserve": [90, 90, 60],
        }
    )
    fake_delta = FakeDeltaTable(bronze_table)
    pipeline._delta_table = fake_delta
    pipeline._source_columns = bronze_table.column_names

    view_name = pipeline.read_bronze()
    rows = con.execute(f"SELECT match_id, match_date FROM {view_name}").fetchall()

    assert rows == []
    assert pipeline._cached_chunk_specs == [
        ("2026-04-11", "101"),
        ("2026-04-11", "102"),
        ("2026-04-12", "201"),
    ]
    assert pipeline.stats["bronze_record_count"] == 3


def test_bomb_events_duckdb_read_bronze_uses_arrow_backed_reader():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    pipeline = BombEventsDuckDBPipeline(
        con,
        config,
        match_date_start="2026-04-11",
        match_date_end="2026-04-11",
    )

    bronze_table = pa.table(
        {
            "match_id": [404],
            "map_partition": [3],
            "match_date": [date(2026, 4, 11)],
            "event_type": ["pickup"],
        }
    )
    fake_delta = FakeDeltaTable(bronze_table)
    pipeline._delta_table = fake_delta
    pipeline._source_columns = bronze_table.column_names

    view_name = pipeline.read_bronze()
    rows = con.execute(f"SELECT match_id, map_partition, event_type FROM {view_name}").fetchall()

    assert rows == [(404, 3, "pickup")]
    assert fake_delta.calls == [
        {
            "partitions": [("match_date", ">=", "2026-04-11"), ("match_date", "<=", "2026-04-11")],
            "columns": bronze_table.column_names,
            "filters": None,
        }
    ]
    assert pipeline.stats["bronze_record_count"] == 1


def test_team_states_duckdb_run_processes_one_day_at_a_time():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.schema_validation["enabled"] = False
    con = duckdb.connect(":memory:")

    class DayOnlyTeamStatesPipeline(TeamStatesDuckDBPipeline):
        def _build_transform_sql(self, source_table: str) -> str:
            return f"SELECT match_date, match_id, map_partition FROM {source_table}"

    pipeline = DayOnlyTeamStatesPipeline(
        con,
        config,
        match_date_start="2026-04-11",
        match_date_end="2026-04-12",
    )

    bronze_table = pa.table(
        {
            "match_id": [101, 102],
            "map_partition": [1, 1],
            "match_date": [date(2026, 4, 11), date(2026, 4, 12)],
            "round_num": [1, 1],
            "tick": [100, 120],
        }
    )
    fake_delta = FakeDeltaTable(bronze_table)
    pipeline._delta_table = fake_delta
    pipeline._source_columns = bronze_table.column_names

    result = pipeline.run(write_output=False)

    assert result.num_rows == 0
    assert pipeline.stats["chunks_processed"] == 2
    assert pipeline.stats["silver_record_count"] == 2
    day_load_calls = [
        call for call in fake_delta.calls
        if call["columns"] == bronze_table.column_names and call["filters"] is None
    ]
    assert day_load_calls == [
        {
            "partitions": [("match_date", "=", "2026-04-11")],
            "columns": bronze_table.column_names,
            "filters": None,
        },
        {
            "partitions": [("match_date", "=", "2026-04-12")],
            "columns": bronze_table.column_names,
            "filters": None,
        },
    ]


def test_bomb_events_duckdb_split_keeps_current_bronze_event_names_and_real_bomb_sites():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.schema_validation["enabled"] = False
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = RecordingBombSplitPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW bomb_source AS
SELECT
    404::BIGINT AS match_id,
    3::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    1::INT AS round_num,
    1::INT AS round_start_count,
    100::BIGINT AS tick,
    90::BIGINT AS start_tick,
    100::BIGINT AS end_tick,
    'pickup' AS event_type,
    'plant_1' AS plant_attempt_id,
    76561198030000001::BIGINT AS player_steam_id,
    'pl_echo' AS player_name,
    'Team Cobalt' AS player_clan_name,
    2::INT AS player_team,
    0::INT AS bomb_site_code,
    0::BIGINT AS round_start_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant,
    FALSE AS is_bomb_planted,
    0::BIGINT AS bomb_plant_tick,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 110::BIGINT, 100::BIGINT, 110::BIGINT,
    'drop', 'plant_1', 76561198030000001::BIGINT, 'pl_echo', 'Team Cobalt', 2::INT, 0::INT,
    0::BIGINT, NULL::DOUBLE, NULL::DOUBLE, FALSE, 0::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 120::BIGINT, 115::BIGINT, 120::BIGINT,
    'plant_start', 'plant_1', 76561198030000001::BIGINT, 'pl_echo', 'Team Cobalt', 2::INT, 0::INT,
    0::BIGINT, NULL::DOUBLE, NULL::DOUBLE, FALSE, 0::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 130::BIGINT, 120::BIGINT, 130::BIGINT,
    'plant', 'plant_1', 76561198030000001::BIGINT, 'pl_echo', 'Team Cobalt', 2::INT, 65::INT,
    0::BIGINT, NULL::DOUBLE, NULL::DOUBLE, TRUE, 130::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 140::BIGINT, 135::BIGINT, 140::BIGINT,
    'plant_aborted', 'plant_2', 76561198030000001::BIGINT, 'pl_echo', 'Team Cobalt', 2::INT, 66::INT,
    0::BIGINT, NULL::DOUBLE, NULL::DOUBLE, FALSE, 0::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 200::BIGINT, 195::BIGINT, 200::BIGINT,
    'defuse_start', 'plant_1', 76561198030000002::BIGINT, 'pl_foxtrot', 'Team Cobalt', 3::INT, 0::INT,
    0::BIGINT, 30.0::DOUBLE, 5.0::DOUBLE, TRUE, 130::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 210::BIGINT, 200::BIGINT, 210::BIGINT,
    'defuse', 'plant_1', 76561198030000002::BIGINT, 'pl_foxtrot', 'Team Cobalt', 3::INT, 65::INT,
    0::BIGINT, 25.0::DOUBLE, 10.0::DOUBLE, TRUE, 130::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
UNION ALL
SELECT
    404::BIGINT, 3::BIGINT, DATE '2026-04-11', 1::INT, 1::INT, 220::BIGINT, 215::BIGINT, 220::BIGINT,
    'defuse_aborted', 'plant_2', 76561198030000002::BIGINT, 'pl_foxtrot', 'Team Cobalt', 3::INT, 66::INT,
    0::BIGINT, 25.0::DOUBLE, 10.0::DOUBLE, TRUE, 130::BIGINT, 'de_dust2', 9001::BIGINT, 20260411::INT,
    TIMESTAMP '2026-04-11 10:00:00', 77::BIGINT, 'Major', 11::BIGINT, 22::BIGINT, 'Team One',
    'Team Two', 1001::INT, 1002::INT, DATE '2026-04-12'
"""
    )

    pipeline.run(write_output=True)

    bomb_pickup_drop_rows = pipeline.recorded_tables["bomb_pickup_drop_events"].to_pylist()
    bomb_plant_event_rows = pipeline.recorded_tables["bomb_plant_events"].to_pylist()
    bomb_defuse_rows = pipeline.recorded_tables["bomb_defuses"].to_pylist()

    assert {(row["event_type"], row["bomb_site"]) for row in bomb_pickup_drop_rows} == {
        ("pickup", "Unknown"),
        ("drop", "Unknown"),
    }
    assert {(row["event_type"], row["bomb_site"]) for row in bomb_plant_event_rows} == {
        ("plant_start", "Unknown"),
        ("plant", "A"),
        ("plant_aborted", "B"),
    }
    assert {(row["event_type"], row["bomb_site"]) for row in bomb_defuse_rows} == {
        ("defuse_start", "Unknown"),
        ("defuse", "A"),
        ("defuse_aborted", "B"),
    }
