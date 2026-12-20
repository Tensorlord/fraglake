from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import pytest
from fake_lake_settings import fake_lake_settings

pytest.importorskip("boto3")

MODULE_PATH = Path(__file__).resolve().parents[1] / "tools" / "duckdb_sampling32_rebuild.py"
SPEC = importlib.util.spec_from_file_location("duckdb_sampling32_rebuild", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
MODULE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)

BuildConfig = MODULE.BuildConfig
Sampling32Rebuilder = MODULE.Sampling32Rebuilder
build_config_from_args = MODULE.build_config_from_args
rewrite_create_table_ddl = MODULE.rewrite_create_table_ddl


def test_storage_options_come_from_the_lake_settings_with_single_writer_opt_in(tmp_path: Path):
    options = _build_config(tmp_path).storage_options
    assert options["AWS_ENDPOINT_URL"] == "https://s3.waw.io.cloud.ovh.net"
    assert options["AWS_REGION"] == "waw"
    assert options["AWS_ALLOW_HTTP"] == "false"
    assert options["AWS_S3_ALLOW_UNSAFE_RENAME"] == "true"
    assert "FAKESECRETKEY" not in repr(options)


class _UnusedS3Client:
    pass


class _ExecuteResult:
    def __init__(self, *, row: tuple[object, ...] | None = None, rows: list[tuple[object, ...]] | None = None):
        self._row = row
        self._rows = rows or []

    def fetchone(self):
        return self._row

    def fetchall(self):
        return list(self._rows)


class _UnusedConnection:
    def execute(self, sql: str):
        raise AssertionError(f"Unexpected SQL execution: {sql}")


def _build_config(tmp_path: Path, **overrides) -> BuildConfig:
    values = {
        "mode": "build",
        "tables": ("player_states",),
        "build_id": "20260421T120000Z",
        "source_root": "s3a://example-legacy-lake-bucket/bronze",
        "target_root": "s3a://example-legacy-lake-bucket/bronze_sampling32",
        "match_date_from": None,
        "match_date_to": None,
        "threads": 2,
        "memory_limit": "4GB",
        "temp_directory": str(tmp_path / "duckdb-tmp"),
        "target_file_size_bytes": 256 * 1024 * 1024,
        "keep_staging": False,
        "dry_run": False,
        "lake_settings": fake_lake_settings(),
        "trino_host": "localhost",
        "trino_port": 8088,
        "trino_user": "trino",
        "trino_catalog": "main",
        "source_schema": "bronze",
        "target_schema": "bronze_sampling32",
        "backup_schema": "bronze_sampling4_backup",
    }
    values.update(overrides)
    return BuildConfig(**values)


class _RecordingRebuilder(Sampling32Rebuilder):
    def __init__(
        self,
        config: BuildConfig,
        *,
        source_files_by_day: dict[str, list[str]],
        target_exists: bool = True,
        manifest_by_day: dict[str, list[str]] | None = None,
        target_files_by_day: dict[str, list[str]] | None = None,
        con=None,
    ):
        super().__init__(
            config,
            con=con or _UnusedConnection(),
            s3_client=_UnusedS3Client(),
            trino_runner=None,
        )
        self._source_files_by_day = {day: list(files) for day, files in source_files_by_day.items()}
        self._target_exists = target_exists
        self._manifest_by_day = {day: list(files) for day, files in (manifest_by_day or {}).items()}
        self._target_files_by_day = {day: list(files) for day, files in (target_files_by_day or {}).items()}
        self.write_calls: list[dict[str, object]] = []
        self.saved_manifests: list[dict[str, object]] = []

    def list_source_files_by_day(self, table: str) -> dict[str, list[str]]:
        return {day: list(files) for day, files in self._source_files_by_day.items()}

    def list_target_files_by_day(self, table: str) -> dict[str, list[str]]:
        return {day: list(files) for day, files in self._target_files_by_day.items()}

    def stream_source_file(self, source_file_uri: str) -> str:
        return f"file:{source_file_uri}"

    def write_delta(
        self,
        uri: str,
        reader: object,
        *,
        mode: str,
        partition_by: list[str] | None = None,
        predicate: str | None = None,
    ) -> None:
        self.write_calls.append(
            {
                "uri": uri,
                "reader": reader,
                "mode": mode,
                "partition_by": partition_by,
                "predicate": predicate,
            }
        )

    def delta_table_exists(self, uri: str) -> bool:
        return self._target_exists

    def load_day_manifest(self, table: str, day: str) -> list[str]:
        return list(self._manifest_by_day.get(day, []))

    def save_day_manifest(self, table: str, day: str, processed_source_files) -> None:
        processed = sorted({str(value) for value in processed_source_files})
        self._manifest_by_day[day] = processed
        self.saved_manifests.append({"table": table, "match_date": day, "processed_source_files": processed})


class _ValidateConnection:
    def execute(self, sql: str):
        normalized = " ".join(sql.split())
        if "FULL OUTER JOIN target_counts t ON s.match_date = t.match_date AND s.match_id = t.match_id AND s.map_partition = t.map_partition" in normalized:
            return _ExecuteResult(rows=[])
        if "FULL OUTER JOIN target_counts t ON s.match_date = t.match_date" in normalized:
            return _ExecuteResult(rows=[])
        raise AssertionError(f"Unexpected SQL execution: {sql}")


class _ValidateRebuilder(_RecordingRebuilder):
    def _count_scalar(self, sql: str) -> int:
        if "mod(CAST(tick AS BIGINT), 32) <> 0" in sql:
            return 0
        return 100


class _FakeTrinoRunner:
    def __init__(self, ddl: str):
        self.ddl = ddl
        self.fetch_statements: list[str] = []
        self.executed: list[str] = []

    def fetch_one(self, sql: str):
        self.fetch_statements.append(sql)
        return {"Create Table": self.ddl}

    def execute(self, sql: str):
        self.executed.append(sql)
        return []


def test_build_file_sql_uses_single_file_and_sampling32_filter(tmp_path: Path):
    config = _build_config(tmp_path)
    rebuilder = Sampling32Rebuilder(
        config,
        con=_UnusedConnection(),
        s3_client=_UnusedS3Client(),
        trino_runner=None,
    )

    sql = rebuilder.build_file_sql(
        "s3://example-legacy-lake-bucket/bronze/player_states/match_date=2026-04-12/part-00000.snappy.parquet"
    )

    assert "read_parquet('s3://example-legacy-lake-bucket/bronze/player_states/match_date=2026-04-12/part-00000.snappy.parquet')" in sql
    assert "delta_scan" not in sql
    assert "mod(CAST(tick AS BIGINT), 32) = 0" in sql


def test_build_day_writes_source_files_directly_to_final_table(tmp_path: Path):
    config = _build_config(tmp_path)
    source_files = [
        "s3://example-legacy-lake-bucket/bronze/player_states/match_date=2026-04-12/part-00000.parquet",
        "s3://example-legacy-lake-bucket/bronze/player_states/match_date=2026-04-12/part-00001.parquet",
    ]
    rebuilder = _RecordingRebuilder(
        config,
        source_files_by_day={"2026-04-12": source_files},
        target_exists=True,
    )

    result = rebuilder.build_day("player_states", "2026-04-12")

    assert result == {
        "table": "player_states",
        "match_date": "2026-04-12",
        "source_file_count": 2,
        "processed_source_file_count": 2,
        "pending_source_file_count": 2,
        "final_path": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/player_states",
        "manifest_path": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/manifests/player_states/2026-04-12.json",
        "source_files_written": 2,
        "source_files_skipped": 0,
        "written": True,
    }
    assert rebuilder.write_calls == [
        {
            "uri": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/player_states",
            "reader": f"file:{source_files[0]}",
            "mode": "overwrite",
            "partition_by": ["match_date"],
            "predicate": "match_date = '2026-04-12'",
        },
        {
            "uri": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/player_states",
            "reader": f"file:{source_files[1]}",
            "mode": "append",
            "partition_by": ["match_date"],
            "predicate": None,
        },
    ]
    assert rebuilder.saved_manifests == [
        {
            "table": "player_states",
            "match_date": "2026-04-12",
            "processed_source_files": [source_files[0]],
        },
        {
            "table": "player_states",
            "match_date": "2026-04-12",
            "processed_source_files": source_files,
        },
    ]


def test_build_day_resume_skips_already_processed_files(tmp_path: Path):
    config = _build_config(tmp_path)
    source_files = [
        "s3://example-legacy-lake-bucket/bronze/team_states/match_date=2026-04-10/part-00000.parquet",
        "s3://example-legacy-lake-bucket/bronze/team_states/match_date=2026-04-10/part-00001.parquet",
    ]
    rebuilder = _RecordingRebuilder(
        config,
        source_files_by_day={"2026-04-10": source_files},
        target_exists=True,
        manifest_by_day={"2026-04-10": [source_files[0]]},
    )

    result = rebuilder.build_day("team_states", "2026-04-10")

    assert result["source_files_written"] == 1
    assert result["source_files_skipped"] == 1
    assert result["written"] is True
    assert rebuilder.write_calls == [
        {
            "uri": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/team_states",
            "reader": f"file:{source_files[1]}",
            "mode": "append",
            "partition_by": ["match_date"],
            "predicate": None,
        }
    ]


def test_build_day_dry_run_skips_writes_and_manifests(tmp_path: Path):
    config = _build_config(tmp_path, dry_run=True)
    rebuilder = _RecordingRebuilder(
        config,
        source_files_by_day={"2026-04-10": ["s3://example-legacy-lake-bucket/bronze/team_states/match_date=2026-04-10/part-00000.parquet"]},
        target_exists=True,
    )

    result = rebuilder.build_day("team_states", "2026-04-10")

    assert result == {
        "table": "team_states",
        "match_date": "2026-04-10",
        "source_file_count": 1,
        "processed_source_file_count": 0,
        "pending_source_file_count": 1,
        "final_path": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/team_states",
        "manifest_path": "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/manifests/team_states/2026-04-10.json",
        "source_files_written": 0,
        "source_files_skipped": 0,
        "written": False,
    }
    assert rebuilder.write_calls == []
    assert rebuilder.saved_manifests == []


def test_validate_table_reports_file_count_mismatches(tmp_path: Path):
    config = _build_config(tmp_path)
    rebuilder = _ValidateRebuilder(
        config,
        source_files_by_day={
            "2026-04-10": ["s1", "s2"],
            "2026-04-11": ["s3"],
        },
        target_files_by_day={
            "2026-04-10": ["t1"],
            "2026-04-11": ["t2"],
        },
        target_exists=True,
        con=_ValidateConnection(),
    )

    result = rebuilder.validate_table("player_states")

    assert result["source_file_count"] == 3
    assert result["target_file_count"] == 2
    assert result["per_day_file_mismatches"] == [
        {
            "match_date": "2026-04-10",
            "source_file_count": 2,
            "target_file_count": 1,
        }
    ]
    assert result["target_exists"] is True
    assert result["ok"] is False


def test_rewrite_create_table_ddl_updates_name_and_location():
    source_ddl = """
CREATE TABLE main.bronze.player_states (
   tick bigint,
   match_date date
)
WITH (
   location = 's3a://example-legacy-lake-bucket/bronze/player_states',
   partitioned_by = ARRAY['match_date']
)
""".strip()

    rewritten = rewrite_create_table_ddl(
        source_ddl,
        "main.bronze_sampling32.player_states",
        "s3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/player_states",
    )

    assert rewritten.startswith("CREATE TABLE main.bronze_sampling32.player_states (")
    assert "location = 's3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/player_states'" in rewritten
    assert "partitioned_by = ARRAY['match_date']" in rewritten


def test_cutover_creates_backup_shadow_and_repoints_source(tmp_path: Path):
    source_ddl = """
CREATE TABLE main.bronze.team_states (
   tick bigint,
   match_date date
)
WITH (
   location = 's3a://example-legacy-lake-bucket/bronze/team_states',
   partitioned_by = ARRAY['match_date']
)
""".strip()
    runner = _FakeTrinoRunner(source_ddl)
    config = _build_config(tmp_path, tables=("team_states",))
    rebuilder = Sampling32Rebuilder(
        config,
        con=_UnusedConnection(),
        s3_client=_UnusedS3Client(),
        trino_runner=runner,
    )

    result = rebuilder.cutover()

    assert result["executed"] is True
    joined = "\n".join(runner.executed)
    assert "CREATE SCHEMA IF NOT EXISTS main.bronze_sampling32" in joined
    assert "CREATE SCHEMA IF NOT EXISTS main.bronze_sampling4_backup" in joined
    assert "DROP TABLE IF EXISTS main.bronze_sampling4_backup.team_states" in joined
    assert "DROP TABLE IF EXISTS main.bronze_sampling32.team_states" in joined
    assert "DROP TABLE IF EXISTS main.bronze.team_states" in joined
    assert "location = 's3a://example-legacy-lake-bucket/bronze/team_states'" in joined
    assert "location = 's3a://example-legacy-lake-bucket/bronze_sampling32/builds/20260421T120000Z/team_states'" in joined


def test_build_config_from_args_creates_temp_dir_and_parses_keep_staging(tmp_path: Path):
    temp_directory = tmp_path / "spill"
    args = type(
        "Args",
        (),
        {
            "mode": "build",
            "tables": "player_states,team_states",
            "build_id": "20260421T120000Z",
            "source_root": "s3a://example-legacy-lake-bucket/bronze",
            "target_root": "s3a://example-legacy-lake-bucket/bronze_sampling32",
            "match_date_from": "2026-04-10",
            "match_date_to": "2026-04-12",
            "threads": 2,
            "memory_limit": "4GB",
            "temp_directory": str(temp_directory),
            "target_file_size_bytes": 268435456,
            "keep_staging": "true",
            "dry_run": False,
            "trino_host": "localhost",
            "trino_port": 8088,
            "trino_user": "trino",
            "trino_catalog": "main",
            "source_schema": "bronze",
            "target_schema": "bronze_sampling32",
            "backup_schema": "bronze_sampling4_backup",
        },
    )()

    config = build_config_from_args(args, fake_lake_settings())

    assert config.tables == ("player_states", "team_states")
    assert config.match_date_from == "2026-04-10"
    assert config.match_date_to == "2026-04-12"
    assert config.keep_staging is True
    assert temp_directory.exists()


def test_build_config_from_args_rejects_inverted_date_window(tmp_path: Path):
    args = type(
        "Args",
        (),
        {
            "mode": "build",
            "tables": "player_states",
            "build_id": "20260421T120000Z",
            "source_root": "s3a://example-legacy-lake-bucket/bronze",
            "target_root": "s3a://example-legacy-lake-bucket/bronze_sampling32",
            "match_date_from": "2026-04-12",
            "match_date_to": "2026-04-10",
            "threads": 2,
            "memory_limit": "4GB",
            "temp_directory": str(tmp_path / "spill"),
            "target_file_size_bytes": 268435456,
            "keep_staging": "false",
            "dry_run": False,
            "trino_host": "localhost",
            "trino_port": 8088,
            "trino_user": "trino",
            "trino_catalog": "main",
            "source_schema": "bronze",
            "target_schema": "bronze_sampling32",
            "backup_schema": "bronze_sampling4_backup",
        },
    )()

    with pytest.raises(ValueError, match="match_date_from cannot be greater"):
        build_config_from_args(args, fake_lake_settings())
