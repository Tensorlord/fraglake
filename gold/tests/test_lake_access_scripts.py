"""Gold ops scripts take their lake connection from ``cs_platform_common.lake_access``.

Covers ``gold/benchmark_delta_data_skipping.py`` and ``gold/scripts/t6_postrun_spot_check.py``.
Every test injects a fake environment mapping and a fake ``duckdb`` module / ``DeltaTable``, so
no object store, network or real variable is involved; the process environment is stripped of
every lake-related name first. Expected values come from the object-storage contract page
(docs/development.md#configuration-and-secrets): five required ``OVH_S3_*`` variables, no
default for any of them, https only, secrets never printed, no environment read at import time.
"""

from __future__ import annotations

import ast
import importlib.util
import os
import re
import sys
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

GOLD_DIR = Path(__file__).resolve().parents[1]
if str(GOLD_DIR) not in sys.path:
    sys.path.insert(0, str(GOLD_DIR))

BENCHMARK = GOLD_DIR / "benchmark_delta_data_skipping.py"
SPOT_CHECK = GOLD_DIR / "scripts" / "t6_postrun_spot_check.py"

ACCESS_KEY = "AKFAKEACCESSKEY"
SECRET_KEY = "SKFAKESECRETKEY"
BUCKET = "cs-test-lake"
CONTRACT_VARS = (
    "OVH_S3_ENDPOINT_URL",
    "OVH_S3_ACCESS_KEY_ID",
    "OVH_S3_SECRET_ACCESS_KEY",
    "OVH_S3_BUCKET",
    "OVH_S3_REGION",
)
STRIPPED_PREFIXES = ("OVH_S3_", "MINIO_", "S3_", "CS2_MINIO_", "CS2_AGENT_", "AWS_", "GOLD_PREFIX")


def _valid_env() -> dict[str, str]:
    return {
        "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
        "OVH_S3_ACCESS_KEY_ID": ACCESS_KEY,
        "OVH_S3_SECRET_ACCESS_KEY": SECRET_KEY,
        "OVH_S3_BUCKET": BUCKET,
        "OVH_S3_REGION": "waw",
    }


@pytest.fixture(autouse=True)
def hermetic_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """No ambient credential or endpoint of any naming scheme reaches a script under test."""
    for name in list(os.environ):
        if name.startswith(STRIPPED_PREFIXES):
            monkeypatch.delenv(name)


def _load(path: Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(name, None)
    return module


@pytest.fixture
def benchmark() -> Any:
    return _load(BENCHMARK, "benchmark_delta_data_skipping_under_test")


@pytest.fixture
def spot_check() -> Any:
    return _load(SPOT_CHECK, "t6_postrun_spot_check_under_test")


class FakeConnection:
    def __init__(self, log: list[str], rows: list[tuple[Any, ...]]) -> None:
        self.log = log
        self.rows = rows
        self.closed = False

    def execute(self, sql: str) -> FakeConnection:
        self.log.append(sql)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def close(self) -> None:
        self.closed = True


class FakeDuckdb:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.log: list[str] = []
        self.rows = rows or []
        self.connections: list[FakeConnection] = []
        self.connect_args: list[str] = []

    def connect(self, database: str) -> FakeConnection:
        self.connect_args.append(database)
        connection = FakeConnection(self.log, self.rows)
        self.connections.append(connection)
        return connection


@pytest.fixture
def preflights(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, float]]:
    """Replace the TCP preflight with a recorder (the real one dials the network)."""
    calls: list[tuple[str, float]] = []

    def record(settings: Any, *, timeout_seconds: float) -> None:
        calls.append((settings.endpoint_host, timeout_seconds))

    monkeypatch.setattr(
        "cs_platform_common.lake_access.duckdb_connection.check_endpoint_reachable", record
    )
    return calls


def _secret_statement(fake: FakeDuckdb) -> str:
    statements = [sql for sql in fake.log if "CREATE OR REPLACE SECRET" in sql]
    assert len(statements) == 1
    return statements[0]


# --------------------------------------------------------------------------- #
# t6_postrun_spot_check
# --------------------------------------------------------------------------- #


def test_spot_check_runs_against_the_ovh_gold_prefix(
    spot_check: Any, preflights: list, capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeDuckdb()

    assert spot_check.main([], environ=_valid_env(), duckdb_module=fake) == 0

    scans = [sql for sql in fake.log if "delta_scan(" in sql]
    assert scans, "the spot check must scan gold tables"
    assert all(f"s3://{BUCKET}/warehouse/gold/" in sql for sql in scans)
    secret = _secret_statement(fake)
    assert "s3.waw.io.cloud.ovh.net" in secret and "'waw'" in secret and "USE_SSL true" in secret
    assert "127.0.0.1" not in secret and "minio" not in secret.lower()
    assert preflights == [("s3.waw.io.cloud.ovh.net", spot_check.PREFLIGHT_TIMEOUT_SECONDS)]
    assert fake.connections[0].closed
    out = capsys.readouterr()
    assert f"bucket={BUCKET} prefix=warehouse/gold endpoint=s3.waw.io.cloud.ovh.net" in out.out
    assert ACCESS_KEY not in out.out + out.err and SECRET_KEY not in out.out + out.err


@pytest.mark.parametrize(
    ("gold_prefix", "expected"),
    [("scratch/gold", "scratch/gold"), ("/scratch/gold/", "scratch/gold")],
)
def test_spot_check_follows_the_gold_prefix_of_its_environment(
    spot_check: Any,
    preflights: list,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    gold_prefix: str,
    expected: str,
) -> None:
    """The scan path follows the injected GOLD_PREFIX (the build's rule), not the process one."""
    monkeypatch.setenv("GOLD_PREFIX", "process/other")
    fake = FakeDuckdb()

    assert spot_check.main([], environ={**_valid_env(), "GOLD_PREFIX": gold_prefix}, duckdb_module=fake) == 0

    scans = [sql for sql in fake.log if "delta_scan(" in sql]
    assert scans and all(f"s3://{BUCKET}/{expected}/" in sql for sql in scans)
    assert f"prefix={expected} endpoint=" in capsys.readouterr().out


@pytest.mark.parametrize("missing", CONTRACT_VARS)
def test_spot_check_fails_closed_naming_the_missing_variable(
    spot_check: Any, preflights: list, capsys: pytest.CaptureFixture[str], missing: str
) -> None:
    env = _valid_env()
    del env[missing]
    fake = FakeDuckdb()

    assert spot_check.main([], environ=env, duckdb_module=fake) == 2

    err = capsys.readouterr().err
    assert missing in err
    assert ACCESS_KEY not in err and SECRET_KEY not in err
    assert fake.connect_args == [] and preflights == []


def test_spot_check_ignores_the_legacy_agent_names(spot_check: Any, preflights: list) -> None:
    legacy = {
        "CS2_AGENT_QUERY_ENGINE__MINIO_ENDPOINT": "127.0.0.1:9000",
        "CS2_AGENT_QUERY_ENGINE__MINIO_ACCESS_KEY": "minio",
        "CS2_AGENT_QUERY_ENGINE__MINIO_SECRET_KEY": "minio123",
        "CS2_AGENT_QUERY_ENGINE__MINIO_BUCKET": "example-legacy-lake-bucket",
    }
    fake = FakeDuckdb()

    assert spot_check.main([], environ=legacy, duckdb_module=fake) == 2
    assert fake.connect_args == []


def test_spot_check_rejects_a_plain_http_endpoint(spot_check: Any, preflights: list) -> None:
    env = {**_valid_env(), "OVH_S3_ENDPOINT_URL": "http://s3.waw.io.cloud.ovh.net"}
    fake = FakeDuckdb()

    assert spot_check.main([], environ=env, duckdb_module=fake) == 2
    assert fake.connect_args == []


def test_spot_check_unreachable_endpoint_exits_2_without_secrets(
    spot_check: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cs_platform_common.lake_access import LakeEndpointUnreachableError

    def dead(settings: Any, *, timeout_seconds: float) -> None:
        raise LakeEndpointUnreachableError("endpoint did not answer within the bound")

    monkeypatch.setattr(
        "cs_platform_common.lake_access.duckdb_connection.check_endpoint_reachable", dead
    )
    fake = FakeDuckdb()

    assert spot_check.main([], environ=_valid_env(), duckdb_module=fake) == 2
    err = capsys.readouterr().err
    assert "did not answer" in err and SECRET_KEY not in err
    assert fake.connect_args == []


# --------------------------------------------------------------------------- #
# benchmark_delta_data_skipping
# --------------------------------------------------------------------------- #


class FakeDeltaTable:
    """Records the storage options and serves per-file min/max stats for ``id_col``."""

    instances: list[FakeDeltaTable] = []

    def __init__(self, path: str, storage_options: dict[str, str]) -> None:
        self.path = path
        self.storage_options = storage_options
        FakeDeltaTable.instances.append(self)

    def get_add_actions(self, flatten: bool) -> pa.Table:
        assert flatten
        return pa.table(
            {
                "size_bytes": [10, 20, 30],
                "min.id_col": [0, 100, 200],
                "max.id_col": [99, 199, 299],
            }
        )


@pytest.fixture
def fake_delta(benchmark: Any, monkeypatch: pytest.MonkeyPatch) -> type[FakeDeltaTable]:
    FakeDeltaTable.instances = []
    monkeypatch.setattr(benchmark, "DeltaTable", FakeDeltaTable)
    return FakeDeltaTable


def test_benchmark_stats_mode_uses_read_only_ovh_storage_options(
    benchmark: Any, fake_delta: type[FakeDeltaTable], capsys: pytest.CaptureFixture[str]
) -> None:
    code = benchmark.main(
        ["--path", f"s3://{BUCKET}/warehouse/gold/t", "--column", "id_col", "--value", "150"],
        environ=_valid_env(),
    )

    assert code == 0
    options = fake_delta.instances[0].storage_options
    assert options["AWS_ENDPOINT_URL"] == "https://s3.waw.io.cloud.ovh.net"
    assert options["AWS_ACCESS_KEY_ID"] == ACCESS_KEY
    assert options["AWS_REGION"] == "waw"
    assert options["AWS_ALLOW_HTTP"] == "false"
    assert "AWS_S3_ALLOW_UNSAFE_RENAME" not in options, "a benchmark never writes"
    out = capsys.readouterr()
    assert "scanned 1/3 files" in out.out
    assert ACCESS_KEY not in out.out + out.err and SECRET_KEY not in out.out + out.err


def test_benchmark_compound_predicate_prunes_with_all_columns(
    benchmark: Any, fake_delta: type[FakeDeltaTable], capsys: pytest.CaptureFixture[str]
) -> None:
    code = benchmark.main(
        [
            "--path", f"s3://{BUCKET}/warehouse/gold/t",
            "--column", "id_col", "--value", "150",
            "--column", "id_col", "--value", "250",
        ],
        environ=_valid_env(),
    )

    assert code == 0
    assert "scanned 0/3 files" in capsys.readouterr().out


@pytest.mark.parametrize("missing", CONTRACT_VARS)
@pytest.mark.parametrize("mode", ["stats", "duckdb"])
def test_benchmark_fails_closed_naming_the_missing_variable(
    benchmark: Any,
    fake_delta: type[FakeDeltaTable],
    preflights: list,
    capsys: pytest.CaptureFixture[str],
    missing: str,
    mode: str,
) -> None:
    env = _valid_env()
    del env[missing]
    fake = FakeDuckdb()

    code = benchmark.main(
        ["--path", "s3://b/t", "--column", "id_col", "--value", "1", "--mode", mode],
        environ=env,
        duckdb_module=fake,
    )

    assert code == 2
    err = capsys.readouterr().err
    assert missing in err and ACCESS_KEY not in err and SECRET_KEY not in err
    assert fake_delta.instances == [] and fake.connect_args == [] and preflights == []


def test_benchmark_duckdb_mode_connects_through_lake_access(
    benchmark: Any, preflights: list, capsys: pytest.CaptureFixture[str]
) -> None:
    plan = "Scanning Files: 2/6"
    fake = FakeDuckdb(rows=[("physical_plan", plan)])

    code = benchmark.main(
        ["--path", f"s3://{BUCKET}/warehouse/gold/t", "--column", "name", "--value", "o'x",
         "--column", "id_col", "--value", "7", "--mode", "duckdb"],
        environ=_valid_env(),
        duckdb_module=fake,
    )

    assert code == 0
    secret = _secret_statement(fake)
    assert "s3.waw.io.cloud.ovh.net" in secret and "USE_SSL true" in secret
    assert "127.0.0.1" not in secret and "minio" not in secret.lower()
    explain = [sql for sql in fake.log if sql.startswith("EXPLAIN ANALYZE")]
    assert explain == [
        f"EXPLAIN ANALYZE SELECT COUNT(*) FROM delta_scan('s3://{BUCKET}/warehouse/gold/t') "
        "WHERE name = 'o''x' AND id_col = 7"
    ]
    assert preflights == [("s3.waw.io.cloud.ovh.net", benchmark.PREFLIGHT_TIMEOUT_SECONDS)]
    assert fake.connections[0].closed
    out = capsys.readouterr()
    assert "DuckDB scanned 2/6 files" in out.out
    assert SECRET_KEY not in out.out + out.err


def test_benchmark_measuring_functions_require_their_connection_input(benchmark: Any) -> None:
    """The library functions never fall back to the environment or to a default endpoint."""
    with pytest.raises(TypeError):
        benchmark.measure_equality_file_skip("s3://b/t", "id_col", 1)
    with pytest.raises(TypeError):
        benchmark.measure_compound_file_skip("s3://b/t", [("id_col", 1)])
    with pytest.raises(TypeError):
        benchmark.measure_duckdb_files_scanned("s3://b/t", "id_col = 1")


# --------------------------------------------------------------------------- #
# Both scripts: source-level contract
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("script", [BENCHMARK, SPOT_CHECK], ids=lambda p: p.name)
def test_script_does_not_read_the_environment_itself(script: Path) -> None:
    """Only ``LakeSettings.from_environment`` reads os.environ (contract rule 1)."""
    source = script.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported = {
        alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names
    } | {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module}
    assert "os" not in imported
    attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    assert not attributes & {"environ", "getenv", "putenv"}
    assert not re.search(r"minio|127\.0\.0\.1|(?<!OVH_)S3_ENDPOINT|us-east-1", source, re.IGNORECASE)


@pytest.mark.parametrize("script", [BENCHMARK, SPOT_CHECK], ids=lambda p: p.name)
def test_importing_the_script_reads_no_environment(script: Path) -> None:
    _load(script, f"{script.stem}_import_check")  # must not raise with every variable absent
