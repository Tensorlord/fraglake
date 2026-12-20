"""Tests for dashboards/scripts/bootstrap_evidence_views_duckdb.py.

The script gets its lake connection from ``cs_platform_common.lake_access``. These tests inject a
fake environment mapping and a fake ``duckdb`` module, so no object store, network or real
variable is involved. Expected values come from the object-storage contract page
(docs/development.md#configuration-and-secrets): five required ``OVH_S3_*`` variables, https
only, secrets never printed, no environment read at import time.
"""

from __future__ import annotations

import ast
import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "dashboards" / "scripts" / "bootstrap_evidence_views_duckdb.py"
MANIFEST = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb" / "bootstrap_manifest.json"

ACCESS_KEY = "AKFAKEACCESSKEY"
SECRET_KEY = "SKFAKESECRETKEY"
CONTRACT_VARS = (
    "OVH_S3_ENDPOINT_URL",
    "OVH_S3_ACCESS_KEY_ID",
    "OVH_S3_SECRET_ACCESS_KEY",
    "OVH_S3_BUCKET",
    "OVH_S3_REGION",
)


def _load_script() -> Any:
    spec = importlib.util.spec_from_file_location("bootstrap_evidence_views_duckdb_under_test", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def script(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    module = _load_script()
    monkeypatch.setattr(module, "TMP_DUCKDB_DIR", tmp_path / "duckdb-tmp")
    return module


def _valid_env() -> dict[str, str]:
    return {
        "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
        "OVH_S3_ACCESS_KEY_ID": ACCESS_KEY,
        "OVH_S3_SECRET_ACCESS_KEY": SECRET_KEY,
        "OVH_S3_BUCKET": "example-lake-bucket",
        "OVH_S3_REGION": "waw",
    }


class FakeConnection:
    """Records every statement; Trino-dialect bodies fail like they do on DuckDB."""

    def __init__(self, log: list[str]) -> None:
        self.log = log
        self.closed = False

    def execute(self, sql: str) -> FakeConnection:
        self.log.append(sql)
        if "SECURITY DEFINER" in sql:
            raise RuntimeError("Parser Error: syntax error at or near SECURITY")
        return self

    def fetchone(self) -> tuple[int]:
        return (7,)

    def close(self) -> None:
        self.closed = True


class FakeDuckdb:
    def __init__(self) -> None:
        self.log: list[str] = []
        self.connections: list[FakeConnection] = []
        self.connect_args: list[str] = []

    def connect(self, database: str) -> FakeConnection:
        self.connect_args.append(database)
        connection = FakeConnection(self.log)
        self.connections.append(connection)
        return connection


@pytest.fixture
def preflights(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, float]]:
    """Replace the TCP preflight with a recorder (the real one dials the network)."""
    calls: list[tuple[str, float]] = []

    def record(settings: Any, *, timeout_seconds: float) -> None:
        calls.append((settings.endpoint_host, timeout_seconds))

    monkeypatch.setattr("cs_platform_common.lake_access.duckdb_connection.check_endpoint_reachable", record)
    return calls


def _run(script: Any, tmp_path: Path, env: dict[str, str], fake: FakeDuckdb, *extra: str) -> int:
    return script.main(
        ["--report-path", str(tmp_path / "report.json"), *extra],
        environ=env,
        duckdb_module=fake,
    )


def test_ovh_environment_replays_manifest_through_lake_access(
    script: Any, tmp_path: Path, preflights: list, capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeDuckdb()
    code = _run(script, tmp_path, _valid_env(), fake)
    out = capsys.readouterr()

    assert code == 0
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert report["bootstrap_created_objects"] == [f"gold.{e['name']}" for e in manifest["gold"]] + [
        f"evidence_views.{e['name']}" for e in manifest["views"]
    ]
    assert report["baseline_all_failed_as_expected"] is True
    assert report["all_view_counts_non_trivial"] is True
    assert len(fake.connections) == 2 and all(c.closed for c in fake.connections)
    assert fake.connect_args == [":memory:", ":memory:"]
    assert [host for host, _ in preflights] == ["s3.waw.io.cloud.ovh.net"] * 2

    # delta and httpfs are loaded, before the secret exists.
    log = fake.log
    first = log.index("INSTALL delta; LOAD delta")
    assert "INSTALL httpfs; LOAD httpfs" in log[:first]
    secret = next(sql for sql in log if sql.startswith("CREATE OR REPLACE SECRET"))
    assert log.index(secret) > first
    assert "ENDPOINT 's3.waw.io.cloud.ovh.net'" in secret
    assert "REGION 'waw'" in secret
    assert "URL_STYLE 'path'" in secret
    assert "USE_SSL true" in secret
    assert not re.search(r"minio|us-east-1|USE_SSL false", secret, re.IGNORECASE)

    # The memory cap and thread limit of the old script are still applied.
    assert "SET memory_limit = '1500MB'" in log
    assert "SET threads = 2" in log

    # No secret value reaches stdout or stderr.
    assert ACCESS_KEY not in out.out + out.err
    assert SECRET_KEY not in out.out + out.err


def test_replay_binds_the_configured_bucket_into_every_lake_view(
    script: Any, tmp_path: Path, preflights: list
) -> None:
    fake = FakeDuckdb()
    assert _run(script, tmp_path, {**_valid_env(), "OVH_S3_BUCKET": "some-lake"}, fake) == 0

    scans = [sql for sql in fake.log if "delta_scan(" in sql]
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    assert len(scans) == len(manifest["gold"])
    assert all("delta_scan('s3://some-lake/" in sql for sql in scans)
    assert not [sql for sql in fake.log if "${" in sql]


def test_memory_limit_argument_is_applied(script: Any, tmp_path: Path, preflights: list) -> None:
    fake = FakeDuckdb()
    assert _run(script, tmp_path, _valid_env(), fake, "--memory-limit", "900MB") == 0
    assert "SET memory_limit = '900MB'" in fake.log
    assert "SET memory_limit = '1500MB'" not in fake.log


@pytest.mark.parametrize("name", CONTRACT_VARS)
def test_missing_contract_variable_fails_closed_before_any_connection(
    script: Any, tmp_path: Path, preflights: list, capsys: pytest.CaptureFixture[str], name: str
) -> None:
    env = _valid_env()
    del env[name]
    fake = FakeDuckdb()

    code = _run(script, tmp_path, env, fake)
    err = capsys.readouterr().err

    assert code == 2
    assert name in err
    assert ACCESS_KEY not in err and SECRET_KEY not in err
    assert fake.connect_args == [] and preflights == []
    assert not (tmp_path / "report.json").exists()


def test_legacy_names_are_not_read(script: Any, tmp_path: Path, preflights: list) -> None:
    legacy = {
        "S3_ENDPOINT": "127.0.0.1:9000",
        "S3_ACCESS_KEY": "minio",
        "S3_SECRET_KEY": "minio123",
        "EVIDENCE_MINIO_REGION": "us-east-1",
    }
    fake = FakeDuckdb()
    assert _run(script, tmp_path, legacy, fake) == 2
    assert fake.connect_args == []


def test_http_endpoint_is_rejected(script: Any, tmp_path: Path, preflights: list) -> None:
    env = {**_valid_env(), "OVH_S3_ENDPOINT_URL": "http://s3.waw.io.cloud.ovh.net"}
    fake = FakeDuckdb()
    assert _run(script, tmp_path, env, fake) == 2
    assert fake.connect_args == []


def test_unreachable_endpoint_stops_before_duckdb_and_names_no_secret(
    script: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cs_platform_common.lake_access import LakeEndpointUnreachableError

    def dead(settings: Any, *, timeout_seconds: float) -> None:
        raise LakeEndpointUnreachableError("endpoint did not answer within the bound")

    monkeypatch.setattr("cs_platform_common.lake_access.duckdb_connection.check_endpoint_reachable", dead)
    fake = FakeDuckdb()

    assert _run(script, tmp_path, _valid_env(), fake) == 2
    err = capsys.readouterr().err
    assert "did not answer" in err
    assert fake.connect_args == []
    assert SECRET_KEY not in err


def test_unexpected_pass_of_the_baseline_control_fails_the_run(script: Any, tmp_path: Path, preflights: list) -> None:
    class Permissive(FakeConnection):
        def execute(self, sql: str) -> FakeConnection:
            self.log.append(sql)
            return self

    class PermissiveDuckdb(FakeDuckdb):
        def connect(self, database: str) -> FakeConnection:
            connection = Permissive(self.log)
            self.connections.append(connection)
            return connection

    assert _run(script, tmp_path, _valid_env(), PermissiveDuckdb()) == 1


def test_script_does_not_read_the_environment_itself() -> None:
    """Only ``LakeSettings.from_environment`` reads os.environ (contract rule 1)."""
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    imported = {
        alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names
    } | {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module}
    assert "os" not in imported
    attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    assert not attributes & {"environ", "getenv", "putenv"}
    source = SCRIPT.read_text(encoding="utf-8")
    assert not re.search(r"minio|S3_ENDPOINT|S3_ACCESS_KEY|S3_SECRET_KEY|us-east-1", source, re.IGNORECASE)


def test_importing_the_script_reads_no_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in CONTRACT_VARS:
        monkeypatch.delenv(name, raising=False)
    _load_script()  # must not raise with the contract variables absent
