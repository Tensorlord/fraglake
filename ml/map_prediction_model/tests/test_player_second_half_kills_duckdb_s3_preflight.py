"""The public loader retains its bounded S3 preflight through lake_access."""
import json
import socket
import sys
import time
from pathlib import Path

import pytest
from cs_platform_common.lake_access import LakeSettings, connect as lake_connect

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import player_second_half_kills_duckdb_loader as loader  # noqa: E402


def settings(endpoint=None):
    path = Path(__file__).resolve().parents[2] / "tests/fixtures/lake_environment.json"
    env = json.loads(path.read_text(encoding="utf-8"))
    if endpoint is not None:
        env["OVH_S3_ENDPOINT_URL"] = endpoint
    return LakeSettings.from_environment(env)


class FakeConnection:
    def __init__(self):
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        return self

    def close(self):
        pass


class FakeDuckDB:
    def __init__(self):
        self.connection = FakeConnection()

    def connect(self, path):
        return self.connection


def test_unreachable_fails_fast_through_public_loader():
    cfg = loader.PlayerSecondHalfKillsDuckDBConfig(lake_settings=settings(), s3_preflight_timeout_seconds=2)
    start = time.monotonic()
    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as error:
        loader.load_player_second_half_kills_training_frame_duckdb(cfg)
    assert error.value.code == "s3_endpoint_unreachable"
    assert time.monotonic() - start < 8


@pytest.mark.parametrize("enabled", [True, False])
def test_builder_registers_views_with_preflight_setting(monkeypatch, enabled):
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    try:
        fake = FakeDuckDB()
        monkeypatch.setattr(loader, "lake_connect", lambda *a, **kw: lake_connect(*a, **kw, duckdb_module=fake))
        host, port = server.getsockname()
        cfg = loader.PlayerSecondHalfKillsDuckDBConfig(
            lake_settings=settings(f"https://{host}:{port}" if enabled else "https://127.0.0.1:1"),
            s3_preflight_enabled=enabled,
        )
        con = loader._connect(cfg)
        sql = "\n".join(con.statements)
        assert "USE_SSL true" in sql
        assert "REGION 'waw'" in sql
        for table in loader.GOLD_TABLES:
            assert f"s3://test-lake/warehouse/gold/{table}" in sql
        for table in loader.SILVER_TABLES:
            assert f"s3://test-lake/silver/{table}" in sql
    finally:
        server.close()


def test_resolve_preflight_settings():
    prefix = loader.ENV_PREFIX_DUCKDB
    cfg = loader.resolve_player_second_half_kills_duckdb_config(environ={
        f"{prefix}_S3_PREFLIGHT_TIMEOUT_SECONDS": "2.5",
        f"{prefix}_S3_PREFLIGHT_ENABLED": "false",
    })
    assert cfg.s3_preflight_timeout_seconds == 2.5
    assert cfg.s3_preflight_enabled is False
    default = loader.resolve_player_second_half_kills_duckdb_config(environ={})
    assert default.s3_preflight_enabled is True
    assert default.s3_preflight_timeout_seconds == 5.0
