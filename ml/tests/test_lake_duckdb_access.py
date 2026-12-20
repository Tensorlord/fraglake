"""Strength rating lake connection and registry behavior."""
import json
import sys
import traceback
import subprocess
from pathlib import Path

import pytest
from cs_platform_common.lake_access import LakeSettings, connect as lake_connect
from cs_platform_common.platform_pg import PlatformPgConnectionError, PlatformPgSettings, PlatformPgSettingsError
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from player_strength_rating import duckdb_access as access  # noqa: E402


PLATFORM_PG_VARS = ("PLATFORM_PG_HOST", "PLATFORM_PG_PORT", "PLATFORM_PG_DB", "PLATFORM_PG_USER", "PLATFORM_PG_PASSWORD")
PASSWORD = "pa'ss-word"


def platform_pg(**changes):
    values = {
        "PLATFORM_PG_HOST": "127.0.0.1",
        "PLATFORM_PG_PORT": "15433",
        "PLATFORM_PG_DB": "rankings",
        "PLATFORM_PG_USER": "reader",
        "PLATFORM_PG_PASSWORD": PASSWORD,
        **changes,
    }
    return PlatformPgSettings.from_environment(values)


def settings():
    env = json.loads((Path(__file__).parent / "fixtures/lake_environment.json").read_text(encoding="utf-8"))
    return LakeSettings.from_environment(env)


class Connection:
    def __init__(self):
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        return self

    def close(self):
        pass


class Registry(access._RegistryStub):
    def gold_path(self, table_name):
        return super().gold_path(table_name)


class DuckDB:
    def __init__(self):
        self.connection = Connection()

    def connect(self, path):
        return self.connection


@pytest.mark.parametrize("registry_available", [True, False])
def test_strength_connection_and_registry(monkeypatch, registry_available):
    fake = DuckDB()
    monkeypatch.setattr(access, "lake_connect", lambda *a, **kw: lake_connect(*a, **kw, duckdb_module=fake))
    monkeypatch.setattr(access, "_registry_imported", registry_available)
    monkeypatch.setattr(access, "_LakePathRegistry", Registry if registry_available else None)
    cfg = access.DuckDBAccessConfig(lake_settings=settings(), platform_pg=platform_pg(PLATFORM_PG_HOST="db.example.com"))
    con = access.connect(cfg)
    sql = "\n".join(con.statements)
    assert "USE_SSL true" in sql
    assert "host=db.example.com port=15433 dbname=rankings user=reader" in sql
    assert "password=pa''ss-word sslmode=require' AS platform_pg (TYPE postgres)" in sql
    assert "REGION 'waw'" in sql
    assert "INSTALL postgres; LOAD postgres" in sql
    for table in access.GOLD_TABLES:
        assert f"s3://test-lake/warehouse/gold/{table}" in sql
    assert "s3://test-lake/silver/dq_rejected_maps" in access.build_rejected_maps_cte(
        "2026-01-01", "2026-01-02", config=cfg
    )


def test_gold_layer_repo_import_does_not_shadow_shared_package(tmp_path):
    package = tmp_path / "gold_pipeline"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "lake_paths.py").write_text(
        "class LakePathRegistry:\n"
        "    def __init__(self, **kwargs): self.bucket = kwargs['bucket']\n"
        "    def gold_path(self, table): return f's3://{self.bucket}/registry/{table}'\n",
        encoding="utf-8",
    )
    script = """
import json, os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
os.environ['GOLD_LAYER_REPO'] = sys.argv[2]
from player_strength_rating import duckdb_access as access
from cs_platform_common.lake_access import LakeSettings
settings = LakeSettings.from_environment(json.loads(Path(sys.argv[3]).read_text(encoding='utf-8')))
assert access._registry_imported
assert access._gold_s3_path(access.DuckDBAccessConfig(lake_settings=settings), 'sample') == 's3://test-lake/registry/sample'
"""
    ml = Path(__file__).resolve().parents[1]
    subprocess.run(
        [sys.executable, "-c", script, str(ml), str(tmp_path), str(ml / "tests/fixtures/lake_environment.json")],
        check=True, capture_output=True, text=True,
    )


def test_connect_fails_closed_naming_platform_pg_variables_when_none_is_set(monkeypatch):
    for name in PLATFORM_PG_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(access, "lake_connect", lambda *a, **kw: pytest.fail("lake opened"))

    with pytest.raises(PlatformPgSettingsError) as excinfo:
        access.connect(access.DuckDBAccessConfig(lake_settings=settings()))

    assert all(name in str(excinfo.value) for name in PLATFORM_PG_VARS)
    assert "airflow" not in str(excinfo.value)


def test_platform_pg_settings_are_read_from_the_environment_once(monkeypatch):
    for name, value in {**{n: "x" for n in PLATFORM_PG_VARS}, "PLATFORM_PG_PORT": "5433"}.items():
        monkeypatch.setenv(name, value)
    cfg = access.DuckDBAccessConfig(lake_settings=settings())

    first = cfg.platform_pg_settings()

    assert first.host == "x"
    assert cfg.platform_pg_settings() is first


class FailingAttachConnection:
    """Mimics DuckDB's postgres extension: the error text quotes the whole connection string."""

    def __init__(self):
        self.closed = False

    def execute(self, sql):
        if sql.startswith("ATTACH"):
            dsn = sql.split("'", 1)[1].rsplit("'", 1)[0]
            raise RuntimeError(f'IO Error: Unable to connect to Postgres at "{dsn}": refused')
        return self

    def close(self):
        self.closed = True


def test_failed_attach_hides_the_password_in_message_and_traceback(monkeypatch):
    fake = FailingAttachConnection()
    monkeypatch.setattr(access, "lake_connect", lambda *a, **kw: fake)
    cfg = access.DuckDBAccessConfig(lake_settings=settings(), platform_pg=platform_pg(PLATFORM_PG_PORT="1"))

    with pytest.raises(PlatformPgConnectionError) as excinfo:
        access.connect(cfg)

    exc = excinfo.value
    with_locals = "".join(
        traceback.TracebackException.from_exception(exc, capture_locals=True).format()
    )
    for form in (PASSWORD, PASSWORD.replace("'", "''")):
        assert form not in str(exc)
        assert form not in "".join(traceback.format_exception(exc))
        assert form not in with_locals
    assert exc.__context__ is None
    assert "RuntimeError" in str(exc)
    assert "rankings" in str(exc)
    assert fake.closed
