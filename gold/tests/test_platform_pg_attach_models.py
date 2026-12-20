"""The dbt python models that attach the platform database: no default credential, no password leak."""

from __future__ import annotations

import importlib.util
import json
import sys
import traceback
from pathlib import Path

import duckdb
import pytest
from cs_platform_common.platform_pg import (
    PLATFORM_PG_VARIABLES,
    PlatformPgConnectionError,
    PlatformPgSettingsError,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
ROOT = REPO_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

MODELS = ("dim_players", "dim_team", "agent_team_rank_asof")
MIRROR_MODELS = (
    "platform_pg_dim_matches",
    "platform_pg_dim_players",
    "platform_pg_dim_team",
    "platform_pg_team_rank_asof",
)
MODEL_FILES = {
    **{name: Path("models/marts/gold") / f"{name}.py" for name in MODELS},
    **{name: Path("models/marts/gold_v2") / f"{name}.py" for name in MIRROR_MODELS},
}
ALL_MODELS = tuple(MODEL_FILES)
LAKE_ENVIRONMENT = json.loads(
    (ROOT / "common/tests/golden/gold_storage_options.json").read_text("utf-8")
)["environment"]
PASSWORD = "pa'ss-word"


def load_model(name: str):
    path = REPO_ROOT / MODEL_FILES[name]
    spec = importlib.util.spec_from_file_location(f"platform_pg_attach_{name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.model


def set_environment(monkeypatch: pytest.MonkeyPatch, **changes: str) -> None:
    values = {
        **LAKE_ENVIRONMENT,
        "PLATFORM_PG_HOST": "127.0.0.1",
        "PLATFORM_PG_PORT": "1",
        "PLATFORM_PG_USER": "reader",
        "PLATFORM_PG_PASSWORD": PASSWORD,
        "PLATFORM_PG_DB": "rankings",
        **changes,
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)


class FakeDbt:
    def config(self, **kwargs) -> None:
        pass


class FakeConnection:
    """Mimics DuckDB's postgres extension: the error text quotes the whole connection string."""

    def __init__(self, error: type[Exception] = duckdb.IOException) -> None:
        self.statements: list[str] = []
        self.closed = False
        self.error = error

    def execute(self, sql: str) -> None:
        self.statements.append(sql)
        if sql.startswith("ATTACH"):
            dsn = sql.split("'", 1)[1].rsplit("'", 1)[0]
            raise self.error(f'IO Error: Unable to connect to Postgres at "{dsn}": refused')

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize("name", ALL_MODELS)
def test_a_failed_attach_hides_the_password_in_message_and_traceback(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    set_environment(monkeypatch)
    model = load_model(name)
    con = FakeConnection()

    with pytest.raises(PlatformPgConnectionError) as excinfo:
        model(FakeDbt(), con)

    exc = excinfo.value
    with_locals = "".join(
        traceback.TracebackException.from_exception(exc, capture_locals=True).format()
    )
    for form in (PASSWORD, PASSWORD.replace("'", "''")):
        assert form not in str(exc)
        assert form not in "".join(traceback.format_exception(exc))
        assert form not in with_locals
    assert exc.__cause__ is None
    assert exc.__context__ is None
    assert "IOException" in str(exc)
    assert "'rankings' at 127.0.0.1:1" in str(exc)
    assert not con.closed  # the connection is dbt's, not the model's
    assert any(s.startswith("ATTACH IF NOT EXISTS") and "READ_ONLY" in s for s in con.statements)


@pytest.mark.parametrize("name", ALL_MODELS)
@pytest.mark.parametrize("missing", PLATFORM_PG_VARIABLES.required)
def test_a_missing_platform_pg_variable_fails_closed_before_any_statement(
    monkeypatch: pytest.MonkeyPatch, name: str, missing: str
) -> None:
    set_environment(monkeypatch)
    monkeypatch.delenv(missing)
    model = load_model(name)
    con = FakeConnection()

    with pytest.raises(PlatformPgSettingsError, match=missing):
        model(FakeDbt(), con)

    assert con.statements == []


@pytest.mark.parametrize("name", ALL_MODELS)
def test_the_model_source_holds_no_credential_default(name: str) -> None:
    source = (REPO_ROOT / MODEL_FILES[name]).read_text(encoding="utf-8")

    assert "airflow" not in source
    assert "PLATFORM_PG_PASSWORD" not in source  # read only through cs_platform_common.platform_pg


def test_no_sql_file_builds_a_platform_pg_connection_string() -> None:
    """A dbt SQL model, hook or macro renders into dbt's debug log and into error text."""
    offenders = [
        str(path.relative_to(REPO_ROOT))
        for folder in ("models", "macros", "tests")
        for path in (REPO_ROOT / folder).rglob("*.sql")
        if "PLATFORM_PG_" in path.read_text(encoding="utf-8")
        or "ATTACH" in path.read_text(encoding="utf-8").upper()
    ]

    assert offenders == []


class StandInPlatformPg:
    """A DuckDB connection whose ``ATTACH`` of the platform database attaches an in-memory database instead."""

    def __init__(self, ddl: list[str]) -> None:
        self._con = duckdb.connect(":memory:")
        self._ddl = ddl
        self.attach_statements: list[str] = []

    def execute(self, sql: str):
        if sql.startswith("ATTACH"):
            self.attach_statements.append(sql)
            self._con.execute("ATTACH ':memory:' AS platform_pg")
            self._con.execute("CREATE SCHEMA platform_pg.hltv_metadata_bronze")
            for statement in self._ddl:
                self._con.execute(statement)
            return None
        return self._con.execute(sql)

    def sql(self, query: str):
        return self._con.sql(query)


BRONZE = "platform_pg.hltv_metadata_bronze"
MATCH_COLUMNS = (
    "hltv_match_id INTEGER, best_of INTEGER, match_datetime TIMESTAMP, "
    "team1_hltv_id INTEGER, team1_name VARCHAR, team2_hltv_id INTEGER, team2_name VARCHAR"
)
MIRROR_TABLES = [
    f"CREATE TABLE {BRONZE}.dim_matches ({MATCH_COLUMNS})",
    f"INSERT INTO {BRONZE}.dim_matches VALUES "
    "(7, 3, TIMESTAMP '2026-01-02 10:00:00', 1, 'Alpha', 2, 'Beta'), "
    "(8, 1, TIMESTAMP '2026-01-03 10:00:00', 1, 'Alpha 2', 3, 'Gamma'), "
    "(NULL, 1, NULL, NULL, NULL, NULL, NULL)",
    f"CREATE TABLE {BRONZE}.dim_teams (hltv_team_id INTEGER, team_name VARCHAR)",
    f"INSERT INTO {BRONZE}.dim_teams VALUES (2, 'Beta Official')",
    f"CREATE TABLE {BRONZE}.dim_players "
    "(hltv_player_id INTEGER, nickname VARCHAR, updated_at TIMESTAMP)",
    f"INSERT INTO {BRONZE}.dim_players VALUES (10, 'zero', TIMESTAMP '2026-01-01 00:00:00')",
    f"CREATE TABLE {BRONZE}.bridge_team_players (hltv_player_id INTEGER, player_nickname VARCHAR, "
    "start_date DATE, updated_at TIMESTAMP)",
    f"INSERT INTO {BRONZE}.bridge_team_players VALUES "
    "(11, 'one', DATE '2026-01-01', TIMESTAMP '2026-01-01 00:00:00')",
    f"CREATE TABLE {BRONZE}.fact_team_rankings "
    "(hltv_team_id INTEGER, snapshot_date DATE, hltv_world_rank INTEGER, valve_ranking INTEGER)",
    f"INSERT INTO {BRONZE}.fact_team_rankings VALUES "
    "(1, DATE '2026-01-01', 15, NULL), (1, DATE '2026-02-01', 5, NULL)",
]


# Declared in schema_fact_player_round.yml (a Python model cannot carry a native dbt contract).
MIRROR_SCHEMAS = {
    "platform_pg_dim_matches": ([("hltv_match_id", "int32"), ("best_of", "int32")], 2),
    "platform_pg_dim_team": ([("hltv_team_id", "int32"), ("canonical_team_name", "string")], 3),
    "platform_pg_dim_players": ([("hltv_player_id", "int32"), ("canonical_nickname", "string")], 2),
    "platform_pg_team_rank_asof": (
        [
            ("hltv_team_id", "int32"),
            ("valid_from", "date32[day]"),
            ("valid_to", "date32[day]"),
            ("world_rank", "int32"),
            ("valve_ranking", "int32"),
            ("rank_tier", "string"),
        ],
        2,
    ),
}


@pytest.mark.parametrize("name", MIRROR_MODELS)
def test_a_mirror_model_attaches_read_only_and_returns_the_declared_columns(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    set_environment(monkeypatch)
    con = StandInPlatformPg(MIRROR_TABLES)
    columns, expected_rows = MIRROR_SCHEMAS[name]

    table = load_model(name)(FakeDbt(), con)

    assert [(field.name, str(field.type)) for field in table.schema] == columns
    assert table.num_rows == expected_rows
    (statement,) = con.attach_statements
    assert statement.startswith("ATTACH IF NOT EXISTS") and "READ_ONLY" in statement
