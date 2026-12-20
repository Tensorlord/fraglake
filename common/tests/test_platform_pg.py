"""Platform database settings (no defaults, TLS rule) and the leak-free DuckDB ATTACH."""

from __future__ import annotations

import traceback

import duckdb
import pytest

from cs_platform_common.platform_pg import (
    PLATFORM_PG_VARIABLES,
    PlatformPgConnectionError,
    PlatformPgSettings,
    PlatformPgSettingsError,
    attach_platform_pg,
)
from cs_platform_common.redaction import REDACTED_TEXT

PASSWORD = "pa'ss-word"


def environment(**changes: str) -> dict[str, str]:
    variables = PLATFORM_PG_VARIABLES
    values = {
        variables.host: "127.0.0.1",
        variables.port: "15433",
        variables.database: "rankings",
        variables.user: "reader",
        variables.password: PASSWORD,
    }
    values.update(changes)
    return values


def settings(**changes: str) -> PlatformPgSettings:
    return PlatformPgSettings.from_environment(environment(**changes))


def formatted(exc: BaseException) -> str:
    """Traceback text including every frame's locals, as a logger with capture_locals shows it."""
    chunks = traceback.TracebackException.from_exception(exc, capture_locals=True).format()
    return "".join(chunks) + "".join(traceback.format_exception(exc))


def assert_password_absent(exc: BaseException) -> None:
    for form in (PASSWORD, PASSWORD.replace("'", "''")):
        assert form not in str(exc)
        assert form not in formatted(exc)


@pytest.mark.parametrize("missing", PLATFORM_PG_VARIABLES.required)
def test_a_missing_or_blank_variable_fails_closed_naming_it(missing: str) -> None:
    values = environment()
    del values[missing]
    with pytest.raises(PlatformPgSettingsError, match=missing):
        PlatformPgSettings.from_environment(values)
    values[missing] = "  "
    with pytest.raises(PlatformPgSettingsError, match=missing):
        PlatformPgSettings.from_environment(values)


def test_there_is_no_default_credential_in_an_empty_environment() -> None:
    with pytest.raises(PlatformPgSettingsError) as excinfo:
        PlatformPgSettings.from_environment({})
    assert all(name in str(excinfo.value) for name in PLATFORM_PG_VARIABLES.required)


@pytest.mark.parametrize("port", ["abc", "0", "70000", "-1"])
def test_a_malformed_port_is_rejected_naming_the_port_variable(port: str) -> None:
    with pytest.raises(PlatformPgSettingsError, match="PLATFORM_PG_PORT"):
        settings(PLATFORM_PG_PORT=port)


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "::1", " LocalHost "])
def test_a_loopback_host_connects_without_tls(host: str) -> None:
    assert settings(PLATFORM_PG_HOST=host).sslmode == "disable"


@pytest.mark.parametrize("host", ["db.example.com", "192.0.2.9", "127.0.0.2", "postgres"])
def test_any_other_host_requires_tls(host: str) -> None:
    pg = settings(PLATFORM_PG_HOST=host)

    assert pg.sslmode == "require"
    assert "sslmode=require" in pg.attach_statement(alias="platform_pg").reveal()
    assert pg.libpq_options()["sslmode"] == "require"


def test_tls_rule_can_be_left_to_libpq_for_a_container_network_host() -> None:
    pg = PlatformPgSettings.from_environment(
        environment(PLATFORM_PG_HOST="postgres"), enforce_tls=False
    )

    assert pg.sslmode is None
    assert "sslmode" not in pg.attach_statement(alias="platform_pg").reveal()
    assert "sslmode" not in pg.libpq_options()


def test_attach_statement_quotes_every_field_and_honours_options() -> None:
    pg = settings(PLATFORM_PG_HOST="db.example.com", PLATFORM_PG_USER="re'ader")

    assert pg.attach_statement(alias="platform_pg").reveal() == (
        "ATTACH 'host=db.example.com port=15433 dbname=rankings user=re''ader "
        "password=pa''ss-word sslmode=require' AS platform_pg (TYPE postgres)"
    )
    assert (
        pg.attach_statement(alias="x", read_only=True, if_not_exists=True)
        .reveal()
        .startswith("ATTACH IF NOT EXISTS '")
    )
    assert (
        pg.attach_statement(alias="x", read_only=True)
        .reveal()
        .endswith("AS x (TYPE postgres, READ_ONLY)")
    )


def test_text_forms_of_settings_hide_the_password() -> None:
    pg = settings()
    shown = repr(pg) + str(pg) + repr(pg.attach_statement(alias="platform_pg"))
    shown += repr(pg.libpq_options())

    assert PASSWORD not in shown
    assert REDACTED_TEXT in shown
    assert pg.libpq_options()["password"] == PASSWORD


def test_a_settings_error_does_not_render_the_process_environment(monkeypatch) -> None:
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", PASSWORD)
    monkeypatch.delenv("PLATFORM_PG_HOST", raising=False)

    with pytest.raises(PlatformPgSettingsError) as excinfo:
        PlatformPgSettings.from_environment()

    assert PASSWORD not in formatted(excinfo.value)


class FailingConnection:
    """Mimics DuckDB's postgres extension: the error text quotes the whole connection string."""

    def __init__(self, error: type[Exception] = duckdb.IOException) -> None:
        self.closed = False
        self.error = error

    def execute(self, sql: str) -> None:
        dsn = sql.split("'", 1)[1].rsplit("'", 1)[0]
        raise self.error(f'IO Error: Unable to connect to Postgres at "{dsn}": refused')

    def close(self) -> None:
        self.closed = True


def test_a_failed_attach_hides_the_password_and_closes_the_connection() -> None:
    con = FailingConnection()

    with pytest.raises(PlatformPgConnectionError) as excinfo:
        attach_platform_pg(con, settings(PLATFORM_PG_HOST="db.example.com"), alias="platform_pg")

    exc = excinfo.value
    assert_password_absent(exc)
    assert exc.__cause__ is None
    assert exc.__context__ is None
    assert "IOException" in str(exc)
    assert "db.example.com:15433" in str(exc)
    assert "rankings" in str(exc)
    assert con.closed


def test_a_failed_attach_leaves_a_caller_owned_connection_open() -> None:
    con = FailingConnection()

    with pytest.raises(PlatformPgConnectionError):
        attach_platform_pg(con, settings(), alias="platform_pg", close_on_failure=False)

    assert not con.closed


def test_a_successful_attach_returns_none_and_keeps_the_connection() -> None:
    class Connection:
        closed = False

        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, sql: str) -> None:
            self.statements.append(sql)

    con = Connection()

    assert attach_platform_pg(con, settings(), alias="platform_pg") is None
    assert con.statements[0].endswith("AS platform_pg (TYPE postgres)")
    assert not con.closed


def test_real_duckdb_attach_failure_hides_the_password() -> None:
    con = duckdb.connect(":memory:")
    con.execute("SET autoinstall_known_extensions = false")  # unit tests never download
    try:
        con.execute("LOAD postgres")
    except duckdb.Error:
        con.close()
        pytest.skip("DuckDB postgres extension is not installed locally")

    with pytest.raises(PlatformPgConnectionError) as excinfo:
        attach_platform_pg(con, settings(PLATFORM_PG_PORT="1"), alias="platform_pg")

    assert_password_absent(excinfo.value)
    assert excinfo.value.__context__ is None


def parse_libpq_conninfo(text: str) -> dict[str, str]:
    """Parse a libpq key/value string by its documented grammar (a test oracle, not product code).

    ``key = value`` pairs are separated by whitespace; a value is either unquoted (ends at
    whitespace) or in single quotes; a backslash escapes the next character in both forms.
    """
    pairs: dict[str, str] = {}
    position = 0
    while position < len(text):
        if text[position].isspace():
            position += 1
            continue
        end = text.index("=", position)
        key = text[position:end].strip()
        position = end + 1
        quoted = text[position] == "'"
        position += quoted
        value = ""
        while position < len(text):
            char = text[position]
            if char == "\\":
                value += text[position + 1]
                position += 2
                continue
            if (quoted and char == "'") or (not quoted and char.isspace()):
                break
            value += char
            position += 1
        position += quoted
        pairs[key] = value
    return pairs


@pytest.mark.parametrize(
    "password",
    ["pa'ss-word", "pa ss word", "back\\slash", "'leading-quote", "tab\tsep", "a b'c\\d"],
)
def test_the_attach_connection_string_round_trips_through_sql_and_libpq_quoting(
    password: str,
) -> None:
    pg = PlatformPgSettings.from_environment(
        environment(PLATFORM_PG_PASSWORD=password, PLATFORM_PG_USER="us er", PLATFORM_PG_DB="r'db")
    )
    statement = pg.attach_statement(alias="platform_pg").reveal()

    prefix, suffix = "ATTACH '", "' AS platform_pg (TYPE postgres)"
    assert statement.startswith(prefix) and statement.endswith(suffix)
    conninfo = statement[len(prefix) : -len(suffix)].replace("''", "'")  # undo the SQL literal
    assert parse_libpq_conninfo(conninfo) == {
        "host": "127.0.0.1",
        "port": "15433",
        "dbname": "r'db",
        "user": "us er",
        "password": password,
        "sslmode": "disable",
    }
