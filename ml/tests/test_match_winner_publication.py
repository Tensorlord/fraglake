"""Publication of the match-winner tables to Postgres: staged swap, readers during the swap, grants, retry.

Expectations come from the spec ("Publication": six tables replaced atomically, ``SELECT`` for ``hltv_ml_reader``
only) and the task's acceptance (a reader never sees a half-written table; republishing is repeatable): what is
read back must be exactly the content that was published, one whole publication at a time.

The database tests need a Postgres 17 server.  ``POSTGRES_TEST_DSN`` names one with a superuser (the same
variable as the pipeline's Postgres tests); without it a disposable ``postgres:17`` container is started through
Docker and removed afterwards; without Docker those tests skip.  Every test works in its own database.  The
roles ``hltv_ml_reader`` and the publisher are cluster-wide and created once per session.
"""
from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
import uuid
from contextlib import closing
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import psycopg
import pyarrow as pa
import pytest
from psycopg.conninfo import make_conninfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from match_winner_model import publication as pub  # noqa: E402
from match_winner_model.publication import ModelVersion, PublicationContent, PublicationRecord  # noqa: E402

SCHEMA = "hltv_ml"
POSTGRES_IMAGE = "postgres:17"
PUBLISHER_ROLE = "mw_publisher_test"
PUBLISHER_PASSWORD = "publisher-test-only"
READER_PASSWORD = "reader-test-only"
UNRELATED_TABLE = "player_duel_rating_history"  # another publisher's table in the same schema

AS_OF = date(2026, 9, 20)
DATA_DAY = date(2026, 9, 19)
START = datetime(2026, 9, 20, 15, 0, tzinfo=timezone.utc)
PROMOTED = datetime(2026, 9, 1, 8, 0, tzinfo=timezone.utc)
MAPS = ("de_mirage", "de_nuke")


# ------------------------------------------------------------------ content builders


def build_content(generation: str = "a", teams: int = 3) -> PublicationContent:
    """A valid publication; ``generation`` marks every table and ``teams`` sets the row counts."""
    team_ids = [100 + i for i in range(teams)]
    ratings = pa.table({
        "day": pa.array([DATA_DAY] * teams, pa.date32()),
        "team_hltv_id": pa.array(team_ids, pa.int32()),
        "rating": [0.1 * i for i in range(teams)],
        "var": [0.5] * teams,
        "n_eff": [3.0] * teams,
        "model_config_hash": [f"hash-{generation}"] * teams,
    })
    offsets = pa.table({
        "team_hltv_id": pa.array([t for t in team_ids for _ in MAPS], pa.int64()),
        "day": pa.array([DATA_DAY] * (teams * len(MAPS)), pa.date32()),
        "map_name": [m for _ in team_ids for m in MAPS],
        "map_offset": [0.01 * i for i in range(teams * len(MAPS))],
    })
    matches = pa.table({
        "as_of_day": pa.array([AS_OF, AS_OF, AS_OF], pa.date32()),
        "hltv_match_id": pa.array([2400001, 2400001, 2400002], pa.int32()),
        "predictor": ["model", "rank", "model"],
        "model_content_id": [f"model-{generation * 8}"[:14], None, f"model-{generation * 8}"[:14]],
        "match_start_time": pa.array([START, START, None], pa.timestamp("us", tz="UTC")),
        "best_of": pa.array([3, 3, None], pa.int32()),
        "event_name": ["Event", "Event", None],
        "team1_hltv_id": pa.array([100, 100, 101], pa.int32()),
        "team2_hltv_id": pa.array([101, 101, None], pa.int32()),
        "team1_name": ["Alpha", "Alpha", "Bravo"],
        "team2_name": ["Bravo", "Bravo", "Unknown"],
        "p_team1_win": [0.62, 0.55, None],
        "status": ["predicted", "predicted", "no_prediction"],
        "reason": [None, None, "unknown_team"],
        "lineup_differs_from_roster": [False, False, True],
        "series_fallback_b4": [False, False, False],
        "team1_unranked": [False, False, False],
        "team2_unranked": [False, False, True],
        "team1_lineup_hltv_ids": pa.array([[1, 2, 3, 4, 5], [1, 2, 3, 4, 5], None], pa.list_(pa.int32())),
        "team2_lineup_hltv_ids": pa.array([[6, 7, 8, 9, 10], [6, 7, 8, 9, 10], None], pa.list_(pa.int32())),
        "played": [True, True, False],
        "team1_won": [True, True, None],
    })
    maps = pa.table({
        "as_of_day": pa.array([AS_OF] * 2, pa.date32()),
        "hltv_match_id": pa.array([2400001] * 2, pa.int32()),
        "map_name": list(MAPS),
        "predictor": ["model", "model"],
        "model_content_id": [f"model-{generation * 8}"[:14]] * 2,
        "in_active_pool": [True, False],
        "p_team1_win": [0.7, 0.4],
        "status": ["predicted", "predicted"],
        "reason": pa.array([None, None], pa.string()),
        "played": [True, False],
        "team1_won": [True, None],
    })
    versions = (ModelVersion(f"model-{generation * 8}"[:14], "1.0.0", date(2026, 9, 1),
                             {"log_loss": 0.633, "evaluation_month": "2026-08"}, PROMOTED, ("production",)),)
    record = PublicationRecord(DATA_DAY, AS_OF, "1.0.0", f"model-{generation * 8}"[:14],
                               {"generation": generation, "staleness": {"passed": True}})
    return PublicationContent(ratings, offsets, matches, maps, versions, record)


def _never_connect() -> Any:
    raise AssertionError("the content must be refused before any connection")


def _with_column(content: PublicationContent, table: str, name: str, array: pa.Array) -> PublicationContent:
    current: pa.Table = getattr(content, table)
    index = current.schema.get_field_index(name)
    return replace(content, **{table: current.set_column(index, name, array)})


# ------------------------------------------------------------------ refused before connecting


@pytest.mark.parametrize("change", [
    pytest.param(lambda c: replace(c, team_rating_history=c.team_rating_history.drop_columns(["n_eff"])),
                 id="missing-column"),
    pytest.param(lambda c: replace(c, team_rating_history=c.team_rating_history.append_column(
        "extra", pa.array([1, 2, 3]))), id="unexpected-column"),
    pytest.param(lambda c: _with_column(c, "team_rating_history", "day", pa.array(["2026-09-19"] * 3)),
                 id="date-as-text"),
    pytest.param(lambda c: _with_column(c, "team_rating_history", "rating", pa.array([None, 0.1, 0.2],
                                                                                    pa.float64())),
                 id="null-in-not-null-column"),
    pytest.param(lambda c: _with_column(c, "match_winner_predictions", "match_start_time",
                                        pa.array([START.replace(tzinfo=None)] * 3, pa.timestamp("us"))),
                 id="naive-timestamp"),
    pytest.param(lambda c: replace(c, model_versions=(replace(c.model_versions[0], release="1.0"),)),
                 id="release-not-semver"),
    pytest.param(lambda c: replace(c, model_versions=(replace(c.model_versions[0], content_id="../x"),)),
                 id="bad-content-id"),
    pytest.param(lambda c: replace(c, model_versions=(replace(c.model_versions[0],
                                                              promoted_at=PROMOTED.replace(tzinfo=None)),)),
                 id="naive-promoted-at"),
    pytest.param(lambda c: replace(c, record=replace(c.record, gate_results={"x": float("nan")})),
                 id="gate-results-not-json"),
])
def test_invalid_content_is_refused_before_connecting(change) -> None:
    with pytest.raises(pub.PublicationError):
        pub.publish(change(build_content()), SCHEMA, _never_connect)


@pytest.mark.parametrize("schema", ["HLTV_ML", 'hltv_ml"; DROP SCHEMA public; --', "", "1abc"])
def test_invalid_schema_is_refused_before_connecting(schema: str) -> None:
    with pytest.raises(pub.PublicationError):
        pub.publish(build_content(), schema, _never_connect)


# ------------------------------------------------------------------ Postgres server


def _docker_available() -> bool:
    try:
        return subprocess.run(["docker", "version"], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _wait_for(dsn: str) -> None:
    deadline = time.monotonic() + 90
    while True:
        try:
            with closing(psycopg.connect(dsn, connect_timeout=3)) as connection:
                connection.execute("SELECT 1")
                return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@pytest.fixture(scope="session")
def admin_dsn() -> Iterator[str]:
    configured = os.environ.get("POSTGRES_TEST_DSN")
    if configured:
        _wait_for(configured)
        yield configured
        return
    if not _docker_available():
        pytest.skip("POSTGRES_TEST_DSN is not set and Docker is not available")
    name = f"mw-publication-test-{uuid.uuid4().hex[:8]}"
    password = uuid.uuid4().hex
    started = subprocess.run(["docker", "run", "-d", "--name", name, "-e", f"POSTGRES_PASSWORD={password}",
                              "-p", "127.0.0.1::5432", POSTGRES_IMAGE], capture_output=True, text=True)
    if started.returncode != 0:
        pytest.skip(f"could not start {POSTGRES_IMAGE}: {started.stderr.strip()}")
    try:
        mapping = subprocess.run(["docker", "port", name, "5432/tcp"], capture_output=True, text=True,
                                 check=True).stdout
        port = int(mapping.splitlines()[0].rsplit(":", 1)[1])
        dsn = make_conninfo(host="127.0.0.1", port=port, user="postgres", password=password, dbname="postgres")
        _wait_for(dsn)
        yield dsn
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", name], capture_output=True)


def _dsn(base: str, **changes: Any) -> str:
    return make_conninfo(base, **changes)


@pytest.fixture(scope="session")
def roles(admin_dsn: str) -> None:
    with closing(psycopg.connect(admin_dsn, autocommit=True)) as connection:
        for role, password in ((pub.READER_ROLE, READER_PASSWORD), (PUBLISHER_ROLE, PUBLISHER_PASSWORD)):
            exists = connection.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
            verb = "ALTER" if exists else "CREATE"
            connection.execute(psycopg.sql.SQL("{} ROLE {} LOGIN PASSWORD {}").format(
                psycopg.sql.SQL(verb), psycopg.sql.Identifier(role), psycopg.sql.Literal(password)))


@pytest.fixture()
def database(admin_dsn: str, roles: None) -> Iterator[dict[str, str]]:
    """A fresh database owned by the publisher, with schema ``hltv_ml`` as the reader provisioning leaves it."""
    name = f"mw_publication_{uuid.uuid4().hex[:12]}"
    with closing(psycopg.connect(admin_dsn, autocommit=True)) as connection:
        connection.execute(f'CREATE DATABASE "{name}" OWNER "{PUBLISHER_ROLE}"')
    publisher = _dsn(admin_dsn, dbname=name, user=PUBLISHER_ROLE, password=PUBLISHER_PASSWORD)
    with closing(psycopg.connect(publisher, autocommit=True)) as connection:
        connection.execute(f"CREATE SCHEMA {SCHEMA}")
        connection.execute(f"GRANT USAGE ON SCHEMA {SCHEMA} TO {pub.READER_ROLE}")
        connection.execute(f"CREATE TABLE {SCHEMA}.{UNRELATED_TABLE} (player TEXT PRIMARY KEY, strength DOUBLE "
                           "PRECISION)")
        connection.execute(f"INSERT INTO {SCHEMA}.{UNRELATED_TABLE} VALUES ('p1', 1.5)")
    try:
        yield {"publisher": publisher,
               "reader": _dsn(admin_dsn, dbname=name, user=pub.READER_ROLE, password=READER_PASSWORD),
               "admin": _dsn(admin_dsn, dbname=name)}
    finally:
        with closing(psycopg.connect(admin_dsn, autocommit=True)) as connection:
            connection.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def _connector(dsn: str):
    return lambda: psycopg.connect(dsn)


@pytest.fixture(autouse=True)
def _no_retry_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pub, "PUBLISH_RETRY_DELAY_SECONDS", 0.0)


# ------------------------------------------------------------------ reading back


def _expected_rows(content: PublicationContent) -> dict[str, list[tuple[Any, ...]]]:
    """The rows the tables must hold, in primary-key order, derived from the content (not from the database)."""
    expected: dict[str, list[tuple[Any, ...]]] = {}
    arrow = {"team_rating_history": content.team_rating_history,
             "team_map_offset_history": content.team_map_offset_history,
             "match_winner_predictions": content.match_winner_predictions,
             "map_winner_predictions": content.map_winner_predictions}
    for definition in pub.TABLES[:4]:
        table = arrow[definition.name]
        rows = list(zip(*(table.column(name).to_pylist() for name in definition.column_names)))
        key = [definition.column_names.index(name) for name in definition.primary_key]
        expected[definition.name] = sorted(rows, key=lambda row: tuple(row[i] for i in key))
    expected["match_winner_model_versions"] = [
        (v.content_id, v.release, v.fit_cut, dict(v.metrics), v.promoted_at, list(v.aliases))
        for v in content.model_versions]
    record = content.record
    expected["match_winner_publication"] = [
        (record.data_day, record.as_of_day, record.model_release, record.model_content_id,
         dict(record.gate_results))]
    return expected


def _read_tables(dsn: str) -> dict[str, list[tuple[Any, ...]]]:
    rows: dict[str, list[tuple[Any, ...]]] = {}
    with closing(psycopg.connect(dsn, autocommit=True)) as connection:
        for definition in pub.TABLES:
            names = [n for n in definition.column_names if n != "published_at"]
            order = ", ".join(definition.primary_key)
            rows[definition.name] = connection.execute(
                f"SELECT {', '.join(names)} FROM {SCHEMA}.{definition.name} ORDER BY {order}").fetchall()
    return rows


def _snapshot_statement() -> str:
    """One statement reading every published table: row counts and the generation markers."""
    counts = ", ".join(f"(SELECT count(*) FROM {SCHEMA}.{name})" for name in pub.TABLE_NAMES)
    return (f"SELECT {counts}, (SELECT min(model_config_hash) FROM {SCHEMA}.team_rating_history), "
            f"(SELECT gate_results->>'generation' FROM {SCHEMA}.match_winner_publication)")


def _observation(content: PublicationContent, generation: str) -> tuple[Any, ...]:
    counts = tuple(len(rows) for rows in _expected_rows(content).values())
    return (*counts, f"hash-{generation}", generation)


def _schema_relations(dsn: str) -> set[str]:
    with closing(psycopg.connect(dsn, autocommit=True)) as connection:
        return {row[0] for row in connection.execute(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s", (SCHEMA,)).fetchall()}


# ------------------------------------------------------------------ swap and repeatability


def test_publication_writes_the_six_tables_and_reader_can_only_select(database) -> None:
    content = build_content()

    result = pub.publish(content, SCHEMA, _connector(database["publisher"]))

    assert _read_tables(database["publisher"]) == _expected_rows(content)
    assert result.row_counts == {name: len(rows) for name, rows in _expected_rows(content).items()}
    assert result.published_at.tzinfo is not None
    # The reader logs in and reads every table; every write is refused.
    assert _read_tables(database["reader"]) == _expected_rows(content)
    with closing(psycopg.connect(database["reader"])) as reader:
        for name in pub.TABLE_NAMES:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                reader.execute(f"DELETE FROM {SCHEMA}.{name}")
            reader.rollback()
    with closing(psycopg.connect(database["admin"], autocommit=True)) as admin:
        privileges = admin.execute(
            "SELECT table_name, privilege_type FROM information_schema.role_table_grants "
            "WHERE grantee = %s AND table_schema = %s ORDER BY 1, 2", (pub.READER_ROLE, SCHEMA)).fetchall()
        published_at = admin.execute(f"SELECT published_at FROM {SCHEMA}.match_winner_publication").fetchone()[0]
    assert privileges == sorted((name, "SELECT") for name in pub.TABLE_NAMES)
    assert published_at == result.published_at


def test_republishing_is_repeatable_and_replaces_every_table(database) -> None:
    first, second = build_content("a", teams=3), build_content("b", teams=5)
    connect = _connector(database["publisher"])

    pub.publish(first, SCHEMA, connect)
    # A write privilege granted by hand on a published table does not survive the next swap.
    with closing(psycopg.connect(database["publisher"], autocommit=True)) as connection:
        connection.execute(f"GRANT INSERT ON {SCHEMA}.team_rating_history TO {pub.READER_ROLE}")
    pub.publish(first, SCHEMA, connect)
    assert _read_tables(database["reader"]) == _expected_rows(first)

    pub.publish(second, SCHEMA, connect)

    assert _read_tables(database["reader"]) == _expected_rows(second)
    with closing(psycopg.connect(database["admin"], autocommit=True)) as admin:
        writes = admin.execute(
            "SELECT count(*) FROM information_schema.role_table_grants WHERE grantee = %s "
            "AND privilege_type <> 'SELECT'", (pub.READER_ROLE,)).fetchone()[0]
        unrelated = admin.execute(f"SELECT * FROM {SCHEMA}.{UNRELATED_TABLE}").fetchall()
    assert writes == 0
    assert unrelated == [("p1", 1.5)]
    # Only the six tables, their key indexes and the unrelated table with its index: no staging leftovers.
    assert _schema_relations(database["admin"]) == {
        *pub.TABLE_NAMES, *(name + "_pkey" for name in pub.TABLE_NAMES), UNRELATED_TABLE, UNRELATED_TABLE + "_pkey"}


# ------------------------------------------------------------------ readers during the swap


class _PausingConnection:
    """A real connection whose commit first runs ``before_commit`` (the swap is done, not yet visible)."""

    def __init__(self, connection: psycopg.Connection, before_commit) -> None:
        self._connection = connection
        self._before_commit = before_commit

    def cursor(self):
        return self._connection.cursor()

    def commit(self) -> None:
        self._before_commit()
        self._connection.commit()

    def rollback(self) -> None:
        self._connection.rollback()

    def close(self) -> None:
        self._connection.close()

    @property
    def closed(self) -> bool:
        return self._connection.closed


def _wait_until_blocked(admin_dsn: str, application_name: str) -> None:
    deadline = time.monotonic() + 20
    with closing(psycopg.connect(admin_dsn, autocommit=True)) as admin:
        while time.monotonic() < deadline:
            waiting = admin.execute("SELECT count(*) FROM pg_stat_activity WHERE application_name = %s "
                                    "AND wait_event_type = 'Lock'", (application_name,)).fetchone()[0]
            if waiting:
                return
            time.sleep(0.05)
    raise AssertionError("the reader never waited for the swap's lock")


def test_reader_during_the_swap_waits_and_then_sees_the_whole_new_publication(database) -> None:
    first, second = build_content("a", teams=3), build_content("b", teams=5)
    pub.publish(first, SCHEMA, _connector(database["publisher"]))
    observed: list[Any] = []
    application_name = f"reader_{uuid.uuid4().hex[:8]}"

    def read() -> None:
        try:
            with closing(psycopg.connect(database["reader"], autocommit=True,
                                         application_name=application_name)) as reader:
                observed.append(reader.execute(_snapshot_statement()).fetchone())
        except Exception as exc:  # recorded and asserted on below
            observed.append(exc)

    reader_thread = threading.Thread(target=read)

    def before_commit() -> None:
        reader_thread.start()
        _wait_until_blocked(database["admin"], application_name)
        assert observed == []  # still waiting: it saw neither a half-written nor a missing table

    pub.publish(second, SCHEMA, lambda: _PausingConnection(psycopg.connect(database["publisher"]), before_commit))
    reader_thread.join(timeout=30)

    assert observed == [_observation(second, "b")]


def test_readers_see_one_whole_publication_at_a_time_while_publications_repeat(database) -> None:
    contents = {"a": build_content("a", teams=3), "b": build_content("b", teams=5)}
    pub.publish(contents["a"], SCHEMA, _connector(database["publisher"]))
    allowed = {_observation(content, generation) for generation, content in contents.items()}
    observed: list[Any] = []
    stop = threading.Event()

    def read() -> None:
        with closing(psycopg.connect(database["reader"], autocommit=True)) as reader:
            while not stop.is_set():
                try:
                    observed.append(reader.execute(_snapshot_statement()).fetchone())
                except Exception as exc:  # recorded and asserted on below
                    observed.append(exc)

    readers = [threading.Thread(target=read) for _ in range(2)]
    for thread in readers:
        thread.start()
    try:
        for generation in "babababa":
            pub.publish(contents[generation], SCHEMA, _connector(database["publisher"]))
    finally:
        stop.set()
        for thread in readers:
            thread.join(timeout=30)

    assert observed
    assert [item for item in observed if item not in allowed] == []
    assert {item[-1] for item in observed} <= {"a", "b"}


# ------------------------------------------------------------------ failures leave the previous publication


def test_content_rejected_by_the_database_leaves_the_previous_publication(database) -> None:
    first = build_content("a")
    pub.publish(first, SCHEMA, _connector(database["publisher"]))
    second = _with_column(build_content("b"), "map_winner_predictions", "p_team1_win", pa.array([0.7, 1.5]))

    with pytest.raises(pub.PublicationError, match="probability_in_unit_interval"):
        pub.publish(second, SCHEMA, _connector(database["publisher"]))

    assert _read_tables(database["reader"]) == _expected_rows(first)
    assert not any(name.endswith(pub.STAGING_SUFFIX) for name in _schema_relations(database["admin"]))


def test_object_of_someone_else_depending_on_a_table_stops_the_publication_and_survives(database) -> None:
    first = build_content("a")
    pub.publish(first, SCHEMA, _connector(database["publisher"]))
    with closing(psycopg.connect(database["publisher"], autocommit=True)) as connection:
        connection.execute("CREATE VIEW public.rating_copy AS SELECT * FROM hltv_ml.team_rating_history")

    with pytest.raises(pub.PublicationError, match="depend"):
        pub.publish(build_content("b"), SCHEMA, _connector(database["publisher"]))

    assert _read_tables(database["reader"]) == _expected_rows(first)
    with closing(psycopg.connect(database["admin"], autocommit=True)) as admin:
        assert admin.execute("SELECT count(*) FROM public.rating_copy").fetchone()[0] == 3


def test_transient_connection_errors_are_retried(database) -> None:
    content = build_content()
    attempts: list[int] = []

    def flaky() -> psycopg.Connection:
        attempts.append(1)
        if len(attempts) < pub.PUBLISH_ATTEMPTS:
            raise psycopg.OperationalError("connection refused (planned)")
        return psycopg.connect(database["publisher"])

    pub.publish(content, SCHEMA, flaky)

    assert len(attempts) == pub.PUBLISH_ATTEMPTS
    assert _read_tables(database["reader"]) == _expected_rows(content)


def test_lock_held_by_a_reader_is_retried_then_fails_and_leaves_the_previous_publication(
        database, monkeypatch: pytest.MonkeyPatch) -> None:
    first = build_content("a")
    pub.publish(first, SCHEMA, _connector(database["publisher"]))
    monkeypatch.setattr(pub, "LOCK_TIMEOUT", "200ms")
    attempts: list[int] = []

    def counting() -> psycopg.Connection:
        attempts.append(1)
        return psycopg.connect(database["publisher"])

    with closing(psycopg.connect(database["reader"])) as long_reader:
        long_reader.execute(f"SELECT count(*) FROM {SCHEMA}.match_winner_predictions").fetchone()
        # The reader's transaction stays open and keeps its lock on the table.
        with pytest.raises(pub.PublicationError, match=f"after {pub.PUBLISH_ATTEMPTS} attempts"):
            pub.publish(build_content("b"), SCHEMA, counting)
        long_reader.rollback()

    assert len(attempts) == pub.PUBLISH_ATTEMPTS
    assert _read_tables(database["reader"]) == _expected_rows(first)
    pub.publish(build_content("b"), SCHEMA, counting)
    assert _read_tables(database["reader"]) == _expected_rows(build_content("b"))


def test_non_transient_errors_are_not_retried(database) -> None:
    attempts: list[int] = []

    def counting() -> psycopg.Connection:
        attempts.append(1)
        return psycopg.connect(database["publisher"])

    with pytest.raises(pub.PublicationError):
        pub.publish(build_content(), "schema_that_does_not_exist", counting)

    assert len(attempts) == 1
