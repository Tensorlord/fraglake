"""Publication of a finished run: the table, the three views, idempotence and isolation.

Expectations are written by hand from the task's acceptance criteria and the rating spec: the ranking rows below
are planted (scores chosen so the expected order is obvious), and the expected view contents are derived from
them here, not from the publisher.  The database tests need a Postgres server: ``DUEL_RATING_TEST_POSTGRES_HOST``,
``_PORT``, ``_DATABASE``, ``_USER`` and ``_PASSWORD`` name one (CI starts a service container); without them a
disposable ``postgres`` container is started through Docker; without Docker those tests skip.  Every test works in
its own scratch schema.
"""
from __future__ import annotations

import contextlib
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import date
from pathlib import Path
from typing import Any, Callable, Iterator

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import publication as pub  # noqa: E402
from player_duel_rating.__main__ import EXIT_INVALID_CONFIGURATION, EXIT_OK, EXIT_RUN_FAILED, main  # noqa: E402
from player_duel_rating.config import ConfigurationError, DuelRatingConfig  # noqa: E402
from player_duel_rating.duel_extraction import DatabaseCredentials  # noqa: E402
from player_duel_rating.pipeline import (  # noqa: E402
    CONFIG_HASH_KEY, DATA_SNAPSHOT_KEY, MANIFEST_FILE, RANKING_FILE, RUNS_DIRECTORY)
from player_duel_rating.ranking import RANKING_SCHEMA  # noqa: E402
from test_player_duel_rating_run import make_config, write_config  # noqa: E402

CREDENTIALS = DatabaseCredentials("publisher-user", "publisher-secret-password")
SNAPSHOT = "snapshot-1"
D1, D2 = date(2026, 3, 16), date(2026, 3, 30)
P1, P2, P3, P4, P5 = (76561198000000000 + n for n in range(1, 6))

# (as_of, rank, steam_id, hltv_id, name, strength, uncertainty, conservative, display, duels, maps, in_window, last)
# D1 lists P1..P4.  D2 lists P2, P1, P5: P1 and P2 tie on the conservative score, so SteamID decides (P1 first);
# P3 and P4 are not listed on D2 (no longer eligible), P3 would out-score P5 if it were.
PLANTED = [
    (D1, 1, P1, 11, "one", 2.5, 0.5, 2.0, 100.0, 300, 30, 25, date(2026, 3, 14)),
    (D1, 2, P2, 12, "two", 1.5, 0.5, 1.0, 66.0, 280, 28, 24, date(2026, 3, 13)),
    (D1, 3, P3, None, "three", 1.0, 0.5, 0.5, 50.0, 200, 22, 20, date(2026, 3, 12)),
    (D1, 4, P4, 14, "four", -0.5, 0.5, -1.0, 0.0, 150, 21, 21, date(2026, 3, 10)),
    (D2, 1, P2, 12, "two", 2.0, 0.5, 1.5, 100.0, 320, 31, 25, date(2026, 3, 28)),
    (D2, 2, P1, 11, "one", 2.0, 0.5, 1.5, 100.0, 330, 32, 26, date(2026, 3, 27)),
    (D2, 3, P5, 15, "five", 0.7, 0.5, 0.2, 40.0, 120, 21, 21, date(2026, 3, 26)),
]
HISTORY_ORDER = [(D1, P1), (D1, P2), (D1, P3), (D1, P4), (D2, P2), (D2, P1), (D2, P5)]
CURRENT_EXPECTED = {P1: D2, P2: D2, P3: D1, P4: D1, P5: D2}  # latest snapshot of every player
RANKED_EXPECTED = [P1, P2, P5]  # eligible on D2 only, conservative score descending, ties by SteamID


def write_run(config: DuelRatingConfig, rows: list[tuple[Any, ...]] = PLANTED, *, snapshot: str = SNAPSHOT) -> Path:
    """Write ``runs/<hash>/`` the way ``pipeline.run`` does, from planted ranking rows."""
    names = [field.name for field in RANKING_SCHEMA]
    columns = {name: pa.array([row[i] for row in rows], RANKING_SCHEMA.field(name).type) for i, name in enumerate(names)}
    table = pa.table(columns, schema=RANKING_SCHEMA)
    table = table.append_column("config_hash", pa.array([config.config_hash] * len(rows), pa.string()))
    table = table.append_column("data_snapshot", pa.array([snapshot] * len(rows), pa.string()))
    table = table.replace_schema_metadata({CONFIG_HASH_KEY: config.config_hash.encode(),
                                           DATA_SNAPSHOT_KEY: snapshot.encode()})
    directory = Path(config.output.experiment_location) / RUNS_DIRECTORY / config.config_hash
    directory.mkdir(parents=True)
    pq.write_table(table, directory / RANKING_FILE)
    manifest = {"config_hash": config.config_hash, "data_snapshot": snapshot, "config": config.to_dict()}
    (directory / MANIFEST_FILE).write_text(json.dumps(manifest), encoding="utf-8")
    return directory


def target_for(schema: str = "hltv_ml") -> pub.PublicationTarget:
    return pub.PublicationTarget("127.0.0.1", 5433, "cs_platform", schema)


# ------------------------------------------------------------------ a recording stand-in for the connection


class RecordingConnection:
    def __init__(self, fail_on: Callable[[str], bool] | None = None) -> None:
        self.statements: list[str] = []
        self.copied: list[Any] = []
        self.commits = self.rollbacks = 0
        self.closed = False
        self._fail_on = fail_on

    def cursor(self) -> RecordingConnection:
        return self

    def __enter__(self) -> RecordingConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, statement: str, parameters: Any = None) -> None:
        if self._fail_on is not None and self._fail_on(statement):
            raise RuntimeError("planned failure")
        self.statements.append(statement)

    @contextlib.contextmanager
    def copy(self, statement: str) -> Iterator[RecordingConnection]:
        self.statements.append(statement)
        yield self

    def write_row(self, row: Any) -> None:
        self.copied.append(row)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


# ------------------------------------------------------------------ target document


def target_payload(**changes: Any) -> dict[str, Any]:
    target = {"host": "127.0.0.1", "port": 15433, "database": "cs_platform", "schema": "scratch_1"}
    target.update(changes)
    return {"version": 1, "target": target}


def test_the_example_target_is_valid() -> None:
    example = Path(__file__).resolve().parents[1] / "player_duel_rating" / "config" / "publication.example.yaml"
    target = pub.load_target(example)
    assert (target.host, target.port, target.database, target.schema) == ("192.0.2.10", 5432, "cs_platform", "hltv_ml")


@pytest.mark.parametrize("payload", [
    {**target_payload(), "extra": 1},
    {"target": target_payload()["target"]},
    {"version": 1},
    target_payload(password="x"),
    target_payload(user="someone"),
    target_payload(host="user:pw@host"),
    target_payload(schema="a;DROP SCHEMA hltv_ml"),
    target_payload(schema='bad"name'),
    target_payload(database="platform db"),
    target_payload(port=0),
    target_payload(port="5432"),
])
def test_invalid_target_is_rejected(payload: dict[str, Any]) -> None:
    with pytest.raises(ConfigurationError):
        pub.load_target_from_mapping(payload)


def test_schema_override_is_validated_like_the_configured_schema() -> None:
    assert pub.with_schema(target_for(), "scratch_2").schema == "scratch_2"
    with pytest.raises(ConfigurationError):
        pub.with_schema(target_for(), 'x"; DROP SCHEMA hltv_ml; --')


# ------------------------------------------------------------------ reading the run


def test_unknown_or_malformed_hash_is_refused(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    with pytest.raises(ConfigurationError):
        pub.load_run(tmp_path, "../" + config.config_hash)
    with pytest.raises(pub.PublicationError, match="No readable run"):
        pub.load_run(config.output.experiment_location, config.config_hash)


def test_run_rows_are_ordered_and_typed_for_the_table(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config, list(reversed(PLANTED)))

    run = pub.load_run(config.output.experiment_location, config.config_hash)

    assert [(row[3], int(row[5])) for row in run.rows] == HISTORY_ORDER
    first = run.rows[0]
    assert first == (pub.RATING_VERSION, config.config_hash, SNAPSHOT, D1, 1, str(P1), 11, "one",
                     2.5, 0.5, 2.0, 100.0, 300, 30, 25, date(2026, 3, 14))
    assert run.rows[2][6] is None  # P3 has no HLTV identity
    assert run.as_of_dates == 2


def test_a_run_whose_files_belong_to_another_configuration_is_refused(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    other = make_config(tmp_path, **{"ranking.k": 2.0})
    directory = write_run(config)
    # the files of `other` placed under the directory of `config`
    other_directory = write_run(other)
    for name in (RANKING_FILE, MANIFEST_FILE):
        (directory / name).write_bytes((other_directory / name).read_bytes())

    with pytest.raises(pub.PublicationError):
        pub.load_run(config.output.experiment_location, config.config_hash)


def test_rows_tagged_with_another_hash_are_refused(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    directory = write_run(config)
    table = pq.read_table(directory / RANKING_FILE)
    index = table.schema.get_field_index("config_hash")
    forged = table.set_column(index, "config_hash", pa.array(["0" * 64] * table.num_rows))
    pq.write_table(forged.replace_schema_metadata(table.schema.metadata), directory / RANKING_FILE)

    with pytest.raises(pub.PublicationError, match="another configuration"):
        pub.load_run(config.output.experiment_location, config.config_hash)


def test_a_run_that_lists_nobody_is_not_published(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config, [])
    with pytest.raises(pub.PublicationError, match="nothing to publish"):
        pub.load_run(config.output.experiment_location, config.config_hash)


def test_a_player_listed_twice_on_one_date_is_refused(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config, [PLANTED[0], PLANTED[0]])
    with pytest.raises(pub.PublicationError, match="twice"):
        pub.load_run(config.output.experiment_location, config.config_hash)


# ------------------------------------------------------------------ statements: structural isolation


def published_statements(tmp_path: Path, schema: str) -> RecordingConnection:
    config = make_config(tmp_path)
    write_run(config)
    connection = RecordingConnection()
    pub.publish(config.output.experiment_location, config.config_hash, target_for(schema), CREDENTIALS,
                connect=lambda target, credentials: connection)
    return connection


def test_publication_runs_in_one_committed_transaction_and_closes_the_connection(tmp_path: Path) -> None:
    connection = published_statements(tmp_path, "scratch_1")
    assert (connection.commits, connection.rollbacks, connection.closed) == (1, 0, True)
    assert len(connection.copied) == len(PLANTED)


def test_every_issued_statement_stays_inside_the_owned_objects(tmp_path: Path) -> None:
    schema = "hltv_ml"  # the production schema, where the player-strength objects live
    connection = published_statements(tmp_path, schema)
    owned = {"player_duel_rating_history", "player_duel_rating_history__staging",
             "player_duel_rating_history__replaced", "v_player_duel_ratings_history",
             "v_player_duel_ratings_current", "v_player_duel_ratings_current_ranked"}

    for statement in connection.statements:
        text = statement.lower()
        assert "player_strength" not in text
        assert "cascade" not in text and "truncate" not in text and "delete" not in text
        assert "main." not in text
        for name in text.replace('"', " ").replace("'", " ").replace(".", " ").replace("(", " ").split():
            if name.startswith(("v_", "player_duel")) and name != pub.RATING_VERSION:
                assert name in owned, name
    drops = [s for s in connection.statements if s.startswith("DROP")]
    assert drops == ['DROP TABLE IF EXISTS "hltv_ml"."player_duel_rating_history__replaced"']


def test_no_owned_object_can_be_a_player_strength_object() -> None:
    assert not any("player_strength" in name for name in pub.OWNED_RELATIONS)
    assert pub.RATING_VERSION == "player_duel_rating"


@pytest.mark.parametrize("statement", [
    'DROP VIEW "hltv_ml"."v_player_strength_ratings_current"',
    'DROP VIEW IF EXISTS "hltv_ml"."v_player_strength_ratings_current" CASCADE',
    'DROP TABLE IF EXISTS "hltv_ml"."player_strength_rating_history"',
    'DROP TABLE IF EXISTS "hltv_ml"."player_duel_rating_history" CASCADE',
    'DROP TABLE IF EXISTS "other_schema"."player_duel_rating_history"',
    'ALTER TABLE "hltv_ml"."player_strength_rating_history" RENAME TO "player_duel_rating_history"',
    'ALTER TABLE "hltv_ml"."player_duel_rating_history" RENAME TO "player_strength_rating_history"',
    'TRUNCATE "hltv_ml"."player_strength_rating_history"',
    'DELETE FROM "hltv_ml"."player_strength_rating_history"',
    'DELETE FROM "hltv_ml"."player_duel_rating_history"',
    'UPDATE "hltv_ml"."player_duel_rating_history" SET rank = 1',
    'INSERT INTO "hltv_ml"."player_duel_rating_history" SELECT 1',
    'DROP SCHEMA "hltv_ml" CASCADE',
    'CREATE OR REPLACE VIEW "hltv_ml"."v_player_strength_ratings_history" AS\nSELECT 1',
    'CREATE OR REPLACE VIEW "hltv_ml"."v_player_duel_ratings_history" AS\nSELECT * FROM "hltv_ml"."player_strength_rating_history"',
    'CREATE OR REPLACE VIEW "hltv_ml"."v_player_duel_ratings_history" AS\nSELECT 1; DROP TABLE x',
    'DROP TABLE IF EXISTS "hltv_ml"."player_duel_rating_history__replaced"; DROP TABLE "hltv_ml"."t"',
    'COPY "hltv_ml"."player_strength_rating_history" ("a") FROM STDIN',
    'COPY "hltv_ml"."player_duel_rating_history" ("a") TO STDOUT',
    'SELECT 1',
])
def test_the_guard_refuses_statements_that_could_reach_other_objects(statement: str) -> None:
    with pytest.raises(pub.PublicationError):
        pub.assert_owned_statement(statement, "hltv_ml")


def test_a_statement_for_another_schema_than_the_target_is_refused() -> None:
    with pytest.raises(pub.PublicationError):
        pub.assert_owned_statement('DROP TABLE IF EXISTS "scratch"."player_duel_rating_history"', "hltv_ml")


def test_the_writer_cannot_be_made_to_issue_a_foreign_statement(tmp_path: Path) -> None:
    # Every statement the writer builds goes through the guard: a guard that refuses the writer's own
    # first statement stops the publication before anything reaches the database.
    config = make_config(tmp_path)
    write_run(config)
    connection = RecordingConnection()
    bad_target = pub.PublicationTarget("127.0.0.1", 5433, "cs_platform", 'x"."y')  # bypasses load_target on purpose
    with pytest.raises(pub.PublicationError):
        pub.publish(config.output.experiment_location, config.config_hash, bad_target, CREDENTIALS,
                    connect=lambda target, credentials: connection)
    assert connection.statements == [] and connection.rollbacks == 1


def test_a_failed_statement_rolls_back_and_closes(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    connection = RecordingConnection(fail_on=lambda s: s.startswith("ALTER TABLE") and "RENAME" in s)
    with pytest.raises(RuntimeError, match="planned failure"):
        pub.publish(config.output.experiment_location, config.config_hash, target_for("scratch_1"), CREDENTIALS,
                    connect=lambda target, credentials: connection)
    assert (connection.commits, connection.rollbacks, connection.closed) == (0, 1, True)


def test_a_transient_connection_error_is_retried_and_publishes_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pub, "PUBLISH_RETRY_DELAY_SECONDS", 0)
    config = make_config(tmp_path)
    write_run(config)
    good = RecordingConnection()
    attempts: list[int] = []

    def connect(target: pub.PublicationTarget, credentials: DatabaseCredentials) -> RecordingConnection:
        attempts.append(1)
        if len(attempts) == 1:
            raise psycopg.OperationalError("connection dropped")
        return good

    result = pub.publish(config.output.experiment_location, config.config_hash, target_for("scratch_1"), CREDENTIALS,
                         connect=connect)
    assert len(attempts) == 2 and good.commits == 1 and result.row_count == len(PLANTED)


def test_a_persistent_connection_error_is_reported_after_bounded_attempts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pub, "PUBLISH_RETRY_DELAY_SECONDS", 0)
    config = make_config(tmp_path)
    write_run(config)
    attempts: list[int] = []

    def connect(target: pub.PublicationTarget, credentials: DatabaseCredentials) -> RecordingConnection:
        attempts.append(1)
        raise psycopg.OperationalError("refused")

    with pytest.raises(pub.PublicationError, match="after 3 attempts"):
        pub.publish(config.output.experiment_location, config.config_hash, target_for("scratch_1"), CREDENTIALS,
                    connect=connect)
    assert len(attempts) == pub.PUBLISH_ATTEMPTS


def test_credentials_reach_only_the_connection_factory(tmp_path: Path) -> None:
    connection = published_statements(tmp_path, "scratch_1")
    blob = "\n".join(connection.statements) + repr(connection.copied)
    assert CREDENTIALS.user not in blob and CREDENTIALS.password not in blob
    source = Path(pub.__file__).read_text(encoding="utf-8")
    assert "os.environ" not in source and "getenv" not in source and "import os" not in source  # the caller supplies credentials; no fallback here


# ------------------------------------------------------------------ the command line


def publish_arguments(tmp_path: Path, config: DuelRatingConfig, *extra: str) -> list[str]:
    """A valid ``publish`` command line; an option repeated in ``extra`` replaces the valid one."""
    path = write_config(tmp_path / "environment.yaml", config)
    target = write_target(tmp_path / "valid-target.yaml")
    return ["publish", "--config", str(path), "--config-hash", config.config_hash, "--target", str(target), *extra]


def write_target(path: Path, **changes: Any) -> Path:
    import yaml
    path.write_text(yaml.safe_dump(target_payload(**changes)), encoding="utf-8")
    return path


class SpyPublisher:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, pub.PublicationTarget, DatabaseCredentials]] = []

    def __call__(self, location: str, config_hash: str, target: pub.PublicationTarget,
                 credentials: DatabaseCredentials) -> pub.PublicationResult:
        self.calls.append((location, config_hash, target, credentials))
        return pub.PublicationResult(config_hash, target.schema, f"{target.schema}.t", (f"{target.schema}.v",), 7, 2)


@pytest.fixture()
def database_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(de.DATABASE_USER_VARIABLE, CREDENTIALS.user)
    monkeypatch.setenv(de.DATABASE_PASSWORD_VARIABLE, CREDENTIALS.password)


@pytest.mark.parametrize("missing", ["--config", "--target"])
def test_cli_publish_requires_the_configuration_and_the_target(missing: str,
                                                               capsys: pytest.CaptureFixture[str]) -> None:
    given = {"--config": "environment.yaml", "--config-hash": "0" * 64, "--target": "target.yaml"}
    del given[missing]

    with pytest.raises(SystemExit) as exit_info:
        main(["publish", *(word for option in given.items() for word in option)], publisher=SpyPublisher())

    assert exit_info.value.code == EXIT_INVALID_CONFIGURATION
    assert f"required: {missing}" in capsys.readouterr().err


def test_cli_publish_passes_run_target_and_environment_credentials(
        tmp_path: Path, database_credentials: None, capsys: pytest.CaptureFixture[str]) -> None:
    config = make_config(tmp_path)
    target = write_target(tmp_path / "target.yaml")
    spy = SpyPublisher()

    code = main(publish_arguments(tmp_path, config, "--target", str(target)), publisher=spy)

    assert code == EXIT_OK
    location, config_hash, used, credentials = spy.calls[0]
    assert (location, config_hash) == (config.output.experiment_location, config.config_hash)
    assert used == pub.PublicationTarget("127.0.0.1", 15433, "cs_platform", "scratch_1")
    assert credentials == CREDENTIALS
    output = capsys.readouterr().out
    assert f"config_hash={config.config_hash}" in output and "rows=7" in output
    assert CREDENTIALS.password not in output


def test_cli_schema_argument_overrides_the_target_schema(tmp_path: Path, database_credentials: None) -> None:
    config = make_config(tmp_path)
    target = write_target(tmp_path / "target.yaml")
    spy = SpyPublisher()

    assert main(publish_arguments(tmp_path, config, "--target", str(target), "--schema", "scratch_9"),
                publisher=spy) == EXIT_OK
    assert spy.calls[0][2].schema == "scratch_9"


@pytest.mark.parametrize("extra", [["--schema", 'x"; DROP SCHEMA hltv_ml'], ["--target", "missing-target.yaml"]])
def test_cli_invalid_target_or_schema_exits_2_before_credentials(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra: list[str]) -> None:
    monkeypatch.delenv(de.DATABASE_USER_VARIABLE, raising=False)
    config = make_config(tmp_path)
    spy = SpyPublisher()
    assert main(publish_arguments(tmp_path, config, *extra), publisher=spy) == EXIT_INVALID_CONFIGURATION
    assert spy.calls == []


def test_cli_malformed_hash_exits_2(tmp_path: Path, database_credentials: None) -> None:
    config = make_config(tmp_path)
    arguments = publish_arguments(tmp_path, config)
    arguments[arguments.index("--config-hash") + 1] = "../escape"
    spy = SpyPublisher()
    assert main(arguments, publisher=spy) == EXIT_INVALID_CONFIGURATION
    assert spy.calls == []


def test_cli_without_database_credentials_fails_before_publishing(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    for name in (de.DATABASE_USER_VARIABLE, de.DATABASE_PASSWORD_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    config = make_config(tmp_path)
    spy = SpyPublisher()

    assert main(publish_arguments(tmp_path, config), publisher=spy) == EXIT_RUN_FAILED
    assert "no fallback" in capsys.readouterr().err
    assert spy.calls == []


def test_cli_reports_an_unpublishable_run_with_status_1(
        tmp_path: Path, database_credentials: None, capsys: pytest.CaptureFixture[str]) -> None:
    config = make_config(tmp_path)  # no run was written
    assert main(publish_arguments(tmp_path, config)) == EXIT_RUN_FAILED
    assert "No readable run" in capsys.readouterr().err


# ------------------------------------------------------------------ a real Postgres


def _server_from_environment() -> dict[str, Any] | None:
    names = ("HOST", "PORT", "DATABASE", "USER", "PASSWORD")
    values = {name: os.environ.get(f"DUEL_RATING_TEST_POSTGRES_{name}") for name in names}
    if not all(values.values()):
        return None
    return {"host": values["HOST"], "port": int(str(values["PORT"])), "dbname": values["DATABASE"],
            "user": values["USER"], "password": values["PASSWORD"]}


def _wait_for(parameters: dict[str, Any]) -> None:
    deadline = time.monotonic() + 60
    while True:
        try:
            psycopg.connect(**parameters, connect_timeout=2).close()
            return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@pytest.fixture(scope="session")
def server() -> Iterator[dict[str, Any]]:
    found = _server_from_environment()
    if found is not None:
        _wait_for(found)
        yield found
        return
    name = f"duel-publication-test-{uuid.uuid4().hex[:8]}"
    password = uuid.uuid4().hex
    started = subprocess.run(
        ["docker", "run", "-d", "--name", name, "-e", f"POSTGRES_PASSWORD={password}", "-p", "127.0.0.1::5432",
         "postgres:16-alpine"], capture_output=True, text=True) if _docker_available() else None
    if started is None or started.returncode != 0:
        pytest.skip("no Postgres: set DUEL_RATING_TEST_POSTGRES_* or make Docker available")
    try:
        mapping = subprocess.run(["docker", "port", name, "5432/tcp"], capture_output=True, text=True, check=True).stdout
        port = int(mapping.splitlines()[0].rsplit(":", 1)[1])
        parameters = {"host": "127.0.0.1", "port": port, "dbname": "postgres", "user": "postgres", "password": password}
        _wait_for(parameters)
        yield parameters
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", name], capture_output=True)


def _docker_available() -> bool:
    try:
        return subprocess.run(["docker", "version"], capture_output=True).returncode == 0
    except OSError:
        return False


class Database:
    """Test-side access to the scratch schema; the publisher under test never uses this connection."""

    def __init__(self, parameters: dict[str, Any], schema: str) -> None:
        self.parameters = parameters
        self.schema = schema

    def target(self) -> pub.PublicationTarget:
        return pub.PublicationTarget(self.parameters["host"], self.parameters["port"], self.parameters["dbname"],
                                     self.schema)

    def credentials(self) -> DatabaseCredentials:
        return DatabaseCredentials(self.parameters["user"], self.parameters["password"])

    def query(self, sql: str, *args: Any) -> list[tuple[Any, ...]]:
        with psycopg.connect(**self.parameters) as connection:
            return connection.execute(sql, args or None).fetchall()  # type: ignore[arg-type]

    def execute(self, sql: str) -> None:
        with psycopg.connect(**self.parameters) as connection:
            connection.execute(sql)  # type: ignore[arg-type]

    def publish(self, config: DuelRatingConfig, connect: Any = pub.connect_postgres) -> pub.PublicationResult:
        return pub.publish(config.output.experiment_location, config.config_hash, self.target(), self.credentials(),
                           connect=connect)

    def relations(self) -> dict[str, str]:
        rows = self.query("SELECT c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                          "WHERE n.nspname = %s AND c.relkind IN ('r', 'v')", self.schema)
        return {name: kind for name, kind in rows}

    def history_rows(self) -> list[tuple[Any, ...]]:
        return self.query(f'SELECT * FROM "{self.schema}".v_player_duel_ratings_history ORDER BY as_of_date, rank')

    def fingerprint(self, names: list[str]) -> dict[str, Any]:
        """Identity (oid), definition and content of the named relations: equal before and after means untouched."""
        out: dict[str, Any] = {}
        for name in names:
            qualified = f'"{self.schema}"."{name}"'
            oid, kind = self.query("SELECT c.oid::bigint, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                                   "WHERE n.nspname = %s AND c.relname = %s", self.schema, name)[0]
            if kind == "v":
                out[name] = (oid, self.query("SELECT pg_get_viewdef(%s::oid)", oid), self.query(f"SELECT * FROM {qualified} ORDER BY 1, 2"))
            else:
                out[name] = (oid, self.query(f"SELECT * FROM {qualified} ORDER BY 1, 2"))
        return out


@pytest.fixture()
def database(server: dict[str, Any]) -> Iterator[Database]:
    schema = f"duel_pub_{uuid.uuid4().hex[:10]}"
    scratch = Database(server, schema)
    try:
        yield scratch
    finally:
        scratch.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


def test_publishing_into_a_scratch_schema_creates_the_table_and_the_three_views(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)

    result = database.publish(config)

    assert database.relations() == {
        "player_duel_rating_history": "r", "v_player_duel_ratings_history": "v",
        "v_player_duel_ratings_current": "v", "v_player_duel_ratings_current_ranked": "v"}
    assert result.row_count == len(PLANTED) and result.as_of_dates == 2
    stored = database.query(f'SELECT rating_version, config_hash, data_snapshot FROM "{database.schema}".player_duel_rating_history')
    assert set(stored) == {("player_duel_rating", config.config_hash, SNAPSHOT)} and len(stored) == len(PLANTED)


def test_history_view_returns_every_published_row_unchanged(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    database.publish(config)

    rows = database.history_rows()

    by_key = {(r[3], int(r[5])): r for r in rows}
    assert set(by_key) == set(HISTORY_ORDER)
    for planted in PLANTED:
        row = by_key[(planted[0], planted[2])]
        assert row[:3] == ("player_duel_rating", config.config_hash, SNAPSHOT)
        assert (row[4], row[6], row[7], row[8], row[9], row[10], row[11], row[12], row[13], row[14], row[15]) == (
            planted[1], planted[3], planted[4], planted[5], planted[6], planted[7], planted[8], planted[9],
            planted[10], planted[11], planted[12])


def test_current_has_the_latest_snapshot_of_every_player_and_marks_the_eligible(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    database.publish(config)

    rows = database.query(f'SELECT player_steam_id, as_of_date, is_eligible FROM "{database.schema}".v_player_duel_ratings_current')

    assert {int(steam): as_of for steam, as_of, _ in rows} == CURRENT_EXPECTED
    assert {int(steam) for steam, _, eligible in rows if eligible} == set(RANKED_EXPECTED)
    assert len(rows) == len(CURRENT_EXPECTED)


def test_current_ranked_lists_only_eligible_players_in_conservative_order(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    database.publish(config)

    rows = database.query(f'SELECT player_steam_id, conservative_score, rank FROM "{database.schema}".v_player_duel_ratings_current_ranked')

    assert [int(r[0]) for r in rows] == RANKED_EXPECTED  # P3 (0.5) and P4 are not eligible any more
    assert [r[1] for r in rows] == [1.5, 1.5, 0.2]       # descending; the tie is ordered by SteamID


def test_republishing_the_same_run_changes_nothing_observable(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    database.publish(config)
    names = ["v_player_duel_ratings_history", "v_player_duel_ratings_current", "v_player_duel_ratings_current_ranked"]
    before = database.fingerprint(names)
    before_rows = database.query(f'SELECT * FROM "{database.schema}".player_duel_rating_history ORDER BY as_of_date, rank')
    before_relations = database.relations()

    database.publish(config)
    database.publish(config)

    assert {k: v[1:] for k, v in database.fingerprint(names).items()} == {k: v[1:] for k, v in before.items()}
    assert database.query(f'SELECT * FROM "{database.schema}".player_duel_rating_history ORDER BY as_of_date, rank') == before_rows
    assert database.relations() == before_relations  # no staging or replaced table left behind


def test_publishing_another_run_replaces_the_data_and_the_views_follow_its_hash(database: Database, tmp_path: Path) -> None:
    first, second = make_config(tmp_path), make_config(tmp_path, **{"ranking.k": 2.0})
    write_run(first)
    write_run(second, [PLANTED[4], PLANTED[6]], snapshot="snapshot-2")
    database.publish(first)

    database.publish(second)

    rows = database.history_rows()
    assert {r[1] for r in rows} == {second.config_hash} and len(rows) == 2
    assert [int(r[0]) for r in database.query(
        f'SELECT player_steam_id FROM "{database.schema}".v_player_duel_ratings_current_ranked')] == [P2, P5]
    assert database.query(f'SELECT count(*) FROM "{database.schema}".player_duel_rating_history') == [(2,)]


def test_views_filter_by_the_published_hash(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    database.publish(config)
    # a row of another hash in the same table (as a foreign writer or a half-done change would leave it)
    database.execute(f'INSERT INTO "{database.schema}".player_duel_rating_history '
                     f"SELECT rating_version, '{'f' * 64}', data_snapshot, as_of_date, rank, '1', player_hltv_id, "
                     f"player_name, strength, uncertainty, conservative_score, display_score, duel_count, map_count, "
                     f"maps_in_window, last_match_date FROM \"{database.schema}\".player_duel_rating_history LIMIT 1")

    assert len(database.history_rows()) == len(PLANTED)
    assert database.query(f'SELECT count(*) FROM "{database.schema}".v_player_duel_ratings_current')[0][0] == len(CURRENT_EXPECTED)


PLAYER_STRENGTH_VIEWS = ["v_player_strength_ratings_history", "v_player_strength_ratings_current",
                         "v_player_strength_ratings_current_ranked", "v_player_strength_ratings_ml_asof"]


def seed_player_strength_objects(database: Database) -> list[str]:
    """Stand-ins for the production objects, in the same schema the publisher writes to."""
    schema = database.schema
    database.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
    database.execute(f'CREATE TABLE "{schema}".player_strength_rating_history (rating_version text, player_steam_id text, mu double precision)')
    database.execute(f'INSERT INTO "{schema}".player_strength_rating_history VALUES (\'player_strength_v1\', \'1\', 25.0), (\'player_strength_v1\', \'2\', 31.5)')
    database.execute(f'CREATE VIEW "{schema}".v_player_strength_ratings_history AS SELECT * FROM "{schema}".player_strength_rating_history')
    database.execute(f'CREATE VIEW "{schema}".v_player_strength_ratings_current AS SELECT * FROM "{schema}".v_player_strength_ratings_history')
    database.execute(f'CREATE VIEW "{schema}".v_player_strength_ratings_current_ranked AS SELECT * FROM "{schema}".v_player_strength_ratings_current ORDER BY mu DESC')
    database.execute(f'CREATE VIEW "{schema}".v_player_strength_ratings_ml_asof AS SELECT * FROM "{schema}".v_player_strength_ratings_history')
    return ["player_strength_rating_history", *PLAYER_STRENGTH_VIEWS]


def test_player_strength_objects_next_to_the_publication_are_untouched(database: Database, tmp_path: Path) -> None:
    names = seed_player_strength_objects(database)
    before = database.fingerprint(names)
    config = make_config(tmp_path)
    write_run(config)

    database.publish(config)
    database.publish(config)
    other = make_config(tmp_path, **{"ranking.k": 3.0})
    write_run(other, PLANTED[:2])
    database.publish(other)

    assert database.fingerprint(names) == before


def test_a_failed_publication_leaves_the_previous_one_and_everything_else_intact(database: Database, tmp_path: Path) -> None:
    names = seed_player_strength_objects(database)
    first, second = make_config(tmp_path), make_config(tmp_path, **{"ranking.k": 2.0})
    write_run(first)
    write_run(second, PLANTED[:2])
    database.publish(first)
    watched = [*names, "v_player_duel_ratings_history", "v_player_duel_ratings_current",
               "v_player_duel_ratings_current_ranked", "player_duel_rating_history"]
    before = database.fingerprint(watched)
    before_relations = database.relations()

    class FailingConnection:
        """The real connection, failing right after the views were redefined, at the last step of the swap."""

        def __init__(self, inner: Any) -> None:
            self.inner = inner

        def cursor(self) -> Any:
            real = self.inner.cursor()

            class Cursor:
                def __enter__(self) -> Any:
                    real.__enter__()
                    return self

                def __exit__(self, *exc: object) -> Any:
                    return real.__exit__(*exc)

                def execute(self, statement: str, parameters: Any = None) -> None:
                    if statement.startswith("DROP TABLE IF EXISTS"):
                        raise RuntimeError("planned failure")
                    real.execute(statement, parameters)

                def copy(self, statement: str) -> Any:
                    return real.copy(statement)

            return Cursor()

        def commit(self) -> None:
            self.inner.commit()

        def rollback(self) -> None:
            self.inner.rollback()

        def close(self) -> None:
            self.inner.close()

    def connect(target: pub.PublicationTarget, credentials: DatabaseCredentials) -> Any:
        return FailingConnection(pub.connect_postgres(target, credentials))

    with pytest.raises(RuntimeError, match="planned failure"):
        database.publish(second, connect=connect)

    assert database.fingerprint(watched) == before
    assert database.relations() == before_relations
    assert {r[1] for r in database.history_rows()} == {first.config_hash}


def test_views_built_on_the_publication_survive_a_republication(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    database.publish(config)
    database.execute(f'CREATE VIEW "{database.schema}".consumer AS SELECT player_steam_id FROM "{database.schema}".v_player_duel_ratings_current_ranked')

    database.publish(config)

    assert [int(r[0]) for r in database.query(f'SELECT player_steam_id FROM "{database.schema}".consumer')] == RANKED_EXPECTED


def test_publish_creates_a_missing_target_schema(database: Database, tmp_path: Path) -> None:
    config = make_config(tmp_path)
    write_run(config)
    assert database.query("SELECT 1 FROM pg_namespace WHERE nspname = %s", database.schema) == []

    database.publish(config)

    assert database.query("SELECT 1 FROM pg_namespace WHERE nspname = %s", database.schema) == [(1,)]
