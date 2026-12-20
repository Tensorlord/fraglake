"""Publication: write one chosen run's ranking history to Postgres ``hltv_ml`` and expose it through views.

``publish`` takes a run by its configuration hash (the directory ``runs/<hash>/`` that ``pipeline.run``
wrote), checks that the files belong to that hash, and replaces the published history with it under the
rating version ``RATING_VERSION``.  Objects, all in the target schema:

``player_duel_rating_history``           one row per eligible player and as-of date of the run
``v_player_duel_ratings_history``        the history of the published hash
``v_player_duel_ratings_current``        the latest published snapshot of every player; ``is_eligible`` marks the
                                         players listed at the latest as-of date
``v_player_duel_ratings_current_ranked`` only those eligible players, ordered by conservative score, then SteamID

The views are filtered by the configuration hash that was published, in the style of the player-strength views.

Staged swap.  The new table is built under a staging name, then, in the same transaction, the live table is
renamed aside, the staging table takes its name, the views are redefined on it and the old table is dropped.
Readers see the old data or the new data, never a missing relation; any failure rolls the whole publication back,
so the previous publication survives.  Redefining the views (instead of dropping them) keeps views that other
people built on top of them.  Republishing the same run leaves the same rows and the same view definitions.

Isolation from ``player_strength_v1``.  The writer works in the target schema, next to the player-strength
objects, so it cannot be allowed to build a statement it did not intend.  Every statement is checked by
``assert_owned_statement`` before it reaches the database: it must have one of a few fixed shapes and may
mention only the objects in ``OWNED_RELATIONS`` of the target schema.  No other object can be created,
renamed, dropped or read, and ``CASCADE`` does not occur, so no player-strength object is reachable.

The existing staged-swap publisher in ``ml/player_strength_rating`` is not reused as code: it fixes the
player-strength column list, drops the player-strength views of the schema on every swap, falls back to
default credentials and needs pandas and psycopg2, none of which this package carries.  Its staging-table and
single-transaction-swap design and its bounded retry of transient connection errors are kept.

Credentials (``PLATFORM_PG_USER``, ``PLATFORM_PG_PASSWORD``) come from the process environment (the machine's secret store)
through ``duel_extraction.database_credentials_from_environment``; the target location (host, port, database,
schema) comes from the publication target document.  Neither is stored with the run.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from .config import (_HOST_PATTERN, _IDENTIFIER_PATTERN, ConfigurationError, _integer, _keys, _mapping,
                     _pattern_string, load_config_from_mapping)
from .duel_extraction import DatabaseCredentials
from .pipeline import CONFIG_HASH_KEY, MANIFEST_FILE, RANKING_FILE, RUNS_DIRECTORY
from .ranking import RANKING_SCHEMA

RATING_VERSION = "player_duel_rating"
HISTORY_TABLE = "player_duel_rating_history"
STAGING_TABLE = f"{HISTORY_TABLE}__staging"
REPLACED_TABLE = f"{HISTORY_TABLE}__replaced"
HISTORY_VIEW = "v_player_duel_ratings_history"
CURRENT_VIEW = "v_player_duel_ratings_current"
CURRENT_RANKED_VIEW = "v_player_duel_ratings_current_ranked"
VIEWS = (HISTORY_VIEW, CURRENT_VIEW, CURRENT_RANKED_VIEW)  # creation order: each reads the one before it
OWNED_RELATIONS = frozenset({HISTORY_TABLE, STAGING_TABLE, REPLACED_TABLE, *VIEWS})

# Column name and Postgres type of the published table, in COPY order.
HISTORY_COLUMNS: tuple[tuple[str, str], ...] = (
    ("rating_version", "TEXT"), ("config_hash", "TEXT"), ("data_snapshot", "TEXT"), ("as_of_date", "DATE"),
    ("rank", "INTEGER"), ("player_steam_id", "TEXT"), ("player_hltv_id", "BIGINT"), ("player_name", "TEXT"),
    ("strength", "DOUBLE PRECISION"), ("uncertainty", "DOUBLE PRECISION"),
    ("conservative_score", "DOUBLE PRECISION"), ("display_score", "DOUBLE PRECISION"),
    ("duel_count", "BIGINT"), ("map_count", "BIGINT"), ("maps_in_window", "BIGINT"), ("last_match_date", "DATE"))
HISTORY_COLUMN_NAMES = tuple(name for name, _ in HISTORY_COLUMNS)

CONFIG_HASH_PATTERN = re.compile(r"[0-9a-f]{64}")
CONNECT_TIMEOUT_SECONDS = 10
PUBLISH_ATTEMPTS = 3
PUBLISH_RETRY_DELAY_SECONDS = 0.5


class PublicationError(RuntimeError):
    """The run cannot be published, or a statement would leave the objects this module owns."""


# --------------------------------------------------------------------------------------------------
# Target
# --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class PublicationTarget:
    """Where the rating store is; credentials are never part of it."""

    host: str
    port: int
    database: str
    schema: str


def load_target_from_mapping(payload: Mapping[str, Any]) -> PublicationTarget:
    root = _mapping(payload, "publication target")
    _keys(root, "publication target", {"version", "target"})
    _integer(root["version"], "version", 1)
    raw = _mapping(root["target"], "target")
    _keys(raw, "target", {"host", "port", "database", "schema"})
    return PublicationTarget(
        _pattern_string(raw["host"], "target.host", _HOST_PATTERN, "a bare host name"),
        _integer(raw["port"], "target.port", 1, 65535),
        _pattern_string(raw["database"], "target.database", _IDENTIFIER_PATTERN, "a plain identifier"),
        _pattern_string(raw["schema"], "target.schema", _IDENTIFIER_PATTERN, "a plain identifier"))


def load_target(path: str | Path) -> PublicationTarget:
    """Load and validate the publication target YAML."""
    try:
        import yaml  # type: ignore
    except ImportError as exc:
        raise ConfigurationError("PyYAML is required to load the publication target.") from exc
    source = Path(path)
    try:
        payload = yaml.safe_load(source.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigurationError(f"Could not load publication target at {source}: {exc}") from exc
    try:
        return load_target_from_mapping(payload)
    except ConfigurationError as exc:
        raise ConfigurationError(f"{source}: {exc}") from exc


def with_schema(target: PublicationTarget, schema: str) -> PublicationTarget:
    """The same target with another schema, validated like the configured one."""
    checked = _pattern_string(schema, "schema", _IDENTIFIER_PATTERN, "a plain identifier")
    return PublicationTarget(target.host, target.port, target.database, checked)


# --------------------------------------------------------------------------------------------------
# The run being published
# --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class PublishableRun:
    config_hash: str
    data_snapshot: str
    rows: tuple[tuple[Any, ...], ...]  # HISTORY_COLUMNS order, sorted by (as_of_date, rank)
    as_of_dates: int


def check_config_hash(config_hash: str) -> str:
    if not CONFIG_HASH_PATTERN.fullmatch(config_hash):
        raise ConfigurationError("The configuration hash must be 64 lowercase hexadecimal characters.")
    return config_hash


def load_run(experiment_location: str | Path, config_hash: str) -> PublishableRun:
    """Read ``runs/<config_hash>/`` and check that its files are the output of that configuration."""
    check_config_hash(config_hash)
    directory = Path(experiment_location) / RUNS_DIRECTORY / config_hash
    try:
        manifest = json.loads((directory / MANIFEST_FILE).read_text(encoding="utf-8"))
        table = pq.read_table(directory / RANKING_FILE)
    except (OSError, ValueError, pa.ArrowException) as exc:
        raise PublicationError(f"No readable run {config_hash} at {directory}: {exc}") from exc
    try:
        recomputed = load_config_from_mapping(manifest["config"]).config_hash
    except (KeyError, ConfigurationError) as exc:
        raise PublicationError(f"The manifest of run {config_hash} holds no valid configuration: {exc}") from exc
    if manifest.get("config_hash") != config_hash or recomputed != config_hash:
        raise PublicationError(f"The manifest in {directory} does not belong to configuration {config_hash}.")
    snapshot = manifest.get("data_snapshot")
    expected = {field.name for field in RANKING_SCHEMA} | {"config_hash", "data_snapshot"}
    if not isinstance(snapshot, str) or not expected <= set(table.schema.names):
        raise PublicationError(f"{directory / RANKING_FILE} is not a ranking table of a duel rating run.")
    if (table.schema.metadata or {}).get(CONFIG_HASH_KEY) != config_hash.encode():
        raise PublicationError(f"{directory / RANKING_FILE} is not tagged with configuration {config_hash}.")
    columns = {name: table.column(name).to_pylist() for name in expected}
    if any(value != config_hash for value in columns["config_hash"]) \
            or any(value != snapshot for value in columns["data_snapshot"]):
        raise PublicationError(f"{directory / RANKING_FILE} holds rows of another configuration or data snapshot.")
    if table.num_rows == 0:
        raise PublicationError(f"Run {config_hash} lists no players; there is nothing to publish.")
    rows = sorted(
        (RATING_VERSION, config_hash, snapshot, columns["as_of"][i], columns["rank"][i], str(columns["steam_id"][i]),
         columns["hltv_id"][i], columns["name"][i], columns["strength"][i], columns["uncertainty"][i],
         columns["conservative_score"][i], columns["display_score"][i], columns["duel_count"][i],
         columns["map_count"][i], columns["maps_in_window"][i], columns["last_match_date"][i])
        for i in range(table.num_rows))
    keys = [(row[3], row[5]) for row in rows]
    if len(set(keys)) != len(keys):
        raise PublicationError(f"Run {config_hash} lists a player twice on one as-of date.")
    return PublishableRun(config_hash, snapshot, tuple(rows), len({row[3] for row in rows}))


# --------------------------------------------------------------------------------------------------
# Statements and the guard
# --------------------------------------------------------------------------------------------------

def _quoted(name: str) -> str:
    return f'"{name}"'


def _relation(schema: str, name: str) -> str:
    return f'"{schema}"."{name}"'


def _history_view_sql(schema: str, config_hash: str) -> str:
    columns = ", ".join(HISTORY_COLUMN_NAMES)
    return (f"CREATE OR REPLACE VIEW {_relation(schema, HISTORY_VIEW)} AS\n"
            f"SELECT {columns}\nFROM {_relation(schema, HISTORY_TABLE)}\n"
            f"WHERE rating_version = '{RATING_VERSION}' AND config_hash = '{check_config_hash(config_hash)}'")


def _current_view_sql(schema: str) -> str:
    columns = ", ".join(HISTORY_COLUMN_NAMES)
    return (f"CREATE OR REPLACE VIEW {_relation(schema, CURRENT_VIEW)} AS\n"
            "WITH latest AS (\n"
            f"    SELECT {columns},\n"
            "        ROW_NUMBER() OVER (PARTITION BY player_steam_id ORDER BY as_of_date DESC) AS snapshot_rank,\n"
            "        MAX(as_of_date) OVER () AS latest_as_of_date\n"
            f"    FROM {_relation(schema, HISTORY_VIEW)}\n"
            ")\n"
            f"SELECT {columns}, (as_of_date = latest_as_of_date) AS is_eligible\n"
            "FROM latest\nWHERE snapshot_rank = 1")


def _current_ranked_view_sql(schema: str) -> str:
    return (f"CREATE OR REPLACE VIEW {_relation(schema, CURRENT_RANKED_VIEW)} AS\n"
            f"SELECT *\nFROM {_relation(schema, CURRENT_VIEW)}\nWHERE is_eligible\n"
            "ORDER BY conservative_score DESC, CAST(player_steam_id AS BIGINT)")


def view_statements(schema: str, config_hash: str) -> tuple[str, str, str]:
    """The three view definitions in creation order."""
    return (_history_view_sql(schema, config_hash), _current_view_sql(schema), _current_ranked_view_sql(schema))


_QUALIFIED_REFERENCE = re.compile(r'"([^"]*)"\s*\.\s*"([^"]*)"')
_FORBIDDEN_WORDS = re.compile(r"\b(CASCADE|TRUNCATE|DELETE|UPDATE|INSERT|GRANT|REVOKE|DROP|ALTER|COMMENT)\b", re.IGNORECASE)


def _owned_names() -> str:
    return "|".join(re.escape(name) for name in sorted(OWNED_RELATIONS))


def _statement_shapes(schema: str) -> tuple[re.Pattern[str], ...]:
    owned = _owned_names()
    qualified = rf'"{re.escape(schema)}"\."(?:{owned})"'
    flags = re.DOTALL
    return (
        re.compile(rf'CREATE SCHEMA IF NOT EXISTS "{re.escape(schema)}"', flags),
        re.compile(r"SELECT pg_advisory_xact_lock\(%s\)", flags),
        re.compile(rf"CREATE TABLE {qualified} \([^;]*\)", flags),
        re.compile(rf"COPY {qualified} \([^;()]*\) FROM STDIN", flags),
        re.compile(rf'ALTER TABLE (?:IF EXISTS )?{qualified} RENAME TO "(?:{owned})"', flags),
        re.compile(rf"DROP TABLE IF EXISTS {qualified}", flags),
        re.compile(rf"CREATE OR REPLACE VIEW {qualified} AS\n.*", flags),
    )


def assert_owned_statement(statement: str, schema: str) -> None:
    """Raise ``PublicationError`` unless ``statement`` has an allowed shape and touches only owned objects.

    Allowed: ``CREATE SCHEMA IF NOT EXISTS``, the advisory lock, ``CREATE TABLE``, ``COPY ... FROM STDIN``,
    ``ALTER TABLE [IF EXISTS] ... RENAME TO``, ``DROP TABLE IF EXISTS`` and ``CREATE OR REPLACE VIEW`` -- the
    table and view statements only on ``OWNED_RELATIONS`` of ``schema``.  Anything else (another schema or
    object, ``CASCADE``, ``TRUNCATE``, data changes, several statements) is refused.
    """
    if not _IDENTIFIER_PATTERN.fullmatch(schema):
        raise PublicationError("The target schema must be a plain identifier.")
    if ";" in statement:
        raise PublicationError("A publication statement must be a single statement.")
    for reference_schema, name in _QUALIFIED_REFERENCE.findall(statement):
        if reference_schema != schema or name not in OWNED_RELATIONS:
            raise PublicationError(f"Statement refers to {reference_schema}.{name}, which publication does not own.")
    for shape in _statement_shapes(schema):
        if shape.fullmatch(statement):
            if statement.startswith("CREATE OR REPLACE VIEW"):
                body = statement.split(" AS\n", 1)[1]
                if _FORBIDDEN_WORDS.search(body):
                    raise PublicationError("A view definition must only read.")
            return
    raise PublicationError(f"Statement is not one the publication issues: {statement[:80]!r}")


class _GuardedCursor:
    """The only way the writer reaches the database: every statement is checked first."""

    def __init__(self, cursor: Any, schema: str) -> None:
        self._cursor = cursor
        self._schema = schema

    def execute(self, statement: str, parameters: Sequence[Any] | None = None) -> None:
        assert_owned_statement(statement, self._schema)
        self._cursor.execute(statement, parameters)

    def copy_rows(self, statement: str, rows: Sequence[Sequence[Any]]) -> None:
        assert_owned_statement(statement, self._schema)
        with self._cursor.copy(statement) as copy:
            for row in rows:
                copy.write_row(row)


def _lock_key(schema: str) -> int:
    digest = hashlib.sha256(f"{RATING_VERSION}:{schema}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def _swap(cursor: _GuardedCursor, schema: str, run: PublishableRun) -> None:
    history, staging, replaced = (_relation(schema, name) for name in (HISTORY_TABLE, STAGING_TABLE, REPLACED_TABLE))
    columns = ", ".join(_quoted(name) for name in HISTORY_COLUMN_NAMES)
    definitions = ", ".join(f"{_quoted(name)} {pg_type}" for name, pg_type in HISTORY_COLUMNS)
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {_quoted(schema)}")
    # One publisher per schema at a time; the lock is released with the transaction.
    cursor.execute("SELECT pg_advisory_xact_lock(%s)", (_lock_key(schema),))
    cursor.execute(f"CREATE TABLE {staging} ({definitions})")
    cursor.copy_rows(f"COPY {staging} ({columns}) FROM STDIN", run.rows)
    cursor.execute(f"ALTER TABLE IF EXISTS {history} RENAME TO {_quoted(REPLACED_TABLE)}")
    cursor.execute(f"ALTER TABLE {staging} RENAME TO {_quoted(HISTORY_TABLE)}")
    for view in view_statements(schema, run.config_hash):
        cursor.execute(view)
    # The history view now reads the new table, so nothing depends on the old one any more.
    cursor.execute(f"DROP TABLE IF EXISTS {replaced}")


# --------------------------------------------------------------------------------------------------
# Publication
# --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class PublicationResult:
    config_hash: str
    schema: str
    history_table: str
    views: tuple[str, ...]
    row_count: int
    as_of_dates: int


ConnectionFactory = Callable[[PublicationTarget, DatabaseCredentials], Any]


def connect_postgres(target: PublicationTarget, credentials: DatabaseCredentials) -> Any:
    """A read-write connection; the transaction is managed by ``publish``."""
    return psycopg.connect(host=target.host, port=target.port, dbname=target.database, user=credentials.user,
                           password=credentials.password, connect_timeout=CONNECT_TIMEOUT_SECONDS)


def _publish_once(run: PublishableRun, target: PublicationTarget, credentials: DatabaseCredentials,
                  connect: ConnectionFactory) -> None:
    connection = connect(target, credentials)
    try:
        with connection.cursor() as raw_cursor:
            _swap(_GuardedCursor(raw_cursor, target.schema), target.schema, run)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def publish(experiment_location: str | Path, config_hash: str, target: PublicationTarget,
            credentials: DatabaseCredentials, *, connect: ConnectionFactory = connect_postgres) -> PublicationResult:
    """Publish the run with ``config_hash`` into ``target`` and return what was written.

    The run is read and checked before any connection is made.  A transient connection error is retried a
    bounded number of times; each attempt is one transaction, so a retry never sees a half-done publication.
    """
    run = load_run(experiment_location, config_hash)
    for attempt in range(1, PUBLISH_ATTEMPTS + 1):
        try:
            _publish_once(run, target, credentials, connect)
            break
        except psycopg.OperationalError as exc:
            if attempt == PUBLISH_ATTEMPTS:
                raise PublicationError(f"Publication failed after {attempt} attempts: {exc}") from exc
            time.sleep(PUBLISH_RETRY_DELAY_SECONDS * attempt)
    return PublicationResult(config_hash, target.schema, _relation(target.schema, HISTORY_TABLE),
                             tuple(_relation(target.schema, view) for view in VIEWS), len(run.rows), run.as_of_dates)
