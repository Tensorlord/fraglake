"""Publication of the match-winner outputs: six tables of Postgres schema ``hltv_ml`` replaced in one staged swap.

Tables (spec "Publication"; column lists in ``TABLES`` below):

``team_rating_history``          day x team: rating, variance, effective maps, rating configuration hash
``team_map_offset_history``      day x team x map: the team's map offset
``match_winner_predictions``     as-of day x match x predictor: series probability, status, reason, flags, lineups,
                                 outcome when played
``map_winner_predictions``       as-of day x match x map x predictor: map probability, status, outcome when played
``match_winner_model_versions``  one row per promoted model
``match_winner_publication``     one row: data day, as-of day, model release, published_at, gate results

Staged swap.  One transaction: every table is first built under ``<name>__staging`` and filled with ``COPY``; then,
for each table, the live table is dropped (``RESTRICT``, never ``CASCADE``), the staging table takes its name, its
primary-key index takes the live index name and ``SELECT`` is granted to ``hltv_ml_reader``; then the transaction
commits.  The six tables change together at the commit: a reader sees the previous publication or the new one,
never a missing table, a half-filled table or a mix of two publications.  A reader whose statement reaches a table
during the swap waits for the commit and then reads the new table (Postgres looks the name up again after the lock
is granted).  Any failure rolls the transaction back and the previous publication stays.

Grants.  A swapped-in table is a new table without privileges, so ``SELECT`` is granted to ``READER_ROLE`` inside
the swap.  Privileges granted by hand on the old table go with it; a missing reader role fails the publication.

Objects owned.  Only the six tables and their staging twins in the target schema are created, dropped or renamed.
An object of someone else that depends on a published table (a view, a foreign key) makes the ``DROP`` fail, so
the publication fails and nothing changes; no other object is touched.  The schema itself and the reader role's
``USAGE`` on it are provisioned by the deployment's reader-role SQL (not part of the public repository).

Known limit.  Postgres resolves table names with the latest catalog but reads rows with the transaction's
snapshot.  A ``REPEATABLE READ`` or ``SERIALIZABLE`` transaction that began before the swap committed and reads a
published table for the first time after it sees that table empty.  Single statements and ``READ COMMITTED``
transactions (Rill, the API) are not affected.

Retry.  Transient errors (``psycopg.OperationalError``: lost or refused connection, lock timeout, deadlock,
serialisation failure) are retried ``PUBLISH_ATTEMPTS`` times; each attempt is one whole transaction.  Any other
database error (a constraint violated by the content, a dependent object, a missing role) is not retried.

Why not ``ml/player_duel_rating/publication.py``.  Its swap is bound to its one history table, its three views,
the run directory it reads and a statement guard over exactly those names; the table-agnostic part is a few
statements.  Moving it to ``cs_platform_common`` would make that package depend on psycopg for two callers with
different table sets.  The design is the same: staging table, one-transaction swap, advisory lock, bounded retry.

Connection.  ``publish`` takes a zero-argument connection factory.  ``postgres_connector`` builds one from
``cs_platform_common.platform_pg.PlatformPgSettings``,
which carries the TLS rule; credentials are never part of this module's inputs otherwise.
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import re
import time
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Callable, Iterable, Mapping, Sequence

import psycopg
import pyarrow as pa
from psycopg import sql
from psycopg.types.json import Jsonb

READER_ROLE = "hltv_ml_reader"
STAGING_SUFFIX = "__staging"
PRIMARY_KEY_SUFFIX = "_pkey"
LOCK_NAMESPACE = "match_winner_publication"
LOCK_TIMEOUT = "30s"  # longest wait for a reader's lock before the attempt fails and is retried
CONNECT_TIMEOUT_SECONDS = 10
PUBLISH_ATTEMPTS = 3
PUBLISH_RETRY_DELAY_SECONDS = 1.0

_SCHEMA_PATTERN = re.compile(r"[a-z_][a-z0-9_]{0,62}")
_CONTENT_ID_PATTERN = re.compile(r"[a-z][a-z0-9-]*-[0-9a-f]{8}")
_RELEASE_PATTERN = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


class PublicationError(RuntimeError):
    """The content cannot be published, or the publication failed and the previous one stays."""


# --------------------------------------------------------------------------------------------------
# Table definitions
# --------------------------------------------------------------------------------------------------

def _is_text(arrow_type: pa.DataType) -> bool:
    return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)


def _is_integer_list(arrow_type: pa.DataType) -> bool:
    return ((pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type))
            and pa.types.is_integer(arrow_type.value_type))


def _is_timestamp_tz(arrow_type: pa.DataType) -> bool:
    return pa.types.is_timestamp(arrow_type) and arrow_type.tz is not None


# Postgres type -> the Arrow types a column of that type may arrive as.
_ARROW_TYPES: dict[str, Callable[[pa.DataType], bool]] = {
    "DATE": pa.types.is_date,
    "INTEGER": pa.types.is_integer,
    "DOUBLE PRECISION": pa.types.is_floating,
    "TEXT": _is_text,
    "BOOLEAN": pa.types.is_boolean,
    "INTEGER[]": _is_integer_list,
    "TIMESTAMPTZ": _is_timestamp_tz,
}


@dataclass(frozen=True)
class Column:
    name: str
    pg_type: str
    nullable: bool


@dataclass(frozen=True)
class TableDefinition:
    name: str
    columns: tuple[Column, ...]
    primary_key: tuple[str, ...]
    checks: tuple[tuple[str, str], ...] = ()  # (constraint name, boolean SQL expression over the columns)

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)

    @property
    def staging_name(self) -> str:
        return self.name + STAGING_SUFFIX


def _c(name: str, pg_type: str, nullable: bool = False) -> Column:
    return Column(name, pg_type, nullable)


_STATUS_CHECKS = (
    ("status_known", "status IN ('predicted', 'no_prediction')"),
    ("probability_iff_predicted", "(status = 'predicted') = (p_team1_win IS NOT NULL)"),
    ("reason_iff_no_prediction", "(status = 'no_prediction') = (reason IS NOT NULL)"),
    ("probability_in_unit_interval", "p_team1_win >= 0 AND p_team1_win <= 1"),
    ("outcome_only_when_played", "played OR team1_won IS NULL"),
)

TEAM_RATING_HISTORY = TableDefinition(
    "team_rating_history",
    (_c("day", "DATE"), _c("team_hltv_id", "INTEGER"), _c("rating", "DOUBLE PRECISION"),
     _c("var", "DOUBLE PRECISION"), _c("n_eff", "DOUBLE PRECISION"), _c("model_config_hash", "TEXT")),
    ("day", "team_hltv_id"))

TEAM_MAP_OFFSET_HISTORY = TableDefinition(
    "team_map_offset_history",
    (_c("day", "DATE"), _c("team_hltv_id", "INTEGER"), _c("map_name", "TEXT"),
     _c("map_offset", "DOUBLE PRECISION")),
    ("day", "team_hltv_id", "map_name"))

MATCH_WINNER_PREDICTIONS = TableDefinition(
    "match_winner_predictions",
    (_c("as_of_day", "DATE"), _c("hltv_match_id", "INTEGER"), _c("predictor", "TEXT"),
     _c("model_content_id", "TEXT", True),
     _c("match_start_time", "TIMESTAMPTZ", True), _c("best_of", "INTEGER", True), _c("event_name", "TEXT", True),
     _c("team1_hltv_id", "INTEGER", True), _c("team2_hltv_id", "INTEGER", True),
     _c("team1_name", "TEXT", True), _c("team2_name", "TEXT", True),
     _c("p_team1_win", "DOUBLE PRECISION", True), _c("status", "TEXT"), _c("reason", "TEXT", True),
     _c("lineup_differs_from_roster", "BOOLEAN"), _c("series_fallback_b4", "BOOLEAN"),
     _c("team1_unranked", "BOOLEAN"), _c("team2_unranked", "BOOLEAN"),
     _c("team1_lineup_hltv_ids", "INTEGER[]", True), _c("team2_lineup_hltv_ids", "INTEGER[]", True),
     _c("played", "BOOLEAN"), _c("team1_won", "BOOLEAN", True)),
    ("as_of_day", "hltv_match_id", "predictor"),
    _STATUS_CHECKS)

MAP_WINNER_PREDICTIONS = TableDefinition(
    "map_winner_predictions",
    (_c("as_of_day", "DATE"), _c("hltv_match_id", "INTEGER"), _c("map_name", "TEXT"), _c("predictor", "TEXT"),
     _c("model_content_id", "TEXT", True), _c("in_active_pool", "BOOLEAN"),
     _c("p_team1_win", "DOUBLE PRECISION", True), _c("status", "TEXT"), _c("reason", "TEXT", True),
     _c("played", "BOOLEAN"), _c("team1_won", "BOOLEAN", True)),
    ("as_of_day", "hltv_match_id", "map_name", "predictor"),
    _STATUS_CHECKS)

MATCH_WINNER_MODEL_VERSIONS = TableDefinition(
    "match_winner_model_versions",
    (_c("content_id", "TEXT"), _c("release", "TEXT"), _c("fit_cut", "DATE"), _c("metrics", "JSONB"),
     _c("promoted_at", "TIMESTAMPTZ"), _c("aliases", "TEXT[]")),
    ("content_id",))

MATCH_WINNER_PUBLICATION = TableDefinition(
    "match_winner_publication",
    (_c("data_day", "DATE"), _c("as_of_day", "DATE"), _c("model_release", "TEXT", True),
     _c("model_content_id", "TEXT", True), _c("published_at", "TIMESTAMPTZ"), _c("gate_results", "JSONB")),
    ("as_of_day",))

# Creation and swap order.  The four Arrow-fed tables first, then the two built from records.
TABLES: tuple[TableDefinition, ...] = (
    TEAM_RATING_HISTORY, TEAM_MAP_OFFSET_HISTORY, MATCH_WINNER_PREDICTIONS, MAP_WINNER_PREDICTIONS,
    MATCH_WINNER_MODEL_VERSIONS, MATCH_WINNER_PUBLICATION)
TABLE_NAMES: tuple[str, ...] = tuple(table.name for table in TABLES)


# --------------------------------------------------------------------------------------------------
# Content
# --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class ModelVersion:
    """One promoted model of the registry."""

    content_id: str
    release: str  # semver X.Y.Z
    fit_cut: date  # the model was fitted on matches before this day
    metrics: Mapping[str, Any]  # JSON-serialisable
    promoted_at: datetime  # timezone-aware
    aliases: tuple[str, ...]


@dataclass(frozen=True)
class PublicationRecord:
    """The one row of ``match_winner_publication``; ``published_at`` is stamped by the database."""

    data_day: date
    as_of_day: date
    model_release: str | None
    model_content_id: str | None
    gate_results: Mapping[str, Any]  # JSON-serialisable


@dataclass(frozen=True)
class PublicationContent:
    """Everything one publication writes.  Each Arrow table has exactly its definition's columns, in any order."""

    team_rating_history: pa.Table
    team_map_offset_history: pa.Table
    match_winner_predictions: pa.Table
    map_winner_predictions: pa.Table
    model_versions: tuple[ModelVersion, ...]
    record: PublicationRecord


@dataclass(frozen=True)
class PublicationResult:
    schema: str
    row_counts: Mapping[str, int]  # table name -> rows published
    published_at: datetime


@dataclass(frozen=True)
class _PreparedTable:
    definition: TableDefinition
    rows: tuple[tuple[Any, ...], ...]  # definition column order


def check_schema(schema: str) -> str:
    if not isinstance(schema, str) or not _SCHEMA_PATTERN.fullmatch(schema):
        raise PublicationError("The target schema must be a lowercase plain identifier.")
    return schema


def _arrow_rows(definition: TableDefinition, table: pa.Table) -> tuple[tuple[Any, ...], ...]:
    if not isinstance(table, pa.Table):
        raise PublicationError(f"{definition.name}: expected a pyarrow.Table, got {type(table).__name__}.")
    names = list(table.schema.names)
    expected = set(definition.column_names)
    if len(names) != len(set(names)) or set(names) != expected:
        missing = sorted(expected - set(names))
        extra = sorted(set(names) - expected)
        raise PublicationError(f"{definition.name}: columns differ from the definition "
                               f"(missing {missing}, unexpected {extra}, or a duplicate name).")
    for column in definition.columns:
        arrow_type = table.schema.field(column.name).type
        if pa.types.is_null(arrow_type):
            if not column.nullable and table.num_rows:
                raise PublicationError(f"{definition.name}.{column.name} must not be null.")
            continue
        if not _ARROW_TYPES[column.pg_type](arrow_type):
            raise PublicationError(f"{definition.name}.{column.name}: Arrow type {arrow_type} does not fit "
                                   f"{column.pg_type}.")
        if not column.nullable and table.column(column.name).null_count:
            raise PublicationError(f"{definition.name}.{column.name} must not be null.")
    columns = [table.column(name).to_pylist() for name in definition.column_names]
    return tuple(zip(*columns)) if columns else ()


def _json(value: Mapping[str, Any], label: str) -> Jsonb:
    try:
        json.dumps(value, allow_nan=False, sort_keys=True)
    except (TypeError, ValueError) as exc:
        raise PublicationError(f"{label} is not JSON-serialisable: {exc}") from exc
    return Jsonb(value)


def _model_version_rows(versions: Sequence[ModelVersion]) -> tuple[tuple[Any, ...], ...]:
    rows = []
    for version in versions:
        if not isinstance(version.content_id, str) or not _CONTENT_ID_PATTERN.fullmatch(version.content_id):
            raise PublicationError(f"Model content id {version.content_id!r} is not a store content id.")
        if not isinstance(version.release, str) or not _RELEASE_PATTERN.fullmatch(version.release):
            raise PublicationError(f"Model release {version.release!r} of {version.content_id} is not X.Y.Z.")
        if not isinstance(version.fit_cut, date) or isinstance(version.fit_cut, datetime):
            raise PublicationError(f"Model {version.content_id}: fit_cut must be a date.")
        if not isinstance(version.promoted_at, datetime) or version.promoted_at.tzinfo is None:
            raise PublicationError(f"Model {version.content_id}: promoted_at must be timezone-aware.")
        if any(not isinstance(alias, str) or not alias for alias in version.aliases):
            raise PublicationError(f"Model {version.content_id}: aliases must be non-empty strings.")
        rows.append((version.content_id, version.release, version.fit_cut,
                     _json(version.metrics, f"metrics of {version.content_id}"), version.promoted_at,
                     list(version.aliases)))
    return tuple(rows)


def _record_row(record: PublicationRecord) -> tuple[Any, ...]:
    for label, value in (("data_day", record.data_day), ("as_of_day", record.as_of_day)):
        if not isinstance(value, date) or isinstance(value, datetime):
            raise PublicationError(f"Publication {label} must be a date.")
    if record.model_release is not None and not _RELEASE_PATTERN.fullmatch(record.model_release):
        raise PublicationError(f"Publication model release {record.model_release!r} is not X.Y.Z.")
    if record.model_content_id is not None and not _CONTENT_ID_PATTERN.fullmatch(record.model_content_id):
        raise PublicationError(f"Publication model content id {record.model_content_id!r} is not a content id.")
    return (record.data_day, record.as_of_day, record.model_release, record.model_content_id,
            _json(record.gate_results, "gate_results"))


def prepare(content: PublicationContent) -> tuple[_PreparedTable, ...]:
    """Check the content against the definitions and turn it into rows, before any connection is made."""
    arrow_tables = (content.team_rating_history, content.team_map_offset_history,
                    content.match_winner_predictions, content.map_winner_predictions)
    prepared = [_PreparedTable(definition, _arrow_rows(definition, table))
                for definition, table in zip(TABLES[:4], arrow_tables)]
    prepared.append(_PreparedTable(MATCH_WINNER_MODEL_VERSIONS, _model_version_rows(content.model_versions)))
    prepared.append(_PreparedTable(MATCH_WINNER_PUBLICATION, (_record_row(content.record),)))
    return tuple(prepared)


# --------------------------------------------------------------------------------------------------
# Statements
# --------------------------------------------------------------------------------------------------

def _relation(schema: str, name: str) -> sql.Composed:
    return sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(name))


def create_staging_statement(schema: str, definition: TableDefinition) -> sql.Composed:
    """``CREATE TABLE <schema>.<name>__staging`` with the columns, the primary key and the checks."""
    parts = [sql.SQL("{} {}{}").format(sql.Identifier(column.name), sql.SQL(column.pg_type),
                                       sql.SQL("" if column.nullable else " NOT NULL"))
             for column in definition.columns]
    parts.append(sql.SQL("CONSTRAINT {} PRIMARY KEY ({})").format(
        sql.Identifier(definition.staging_name + PRIMARY_KEY_SUFFIX),
        sql.SQL(", ").join(sql.Identifier(name) for name in definition.primary_key)))
    parts.extend(sql.SQL("CONSTRAINT {} CHECK ({})").format(sql.Identifier(name), sql.SQL(expression))
                 for name, expression in definition.checks)
    return sql.SQL("CREATE TABLE {} ({})").format(_relation(schema, definition.staging_name),
                                                   sql.SQL(", ").join(parts))


def _copy_statement(schema: str, definition: TableDefinition, columns: Iterable[str]) -> sql.Composed:
    return sql.SQL("COPY {} ({}) FROM STDIN").format(
        _relation(schema, definition.staging_name), sql.SQL(", ").join(sql.Identifier(name) for name in columns))


def _swap_statements(schema: str, definition: TableDefinition) -> tuple[sql.Composed, ...]:
    """Drop the live table (RESTRICT), rename the staging table and its key index into place, grant SELECT."""
    return (
        sql.SQL("DROP TABLE IF EXISTS {} RESTRICT").format(_relation(schema, definition.name)),
        sql.SQL("ALTER TABLE {} RENAME TO {}").format(_relation(schema, definition.staging_name),
                                                       sql.Identifier(definition.name)),
        sql.SQL("ALTER INDEX {} RENAME TO {}").format(
            _relation(schema, definition.staging_name + PRIMARY_KEY_SUFFIX),
            sql.Identifier(definition.name + PRIMARY_KEY_SUFFIX)),
        sql.SQL("GRANT SELECT ON {} TO {}").format(_relation(schema, definition.name), sql.Identifier(READER_ROLE)),
    )


def lock_key(schema: str) -> int:
    digest = hashlib.sha256(f"{LOCK_NAMESPACE}:{schema}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def _run_transaction(cursor: Any, schema: str, tables: Sequence[_PreparedTable]) -> datetime:
    cursor.execute(sql.SQL("SET LOCAL lock_timeout = {}").format(sql.Literal(LOCK_TIMEOUT)))
    # One publisher per schema at a time; released with the transaction.
    cursor.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key(schema),))
    published_at: datetime | None = None
    for table in tables:
        definition = table.definition
        cursor.execute(create_staging_statement(schema, definition))
        if definition is MATCH_WINNER_PUBLICATION:
            names = [name for name in definition.column_names if name != "published_at"]
            cursor.execute(sql.SQL("INSERT INTO {} ({}, {}) VALUES ({}, clock_timestamp()) RETURNING {}").format(
                _relation(schema, definition.staging_name), sql.SQL(", ").join(map(sql.Identifier, names)),
                sql.Identifier("published_at"), sql.SQL(", ").join(sql.Placeholder() * len(names)),
                sql.Identifier("published_at")), table.rows[0])
            published_at = cursor.fetchone()[0]
            continue
        with cursor.copy(_copy_statement(schema, definition, definition.column_names)) as copy:
            for row in table.rows:
                copy.write_row(row)
    for table in tables:
        for statement in _swap_statements(schema, table.definition):
            cursor.execute(statement)
    assert published_at is not None
    return published_at


# --------------------------------------------------------------------------------------------------
# Publication
# --------------------------------------------------------------------------------------------------

ConnectionFactory = Callable[[], Any]


def postgres_connector(settings: Any) -> ConnectionFactory:
    """A factory of read-write psycopg connections from ``PlatformPgSettings`` (host, port, database, user, password and
    the TLS rule's ``sslmode``).  ``publish`` manages the transaction."""

    def connect() -> psycopg.Connection:
        return psycopg.connect(**settings.libpq_options(), connect_timeout=CONNECT_TIMEOUT_SECONDS)

    return connect


def _publish_once(tables: Sequence[_PreparedTable], schema: str, connect: ConnectionFactory) -> datetime:
    connection = connect()
    try:
        with connection.cursor() as cursor:
            published_at = _run_transaction(cursor, schema, tables)
        connection.commit()
        return published_at
    except BaseException:
        if not connection.closed:
            with contextlib.suppress(psycopg.Error):
                connection.rollback()
        raise
    finally:
        connection.close()


def publish(content: PublicationContent, schema: str, connect: ConnectionFactory) -> PublicationResult:
    """Replace the six tables of ``schema`` with ``content`` in one transaction and return what was written.

    The content is checked before any connection is made.  A transient error (``psycopg.OperationalError``) is
    retried up to ``PUBLISH_ATTEMPTS`` attempts in all; any other failure raises ``PublicationError`` at once.
    After a failure the previous publication is unchanged.
    """
    check_schema(schema)
    tables = prepare(content)
    for attempt in range(1, PUBLISH_ATTEMPTS + 1):
        try:
            published_at = _publish_once(tables, schema, connect)
            break
        except psycopg.OperationalError as exc:
            if attempt == PUBLISH_ATTEMPTS:
                raise PublicationError(f"Publication failed after {attempt} attempts: {exc}") from exc
            time.sleep(PUBLISH_RETRY_DELAY_SECONDS * attempt)
        except psycopg.Error as exc:
            raise PublicationError(f"Publication failed; the previous publication stays: {exc}") from exc
    return PublicationResult(schema, {table.definition.name: len(table.rows) for table in tables}, published_at)
