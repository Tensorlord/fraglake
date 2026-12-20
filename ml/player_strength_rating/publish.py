from __future__ import annotations

from collections import ChainMap
from dataclasses import dataclass
import functools
import importlib.util
import os
import re
import time
from pathlib import Path
from string import Template
from typing import Any, Callable, Mapping, Protocol, Sequence, TypeVar

import pandas as pd
from cs_platform_common.platform_pg import PLATFORM_PG_VARIABLES, PlatformPgSettings
from cs_platform_common.redaction import EnvironmentView


# ---------------------------------------------------------------------------
# Bounded transient retry for publish writes (finding 7)
# ---------------------------------------------------------------------------
# The publish write/swap methods used to be single-attempt: one connection
# reset / query-queue-full / server-restart mid-publish aborted the whole run
# even though the failure was momentary.  We wrap the write/swap methods on
# BOTH publisher backends in a tiny bounded retry that re-runs the WHOLE unit
# (each such method opens its own connection and manages its own transaction,
# so a retry always starts from a clean connection + fresh transaction — never
# a half-committed step).  We deliberately do NOT add a new dependency
# (tenacity is not a declared dependency of the ml package) — this is a ~15 line
# local decorator instead.
#
# ONLY transient network / overload errors are retried.  DDL / constraint /
# programming / integrity errors are re-raised on the first attempt so a genuine
# schema or data bug fails fast instead of being retried 3x and masked.
_PUBLISH_RETRY_ATTEMPTS = 3
_PUBLISH_RETRY_BASE_DELAY_S = 0.5

# Exception class names (matched anywhere in the MRO) that denote a transient
# connectivity / availability fault.  psycopg2 raises OperationalError /
# InterfaceError for dropped/reset connections; SQLAlchemy wraps them under the
# same class names; the builtin socket errors cover the stdlib paths.
_TRANSIENT_EXC_TYPE_NAMES = frozenset(
    {
        "OperationalError",
        "InterfaceError",
        "TimeoutError",
        "ConnectionError",
        "ConnectionResetError",
        "ConnectionAbortedError",
        "BrokenPipeError",
    }
)

# Message substrings (matched case-insensitively) that denote a transient fault
# even when the exception type is generic (TOO_MANY_REQUESTS etc.).
_TRANSIENT_MESSAGE_TOKENS: tuple[str, ...] = (
    "CONNECTION RESET",
    "CONNECTION REFUSED",
    "CONNECTION TIMED OUT",
    "TIMEOUT",
    "TIMED OUT",
    "TEMPORARILY UNAVAILABLE",
    "TEMPORARY FAILURE",
    "TOO MANY REQUESTS",
    "TOO MANY CONNECTIONS",
    "QUERY_QUEUE_FULL",
    "SERVER CLOSED THE CONNECTION",
    "TERMINATING CONNECTION",
    "COULD NOT CONNECT",
    "CONNECTION UNEXPECTEDLY CLOSED",
    "BROKEN PIPE",
    "EOF DETECTED",
)

_F = TypeVar("_F", bound=Callable[..., Any])


def _is_transient_publish_error(exc: BaseException) -> bool:
    """Classify a publish-write exception as transient (retry) or not (raise).

    Transient == a momentary network / server-availability fault that a retry
    can plausibly clear.  Everything else (DDL, constraint, integrity,
    programming, type errors, ...) is treated as NON-transient and re-raised
    immediately so real bugs are not silently retried.
    """
    for cls in type(exc).__mro__:
        if cls.__name__ in _TRANSIENT_EXC_TYPE_NAMES:
            return True
    message = str(exc).upper()
    return any(token in message for token in _TRANSIENT_MESSAGE_TOKENS)


def _retry_on_transient(func: _F) -> _F:
    """Wrap a publish write/swap method with a bounded transient retry.

    The wrapped method is re-invoked in full (fresh connection + fresh
    transaction) on a transient failure, up to ``_PUBLISH_RETRY_ATTEMPTS`` total
    attempts with exponential backoff.  Non-transient failures propagate on the
    first attempt.  The module-level attempt/backoff constants are read at call
    time so tests can shrink the backoff to zero.
    """

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        attempts = max(int(_PUBLISH_RETRY_ATTEMPTS), 1)
        base_delay = float(_PUBLISH_RETRY_BASE_DELAY_S)
        for attempt in range(attempts):
            try:
                return func(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 - re-raised unless transient
                if attempt + 1 >= attempts or not _is_transient_publish_error(exc):
                    raise
                time.sleep(base_delay * (2 ** attempt))
        # Unreachable: the loop either returns or raises.
        raise AssertionError("retry loop exhausted without returning or raising")

    return wrapper  # type: ignore[return-value]


DEFAULT_PLAYER_STRENGTH_PUBLISH_CATALOG = "main"
DEFAULT_PLAYER_STRENGTH_PUBLISH_SCHEMA = "hltv_ml"
PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_TABLE = "player_strength_rating_history__publish_input"
PLAYER_STRENGTH_HISTORY_REFRESH_TABLE = "player_strength_rating_history__refresh"
PLAYER_STRENGTH_HISTORY_TABLE = "player_strength_rating_history"
PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_RELATION = (
    f"{DEFAULT_PLAYER_STRENGTH_PUBLISH_CATALOG}.{DEFAULT_PLAYER_STRENGTH_PUBLISH_SCHEMA}.{PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_TABLE}"
)
PLAYER_STRENGTH_HISTORY_RELATION = (
    f"{DEFAULT_PLAYER_STRENGTH_PUBLISH_CATALOG}.{DEFAULT_PLAYER_STRENGTH_PUBLISH_SCHEMA}.{PLAYER_STRENGTH_HISTORY_TABLE}"
)
DEFAULT_PLAYER_STRENGTH_HISTORY_MATERIALIZED_SQL_PATH = (
    Path(__file__).resolve().with_name("player_strength_rating_history_materialized.sql")
)
PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS: tuple[str, ...] = (
    "rating_version",
    "config_hash",
    "match_id",
    "match_key",
    "match_date",
    "match_datetime",
    "event_key",
    "event_name",
    "player_steam_id",
    "player_hltv_id",
    "player_canonical_name",
    "player_identity_status",
    "player_name",
    "component",
    "mu",
    "sigma",
    "dashboard_rating",
    "dashboard_uncertainty",
    "conservative_rating",
    "history_depth",
    "observation_count",
    "days_since_update",
    "is_provisional",
    "last_update_match_datetime",
    "source_map_count",
    "source_snapshot_row_count",
)
PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES: Mapping[str, str] = {
    "rating_version": "VARCHAR",
    "config_hash": "VARCHAR",
    "match_id": "VARCHAR",
    "match_key": "VARCHAR",
    "match_date": "DATE",
    "match_datetime": "TIMESTAMP WITH TIME ZONE",
    "event_key": "VARCHAR",
    "event_name": "VARCHAR",
    "player_steam_id": "VARCHAR",
    "player_hltv_id": "BIGINT",
    "player_canonical_name": "VARCHAR",
    "player_identity_status": "VARCHAR",
    "player_name": "VARCHAR",
    "component": "VARCHAR",
    "mu": "DOUBLE",
    "sigma": "DOUBLE",
    "dashboard_rating": "DOUBLE",
    "dashboard_uncertainty": "DOUBLE",
    "conservative_rating": "DOUBLE",
    "history_depth": "BIGINT",
    "observation_count": "DOUBLE",
    "days_since_update": "DOUBLE",
    "is_provisional": "BOOLEAN",
    "last_update_match_datetime": "TIMESTAMP WITH TIME ZONE",
    "source_map_count": "BIGINT",
    "source_snapshot_row_count": "BIGINT",
}


def _default_trino_user() -> str:
    return str(os.getenv("USER") or os.getenv("USERNAME") or "trino").strip() or "trino"


@dataclass(frozen=True)
class PublishedPlayerStrengthHistory:
    rows: pd.DataFrame
    input_relation_name: str
    refresh_relation_name: str
    relation_name: str
    materialization_sql_path: Path


@dataclass(frozen=True)
class PlayerStrengthPublishConfig:
    # NOTE: host/port/user are ONLY consumed by
    # TrinoSqlAlchemyPublisherBackend, which is now an explicit rollback path,
    # not the default (see resolve_default_player_strength_publisher_backend
    # below). They are inert on the default publish path: the config-resolved
    # default backend, DuckDBPostgresPublisherBackend, ignores these fields
    # entirely and resolves its own Postgres connection from PLATFORM_PG_* env vars
    # (see its __init__). catalog/schema remain live on BOTH backends — they
    # feed relation-name resolution (resolve_player_strength_publish_schema_name
    # etc.); DuckDBPostgresPublisherBackend strips the leading catalog segment
    # back off (see _short_schema_name/_short_table_name) when it maps a
    # relation name onto a bare Postgres schema.table.
    host: str = "localhost"
    port: int = 8088
    catalog: str = DEFAULT_PLAYER_STRENGTH_PUBLISH_CATALOG
    schema: str = DEFAULT_PLAYER_STRENGTH_PUBLISH_SCHEMA
    user: str = _default_trino_user()


@dataclass(frozen=True)
class PlayerStrengthHistoryPublishResult:
    input_relation_name: str
    refresh_relation_name: str
    relation_name: str
    row_count: int
    materialization_sql_path: Path


class PlayerStrengthHistoryPublisherBackend(Protocol):
    def replace_rows(
        self,
        relation_name: str,
        rows: pd.DataFrame,
        *,
        schema_name: str,
        column_types: Mapping[str, str],
        chunk_size: int,
    ) -> None:
        ...

    def execute_sql(self, sql_text: str) -> None:
        ...

    def describe_published_relation(self, relation_name: str) -> str:
        """Return `relation_name` shaped the way THIS backend's own clients
        must address it (e.g. Trino keeps the 3-part `catalog.schema.table`
        shape; Postgres has no catalog level and must drop it).

        Required on the Protocol, not an optional duck-typed hook: a backend
        that can't answer this correctly must fail loudly (AttributeError
        from a missing implementation) rather than silently returning a
        relation string its own clients can't actually query.
        """
        ...


class TrinoSqlAlchemyPublisherBackend:
    def __init__(self, config: PlayerStrengthPublishConfig) -> None:
        self._config = config

    @_retry_on_transient
    def replace_rows(
        self,
        relation_name: str,
        rows: pd.DataFrame,
        *,
        schema_name: str,
        column_types: Mapping[str, str],
        chunk_size: int,
    ) -> None:
        # Bounded transient retry: the entire create+insert unit runs
        # against a fresh connection on each attempt.  CREATE SCHEMA IF NOT
        # EXISTS / DROP TABLE IF EXISTS / CREATE TABLE make a re-run idempotent,
        # so a retry never double-writes.
        with self._connect() as conn:
            conn.execute(self._sql_text(f"CREATE SCHEMA IF NOT EXISTS {schema_name}"))
            conn.execute(self._sql_text(f"DROP TABLE IF EXISTS {relation_name}"))
            conn.execute(self._sql_text(_create_table_sql(relation_name, column_types)))
            if rows.empty:
                return
            columns = list(rows.columns)
            for start in range(0, len(rows), max(int(chunk_size), 1)):
                chunk = rows.iloc[start : start + max(int(chunk_size), 1)].reset_index(drop=True)
                statement, params = _insert_rows_sql(relation_name, chunk, columns)
                conn.execute(self._sql_text(statement), params)

    @_retry_on_transient
    def execute_sql(self, sql_text: str) -> None:
        with self._connect() as conn:
            for statement in _split_sql_statements(sql_text):
                conn.execute(self._sql_text(statement))

    def describe_published_relation(self, relation_name: str) -> str:
        """Return `relation_name` as-is: Trino's own `catalog.schema.table`
        shape is exactly how a Trino client addresses it."""
        return relation_name

    def _connect(self) -> Any:
        self._ensure_dependencies()
        from sqlalchemy import create_engine

        engine = create_engine(self._sqlalchemy_url())
        return engine.connect()

    def _sqlalchemy_url(self) -> Any:
        from sqlalchemy.engine import URL

        return URL.create(
            "trino",
            username=self._config.user,
            host=self._config.host,
            port=int(self._config.port),
            database=f"{self._config.catalog}/{self._config.schema}",
        )

    @staticmethod
    def _sql_text(sql_text: str) -> Any:
        from sqlalchemy import text

        return text(sql_text)

    @staticmethod
    def _ensure_dependencies() -> None:
        missing = [
            dependency
            for dependency in ("sqlalchemy", "trino")
            if importlib.util.find_spec(dependency) is None
        ]
        if missing:
            raise RuntimeError(
                "Player strength history publishing requires runtime dependencies: "
                f"{missing}. Install map_prediction_model/requirements.txt first."
            )


class DuckDBPostgresPublisherBackend:
    """Publisher backend that writes via DuckDB ATTACH to the platform database (PostgreSQL).

    Mirrors the TrinoSqlAlchemyPublisherBackend interface but targets the platform database
    directly through DuckDB's postgres extension, which allows
    INSERT/CREATE TABLE AS SELECT without a SQLAlchemy dependency.

    Scope restriction: this backend only creates/replaces player_strength_*
    relations in hltv_ml.  It never drops the schema, never touches
    map_prediction_model objects.

    Replace semantics:
      1. DROP TABLE IF EXISTS <relation> (on the postgres side via psycopg2)
      2. CREATE TABLE <relation> AS SELECT ...  (via DuckDB ATTACH copy)
    """

    def __init__(
        self,
        platform_pg_host: str | None = None,
        platform_pg_port: int | None = None,
        platform_pg_db: str | None = None,
        platform_pg_user: str | None = None,
        platform_pg_password: str | None = None,
        *,
        schema_name: str = "hltv_ml",
        platform_pg: PlatformPgSettings | None = None,
    ) -> None:
        # Precedence: ``platform_pg`` settings > explicit ctor args > PLATFORM_PG_* env.  Resolved on first
        # use (not at construction, and never via os.getenv in a default-arg expression, which
        # would freeze env at import time).  There is no default: a variable that is neither
        # passed nor set fails closed naming it (PlatformPgSettingsError).
        self._platform_pg_settings: PlatformPgSettings | None = platform_pg
        self._explicit_platform_pg = {
            PLATFORM_PG_VARIABLES.host: platform_pg_host,
            PLATFORM_PG_VARIABLES.port: platform_pg_port,
            PLATFORM_PG_VARIABLES.database: platform_pg_db,
            PLATFORM_PG_VARIABLES.user: platform_pg_user,
            PLATFORM_PG_VARIABLES.password: platform_pg_password,
        }
        self._schema_name = schema_name

    @property
    def _platform_pg(self) -> PlatformPgSettings:
        if self._platform_pg_settings is None:
            environ = EnvironmentView(
                ChainMap(
                    {
                        name: str(value)
                        for name, value in self._explicit_platform_pg.items()
                        if value is not None
                    },
                    os.environ,
                )
            )
            self._platform_pg_settings = PlatformPgSettings.from_environment(environ)
        return self._platform_pg_settings

    # ------------------------------------------------------------------
    # Public interface (matches PlayerStrengthHistoryPublisherBackend)
    # ------------------------------------------------------------------

    def replace_rows(
        self,
        relation_name: str,
        rows: pd.DataFrame,
        *,
        schema_name: str,
        column_types: Mapping[str, str],
        chunk_size: int,
        views_sql: str | None = None,
    ) -> None:
        """Atomically replace the target table via a staging-table rename swap.

        The previous implementation committed a DROP+CREATE of the live target
        and then bulk-inserted with a SEPARATE engine — a mid-insert failure
        left the live table empty/partial while dashboards/ML as-of views read
        it.  Instead we:

          1. CREATE the rows in a fresh ``<table>__staging`` table (dropping any
             stale staging table first).  The live target is untouched.
          2. Bulk-insert all rows into staging (still untouched live target).
          3. In ONE transaction: DROP the dependent views (CASCADE), DROP the
             live target, RENAME staging -> target, then RECREATE the dependent
             views, and COMMIT.

        A failure in steps 1-2 raises before the live target is ever altered, so
        the prior good table survives.  Step 3 is a single atomic transaction:
        either the swap (including view recreation) lands fully or it rolls back,
        leaving the old target AND its old views intact.  Recreating the views
        INSIDE the swap txn closes the no-view window that existed when the views
        were dropped here but recreated by a separate post-swap commit: readers
        querying ``v_player_strength_ratings_*`` always see either the old views
        (old data) or the new views (new data), never a missing relation.

        ``views_sql`` (optional): the CREATE OR REPLACE VIEW DDL block for the
        three dependent views.  When provided AND the target is the history base
        table the views depend on, the views are dropped+recreated inside the
        swap txn.  The caller is responsible for any schema substitution (the
        production caller passes the raw ``hltv_ml.`` SQL; the test harness
        rewrites it to a disposable schema) — the SAME ``_split_sql_statements``
        + ``_trino_to_pg_ddl`` transform that ``execute_sql`` applies is applied
        here, so the SQL run is identical.

        Uses psycopg2 for DDL and pandas ``to_sql`` (psycopg2 engine) for the
        bulk insert so DuckDB ATTACH CTAS limitations (no TIMESTAMP WITH TIME
        ZONE column push-down) are avoided.
        """
        self._ensure_schema(schema_name)
        table_short = self._short_table_name(relation_name)
        staging_short = f"{table_short}__staging"
        pg_schema = self._short_schema_name(schema_name)

        # Only the history base table owns the 3 dependent views.  Guard so a
        # generic replace_rows of some OTHER player_strength_* table never drops
        # or recreates the history views.
        publishes_history = table_short == PLAYER_STRENGTH_HISTORY_TABLE
        swap_views_sql = views_sql if publishes_history else None

        # 1. Build the staging table (live target untouched).
        self._create_table(pg_schema, staging_short, column_types, drop_first=True)
        try:
            # 2. Populate staging (still untouched live target).
            if not rows.empty:
                self._bulk_insert(pg_schema, staging_short, rows, column_types)
            # 3. Atomic swap: drop views + drop live target + rename staging ->
            #    target + recreate views, all in ONE transaction.
            self._swap_staging_into_target(
                pg_schema,
                staging_short,
                table_short,
                views_sql=swap_views_sql,
            )
        except Exception:
            # Best-effort cleanup of the orphaned staging table; never mask the
            # original error and never touch the live target on failure.
            self._safe_drop_table(pg_schema, staging_short)
            raise

    @_retry_on_transient
    def execute_sql(self, sql_text: str) -> None:
        """Execute a multi-statement SQL block against the platform database via psycopg2.

        Trino-dialect CREATE SCHEMA IF NOT EXISTS / CREATE OR REPLACE TABLE /
        DROP TABLE IF EXISTS statements are translated to Postgres equivalents
        before execution.

        Bounded transient retry: the whole block runs inside ONE
        psycopg2 transaction (autocommit=False, commit at the end, rollback on
        error).  A transient failure rolls the transaction back before the retry
        re-runs the full block, so a retry never sees a half-committed step.
        """
        conn = self._pg_connect()
        try:
            conn.autocommit = False
            cur = conn.cursor()
            for stmt in _split_sql_statements(sql_text):
                pg_stmt = _trino_to_pg_ddl(stmt)
                if pg_stmt.strip():
                    cur.execute(pg_stmt)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def describe_published_relation(self, relation_name: str) -> str:
        """Return the schema-qualified identifier a Postgres client must use.

        `relation_name` arrives in Trino's `catalog.schema.table` shape (see
        resolve_player_strength_history_relation) regardless of which backend
        is active -- Postgres has no catalog level and rejects a 3-part name
        ("cross-database references are not implemented"), so this strips the
        catalog segment and quotes the remaining schema/table, mirroring how
        replace_rows/execute_sql already address the live table.
        """
        parts = relation_name.split(".")
        table = parts[-1]
        schema = parts[-2] if len(parts) >= 2 else self._schema_name
        return f'"{schema}"."{table}"'

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _pg_options(self) -> Any:
        # Keyword arguments, not a hand-built DSN string: psycopg2 quotes each value itself, so a
        # password with whitespace or a quote neither breaks the connect nor appears (in part)
        # in the error message. sslmode comes from the shared rule: disable for a loopback host
        # (the local listener does not speak TLS; psycopg2's default sslmode=prefer renegotiates
        # and drops the conn), require for any other host.
        return self._platform_pg.libpq_options()

    def _pg_connect(self) -> Any:
        try:
            import psycopg2  # type: ignore
        except ImportError as exc:
            raise RuntimeError(
                "DuckDBPostgresPublisherBackend requires psycopg2. "
                "Install it with: pip install psycopg2-binary"
            ) from exc
        import psycopg2
        return psycopg2.connect(**self._pg_options())

    def _sqlalchemy_url(self) -> Any:
        # URL.create percent-encodes credentials, so special chars (@ : / ?) in
        # PLATFORM_PG_USER/PLATFORM_PG_PASSWORD can't corrupt the URL (mirrors the Trino backend).
        # sslmode: same shared rule as the psycopg2 DSN.
        from sqlalchemy.engine import URL

        settings = self._platform_pg
        return URL.create(
            "postgresql+psycopg2",
            username=settings.user,
            password=settings.password.reveal(),
            host=settings.host,
            port=settings.port,
            database=settings.database,
            query={"sslmode": settings.sslmode},
        )

    def _ensure_schema(self, schema_name: str) -> None:
        pg_schema = self._short_schema_name(schema_name)
        conn = self._pg_connect()
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{pg_schema}"')
        finally:
            conn.close()

    def _create_table(
        self,
        pg_schema: str,
        table_short: str,
        column_types: Mapping[str, str],
        *,
        drop_first: bool,
    ) -> None:
        conn = self._pg_connect()
        try:
            conn.autocommit = False
            cur = conn.cursor()
            if drop_first:
                cur.execute(f'DROP TABLE IF EXISTS "{pg_schema}"."{table_short}"')
            col_defs = ", ".join(
                f'"{col}" {_duck_type_to_pg(column_types[col])}'
                for col in PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS
                if col in column_types
            )
            cur.execute(f'CREATE TABLE "{pg_schema}"."{table_short}" ({col_defs})')
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @_retry_on_transient
    def _swap_staging_into_target(
        self,
        pg_schema: str,
        staging_short: str,
        table_short: str,
        *,
        views_sql: str | None = None,
    ) -> None:
        """Atomically replace the live target with the staging table.

        DROP dependent views (CASCADE); DROP TABLE IF EXISTS <target>;
        ALTER TABLE <staging> RENAME TO <target>; and (when ``views_sql`` is
        provided) CREATE OR REPLACE VIEW <each dependent view> all run inside
        ONE transaction.  Either the swap commits fully or it rolls back,
        leaving the prior good target (and its views) untouched.

        The dependent views (defined FROM this base table in
        player_strength_views_platform_pg.sql) must be dropped first: Postgres
        refuses a plain DROP TABLE on a base table that has dependent views
        (DependentObjectsStillExist) — without this, the SECOND publish of an
        already-populated schema would hard-fail at the swap.

        View recreation happens INSIDE this transaction (when ``views_sql`` is
        given) so there is NO window where the views are missing: a reader sees
        either the old views (old data) or the new views (new data).
        ``CREATE OR REPLACE VIEW`` is transactional in Postgres, so this is safe
        and rolls back cleanly with the rest of the swap on any failure.  If
        ``views_sql`` is None (e.g. the first publish before views exist, or a
        non-history table), only the drop+rename happens and the caller may
        create the views separately.

        The ``views_sql`` statements are split + Trino->PG-translated with the
        SAME helpers ``execute_sql`` uses, so the SQL executed is identical to
        the legacy post-swap path; only the transaction boundary moved.

        Bounded transient retry: this whole swap is ONE transaction,
        so the retry decorator re-runs the ENTIRE swap unit (rollback then fresh
        transaction) on a transient failure — never a half-committed step.  A
        DDL/constraint failure (e.g. the base view drop/recreate) is NOT
        transient and propagates on the first attempt.
        """
        view_stmts: list[str] = []
        if views_sql is not None:
            for stmt in _split_sql_statements(views_sql):
                pg_stmt = _trino_to_pg_ddl(stmt)
                if pg_stmt.strip():
                    view_stmts.append(pg_stmt)
            # Guard the implicit create-order contract: v_player_strength_ratings_current
            # and v_player_strength_ratings_ml_asof both SELECT FROM
            # v_player_strength_ratings_history, so the history base view MUST be
            # (re)created first.  It happens to be first in the .sql file today,
            # but a future reorder would make a dependent view precede it and
            # break the recreate (rolling back the whole swap and silently
            # blocking ALL future publishes).  Stable-sort so the base-view
            # statement runs first while every other statement keeps its relative
            # order; this only reorders execution and never mutates statement text
            # (so the _split / _trino_to_pg_ddl contract is unchanged).
            view_stmts = _order_views_base_first(view_stmts)

        conn = self._pg_connect()
        try:
            conn.autocommit = False
            cur = conn.cursor()
            cur.execute(self._drop_dependent_views_sql(pg_schema))
            cur.execute(f'DROP TABLE IF EXISTS "{pg_schema}"."{table_short}"')
            cur.execute(
                f'ALTER TABLE "{pg_schema}"."{staging_short}" '
                f'RENAME TO "{table_short}"'
            )
            # Recreate the dependent views in the SAME transaction so there is
            # no no-view window between the swap commit and a separate recreate.
            for pg_stmt in view_stmts:
                cur.execute(pg_stmt)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _drop_dependent_views_sql(pg_schema: str) -> str:
        """DROP the views defined FROM player_strength_rating_history.

        player_strength_views_platform_pg.sql now declares FOUR views:
        v_player_strength_ratings_history, _current, _current_ranked, and
        _ml_asof.  This drop list hardcodes only the THREE that read (directly or
        transitively) from the base table and are NOT covered by another view's
        CASCADE.  The fourth view, v_player_strength_ratings_current_ranked,
        SELECTs FROM v_player_strength_ratings_current, so the CASCADE on
        _current drops it automatically — it does NOT need its own entry here.
        Keep the three listed names in sync with that file (a typo'd name would
        leave a stale view shadowing the new table or break the recreate step).

        Recreate side: the view-execution step recreates ALL FOUR views from the
        .sql in file order.  _current_ranked appears AFTER _current in the file
        (and _order_views_base_first only hoists the history base view to front
        while preserving every other statement's relative order), so _current is
        recreated before its _current_ranked dependent.  Net: 3 explicit drops +
        1 CASCADE-implied drop, 4 recreates, no stale-view or ordering hazard.
        """
        view_names = (
            "v_player_strength_ratings_ml_asof",
            "v_player_strength_ratings_current",
            "v_player_strength_ratings_history",
        )
        quoted = ", ".join(f'"{pg_schema}"."{name}"' for name in view_names)
        return f"DROP VIEW IF EXISTS {quoted} CASCADE"

    def _safe_drop_table(self, pg_schema: str, table_short: str) -> None:
        """Best-effort drop of an orphaned table; swallow errors."""
        try:
            conn = self._pg_connect()
        except Exception:
            return
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(f'DROP TABLE IF EXISTS "{pg_schema}"."{table_short}"')
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except Exception:
                pass

    @_retry_on_transient
    def _bulk_insert(
        self,
        pg_schema: str,
        table_short: str,
        rows: pd.DataFrame,
        column_types: Mapping[str, str],
    ) -> None:
        """Insert all rows using pandas to_sql with psycopg2 engine.

        Bounded transient retry: this staged insert is safe to retry
        due to Postgres's abort-on-error semantics. On any statement error or
        connection loss, Postgres aborts the whole transaction and rolls back,
        leaving the ``__staging`` table empty; the retry then re-inserts cleanly
        without double-apply. The insert targets only the non-live ``__staging``
        table, so even a partial insert is invisible to readers of the live
        relation.

        CAVEAT: this retry-safety depends on an abort-on-error backend. Other
        engines (SQLite, MySQL-MyISAM, or autocommit mode) do not abort on error
        and could double-insert into staging on a transient mid-insert failure.
        """
        try:
            from sqlalchemy import create_engine
        except ImportError as exc:
            raise RuntimeError(
                "DuckDBPostgresPublisherBackend bulk insert requires sqlalchemy. "
                "Install it with: pip install sqlalchemy psycopg2-binary"
            ) from exc

        engine = create_engine(self._sqlalchemy_url())
        # Normalise each column to the correct Python type before pandas push
        normalized = rows.copy()
        for col in normalized.columns:
            if col not in column_types:
                continue
            col_type = column_types[col]
            if col_type == "DATE":
                normalized[col] = pd.to_datetime(normalized[col]).dt.date
            elif col_type == "TIMESTAMP WITH TIME ZONE":
                normalized[col] = pd.to_datetime(normalized[col], utc=True)
            elif col_type == "BIGINT":
                normalized[col] = pd.to_numeric(normalized[col], errors="coerce").astype("Int64")
            elif col_type == "DOUBLE":
                normalized[col] = pd.to_numeric(normalized[col], errors="coerce").astype("float64")
            elif col_type == "BOOLEAN":
                normalized[col] = normalized[col].astype(bool)

        normalized.to_sql(
            table_short,
            engine,
            schema=pg_schema,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=500,
        )

    @staticmethod
    def _short_table_name(relation_name: str) -> str:
        """Extract bare table name from catalog.schema.table or schema.table."""
        parts = relation_name.split(".")
        return parts[-1]

    @staticmethod
    def _short_schema_name(schema_name: str) -> str:
        """Extract bare schema name from catalog.schema or schema."""
        parts = schema_name.split(".")
        return parts[-1]


# ---------------------------------------------------------------------------
# Default publisher-backend resolution (Trino decommission)
# ---------------------------------------------------------------------------
# Historically `publish_player_strength_history` fell back to
# TrinoSqlAlchemyPublisherBackend whenever no `backend` argument was supplied,
# so every default-path caller silently required a reachable Trino coordinator.
# Trino is being decommissioned; the local Docker Postgres
# (127.0.0.1:5433, db cs_platform) is now the authoritative target for this
# pipeline, and Trino is preserved ONLY as an explicit rollback path.
#
# The default is resolved from config/env via a small name -> factory
# registry (not a growing if/elif) so selecting a backend is a config change,
# not a code edit; the registry format also gives an explicit rollback dial
# (PLAYER_STRENGTH_PUBLISH_BACKEND=trino) in addition to passing
# `backend=TrinoSqlAlchemyPublisherBackend(config)` directly.
DEFAULT_PLAYER_STRENGTH_PUBLISH_BACKEND = "postgres"


def _build_postgres_publisher_backend(
    config: PlayerStrengthPublishConfig,
) -> "DuckDBPostgresPublisherBackend":
    # DuckDBPostgresPublisherBackend resolves its OWN Postgres connection from
    # PLATFORM_PG_* env vars (all five required; there is no default and a missing one
    # fails closed, see cs_platform_common.platform_pg). `config` is accepted because
    # _PUBLISHER_BACKEND_FACTORIES requires both factories to share one
    # Callable[[PlayerStrengthPublishConfig], ...] shape; relation NAMES
    # (catalog.schema.table strings passed to replace_rows) are already
    # resolved from `config` elsewhere in the caller and never re-read here.
    #
    # `config.schema` is threaded through as `schema_name` so
    # DuckDBPostgresPublisherBackend._schema_name matches the configured
    # schema instead of silently defaulting to the "hltv_ml" literal
    # regardless of config -- that default is only ever consulted as a
    # fallback for a 1-part relation_name in describe_published_relation
    # (which never occurs today: every relation name this module resolves is
    # at least schema.table), but a caller that changes config.schema must
    # still see it honoured here.
    return DuckDBPostgresPublisherBackend(schema_name=config.schema)


def _build_trino_publisher_backend(
    config: PlayerStrengthPublishConfig,
) -> TrinoSqlAlchemyPublisherBackend:
    return TrinoSqlAlchemyPublisherBackend(config)


_PUBLISHER_BACKEND_FACTORIES: Mapping[
    str, Callable[[PlayerStrengthPublishConfig], PlayerStrengthHistoryPublisherBackend]
] = {
    "postgres": _build_postgres_publisher_backend,
    "trino": _build_trino_publisher_backend,
}


def resolve_default_player_strength_publisher_backend(
    config: PlayerStrengthPublishConfig,
    *,
    env: Mapping[str, str] | None = None,
) -> PlayerStrengthHistoryPublisherBackend:
    """Resolve the DEFAULT publisher backend when no explicit one is passed.

    Reads ``PLAYER_STRENGTH_PUBLISH_BACKEND`` (default: ``"postgres"``) and
    looks it up in ``_PUBLISHER_BACKEND_FACTORIES``. An explicit
    ``backend=...`` argument to ``publish_player_strength_history`` always
    bypasses this resolution entirely — this function only governs what
    happens when the caller passes nothing.
    """
    source = os.environ if env is None else env
    backend_name = str(
        source.get("PLAYER_STRENGTH_PUBLISH_BACKEND") or DEFAULT_PLAYER_STRENGTH_PUBLISH_BACKEND
    ).strip().lower()
    try:
        factory = _PUBLISHER_BACKEND_FACTORIES[backend_name]
    except KeyError:
        # `from None`: the registry KeyError is an implementation detail (a
        # dict lookup miss), not information the caller needs -- the ValueError
        # message already states what was looked up and what's valid.
        raise ValueError(
            f"Unknown PLAYER_STRENGTH_PUBLISH_BACKEND={backend_name!r}; "
            f"expected one of {sorted(_PUBLISHER_BACKEND_FACTORIES)}"
        ) from None
    return factory(config)


# The base view that the other two dependent views SELECT FROM; it must be
# created before them.  Kept here (not just in the .sql) so the runtime swap can
# enforce the order regardless of how the .sql file is ordered.
PLAYER_STRENGTH_HISTORY_BASE_VIEW = "v_player_strength_ratings_history"

# Matches the CREATE OR REPLACE VIEW *head* that creates the base history view,
# i.e. the base view name appears as the view being CREATED — NOT merely
# referenced in a dependent view's body.  Anchored on the
# ``CREATE OR REPLACE VIEW <name>`` head: ``[^(]*?`` lets the name be
# schema-qualified and/or quoted (e.g. ``hltv_ml.v_..._history``,
# ``"hltv_ml"."v_..._history"``, or a disposable-schema rewrite like
# ``_pubtest_x.v_..._history``) but stops before the first ``(`` so it cannot run
# into a SELECT body.  A dependent view's ``... AS SELECT ... FROM
# ...v_player_strength_ratings_history`` does NOT match because its own (current/
# ml_asof) name sits between ``VIEW`` and the history reference, and the history
# token only appears after the ``AS``/``SELECT`` in its body.
_BASE_VIEW_CREATE_RE = re.compile(
    r"CREATE\s+OR\s+REPLACE\s+VIEW\s+[^(]*?\bv_player_strength_ratings_history\b",
    re.IGNORECASE | re.DOTALL,
)


def _is_base_view(stmt: str) -> bool:
    """True only for the statement that CREATES the base history view.

    Detects the ``CREATE OR REPLACE VIEW ... v_player_strength_ratings_history``
    head (tolerant of schema-qualification and quoting).  Returns False for the
    dependent views even though their SELECT bodies reference the base view name
    via ``FROM`` — the regex anchors on the CREATE...VIEW head before the view
    name, so a body reference cannot match.
    """
    match = _BASE_VIEW_CREATE_RE.search(stmt)
    if match is None:
        return False
    # Guard against a dependent view whose head somehow contains the substring
    # before its real name: the matched head must end at the first occurrence of
    # the base-view name, and nothing resembling an `AS`/`SELECT` (i.e. the start
    # of a body) may precede it.
    head = stmt[: match.end()]
    return not re.search(r"\b(AS|SELECT)\b", head[: -len(PLAYER_STRENGTH_HISTORY_BASE_VIEW)], re.IGNORECASE)


def _order_views_base_first(view_stmts: Sequence[str]) -> list[str]:
    """Stable-sort CREATE OR REPLACE VIEW statements so the base view is first.

    ``v_player_strength_ratings_current`` and ``v_player_strength_ratings_ml_asof``
    both SELECT FROM ``v_player_strength_ratings_history``, so the history base
    view must be recreated before its dependents.  This sorts ONLY by whether a
    statement creates the base view (base view -> sort key 0, everything else ->
    1); Python's sort is stable, so non-base statements keep their relative
    order.  Statement TEXT is never modified — only execution order — so the
    split/translate contract and the 3-statement count are preserved.
    """
    return sorted(view_stmts, key=lambda stmt: 0 if _is_base_view(stmt) else 1)


def _duck_type_to_pg(duck_type: str) -> str:
    """Map DuckDB column type strings to PostgreSQL equivalents."""
    mapping = {
        "VARCHAR": "TEXT",
        "DOUBLE": "DOUBLE PRECISION",
        "BIGINT": "BIGINT",
        "BOOLEAN": "BOOLEAN",
        "DATE": "DATE",
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
    }
    return mapping.get(duck_type.upper(), duck_type)


# Matches a catalog.schema.table (Trino 3-part) relation reference anywhere in
# a SQL fragment -- e.g. inside a CREATE ... AS SELECT body's FROM clause, not
# just the CREATE target itself. Needed because Postgres has no catalog level
# and rejects a 3-part name with "cross-database references are not
# implemented", so any 3-part reference reaching Postgres must first be
# reduced to schema.table.
#
# The invariant: within one
# `CREATE OR REPLACE TABLE <catalog>.<schema>.<table> AS SELECT ...`
# statement, the body may legitimately reference OTHER relations in that SAME
# <catalog>.<schema> (self-referential refresh -> target chains -- see
# player_strength_rating_history_materialized.sql), and ONLY those. A
# reference to a DIFFERENT schema (or catalog) is a relation the statement
# does not own and must be left untouched rather than silently rewritten --
# player_strength_views.sql (the Trino-dialect views file; NOT
# player_strength_views_platform_pg.sql, the one this backend actually executes
# against Postgres) is a concrete example: it references
# main.logs.gold_rejected_maps and main.gold.gold_match_player_summary, which
# this module does not own. That reference is unreachable TODAY only because
# the VIEW branch of _trino_to_pg_ddl below is a no-op passthrough -- a
# future `CREATE OR REPLACE TABLE ... AS SELECT ... FROM main.gold.x` would
# otherwise be silently retargeted onto this module's own schema. So
# `_strip_catalog_qualified_refs` is scoped to the exact (catalog, schema)
# pair parsed off the statement's own CREATE target -- never a blanket
# "any dotted identifier" rewrite.
#
# It also must never rewrite text that only *looks* like a qualified
# reference: inside a single-quoted string literal (SQL escapes an embedded
# quote by doubling it: ''), a dollar-quoted string (`$$...$$` / `$tag$...$tag$`),
# a backslash-escaped `E'...'` string (Postgres escapes an embedded quote with
# a backslash there, not by doubling it), a `/* ... */` block comment, or a
# `--` line comment; and never when the "catalog" match is actually a suffix
# of a longer hyphenated identifier (e.g. `iceberg-main.hltv_ml.t` must NOT be
# read as catalog `main`). Each alternative below recognises its own opening
# delimiter and consumes to its own matching close, so precedence between
# alternatives only matters where two could start on the same character --
# which none of them do here (`'`, `E'`/`e'`, `$$`/`$tag$`, `/*`, `--` all
# start on a distinct character except `E'` vs `'`, and `E'` only matches
# when the preceding `E`/`e` is present, so it never competes with the
# plain-quote alternative for the same starting position). Known, accepted
# limitation: nested `/* /* */ */` block comments (which Postgres allows) are
# NOT supported -- a regex scanner can't count nesting depth, and matching
# non-greedily to the FIRST `*/` is still strictly safer than no
# comment-support at all. Also unsupported: unterminated string literals (e.g.
# `SELECT 'oops FROM ...`) and unterminated block comments (e.g. `/* oops`)
# will fail to match, allowing catalog-qualified refs inside them to be
# rewritten incorrectly. These cases are unreachable today (the materialized
# SQL contains no unterminated literals or comments). Nested and unterminated
# comments have never appeared in any SQL this module renders.
_SQL_STRING_OR_COMMENT_RE = re.compile(
    r"E'(?:[^'\\]|\\.|'')*'"
    r"|\$\$.*?\$\$"
    r"|\$([A-Za-z_][A-Za-z0-9_]*)\$.*?\$\1\$"
    r"|'(?:[^']|'')*'"
    r"|/\*.*?\*/"
    r"|--[^\n]*",
    re.IGNORECASE | re.DOTALL,
)


def _strip_catalog_qualified_refs(text: str, *, catalog: str, schema: str) -> str:
    """Reduce `catalog.schema.table` refs owned by (catalog, schema) to `"schema"."table"`.

    Only a reference matching the EXACT (catalog, schema) pair is rewritten;
    anything else (a different schema, a hyphenated identifier merely ending
    in `.catalog.schema.`, or text inside a string literal / `--` comment) is
    left byte-for-byte untouched.
    """
    owned_ref_re = re.compile(
        rf"(?<![\w-]){re.escape(catalog)}\.{re.escape(schema)}\.([A-Za-z_][A-Za-z0-9_]*)\b"
    )

    def _rewrite_code_segment(segment: str) -> str:
        return owned_ref_re.sub(lambda m: f'"{schema}"."{m.group(1)}"', segment)

    rewritten: list[str] = []
    cursor = 0
    for literal_or_comment in _SQL_STRING_OR_COMMENT_RE.finditer(text):
        rewritten.append(_rewrite_code_segment(text[cursor : literal_or_comment.start()]))
        rewritten.append(literal_or_comment.group(0))  # left untouched verbatim
        cursor = literal_or_comment.end()
    rewritten.append(_rewrite_code_segment(text[cursor:]))
    return "".join(rewritten)


def _trino_to_pg_ddl(stmt: str) -> str:
    """Translate Trino DDL idioms to PostgreSQL equivalents.

    Handles:
    - CREATE SCHEMA IF NOT EXISTS (identical in PG)
    - CREATE OR REPLACE TABLE -> DROP TABLE IF EXISTS + CREATE TABLE AS
    - DROP TABLE IF EXISTS (identical in PG)
    - TIMESTAMP WITH TIME ZONE -> TIMESTAMPTZ
    - CAST(... AS DOUBLE) -> CAST(... AS DOUBLE PRECISION)
    """
    import re
    s = stmt.strip()

    # CREATE OR REPLACE TABLE <name> AS SELECT ...
    # -> we can't do CREATE OR REPLACE TABLE in PG; instead we drop+create
    m = re.match(
        r"CREATE\s+OR\s+REPLACE\s+TABLE\s+(\S+)\s+AS\s+",
        s,
        re.IGNORECASE,
    )
    if m:
        table_ref = m.group(1)
        # Strip catalog prefix: catalog.schema.table -> schema.table
        parts = table_ref.strip('"').split(".")
        # Strip catalog-qualified refs from the SELECT body too (e.g. its FROM
        # clause) -- not just the CREATE target below -- see
        # _strip_catalog_qualified_refs docstring. Only rewrite references
        # scoped to the SAME (catalog, schema) this statement's own CREATE
        # target uses; when the target isn't 3-part we don't know an owned
        # catalog/schema pair, so leave the body's dotted references alone.
        if len(parts) == 3:
            # catalog (Trino) prefix — drop it for PG
            pg_ref = f'"{parts[1]}"."{parts[2]}"'
            rest = _strip_catalog_qualified_refs(
                s[m.end():], catalog=parts[0], schema=parts[1]
            )
        elif len(parts) == 2:
            pg_ref = f'"{parts[0]}"."{parts[1]}"'
            rest = s[m.end():]
        else:
            pg_ref = f'"{parts[0]}"'
            rest = s[m.end():]
        drop_stmt = f"DROP TABLE IF EXISTS {pg_ref}"
        create_stmt = f"CREATE TABLE {pg_ref} AS {rest}"
        # normalise types
        create_stmt = re.sub(r"\bTIMESTAMP\s+WITH\s+TIME\s+ZONE\b", "TIMESTAMPTZ", create_stmt, flags=re.IGNORECASE)
        create_stmt = re.sub(r"\bAS\s+DOUBLE\b", "AS DOUBLE PRECISION", create_stmt, flags=re.IGNORECASE)
        return f"{drop_stmt}; {create_stmt}"

    # DROP TABLE IF EXISTS with catalog prefix
    m2 = re.match(r"DROP\s+TABLE\s+IF\s+EXISTS\s+(\S+)", s, re.IGNORECASE)
    if m2:
        table_ref = m2.group(1)
        parts = table_ref.strip('"').split(".")
        if len(parts) == 3:
            pg_ref = f'"{parts[1]}"."{parts[2]}"'
        elif len(parts) == 2:
            pg_ref = f'"{parts[0]}"."{parts[1]}"'
        else:
            pg_ref = f'"{parts[0]}"'
        return f"DROP TABLE IF EXISTS {pg_ref}"

    # CREATE SCHEMA IF NOT EXISTS with catalog prefix (main.hltv_ml -> hltv_ml)
    m3 = re.match(r"CREATE\s+SCHEMA\s+IF\s+NOT\s+EXISTS\s+(\S+)", s, re.IGNORECASE)
    if m3:
        schema_ref = m3.group(1).strip('"')
        parts = schema_ref.split(".")
        pg_schema = parts[-1]
        return f'CREATE SCHEMA IF NOT EXISTS "{pg_schema}"'

    return s


def prepare_published_player_strength_history(
    history_rows: pd.DataFrame | Sequence[dict[str, object]],
    *,
    publish_config: PlayerStrengthPublishConfig | None = None,
) -> PublishedPlayerStrengthHistory:
    publish_cfg = publish_config or PlayerStrengthPublishConfig()
    frame = pd.DataFrame(history_rows).copy()
    if frame.empty:
        published = pd.DataFrame(columns=PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS)
    else:
        missing = [column for column in PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS if column not in frame.columns]
        if missing:
            raise ValueError(
                "player strength history rows are missing publish columns: "
                f"{missing}"
            )
        published = frame.loc[:, PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS].copy()

    return PublishedPlayerStrengthHistory(
        rows=published,
        input_relation_name=resolve_player_strength_publish_input_relation(publish_cfg),
        refresh_relation_name=resolve_player_strength_history_refresh_relation(publish_cfg),
        relation_name=resolve_player_strength_history_relation(publish_cfg),
        materialization_sql_path=DEFAULT_PLAYER_STRENGTH_HISTORY_MATERIALIZED_SQL_PATH,
    )


def resolve_player_strength_publish_config(
    env: Mapping[str, str] | None = None,
) -> PlayerStrengthPublishConfig:
    """Resolve relation-naming config from PLAYER_STRENGTH_TRINO_* env vars.

    Naming note: these env vars keep their historical "TRINO"
    naming, but only host/port/user are Trino-specific, and those are now
    INERT on the default publish path — DEFAULT_PLAYER_STRENGTH_PUBLISH_BACKEND
    is "postgres", and DuckDBPostgresPublisherBackend ignores this config's
    host/port/user, resolving its own connection from PLATFORM_PG_* env instead (see
    resolve_default_player_strength_publisher_backend). host/port/user only
    take effect again when TrinoSqlAlchemyPublisherBackend is explicitly
    selected (backend=... argument, or PLAYER_STRENGTH_PUBLISH_BACKEND=trino),
    i.e. the preserved rollback path.

    catalog/schema are NOT inert: both backends use them for relation-name
    resolution (resolve_player_strength_publish_schema_name and friends);
    DuckDBPostgresPublisherBackend just strips the catalog segment back off
    when mapping onto a bare Postgres schema.table (see _short_schema_name /
    _short_table_name). Renaming these env vars off "TRINO" is left out of
    scope here (would touch call sites and test fixtures — e.g.
    test_player_strength_rating_views.py:167 — outside this task's AC) and is
    tracked as a follow-up rather than silently done here.
    """
    source = os.environ if env is None else env
    return PlayerStrengthPublishConfig(
        host=str(source.get("PLAYER_STRENGTH_TRINO_HOST") or "localhost"),
        port=int(str(source.get("PLAYER_STRENGTH_TRINO_PORT") or 8088)),
        catalog=str(source.get("PLAYER_STRENGTH_TRINO_CATALOG") or "main"),
        schema=str(source.get("PLAYER_STRENGTH_TRINO_SCHEMA") or "hltv_ml"),
        user=str(source.get("PLAYER_STRENGTH_TRINO_USER") or _default_trino_user()),
    )


def resolve_player_strength_publish_schema_name(config: PlayerStrengthPublishConfig | None = None) -> str:
    publish_cfg = config or PlayerStrengthPublishConfig()
    return f"{publish_cfg.catalog}.{publish_cfg.schema}"


def resolve_player_strength_publish_input_relation(config: PlayerStrengthPublishConfig | None = None) -> str:
    return f"{resolve_player_strength_publish_schema_name(config)}.{PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_TABLE}"


def resolve_player_strength_history_refresh_relation(config: PlayerStrengthPublishConfig | None = None) -> str:
    return f"{resolve_player_strength_publish_schema_name(config)}.{PLAYER_STRENGTH_HISTORY_REFRESH_TABLE}"


def resolve_player_strength_history_relation(config: PlayerStrengthPublishConfig | None = None) -> str:
    return f"{resolve_player_strength_publish_schema_name(config)}.{PLAYER_STRENGTH_HISTORY_TABLE}"


def render_player_strength_history_materialized_sql(
    config: PlayerStrengthPublishConfig | None = None,
    *,
    sql_path: Path | None = None,
) -> str:
    publish_cfg = config or PlayerStrengthPublishConfig()
    template_text = (sql_path or DEFAULT_PLAYER_STRENGTH_HISTORY_MATERIALIZED_SQL_PATH).read_text(encoding="utf-8")
    return Template(template_text).substitute(
        schema_name=resolve_player_strength_publish_schema_name(publish_cfg),
        publish_input_relation=resolve_player_strength_publish_input_relation(publish_cfg),
        refresh_relation=resolve_player_strength_history_refresh_relation(publish_cfg),
        target_relation=resolve_player_strength_history_relation(publish_cfg),
    )


def publish_player_strength_history(
    history_rows: pd.DataFrame | Sequence[dict[str, object]],
    *,
    config: PlayerStrengthPublishConfig | None = None,
    backend: PlayerStrengthHistoryPublisherBackend | None = None,
    chunk_size: int = 1000,
) -> PlayerStrengthHistoryPublishResult:
    publish_cfg = config or resolve_player_strength_publish_config()
    published = prepare_published_player_strength_history(history_rows, publish_config=publish_cfg)
    publisher_backend = backend or resolve_default_player_strength_publisher_backend(publish_cfg)
    # Validate the backend BEFORE any publish side effect: a non-conforming
    # backend must fail with ZERO side effects instead of raising only after
    # replace_rows/execute_sql have already committed (which would otherwise
    # make a caller treating that exception as "publish failed" retry an
    # already-completed publish).
    _require_publisher_backend_protocol(publisher_backend)
    publisher_backend.replace_rows(
        published.input_relation_name,
        published.rows,
        schema_name=resolve_player_strength_publish_schema_name(publish_cfg),
        column_types=PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
        chunk_size=chunk_size,
    )
    publisher_backend.execute_sql(render_player_strength_history_materialized_sql(publish_cfg))
    # Describe ALL THREE published relation identifiers through the backend
    # actually in use, not just relation_name -- a caller reading
    # result.input_relation_name/refresh_relation_name must get a string its
    # OWN client can query (e.g. the 2-part Postgres shape, not the raw
    # 3-part Trino shape). `published.input_relation_name` /
    # `published.refresh_relation_name` (the raw Trino-shaped strings) are
    # still what gets passed to `replace_rows`/rendered into the materialized
    # SQL above -- both backends already do their own catalog-stripping there
    # -- only the values surfaced on the RESULT object are backend-described.
    return PlayerStrengthHistoryPublishResult(
        input_relation_name=publisher_backend.describe_published_relation(published.input_relation_name),
        refresh_relation_name=publisher_backend.describe_published_relation(published.refresh_relation_name),
        relation_name=publisher_backend.describe_published_relation(published.relation_name),
        row_count=int(len(published.rows)),
        materialization_sql_path=published.materialization_sql_path,
    )


_REQUIRED_PUBLISHER_BACKEND_METHODS: tuple[str, ...] = (
    "replace_rows",
    "execute_sql",
    "describe_published_relation",
)


def _require_publisher_backend_protocol(
    backend: PlayerStrengthHistoryPublisherBackend,
) -> None:
    """Fail loudly if `backend` doesn't implement the full
    `PlayerStrengthHistoryPublisherBackend` Protocol as callable methods.

    Called BEFORE `replace_rows`/`execute_sql` so a non-conforming backend
    fails with zero side effects. Checks all three required Protocol
    methods (not just `describe_published_relation`) and requires each to
    be `callable`, not merely present -- `hasattr` alone would let a
    backend missing `replace_rows` pass this guard and only blow up
    mid-publish (after side effects), or let a non-callable attribute (e.g.
    a plain value shadowing the method) slip through entirely. There are
    exactly two real implementations (Trino, Postgres) plus a handful of
    test doubles, so a backend failing this check is a genuine defect worth
    crashing loudly on, not something to paper over with a silent
    duck-typed fallback.
    """
    missing = [
        name
        for name in _REQUIRED_PUBLISHER_BACKEND_METHODS
        if not callable(getattr(backend, name, None))
    ]
    if missing:
        raise AttributeError(
            f"{type(backend).__name__!r} does not implement required "
            f"callable method(s) {missing} of "
            "PlayerStrengthHistoryPublisherBackend. Fix the backend before "
            "calling publish_player_strength_history -- validated here, "
            "before replace_rows/execute_sql, so a non-conforming backend "
            "can never publish a row."
        )


def _create_table_sql(relation_name: str, column_types: Mapping[str, str]) -> str:
    column_defs = ", ".join(f"{column} {column_types[column]}" for column in PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS)
    return f"CREATE TABLE {relation_name} ({column_defs})"


def _insert_rows_sql(
    relation_name: str,
    rows: pd.DataFrame,
    columns: Sequence[str],
) -> tuple[str, dict[str, object]]:
    value_clauses: list[str] = []
    params: dict[str, object] = {}
    for row_idx, row in enumerate(rows.itertuples(index=False, name=None)):
        placeholders: list[str] = []
        for col_idx, column_name in enumerate(columns):
            param_name = f"p_{row_idx}_{col_idx}"
            params[param_name] = _normalize_scalar(column_name, row[col_idx])
            placeholders.append(f":{param_name}")
        value_clauses.append("(" + ", ".join(placeholders) + ")")
    statement = (
        f"INSERT INTO {relation_name} ({', '.join(columns)}) VALUES "
        + ", ".join(value_clauses)
    )
    return statement, params


def _normalize_scalar(column_name: str, value: object) -> object:
    if value is None or pd.isna(value):
        return None
    column_type = PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES[column_name]
    if column_type == "DATE":
        timestamp = pd.Timestamp(value)
        return timestamp.date()
    if column_type == "TIMESTAMP WITH TIME ZONE":
        timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is None:
            timestamp = timestamp.tz_localize("UTC")
        return timestamp.to_pydatetime()
    if column_type == "BIGINT":
        return int(value)
    if column_type == "DOUBLE":
        return float(value)
    if column_type == "BOOLEAN":
        return bool(value)
    return str(value)


def _split_sql_statements(sql_text: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    for raw_line in sql_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("--"):
            continue
        current.append(raw_line)
        if line.endswith(";"):
            statement = "\n".join(current).strip()
            if statement.endswith(";"):
                statement = statement[:-1].strip()
            if statement:
                statements.append(statement)
            current = []
    tail = "\n".join(current).strip()
    if tail:
        statements.append(tail)
    return statements
