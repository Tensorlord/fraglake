"""Read-only DuckDB session of the ground-truth replay.

The replay has no write path to any store. Every statement goes through ``ReadOnlySession.execute``,
which asks DuckDB's own parser for the statement type and runs only SELECT, CREATE (views, temporary
tables and the S3 secret live in this in-memory database), SET and LOAD. COPY, INSERT, UPDATE, DELETE,
ATTACH, EXPORT, ALTER, DROP and multi-statement strings are refused before they run. The database is
in memory, so nothing created here outlives the process.

Object storage comes from ``cs_platform_common.lake_access`` only: the settings are read from the
``OVH_S3_*`` contract by ``LakeSettings.from_environment`` and the S3 secret is the shared
``build_secret_ddl`` text (HTTPS only; this module has no way to turn TLS off).
"""

from __future__ import annotations

import os
from typing import Any, List, Mapping, Optional, Sequence

import duckdb
from cs_platform_common.lake_access import (
    LakeConnectionError,
    LakeSettings,
    apply_httpfs_settings,
    build_secret_ddl,
    scan_path,
)

from .config import ReplayConfig, Runtime

ALLOWED_STATEMENT_TYPES = (
    duckdb.StatementType.SELECT,
    duckdb.StatementType.CREATE,
    duckdb.StatementType.SET,
    duckdb.StatementType.LOAD,
)


class WriteRefused(RuntimeError):
    """A statement outside the read-only whitelist was submitted."""


class ReadOnlySession:
    def __init__(self, runtime: Runtime) -> None:
        self._connection = duckdb.connect(":memory:")
        self.executed: List[str] = []
        self.silver_base_uri: Optional[str] = None
        self.execute(f"SET threads TO {int(runtime.threads)}")
        self.execute(f"SET memory_limit = '{escape_literal(runtime.memory_limit)}'")
        self.execute(f"SET temp_directory = '{escape_literal(runtime.temp_directory)}'")
        # Row order of unordered aggregates must not depend on the thread count.
        self.execute("SET preserve_insertion_order = true")

    def execute(self, sql: str, parameters: Optional[Sequence[Any]] = None) -> duckdb.DuckDBPyConnection:
        statements = self._connection.extract_statements(sql)
        if len(statements) != 1:
            raise WriteRefused(f"exactly one statement per call is allowed, got {len(statements)}")
        statement_type = statements[0].type
        if statement_type not in ALLOWED_STATEMENT_TYPES:
            raise WriteRefused(f"statement type {statement_type} is not allowed in the read-only replay")
        self.executed.append(sql)
        if parameters is None:
            return self._connection.execute(sql)
        return self._connection.execute(sql, list(parameters))

    def create_lake_secret(self, settings: LakeSettings) -> None:
        """Create the shared S3 secret of ``lake_access`` in this in-memory database.

        The statement goes through the same whitelist as every other one but is not kept in
        ``executed`` (it holds the credentials), and a DuckDB failure is reported by type only.
        """

        ddl = build_secret_ddl(settings).reveal()
        statements = self._connection.extract_statements(ddl)
        if len(statements) != 1 or statements[0].type not in ALLOWED_STATEMENT_TYPES:
            raise WriteRefused("the lake secret statement is not a single allowed statement")
        try:
            self._connection.execute(ddl)
        except duckdb.Error as error:
            raise LakeConnectionError(
                f"DuckDB rejected the S3 secret statement ({type(error).__name__}); its message is withheld"
            ) from None

    def rows(self, sql: str, parameters: Optional[Sequence[Any]] = None) -> List[tuple]:
        return self.execute(sql, parameters).fetchall()

    def scalar(self, sql: str) -> Any:
        return self.rows(sql)[0][0]

    def lock(self) -> None:
        """Freeze the configuration after setup so later statements cannot change it."""

        self.execute("SET lock_configuration = true")

    def close(self) -> None:
        self._connection.close()


def escape_literal(value: str) -> str:
    return value.replace("'", "''")


def open_session(config: ReplayConfig, env: Optional[Mapping[str, str]] = None) -> ReadOnlySession:
    """Open the in-memory session; a silver source in the lake also gets the shared S3 access.

    ``env`` replaces the process environment for ``LakeSettings.from_environment`` (tests inject a mapping).
    """

    os.makedirs(config.runtime.temp_directory, exist_ok=True)
    session = ReadOnlySession(config.runtime)
    try:
        if config.silver.lake_prefix is None:
            session.silver_base_uri = config.silver.base_uri
        else:
            settings = LakeSettings.from_environment(env)
            session.execute("LOAD httpfs")
            session.create_lake_secret(settings)
            apply_httpfs_settings(session)
            session.silver_base_uri = scan_path(settings, config.silver.lake_prefix).rstrip("/")
    except BaseException:
        session.close()
        raise
    return session
