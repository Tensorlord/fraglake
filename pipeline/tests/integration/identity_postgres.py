"""Per-test Postgres databases for the identity-resolution integration tests.

Needs ``POSTGRES_TEST_DSN``: a Postgres 15+ server whose role may create databases.
:func:`identity_database` creates a database of its own with the HLTV metadata tables
the identity repository reads, and drops it afterwards; the database named by the DSN
is not written. Test modules skip themselves when the variable is unset.
"""

from __future__ import annotations

import os
import uuid
from contextlib import contextmanager
from typing import Any, Iterator, Mapping, Sequence

import psycopg2
from psycopg2.extensions import make_dsn

POSTGRES_DSN = os.getenv("POSTGRES_TEST_DSN")

METADATA_DDL = (
    "CREATE SCHEMA hltv_metadata_bronze",
    """
    CREATE TABLE hltv_metadata_bronze.dim_matches (
        hltv_match_id INTEGER NOT NULL UNIQUE,
        match_datetime TIMESTAMP NOT NULL
    )
    """,
    "CREATE TABLE hltv_metadata_bronze.dim_players (hltv_player_id INTEGER, nickname TEXT)",
    "CREATE TABLE hltv_metadata_bronze.dim_teams (hltv_team_id INTEGER, team_name TEXT)",
)


@contextmanager
def identity_database(match_dates: Mapping[int, str]) -> Iterator[str]:
    """Yield the DSN of a new database whose ``dim_matches`` holds ``match_dates``."""

    name = f"cs_identity_test_{uuid.uuid4().hex[:12]}"
    admin(f'CREATE DATABASE "{name}"')
    try:
        database_dsn = make_dsn(POSTGRES_DSN, dbname=name)
        for statement in METADATA_DDL:
            execute(database_dsn, statement)
        for match_id, played_at in match_dates.items():
            execute(
                database_dsn,
                "INSERT INTO hltv_metadata_bronze.dim_matches VALUES (%s, %s)",
                (match_id, played_at),
            )
        yield database_dsn
    finally:
        admin(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def rows(dsn: str, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
    connection = psycopg2.connect(dsn)
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(sql, params)
            columns = [column[0] for column in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        connection.close()


def execute(dsn: str, sql: str, params: Sequence[Any] | None = None) -> None:
    connection = psycopg2.connect(dsn)
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(sql, params)
    finally:
        connection.close()


def admin(sql: str) -> None:
    connection = psycopg2.connect(POSTGRES_DSN)
    try:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute(sql)
    finally:
        connection.close()
