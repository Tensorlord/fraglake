"""Benched coaches: the ``bridge_team_coaches.is_benched`` column and the coach features of the training view.

A benched coach is not the team's coach, and a bench is not a new coach. The tables come from
``silver/postgres_schema.sql`` and the view from ``02_map1_training_features.sql``; the match and map-history
relations the view also reads are stand-ins holding one match and no history.

Needs ``POSTGRES_TEST_DSN``: a Postgres 15+ server whose role may create databases. Each test creates a database of
its own and drops it afterwards. The tests skip when the variable is unset.
"""

from __future__ import annotations

import os
import uuid
from contextlib import closing
from pathlib import Path
from typing import Iterator

import psycopg2
import pytest
from psycopg2.extensions import make_dsn

REPO_ROOT = Path(__file__).resolve().parents[3]
SCHEMA_SQL = REPO_ROOT / "silver" / "postgres_schema.sql"
MIGRATION_SQL = REPO_ROOT / "pipeline" / "migrations" / "2026-12-17_coach_bench_status.sql"
VIEW_SQL = REPO_ROOT / "ml" / "map_prediction_model" / "02_map1_training_features.sql"

POSTGRES_DSN = os.getenv("POSTGRES_TEST_DSN")

pytestmark = pytest.mark.skipif(not POSTGRES_DSN, reason="POSTGRES_TEST_DSN is not set")

TEAM_IDS = {"x": 100, "y": 200}
MATCH_DATE = "2026-10-20"

VIEW_INPUTS_SQL = f"""
CREATE SCHEMA hltv_ml;
CREATE TABLE hltv_ml.v_map_prediction_match_base (
    match_key BIGINT, hltv_match_id INTEGER, match_datetime TIMESTAMP, match_date DATE, event_key BIGINT,
    event_name TEXT, best_of INTEGER, match_format TEXT, team1_hltv_id INTEGER, team1_name TEXT,
    team2_hltv_id INTEGER, team2_name TEXT, map1_name TEXT
);
CREATE TABLE hltv_ml.v_map_prediction_map_universe (map_name TEXT);
CREATE TABLE hltv_ml.v_map_prediction_team_veto_events (
    match_key BIGINT, team_hltv_id INTEGER, map_name TEXT, match_datetime TIMESTAMP, best_of INTEGER,
    veto_action TEXT, veto_sequence_number INTEGER, is_first_ban INTEGER, is_second_ban INTEGER,
    is_first_pick INTEGER
);
CREATE TABLE hltv_ml.v_map_prediction_team_map_results (
    team_hltv_id INTEGER, opponent_hltv_id INTEGER, map_name TEXT, match_datetime TIMESTAMP, map_win_flag INTEGER
);
CREATE TABLE hltv_ml.v_map_prediction_team_match_results (
    team_hltv_id INTEGER, opponent_hltv_id INTEGER, match_datetime TIMESTAMP, won_flag INTEGER
);
INSERT INTO hltv_ml.v_map_prediction_match_base
    (match_key, hltv_match_id, match_datetime, match_date, team1_hltv_id, team2_hltv_id, map1_name)
    VALUES (1, 1, TIMESTAMP '{MATCH_DATE} 18:00', DATE '{MATCH_DATE}', {TEAM_IDS["x"]}, {TEAM_IDS["y"]}, 'nuke');
INSERT INTO hltv_ml.v_map_prediction_map_universe VALUES ('nuke');
"""


def _execute(dsn: str, sql: str, params: tuple | None = None) -> list[tuple]:
    with closing(psycopg2.connect(dsn)) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall() if cursor.description else []


@pytest.fixture()
def database() -> Iterator[str]:
    """Yield the DSN of a new database with the metadata schema and empty view inputs."""

    name = f"cs_coach_bench_test_{uuid.uuid4().hex[:12]}"
    _execute(POSTGRES_DSN, f'CREATE DATABASE "{name}"')
    try:
        dsn = make_dsn(POSTGRES_DSN, dbname=name)
        _execute(dsn, SCHEMA_SQL.read_text(encoding="utf-8"))
        _execute(dsn, VIEW_INPUTS_SQL)
        yield dsn
    finally:
        _execute(POSTGRES_DSN, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def _add_period(dsn: str, team_id: int, coach_id: int, start: str, end: str | None = None,
                *, benched: bool = False) -> None:
    _execute(
        dsn,
        "INSERT INTO hltv_metadata_bronze.bridge_team_coaches "
        "(coach_key, hltv_coach_id, hltv_team_id, start_date, end_date, is_active, is_benched) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (coach_id, coach_id, team_id, start, end, end is None, benched),
    )


def _coach_features(dsn: str, side: str) -> tuple[int, int]:
    """Create the training view and return the side's (active coaches, coach starts in 180 days)."""

    _execute(dsn, VIEW_SQL.read_text(encoding="utf-8"))
    (features,) = _execute(
        dsn,
        f"SELECT {side}_active_coach_count_asof, {side}_coach_starts_180d "
        "FROM hltv_ml.v_map_prediction_map1_training_features",
    )
    return features


# Each period: (coach, start, end, benched). The match is played on 2026-10-20; 180 days earlier is 2026-04-23.
@pytest.mark.parametrize("side", ["x", "y"])
@pytest.mark.parametrize(
    ("periods", "expected"),
    [
        pytest.param([(1, "2026-09-01", None, False)], (1, 1), id="coach-who-joined-recently"),
        pytest.param(
            [(1, "2026-01-05", "2026-10-01", False), (1, "2026-10-01", None, True)],
            (0, 0),
            id="benched-coach-is-neither-the-coach-nor-a-new-one",
        ),
        pytest.param(
            [(1, "2026-09-01", "2026-10-01", False), (1, "2026-10-01", None, True)],
            (0, 1),
            id="arrival-before-the-bench-still-counts-as-a-start",
        ),
        pytest.param(
            [
                (1, "2026-01-05", "2026-10-01", False),
                (1, "2026-10-01", None, True),
                (2, "2026-10-05", None, False),
            ],
            (1, 1),
            id="replacement-next-to-the-benched-coach",
        ),
    ],
)
def test_coach_features_leave_out_benched_periods(database, side, periods, expected) -> None:
    for coach_id, start, end, benched in periods:
        _add_period(database, TEAM_IDS[side], coach_id, start, end, benched=benched)

    assert _coach_features(database, side) == expected


def _bench_column(dsn: str, table: str) -> list[tuple]:
    return _execute(
        dsn,
        "SELECT data_type, is_nullable, column_default FROM information_schema.columns "
        "WHERE table_schema = 'hltv_metadata_bronze' AND table_name = %s AND column_name = 'is_benched'",
        (table,),
    )


def test_fresh_schema_declares_the_bench_column_of_the_player_bridge(database) -> None:
    assert _bench_column(database, "bridge_team_coaches") == [("boolean", "NO", "false")]
    assert _bench_column(database, "bridge_team_coaches") == _bench_column(database, "bridge_team_players")


def test_migration_adds_the_column_to_an_existing_table_and_can_run_again(database) -> None:
    _execute(database, "ALTER TABLE hltv_metadata_bronze.bridge_team_coaches DROP COLUMN is_benched")
    _execute(
        database,
        "INSERT INTO hltv_metadata_bronze.bridge_team_coaches (coach_key, hltv_coach_id, hltv_team_id, start_date) "
        "VALUES (1, 1, %s, DATE '2026-09-01')",
        (TEAM_IDS["x"],),
    )

    _execute(database, MIGRATION_SQL.read_text(encoding="utf-8"))
    _execute(database, MIGRATION_SQL.read_text(encoding="utf-8"))

    assert _bench_column(database, "bridge_team_coaches") == [("boolean", "NO", "false")]
    assert _execute(database, "SELECT is_benched FROM hltv_metadata_bronze.bridge_team_coaches") == [(False,)]
    assert _coach_features(database, "x") == (1, 1)
