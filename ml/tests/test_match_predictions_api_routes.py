"""Endpoints of the match predictions API against a disposable Postgres (spec "API", "Publication").

The tables of schema ``hltv_ml`` are created from the publication's own definitions
(``match_winner_model.publication.TABLES``, with its primary keys and checks), so these tests see exactly the
published columns and fail when the publication renames one the API or a client relies on.  The API reads them as a read-only role ``hltv_ml_reader`` that has ``SELECT``
only, as on the home server.  Rows come from builders below; each test plants what it needs and states the expected
response from the spec's endpoint table, not from the API's code.

The server is that of ``test_match_winner_publication``: ``POSTGRES_TEST_DSN`` (a superuser), else a disposable
``postgres:17`` container; without either the database tests skip.  These tests work in their own database and with
their own reader role, both dropped at the end: roles are cluster-wide, and the publication tests of the same session
own ``hltv_ml_reader``.
"""
from __future__ import annotations

import socket
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import psycopg
import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.types.json import Jsonb

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from match_predictions_api.app import create_app  # noqa: E402
from match_predictions_api.config import ApiSecrets, DatabaseTarget  # noqa: E402
from match_predictions_api.published_predictions import SCHEMA, PublishedPredictions, connector  # noqa: E402
from match_winner_model.publication import (  # noqa: E402
    MAP_WINNER_PREDICTIONS, MATCH_WINNER_PREDICTIONS, create_staging_statement)
from match_winner_model.publication import TABLES as PUBLISHED_TABLES  # noqa: E402
from cs_platform_common.redaction import Secret  # noqa: E402
from test_match_winner_publication import admin_dsn  # noqa: E402,F401

API_KEY = "0123456789" + "abcdef" * 1 + "0123456789abcdef" * 3
READER = "hltv_ml_reader_api_" + uuid.uuid4().hex[:12]
READER_PASSWORD = "reader-" + uuid.uuid4().hex
AS_OF = date(2026, 9, 20)
DATA_DAY = date(2026, 9, 19)
UPCOMING_MATCH, SECOND_UPCOMING_MATCH, PLAYED_MATCH = 2_385_001, 2_385_002, 2_384_900
TEAM, OTHER_TEAM = 4608, 6667
PREDICTORS = ("elo", "model", "rank")

TABLE_NAMES = tuple(table.name for table in PUBLISHED_TABLES)


# ---------------------------------------------------------------- builders: one valid row each, changes by keyword
def publication_row(**changes: Any) -> dict[str, Any]:
    row = {"data_day": DATA_DAY, "as_of_day": AS_OF, "model_release": "1.2.0",
           "model_content_id": "match-winner-0a1b2c3d", "published_at": datetime(2026, 9, 20, 6, 0, tzinfo=timezone.utc),
           "gate_results": Jsonb({"staleness": "passed", "sanity": "passed"})}
    return row | changes


def series_row(**changes: Any) -> dict[str, Any]:
    row = {"as_of_day": AS_OF, "hltv_match_id": UPCOMING_MATCH, "predictor": "model",
           "model_content_id": "match-winner-0a1b2c3d",
           "match_start_time": datetime(2026, 9, 21, 15, 0, tzinfo=timezone.utc), "best_of": 3,
           "event_name": "Example Masters", "team1_hltv_id": TEAM, "team2_hltv_id": OTHER_TEAM,
           "team1_name": "Vertex", "team2_name": "Nimbus", "p_team1_win": 0.625, "status": "predicted",
           "reason": None, "lineup_differs_from_roster": False, "series_fallback_b4": False, "team1_unranked": False,
           "team2_unranked": False, "team1_lineup_hltv_ids": [1, 2, 3, 4, 5],
           "team2_lineup_hltv_ids": [6, 7, 8, 9, 10], "played": False, "team1_won": None}
    return row | changes


def map_row(**changes: Any) -> dict[str, Any]:
    row = {"as_of_day": AS_OF, "hltv_match_id": UPCOMING_MATCH, "map_name": "de_mirage", "predictor": "model",
           "model_content_id": "match-winner-0a1b2c3d", "in_active_pool": True, "p_team1_win": 0.5625,
           "status": "predicted", "reason": None, "played": False, "team1_won": None}
    return row | changes


def rating_row(**changes: Any) -> dict[str, Any]:
    row = {"day": AS_OF, "team_hltv_id": TEAM, "rating": 0.75, "var": 0.0625, "n_eff": 42.5,
           "model_config_hash": "cfg-hash-1"}
    return row | changes


def offset_row(**changes: Any) -> dict[str, Any]:
    row = {"day": AS_OF, "team_hltv_id": TEAM, "map_name": "de_mirage", "map_offset": 0.125}
    return row | changes


# ---------------------------------------------------------------- database
@pytest.fixture(scope="module")
def admin(admin_dsn: str) -> Iterator[dict[str, Any]]:  # noqa: F811
    """A fresh database with the six tables and the read-only role; yields the admin connection options."""
    name = f"match_predictions_api_{uuid.uuid4().hex[:12]}"
    database = sql.Identifier(name)
    parameters = conninfo_to_dict(make_conninfo(admin_dsn, dbname=name))
    parameters["port"] = int(parameters["port"])
    with psycopg.connect(admin_dsn, autocommit=True) as server:
        server.execute(sql.SQL("CREATE DATABASE {}").format(database))
    try:
        with psycopg.connect(**parameters, autocommit=True) as connection:
            # As the publication's staged swap leaves them: built from its definitions, then renamed into place.
            connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(SCHEMA)))
            for definition in PUBLISHED_TABLES:
                connection.execute(create_staging_statement(SCHEMA, definition))
                connection.execute(sql.SQL("ALTER TABLE {} RENAME TO {}").format(
                    sql.Identifier(SCHEMA, definition.staging_name), sql.Identifier(definition.name)))
            # As the deployment's reader-role SQL: login, SELECT only, read-only sessions.
            connection.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(READER), sql.Literal(READER_PASSWORD)))
            connection.execute(sql.SQL("ALTER ROLE {} SET default_transaction_read_only = on").format(
                sql.Identifier(READER)))
            connection.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(SCHEMA), sql.Identifier(READER)))
            for table in TABLE_NAMES:
                connection.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(
                    sql.Identifier(SCHEMA, table), sql.Identifier(READER)))
        yield parameters
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as server:
            server.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(database))
            server.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(READER)))


@pytest.fixture
def plant(admin: dict[str, Any]) -> Iterator[Any]:
    """Empty every table, then return ``plant(table, *rows)``, which inserts rows as the admin."""
    with psycopg.connect(**admin, autocommit=True) as connection:
        connection.execute(sql.SQL("TRUNCATE {}").format(
            sql.SQL(", ").join(sql.Identifier(SCHEMA, table) for table in TABLE_NAMES)))

    def insert(table: str, *rows: dict[str, Any]) -> None:
        with psycopg.connect(**admin, autocommit=True) as connection:
            for row in rows:
                connection.execute(
                    sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                        sql.Identifier(SCHEMA, table), sql.SQL(", ").join(map(sql.Identifier, row)),
                        sql.SQL(", ").join(sql.Placeholder() * len(row))),
                    list(row.values()))
    yield insert


def reader_target(admin: dict[str, Any]) -> DatabaseTarget:
    return DatabaseTarget(host=admin["host"], port=admin["port"], database=admin["dbname"], user=READER,
                          sslmode="disable")


def make_client(target: DatabaseTarget, password: str = READER_PASSWORD) -> TestClient:
    secrets = ApiSecrets(api_key=Secret(API_KEY), reader_password=Secret(password))
    return TestClient(create_app(secrets, PublishedPredictions(connector(target, password))))


@pytest.fixture
def client(admin: dict[str, Any]) -> TestClient:
    return make_client(reader_target(admin))


def get(client: TestClient, url: str, **params: Any) -> Any:
    return client.get(url, params=params or None, headers={"x-api-key": API_KEY})


def plant_upcoming_publication(plant: Any) -> None:
    """The publication of AS_OF: two upcoming matches, one match played the day before, and an older prediction."""
    plant("match_winner_publication", publication_row())
    for match_id in (UPCOMING_MATCH, SECOND_UPCOMING_MATCH):
        plant("match_winner_predictions", *(series_row(hltv_match_id=match_id, predictor=p) for p in PREDICTORS))
        plant("map_winner_predictions", *(map_row(hltv_match_id=match_id, predictor=p, map_name=m)
                                          for p in PREDICTORS for m in ("de_mirage", "de_nuke")))
    yesterday = AS_OF - timedelta(days=1)
    plant("match_winner_predictions",
          *(series_row(as_of_day=yesterday, hltv_match_id=PLAYED_MATCH, predictor=p, played=True, team1_won=True)
            for p in PREDICTORS),
          # A fixture prediction of an earlier as-of day: not part of the latest publication.
          series_row(as_of_day=yesterday, hltv_match_id=UPCOMING_MATCH))
    plant("map_winner_predictions",
          map_row(as_of_day=yesterday, hltv_match_id=PLAYED_MATCH, played=True, team1_won=False))


# ---------------------------------------------------------------- routes and the key
EXPECTED_ROUTES = {("GET", "/health"), ("GET", "/matches/upcoming"), ("GET", "/matches/{hltv_match_id}"),
                   ("GET", "/predictions/history"), ("GET", "/teams/{team_hltv_id}/rating")}
CONCRETE_URLS = ["/health", "/matches/upcoming", f"/matches/{UPCOMING_MATCH}",
                 "/predictions/history?from=2026-09-01&to=2026-09-30", f"/teams/{TEAM}/rating"]


def test_the_api_has_exactly_the_five_read_routes_of_the_spec(client: TestClient) -> None:
    routes = {(method, route.path) for route in client.app.routes if isinstance(route, APIRoute)
              for method in route.methods}
    assert routes == EXPECTED_ROUTES
    assert {getattr(route, "path", None) for route in client.app.routes} == {path for _, path in EXPECTED_ROUTES}


@pytest.mark.parametrize("url", CONCRETE_URLS)
@pytest.mark.parametrize("headers", [{}, {"x-api-key": "wrong" + API_KEY[5:]}, {"x-api-key": ""}],
                         ids=["missing", "wrong", "empty"])
def test_every_route_answers_401_without_the_right_key(client: TestClient, plant: Any, url: str,
                                                       headers: dict[str, str]) -> None:
    plant_upcoming_publication(plant)
    response = client.get(url, headers=headers)
    assert response.status_code == 401
    assert API_KEY not in response.text


def test_key_is_checked_before_the_parameters(client: TestClient) -> None:
    assert client.get("/predictions/history?from=not-a-date&to=2026-09-30").status_code == 401


@pytest.mark.parametrize("url", ["/docs", "/redoc", "/openapi.json"])
def test_no_documentation_route_answers(client: TestClient, url: str) -> None:
    assert get(client, url).status_code == 404


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_no_write_method_is_accepted(client: TestClient, method: str) -> None:
    response = client.request(method, "/matches/upcoming", headers={"x-api-key": API_KEY})
    assert response.status_code == 405


def test_the_connection_is_read_only_even_for_a_role_that_may_write(admin: dict[str, Any]) -> None:
    owner = DatabaseTarget(host=admin["host"], port=admin["port"], database=admin["dbname"], user=admin["user"],
                           sslmode="disable")
    connection = connector(owner, admin["password"])()
    try:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            connection.execute("CREATE TEMP TABLE written (x integer)")
    finally:
        connection.close()


# ---------------------------------------------------------------- /health
def test_health_shows_the_publication_row(client: TestClient, plant: Any) -> None:
    plant("match_winner_publication", publication_row())
    response = get(client, "/health")
    assert response.status_code == 200
    publication = response.json()["publication"]
    assert publication["data_day"] == "2026-09-19"
    assert publication["as_of_day"] == "2026-09-20"
    assert publication["model_release"] == "1.2.0"
    assert datetime.fromisoformat(publication["published_at"]) == datetime(2026, 9, 20, 6, tzinfo=timezone.utc)


def test_health_is_503_before_anything_is_published(client: TestClient, plant: Any) -> None:
    assert get(client, "/health").status_code == 503


def _closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.mark.parametrize("url", CONCRETE_URLS)
def test_unreachable_database_gives_503_without_secrets(url: str) -> None:
    password = "never-shown-" + uuid.uuid4().hex
    client = make_client(DatabaseTarget("127.0.0.1", _closed_port(), "cs_platform", READER, "disable"), password)
    response = get(client, url)
    assert response.status_code == 503
    assert password not in response.text and READER not in response.text


def test_wrong_reader_password_gives_503(admin: dict[str, Any], plant: Any) -> None:
    plant("match_winner_publication", publication_row())
    assert get(make_client(reader_target(admin), "not-the-password"), "/health").status_code == 503


# ---------------------------------------------------------------- /matches/upcoming
def test_upcoming_lists_the_unplayed_matches_of_the_latest_publication(client: TestClient, plant: Any) -> None:
    plant_upcoming_publication(plant)
    body = get(client, "/matches/upcoming").json()
    assert body["publication"]["as_of_day"] == "2026-09-20"
    assert [(m["hltv_match_id"], m["as_of_day"]) for m in body["matches"]] == [
        (UPCOMING_MATCH, "2026-09-20"), (SECOND_UPCOMING_MATCH, "2026-09-20")]
    first = body["matches"][0]
    assert [row["predictor"] for row in first["series"]] == list(PREDICTORS)
    model = first["series"][1]
    assert model["p_team1_win"] == 0.625
    assert (model["team1_hltv_id"], model["team2_hltv_id"], model["best_of"]) == (TEAM, OTHER_TEAM, 3)
    assert (model["team1_name"], model["team2_name"], model["status"], model["reason"]) == (
        "Vertex", "Nimbus", "predicted", None)
    assert datetime.fromisoformat(model["match_start_time"]) == datetime(2026, 9, 21, 15, tzinfo=timezone.utc)
    assert model["lineup_differs_from_roster"] is False and model["series_fallback_b4"] is False
    assert model["team1_lineup_hltv_ids"] == [1, 2, 3, 4, 5]
    # Every published column reaches the client under its published name; the grouping keys move to the match.
    grouping = {"as_of_day", "hltv_match_id"}
    assert set(model) == set(MATCH_WINNER_PREDICTIONS.column_names) - grouping
    assert [(row["map_name"], row["predictor"]) for row in first["maps"]] == [
        (m, p) for m in ("de_mirage", "de_nuke") for p in PREDICTORS]
    assert first["maps"][0]["p_team1_win"] == 0.5625
    assert set(first["maps"][0]) == set(MAP_WINNER_PREDICTIONS.column_names) - grouping


def test_upcoming_shows_no_prediction_with_its_reason(client: TestClient, plant: Any) -> None:
    plant("match_winner_publication", publication_row())
    plant("match_winner_predictions", series_row(p_team1_win=None, status="no_prediction",
                                                 reason="insufficient_team_history"))
    series = get(client, "/matches/upcoming").json()["matches"][0]["series"]
    assert [(r["status"], r["reason"], r["p_team1_win"]) for r in series] == [
        ("no_prediction", "insufficient_team_history", None)]


def test_upcoming_uses_the_newest_publication_row(client: TestClient, plant: Any) -> None:
    plant("match_winner_publication",
          publication_row(as_of_day=AS_OF - timedelta(days=1), published_at=datetime(2026, 9, 19, tzinfo=timezone.utc)),
          publication_row())
    plant("match_winner_predictions", series_row(), series_row(as_of_day=AS_OF - timedelta(days=1),
                                                               hltv_match_id=SECOND_UPCOMING_MATCH))
    body = get(client, "/matches/upcoming").json()
    assert [m["hltv_match_id"] for m in body["matches"]] == [UPCOMING_MATCH]


def test_upcoming_is_503_before_anything_is_published(client: TestClient, plant: Any) -> None:
    assert get(client, "/matches/upcoming").status_code == 503


# ---------------------------------------------------------------- /matches/{hltv_match_id}
def test_upcoming_match_has_its_latest_prediction_and_no_history(client: TestClient, plant: Any) -> None:
    plant_upcoming_publication(plant)
    body = get(client, f"/matches/{UPCOMING_MATCH}").json()
    assert body["hltv_match_id"] == UPCOMING_MATCH
    assert [m["as_of_day"] for m in body["latest"]] == ["2026-09-20"]
    assert [row["predictor"] for row in body["latest"][0]["series"]] == list(PREDICTORS)
    assert len(body["latest"][0]["maps"]) == 6
    assert body["history"] == []


def test_played_match_has_its_outcome_and_history_rows(client: TestClient, plant: Any) -> None:
    plant_upcoming_publication(plant)
    body = get(client, f"/matches/{PLAYED_MATCH}").json()
    assert body["latest"] == []
    [played] = body["history"]
    assert played["as_of_day"] == "2026-09-19"
    assert [(r["predictor"], r["played"], r["team1_won"]) for r in played["series"]] == [
        (p, True, True) for p in PREDICTORS]
    assert [(r["map_name"], r["team1_won"]) for r in played["maps"]] == [("de_mirage", False)]


def test_unknown_match_is_404(client: TestClient, plant: Any) -> None:
    plant_upcoming_publication(plant)
    assert get(client, "/matches/999").status_code == 404


@pytest.mark.parametrize("match_id", ["abc", "0", "-5", "1.5"])
def test_invalid_match_id_is_422(client: TestClient, match_id: str) -> None:
    assert get(client, f"/matches/{match_id}").status_code == 422


# ---------------------------------------------------------------- /predictions/history
def plant_history(plant: Any) -> None:
    for day, match_id in ((date(2026, 9, 10), 1001), (date(2026, 9, 15), 1002), (date(2026, 9, 25), 1003)):
        plant("match_winner_predictions",
              *(series_row(as_of_day=day, hltv_match_id=match_id, predictor=p, played=True, team1_won=False)
                for p in PREDICTORS))
        plant("map_winner_predictions",
              *(map_row(as_of_day=day, hltv_match_id=match_id, predictor=p, played=True, team1_won=False)
                for p in PREDICTORS))
    plant("match_winner_predictions", series_row(as_of_day=date(2026, 9, 15), hltv_match_id=2000))  # not played


def test_history_lists_played_matches_in_the_window(client: TestClient, plant: Any) -> None:
    plant_history(plant)
    body = get(client, "/predictions/history", **{"from": "2026-09-10", "to": "2026-09-20"}).json()
    assert (body["from"], body["to"], body["predictor"]) == ("2026-09-10", "2026-09-20", None)
    assert [(m["hltv_match_id"], m["as_of_day"]) for m in body["matches"]] == [
        (1001, "2026-09-10"), (1002, "2026-09-15")]
    assert [(r["predictor"], r["team1_won"]) for r in body["matches"][0]["series"]] == [
        (p, False) for p in PREDICTORS]
    assert len(body["matches"][0]["maps"]) == 3


def test_history_filters_by_predictor(client: TestClient, plant: Any) -> None:
    plant_history(plant)
    body = get(client, "/predictions/history", **{"from": "2026-09-01", "to": "2026-09-30", "predictor": "elo"}).json()
    assert [m["hltv_match_id"] for m in body["matches"]] == [1001, 1002, 1003]
    assert {r["predictor"] for m in body["matches"] for r in m["series"] + m["maps"]} == {"elo"}


def test_history_of_an_unknown_predictor_is_empty(client: TestClient, plant: Any) -> None:
    plant_history(plant)
    body = get(client, "/predictions/history", **{"from": "2026-09-01", "to": "2026-09-30", "predictor": "x"}).json()
    assert body["matches"] == []


@pytest.mark.parametrize("params", [
    pytest.param({"from": "2026-09-31", "to": "2026-10-01"}, id="no-such-day"),
    pytest.param({"from": "yesterday", "to": "2026-10-01"}, id="not-a-date"),
    pytest.param({"from": "2026-09-01", "to": "2026/09/30"}, id="wrong-format"),
    pytest.param({"from": "2026-09-30", "to": "2026-09-01"}, id="from-after-to"),
    pytest.param({"to": "2026-09-30"}, id="no-from"),
    pytest.param({"from": "2026-09-01"}, id="no-to"),
    pytest.param({"from": "2025-01-01", "to": "2026-09-30"}, id="window-too-long"),
])
def test_invalid_history_window_is_422(client: TestClient, params: dict[str, str]) -> None:
    assert get(client, "/predictions/history", **params).status_code == 422


# ---------------------------------------------------------------- /teams/{team_hltv_id}/rating
def plant_ratings(plant: Any) -> None:
    for day, rating in ((date(2026, 9, 18), 0.5), (date(2026, 9, 19), 0.625), (AS_OF, 0.75)):
        plant("team_rating_history", rating_row(day=day, rating=rating),
              rating_row(day=day, team_hltv_id=OTHER_TEAM, rating=-rating))
        plant("team_map_offset_history", offset_row(day=day, map_offset=rating / 10),
              offset_row(day=day, map_name="de_ancient", map_offset=-rating / 10),
              offset_row(day=day, team_hltv_id=OTHER_TEAM))


def test_team_rating_without_date_is_the_latest(client: TestClient, plant: Any) -> None:
    plant_ratings(plant)
    body = get(client, f"/teams/{TEAM}/rating").json()
    assert body["team_hltv_id"] == TEAM
    rating = body["rating"]
    assert (rating["day"], rating["rating"], rating["var"], rating["n_eff"]) == ("2026-09-20", 0.75, 0.0625, 42.5)
    assert [(o["map_name"], o["map_offset"]) for o in body["map_offsets"]] == [("de_ancient", -0.075),
                                                                          ("de_mirage", 0.075)]


def test_team_rating_as_of_a_date(client: TestClient, plant: Any) -> None:
    plant_ratings(plant)
    body = get(client, f"/teams/{TEAM}/rating", date="2026-09-19").json()
    assert (body["rating"]["day"], body["rating"]["rating"]) == ("2026-09-19", 0.625)
    assert [(o["map_name"], o["map_offset"]) for o in body["map_offsets"]] == [("de_ancient", -0.0625),
                                                                          ("de_mirage", 0.0625)]


def test_team_rating_after_the_last_day_is_the_last_day(client: TestClient, plant: Any) -> None:
    plant_ratings(plant)
    body = get(client, f"/teams/{TEAM}/rating", date="2026-12-01").json()
    assert body["rating"]["day"] == "2026-09-20"


@pytest.mark.parametrize("url, params", [
    pytest.param("/teams/999/rating", {}, id="unknown-team"),
    pytest.param(f"/teams/{TEAM}/rating", {"date": "2026-09-17"}, id="before-the-first-day"),
])
def test_unknown_team_is_404(client: TestClient, plant: Any, url: str, params: dict[str, str]) -> None:
    plant_ratings(plant)
    assert get(client, url, **params).status_code == 404


@pytest.mark.parametrize("url", [f"/teams/{TEAM}/rating?date=2026-02-30", f"/teams/{TEAM}/rating?date=soon",
                                 "/teams/abc/rating"])
def test_invalid_team_rating_request_is_422(client: TestClient, url: str) -> None:
    assert get(client, url).status_code == 422
