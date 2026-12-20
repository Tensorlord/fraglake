"""Read the published match-winner tables of schema ``hltv_ml`` (spec "Publication"), read-only.

Every read opens one connection as the read-only role, in a read-only transaction with a statement timeout, and
closes it.  Rows are returned with every column of their table (``SELECT *``): the API serves what the publication
wrote, so a column the publication adds reaches clients without a change here.  The columns this module itself relies
on are the spec's key columns, named in the constants below:

* ``match_winner_publication``: ``as_of_day`` (the latest publication), ``published_at`` (ordering).
* ``match_winner_predictions`` / ``map_winner_predictions``: ``as_of_day``, ``hltv_match_id``, ``predictor``,
  ``played``; map rows also ``map_name``.
* ``team_rating_history``: ``day``, ``team_hltv_id``; ``team_map_offset_history``: ``day``, ``team_hltv_id``,
  ``map_name``.

READ COMMITTED (the default) is deliberate: the publication replaces a table by a staged swap, and a REPEATABLE READ
snapshot taken before a swap would see the new table empty.  A request that straddles a swap may mix two
publications; the publication runs once a day.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from typing import Any

import psycopg
import psycopg.errors
from psycopg import sql
from psycopg.rows import dict_row

from .config import DatabaseTarget

SCHEMA = "hltv_ml"
PUBLICATION_TABLE = "match_winner_publication"
SERIES_TABLE = "match_winner_predictions"
MAP_TABLE = "map_winner_predictions"
RATING_TABLE = "team_rating_history"
OFFSET_TABLE = "team_map_offset_history"

AS_OF_DAY = "as_of_day"
MATCH_ID = "hltv_match_id"
PREDICTOR = "predictor"
PLAYED = "played"
MAP_NAME = "map_name"
PUBLISHED_AT = "published_at"
DAY = "day"
TEAM_ID = "team_hltv_id"

CONNECT_TIMEOUT_SECONDS = 5
STATEMENT_TIMEOUT_MILLISECONDS = 10_000

Row = dict[str, Any]
Connect = Callable[[], psycopg.Connection[Any]]


class DatabaseUnavailable(RuntimeError):
    """The database could not be reached or did not answer; the message carries no connection secret."""


@dataclass(frozen=True)
class MatchRows:
    """Series rows (one per predictor) and map rows (one per map and predictor) of one match and as-of day."""

    hltv_match_id: int
    as_of_day: date
    series: list[Row]
    maps: list[Row]


@dataclass(frozen=True)
class TeamRating:
    rating: Row
    map_offsets: list[Row]


def connector(target: DatabaseTarget, password: str) -> Connect:
    """Return a function that opens a new connection to ``target`` as its (read-only) user."""
    def connect() -> psycopg.Connection[Any]:
        connection = psycopg.connect(
            host=target.host, port=target.port, dbname=target.database, user=target.user, password=password,
            sslmode=target.sslmode, connect_timeout=CONNECT_TIMEOUT_SECONDS,
            options=f"-c statement_timeout={STATEMENT_TIMEOUT_MILLISECONDS}", row_factory=dict_row)
        connection.read_only = True
        return connection
    return connect


class PublishedPredictions:
    """Queries of the published tables; each method is one read-only transaction."""

    def __init__(self, connect: Connect) -> None:
        self._connect = connect

    def publication(self) -> Row | None:
        """The publication row (data day, as-of day, model release, published_at, gate results), or None."""
        with self._transaction() as connection:
            return self._publication(connection)

    def upcoming(self) -> tuple[Row | None, list[MatchRows]]:
        """The publication row and the unplayed matches of its as-of day."""
        with self._transaction() as connection:
            publication = self._publication(connection)
            if publication is None:
                return None, []
            condition = sql.SQL("{} = %s AND NOT {}").format(sql.Identifier(AS_OF_DAY), sql.Identifier(PLAYED))
            return publication, self._matches(connection, condition, (publication[AS_OF_DAY],))

    def match(self, hltv_match_id: int) -> tuple[list[MatchRows], list[MatchRows]] | None:
        """(rows of the latest publication when the match is not played, played rows); None for an unknown match."""
        with self._transaction() as connection:
            publication = self._publication(connection)
            latest: list[MatchRows] = []
            if publication is not None:
                condition = sql.SQL("{} = %s AND {} = %s AND NOT {}").format(
                    sql.Identifier(MATCH_ID), sql.Identifier(AS_OF_DAY), sql.Identifier(PLAYED))
                latest = self._matches(connection, condition, (hltv_match_id, publication[AS_OF_DAY]))
            condition = sql.SQL("{} = %s AND {}").format(sql.Identifier(MATCH_ID), sql.Identifier(PLAYED))
            history = self._matches(connection, condition, (hltv_match_id,))
        if not latest and not history:
            return None
        return latest, history

    def history(self, first_day: date, last_day: date, predictor: str | None) -> list[MatchRows]:
        """Played matches predicted as of a day in [first_day, last_day], optionally of one predictor."""
        condition = sql.SQL("{} AND {} BETWEEN %s AND %s").format(sql.Identifier(PLAYED), sql.Identifier(AS_OF_DAY))
        parameters: tuple[Any, ...] = (first_day, last_day)
        if predictor is not None:
            condition = sql.SQL("{} AND {} = %s").format(condition, sql.Identifier(PREDICTOR))
            parameters += (predictor,)
        with self._transaction() as connection:
            return self._matches(connection, condition, parameters)

    def team_rating(self, team_hltv_id: int, day: date | None) -> TeamRating | None:
        """The team's rating row on its latest day at or before ``day`` (latest overall when None) and that day's
        map offsets; None when the team has no such row."""
        query = sql.SQL("SELECT * FROM {} WHERE {} = %s").format(_table(RATING_TABLE), sql.Identifier(TEAM_ID))
        parameters: tuple[Any, ...] = (team_hltv_id,)
        if day is not None:
            query = sql.SQL("{} AND {} <= %s").format(query, sql.Identifier(DAY))
            parameters += (day,)
        query = sql.SQL("{} ORDER BY {} DESC LIMIT 1").format(query, sql.Identifier(DAY))
        with self._transaction() as connection:
            rating = connection.execute(query, parameters).fetchone()
            if rating is None:
                return None
            offsets = connection.execute(
                sql.SQL("SELECT * FROM {} WHERE {} = %s AND {} = %s ORDER BY {}").format(
                    _table(OFFSET_TABLE), sql.Identifier(TEAM_ID), sql.Identifier(DAY), sql.Identifier(MAP_NAME)),
                (team_hltv_id, rating[DAY])).fetchall()
        return TeamRating(rating=rating, map_offsets=[_without(row, TEAM_ID, DAY) for row in offsets])

    @contextmanager
    def _transaction(self) -> Iterator[psycopg.Connection[Any]]:
        try:
            connection = self._connect()
        except psycopg.OperationalError:
            # The exception text can name the host and user; neither it nor its chain leaves this module.
            connection = None
        if connection is None:
            raise DatabaseUnavailable("the prediction database is unreachable")
        try:
            with connection.transaction():
                yield connection
        except psycopg.OperationalError:
            # Includes a statement that ran into the statement timeout (QueryCanceled).
            raise DatabaseUnavailable("the prediction database did not answer") from None
        except psycopg.errors.UndefinedTable:
            # Before the first publication the tables do not exist yet.
            raise DatabaseUnavailable("the published tables do not exist") from None
        finally:
            connection.close()

    @staticmethod
    def _publication(connection: psycopg.Connection[Any]) -> Row | None:
        query = sql.SQL("SELECT * FROM {} ORDER BY {} DESC LIMIT 1").format(
            _table(PUBLICATION_TABLE), sql.Identifier(PUBLISHED_AT))
        return connection.execute(query).fetchone()

    @staticmethod
    def _matches(connection: psycopg.Connection[Any], condition: sql.Composable,
                 parameters: tuple[Any, ...]) -> list[MatchRows]:
        series = connection.execute(
            sql.SQL("SELECT * FROM {} WHERE {} ORDER BY {}, {}, {}").format(
                _table(SERIES_TABLE), condition, sql.Identifier(AS_OF_DAY), sql.Identifier(MATCH_ID),
                sql.Identifier(PREDICTOR)), parameters).fetchall()
        maps = connection.execute(
            sql.SQL("SELECT * FROM {} WHERE {} ORDER BY {}, {}, {}, {}").format(
                _table(MAP_TABLE), condition, sql.Identifier(AS_OF_DAY), sql.Identifier(MATCH_ID),
                sql.Identifier(MAP_NAME), sql.Identifier(PREDICTOR)), parameters).fetchall()
        grouped: dict[tuple[date, int], MatchRows] = {}
        for kind, rows in (("series", series), ("maps", maps)):
            for row in rows:
                key = (row[AS_OF_DAY], row[MATCH_ID])
                if key not in grouped:
                    grouped[key] = MatchRows(hltv_match_id=row[MATCH_ID], as_of_day=row[AS_OF_DAY], series=[], maps=[])
                getattr(grouped[key], kind).append(_without(row, AS_OF_DAY, MATCH_ID))
        return [grouped[key] for key in sorted(grouped)]


def _table(name: str) -> sql.Identifier:
    return sql.Identifier(SCHEMA, name)


def _without(row: Row, *names: str) -> Row:
    return {key: value for key, value in row.items() if key not in names}
