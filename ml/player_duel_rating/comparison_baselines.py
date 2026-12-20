"""External comparison baselines, all as of a date ``D``.

The evaluation compares the duel rating with three outside predictors.  None of them is a model
input: this module is imported by ``evaluation`` and ``ranking_quality`` only, and nothing here
reaches the fit, the ranking or the extraction.

As-of rule (strict, the same for every baseline)
------------------------------------------------
A baseline for ``D`` uses a row only if it dates **before** ``D``:

* ``player_strength_v1``: the latest ``overall`` snapshot of the player whose match date is before
  ``D``.  A player without such a snapshot has no legacy rating at ``D``.
* HLTV team ranks: the latest snapshot of the team dated before the day asked about.
* HLTV Rating 3.0 weighted by opponent strength: the per-map ratings of maps dated before ``D``
  (and not older than ``ranking.map_window_days``, the window of the eligibility rule), each
  weighted by the strength of that map's opponent.

Every source is also cut at the evaluation limit (``lockbox_start``, or the day after
``lockbox_end`` when the lockbox is scored) before anything is read from it.

Map predictors
--------------
Every predictor yields a score per map, positive when the team with the smaller HLTV id (slot 0)
is predicted to win.  ``evaluation`` turns the scores into AUC and, through one scale ``c`` fitted
on the pooled walk-forward maps, a log-loss.

* ``player_strength_v1``: mean ``dashboard_rating`` of the five players, slot 0 minus slot 1.  A
  player without a legacy rating counts as the mean legacy rating of all rated players at ``D``.
* ``higher_ranked_team``: ``sign(rank_1 - rank_0)`` from the HLTV team ranks at ``D`` (a smaller
  rank number is the stronger team).  A team without a rank snapshot counts as one place below the
  lowest rank of the snapshots before ``D``; two such teams tie (score 0).
* ``hltv_rating3_opponent_weighted``: mean of the five players' weighted HLTV Rating 3.0, where a
  player's value is ``sum(rating * w) / sum(w)`` over their maps in the window and
  ``w = 1 / log2(opponent_rank + 1)``, the opponent's HLTV rank on the map's date (the unranked
  rule above applies).  A player without a value counts as the mean value of all players with one.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Protocol

import numpy as np
import numpy.typing as npt
import psycopg
import pyarrow as pa
import pyarrow.compute as pc
from psycopg import sql as pg_sql

from .config import DuelRatingConfig
from .duel_extraction import DATABASE_CONNECT_TIMEOUT_SECONDS, PLAYERS_PER_SIDE, DatabaseCredentials

Array = npt.NDArray[Any]

LEGACY_BASELINE = "player_strength_v1"
RANK_BASELINE = "higher_ranked_team"
HLTV_BASELINE = "hltv_rating3_opponent_weighted"
BASELINE_NAMES = (LEGACY_BASELINE, RANK_BASELINE, HLTV_BASELINE)

# Name of the HLTV rating generation the baseline reads, and of the player_strength_v1 rollup row.
HLTV_RATING_VERSION = "3.0"
LEGACY_COMPONENT = "overall"
# A day number stays below this, so ``team * DAY_SPAN + day`` orders by team then day.
DAY_SPAN = 1 << 20
NO_VALUE = -1
EPOCH_DAYS_TYPE = pa.int32()

LEGACY_SCHEMA = pa.schema([
    ("player_steam_id", pa.int64()), ("player_name", pa.string()), ("match_date", pa.date32()),
    ("match_datetime", pa.timestamp("us")), ("dashboard_rating", pa.float64()),
    ("conservative_rating", pa.float64()), ("is_provisional", pa.bool_())])
HLTV_SCHEMA = pa.schema([
    ("match_key", pa.int64()), ("map_order", pa.int32()), ("player_hltv_id", pa.int64()),
    ("team_hltv_id", pa.int64()), ("match_date", pa.date32()), ("rating", pa.float64())])


class ComparisonError(RuntimeError):
    """A comparison input is missing or malformed."""


@dataclass(frozen=True)
class ComparisonSources:
    """Where the comparison inputs come from; tests inject in-memory versions of both.

    ``player_strength_history`` returns ``LEGACY_SCHEMA`` rows (one per player and match of the
    ``overall`` rollup); ``hltv_map_ratings`` returns ``HLTV_SCHEMA`` rows (one per player and map).
    """

    player_strength_history: Callable[[], pa.Table]
    hltv_map_ratings: Callable[[], pa.Table]


def _connect(config: DuelRatingConfig, credentials: DatabaseCredentials) -> psycopg.Connection[Any]:
    location = config.data.team_rankings
    return psycopg.connect(host=location.host, port=location.port, dbname=location.database,
                           user=credentials.user, password=credentials.password,
                           options="-c default_transaction_read_only=on",
                           connect_timeout=DATABASE_CONNECT_TIMEOUT_SECONDS)


def _table(rows: list[tuple[Any, ...]], schema: pa.Schema) -> pa.Table:
    columns = list(zip(*rows)) if rows else [()] * len(schema)
    return pa.table({field.name: pa.array(column, field.type) for field, column in zip(schema, columns)})


def database_comparison_sources(config: DuelRatingConfig, credentials: DatabaseCredentials) -> ComparisonSources:
    """Production sources: read-only queries on the database of ``data.team_rankings``."""
    strength = config.comparison.player_strength
    ratings = config.comparison.hltv_ratings

    def player_strength_history() -> pa.Table:
        query = pg_sql.SQL(
            "SELECT CAST(player_steam_id AS BIGINT), player_name, match_date, "
            "CAST(match_datetime AT TIME ZONE 'UTC' AS TIMESTAMP), CAST(dashboard_rating AS DOUBLE PRECISION), "
            "CAST(conservative_rating AS DOUBLE PRECISION), is_provisional FROM {}.{} "
            "WHERE component = {} AND player_steam_id IS NOT NULL AND match_date IS NOT NULL "
            "AND match_datetime IS NOT NULL").format(
                pg_sql.Identifier(strength.schema), pg_sql.Identifier(strength.relation),
                pg_sql.Literal(LEGACY_COMPONENT))
        with _connect(config, credentials) as connection:
            return _table(connection.execute(query).fetchall(), LEGACY_SCHEMA)

    def hltv_map_ratings() -> pa.Table:
        query = pg_sql.SQL(
            "SELECT p.match_key, p.map_order, p.player_hltv_id, p.team_hltv_id, "
            "CAST(m.match_datetime AS DATE), CAST(p.rating AS DOUBLE PRECISION) "
            "FROM {schema}.{performances} AS p JOIN {schema}.{matches} AS m ON m.match_key = p.match_key "
            "WHERE p.rating_version = {version} AND p.rating IS NOT NULL AND p.player_hltv_id IS NOT NULL "
            "AND p.team_hltv_id IS NOT NULL AND p.map_order IS NOT NULL AND m.match_datetime IS NOT NULL").format(
                schema=pg_sql.Identifier(ratings.schema), performances=pg_sql.Identifier(ratings.performances_table),
                matches=pg_sql.Identifier(ratings.matches_table), version=pg_sql.Literal(HLTV_RATING_VERSION))
        with _connect(config, credentials) as connection:
            return _table(connection.execute(query).fetchall(), HLTV_SCHEMA)

    return ComparisonSources(player_strength_history, hltv_map_ratings)


def epoch_days(column: pa.ChunkedArray | pa.Array) -> Array:
    return np.asarray(pc.cast(column, EPOCH_DAYS_TYPE).to_numpy(zero_copy_only=False), dtype=np.int64)


def last_per_group(group: Array) -> Array:
    """Positions of the last row of every run of equal values in a group-sorted array."""
    if len(group) == 0:
        return np.zeros(0, dtype=np.int64)
    return np.flatnonzero(np.append(group[1:] != group[:-1], True))


# --------------------------------------------------------------------------- HLTV team ranks


class RankLookup:
    """HLTV world rank of a team as of a day: the latest snapshot dated strictly before it."""

    def __init__(self, rankings: pa.Table, limit_day: int):
        table = rankings.filter(pc.and_(pc.is_valid(rankings.column("hltv_world_rank")),
                                        pc.less(pc.cast(rankings.column("snapshot_date"), EPOCH_DAYS_TYPE), limit_day)))
        team = table.column("hltv_team_id").to_numpy().astype(np.int64)
        day = epoch_days(table.column("snapshot_date"))
        rank = table.column("hltv_world_rank").to_numpy().astype(np.int64)
        key = table.column("ranking_key").to_numpy().astype(np.int64)
        if len(day) and (day.max() >= DAY_SPAN or day.min() < 0):
            raise ComparisonError("a ranking snapshot date is outside the supported range")
        order = np.lexsort((key, day, team))  # by team, day, then ranking key: the highest key of a day comes last
        team, day, rank = team[order], day[order], rank[order]
        combined = team * DAY_SPAN + day
        last = last_per_group(combined)
        self._team, self._day, self._rank = team[last], day[last], rank[last]
        self._combined = combined[last]

    def rank_at(self, teams: Array, days: Array) -> Array:
        """Rank of each team on the snapshot before each day; NaN where there is none (or no team)."""
        teams = np.asarray(teams, dtype=np.int64)
        days = np.asarray(days, dtype=np.int64)
        result = np.full(len(teams), np.nan)
        if len(self._team) == 0:
            return result
        position = np.searchsorted(self._combined, teams * DAY_SPAN + days, side="left") - 1
        safe = np.maximum(position, 0)
        found = (position >= 0) & (teams >= 0) & (self._team[safe] == teams)
        result[found] = self._rank[safe][found]
        return result

    def lowest_rank_before(self, day: int) -> int:
        """Largest rank number on any snapshot dated before ``day`` (0 when there is none)."""
        before = self._rank[self._day < day]
        return int(before.max()) if len(before) else 0

    def fill_unranked(self, ranks: Array, day: int) -> Array:
        """``ranks`` with NaN replaced by one place below the lowest rank before ``day``."""
        return np.where(np.isnan(ranks), self.lowest_rank_before(day) + 1.0, ranks)


# --------------------------------------------------------------------------- player_strength_v1


@dataclass(frozen=True)
class LegacySnapshot:
    """The latest ``player_strength_v1`` snapshot of every player with one before ``D``, by SteamID."""

    steam_id: Array
    name: list[str | None]
    dashboard_rating: Array
    conservative_rating: Array
    is_provisional: Array
    last_day: Array


class LegacyHistory:
    """``player_strength_v1`` rating history, queried as of a day."""

    def __init__(self, history: pa.Table, limit_day: int):
        table = history.select(LEGACY_SCHEMA.names).cast(LEGACY_SCHEMA)
        table = table.filter(pc.less(pc.cast(table.column("match_date"), EPOCH_DAYS_TYPE), limit_day))
        steam = table.column("player_steam_id").to_numpy().astype(np.int64)
        moment = pc.cast(table.column("match_datetime"), pa.int64()).to_numpy().astype(np.int64)
        order = np.lexsort((moment, steam))
        table = table.take(pa.array(order))
        self._steam = steam[order]
        self._day = epoch_days(table.column("match_date"))
        self._name = table.column("player_name").to_pylist()
        self._dashboard = table.column("dashboard_rating").to_numpy(zero_copy_only=False).astype(np.float64)
        self._conservative = table.column("conservative_rating").to_numpy(zero_copy_only=False).astype(np.float64)
        self._provisional = np.asarray(table.column("is_provisional").to_pylist(), dtype=bool)

    def snapshot_before(self, day: int) -> LegacySnapshot:
        rows = np.flatnonzero(self._day < day)
        last = rows[last_per_group(self._steam[rows])]
        return LegacySnapshot(self._steam[last], [self._name[i] for i in last], self._dashboard[last],
                              self._conservative[last], self._provisional[last], self._day[last])

    def ranked_before(self, day: int, max_days_since_match: int) -> LegacySnapshot:
        """The legacy leaderboard at ``day``: established players with a snapshot within ``max_days_since_match``.

        Ordered by conservative rating, best first, ties by SteamID (the published ``current_ranked``
        order); the activity rule is the one of the new ranking's eligibility.
        """
        snapshot = self.snapshot_before(day)
        keep = np.flatnonzero(~snapshot.is_provisional & (day - snapshot.last_day <= max_days_since_match))
        order = keep[np.lexsort((snapshot.steam_id[keep], -snapshot.conservative_rating[keep]))]
        return LegacySnapshot(snapshot.steam_id[order], [snapshot.name[i] for i in order],
                              snapshot.dashboard_rating[order], snapshot.conservative_rating[order],
                              snapshot.is_provisional[order], snapshot.last_day[order])


# --------------------------------------------------------------------------- HLTV Rating 3.0


class Hltv3History:
    """HLTV Rating 3.0 per player and map, with the opponent of every row, queried as of a day."""

    def __init__(self, ratings: pa.Table, limit_day: int):
        table = ratings.select(HLTV_SCHEMA.names).cast(HLTV_SCHEMA).drop_null()
        table = table.filter(pc.less(pc.cast(table.column("match_date"), EPOCH_DAYS_TYPE), limit_day))
        match = table.column("match_key").to_numpy().astype(np.int64)
        order_in_match = table.column("map_order").to_numpy().astype(np.int64)
        team = table.column("team_hltv_id").to_numpy().astype(np.int64)
        player = table.column("player_hltv_id").to_numpy().astype(np.int64)
        day = epoch_days(table.column("match_date"))
        rating = table.column("rating").to_numpy().astype(np.float64)
        _, map_id = np.unique(match * 1024 + order_in_match, return_inverse=True)
        low = np.full(map_id.max(initial=-1) + 1, np.iinfo(np.int64).max, dtype=np.int64)
        high = np.full(len(low), -1, dtype=np.int64)
        np.minimum.at(low, map_id, team)
        np.maximum.at(high, map_id, team)
        opponent = np.where(team == low[map_id], high[map_id], low[map_id])
        keep = low[map_id] < high[map_id]  # a map with two distinct teams
        self._player, self._opponent, self._day, self._rating = player[keep], opponent[keep], day[keep], rating[keep]

    def values_before(self, day: int, window_days: int, ranks: RankLookup) -> tuple[Array, Array]:
        """(HLTV ids, weighted rating) of the players with a map in ``[day - window_days, day)``."""
        rows = np.flatnonzero((self._day < day) & (day - self._day <= window_days))
        opponent_rank = ranks.fill_unranked(ranks.rank_at(self._opponent[rows], self._day[rows]), day)
        weight = 1.0 / np.log2(opponent_rank + 1.0)
        players, inverse = np.unique(self._player[rows], return_inverse=True)
        total = np.bincount(inverse, weights=weight, minlength=len(players))
        weighted = np.bincount(inverse, weights=weight * self._rating[rows], minlength=len(players))
        return players, weighted / total


# --------------------------------------------------------------------------- map predictors


class ScorableMaps(Protocol):
    """The columnar maps the evaluation scores (see ``evaluation._Maps``)."""

    @property
    def row_map(self) -> Array: ...

    @property
    def row_player(self) -> Array: ...

    @property
    def row_slot(self) -> Array: ...

    @property
    def team_zero(self) -> Array: ...

    @property
    def team_one(self) -> Array: ...


def team_mean_difference(maps: ScorableMaps, player_values: Array) -> Array:
    """Per scorable map: mean of the five players' values of slot 0 minus that of slot 1."""
    teams = len(maps.team_zero)
    sums = np.bincount(maps.row_map * 2 + maps.row_slot, weights=player_values[maps.row_player], minlength=2 * teams)
    means = sums.reshape(teams, 2) / PLAYERS_PER_SIDE
    return np.asarray(means[:, 0] - means[:, 1])


def _scatter(player_keys: Array, keys: Array, values: Array) -> Array:
    """Value per player (indexed like ``player_keys``, sorted ascending), NaN for players not in ``keys``."""
    result = np.full(len(player_keys), np.nan)
    if len(keys) == 0 or len(player_keys) == 0:
        return result
    position = np.minimum(np.searchsorted(player_keys, keys), len(player_keys) - 1)
    found = player_keys[position] == keys
    result[position[found]] = values[found]
    return result


def _filled(values: Array, pool: Array) -> Array:
    """``values`` with NaN replaced by the mean of ``pool`` (0 when the pool is empty)."""
    mean = float(pool.mean()) if len(pool) else 0.0
    return np.where(np.isnan(values), mean, values)


class ExternalBaselines:
    """The three external map predictors of one evaluation, built once and asked per as-of day.

    ``player_steam`` is the SteamID of every player index (ascending, as the extraction numbers
    them); ``player_hltv`` their HLTV id (``NO_VALUE`` when unknown).
    """

    def __init__(self, config: DuelRatingConfig, player_steam: Array, player_hltv: Array,
                 legacy: LegacyHistory, hltv3: Hltv3History, ranks: RankLookup):
        self._window = config.ranking.map_window_days
        self._steam = np.asarray(player_steam, dtype=np.int64)
        self._hltv = np.asarray(player_hltv, dtype=np.int64)
        self._hltv_order = np.argsort(self._hltv, kind="stable")
        self._legacy, self._hltv3, self.ranks = legacy, hltv3, ranks

    def legacy_values(self, day: int) -> Array:
        snapshot = self._legacy.snapshot_before(day)
        return _filled(_scatter(self._steam, snapshot.steam_id, snapshot.dashboard_rating), snapshot.dashboard_rating)

    def hltv3_values(self, day: int) -> Array:
        players, values = self._hltv3.values_before(day, self._window, self.ranks)
        sorted_ids = self._hltv[self._hltv_order]
        by_sorted = _scatter(sorted_ids, players, values)
        result = np.full(len(self._hltv), np.nan)
        result[self._hltv_order] = by_sorted
        result[self._hltv == NO_VALUE] = np.nan
        return _filled(result, values)

    def map_scores(self, maps: ScorableMaps, day: int) -> dict[str, Array]:
        """Score of every scorable map for each baseline, using only what dates before ``day``."""
        rank_zero = self.ranks.fill_unranked(self.ranks.rank_at(maps.team_zero, np.full(len(maps.team_zero), day)), day)
        rank_one = self.ranks.fill_unranked(self.ranks.rank_at(maps.team_one, np.full(len(maps.team_one), day)), day)
        return {
            LEGACY_BASELINE: team_mean_difference(maps, self.legacy_values(day)),
            RANK_BASELINE: np.sign(rank_one - rank_zero),
            HLTV_BASELINE: team_mean_difference(maps, self.hltv3_values(day)),
        }
