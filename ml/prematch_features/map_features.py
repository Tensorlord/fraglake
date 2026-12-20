"""Pre-match features of fixtures (match level) and of (fixture, map) rows (map level), as of a day.

Every fixture row carries ``as_of``, the day D its features are computed for (its own day for a history row, the
job's day for a scheduled match). Nothing dated on or after D enters a feature: history goes through
``prematch_features.asof_join`` (strictly earlier calendar days; same-day rows never see each other), ratings and
duel strengths are those "as of D" (fits on data before D), rank snapshots follow ``rank_snapshot``. Two matches of
one team on one day therefore get the same team values. Map rows are keyed by ``(hltv_match_id, as_of, map_name)``;
map order is never a join key.

Formulas (port of the research ``features.py``, ``assemble.py``, ``exp03_stack.py``, ``exp07_series_marg.py``;
``team1 - team2`` differences unless stated; ``s`` is a side, 1 or 2):

Team values (per side, as of D)
  ``rating_s, var_s, n_eff_s``  Bradley-Terry rating of fit day D (``team_ratings.bt_rating_history``); missing
                                when the team has no game with a known winner before D.
  ``offset_s(m)``               BT team x map offset of fit day D for map m when m is one of ``offset_maps`` and the
                                pair played before D, else 0.
  ``elo_s``, ``elo_offset_s(m)``  Elo state as of D; the offset of the map's rating label (``OTHER_MAP`` for maps
                                outside ``offset_maps``), 0 for a pair without a map.
  ``rank_s, points_s``          world rank and points of the snapshot ``rank_snapshot`` picks; missing = unranked.
  ``lineup_s``                  expected lineup: the players of the first map (lowest map order of the match) of the
                                team's most recent match on a day before D (``player_maps``); missing when that
                                match has no player rows or the team has no earlier match.
  ``roster_differs_s``          the HLTV roster of D (``rosters`` rows with ``start_date < D`` and no ``end_date``
                                before D) differs from ``lineup_s`` as a set; missing when either is unknown.
  ``duel_mean_s, duel_max_s``   mean and max over ``lineup_s`` of the player's duel strength from the strength
                                history's latest as-of date on or before D; a player without a strength that day
                                (not rated, or no SteamID) counts as the date's ``unranked_strength``. A player
                                with several SteamIDs uses his first row of ``identities`` (the frame's order is
                                the priority, see ``sources``). Missing when ``lineup_s`` is missing or D precedes
                                the first as-of date.
  ``strength_players_s``        players of ``lineup_s`` with a strength of their own that day (rated, with a
                                SteamID); 0 when ``lineup_s`` is missing or D precedes the first as-of date. Input
                                of the sufficiency rule and of the missing-share gate of ``match_winner_model``.
  ``mapn_s(m)``                 maps of m with a known winner the team played before D.
  ``mapwr_s(m)``                ``(wins + map_win_prior_wins) / (mapn + map_win_prior_maps)``  (research 2 / 4).
  ``banshare_s(m)``, ``pickshare_s(m)``  ``(c + veto_share_prior_count) / (total + veto_share_prior_total)``
                                (research 0.5 / 3): c = the team's REMOVED (ban) or PICKED (pick) actions on m in
                                matches before D, total = all its REMOVED and PICKED actions before D.

Match level (one row per fixture)
  ``bt = rating_1 - rating_2``; ``bt_var = var_1 + var_2``; ``elo = elo_1 - elo_2``;
  ``lrd = log(rank_2*) - log(rank_1*)`` with ``rank*`` = rank, or ``unranked_rank`` (research 400) when unranked;
  ``unr = unranked_2 - unranked_1`` (1/0 indicators, the spec's ``team_unranked`` flags per side);
  ``duel_mean``, ``duel_max`` differences (missing when either side is); ``duel_mean_na`` and ``duel_max_na`` =
  ``missing_1 - missing_2`` of the side values.

Map level (one row per (fixture, map))
  ``bt_map = (rating_1 + offset_1(m)) - (rating_2 + offset_2(m))``; ``elo_map = (elo_1 + elo_offset_1(m)) -
  (elo_2 + elo_offset_2(m))``; ``mapn = log1p(mapn_1) - log1p(mapn_2)``; ``mapwr``, ``banshare``, ``pickshare``
  differences; ``x_var = bt_map * bt_var * X_VAR_SCALE`` (10); the match-level columns repeated.

Active pool as of D: maps with a share of at least ``active_pool_min_share`` (0.05) of all veto actions (every
action type, maps named) of matches dated in ``[D - active_pool_window_days, D)`` (30 days).

The research ``prep`` step (``duel_mean``/``duel_max`` missing -> 0 for training, ``bt_map`` missing -> 0) is not
applied here: a missing value means "no data" and the model's input step decides. Rows with a team unrated as of D
(``bt`` missing) are the spec's ``insufficient_team_history`` and are neither trained on nor scored.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Protocol

import numpy as np
import pandas as pd

from team_rating import EloHistory, RatingHistory

from .asof_join import asof_join
from .sources import ranks_as_of
from .team_ratings import map_label

__all__ = ["FeatureInputs", "FeatureSettings", "FeatureTables", "StrengthSource", "X_VAR_SCALE", "active_pool",
           "build_features", "expected_lineups", "played_map_rows", "pool_map_rows"]

# Scale of the rating-uncertainty interaction (research constant). The model standardises every column by its
# training standard deviation, so the value does not change a prediction.
X_VAR_SCALE = 10.0
BAN_ACTION = "REMOVED"
PICK_ACTION = "PICKED"
FIXTURE_KEY = ("hltv_match_id", "as_of")

_ROW = "__row__"


class StrengthSource(Protocol):
    """Duel strengths by day (``player_duel_rating.strength_history.StrengthHistory`` satisfies it)."""

    def strengths(self, steam_ids: Sequence[int], day: date): ...


@dataclass(frozen=True)
class FeatureSettings:
    """Feature settings (configuration values; no defaults)."""

    rank_snapshot: str
    unranked_rank: float
    map_win_prior_wins: float
    map_win_prior_maps: float
    veto_share_prior_count: float
    veto_share_prior_total: float
    active_pool_min_share: float
    active_pool_window_days: int
    offset_maps: tuple[str, ...]


@dataclass(frozen=True)
class FeatureInputs:
    """History the features read: source frames (``sources``), map results (``map_results``), rating histories
    fitted for (at least) every ``as_of`` day, and the duel strengths."""

    matches: pd.DataFrame
    vetoes: pd.DataFrame
    rankings: pd.DataFrame
    player_maps: pd.DataFrame
    identities: pd.DataFrame
    rosters: pd.DataFrame
    results: pd.DataFrame
    ratings: RatingHistory
    elo: EloHistory
    strengths: StrengthSource


@dataclass(frozen=True)
class FeatureTables:
    """``match``: one row per fixture (input order); ``map``: one row per requested (fixture, map) (input order)."""

    match: pd.DataFrame
    map: pd.DataFrame


# --------------------------------------------------------------------------- helpers


def _days(values: pd.Series) -> pd.Series:
    return pd.to_datetime(values).dt.normalize().astype("datetime64[ns]")


def _asof(left: pd.DataFrame, right: pd.DataFrame, *, by: list[str], features: list[str]) -> pd.DataFrame:
    """``asof_join`` of ``left`` (columns ``by`` + ``as_of``) against ``right`` (``by`` + ``day``,
    ``start_time``, ``match_key`` + features); returns ``features`` aligned with ``left``'s rows."""
    query = left[by].copy()
    query["day"] = left["as_of"].to_numpy()
    query["start_time"] = query["day"]
    query["match_key"] = np.arange(len(query))
    joined = asof_join(query, right, by=by, feature_columns=features, day_column="day", time_column="start_time",
                       key_column="match_key")
    return joined.sort_values("match_key", kind="stable").reset_index(drop=True)[features]


def _daily_cumulative(frame: pd.DataFrame, by: list[str], value_columns: dict[str, str]) -> pd.DataFrame:
    """Per ``by`` entity and day: running totals (through that day) of ``value_columns`` (name -> source column),
    as right side rows of ``_asof`` (time and key = the day)."""
    daily = frame.groupby([*by, "day"], sort=True).agg(**{k: (v, "sum") for k, v in value_columns.items()})
    daily = daily.reset_index()
    for name in value_columns:
        daily[name] = daily.groupby(by, sort=False)[name].cumsum()
    daily["start_time"] = daily["day"]
    daily["match_key"] = daily["day"].astype("int64")
    return daily


def _team_rows(fixtures: pd.DataFrame) -> pd.DataFrame:
    """Distinct (team, as_of) pairs of both sides with a known team id."""
    parts = [fixtures[[f"team{s}_hltv_id", "as_of"]].rename(columns={f"team{s}_hltv_id": "team"}) for s in (1, 2)]
    teams = pd.concat(parts, ignore_index=True).dropna(subset=["team"]).drop_duplicates()
    teams["team"] = teams.team.astype("int64")
    return teams.sort_values(["as_of", "team"], kind="stable", ignore_index=True)


def _side(values: pd.DataFrame, fixtures: pd.DataFrame, side: int, columns: list[str],
          keys: tuple[str, ...] = ("team", "as_of")) -> pd.DataFrame:
    """Team values of one side joined back onto ``fixtures`` (or map rows) by (team id, as_of [, map])."""
    left = fixtures[[f"team{side}_hltv_id", *[k for k in keys if k != "team"]]].rename(
        columns={f"team{side}_hltv_id": "team"})
    left["team"] = left.team.astype("Float64").astype("float64")
    right = values[[*keys, *columns]].copy()
    right["team"] = right.team.astype("float64")
    joined = left.merge(right, on=list(keys), how="left", validate="many_to_one")
    return joined[columns].reset_index(drop=True)


# --------------------------------------------------------------------------- lineups and strengths


def _match_lineups(player_maps: pd.DataFrame) -> pd.DataFrame:
    """Players of the first map (lowest map order of the match, both teams) per (match, team), sorted ids."""
    first = player_maps.groupby("match_key").map_order.transform("min")
    rows = player_maps[player_maps.map_order == first]
    lineups = rows.groupby(["match_key", "team_hltv_id"]).player_hltv_id.apply(
        lambda ids: tuple(sorted(int(p) for p in ids.unique())))
    return lineups.rename("lineup").reset_index().rename(columns={"team_hltv_id": "team"})


def expected_lineups(matches: pd.DataFrame, player_maps: pd.DataFrame, query: pd.DataFrame) -> pd.Series:
    """Expected lineup (sorted tuple of HLTV player ids, or None) of each ``query`` row (``team``, ``as_of``)."""
    sides = [matches[["match_key", "day", "start_time", f"team{s}_hltv_id"]].rename(
        columns={f"team{s}_hltv_id": "team"}) for s in (1, 2)]
    history = pd.concat(sides, ignore_index=True).dropna(subset=["team"])
    history["team"] = history.team.astype("int64")
    history = history.merge(_match_lineups(player_maps), on=["match_key", "team"], how="left")
    history = history.drop_duplicates(["team", "match_key"])
    found = _asof(query, history, by=["team"], features=["lineup"])["lineup"]
    return found.map(lambda v: v if isinstance(v, tuple) else None)


def _roster_differs(rosters: pd.DataFrame, query: pd.DataFrame, lineups: pd.Series) -> pd.Series:
    out = []
    by_team = {team: rows for team, rows in rosters.groupby("hltv_team_id")}
    for team, as_of, lineup in zip(query.team, query.as_of, lineups):
        rows = by_team.get(team)
        if lineup is None or rows is None:
            out.append(pd.NA)
            continue
        active = rows[(rows.start_date < as_of) & (rows.end_date.isna() | (rows.end_date >= as_of))]
        roster = set(active.hltv_player_id.astype(int))
        out.append(pd.NA if not roster else roster != set(lineup))
    return pd.Series(out, dtype="boolean")


def _lineup_strengths(query: pd.DataFrame, lineups: pd.Series, identities: pd.DataFrame,
                      strengths: StrengthSource) -> pd.DataFrame:
    # A player with several SteamIDs uses his first identity row (the frame's order is the priority, see sources).
    steam_of = identities.drop_duplicates("hltv_player_id").set_index("hltv_player_id").steam_id_64.to_dict()
    mean = np.full(len(query), np.nan)
    best = np.full(len(query), np.nan)
    rated = np.zeros(len(query), dtype="int64")
    rows_by_day: dict[pd.Timestamp, list[int]] = {}
    for position, (as_of, lineup) in enumerate(zip(query.as_of, lineups)):
        if lineup is not None:
            rows_by_day.setdefault(pd.Timestamp(as_of), []).append(position)
    for day, positions in rows_by_day.items():
        players = sorted({p for i in positions for p in lineups.iloc[i]})
        ids = sorted({int(steam_of[p]) for p in players if p in steam_of})
        answer = strengths.strengths(ids, day.date())
        if answer is None:
            continue
        seen = {p.steam_id: p.strength for p in answer.players if p.seen}
        for i in positions:
            values = np.array([seen.get(steam_of.get(p), answer.unseen_strength) for p in lineups.iloc[i]],
                              dtype=float)
            mean[i] = values.mean()
            best[i] = values.max()
            rated[i] = sum(steam_of.get(p) in seen for p in lineups.iloc[i])
    return pd.DataFrame({"duel_mean": mean, "duel_max": best, "strength_players": rated})


# --------------------------------------------------------------------------- map history and vetoes


def _team_map_history(results: pd.DataFrame, query: pd.DataFrame, settings: FeatureSettings) -> pd.DataFrame:
    sides = []
    for s, won in ((1, results.map_won), (2, 1.0 - results.map_won)):
        part = results[[f"team{s}_hltv_id", "map_name", "day"]].rename(columns={f"team{s}_hltv_id": "team"})
        part["won"] = won.to_numpy()
        part["played"] = 1.0
        sides.append(part)
    long = pd.concat(sides, ignore_index=True).dropna(subset=["won", "team"])
    long["team"] = long.team.astype("int64")
    right = _daily_cumulative(long, ["team", "map_name"], {"maps": "played", "wins": "won"})
    found = _asof(query, right, by=["team", "map_name"], features=["maps", "wins"]).fillna(0.0)
    return pd.DataFrame({"mapn": found.maps.to_numpy(),
                         "mapwr": ((found.wins + settings.map_win_prior_wins)
                                   / (found.maps + settings.map_win_prior_maps)).to_numpy()})


def _veto_shares(matches: pd.DataFrame, vetoes: pd.DataFrame, query: pd.DataFrame,
                 settings: FeatureSettings) -> pd.DataFrame:
    acts = vetoes[vetoes.action_type.isin([BAN_ACTION, PICK_ACTION])].merge(
        matches[["match_key", "day"]], on="match_key")
    acts = acts.rename(columns={"hltv_team_id": "team"})
    acts["one"] = 1.0
    totals = _daily_cumulative(acts, ["team"], {"total": "one"})
    total = _asof(query[["team", "as_of"]], totals, by=["team"], features=["total"])["total"].fillna(0.0)
    out = {}
    for action, name in ((BAN_ACTION, "banshare"), (PICK_ACTION, "pickshare")):
        counts = _daily_cumulative(acts[acts.action_type == action].dropna(subset=["map_name"]),
                                   ["team", "map_name"], {"count": "one"})
        count = _asof(query, counts, by=["team", "map_name"], features=["count"])["count"].fillna(0.0)
        out[name] = ((count + settings.veto_share_prior_count)
                     / (total + settings.veto_share_prior_total)).to_numpy()
    return pd.DataFrame(out)


def active_pool(matches: pd.DataFrame, vetoes: pd.DataFrame, days: Sequence, *, min_share: float,
                window_days: int) -> pd.DataFrame:
    """Active map pool of each day: ``as_of``, ``map_name``, ``share``; rows of a day by share descending, then
    name. A day without veto actions in its window has no rows."""
    acts = vetoes.dropna(subset=["map_name"]).merge(matches[["match_key", "day"]], on="match_key")
    action_days = acts.day.to_numpy()
    rows = []
    for day in sorted({pd.Timestamp(d).normalize() for d in days}):
        start = day - pd.Timedelta(days=window_days)
        window = acts.map_name[(action_days < day.to_datetime64()) & (action_days >= start.to_datetime64())]
        if window.empty:
            continue
        counts = window.value_counts()
        shares = counts / counts.sum()
        for name, share in shares.items():
            if share >= min_share:
                rows.append((day, name, float(share)))
    pool = pd.DataFrame(rows, columns=["as_of", "map_name", "share"])
    pool["as_of"] = pool.as_of.astype("datetime64[ns]")
    pool["_order"] = -pool.share
    return pool.sort_values(["as_of", "_order", "map_name"], kind="stable", ignore_index=True).drop(columns="_order")


def pool_map_rows(fixtures: pd.DataFrame, pool: pd.DataFrame) -> pd.DataFrame:
    """(fixture, map) rows of every map of the fixture's active pool as of its ``as_of`` (pool order)."""
    rows = fixtures[list(FIXTURE_KEY)].merge(pool[["as_of", "map_name"]], on="as_of", how="inner", sort=False)
    return rows.reset_index(drop=True)


def played_map_rows(fixtures: pd.DataFrame, results: pd.DataFrame) -> pd.DataFrame:
    """(fixture, map) rows of the maps actually played in each fixture (``map_results``), in played order."""
    rows = fixtures[list(FIXTURE_KEY)].merge(results[["hltv_match_id", "map_order", "map_name"]],
                                             on="hltv_match_id", how="inner", sort=False)
    return rows.drop(columns="map_order").reset_index(drop=True)


# --------------------------------------------------------------------------- assembly


def _rating_values(ratings: RatingHistory, elo: EloHistory) -> pd.DataFrame:
    bt = ratings.ratings.rename(columns={"day": "as_of", "rating": "bt_rating", "var": "bt_var_team",
                                         "n_eff": "n_eff"})[["as_of", "team", "bt_rating", "bt_var_team", "n_eff"]]
    el = elo.ratings.rename(columns={"day": "as_of", "rating": "elo_rating"})[["as_of", "team", "elo_rating"]]
    values = bt.merge(el, on=["as_of", "team"], how="outer")
    values["as_of"] = _days(values.as_of)
    return values


def build_features(fixtures: pd.DataFrame, map_rows: pd.DataFrame, inputs: FeatureInputs,
                   settings: FeatureSettings) -> FeatureTables:
    """Match-level features of ``fixtures`` and map-level features of ``map_rows``.

    fixtures: ``sources.FIXTURE_COLUMNS`` (at least ``hltv_match_id``, ``team1_hltv_id``, ``team2_hltv_id``,
        ``best_of``) plus ``as_of`` (day; not after the fixture's day). ``(hltv_match_id, as_of)`` identifies a row.
    map_rows: ``hltv_match_id``, ``as_of``, ``map_name`` of fixtures in ``fixtures`` (``pool_map_rows``,
        ``played_map_rows`` or both, deduplicated by the caller).
    The rating histories must cover every ``as_of`` day; a day missing from them leaves its ratings missing.
    """
    fixtures = fixtures.reset_index(drop=True).copy()
    fixtures["as_of"] = _days(fixtures.as_of)
    if fixtures.duplicated(list(FIXTURE_KEY)).any():
        raise ValueError("fixtures has a repeated (hltv_match_id, as_of)")
    if "day" in fixtures and (fixtures.as_of > fixtures.day).any():
        raise ValueError("a fixture's as_of is after its day")

    # --- team values per (team, as_of)
    teams = _team_rows(fixtures)
    teams = teams.merge(_rating_values(inputs.ratings, inputs.elo), on=["as_of", "team"], how="left")
    ranks = ranks_as_of(inputs.rankings, teams.as_of, teams.team, settings.rank_snapshot)
    teams["rank"] = ranks["rank"].to_numpy()
    teams["points"] = ranks["points"].to_numpy()
    lineups = expected_lineups(inputs.matches, inputs.player_maps, teams)
    teams["lineup"] = lineups.to_numpy()
    teams["roster_differs"] = _roster_differs(inputs.rosters, teams, lineups).to_numpy()
    duel = _lineup_strengths(teams, lineups, inputs.identities, inputs.strengths)
    teams["duel_mean"] = duel.duel_mean.to_numpy()
    teams["duel_max"] = duel.duel_max.to_numpy()
    teams["strength_players"] = duel.strength_players.to_numpy()

    # --- match level
    columns = ["bt_rating", "bt_var_team", "n_eff", "elo_rating", "rank", "points", "lineup", "roster_differs",
               "duel_mean", "duel_max", "strength_players"]
    side = {s: _side(teams, fixtures, s, columns) for s in (1, 2)}
    match = fixtures.copy()
    for s in (1, 2):
        v = side[s]
        match[f"rating{s}"] = v.bt_rating.to_numpy()
        match[f"var{s}"] = v.bt_var_team.to_numpy()
        match[f"n_eff{s}"] = v.n_eff.to_numpy()
        match[f"elo{s}"] = v.elo_rating.to_numpy()
        match[f"rank{s}"] = v["rank"].to_numpy()
        match[f"points{s}"] = v.points.to_numpy()
        match[f"unranked{s}"] = v["rank"].isna().astype("int64").to_numpy()
        match[f"lineup{s}"] = v.lineup.to_numpy()
        match[f"roster_differs{s}"] = v.roster_differs.astype("boolean").to_numpy()
        match[f"duel_mean{s}"] = v.duel_mean.to_numpy()
        match[f"duel_max{s}"] = v.duel_max.to_numpy()
        match[f"strength_players{s}"] = v.strength_players.fillna(0).astype("int64").to_numpy()
    match["bt"] = match.rating1 - match.rating2
    match["bt_var"] = match.var1 + match.var2
    match["elo"] = match.elo1 - match.elo2
    rank1 = match.rank1.fillna(settings.unranked_rank)
    rank2 = match.rank2.fillna(settings.unranked_rank)
    match["lrd"] = np.log(rank2) - np.log(rank1)
    match["unr"] = match.unranked2 - match.unranked1
    for c in ("duel_mean", "duel_max"):
        match[c] = match[f"{c}1"] - match[f"{c}2"]
        match[f"{c}_na"] = match[f"{c}1"].isna().astype("int64") - match[f"{c}2"].isna().astype("int64")

    # --- map level
    rows = map_rows.reset_index(drop=True)[["hltv_match_id", "as_of", "map_name"]].copy()
    rows["as_of"] = _days(rows.as_of)
    if rows.duplicated().any():
        raise ValueError("map_rows has a repeated (hltv_match_id, as_of, map_name)")
    carried = ["team1_hltv_id", "team2_hltv_id", "best_of", "bt", "bt_var", "elo", "lrd", "unr", "duel_mean",
               "duel_max", "duel_mean_na", "duel_max_na", "rating1", "rating2", "elo1", "elo2"]
    maps = rows.merge(match[[*FIXTURE_KEY, *carried]], on=list(FIXTURE_KEY), how="left", validate="many_to_one",
                      indicator=True)
    if (maps.pop("_merge") != "both").any():
        raise ValueError("map_rows holds a (hltv_match_id, as_of) that is not a fixture")
    map_teams = []
    for s in (1, 2):
        part = maps[[f"team{s}_hltv_id", "as_of", "map_name"]].rename(columns={f"team{s}_hltv_id": "team"})
        map_teams.append(part)
    team_maps = pd.concat(map_teams, ignore_index=True).dropna(subset=["team"]).drop_duplicates()
    team_maps["team"] = team_maps.team.astype("int64")
    team_maps = team_maps.sort_values(["as_of", "team", "map_name"], kind="stable", ignore_index=True)
    history = _team_map_history(inputs.results, team_maps, settings)
    vetoes = _veto_shares(inputs.matches, inputs.vetoes, team_maps, settings)
    team_maps = pd.concat([team_maps, history, vetoes], axis=1)
    offsets = inputs.ratings.offsets.rename(columns={"day": "as_of", "map": "map_name", "offset": "bt_offset"})
    offsets = offsets[offsets.map_name.isin(settings.offset_maps)]
    offsets = offsets.assign(as_of=_days(offsets.as_of))[["as_of", "team", "map_name", "bt_offset"]]
    team_maps = team_maps.merge(offsets, on=["as_of", "team", "map_name"], how="left")
    team_maps["label"] = map_label(team_maps.map_name, settings.offset_maps).to_numpy()
    elo_offsets = inputs.elo.offsets.rename(columns={"day": "as_of", "map": "label", "offset": "elo_offset"})
    elo_offsets = elo_offsets.assign(as_of=_days(elo_offsets.as_of))[["as_of", "team", "label", "elo_offset"]]
    team_maps = team_maps.merge(elo_offsets, on=["as_of", "team", "label"], how="left")
    team_maps[["bt_offset", "elo_offset"]] = team_maps[["bt_offset", "elo_offset"]].fillna(0.0)

    keys = ("team", "as_of", "map_name")
    values = ["mapn", "mapwr", "banshare", "pickshare", "bt_offset", "elo_offset"]
    per = {s: _side(team_maps, maps, s, values, keys) for s in (1, 2)}
    maps["bt_map"] = (maps.rating1 + per[1].bt_offset) - (maps.rating2 + per[2].bt_offset)
    maps["elo_map"] = (maps.elo1 + per[1].elo_offset) - (maps.elo2 + per[2].elo_offset)
    maps["mapn"] = np.log1p(per[1].mapn) - np.log1p(per[2].mapn)
    for c in ("mapwr", "banshare", "pickshare"):
        maps[c] = per[1][c] - per[2][c]
    maps["x_var"] = maps.bt_map * maps.bt_var * X_VAR_SCALE
    maps = maps.drop(columns=["rating1", "rating2", "elo1", "elo2"])
    return FeatureTables(match=match, map=maps)
