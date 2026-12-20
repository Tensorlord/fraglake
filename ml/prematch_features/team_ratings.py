"""Team ratings as of days from played maps: the inputs ``team_rating`` needs, built by the research recipe.

Bradley-Terry with team x map offsets (``team_rating.fit_history_with_offsets``):

- one game per played map whose winner is known (``map_results.map_won``); rounds are the demo's final rounds, else
  pseudo-rounds ``win_pseudo_rounds : loss_pseudo_rounds`` for the winner (research 13 : 9);
- map label: the map name when it is one of ``offset_maps``, else ``OTHER_MAP`` (all other maps share one label);
- prior mean covariates of a team on fit day D: ``[log(rank), unranked]`` with the rank of the snapshot chosen by
  ``rank_snapshot`` (``sources.rank_snapshot_index``); an unranked team has ``log(rank)`` 0 and ``unranked`` 1.

Elo (``team_rating.elo_history``): one row per played map (a match without maps gives one result-less row so its
teams enter the state), ordered within a day by ``(start_time, hltv_match_id, map_order)`` like the research
pass; ``rank_a``/``rank_b`` are the teams' ranks on the match day by the same snapshot rule; map label as above;
margin of victory only on demo maps.

Fit days are the as-of days asked for; the rating of day D uses maps of days before D only (``team_rating``'s rule).
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

import numpy as np
import pandas as pd

from team_rating import EloHistory, RatingHistory, elo_history, fit_history_with_offsets

from .sources import ranks_as_of

__all__ = ["OTHER_MAP", "EloSettings", "RatingSettings", "bt_rating_history", "elo_games", "elo_rating_history",
           "map_label", "rating_games"]

# Label shared by every map outside ``offset_maps``; no map name equals it (map names are lower-case words).
OTHER_MAP = "<other>"


@dataclass(frozen=True)
class RatingSettings:
    """Bradley-Terry settings (configuration values; no defaults)."""

    half_life: float
    ridge: float
    lam_map: float
    win_pseudo_rounds: float
    loss_pseudo_rounds: float
    offset_maps: tuple[str, ...]
    rank_snapshot: str


@dataclass(frozen=True)
class EloSettings:
    """Elo settings (configuration values; see ``team_rating.elo``)."""

    k: float
    k_map: float
    map_shrink: float
    init_slope: float
    init_unranked: float
    rank_ref: float
    mov: float
    new_team_k_boost: float
    k_new_n: float
    offset_maps: tuple[str, ...]
    rank_snapshot: str


def map_label(map_names: pd.Series, offset_maps: Iterable[str]) -> pd.Series:
    """The rating's map label of each map name: the name if listed in ``offset_maps``, else ``OTHER_MAP``."""
    listed = set(offset_maps)
    return map_names.map(lambda name: name if name in listed else OTHER_MAP)


def rating_games(results: pd.DataFrame, settings: RatingSettings) -> pd.DataFrame:
    """Games for ``fit_history_with_offsets`` (``day, team_a, team_b, rounds_a, rounds_b, map``) from map results."""
    known = results[results.map_won.notna() & results.team1_hltv_id.notna() & results.team2_hltv_id.notna()]
    demo = known.rounds1.notna().to_numpy()
    won = (known.map_won == 1).to_numpy()
    rounds_a = np.where(demo, known.rounds1, np.where(won, settings.win_pseudo_rounds, settings.loss_pseudo_rounds))
    rounds_b = np.where(demo, known.rounds2, np.where(won, settings.loss_pseudo_rounds, settings.win_pseudo_rounds))
    return pd.DataFrame({"day": known.day.to_numpy(), "team_a": known.team1_hltv_id.astype("int64").to_numpy(),
                         "team_b": known.team2_hltv_id.astype("int64").to_numpy(),
                         "rounds_a": rounds_a.astype(float), "rounds_b": rounds_b.astype(float),
                         "map": map_label(known.map_name, settings.offset_maps).to_numpy()})


def bt_rating_history(results: pd.DataFrame, rankings: pd.DataFrame, days: Iterable,
                      settings: RatingSettings) -> RatingHistory:
    """Ratings and map offsets as of each of ``days`` (``team_rating.RatingHistory``)."""

    def prior(day: pd.Timestamp, teams: np.ndarray) -> np.ndarray:
        ranks = ranks_as_of(rankings, np.repeat(np.datetime64(day, "ns"), len(teams)), teams,
                            settings.rank_snapshot)["rank"].to_numpy()
        unranked = np.isnan(ranks)
        return np.column_stack([np.where(unranked, 0.0, np.log(np.where(unranked, 1.0, ranks))),
                                unranked.astype(float)])

    return fit_history_with_offsets(rating_games(results, settings), days, half_life=settings.half_life,
                                    ridge=settings.ridge, lam_map=settings.lam_map, prior_features=prior)


def elo_games(matches: pd.DataFrame, results: pd.DataFrame, rankings: pd.DataFrame,
              settings: EloSettings) -> pd.DataFrame:
    """Rows for ``team_rating.elo_history`` (``ELO_GAMES_COLUMNS``) from matches and their map results."""
    rated = results[results.team1_hltv_id.notna() & results.team2_hltv_id.notna()]
    rows = pd.DataFrame({"hltv_match_id": rated.hltv_match_id.to_numpy(), "day": rated.day.to_numpy(),
                         "start_time": rated.start_time.to_numpy(), "map_number": rated.map_order.to_numpy(),
                         "team_a": rated.team1_hltv_id.astype("int64").to_numpy(),
                         "team_b": rated.team2_hltv_id.astype("int64").to_numpy(),
                         "map": map_label(rated.map_name, settings.offset_maps).to_numpy(),
                         "won_a": rated.map_won.to_numpy(float), "rounds_a": rated.rounds1.to_numpy(float),
                         "rounds_b": rated.rounds2.to_numpy(float)})
    no_maps = matches[(matches.maps.map(len) == 0) & matches.team1_hltv_id.notna() & matches.team2_hltv_id.notna()]
    if len(no_maps):
        rows = pd.concat([rows, pd.DataFrame({
            "hltv_match_id": no_maps.hltv_match_id.to_numpy(), "day": no_maps.day.to_numpy(),
            "start_time": no_maps.start_time.to_numpy(), "map_number": 0,
            "team_a": no_maps.team1_hltv_id.astype("int64").to_numpy(),
            "team_b": no_maps.team2_hltv_id.astype("int64").to_numpy(), "map": OTHER_MAP,
            "won_a": np.nan, "rounds_a": np.nan, "rounds_b": np.nan})], ignore_index=True)
    # The research pass orders the matches of one day by (start time, HLTV match id): that id is the order key.
    rows["match_key"] = rows.hltv_match_id
    for side in ("a", "b"):
        rows[f"rank_{side}"] = ranks_as_of(rankings, rows.day, rows[f"team_{side}"], settings.rank_snapshot)["rank"]
    return rows.drop(columns="hltv_match_id")


def elo_rating_history(matches: pd.DataFrame, results: pd.DataFrame, rankings: pd.DataFrame, days: Iterable,
                       settings: EloSettings) -> EloHistory:
    """Elo ratings and map offsets as of each of ``days`` (``team_rating.EloHistory``)."""
    return elo_history(elo_games(matches, results, rankings, settings), days, k=settings.k, k_map=settings.k_map,
                       map_shrink=settings.map_shrink, init_slope=settings.init_slope,
                       init_unranked=settings.init_unranked, rank_ref=settings.rank_ref, mov=settings.mov,
                       new_team_k_boost=settings.new_team_k_boost, k_new_n=settings.k_new_n)
