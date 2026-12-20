"""Model inputs of fixtures as of their days: ratings, pre-match features, sufficiency, outcomes.

``build_design`` turns source frames and fixtures (each with its ``as_of`` day and whether it was played) into:

- ``match``: one row per fixture: the fixture fields, the match-level features of ``prematch_features.map_features``
  (``duel_mean``/``duel_max`` filled with 0 where missing, the research ``prep`` step; ``duel_mean_na`` keeps
  the information), ``reason_series`` and ``reason_map`` (``sufficiency``; ``None`` = predicted), ``played`` and
  ``team1_won`` (1.0, 0.0, missing; the series winner of a played match);
- ``map``: one row per (fixture, map) for every map of the fixture's active pool as of its day and every map played
  in it: the map-level features (same fill), ``in_active_pool``, ``played``, ``team1_won`` (map winner of a
  played map, missing when unknown), ``winner_from_demo``, ``reason_map``;
- ``ratings``: the Bradley-Terry history of the as-of days (published as the rating history).

Ratings and Elo are fitted for exactly the as-of days of the fixtures, each on data before its day. A missing
``bt``/``bt_map`` (team without a rating) is not filled: such a row fails the sufficiency rule
(``insufficient_team_history``) and is neither trained on nor scored.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

import numpy as np
import pandas as pd

from prematch_features.map_features import (FeatureInputs, FeatureSettings, StrengthSource, active_pool,
                                            build_features, played_map_rows, pool_map_rows)
from prematch_features.map_results import map_results
from prematch_features.sources import SourceFrames
from prematch_features.team_ratings import EloSettings, RatingSettings, bt_rating_history, elo_rating_history
from team_rating import RatingHistory

from .sufficiency import SufficiencyThresholds, fixture_reasons

FILLED_WITH_ZERO = ("duel_mean", "duel_max")  # research prep: a missing duel value enters the model as 0
MAP_KEY = ["hltv_match_id", "as_of", "map_name"]
FIXTURE_KEY = ["hltv_match_id", "as_of"]


@dataclass(frozen=True)
class DesignSettings:
    rating: RatingSettings
    elo: EloSettings
    features: FeatureSettings
    sufficiency: SufficiencyThresholds


@dataclass(frozen=True)
class Design:
    match: pd.DataFrame
    map: pd.DataFrame
    ratings: RatingHistory


def build_design(frames: SourceFrames, fixtures: pd.DataFrame, strengths: StrengthSource,
                 settings: DesignSettings, rating_days: Iterable = ()) -> Design:
    """``fixtures``: ``sources.FIXTURE_COLUMNS`` plus ``as_of`` (day) and ``played`` (bool). A played fixture must be
    a match of ``frames.matches``; its outcome and played maps come from there. ``rating_days`` adds days to the
    rating history beyond the fixtures' as-of days."""
    fixtures = fixtures.reset_index(drop=True).copy()
    fixtures["as_of"] = pd.to_datetime(fixtures.as_of).dt.normalize().astype("datetime64[ns]")
    fixtures["played"] = fixtures.played.astype(bool)
    results = map_results(frames.matches, frames.map_outcomes)
    days = sorted(fixtures.as_of.unique())
    rated_days = sorted({pd.Timestamp(d).normalize() for d in [*days, *rating_days]})
    ratings = bt_rating_history(results, frames.rankings, rated_days, settings.rating)
    elo = elo_rating_history(frames.matches, results, frames.rankings, days, settings.elo)
    pool = active_pool(frames.matches, frames.vetoes, days, min_share=settings.features.active_pool_min_share,
                       window_days=settings.features.active_pool_window_days)

    pooled = pool_map_rows(fixtures, pool).assign(in_active_pool=True)
    played = played_map_rows(fixtures[fixtures.played], results).drop_duplicates().assign(played=True)
    rows = pooled.merge(played, on=MAP_KEY, how="outer", sort=False)
    rows["in_active_pool"] = rows.in_active_pool.astype("boolean").fillna(False).astype(bool)
    rows["played"] = rows.played.astype("boolean").fillna(False).astype(bool)
    rows = rows.sort_values(MAP_KEY, kind="stable", ignore_index=True)

    inputs = FeatureInputs(matches=frames.matches, vetoes=frames.vetoes, rankings=frames.rankings,
                           player_maps=frames.player_maps, identities=frames.identities, rosters=frames.rosters,
                           results=results, ratings=ratings, elo=elo, strengths=strengths)
    tables = build_features(fixtures, rows[MAP_KEY], inputs, settings.features)

    match = tables.match
    for column in FILLED_WITH_ZERO:
        match[column] = match[column].fillna(0.0)
    match["reason_series"] = fixture_reasons(match, settings.sufficiency, series=True)
    match["reason_map"] = fixture_reasons(match, settings.sufficiency, series=False)
    winners = frames.matches.set_index("hltv_match_id")
    winner = match.hltv_match_id.map(winners.winner_team_hltv_id).astype("Float64").to_numpy(float, na_value=np.nan)
    team1 = match.team1_hltv_id.astype("Float64").to_numpy(float, na_value=np.nan)
    team2 = match.team2_hltv_id.astype("Float64").to_numpy(float, na_value=np.nan)
    won = np.where(winner == team1, 1.0, np.where(winner == team2, 0.0, np.nan))
    match["team1_won"] = np.where(match.played.to_numpy(bool), won.astype(float), np.nan)

    maps = tables.map.merge(rows, on=MAP_KEY, how="left", validate="one_to_one")
    for column in FILLED_WITH_ZERO:
        maps[column] = maps[column].fillna(0.0)
    outcome = results[["hltv_match_id", "map_name", "map_won", "winner_source"]].drop_duplicates(
        ["hltv_match_id", "map_name"])
    maps = maps.merge(outcome, on=["hltv_match_id", "map_name"], how="left")
    maps["team1_won"] = np.where(maps.played.to_numpy(bool), maps.map_won.astype(float), np.nan)
    maps["winner_from_demo"] = (maps.played & (maps.winner_source == "demo")).astype(bool)
    maps = maps.drop(columns=["map_won", "winner_source"])
    maps = maps.merge(match[[*FIXTURE_KEY, "reason_map"]], on=FIXTURE_KEY, how="left", validate="many_to_one")
    return Design(match=match, map=maps, ratings=ratings)


def training_rows(design: Design) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """``(map_rows, match_rows, pool_rows)`` for ``model.fit_model``: played maps and matches with the outcome
    removed where the fixture fails the sufficiency rule; ``day`` is the as-of day. One fixture per match."""
    match = design.match
    if match.hltv_match_id.duplicated().any():
        raise ValueError("a training design holds a match twice")
    match_rows = match.assign(day=match.as_of,
                              team1_won=np.where(match.reason_series.isna(), match.team1_won, np.nan))
    maps = design.map
    played = maps[maps.played].reset_index(drop=True)
    map_rows = played.assign(day=played.as_of,
                             team1_won=np.where(played.reason_map.isna(), played.team1_won, np.nan))
    pool_rows = maps[maps.in_active_pool].reset_index(drop=True)
    return map_rows, match_rows.reset_index(drop=True), pool_rows
