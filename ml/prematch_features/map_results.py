"""Played maps of past matches with their winner and round score where known.

One row per map of a played match, in the match's played order (``matches.maps``), oriented to the match's team1:

- ``map_won`` (team1 won the map; float, missing when unknown): the demo outcome when the map has a decided demo
  (``map_outcomes``, joined on ``(hltv_match_id, map_name)``, never on map order), else the match winner when the
  map's winner follows from the series: a Bo1, or a sweep (best-of > 1 and one team won no map). Otherwise missing.
- ``rounds1``, ``rounds2``: final rounds of team1 and team2 from the demo; missing without a demo.
- ``has_demo`` (1/0) and ``winner_source`` (``demo``, ``sweep``, ``unknown``).

A demo whose two teams are not the match's two teams is still used, oriented by ``team_a_hltv_id == team1``
(the research rule): when team A is not team1, the demo's team B is taken as team1.

Port of the research ``data.load_maps``, without the veto pick and the halftime columns, which no
finalist uses.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

__all__ = ["MAP_RESULT_COLUMNS", "map_results"]

MAP_RESULT_COLUMNS = ("match_key", "hltv_match_id", "map_order", "map_name", "start_time", "day", "team1_hltv_id",
                      "team2_hltv_id", "best_of", "map_won", "rounds1", "rounds2", "has_demo", "winner_source")


def map_results(matches: pd.DataFrame, map_outcomes: pd.DataFrame) -> pd.DataFrame:
    """Played maps of ``matches`` (sources' ``matches`` frame) with winners from ``map_outcomes``.

    Returns ``MAP_RESULT_COLUMNS``, sorted by ``(start_time, hltv_match_id, map_order)`` on a fresh index;
    ``map_order`` counts from 1.
    """
    rows = [(key, mid, order + 1, name)
            for key, mid, maps in zip(matches.match_key, matches.hltv_match_id, matches.maps)
            for order, name in enumerate(maps)]
    mp = pd.DataFrame(rows, columns=["match_key", "hltv_match_id", "map_order", "map_name"])
    mp["map_order"] = mp.map_order.astype("int64")
    columns = ["hltv_match_id", "start_time", "day", "team1_hltv_id", "team2_hltv_id", "best_of",
               "winner_team_hltv_id", "team1_score", "team2_score"]
    mp = mp.merge(matches[columns], on="hltv_match_id", how="left")
    demo = map_outcomes.drop_duplicates(["hltv_match_id", "map_name"])
    mp = mp.merge(demo[["hltv_match_id", "map_name", "team_a_hltv_id", "a_won_map", "a_final_rounds",
                        "b_final_rounds"]], on=["hltv_match_id", "map_name"], how="left")
    has = mp.team_a_hltv_id.notna().to_numpy()
    a_is_1 = (mp.team_a_hltv_id == mp.team1_hltv_id).fillna(False).to_numpy(bool)
    a_won = mp.a_won_map.astype(float).to_numpy()
    won_demo = np.where(a_is_1, a_won, 1.0 - a_won)
    match_won = (mp.winner_team_hltv_id == mp.team1_hltv_id).astype(float).to_numpy()
    match_won[mp.winner_team_hltv_id.isna().to_numpy() | mp.team1_hltv_id.isna().to_numpy()] = np.nan
    best_of = mp.best_of.astype(float).to_numpy()
    swept = (best_of > 1) & ((mp.team1_score == 0) | (mp.team2_score == 0)).fillna(False).to_numpy(bool)
    sweep = swept | (best_of == 1)
    mp["map_won"] = np.where(has, won_demo, np.where(sweep, match_won, np.nan))
    a_rounds = mp.a_final_rounds.astype(float).to_numpy()
    b_rounds = mp.b_final_rounds.astype(float).to_numpy()
    mp["rounds1"] = np.where(has, np.where(a_is_1, a_rounds, b_rounds), np.nan)
    mp["rounds2"] = np.where(has, np.where(a_is_1, b_rounds, a_rounds), np.nan)
    mp["has_demo"] = has.astype("int64")
    mp["winner_source"] = np.where(has, "demo", np.where(sweep & ~np.isnan(match_won), "sweep", "unknown"))
    out = mp.loc[:, list(MAP_RESULT_COLUMNS)]
    return out.sort_values(["start_time", "hltv_match_id", "map_order"], kind="stable", ignore_index=True)
