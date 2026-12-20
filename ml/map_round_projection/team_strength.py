"""Team strength at halftime: the mean duel strength of each team's halftime roster, as of the match date.

The strengths come from a duel-rating run through its reader (``player_duel_rating.strength_history``): for a map
played on day ``D`` every player gets the value of the latest as-of date on or before ``D`` (a fit at date ``X`` saw
duels strictly before ``X``, so nothing from the match or later enters).  A player the fit had not rated gets ``u``
of that date and counts as *unrated*.

A map has no strength when the history has no as-of date on or before its day, or when either roster is empty; its
features are then zero (no information; the zero rows add nothing to the fit of the strength coefficients) and the
map is counted in ``TeamStrength.maps_without_strength`` (and per window by ``window_coverage``; the evaluation
refuses a run whose validation or test maps lack strength, or whose training maps all do).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

import numpy as np
import numpy.typing as npt
import pyarrow as pa
from player_duel_rating.strength_history import StrengthHistory

from .halftime_dataset import TEAM_A, TEAM_B

__all__ = ["COVERAGE_WINDOWS", "TeamStrength", "team_strength", "window_coverage"]

# The windows whose strength coverage is reported and enforced (the maps between and after them are never used).
COVERAGE_WINDOWS = ("training", "validation", "test")

Floats = npt.NDArray[np.float64]


@dataclass(frozen=True)
class TeamStrength:
    """Per map (rows of the maps table): mean roster strength and unrated share of A and B.

    ``available`` False: no strength was found (see module docstring); all four values are 0 there.
    """

    a_mean: Floats
    b_mean: Floats
    a_unrated_share: Floats
    b_unrated_share: Floats
    available: npt.NDArray[np.bool_]

    @property
    def maps_without_strength(self) -> int:
        return int((~self.available).sum())


def window_coverage(strength: TeamStrength,
                    windows: Mapping[str, npt.NDArray[np.bool_]]) -> dict[str, dict[str, int]]:
    """Per window of ``COVERAGE_WINDOWS``: the maps and how many of them have no strength."""
    return {name: {"maps": int(windows[name].sum()),
                   "maps_without_strength": int((windows[name] & ~strength.available).sum())}
            for name in COVERAGE_WINDOWS}


def team_strength(maps: pa.Table, rosters: pa.Table, history: StrengthHistory) -> TeamStrength:
    """Roster strength of every map of ``maps`` (``halftime_dataset`` tables) as of its match date."""
    players: dict[tuple[int, int], dict[str, list[int]]] = {}
    for match_id, partition, team, steam_id in zip(*(rosters.column(name).to_pylist() for name in
                                                     ("match_id", "map_partition", "team", "player_steam_id"))):
        players.setdefault((match_id, partition), {TEAM_A: [], TEAM_B: []})[team].append(steam_id)

    count = maps.num_rows
    result = {name: np.zeros(count) for name in ("a_mean", "b_mean", "a_unrated", "b_unrated")}
    available = np.zeros(count, dtype=bool)
    keys = zip(maps.column("match_id").to_pylist(), maps.column("map_partition").to_pylist(),
               maps.column("match_date").to_pylist())
    for index, (match_id, partition, day) in enumerate(keys):
        roster = players.get((match_id, partition))
        if roster is None or not roster[TEAM_A] or not roster[TEAM_B]:
            continue
        found = history.strengths(roster[TEAM_A] + roster[TEAM_B], day)
        if found is None:
            continue
        values = np.array([player.strength for player in found.players])
        unrated = np.array([not player.seen for player in found.players], dtype=float)
        size_a = len(roster[TEAM_A])
        result["a_mean"][index], result["b_mean"][index] = values[:size_a].mean(), values[size_a:].mean()
        result["a_unrated"][index], result["b_unrated"][index] = unrated[:size_a].mean(), unrated[size_a:].mean()
        available[index] = True
    return TeamStrength(result["a_mean"], result["b_mean"], result["a_unrated"], result["b_unrated"], available)
