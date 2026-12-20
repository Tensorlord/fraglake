"""Map-result Elo in logit units with team x map offsets: the reference rating next to the Bradley-Terry fit.

Port of the research ``ratings.elo_pass`` (a research script outside this repository) with its day-block mode, which is the only mode kept: ``P(team a wins the map) = sigmoid(R_a + M_am - R_b - M_bm)``.

One pass over the maps in time order. The state as of day ``D`` is the state after every map of a day before
``D`` and nothing else (strictly before the day): maps of one day never see each other's results through the
output, whatever their start times. Within a day the updates are applied one map at a time in the canonical order
``(start_time, match_key, map_number)``, as in the research pass, so later maps of an earlier day do see earlier
maps of that day.

Rules of one map with a result (``won_a`` 1 or 0):

- A team enters the state the first time it appears in a row: ``R0 = init_slope * (log(rank_ref) - log(rank))``
  with the rank given on that row (the caller supplies the world rank of the latest snapshot strictly before the
  day), or ``init_unranked`` when the rank is missing. A row without a result (``won_a`` missing) only does this.
- ``e = won_a - sigmoid(R_a + M_am - R_b - M_bm)``; ``R_a += K_a * e``, ``R_b -= K_b * e``; when ``k_map`` is
  not 0, ``M_am = (M_am + k_map * e) * (1 - map_shrink)`` and ``M_bm = (M_bm - k_map * e) * (1 - map_shrink)``
  (offsets start at 0).
- ``K_t = k * (1 + new_team_k_boost * max(0, 1 - n_t / k_new_n)) * f``, ``n_t`` the team's maps with a result
  so far, ``f = 1 + mov * (|rounds_a - rounds_b| / 13 - 0.4)`` when the rounds are known (demo maps), else 1.

Not ported (the research reference uses their neutral values): ``decay_half_life`` (0), ``lan_k`` (1),
``series_mode`` (False), ``day_block=False`` (same-start-time blocks).

Orientation. Rows are put in a canonical orientation (``team_a < team_b``) first, so the output does not depend
on which team is listed first, except at rounding level relative to the research pass, which used HLTV's order.
"""
from __future__ import annotations

import math
from collections.abc import Iterable
from typing import NamedTuple

import numpy as np
import pandas as pd

ELO_GAMES_COLUMNS = ("day", "start_time", "match_key", "map_number", "team_a", "team_b", "rank_a", "rank_b", "map",
                     "won_a", "rounds_a", "rounds_b")
ELO_RATINGS_COLUMNS = ("day", "team", "rating", "n_maps")
ELO_OFFSETS_COLUMNS = ("day", "team", "map", "offset")

ROUNDS_SCALE = 13.0  # margin-of-victory factor: |round difference| / 13 - 0.4 (research constant)
MOV_CENTRE = 0.4


class EloHistory(NamedTuple):
    """Ratings per (day, team) (``ELO_RATINGS_COLUMNS``) and map offsets per (day, team, map)."""

    ratings: pd.DataFrame
    offsets: pd.DataFrame


class EloParameters(NamedTuple):
    k: float
    k_map: float
    map_shrink: float
    init_slope: float
    init_unranked: float
    rank_ref: float
    mov: float
    new_team_k_boost: float
    k_new_n: float


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x))


def _prepare(games: pd.DataFrame) -> pd.DataFrame:
    missing = [c for c in ELO_GAMES_COLUMNS if c not in games.columns]
    if missing:
        raise ValueError(f"games lacks columns {missing}")
    g = games.loc[:, list(ELO_GAMES_COLUMNS)].copy()
    required = ["day", "start_time", "match_key", "map_number", "team_a", "team_b", "map"]
    if g[required].isna().any().any():
        raise ValueError(f"games has missing values in {required}")
    if (g.team_a == g.team_b).any():
        raise ValueError("a game has the same team on both sides")
    if g.duplicated(["match_key", "map_number"]).any():
        raise ValueError("(match_key, map_number) must identify a row")
    won = g.won_a
    if not won.dropna().isin([0, 1]).all():
        raise ValueError("won_a must be 1, 0 or missing")
    if (g.rounds_a.isna() != g.rounds_b.isna()).any():
        raise ValueError("rounds_a and rounds_b must be both known or both missing")
    if ((g.rounds_a < 0) | (g.rounds_b < 0)).any():
        raise ValueError("rounds must be non-negative")
    if ((g.rank_a <= 0) | (g.rank_b <= 0)).any():
        raise ValueError("ranks must be positive (missing means unranked)")
    swap = (g.team_a > g.team_b).to_numpy()
    for left, right in (("team_a", "team_b"), ("rank_a", "rank_b"), ("rounds_a", "rounds_b")):
        g[left], g[right] = np.where(swap, g[right], g[left]), np.where(swap, g[left], g[right])
    g["won_a"] = np.where(swap, 1.0 - won.astype(float), won.astype(float))
    g["day"] = pd.to_datetime(g.day).dt.normalize()
    return g.sort_values(["day", "start_time", "match_key", "map_number"], kind="stable", ignore_index=True)


def _state(day: pd.Timestamp, rating: dict, n_maps: dict, offset: dict) -> tuple[pd.DataFrame, pd.DataFrame]:
    teams = sorted(rating)
    pairs = sorted(offset)
    return (pd.DataFrame({"day": day, "team": teams, "rating": [rating[t] for t in teams],
                          "n_maps": [n_maps[t] for t in teams]}, columns=list(ELO_RATINGS_COLUMNS)),
            pd.DataFrame({"day": day, "team": [t for t, _ in pairs], "map": [m for _, m in pairs],
                          "offset": [offset[p] for p in pairs]}, columns=list(ELO_OFFSETS_COLUMNS)))


def elo_history(games: pd.DataFrame, fit_days: Iterable, *, k: float, k_map: float, map_shrink: float,
                init_slope: float, init_unranked: float, rank_ref: float, mov: float, new_team_k_boost: float,
                k_new_n: float) -> EloHistory:
    """Elo ratings and map offsets as of each day in ``fit_days`` (state after all maps of earlier days).

    games: one row per map (``ELO_GAMES_COLUMNS``): ``day``, ``start_time`` and ``match_key`` order the matches,
        ``map_number`` the maps of a match; ``rank_a``/``rank_b`` the world rank used if the team is new (missing
        = unranked; the caller applies the strictly-before-the-day rule); ``won_a`` 1/0, or missing for a row
        that only introduces the teams; ``rounds_a``/``rounds_b`` missing when unknown.
    Parameters: see the module docstring; no defaults (they come from the job's configuration).

    Returns ``EloHistory``. ``ratings``: one row per (day, team that appeared in a row before the day) with
    ``rating`` and ``n_maps`` (maps with a result). ``offsets``: one row per (day, team, map) for the pairs that
    played a map with a result before the day (none when ``k_map`` is 0); a pair without a row has offset 0. A team
    absent on a day has no rating as of that day.
    """
    p = EloParameters(k, k_map, map_shrink, init_slope, init_unranked, rank_ref, mov, new_team_k_boost, k_new_n)
    if not (p.k > 0 and p.k_map >= 0 and 0 <= p.map_shrink < 1 and p.rank_ref > 0 and p.mov >= 0
            and p.new_team_k_boost >= 0 and p.k_new_n > 0):
        raise ValueError(f"invalid Elo parameters {p}")
    g = _prepare(games)
    days = sorted({pd.Timestamp(d).normalize() for d in fit_days})
    rating: dict = {}
    n_maps: dict = {}
    offset: dict = {}
    log_ref = math.log(p.rank_ref)
    ratings, offsets = [], []
    next_day = 0
    columns = zip(g.day, g.team_a, g.team_b, g.rank_a.astype(float), g.rank_b.astype(float), g["map"], g.won_a,
                  g.rounds_a.astype(float), g.rounds_b.astype(float))
    for day, a, b, rank_a, rank_b, map_name, won, rounds_a, rounds_b in columns:
        while next_day < len(days) and days[next_day] <= day:
            state = _state(days[next_day], rating, n_maps, offset)
            ratings.append(state[0])
            offsets.append(state[1])
            next_day += 1
        for team, rank in ((a, rank_a), (b, rank_b)):
            if team not in rating:
                rating[team] = p.init_slope * (log_ref - math.log(rank)) if rank == rank else p.init_unranked
                n_maps[team] = 0
        if won != won:
            continue
        pair_a, pair_b = (a, map_name), (b, map_name)
        e = won - _sigmoid(rating[a] + offset.get(pair_a, 0.0) - rating[b] - offset.get(pair_b, 0.0))
        k_a = p.k * (1 + p.new_team_k_boost * max(0.0, 1 - n_maps[a] / p.k_new_n))
        k_b = p.k * (1 + p.new_team_k_boost * max(0.0, 1 - n_maps[b] / p.k_new_n))
        if p.mov and rounds_a == rounds_a:
            factor = 1 + p.mov * (abs(rounds_a - rounds_b) / ROUNDS_SCALE - MOV_CENTRE)
            k_a *= factor
            k_b *= factor
        rating[a] += k_a * e
        rating[b] -= k_b * e
        if p.k_map:
            offset[pair_a] = (offset.get(pair_a, 0.0) + p.k_map * e) * (1 - p.map_shrink)
            offset[pair_b] = (offset.get(pair_b, 0.0) - p.k_map * e) * (1 - p.map_shrink)
        n_maps[a] += 1
        n_maps[b] += 1
    for day in days[next_day:]:
        state = _state(day, rating, n_maps, offset)
        ratings.append(state[0])
        offsets.append(state[1])
    ratings = [r for r in ratings if len(r)]
    offsets = [o for o in offsets if len(o)]
    return EloHistory(
        pd.concat(ratings, ignore_index=True) if ratings else pd.DataFrame(columns=list(ELO_RATINGS_COLUMNS)),
        pd.concat(offsets, ignore_index=True) if offsets else pd.DataFrame(columns=list(ELO_OFFSETS_COLUMNS)))
