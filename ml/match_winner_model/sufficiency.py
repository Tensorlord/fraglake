"""Which fixtures get a prediction (spec Q10, thresholds approved from task T2 on 2026-12-10).

A fixture gets ``status = 'no_prediction'`` with the first reason that applies, in this order:

| Reason | When |
|---|---|
| ``unknown_team`` | a team id is missing (the feed found no id; never guessed) |
| ``unknown_format`` | best-of is not 1, 3 or 5 (series only: map predictions do not depend on the format) |
| ``insufficient_team_history`` | a team has no Bradley-Terry rating as of the day, or ``min(n_eff1, n_eff2)`` is below ``min_n_eff`` |
| ``insufficient_lineup_strength`` | ``min(strength_players1, strength_players2)`` is below ``min_lineup_strength_players`` (0 never fires) |

Two reasons are decided per predictor after scoring (``scoring``): ``no_active_pool_and_no_fallback`` (the series
has no active-pool map and the fallback gives no probability either) and, for the Elo reference,
``insufficient_team_history`` when a team has no Elo rating yet.

``n_eff`` is the sum of the decay weights of the team's maps in the rating fit (half-life 60 days): 0 means never
seen. ``strength_players`` counts expected-lineup players with a duel strength of their own (``map_features``).
The same rule decides training rows: a row that fails it is neither trained on nor scored.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from .series_model import BEST_OF

UNKNOWN_TEAM = "unknown_team"
UNKNOWN_FORMAT = "unknown_format"
INSUFFICIENT_TEAM_HISTORY = "insufficient_team_history"
INSUFFICIENT_LINEUP_STRENGTH = "insufficient_lineup_strength"
NO_ACTIVE_POOL_AND_NO_FALLBACK = "no_active_pool_and_no_fallback"
REASONS = (UNKNOWN_TEAM, UNKNOWN_FORMAT, INSUFFICIENT_TEAM_HISTORY, INSUFFICIENT_LINEUP_STRENGTH,
           NO_ACTIVE_POOL_AND_NO_FALLBACK)


@dataclass(frozen=True)
class SufficiencyThresholds:
    """Configuration values (``sufficiency`` section); no defaults."""

    min_n_eff: float
    min_lineup_strength_players: int


def fixture_reasons(match: pd.DataFrame, thresholds: SufficiencyThresholds, *, series: bool) -> pd.Series:
    """Reason per fixture row (``None`` = predicted) from the match-level features.

    Needs ``team1_hltv_id``, ``team2_hltv_id``, ``best_of``, ``rating1``, ``rating2``, ``n_eff1``, ``n_eff2``,
    ``strength_players1``, ``strength_players2``. ``series=False`` skips the format rule (map rows).
    """
    team_missing = (match.team1_hltv_id.isna() | match.team2_hltv_id.isna()).to_numpy()
    best_of = pd.to_numeric(match.best_of, errors="coerce").astype("Float64")
    format_unknown = ~best_of.isin(BEST_OF).fillna(False).to_numpy(bool)
    n_eff = np.fmin(match.n_eff1.astype(float).to_numpy(), match.n_eff2.astype(float).to_numpy())
    unrated = (match.rating1.isna() | match.rating2.isna() | match.n_eff1.isna() | match.n_eff2.isna()).to_numpy()
    history = unrated | (n_eff < thresholds.min_n_eff)
    players = np.minimum(match.strength_players1.fillna(0).to_numpy(float),
                         match.strength_players2.fillna(0).to_numpy(float))
    lineup = players < thresholds.min_lineup_strength_players
    reasons = np.select([team_missing, series & format_unknown, history, lineup],
                        [UNKNOWN_TEAM, UNKNOWN_FORMAT, INSUFFICIENT_TEAM_HISTORY, INSUFFICIENT_LINEUP_STRENGTH],
                        default="")
    return pd.Series([r or None for r in reasons], index=match.index, dtype=object)
