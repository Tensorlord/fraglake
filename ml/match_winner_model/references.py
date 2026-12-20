"""Reference predictors next to the model: HLTV rank only and Elo only, for maps and for series.

Each reference is the antisymmetric logistic of ``map_model`` on a fixed feature set (research
``exp18_finalists_r2.score_window`` for maps, ``prematch_test/scripts/score_additions.py`` (a) for series, the
"clean" series references that do not carry the Bradley-Terry rating). The feature sets define what "rank only"
and "Elo only" mean, so they are constants here, not configuration.

Input columns (team1 - team2 differences, supplied by the feature build):

| Column | Meaning |
|---|---|
| ``lrd`` | ``log(rank2) - log(rank1)``, a missing rank replaced by the configured unranked rank |
| ``unr`` | ``unranked2 - unranked1`` (1 when the team has no rank snapshot) |
| ``elo`` | Elo rating difference (match level, without map offsets) |
| ``elo_map`` | Elo rating + map offset difference (map level) |
| ``best_of`` | 1, 3 or 5 (series only) |

A team without an Elo rating as of the day (its first day: ``team_rating.elo_history`` has no row for it) has no
``elo``/``elo_map`` difference; the Elo reference then gives no prediction (missing probability), the same rule as
``insufficient_team_history`` for the model. The rank reference always has inputs (an unranked team is a value).

Series interactions with the format are formed here: ``lrd_bo1 = lrd * [best_of = 1]``, ``unr_bo1``,
``elo_bo1 = elo * [best_of = 1]``, ``elo_bo5 = elo * [best_of = 5]``.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .map_model import AntisymmetricLogistic, fit_antisymmetric_logistic

RANK = "rank"
ELO = "elo"
REFERENCES = (RANK, ELO)

MAP_FEATURES = {RANK: ("lrd", "unr"), ELO: ("elo_map",)}
SERIES_FEATURES = {RANK: ("lrd", "unr", "lrd_bo1", "unr_bo1"), ELO: ("elo", "elo_bo1", "elo_bo5")}


def with_series_interactions(match_rows: pd.DataFrame) -> pd.DataFrame:
    """``match_rows`` plus the format interactions of the series references."""
    bo = match_rows["best_of"].to_numpy()
    bo1, bo5 = (bo == 1).astype(float), (bo == 5).astype(float)
    return match_rows.assign(lrd_bo1=match_rows["lrd"].to_numpy(float) * bo1,
                             unr_bo1=match_rows["unr"].to_numpy(float) * bo1,
                             elo_bo1=match_rows["elo"].to_numpy(float) * bo1,
                             elo_bo5=match_rows["elo"].to_numpy(float) * bo5)


@dataclass(frozen=True)
class ReferenceModels:
    """Fitted rank and Elo references, one model per (level, reference)."""

    map_models: dict[str, AntisymmetricLogistic]
    series_models: dict[str, AntisymmetricLogistic]

    def predict_maps(self, map_rows: pd.DataFrame) -> pd.DataFrame:
        """P(team1 wins the map) per reference, columns ``REFERENCES``, index of ``map_rows``."""
        return pd.DataFrame({k: self.map_models[k].predict(map_rows) for k in REFERENCES}, index=map_rows.index)

    def predict_series(self, match_rows: pd.DataFrame) -> pd.DataFrame:
        """P(team1 wins the series) per reference, columns ``REFERENCES``, index of ``match_rows``."""
        rows = with_series_interactions(match_rows)
        return pd.DataFrame({k: self.series_models[k].predict(rows) for k in REFERENCES}, index=match_rows.index)

    def to_dict(self) -> dict:
        return {"map": {k: m.to_dict() for k, m in self.map_models.items()},
                "series": {k: m.to_dict() for k, m in self.series_models.items()}}

    @classmethod
    def from_dict(cls, data: Mapping) -> ReferenceModels:
        return cls({k: AntisymmetricLogistic.from_dict(v) for k, v in data["map"].items()},
                   {k: AntisymmetricLogistic.from_dict(v) for k, v in data["series"].items()})


def fit_references(map_rows: pd.DataFrame, map_outcome: np.ndarray, match_rows: pd.DataFrame,
                   match_outcome: np.ndarray, C: float) -> ReferenceModels:
    """Fit the four references on training rows (maps with their map outcome, series with the series outcome)."""
    series_rows = with_series_interactions(match_rows)
    return ReferenceModels(
        {k: fit_antisymmetric_logistic(map_rows, MAP_FEATURES[k], map_outcome, C) for k in REFERENCES},
        {k: fit_antisymmetric_logistic(series_rows, SERIES_FEATURES[k], match_outcome, C) for k in REFERENCES})
