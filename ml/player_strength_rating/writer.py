from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

import pandas as pd

from .config import PlayerStrengthConfig, load_player_strength_config
from .engine import aggregate_component_observations, run_state_space_rating_updates
from .publish import (
    PublishedPlayerStrengthHistory,
    prepare_published_player_strength_history,
)


@dataclass(frozen=True)
class RatingHistoryResult:
    component_observations: pd.DataFrame
    history_rows: pd.DataFrame
    published_history: PublishedPlayerStrengthHistory


def build_player_rating_history(
    scored_observations: pd.DataFrame | Sequence[Mapping[str, Any]],
    *,
    rating_config: PlayerStrengthConfig | None = None,
) -> RatingHistoryResult:
    rating_cfg = rating_config or load_player_strength_config()
    component_observations = aggregate_component_observations(
        scored_observations,
        rating_config=rating_cfg,
    )
    history_rows = run_state_space_rating_updates(
        component_observations,
        rating_config=rating_cfg,
    )
    return RatingHistoryResult(
        component_observations=component_observations,
        history_rows=history_rows,
        published_history=prepare_published_player_strength_history(history_rows),
    )
