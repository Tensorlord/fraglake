"""Player duel strengths for pre-match features: a ``player_duel_rating`` run on a pinned configuration.

The pinned configuration fixes everything the strengths depend on (spec Q20); its hash is checked on load. For an
as-of day D the run's last as-of date is moved to the latest date of the pinned weekly grid
(``ranking.first_as_of + k * ranking.as_of_step_days``) on or before D, so every day of one week shares one
configuration hash and one run, and the dates before D are those of the pinned grid. A fit at date T uses duels
before T only (``player_duel_rating``), so a strength looked up for D (latest as-of date on or before D, see
``StrengthHistory.strengths``) holds nothing from D or later.
"""
from __future__ import annotations

from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

from player_duel_rating.config import DuelRatingConfig, load_config, load_config_from_mapping
from player_duel_rating.duel_extraction import DuelSources
from player_duel_rating.pipeline import VariantRun, run
from player_duel_rating.strength_history import StrengthHistory

__all__ = ["DuelStrengthError", "config_as_of", "load_pinned_config", "run_duel_strengths"]


class DuelStrengthError(RuntimeError):
    """The pinned configuration is not the expected one, or it has no as-of date on or before the day."""


def load_pinned_config(path: str | Path, expected_hash: str) -> DuelRatingConfig:
    """Load the pinned duel-rating configuration and check that it hashes to ``expected_hash``."""
    config = load_config(path)
    if config.config_hash != expected_hash:
        raise DuelStrengthError(f"{path} hashes to {config.config_hash}, not the pinned {expected_hash}")
    return config


def config_as_of(config: DuelRatingConfig, day: date) -> DuelRatingConfig:
    """``config`` with ``ranking.last_as_of`` set to its grid's latest as-of date on or before ``day``."""
    first = date.fromisoformat(config.ranking.first_as_of)
    if day < first:
        raise DuelStrengthError(f"{day} is before the first as-of date {first} of the duel-rating configuration")
    step = config.ranking.as_of_step_days
    last = first + timedelta(days=((day - first).days // step) * step)
    payload = config.to_dict()
    payload["ranking"]["last_as_of"] = last.isoformat()
    return load_config_from_mapping(payload)


def run_duel_strengths(config: DuelRatingConfig, sources: DuelSources, *,
                       runner: Callable[[DuelRatingConfig, DuelSources], VariantRun] = run) -> StrengthHistory:
    """Run the duel rating for ``config`` (writes ``<experiment_location>/runs/<hash>``) and open its history.

    ``runner`` replaces ``player_duel_rating.pipeline.run`` in tests.
    """
    result = runner(config, sources)
    return StrengthHistory.open(result.output_directory, result.config_hash)
