"""Duel strengths for pre-match features: the pinned configuration, the weekly as-of grid, the run.

Expected values: the configuration under test has a weekly as-of grid from 2026-02-02; the grid rule is the module's
stated one (latest grid date on or before the day).
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
import yaml

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import prematch_features.duel_strengths as duel_strengths  # noqa: E402
from player_duel_rating.config import load_config_from_mapping  # noqa: E402
from prematch_features.duel_strengths import (DuelStrengthError, config_as_of, load_pinned_config,  # noqa: E402
                                              run_duel_strengths)
from test_player_duel_rating_config import _valid_configuration  # noqa: E402


def weekly_payload() -> dict:
    payload = _valid_configuration()
    payload["ranking"].update(first_as_of="2026-02-02", last_as_of="2026-09-28", as_of_step_days=7)
    return payload


def weekly_config():
    return load_config_from_mapping(weekly_payload())


@pytest.fixture
def pinned_path(tmp_path):
    path = tmp_path / "duel_rating.yaml"
    path.write_text(yaml.safe_dump(weekly_payload()), encoding="utf-8")
    return path


def test_pinned_configuration_with_its_hash_is_loaded(pinned_path):
    assert load_pinned_config(pinned_path, weekly_config().config_hash) == weekly_config()


def test_pinned_configuration_with_another_hash_is_refused(pinned_path):
    with pytest.raises(DuelStrengthError):
        load_pinned_config(pinned_path, "0" * 64)


@pytest.mark.parametrize("day, last", [(date(2026, 2, 2), "2026-02-02"), (date(2026, 2, 8), "2026-02-02"),
                                       (date(2026, 2, 9), "2026-02-09"), (date(2026, 9, 20), "2026-09-14")])
def test_last_as_of_moves_to_the_grid_date_on_or_before_the_day(day, last):
    pinned = weekly_config()
    config = config_as_of(pinned, day)
    assert config.ranking.last_as_of == last
    assert config.ranking.first_as_of == pinned.ranking.first_as_of
    changed = {k for k, v in config.to_dict().items() if v != pinned.to_dict()[k]}
    assert changed <= {"ranking"}


def test_days_of_one_week_share_one_configuration():
    pinned = weekly_config()
    hashes = {config_as_of(pinned, date(2026, 9, d)).config_hash for d in range(14, 21)}
    assert len(hashes) == 1


def test_day_before_the_first_as_of_date_is_refused():
    with pytest.raises(DuelStrengthError):
        config_as_of(weekly_config(), date(2026, 2, 1))


def test_run_opens_the_history_of_the_run_it_made(monkeypatch, tmp_path):
    opened = {}
    monkeypatch.setattr(duel_strengths.StrengthHistory, "open",
                        classmethod(lambda cls, directory, config_hash: opened.update(d=directory, h=config_hash)
                                    or "history"))
    config = config_as_of(weekly_config(), date(2026, 9, 20))
    calls = []

    def runner(cfg, sources):
        calls.append((cfg, sources))
        return SimpleNamespace(output_directory=tmp_path / cfg.config_hash, config_hash=cfg.config_hash)

    assert run_duel_strengths(config, "sources", runner=runner) == "history"
    assert calls == [(config, "sources")]
    assert opened == {"d": tmp_path / config.config_hash, "h": config.config_hash}
