"""The match winner configuration (spec "Configuration"): every section required, no unknown member, no default,
values in range; hashes computed from the validated document."""
from __future__ import annotations

import copy
import sys
from datetime import date
from pathlib import Path

import pytest
import yaml

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from match_winner_model.__main__ import main  # noqa: E402
from match_winner_model.config import ConfigurationError, load_config, parse_config  # noqa: E402
from prematch_features.duel_strengths import load_pinned_config  # noqa: E402

EXAMPLE_CONFIG = ML_ROOT / "match_winner_model" / "config" / "match_winner.example.yaml"


def document() -> dict:
    return yaml.safe_load(EXAMPLE_CONFIG.read_text(encoding="utf-8"))


def test_the_example_configuration_is_valid_and_pins_the_example_duel_rating():
    config = load_config(EXAMPLE_CONFIG)
    pinned = config.path(config.duel_rating.config)
    assert pinned.name == "duel_rating.example.yaml"
    assert load_pinned_config(pinned, config.duel_rating.config_hash).config_hash == config.duel_rating.config_hash
    assert len(config.config_hash) == 64 and len(config.state_hash) == 64


@pytest.mark.parametrize("arguments", [
    ["daily"], ["fit-monthly"], ["backfill", "--from", "2026-09-01", "--to", "2026-09-02"],
    ["promote", "model-00000000", "--release", "1.0.0"], ["parity"], ["gc"]], ids=lambda arguments: arguments[0])
def test_every_command_requires_a_configuration(arguments, capsys):
    with pytest.raises(SystemExit) as exit_info:
        main(arguments)

    assert exit_info.value.code == 2
    assert "required: --config" in capsys.readouterr().err


def test_state_hash_follows_the_computation_not_the_gates():
    base = parse_config(document(), Path("."))
    gates = document()
    gates["gates"]["max_row_drop_share"] = 0.5
    model = document()
    model["model"]["C"] = 2.0
    assert parse_config(gates, Path(".")).state_hash == base.state_hash
    assert parse_config(gates, Path(".")).config_hash != base.config_hash
    assert parse_config(model, Path(".")).state_hash != base.state_hash


def _without(path: str):
    def change(d):
        *parents, last = path.split(".")
        for name in parents:
            d = d[name]
        del d[last]
    return change


def _set(path: str, value):
    def change(d):
        *parents, last = path.split(".")
        for name in parents:
            d = d[name]
        d[last] = value
    return change


@pytest.mark.parametrize("change", [
    pytest.param(_without("gates"), id="missing-section"),
    pytest.param(_without("gates.max_data_age_days"), id="missing-member"),
    pytest.param(_set("gates.extra", 1), id="unknown-member"),
    pytest.param(_set("version", 2), id="other-version"),
    pytest.param(_set("gates.max_row_drop_share", 1.5), id="share-above-one"),
    pytest.param(_set("sufficiency.min_n_eff", -1), id="negative-threshold"),
    pytest.param(_set("features.rank_snapshot", "latest"), id="unknown-rank-rule"),
    pytest.param(_set("store.endpoint", "not a url"), id="endpoint-not-url"),
    pytest.param(_set("duel_rating.config_hash", "abc"), id="hash-not-sha256"),
    pytest.param(_set("parity.cut", date(2026, 9, 1)), id="window-after-cut"),
    pytest.param(_set("model.map_features", []), id="no-map-features"),
    pytest.param(_set("database.port", True), id="port-not-integer"),
])
def test_invalid_configuration_is_refused(change):
    d = copy.deepcopy(document())
    change(d)
    with pytest.raises(ConfigurationError):
        parse_config(d, Path("."))
