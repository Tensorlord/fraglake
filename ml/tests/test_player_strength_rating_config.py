from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating import (  # noqa: E402
    DEFAULT_PLAYER_STRENGTH_CONFIG_PATH,
    METRIC_REGISTRY,
    PlayerStrengthConfig,
    PlayerStrengthConfigError,
    load_player_strength_config,
    load_player_strength_config_from_mapping,
    metric_registry_snapshot,
)


def _load_payload() -> dict:
    import yaml  # type: ignore

    return yaml.safe_load(DEFAULT_PLAYER_STRENGTH_CONFIG_PATH.read_text(encoding="utf-8"))


def test_loads_valid_baseline_config_and_registry_snapshot() -> None:
    config = load_player_strength_config()
    registry = metric_registry_snapshot()

    assert config.rating_version == "player_strength_v1"
    assert config.config_hash
    assert config.source_config_path.endswith("player_strength_v1.yaml")
    assert config.enabled_component_ids() == (
        "clutch",
        "combat",
        "opening",
        "sniping",
        "trading",
        "utility",
    )
    assert config.components["combat"].overall_weight == pytest.approx(0.50)
    assert config.components["opening"].overall_weight == pytest.approx(0.20)
    assert config.components["trading"].overall_weight == pytest.approx(0.15)
    assert config.components["utility"].overall_weight == pytest.approx(0.05)
    assert config.components["clutch"].overall_weight == pytest.approx(0.10)
    assert config.components["sniping"].include_in_overall is False
    assert registry["sniper_duel_win_rate"] == {
        "metric_id": "sniper_duel_win_rate",
        "component": "sniping",
        "source_column": "sniper_duel_win_rate",
        "direction": "higher_is_better",
        "default_opportunity_column": "sniper_duel_opportunities",
        "requires_event_state": True,
        "optional": True,
    }


def test_enabled_component_weights_must_sum_to_one() -> None:
    payload = _load_payload()
    payload["components"]["clutch"]["overall_weight"] = 0.09

    with pytest.raises(PlayerStrengthConfigError, match="Enabled overall component weights must sum to 1.0"):
        load_player_strength_config_from_mapping(payload)


def test_unknown_metric_is_rejected() -> None:
    payload = _load_payload()
    payload["components"]["combat"]["metrics"]["unknown_metric"] = {
        "enabled": True,
        "weight": 0.10,
        "min_opportunities": 5,
    }
    payload["components"]["combat"]["metrics"]["survival_rate"]["weight"] = 0.10

    with pytest.raises(PlayerStrengthConfigError, match="Unknown metric 'unknown_metric'"):
        load_player_strength_config_from_mapping(payload)


def test_invalid_metric_direction_is_rejected() -> None:
    payload = _load_payload()
    custom_registry = dict(METRIC_REGISTRY)
    custom_registry["kills_per_round"] = replace(custom_registry["kills_per_round"], direction="sideways")

    with pytest.raises(ValueError, match="invalid directions"):
        load_player_strength_config_from_mapping(payload, metric_registry=custom_registry)


def test_hash_is_deterministic_and_changes_when_metric_weight_changes() -> None:
    config_a = load_player_strength_config()
    config_b = load_player_strength_config()
    payload = _load_payload()
    payload["components"]["combat"]["metrics"]["kills_per_round"]["weight"] = 0.40
    payload["components"]["combat"]["metrics"]["damage_per_round"]["weight"] = 0.40
    changed = load_player_strength_config_from_mapping(payload)

    assert config_a.config_hash == config_b.config_hash
    assert changed.config_hash != config_a.config_hash


def test_disabled_optional_duel_metric_does_not_break_enabled_weight_sums() -> None:
    config = load_player_strength_config()
    sniping = config.components["sniping"]
    enabled_metric_ids = [metric.metric_id for metric in sniping.enabled_metrics()]
    disabled_metric = next(metric for metric in sniping.metrics if metric.metric_id == "sniper_duel_win_rate")

    assert enabled_metric_ids == ["awp_kill_share"]
    assert disabled_metric.enabled is False
    assert disabled_metric.weight == pytest.approx(0.0)
    assert sum(metric.weight for metric in sniping.enabled_metrics()) == pytest.approx(1.0)


def test_metric_weight_sum_must_hold_per_component() -> None:
    payload = _load_payload()
    payload["components"]["utility"]["metrics"]["flash_assists_per_round"]["weight"] = 0.39

    with pytest.raises(PlayerStrengthConfigError, match="Enabled metric weights for component 'utility' must sum to 1.0"):
        load_player_strength_config_from_mapping(payload)


def test_fractional_min_opportunities_is_rejected() -> None:
    payload = _load_payload()
    payload["components"]["combat"]["metrics"]["kills_per_round"]["min_opportunities"] = 5.9

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"components\.combat\.metrics\.kills_per_round\.min_opportunities must be an integer\.",
    ):
        load_player_strength_config_from_mapping(payload)


def test_integer_string_min_opportunities_is_accepted() -> None:
    payload = _load_payload()
    payload["components"]["combat"]["metrics"]["kills_per_round"]["min_opportunities"] = "7"

    config = load_player_strength_config_from_mapping(payload)
    kills_per_round = next(metric for metric in config.components["combat"].metrics if metric.metric_id == "kills_per_round")

    assert kills_per_round.min_opportunities == 7


def test_fractional_string_min_opportunities_is_rejected() -> None:
    payload = _load_payload()
    payload["components"]["combat"]["metrics"]["kills_per_round"]["min_opportunities"] = "5.9"

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"components\.combat\.metrics\.kills_per_round\.min_opportunities must be an integer\.",
    ):
        load_player_strength_config_from_mapping(payload)


def test_metric_registry_key_must_match_metric_id() -> None:
    payload = _load_payload()
    custom_registry = dict(METRIC_REGISTRY)
    custom_registry["kills_per_round"] = replace(custom_registry["kills_per_round"], metric_id="kills_per_match")

    with pytest.raises(ValueError, match="Metric registry keys must match MetricDefinition.metric_id"):
        load_player_strength_config_from_mapping(payload, metric_registry=custom_registry)


def test_metric_level_unknown_formula_key_is_rejected() -> None:
    payload = _load_payload()
    payload["components"]["combat"]["metrics"]["kills_per_round"]["formula"] = 'python:__import__("os").system("whoami")'

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"components\.combat\.metrics\.kills_per_round contains unexpected keys: \['formula'\]",
    ):
        load_player_strength_config_from_mapping(payload)


def test_final_config_manual_construct_equals_dataclasses_replace() -> None:
    """Characterization lock (finding 3): the final-config double-construct in
    load_player_strength_config_from_mapping (config.py:517-530) is behaviourally
    identical to dataclasses.replace(config, config_hash=config_hash).

    Task will collapse the explicit 12-field re-construction (all 11
    carried-over fields plus config_hash) into a single dataclasses.replace(...).
    This test asserts that equivalence at HEAD, and additionally pins independent
    literal anchors on the loaded config itself -- so that if 2.1 instead changes
    what load_player_strength_config_from_mapping's LOADER OUTPUT produces (e.g.
    drops/mutates a field before either construction runs), this test catches it
    directly rather than silently passing because both sides were re-derived from
    the same already-broken `loaded` object. Hermetic: pure YAML config load, no
    DB/Trino/network.
    """
    loaded = load_player_strength_config()

    # Independent-literal anchors on the loaded config itself (current HEAD
    # values, read directly from the loader -- not re-derived from `loaded`).
    # These catch a loader-side field-drop/mutation that the equivalence
    # assertions below cannot, because both manual_final and replace_final are
    # built from `loaded` and would inherit the same broken value.
    assert loaded.config_hash == "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"
    assert loaded.gold_schema_version == "canonical_identity_2026_06"
    assert str(loaded.source_config_path).replace("\\", "/").endswith("player_strength_rating/config/player_strength_v1.yaml")
    assert loaded.initial_mu == 25.0
    assert loaded.initial_sigma == 8.333

    # Reconstruct the pre-hash intermediate `config` and the computed hash exactly
    # as load_player_strength_config_from_mapping builds them internally.
    config = replace(loaded, config_hash="")
    config_hash = loaded.config_hash
    assert config_hash  # real config hash (e.g. 550312aab3a6...dc705e), non-empty

    # (a) The explicit 12-field re-construction that config.py:517-530 performs --
    #     this is the code path task 2.1 removes.
    manual_final = PlayerStrengthConfig(
        rating_version=config.rating_version,
        config_hash=config_hash,
        initial_mu=config.initial_mu,
        initial_sigma=config.initial_sigma,
        max_sigma=config.max_sigma,
        inactivity_drift_per_day=config.inactivity_drift_per_day,
        z_clip=config.z_clip,
        dashboard_scale=config.dashboard_scale,
        provisional_thresholds=config.provisional_thresholds,
        components=config.components,
        component_correlations=config.component_correlations,
        missing_component_fill=config.missing_component_fill,
        source_config_path=config.source_config_path,
        gold_schema_version=config.gold_schema_version,
    )

    # (b) The dataclasses.replace collapse that task 2.1 introduces.
    replace_final = replace(config, config_hash=config_hash)

    # Frozen-dataclass field-by-field equality (__eq__).
    assert manual_final == replace_final
    # Both must equal the originally loaded final config too.
    assert manual_final == loaded
    assert replace_final == loaded

    # Identical config_hash across all three.
    assert manual_final.config_hash == replace_final.config_hash == config_hash

    # Explicitly assert the two easy-to-drop trailing fields are preserved
    # (not dropped or mutated) by either construction path.
    assert manual_final.source_config_path == loaded.source_config_path
    assert replace_final.source_config_path == loaded.source_config_path
    assert manual_final.gold_schema_version == loaded.gold_schema_version
    assert replace_final.gold_schema_version == loaded.gold_schema_version


def test_top_level_unknown_key_is_rejected() -> None:
    payload = _load_payload()
    payload["raw_sql"] = "select * from player_stats"

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"config contains unexpected keys: \['raw_sql'\]",
    ):
        load_player_strength_config_from_mapping(payload)


# ---------------------------------------------------------------------------
# Rho matrix + missing-component fills parsed from YAML into config.
# ---------------------------------------------------------------------------
def test_component_correlations_and_fills_parse_from_config() -> None:
    config = load_player_strength_config()

    rho = {(entry.a, entry.b): entry.rho for entry in config.component_correlations}
    assert rho[("combat", "opening")] == pytest.approx(0.632)
    assert rho[("clutch", "utility")] == pytest.approx(-0.053)
    # combat-utility is the documented ~zero pair (skipped by the render guard).
    assert rho[("combat", "utility")] == 0.0
    assert len(config.component_correlations) == 10

    assert config.missing_component_fill.kalman_sigma == pytest.approx(16.666)
    assert config.missing_component_fill.dashboard_uncertainty == pytest.approx(40.0)


def test_malformed_rho_value_is_rejected() -> None:
    payload = _load_payload()
    payload["component_correlations"][0]["rho"] = "not-a-number"

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"component_correlations\[0\]\.rho must be a number\.",
    ):
        load_player_strength_config_from_mapping(payload)


def test_missing_rho_key_is_rejected() -> None:
    payload = _load_payload()
    del payload["component_correlations"][0]["rho"]

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"component_correlations\[0\]\.rho must be a number\.",
    ):
        load_player_strength_config_from_mapping(payload)


def test_unknown_correlation_key_is_rejected() -> None:
    payload = _load_payload()
    payload["component_correlations"][0]["weight"] = 0.5

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"component_correlations\[0\] contains unexpected keys: \['weight'\]",
    ):
        load_player_strength_config_from_mapping(payload)


def test_unknown_correlation_component_is_rejected() -> None:
    payload = _load_payload()
    payload["component_correlations"][0]["a"] = "firepower"

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"component_correlations\[0\]\.a references unknown component 'firepower'\.",
    ):
        load_player_strength_config_from_mapping(payload)


def test_malformed_missing_fill_is_rejected() -> None:
    payload = _load_payload()
    payload["missing_component_fill"]["kalman_sigma"] = "oops"

    with pytest.raises(
        PlayerStrengthConfigError,
        match=r"missing_component_fill\.kalman_sigma must be a number\.",
    ):
        load_player_strength_config_from_mapping(payload)
