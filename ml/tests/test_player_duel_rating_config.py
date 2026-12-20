from __future__ import annotations

from copy import deepcopy
from pathlib import Path
import re
import sys

import pytest
import yaml

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

EXAMPLE_CONFIG = ML_ROOT / "player_duel_rating" / "config" / "duel_rating.example.yaml"

from player_duel_rating.config import (  # noqa: E402
    ConfigurationError,
    expand_grid,
    load_config,
    load_config_from_mapping,
    rating_config_hash,
)


def _valid_configuration() -> dict:
    return {
        "version": 2,
        "data": {
            "silver_prefix": "silver",
            "excluded_weapons": ["C4", "HE grenade", "molotov", "incendiary", "inferno"],
            "window_start": None, "window_end": None, "post_round_kills": "keep",
            "team_rankings": {"host": "ranking-db", "port": 5432, "database": "metadata",
                              "schema": "bronze", "table": "team_rankings"},
        },
        "model": {
            "half_life_days": 90,
            "context_features": ["equipment_difference", "armor_difference",
                                 "side_map", "alive_difference", "blindness_difference", "is_bomb_planted",
                                 "round_decided"],
            "prior_source": "first_match_team_rank", "prior_strength": 1.0, "context_ridge": 0.01,
        },
        "optimizer": {"device": "cpu", "dtype": "float64", "iterations": 500, "tolerance": 0.000001},
        "ranking": {"k": 1.0, "display_min": 0.0, "display_max": 100.0, "min_maps": 20,
                    "map_window_days": 180, "max_days_since_match": 60,
                    "first_as_of": "2026-03-16", "last_as_of": "2026-03-30", "as_of_step_days": 7},
        "evaluation": {"step_days": 30, "horizon_days": 30, "lockbox_start": "2026-05-01", "lockbox_end": "2026-06-30",
                       "max_calibration_error": 0.02, "min_top20_from_top30_teams": 16,
                       "strength_spread_min_duels": 100, "map_auc_margin": 0.0},
        "comparison": {"player_strength": {"schema": "ml", "relation": "legacy_history"},
                       "hltv_ratings": {"schema": "bronze", "performances_table": "map_ratings",
                                        "matches_table": "matches"},
                       "legacy_top_n": 50,
                       "sensitivity": {"half_life_days": [60, 90], "prior_strength": [0.5, 1.0]}},
        "output": {"experiment_location": "C:/test-output"},
    }


def test_the_example_configuration_is_valid() -> None:
    config = load_config(EXAMPLE_CONFIG)

    assert config.version == 2
    assert load_config_from_mapping(config.to_dict()).config_hash == config.config_hash


def test_a_configuration_file_loads_its_values(tmp_path: Path) -> None:
    path = tmp_path / "rating.yaml"
    path.write_text(yaml.safe_dump(_valid_configuration()), encoding="utf-8")

    config = load_config(path)

    assert config.model.half_life_days == 90
    assert config.ranking.min_maps == 20
    assert (config.ranking.first_as_of, config.ranking.last_as_of, config.ranking.as_of_step_days) == (
        "2026-03-16", "2026-03-30", 7)
    assert (config.data.team_rankings.host, config.data.team_rankings.port) == ("ranking-db", 5432)
    assert config.config_hash == load_config_from_mapping(_valid_configuration()).config_hash


@pytest.mark.parametrize(
    ("mutation", "field"),
    [
        (lambda p: p["model"].pop("half_life_days"), r"model\.half_life_days"),
        (lambda p: p["ranking"].update(unexpected=2), r"ranking\.unexpected"),
        (lambda p: p["optimizer"].update(iterations="many"), r"optimizer\.iterations"),
        (lambda p: p["model"].update(half_life_days=0), r"model\.half_life_days"),
        (lambda p: p["ranking"].update(min_maps=0), r"ranking\.min_maps"),
        (lambda p: p["ranking"].pop("first_as_of"), r"ranking\.first_as_of"),
        (lambda p: p["ranking"].update(last_as_of="April"), r"ranking\.last_as_of"),
        (lambda p: p["ranking"].update(first_as_of="2026-04-01", last_as_of="2026-03-01"), r"ranking\.first_as_of"),
        (lambda p: p["ranking"].update(as_of_step_days=0), r"ranking\.as_of_step_days"),
        (lambda p: p["evaluation"].update(max_calibration_error=1.1), r"evaluation\.max_calibration_error"),
        (lambda p: p["evaluation"].update(min_top20_from_top30_teams=21), r"evaluation\.min_top20_from_top30_teams"),
        (lambda p: p["evaluation"].update(strength_spread_min_duels=0), r"evaluation\.strength_spread_min_duels"),
        (lambda p: p["evaluation"].pop("strength_spread_min_duels"), r"evaluation\.strength_spread_min_duels"),
        (lambda p: p["evaluation"].pop("map_auc_margin"), r"evaluation\.map_auc_margin"),
        (lambda p: p["evaluation"].update(map_auc_margin=-0.01), r"evaluation\.map_auc_margin"),
        (lambda p: p["evaluation"].update(map_auc_margin=1.5), r"evaluation\.map_auc_margin"),
        (lambda p: p["output"].update(experiment_location="relative/output"), r"output\.experiment_location"),
        (lambda p: p["optimizer"].update(dtype="float16"), r"optimizer\.dtype"),
        (lambda p: p["optimizer"].pop("dtype"), r"optimizer\.dtype"),
        (lambda p: p["evaluation"].pop("lockbox_end"), r"evaluation\.lockbox_end"),
        (lambda p: p["evaluation"].update(lockbox_months=3), r"evaluation\.lockbox_months"),
        (lambda p: p["evaluation"].update(lockbox_start="May 2026"), r"evaluation\.lockbox_start"),
        (lambda p: p["evaluation"].update(lockbox_end=20260630), r"evaluation\.lockbox_end"),
        (lambda p: p["evaluation"].update(lockbox_start="2026-07-01"), r"evaluation\.lockbox_start"),
        (lambda p: p["data"]["team_rankings"].pop("table"), r"data\.team_rankings\.table"),
        (lambda p: p["data"]["team_rankings"].update(password="x"), r"data\.team_rankings\.password"),
        (lambda p: p["data"]["team_rankings"].update(port="5432"), r"data\.team_rankings\.port"),
        (lambda p: p["data"]["team_rankings"].update(port=70000), r"data\.team_rankings\.port"),
        (lambda p: p["data"]["team_rankings"].update(host="user:secret@ranking-db"), r"data\.team_rankings\.host"),
        (lambda p: p["data"]["team_rankings"].update(table="rankings; drop table x"), r"data\.team_rankings\.table"),
        (lambda p: p["data"].pop("team_rankings"), r"data\.team_rankings"),
        (lambda p: p["data"].update(post_round_kills="ignore"), r"data\.post_round_kills"),
        (lambda p: p["data"].update(post_round_kills=True), r"data\.post_round_kills"),
        (lambda p: p["model"].update(context_features=["equipment_difference", "round_number"]),
         r"model\.context_features\[1\]"),
        (lambda p: p["model"].update(prior_source="no_such_prior_source"), r"model\.prior_source"),
        (lambda p: p["model"].update(prior_source=""), r"model\.prior_source"),
        (lambda p: p["data"].update(post_round_kills="drop"), r"model\.context_features.*data\.post_round_kills"),
    ],
    ids=["missing", "unknown", "wrong-type", "out-of-range-half-life", "out-of-range-eligibility", "missing-first-as-of", "last-as-of-not-a-date",
         "first-as-of-after-last", "zero-as-of-step", "out-of-range-threshold", "top20-out-of-range", "zero-spread-duels", "missing-spread-duels",
         "missing-map-auc-margin", "negative-map-auc-margin", "map-auc-margin-above-one",
         "relative-experiment-location", "unknown-dtype", "missing-dtype", "missing-lockbox-end", "removed-lockbox-months",
         "lockbox-start-not-a-date", "lockbox-end-not-a-string", "lockbox-start-after-end", "missing-rankings-table",
         "unknown-rankings-credential-field", "rankings-port-wrong-type", "rankings-port-out-of-range",
         "rankings-host-with-credentials", "rankings-table-not-an-identifier", "missing-team-rankings",
         "unknown-post-round-policy", "post-round-policy-wrong-type", "unknown-context-feature",
         "unknown-prior-source", "empty-prior-source", "round-decided-with-dropped-post-round-kills"],
)
def test_invalid_configuration_names_the_bad_field(mutation, field: str) -> None:
    payload = _valid_configuration()
    mutation(payload)

    with pytest.raises(ConfigurationError, match=field):
        load_config_from_mapping(payload)


def test_version_one_is_rejected_with_the_replacements_named() -> None:
    payload = _valid_configuration()
    payload["version"] = 1

    with pytest.raises(ConfigurationError) as raised:
        load_config_from_mapping(payload)

    message = str(raised.value)
    assert "version 1" in message and "version: 2" in message
    assert "blindness_difference" in message and "attacker_blind" in message and "helmet_difference" in message


@pytest.mark.parametrize("removed, replacement", [("attacker_blind", "blindness_difference"),
                                                  ("helmet_difference", "remove")])
def test_removed_feature_names_are_rejected_with_the_replacement_named(removed: str, replacement: str) -> None:
    payload = _valid_configuration()
    payload["model"]["context_features"] = [*payload["model"]["context_features"], removed]

    with pytest.raises(ConfigurationError, match=f"{removed} was removed.*{replacement}"):
        load_config_from_mapping(payload)


def test_canonical_hash_is_stable_and_sensitive_to_every_field() -> None:
    payload = _valid_configuration()
    baseline = load_config_from_mapping(payload)
    reordered = {key: payload[key] for key in reversed(payload)}
    equivalent = load_config_from_mapping(reordered)

    assert baseline.config_hash == equivalent.config_hash
    assert baseline.config_hash == rating_config_hash(payload)
    mutations = [
        ("data", "silver_prefix", "other-silver"),
        ("data", "excluded_weapons", ["C4"]),
        ("data", "window_start", "2025-01-01"),
        ("data", "window_end", "2026-01-01"),
        ("data", "post_round_kills", "drop"),  # applied together with a feature list without round_decided
        ("model", "half_life_days", 91),
        ("model", "context_features", ["equipment_difference"]),
        ("model", "prior_strength", 2.0),
        ("optimizer", "device", "cuda"),
        ("optimizer", "dtype", "float32"),
        ("optimizer", "iterations", 501),
        ("optimizer", "tolerance", 0.000002),
        ("ranking", "k", 1.1),
        ("ranking", "display_min", 1.0),
        ("ranking", "display_max", 99.0),
        ("ranking", "min_maps", 21),
        ("ranking", "map_window_days", 181),
        ("ranking", "max_days_since_match", 61),
        ("ranking", "first_as_of", "2026-03-17"),
        ("ranking", "last_as_of", "2026-03-31"),
        ("ranking", "as_of_step_days", 8),
        ("evaluation", "step_days", 31),
        ("evaluation", "horizon_days", 31),
        ("evaluation", "lockbox_start", "2026-05-02"),
        ("evaluation", "lockbox_end", "2026-06-29"),
        ("evaluation", "max_calibration_error", 0.03),
        ("evaluation", "min_top20_from_top30_teams", 15),
        ("evaluation", "min_top20_from_top30_teams", None),
        ("evaluation", "strength_spread_min_duels", 101),
        ("evaluation", "map_auc_margin", 0.01),
        ("comparison", "legacy_top_n", 51),
        ("output", "experiment_location", "C:/other-output"),
    ]
    rankings_mutations = [("host", "other-db"), ("port", 5433), ("database", "other"),
                          ("schema", "other_schema"), ("table", "other_table")]
    for section, key, changed in mutations:
        variant = deepcopy(payload)
        variant[section][key] = changed
        if (section, key) == ("data", "post_round_kills"):
            variant["model"]["context_features"] = [
                name for name in variant["model"]["context_features"] if name != "round_decided"]
        assert load_config_from_mapping(variant).config_hash != baseline.config_hash, f"{section}.{key} omitted from hash"
    comparison_mutations = [("player_strength", "schema", "other"), ("player_strength", "relation", "other"),
                            ("hltv_ratings", "schema", "other"), ("hltv_ratings", "performances_table", "other"),
                            ("hltv_ratings", "matches_table", "other"),
                            ("sensitivity", "half_life_days", [60, 91]), ("sensitivity", "prior_strength", [0.5, 1.5])]
    for section, key, changed in comparison_mutations:
        variant = deepcopy(payload)
        variant["comparison"][section][key] = changed
        assert load_config_from_mapping(variant).config_hash != baseline.config_hash, f"comparison.{section}.{key} omitted from hash"
    for key, changed in rankings_mutations:
        variant = deepcopy(payload)
        variant["data"]["team_rankings"][key] = changed
        assert load_config_from_mapping(variant).config_hash != baseline.config_hash, f"data.team_rankings.{key} omitted from hash"


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        (None, "credentials", "must-not-be-here"),
        ("data", "endpoint", "https://lake.example"),
        ("data", "bucket", "other-lake"),
    ],
)
def test_lake_location_and_secrets_are_rejected_from_configuration(section: str | None, field: str, value: str) -> None:
    """The lake location is the OVH_S3_* environment contract, not configuration; a stale field fails loudly."""
    payload = _valid_configuration()
    (payload if section is None else payload[section])[field] = value
    expected = field if section is None else f"{section}.{field}"

    with pytest.raises(ConfigurationError, match=re.escape(f"{'configuration.' if section is None else ''}{expected} is unknown")):
        load_config_from_mapping(payload)


def test_the_example_configuration_has_no_lake_location() -> None:
    config = load_config(EXAMPLE_CONFIG)

    assert config.data.silver_prefix == "silver"
    assert "endpoint" not in config.data.to_dict() and "bucket" not in config.data.to_dict()


def test_grid_expands_new_fields_and_rejects_invalid_values() -> None:
    base = load_config_from_mapping(_valid_configuration())

    variants = expand_grid(base, {"optimizer.dtype": ["float32", "float64"], "model.half_life_days": [60, 120]})

    assert len({variant.config_hash for variant in variants}) == 4
    with pytest.raises(ConfigurationError, match=r"optimizer\.dtype"):
        expand_grid(base, {"optimizer.dtype": ["float16"]})
    with pytest.raises(ConfigurationError, match=r"model\.prior_source"):
        expand_grid(base, {"model.prior_source": ["first_match_team_rank", "no_such_prior_source"]})


def test_grid_rejects_a_variant_that_drops_post_round_kills_while_round_decided_is_a_feature() -> None:
    base = load_config_from_mapping(_valid_configuration())

    with pytest.raises(ConfigurationError, match=r"model\.context_features.*data\.post_round_kills"):
        expand_grid(base, {"data.post_round_kills": ["keep", "drop"]})
    without_round_decided = {"model.context_features": [["equipment_difference"]]}
    variants = expand_grid(base, {**without_round_decided, "data.post_round_kills": ["keep", "drop"]})
    assert len({variant.config_hash for variant in variants}) == 2


def test_grid_expansion_validates_and_hashes_each_variant() -> None:
    base = load_config_from_mapping(_valid_configuration())

    variants = expand_grid(base, {"model.half_life_days": [60, 120]})

    assert [variant.model.half_life_days for variant in variants] == [60, 120]
    assert len({variant.config_hash for variant in variants}) == 2


@pytest.mark.parametrize(
    ("field_path", "values", "message"),
    [("model.unknown", [1], "model.unknown"), ("model.half_life_days", [], "grid.model.half_life_days")],
)
def test_grid_rejects_unknown_field_or_empty_values(field_path: str, values: list, message: str) -> None:
    base = load_config_from_mapping(_valid_configuration())

    with pytest.raises(ConfigurationError, match=message):
        expand_grid(base, {field_path: values})


@pytest.mark.parametrize(
    ("mutation", "field"),
    [
        (lambda p: p.pop("comparison"), r"configuration\.comparison"),
        (lambda p: p["comparison"].update(extra=1), r"comparison\.extra"),
        (lambda p: p["comparison"].pop("legacy_top_n"), r"comparison\.legacy_top_n"),
        (lambda p: p["comparison"].update(legacy_top_n=0), r"comparison\.legacy_top_n"),
        (lambda p: p["comparison"].update(legacy_top_n=True), r"comparison\.legacy_top_n"),
        (lambda p: p["comparison"]["player_strength"].pop("relation"), r"comparison\.player_strength\.relation"),
        (lambda p: p["comparison"]["player_strength"].update(schema="a;drop"), r"comparison\.player_strength\.schema"),
        (lambda p: p["comparison"]["hltv_ratings"].update(matches_table="x y"), r"comparison\.hltv_ratings\.matches_table"),
        (lambda p: p["comparison"]["hltv_ratings"].pop("performances_table"), r"comparison\.hltv_ratings\.performances_table"),
        (lambda p: p["comparison"]["sensitivity"].update(half_life_days=[]), r"comparison\.sensitivity\.half_life_days"),
        (lambda p: p["comparison"]["sensitivity"].update(half_life_days=[60, 60]), r"comparison\.sensitivity\.half_life_days"),
        (lambda p: p["comparison"]["sensitivity"].update(half_life_days=[0]), r"comparison\.sensitivity\.half_life_days"),
        (lambda p: p["comparison"]["sensitivity"].update(prior_strength=[1.0, 0]), r"comparison\.sensitivity\.prior_strength"),
        (lambda p: p["comparison"]["sensitivity"].update(prior_strength="1.0"), r"comparison\.sensitivity\.prior_strength"),
        (lambda p: p["comparison"]["sensitivity"].pop("prior_strength"), r"comparison\.sensitivity\.prior_strength"),
    ],
)
def test_invalid_comparison_settings_name_the_bad_field(mutation, field: str) -> None:
    payload = _valid_configuration()
    mutation(payload)

    with pytest.raises(ConfigurationError, match=field):
        load_config_from_mapping(payload)


def test_comparison_settings_load_and_the_grid_values_expand() -> None:
    config = load_config_from_mapping(_valid_configuration())

    assert config.comparison.player_strength.relation == "legacy_history"
    assert config.comparison.hltv_ratings.performances_table == "map_ratings"
    assert config.comparison.legacy_top_n == 50
    assert config.comparison.sensitivity.half_life_days == (60, 90)
    assert config.comparison.sensitivity.prior_strength == (0.5, 1.0)
    assert load_config_from_mapping(config.to_dict()).config_hash == config.config_hash


def test_context_ridge_is_required_and_positive() -> None:
    payload = _valid_configuration()
    payload["model"].pop("context_ridge")
    with pytest.raises(ConfigurationError, match="model.context_ridge"):
        load_config_from_mapping(payload)
    payload["model"]["context_ridge"] = 0
    with pytest.raises(ConfigurationError, match="model.context_ridge"):
        load_config_from_mapping(payload)
