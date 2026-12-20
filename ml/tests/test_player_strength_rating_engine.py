from __future__ import annotations

import math
from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "map_prediction_model"))

from player_strength_rating import (  # noqa: E402
    aggregate_component_observations,
    build_player_rating_history,
    load_player_strength_config,
    run_state_space_rating_updates,
    score_expected_metric_observations,
)
from player_strength_rating.expected_models import ExpectedModelConfig  # noqa: E402


def _component_row(
    *,
    player_steam_id: str,
    component: str,
    match_datetime: str,
    match_id: str,
    component_observed: bool,
    component_observation_z: float | None = None,
    component_observation_variance_z: float | None = None,
    component_skip_reason: str | None = None,
) -> dict[str, object]:
    return {
        "player_steam_id": player_steam_id,
        "component": component,
        "match_datetime": match_datetime,
        "match_id": match_id,
        "match_key": match_id,
        "map_partition": f"{match_id}-map1",
        "component_observed": component_observed,
        "component_observation_z": component_observation_z,
        "component_observation_variance_z": component_observation_variance_z,
        "component_skip_reason": component_skip_reason,
    }


def _apply_expected_update(
    *,
    prior_mu: float,
    prior_sigma: float,
    observation_z: float,
    observation_variance_z: float,
    rating_cfg,
) -> tuple[float, float, float, float, float]:
    observation_mu = rating_cfg.initial_mu + (observation_z * rating_cfg.initial_sigma)
    observation_variance = observation_variance_z * (rating_cfg.initial_sigma**2)
    prior_variance = prior_sigma**2
    k_gain = prior_variance / (prior_variance + observation_variance)
    posterior_mu = prior_mu + (k_gain * (observation_mu - prior_mu))
    posterior_variance = (1.0 - k_gain) * prior_variance
    posterior_sigma = math.sqrt(posterior_variance)
    return prior_variance, observation_variance, k_gain, posterior_mu, posterior_sigma


def test_aggregate_component_observations_uses_metric_weights_clipping_and_opportunity_variance() -> None:
    config = load_player_strength_config()
    rows = pd.DataFrame(
        [
            {
                "player_steam_id": "p1",
                "match_datetime": "2026-02-01T12:00:00Z",
                "match_id": "m1",
                "match_key": "m1",
                "map_partition": "m1-map1",
                "component": "combat",
                "metric_id": "kills_per_round",
                "is_observed": True,
                "z_score": 10.0,
                "effective_n": 60.0,
            },
            {
                "player_steam_id": "p1",
                "match_datetime": "2026-02-01T12:00:00Z",
                "match_id": "m1",
                "match_key": "m1",
                "map_partition": "m1-map1",
                "component": "combat",
                "metric_id": "damage_per_round",
                "is_observed": True,
                "z_score": 1.0,
                "effective_n": 24.0,
            },
            {
                "player_steam_id": "p1",
                "match_datetime": "2026-02-01T12:00:00Z",
                "match_id": "m1",
                "match_key": "m1",
                "map_partition": "m1-map1",
                "component": "combat",
                "metric_id": "survival_rate",
                "is_observed": False,
                "z_score": None,
                "effective_n": 0.0,
                "availability_reason": "no_rounds_played",
            },
        ]
    )

    aggregated = aggregate_component_observations(rows, rating_config=config)
    combat = aggregated.iloc[0]

    expected_observation = ((0.45 * config.z_clip) + (0.35 * 1.0)) / (0.45 + 0.35)
    expected_precision = (0.45 * (60.0 / 12.0)) + (0.35 * (24.0 / 12.0))

    assert combat["component"] == "combat"
    assert bool(combat["component_observed"]) is True
    assert combat["component_observation_z"] == pytest.approx(expected_observation)
    assert combat["component_observation_variance_z"] == pytest.approx(1.0 / expected_precision)
    assert combat["observed_metric_ids"] == ("damage_per_round", "kills_per_round")
    assert combat["skipped_metric_ids"] == ("survival_rate",)
    assert combat["metric_availability"][-1] == ("survival_rate", "no_rounds_played")
    assert combat["component_skip_reason"] is None


def test_state_space_updates_match_hand_calculated_two_match_sequence() -> None:
    config = load_player_strength_config()
    history = run_state_space_rating_updates(
        pd.DataFrame(
            [
                _component_row(
                    player_steam_id="p1",
                    component="combat",
                    match_datetime="2026-01-01T12:00:00Z",
                    match_id="m1",
                    component_observed=True,
                    component_observation_z=1.0,
                    component_observation_variance_z=1.0,
                ),
                _component_row(
                    player_steam_id="p1",
                    component="combat",
                    match_datetime="2026-01-03T12:00:00Z",
                    match_id="m2",
                    component_observed=True,
                    component_observation_z=-0.5,
                    component_observation_variance_z=2.0,
                ),
            ]
        ),
        rating_config=config,
    )

    combat = history[history["component"] == "combat"].reset_index(drop=True)

    first_prior_var, first_obs_var, first_k, first_mu, first_sigma = _apply_expected_update(
        prior_mu=config.initial_mu,
        prior_sigma=config.initial_sigma,
        observation_z=1.0,
        observation_variance_z=1.0,
        rating_cfg=config,
    )
    second_prior_sigma = math.sqrt((first_sigma**2) + (2.0 * config.inactivity_drift_per_day))
    second_prior_var, second_obs_var, second_k, second_mu, second_sigma = _apply_expected_update(
        prior_mu=first_mu,
        prior_sigma=second_prior_sigma,
        observation_z=-0.5,
        observation_variance_z=2.0,
        rating_cfg=config,
    )

    assert combat.loc[0, "prior_var"] == pytest.approx(first_prior_var)
    assert combat.loc[0, "observation_variance"] == pytest.approx(first_obs_var)
    assert combat.loc[0, "k_gain"] == pytest.approx(first_k)
    assert combat.loc[0, "mu"] == pytest.approx(first_mu)
    assert combat.loc[0, "sigma"] == pytest.approx(first_sigma)

    assert combat.loc[1, "prior_sigma"] == pytest.approx(second_prior_sigma)
    assert combat.loc[1, "prior_var"] == pytest.approx(second_prior_var)
    assert combat.loc[1, "observation_variance"] == pytest.approx(second_obs_var)
    assert combat.loc[1, "k_gain"] == pytest.approx(second_k)
    assert combat.loc[1, "mu"] == pytest.approx(second_mu)
    assert combat.loc[1, "sigma"] == pytest.approx(second_sigma)
    assert combat.loc[1, "history_depth"] == 2


def test_inactivity_drift_changes_sigma_without_moving_mu() -> None:
    config = load_player_strength_config()
    history = run_state_space_rating_updates(
        pd.DataFrame(
            [
                _component_row(
                    player_steam_id="p1",
                    component="combat",
                    match_datetime="2026-01-01T12:00:00Z",
                    match_id="m1",
                    component_observed=True,
                    component_observation_z=0.5,
                    component_observation_variance_z=1.0,
                ),
                _component_row(
                    player_steam_id="p1",
                    component="combat",
                    match_datetime="2026-01-11T12:00:00Z",
                    match_id="m2",
                    component_observed=False,
                    component_skip_reason="z_score_unavailable",
                ),
            ]
        ),
        rating_config=config,
    )
    combat = history[history["component"] == "combat"].reset_index(drop=True)

    assert bool(combat.loc[1, "component_observed"]) is False
    assert combat.loc[1, "mu"] == pytest.approx(combat.loc[0, "mu"])
    assert combat.loc[1, "sigma"] > combat.loc[0, "sigma"]
    assert combat.loc[1, "days_since_update"] == pytest.approx(10.0)
    assert combat.loc[1, "prior_var"] == pytest.approx((combat.loc[0, "sigma"] ** 2) + (10.0 * config.inactivity_drift_per_day))
    assert combat.loc[1, "component_skip_reason"] == "z_score_unavailable"


def test_same_match_multi_map_rows_collapse_to_one_rating_update() -> None:
    config = load_player_strength_config()
    history = run_state_space_rating_updates(
        pd.DataFrame(
            [
                {
                    **_component_row(
                        player_steam_id="p1",
                        component="combat",
                        match_datetime="2026-01-01T12:00:00Z",
                        match_id="m1",
                        component_observed=True,
                        component_observation_z=1.0,
                        component_observation_variance_z=1.0,
                    ),
                    "map_partition": "m1-map1",
                    "map_name": "mirage",
                },
                {
                    **_component_row(
                        player_steam_id="p1",
                        component="combat",
                        match_datetime="2026-01-01T12:00:00Z",
                        match_id="m1",
                        component_observed=True,
                        component_observation_z=0.0,
                        component_observation_variance_z=1.0,
                    ),
                    "map_partition": "m1-map2",
                    "map_name": "inferno",
                },
            ]
        ),
        rating_config=config,
    )
    combat = history[history["component"] == "combat"].reset_index(drop=True)

    assert len(combat) == 1
    assert combat.loc[0, "history_depth"] == 1
    assert combat.loc[0, "source_map_partitions"] == ("m1-map1", "m1-map2")
    assert combat.loc[0, "source_map_names"] == ("inferno", "mirage")
    assert pd.isna(combat.loc[0, "map_partition"])
    assert pd.isna(combat.loc[0, "map_name"])
    assert combat.loc[0, "component_observation_z"] == pytest.approx(0.5)
    assert combat.loc[0, "component_observation_variance_z"] == pytest.approx(0.5)
    assert combat.loc[0, "mu"] == pytest.approx(config.initial_mu + (0.5 * config.initial_sigma * (2.0 / 3.0)))


def test_same_match_multi_map_rows_collapse_despite_identity_and_team_flicker() -> None:
    """Regression (rating dup double-count): the maps of one (player, match) can carry
    flickering per-map metadata -- a raw display-name variant ("Secret Agent" vs
    "SecretAgent"), a NULL<->value team id, a confirmed<->provisional identity status.
    None of those may participate in the per-match snapshot key; if they do, the match
    splits into multiple snapshots and the engine double-counts it (history_depth inflates).
    They must collapse to ONE update keyed on player_steam_id. See engine.py
    UPDATE_SNAPSHOT_MUTABLE_METADATA_COLUMNS.
    """
    config = load_player_strength_config()
    history = run_state_space_rating_updates(
        pd.DataFrame(
            [
                {
                    **_component_row(
                        player_steam_id="p1",
                        component="combat",
                        match_datetime="2026-01-01T12:00:00Z",
                        match_id="m1",
                        component_observed=True,
                        component_observation_z=1.0,
                        component_observation_variance_z=1.0,
                    ),
                    "map_partition": "m1-map1",
                    "map_name": "mirage",
                    "player_name": "Secret Agent",
                    "player_hltv_id": 2213,
                    "player_identity_status": "confirmed",
                    "player_team_hltv_id": None,
                },
                {
                    **_component_row(
                        player_steam_id="p1",
                        component="combat",
                        match_datetime="2026-01-01T12:00:00Z",
                        match_id="m1",
                        component_observed=True,
                        component_observation_z=0.0,
                        component_observation_variance_z=1.0,
                    ),
                    "map_partition": "m1-map2",
                    "map_name": "inferno",
                    "player_name": "SecretAgent",
                    "player_hltv_id": 2213,
                    "player_identity_status": "provisional",
                    "player_team_hltv_id": 100,
                },
            ]
        ),
        rating_config=config,
    )
    combat = history[history["component"] == "combat"].reset_index(drop=True)

    # The two maps must collapse into ONE update despite the identity/team flicker.
    assert len(combat) == 1
    assert combat.loc[0, "history_depth"] == 1
    assert combat.loc[0, "source_map_count"] == 2
    assert combat.loc[0, "source_map_partitions"] == ("m1-map1", "m1-map2")
    # carried identity metadata is the first-sorted map's value (m1-map1)
    assert combat.loc[0, "player_name"] == "Secret Agent"
    # same opportunity-weighted average as the clean-collapse case (z=1.0 and z=0.0 -> 0.5)
    assert combat.loc[0, "component_observation_z"] == pytest.approx(0.5)


def test_lower_opportunity_observations_move_ratings_less_than_higher_opportunity() -> None:
    config = load_player_strength_config()
    rows = []
    for player_steam_id, effective_n in (("p_low", 6.0), ("p_high", 60.0)):
        for metric_id in ("kills_per_round", "damage_per_round", "survival_rate"):
            rows.append(
                {
                    "player_steam_id": player_steam_id,
                    "match_datetime": "2026-02-01T12:00:00Z",
                    "match_id": f"m-{player_steam_id}",
                    "match_key": f"m-{player_steam_id}",
                    "map_partition": f"m-{player_steam_id}-map1",
                    "component": "combat",
                    "metric_id": metric_id,
                    "is_observed": True,
                    "z_score": 1.5,
                    "effective_n": effective_n,
                }
            )

    result = build_player_rating_history(pd.DataFrame(rows), rating_config=config).history_rows
    combat = result[result["component"] == "combat"].sort_values("player_steam_id").reset_index(drop=True)
    low_row = combat.loc[combat["player_steam_id"] == "p_low"].iloc[0]
    high_row = combat.loc[combat["player_steam_id"] == "p_high"].iloc[0]

    assert low_row["component_observation_variance_z"] > high_row["component_observation_variance_z"]
    assert (low_row["mu"] - config.initial_mu) < (high_row["mu"] - config.initial_mu)


def test_end_to_end_metric_scoring_to_rating_history_skips_unavailable_components() -> None:
    config = load_player_strength_config()
    rows: list[dict[str, object]] = []
    match_payloads = (
        ("m1", "2026-03-01T12:00:00Z", 0.80, 82.0, 0.42),
        ("m2", "2026-03-02T12:00:00Z", 0.95, 88.0, 0.47),
        ("m3", "2026-03-03T12:00:00Z", 0.85, 84.0, 0.44),
    )
    for match_id, match_datetime, kills_value, damage_value, survival_value in match_payloads:
        rows.extend(
            [
                {
                    "rating_version": config.rating_version,
                    "config_hash": config.config_hash,
                    "metric_id": "kills_per_round",
                    "component": "combat",
                    "match_datetime": match_datetime,
                    "match_id": match_id,
                    "match_key": match_id,
                    "map_partition": f"{match_id}-map1",
                    "player_steam_id": "p1",
                    "map_name": "mirage",
                    "side_context": "all",
                    "is_observed": True,
                    "actual_value": kills_value,
                    "effective_n": 20.0,
                },
                {
                    "rating_version": config.rating_version,
                    "config_hash": config.config_hash,
                    "metric_id": "damage_per_round",
                    "component": "combat",
                    "match_datetime": match_datetime,
                    "match_id": match_id,
                    "match_key": match_id,
                    "map_partition": f"{match_id}-map1",
                    "player_steam_id": "p1",
                    "map_name": "mirage",
                    "side_context": "all",
                    "is_observed": True,
                    "actual_value": damage_value,
                    "effective_n": 20.0,
                },
                {
                    "rating_version": config.rating_version,
                    "config_hash": config.config_hash,
                    "metric_id": "survival_rate",
                    "component": "combat",
                    "match_datetime": match_datetime,
                    "match_id": match_id,
                    "match_key": match_id,
                    "map_partition": f"{match_id}-map1",
                    "player_steam_id": "p1",
                    "map_name": "mirage",
                    "side_context": "all",
                    "is_observed": True,
                    "actual_value": survival_value,
                    "effective_n": 20.0,
                },
                {
                    "rating_version": config.rating_version,
                    "config_hash": config.config_hash,
                    "metric_id": "flash_assists_per_round",
                    "component": "utility",
                    "match_datetime": match_datetime,
                    "match_id": match_id,
                    "match_key": match_id,
                    "map_partition": f"{match_id}-map1",
                    "player_steam_id": "p1",
                    "map_name": "mirage",
                    "side_context": "all",
                    "is_observed": False,
                    "actual_value": None,
                    "effective_n": 0.0,
                    "availability_reason": "missing_utility_event_state",
                },
                {
                    "rating_version": config.rating_version,
                    "config_hash": config.config_hash,
                    "metric_id": "utility_damage_per_round",
                    "component": "utility",
                    "match_datetime": match_datetime,
                    "match_id": match_id,
                    "match_key": match_id,
                    "map_partition": f"{match_id}-map1",
                    "player_steam_id": "p1",
                    "map_name": "mirage",
                    "side_context": "all",
                    "is_observed": False,
                    "actual_value": None,
                    "effective_n": 0.0,
                    "availability_reason": "missing_utility_event_state",
                },
            ]
        )

    scored = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=config,
        expected_model_config=ExpectedModelConfig(min_train_rows=1, min_train_windows=1),
    ).scored_rows
    history_result = build_player_rating_history(scored, rating_config=config)
    history = history_result.history_rows

    assert len(history) == 18
    assert {
        "rating_version",
        "config_hash",
        "match_id",
        "map_partition",
        "match_key",
        "match_datetime",
        "player_steam_id",
        "component",
        "mu",
        "sigma",
        "dashboard_rating",
        "dashboard_uncertainty",
        "conservative_rating",
        "history_depth",
        "days_since_update",
        "expected_model_versions",
        "expected_model_config_hashes",
    }.issubset(history.columns)

    utility_rows = history[history["component"] == "utility"].reset_index(drop=True)
    clutch_rows = history[history["component"] == "clutch"].reset_index(drop=True)
    combat_rows = history[history["component"] == "combat"].reset_index(drop=True)

    assert utility_rows["component_observed"].tolist() == [False, False, False]
    assert utility_rows["mu"].tolist() == pytest.approx([config.initial_mu, config.initial_mu, config.initial_mu])
    assert utility_rows["component_skip_reason"].tolist() == [
        "missing_utility_event_state",
        "missing_utility_event_state",
        "missing_utility_event_state",
    ]
    assert clutch_rows["component_observed"].tolist() == [False, False, False]
    assert clutch_rows["mu"].tolist() == pytest.approx([config.initial_mu, config.initial_mu, config.initial_mu])
    assert clutch_rows["component_skip_reason"].tolist() == [
        "component_rows_missing",
        "component_rows_missing",
        "component_rows_missing",
    ]
    assert combat_rows["history_depth"].tolist() == [0, 1, 2]
    assert combat_rows.iloc[1]["mu"] != pytest.approx(config.initial_mu)
    assert combat_rows.iloc[2]["mu"] != pytest.approx(combat_rows.iloc[1]["mu"])
    assert utility_rows.iloc[0]["dashboard_rating"] == pytest.approx(50.0)
    assert utility_rows.iloc[0]["conservative_rating"] == pytest.approx(30.0)


def test_empty_inputs_return_empty_component_and_history_frames() -> None:
    result = build_player_rating_history(pd.DataFrame())

    assert result.component_observations.empty
    assert result.history_rows.empty
    assert {
        "component",
        "component_observed",
        "component_observation_z",
        "component_observation_variance_z",
        "match_datetime",
        "player_steam_id",
    }.issubset(result.component_observations.columns)
    assert {
        "component",
        "mu",
        "sigma",
        "history_depth",
        "days_since_update",
        "source_map_partitions",
    }.issubset(result.history_rows.columns)
