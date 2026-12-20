"""Machine-readable semantic contracts for the CS2 tactics pipeline."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Sequence


TACTICS_CONTRACT_VERSION = "1.1.0"
TACTICS_CONTRACT_KIND = "cs2_tactics_semantic_contract_v1"

MATCH_JOIN_KEYS = ["match_id", "map_partition"]
ROUND_JOIN_KEYS = [*MATCH_JOIN_KEYS, "round_num"]
ALLOWED_SIDES = ["CT", "T"]
CANONICAL_MAP_BUCKETS = [
    "site_A",
    "site_B",
    "approach_A",
    "approach_B",
    "mid",
    "spawn",
    "rotation",
]
SCENARIO_RULE_NAMES = [
    "econ_scenario",
    "rush",
    "retake",
    "score_pressure",
    "opening_duel_loss_ct",
    "t_disadvantage",
]
REQUIRED_PRIMARY_ASSETS = [
    "round_index",
    "lineup_index",
    "economy_mart",
    "tempo_decision_mart",
    "utility_mart",
    "spatial_occupancy_grid",
    "spatial_mart",
    "postplant_mart",
]


def _normalize_identifier(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        if value != value:
            return ""
        if value.is_integer():
            return str(int(value))
    normalized = str(value).strip()
    if normalized.lower() in {"", "nan", "none"}:
        return ""
    return normalized


def resolve_player_identity_token(player: Mapping[str, Any]) -> str:
    """Resolve the canonical player token used by lineup hashing."""

    steam_id = _normalize_identifier(player.get("steam_id_64", ""))
    if steam_id:
        return f"steam:{steam_id}"

    hltv_id = _normalize_identifier(player.get("player_hltv_id", ""))
    if hltv_id:
        return f"hltv:{hltv_id}"

    raise ValueError("Lineup identity requires player_hltv_id or steam_id_64 for every player.")


def resolve_lineup_identity_tokens(players: Sequence[Mapping[str, Any]], expected_players: int = 5) -> tuple[str, ...]:
    """Return a stable sorted player-token tuple for lineup hashing."""

    tokens = [resolve_player_identity_token(player) for player in players]
    if len(tokens) != expected_players:
        raise ValueError(f"Expected exactly {expected_players} players for lineup identity, got {len(tokens)}.")
    if len(set(tokens)) != len(tokens):
        raise ValueError(f"Lineup identity players must be unique. Got duplicate tokens: {tokens}")
    return tuple(sorted(tokens))


def build_lineup_id(players: Sequence[Mapping[str, Any]]) -> str:
    """Build the stable lineup_id hash from the sorted active five-player token set."""

    payload = "|".join(resolve_lineup_identity_tokens(players))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


TACTICS_CONTRACT: dict[str, Any] = {
    "contract_version": TACTICS_CONTRACT_VERSION,
    "contract_kind": TACTICS_CONTRACT_KIND,
    "identity": {
        "match_join_keys": MATCH_JOIN_KEYS,
        "round_join_keys": ROUND_JOIN_KEYS,
        "map_partition_description": "Stable per-match map slice used to join every tactics asset back to match_metadata.",
        "side_identity": {
            "side_column": "team",
            "org_identity_column": "clan_name",
            "allowed_side_values": ALLOWED_SIDES,
            "rules": [
                "Use team only for side identity and side-conditioned metrics.",
                "Use clan_name for organization identity, aggregation labels, and analyst outputs.",
                "Never infer organization identity from team because team is only CT or T in this subsystem.",
            ],
        },
        "lineup_identity": {
            "lineup_id_column": "lineup_id",
            "lineup_index_column": "lineup_index",
            "hash_algorithm": "sha256",
            "expected_active_players": 5,
            "sort_order": "ascending lexical on canonical player token",
            "player_token_preference": ["steam_id_64", "player_hltv_id"],
            "player_token_prefixes": {
                "steam_id_64": "steam:",
                "player_hltv_id": "hltv:",
            },
            "hash_input_format": "canonical_player_token joined by '|' after sorting",
            "stability_scope": "stable within a single match_id and map_partition for one clan_name x team side",
        },
    },
    "map_semantics": {
        "bucket_column": "map_semantic_bucket",
        "canonical_buckets": CANONICAL_MAP_BUCKETS,
        "normalization_order": [
            "Explicit bomb_site normalization to site_A/site_B when present",
            "Per-map alias dictionary lookup from player_last_place_name or bombsite callouts",
            "Generic token rules for mid, spawn, and rotation buckets",
            "Validation failure if a configured alias resolves outside the canonical buckets",
        ],
        "generic_aliases": {
            "site_A": ["a", "a site", "bombsitea", "sitea"],
            "site_B": ["b", "b site", "bombsiteb", "siteb"],
            "approach_A": ["a main", "a ramp", "a apps", "a lobby", "a short", "long a"],
            "approach_B": ["b main", "b ramp", "b apps", "b lobby", "b short", "long b"],
            "mid": ["mid", "middle", "connector", "con"],
            "spawn": ["spawn", "t spawn", "ct spawn", "start"],
            "rotation": ["rotate", "rotation", "heaven", "market", "jungle", "vents", "ladder"],
        },
        "alias_dictionary_contract": {
            "path": "cs2_tactics/config/map_callout_aliases.template.json",
            "required_top_level_keys": ["map_name", "aliases"],
            "required_alias_groups": CANONICAL_MAP_BUCKETS,
            "notes": "Follow-on tasks should materialize one file per map using the template shape and bucket set above.",
        },
    },
    "scenario_rules": {
        "econ_scenario": {
            "source_table": "team_states",
            "metric": "equipment_value_at_or_after_freeze_end",
            "operator": "bucket",
            "buckets": [
                {"label": "full_eco", "min_inclusive": 0, "max_exclusive": 5000},
                {"label": "semi_eco", "min_inclusive": 5000, "max_exclusive": 10000},
                {"label": "semi_buy", "min_inclusive": 10000, "max_exclusive": 20000},
                {"label": "full_buy", "min_inclusive": 20000, "max_exclusive": None},
            ],
            "team_scope": "current side in the round-level mart row",
        },
        "rush": {
            "source_tables": ["round_events", "team_states", "player_states"],
            "anchor_event": "freeze_end",
            "site_commit_window_seconds": 25,
            "convergence_window_seconds": 8,
            "min_t_players": 4,
            "team_scope": "T",
            "definition": "Site commitment within 25 seconds of freeze end plus at least 4 Ts converging on one site within 8 seconds.",
        },
        "retake": {
            "source_tables": ["bomb_plant_events", "player_states"],
            "requires_bomb_plant": True,
            "team_scope": "CT",
            "definition": "Bomb planted plus CT re-entry into the planted site after plant.",
        },
        "score_pressure": {
            "source_table": "round_events",
            "metric": "round_start_score_diff_from_team_perspective",
            "operator": "less_than_or_equal",
            "threshold": -5,
            "definition": "Team is trailing by at least 5 rounds at round start.",
        },
        "opening_duel_loss_ct": {
            "source_table": "kill_events",
            "anchor_event": "first_non_team_kill",
            "victim_side": "CT",
            "analysis_window_seconds": 20,
            "definition": "First non-team kill in the round is against CT, then analyze the next 20 seconds.",
        },
        "t_disadvantage": {
            "source_table": "team_states",
            "team_scope": "T",
            "metric": "alive_differential_from_t_perspective",
            "buckets": {
                "minus_1": -1,
                "minus_2": -2,
                "minus_3_or_worse_max": -3,
            },
            "definition": "T alive differential is -1, -2, or <= -3.",
        },
    },
    "storage_layout": {
        "package_root": "cs2_tactics",
        "contracts_module": "cs2_tactics/semantic_contract.py",
        "sql_root": "cs2_tactics/sql",
        "config_root": "cs2_tactics/config",
        "tests": [
            "tests/test_cs2_tactics_contract.py",
            "tests/test_cs2_tactics_state_windows.py",
            "tests/test_cs2_tactics_spatial.py",
            "tests/test_cs2_tactics_acceptance.py",
            "tests/test_cs2_tactics_role_models.py",
        ],
        "mart_build_order": [
            "round_index",
            "lineup_index",
            "team_state_windows",
            "player_state_windows",
            "spatial_occupancy_grid",
            "economy_mart",
            "tempo_decision_mart",
            "utility_mart",
            "spatial_mart",
            "postplant_mart",
            "round_scenario_features",
            "player_role_features",
            "team_map_profile_features",
            "prototype_round_index",
            "round_scenario_embedding",
            "spatial_embedding",
            "scenario_cluster_membership",
            "utility_motif_weights",
            "scenario_prototype_distance",
            "scenario_model_registry",
            "player_role_profile",
            "team_map_profile",
            "team_similarity",
            "cluster_stability_evidence",
            "temporal_robustness_evidence",
            "nearest_neighbor_sanity",
            "tactic_cards",
            "demo_workflow_artifacts",
        ],
    },
    "assets": {
        "round_index": {
            "asset_kind": "base_index",
            "primary_keys": ROUND_JOIN_KEYS,
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": [
                "match_metadata",
                "round_events",
                "freeze_events",
                "bomb_plant_events",
                "bomb_defuses",
                "kill_events",
            ],
            "completeness_checks": [
                {
                    "name": "unique_round_keys",
                    "severity": "error",
                    "description": "Each match_id x map_partition x round_num must appear at most once in the base round index.",
                },
                {
                    "name": "rounds_have_match_metadata",
                    "severity": "error",
                    "description": "Every round row must resolve to exactly one match_metadata row on match_id x map_partition.",
                },
                {
                    "name": "freeze_event_coverage",
                    "severity": "warn",
                    "description": "Track rounds missing freeze_end_tick after joining freeze_events.",
                },
                {
                    "name": "orphan_event_rows",
                    "severity": "warn",
                    "description": "Track bomb_plant_events, bomb_defuses, and kill_events rows that do not resolve to a round row.",
                },
            ],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "round_index", "dtype": "INTEGER"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "t_clan_name", "dtype": "STRING"},
                {"name": "ct_clan_name", "dtype": "STRING"},
                {"name": "t_score_start", "dtype": "INTEGER"},
                {"name": "ct_score_start", "dtype": "INTEGER"},
                {"name": "freeze_end_tick", "dtype": "INTEGER"},
                {"name": "bomb_planted", "dtype": "BOOLEAN"},
                {"name": "plant_tick", "dtype": "INTEGER"},
                {"name": "bomb_site", "dtype": "STRING"},
                {"name": "winning_side", "dtype": "STRING"},
                {"name": "first_kill_tick", "dtype": "INTEGER"},
                {"name": "first_kill_attacker_side", "dtype": "STRING"},
                {"name": "first_kill_victim_side", "dtype": "STRING"},
            ],
        },
        "lineup_index": {
            "asset_kind": "base_index",
            "primary_keys": [*MATCH_JOIN_KEYS, "clan_name", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["match_metadata", "player_states"],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "player_tokens", "dtype": "ARRAY<STRING>"},
                {"name": "active_player_count", "dtype": "INTEGER"},
                {"name": "lineup_hash_version", "dtype": "STRING"},
            ],
        },
        "team_state_windows": {
            "asset_kind": "aggregate",
            "primary_keys": [*ROUND_JOIN_KEYS, "lineup_id", "team", "window_name"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "team_states"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "window_name", "dtype": "STRING"},
                {"name": "anchor_source", "dtype": "STRING"},
                {"name": "state_source", "dtype": "STRING"},
                {"name": "anchor_tick", "dtype": "INTEGER"},
                {"name": "window_start_tick", "dtype": "INTEGER"},
                {"name": "window_end_tick", "dtype": "INTEGER"},
                {"name": "window_duration_ticks", "dtype": "INTEGER"},
                {"name": "context_bomb_site", "dtype": "STRING"},
                {"name": "context_first_kill_attacker_side", "dtype": "STRING"},
                {"name": "context_first_kill_victim_side", "dtype": "STRING"},
                {"name": "sampled_ticks", "dtype": "INTEGER"},
                {"name": "alive_count_min", "dtype": "INTEGER"},
                {"name": "alive_count_max", "dtype": "INTEGER"},
                {"name": "alive_count_mean", "dtype": "DOUBLE"},
                {"name": "team_money_start", "dtype": "INTEGER"},
                {"name": "team_money_end", "dtype": "INTEGER"},
                {"name": "team_money_mean", "dtype": "DOUBLE"},
                {"name": "equipment_value_start", "dtype": "INTEGER"},
                {"name": "equipment_value_end", "dtype": "INTEGER"},
                {"name": "equipment_value_mean", "dtype": "DOUBLE"},
            ],
        },
        "player_state_windows": {
            "asset_kind": "aggregate",
            "primary_keys": [*ROUND_JOIN_KEYS, "lineup_id", "player_token", "window_name", "raw_place_name"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "player_states"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "window_name", "dtype": "STRING"},
                {"name": "anchor_source", "dtype": "STRING"},
                {"name": "state_source", "dtype": "STRING"},
                {"name": "anchor_tick", "dtype": "INTEGER"},
                {"name": "window_start_tick", "dtype": "INTEGER"},
                {"name": "window_end_tick", "dtype": "INTEGER"},
                {"name": "window_duration_ticks", "dtype": "INTEGER"},
                {"name": "player_token", "dtype": "STRING"},
                {"name": "raw_place_name", "dtype": "STRING"},
                {"name": "map_semantic_bucket", "dtype": "STRING"},
                {"name": "sampled_ticks", "dtype": "INTEGER"},
                {"name": "occupancy_ticks", "dtype": "INTEGER"},
                {"name": "occupancy_share", "dtype": "DOUBLE"},
                {"name": "alive_ticks", "dtype": "INTEGER"},
                {"name": "alive_share", "dtype": "DOUBLE"},
            ],
        },
        "spatial_occupancy_grid": {
            "asset_kind": "aggregate",
            "primary_keys": [*ROUND_JOIN_KEYS, "lineup_id", "player_token", "phase_bucket", "grid_cell_id"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "team_state_windows", "player_state_windows"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "player_token", "dtype": "STRING"},
                {"name": "phase_bucket", "dtype": "STRING"},
                {"name": "alive_state_bucket", "dtype": "STRING"},
                {"name": "map_semantic_bucket", "dtype": "STRING"},
                {"name": "grid_cell_id", "dtype": "STRING"},
                {"name": "grid_cell_label", "dtype": "STRING"},
                {"name": "grid_row", "dtype": "INTEGER"},
                {"name": "grid_col", "dtype": "INTEGER"},
                {"name": "occupancy_value", "dtype": "DOUBLE"},
                {"name": "alive_value", "dtype": "DOUBLE"},
            ],
        },
        "economy_mart": {
            "asset_kind": "mart",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "economy_events", "team_states"],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "econ_scenario_bucket", "dtype": "STRING"},
                {"name": "scenario_score_pressure", "dtype": "BOOLEAN"},
                {"name": "scenario_rush", "dtype": "BOOLEAN"},
                {"name": "team_money", "dtype": "INTEGER"},
                {"name": "equipment_value", "dtype": "INTEGER"},
                {"name": "buy_composition", "dtype": "STRING"},
                {"name": "prior_3_round_econ_transition", "dtype": "STRING"},
                {"name": "streak_state", "dtype": "STRING"},
                {"name": "retake_decision_under_econ_scenario", "dtype": "STRING"},
            ],
        },
        "tempo_decision_mart": {
            "asset_kind": "mart",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "team_states", "kill_events"],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_rush", "dtype": "BOOLEAN"},
                {"name": "scenario_opening_duel_loss_ct", "dtype": "BOOLEAN"},
                {"name": "scenario_score_pressure", "dtype": "BOOLEAN"},
                {"name": "scenario_t_disadvantage_bucket", "dtype": "STRING"},
                {"name": "freeze_end_to_site_commit_seconds", "dtype": "DOUBLE"},
                {"name": "first_contact_seconds", "dtype": "DOUBLE"},
                {"name": "commit_after_opening_loss", "dtype": "STRING"},
                {"name": "disadvantage_response_label", "dtype": "STRING"},
                {"name": "score_pressure_delta", "dtype": "DOUBLE"},
            ],
        },
        "utility_mart": {
            "asset_kind": "mart",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "grenade_type"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "grenade_events"],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "grenade_type", "dtype": "STRING"},
                {"name": "grenade_count", "dtype": "INTEGER"},
                {"name": "throw_origin_bucket", "dtype": "STRING"},
                {"name": "landing_bucket", "dtype": "STRING"},
                {"name": "timing_window", "dtype": "STRING"},
                {"name": "site_target_bucket", "dtype": "STRING"},
                {"name": "site_target_density", "dtype": "DOUBLE"},
                {"name": "flash_pattern", "dtype": "STRING"},
                {"name": "smoke_share_vs_field", "dtype": "DOUBLE"},
            ],
        },
        "spatial_mart": {
            "asset_kind": "mart",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "phase_bucket", "map_semantic_bucket"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "team_state_windows", "spatial_occupancy_grid"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "phase_bucket", "dtype": "STRING"},
                {"name": "alive_state_bucket", "dtype": "STRING"},
                {"name": "map_semantic_bucket", "dtype": "STRING"},
                {"name": "occupancy_value", "dtype": "DOUBLE"},
                {"name": "rotation_bucket", "dtype": "STRING"},
                {"name": "ct_site_responsibility_share", "dtype": "DOUBLE"},
                {"name": "push_depth", "dtype": "DOUBLE"},
                {"name": "multi_player_push_frequency", "dtype": "DOUBLE"},
                {"name": "passive_hold_share", "dtype": "DOUBLE"},
            ],
        },
        "postplant_mart": {
            "asset_kind": "mart",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_index", "lineup_index", "bomb_plant_events", "grenade_events", "player_states"],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_retake", "dtype": "BOOLEAN"},
                {"name": "planted_site_bucket", "dtype": "STRING"},
                {"name": "ct_reentry_seconds", "dtype": "DOUBLE"},
                {"name": "retake_path_bucket", "dtype": "STRING"},
                {"name": "postplant_utility_count", "dtype": "INTEGER"},
                {"name": "retake_decision", "dtype": "STRING"},
                {"name": "alive_disadvantage_bucket", "dtype": "STRING"},
                {"name": "economy_disadvantage_flag", "dtype": "BOOLEAN"},
            ],
        },
        "round_scenario_features": {
            "asset_kind": "feature_table",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "scenario_type"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["economy_mart", "tempo_decision_mart", "utility_mart", "spatial_mart", "postplant_mart"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "source_asset", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "numeric_feature_names", "dtype": "ARRAY<STRING>"},
                {"name": "numeric_feature_vector", "dtype": "ARRAY<DOUBLE>"},
                {"name": "sparse_feature_keys", "dtype": "ARRAY<STRING>"},
                {"name": "sparse_feature_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "embedding_input_text", "dtype": "STRING"},
                {"name": "prototype_lookup_key", "dtype": "STRING"},
                {"name": "prototype_metadata", "dtype": "JSON"},
            ],
        },
        "player_role_features": {
            "asset_kind": "feature_table",
            "primary_keys": [*MATCH_JOIN_KEYS, "lineup_id", "player_token", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["spatial_occupancy_grid", "lineup_index"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "player_token", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "rounds_played", "dtype": "INTEGER"},
                {"name": "occupancy_feature_keys", "dtype": "ARRAY<STRING>"},
                {"name": "occupancy_vector", "dtype": "ARRAY<DOUBLE>"},
                {"name": "embedding_input_text", "dtype": "STRING"},
                {"name": "prototype_lookup_key", "dtype": "STRING"},
            ],
        },
        "team_map_profile_features": {
            "asset_kind": "feature_table",
            "primary_keys": [*MATCH_JOIN_KEYS, "lineup_id", "clan_name", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_scenario_features", "player_role_features"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "round_count", "dtype": "INTEGER"},
                {"name": "profile_feature_vector", "dtype": "ARRAY<DOUBLE>"},
                {"name": "scenario_feature_keys", "dtype": "ARRAY<STRING>"},
                {"name": "scenario_feature_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "role_feature_keys", "dtype": "ARRAY<STRING>"},
                {"name": "role_feature_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "embedding_input_text", "dtype": "STRING"},
            ],
        },
        "round_scenario_embedding": {
            "asset_kind": "model_output",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "scenario_type"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_scenario_features"],
            "columns": [
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "embedding", "dtype": "ARRAY<DOUBLE>"},
                {"name": "soft_membership", "dtype": "ARRAY<DOUBLE>"},
            ],
        },
        "scenario_cluster_membership": {
            "asset_kind": "model_output",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "scenario_type", "artifact_key"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_scenario_features", "round_scenario_embedding"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "artifact_key", "dtype": "STRING"},
                {"name": "model_family", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "cluster_labels", "dtype": "ARRAY<STRING>"},
                {"name": "primary_cluster_label", "dtype": "STRING"},
                {"name": "soft_membership", "dtype": "ARRAY<DOUBLE>"},
            ],
        },
        "utility_motif_weights": {
            "asset_kind": "model_output",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "scenario_type", "artifact_key"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_scenario_features", "round_scenario_embedding"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "artifact_key", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "motif_labels", "dtype": "ARRAY<STRING>"},
                {"name": "motif_weights", "dtype": "ARRAY<DOUBLE>"},
            ],
        },
        "scenario_prototype_distance": {
            "asset_kind": "model_output",
            "primary_keys": [*ROUND_JOIN_KEYS, "clan_name", "team", "scenario_type", "artifact_key"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_scenario_features", "round_scenario_embedding", "prototype_round_index"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "artifact_key", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "prototype_lookup_keys", "dtype": "ARRAY<STRING>"},
                {"name": "prototype_distances", "dtype": "ARRAY<DOUBLE>"},
            ],
        },
        "scenario_model_registry": {
            "asset_kind": "registry",
            "primary_keys": ["scenario_type", "team_scope", "artifact_key"],
            "partition_keys": [],
            "depends_on": ["round_scenario_features"],
            "columns": [
                {"name": "artifact_key", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "team_scope", "dtype": "STRING"},
                {"name": "model_family", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "artifact_path", "dtype": "STRING"},
                {"name": "metadata_path", "dtype": "STRING"},
                {"name": "cluster_labels", "dtype": "ARRAY<STRING>"},
                {"name": "prototype_lookup_keys", "dtype": "ARRAY<STRING>"},
                {"name": "motif_labels", "dtype": "ARRAY<STRING>"},
                {"name": "embedding_dimension", "dtype": "INTEGER"},
                {"name": "training_row_count", "dtype": "INTEGER"},
            ],
        },
        "spatial_embedding": {
            "asset_kind": "model_output",
            "primary_keys": ["lineup_id", "player_id", "map_name", "side", "analysis_window"],
            "partition_keys": ["match_date", "map_name"],
            "depends_on": ["player_role_features"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "side", "dtype": "STRING"},
                {"name": "player_id", "dtype": "STRING"},
                {"name": "analysis_window", "dtype": "STRING"},
                {"name": "prototype_lookup_key", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "embedding_scope_key", "dtype": "STRING"},
                {"name": "embedding_dimension", "dtype": "INTEGER"},
                {"name": "spatial_embedding", "dtype": "ARRAY<DOUBLE>"},
                {"name": "explained_variance_ratio", "dtype": "ARRAY<DOUBLE>"},
            ],
        },
        "player_role_profile": {
            "asset_kind": "model_output",
            "primary_keys": ["lineup_id", "player_id", "map_name", "side", "analysis_window"],
            "partition_keys": ["match_date", "map_name"],
            "depends_on": ["player_role_features"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "player_id", "dtype": "STRING"},
                {"name": "side", "dtype": "STRING"},
                {"name": "analysis_window", "dtype": "STRING"},
                {"name": "prototype_lookup_key", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "embedding_scope_key", "dtype": "STRING"},
                {"name": "primary_role_cluster", "dtype": "STRING"},
                {"name": "secondary_role_cluster", "dtype": "STRING"},
                {"name": "primary_role_tag", "dtype": "STRING"},
                {"name": "secondary_role_tag", "dtype": "STRING"},
                {"name": "role_cluster_labels", "dtype": "ARRAY<STRING>"},
                {"name": "soft_role_membership", "dtype": "ARRAY<DOUBLE>"},
                {"name": "role_cluster_distances", "dtype": "ARRAY<DOUBLE>"},
                {"name": "site_a_responsibility", "dtype": "DOUBLE"},
                {"name": "site_b_responsibility", "dtype": "DOUBLE"},
                {"name": "mid_responsibility", "dtype": "DOUBLE"},
                {"name": "aggression_score", "dtype": "DOUBLE"},
                {"name": "passivity_score", "dtype": "DOUBLE"},
                {"name": "role_tag_summary", "dtype": "JSON"},
            ],
        },
        "team_map_profile": {
            "asset_kind": "model_output",
            "primary_keys": [*MATCH_JOIN_KEYS, "lineup_id", "clan_name", "team"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": [
                "team_map_profile_features",
                "round_scenario_embedding",
                "scenario_cluster_membership",
                "scenario_prototype_distance",
                "prototype_round_index",
            ],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "round_count", "dtype": "INTEGER"},
                {"name": "opposite_side", "dtype": "STRING"},
                {"name": "scenario_rate_labels", "dtype": "ARRAY<STRING>"},
                {"name": "scenario_rates", "dtype": "ARRAY<DOUBLE>"},
                {"name": "scenario_mix_labels", "dtype": "ARRAY<STRING>"},
                {"name": "scenario_mix_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "role_tendency_keys", "dtype": "ARRAY<STRING>"},
                {"name": "role_tendency_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "prototype_lookup_keys", "dtype": "ARRAY<STRING>"},
                {"name": "prototype_distance_means", "dtype": "ARRAY<DOUBLE>"},
                {"name": "representative_rounds", "dtype": "JSON"},
                {"name": "adaptation_delta_labels", "dtype": "ARRAY<STRING>"},
                {"name": "adaptation_delta_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "team_embedding_feature_names", "dtype": "ARRAY<STRING>"},
                {"name": "team_embedding", "dtype": "ARRAY<DOUBLE>"},
            ],
        },
        "prototype_round_index": {
            "asset_kind": "retrieval_index",
            "primary_keys": ["prototype_lookup_key"],
            "partition_keys": ["match_date", *MATCH_JOIN_KEYS],
            "depends_on": ["round_scenario_features"],
            "columns": [
                {"name": "prototype_lookup_key", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "round_num", "dtype": "INTEGER"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "source_asset", "dtype": "STRING"},
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "numeric_feature_names", "dtype": "ARRAY<STRING>"},
                {"name": "numeric_feature_vector", "dtype": "ARRAY<DOUBLE>"},
                {"name": "sparse_feature_keys", "dtype": "ARRAY<STRING>"},
                {"name": "sparse_feature_values", "dtype": "ARRAY<DOUBLE>"},
                {"name": "embedding_input_text", "dtype": "STRING"},
                {"name": "prototype_metadata", "dtype": "JSON"},
            ],
        },
        "team_similarity": {
            "asset_kind": "model_output",
            "primary_keys": ["reference_match_id", "reference_map_partition", "reference_lineup_id", "candidate_lineup_id"],
            "partition_keys": ["match_date", "reference_match_id", "reference_map_partition"],
            "depends_on": ["team_map_profile"],
            "columns": [
                {"name": "match_date", "dtype": "DATE"},
                {"name": "reference_match_id", "dtype": "STRING"},
                {"name": "reference_map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "reference_lineup_id", "dtype": "STRING"},
                {"name": "reference_lineup_index", "dtype": "INTEGER"},
                {"name": "reference_clan_name", "dtype": "STRING"},
                {"name": "reference_team", "dtype": "STRING"},
                {"name": "candidate_match_date", "dtype": "DATE"},
                {"name": "candidate_match_id", "dtype": "STRING"},
                {"name": "candidate_map_partition", "dtype": "STRING"},
                {"name": "candidate_lineup_id", "dtype": "STRING"},
                {"name": "candidate_lineup_index", "dtype": "INTEGER"},
                {"name": "candidate_clan_name", "dtype": "STRING"},
                {"name": "candidate_team", "dtype": "STRING"},
                {"name": "comparison_context", "dtype": "STRING"},
                {"name": "distance_metric", "dtype": "STRING"},
                {"name": "divergence_metric", "dtype": "STRING"},
                {"name": "scenario_mix_divergence", "dtype": "DOUBLE"},
                {"name": "role_cosine_distance", "dtype": "DOUBLE"},
                {"name": "adaptation_delta_distance", "dtype": "DOUBLE"},
                {"name": "prototype_overlap_distance", "dtype": "DOUBLE"},
                {"name": "overall_distance", "dtype": "DOUBLE"},
                {"name": "similarity_score", "dtype": "DOUBLE"},
                {"name": "shared_prototype_count", "dtype": "INTEGER"},
                {"name": "distance_components", "dtype": "JSON"},
            ],
        },
        "cluster_stability_evidence": {
            "asset_kind": "acceptance_report",
            "primary_keys": ["map_name", "scenario_type", "primary_cluster_label"],
            "partition_keys": ["map_name", "scenario_type"],
            "depends_on": [
                "round_scenario_features",
                "round_scenario_embedding",
                "scenario_cluster_membership",
                "scenario_prototype_distance",
            ],
            "columns": [
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "artifact_key", "dtype": "STRING"},
                {"name": "primary_cluster_label", "dtype": "STRING"},
                {"name": "cluster_support_rounds", "dtype": "INTEGER"},
                {"name": "bootstrap_iterations", "dtype": "INTEGER"},
                {"name": "bootstrap_sample_size", "dtype": "INTEGER"},
                {"name": "mean_membership_confidence", "dtype": "DOUBLE"},
                {"name": "mean_primary_prototype_distance", "dtype": "DOUBLE"},
                {"name": "bootstrap_centroid_distance_mean", "dtype": "DOUBLE"},
                {"name": "bootstrap_centroid_distance_std", "dtype": "DOUBLE"},
                {"name": "bootstrap_support_ratio_mean", "dtype": "DOUBLE"},
                {"name": "stability_score", "dtype": "DOUBLE"},
                {"name": "stability_pass", "dtype": "BOOLEAN"},
                {"name": "evidence_round_keys", "dtype": "JSON"},
            ],
        },
        "temporal_robustness_evidence": {
            "asset_kind": "acceptance_report",
            "primary_keys": [
                "map_name",
                "scenario_type",
                "lineup_id",
                "team",
                "reference_match_id",
                "comparison_match_id",
            ],
            "partition_keys": ["map_name", "scenario_type"],
            "depends_on": ["team_map_profile"],
            "columns": [
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "reference_match_date", "dtype": "DATE"},
                {"name": "reference_match_id", "dtype": "STRING"},
                {"name": "reference_map_partition", "dtype": "STRING"},
                {"name": "comparison_match_date", "dtype": "DATE"},
                {"name": "comparison_match_id", "dtype": "STRING"},
                {"name": "comparison_map_partition", "dtype": "STRING"},
                {"name": "reference_primary_cluster_label", "dtype": "STRING"},
                {"name": "comparison_primary_cluster_label", "dtype": "STRING"},
                {"name": "scenario_mix_divergence", "dtype": "DOUBLE"},
                {"name": "prototype_overlap_ratio", "dtype": "DOUBLE"},
                {"name": "scenario_rate_delta", "dtype": "DOUBLE"},
                {"name": "temporal_robustness_score", "dtype": "DOUBLE"},
                {"name": "temporal_pass", "dtype": "BOOLEAN"},
            ],
        },
        "nearest_neighbor_sanity": {
            "asset_kind": "acceptance_report",
            "primary_keys": [
                "reference_match_id",
                "reference_map_partition",
                "reference_round_num",
                "scenario_type",
                "neighbor_rank",
            ],
            "partition_keys": ["reference_match_date", "reference_match_id", "reference_map_partition"],
            "depends_on": [
                "round_scenario_embedding",
                "scenario_cluster_membership",
                "scenario_prototype_distance",
            ],
            "columns": [
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "reference_match_date", "dtype": "DATE"},
                {"name": "reference_match_id", "dtype": "STRING"},
                {"name": "reference_map_partition", "dtype": "STRING"},
                {"name": "reference_round_num", "dtype": "INTEGER"},
                {"name": "reference_lineup_id", "dtype": "STRING"},
                {"name": "reference_clan_name", "dtype": "STRING"},
                {"name": "reference_team", "dtype": "STRING"},
                {"name": "reference_primary_cluster_label", "dtype": "STRING"},
                {"name": "neighbor_rank", "dtype": "INTEGER"},
                {"name": "neighbor_match_date", "dtype": "DATE"},
                {"name": "neighbor_match_id", "dtype": "STRING"},
                {"name": "neighbor_map_partition", "dtype": "STRING"},
                {"name": "neighbor_round_num", "dtype": "INTEGER"},
                {"name": "neighbor_lineup_id", "dtype": "STRING"},
                {"name": "neighbor_clan_name", "dtype": "STRING"},
                {"name": "neighbor_team", "dtype": "STRING"},
                {"name": "neighbor_primary_cluster_label", "dtype": "STRING"},
                {"name": "neighbor_distance", "dtype": "DOUBLE"},
                {"name": "same_cluster", "dtype": "BOOLEAN"},
                {"name": "shared_prototype_overlap_ratio", "dtype": "DOUBLE"},
            ],
        },
        "tactic_cards": {
            "asset_kind": "analyst_output",
            "primary_keys": ["match_id", "map_partition", "lineup_id", "team", "scenario_type"],
            "partition_keys": ["match_date", "match_id", "map_partition"],
            "depends_on": [
                "round_scenario_features",
                "round_scenario_embedding",
                "scenario_cluster_membership",
                "scenario_prototype_distance",
                "team_map_profile",
            ],
            "columns": [
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "match_date", "dtype": "DATE"},
                {"name": "match_id", "dtype": "STRING"},
                {"name": "map_partition", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "lineup_id", "dtype": "STRING"},
                {"name": "lineup_index", "dtype": "INTEGER"},
                {"name": "clan_name", "dtype": "STRING"},
                {"name": "team", "dtype": "STRING"},
                {"name": "scenario_type", "dtype": "STRING"},
                {"name": "card_id", "dtype": "STRING"},
                {"name": "primary_cluster_label", "dtype": "STRING"},
                {"name": "primary_cluster_share", "dtype": "DOUBLE"},
                {"name": "scenario_rate", "dtype": "DOUBLE"},
                {"name": "centroid_numeric_signature", "dtype": "JSON"},
                {"name": "centroid_sparse_signature", "dtype": "JSON"},
                {"name": "prototype_rounds", "dtype": "JSON"},
                {"name": "role_tendency_snapshot", "dtype": "JSON"},
                {"name": "summary_text", "dtype": "STRING"},
                {"name": "traceability_sources", "dtype": "JSON"},
            ],
        },
        "demo_workflow_artifacts": {
            "asset_kind": "analyst_output",
            "primary_keys": ["workflow_type", "reference_match_id", "reference_map_partition", "candidate_match_id"],
            "partition_keys": ["reference_match_date", "reference_match_id", "reference_map_partition"],
            "depends_on": [
                "player_role_features",
                "team_map_profile",
                "team_similarity",
                "tactic_cards",
                "nearest_neighbor_sanity",
            ],
            "columns": [
                {"name": "feature_contract_version", "dtype": "STRING"},
                {"name": "workflow_type", "dtype": "STRING"},
                {"name": "map_name", "dtype": "STRING"},
                {"name": "reference_match_date", "dtype": "DATE"},
                {"name": "reference_match_id", "dtype": "STRING"},
                {"name": "reference_map_partition", "dtype": "STRING"},
                {"name": "reference_lineup_id", "dtype": "STRING"},
                {"name": "reference_clan_name", "dtype": "STRING"},
                {"name": "reference_team", "dtype": "STRING"},
                {"name": "candidate_match_date", "dtype": "DATE"},
                {"name": "candidate_match_id", "dtype": "STRING"},
                {"name": "candidate_map_partition", "dtype": "STRING"},
                {"name": "candidate_lineup_id", "dtype": "STRING"},
                {"name": "candidate_clan_name", "dtype": "STRING"},
                {"name": "candidate_team", "dtype": "STRING"},
                {"name": "similarity_score", "dtype": "DOUBLE"},
                {"name": "overall_distance", "dtype": "DOUBLE"},
                {"name": "reference_player_snapshot", "dtype": "JSON"},
                {"name": "candidate_player_snapshot", "dtype": "JSON"},
                {"name": "reference_card_ids", "dtype": "JSON"},
                {"name": "candidate_card_ids", "dtype": "JSON"},
                {"name": "prototype_rounds", "dtype": "JSON"},
                {"name": "nearest_neighbor_examples", "dtype": "JSON"},
                {"name": "workflow_summary", "dtype": "STRING"},
                {"name": "acceptance_gaps", "dtype": "JSON"},
            ],
        },
    },
    "question_mapping": [
        {
            "question_id": 1,
            "question_label": "Economy-scenario buy composition and spend profile",
            "primary_asset": "economy_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 2,
            "question_label": "T-side freeze-end to site-commit timing",
            "primary_asset": "tempo_decision_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 3,
            "question_label": "Grenade mix, origin buckets, and landing buckets",
            "primary_asset": "utility_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 4,
            "question_label": "Phase-by-phase occupancy and movement footprint",
            "primary_asset": "spatial_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 5,
            "question_label": "CT response after losing the opening duel",
            "primary_asset": "tempo_decision_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 6,
            "question_label": "CT retake timing and pathing after a plant",
            "primary_asset": "postplant_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 7,
            "question_label": "CT site responsibility share across the map",
            "primary_asset": "spatial_mart",
            "supporting_assets": ["player_role_profile"],
        },
        {
            "question_id": 8,
            "question_label": "T-side behavior under alive-count disadvantage",
            "primary_asset": "tempo_decision_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 9,
            "question_label": "Economy-scenario rush versus default timing choices",
            "primary_asset": "economy_mart",
            "supporting_assets": ["tempo_decision_mart"],
        },
        {
            "question_id": 10,
            "question_label": "Prior three-round economy transitions and streak effects",
            "primary_asset": "economy_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 11,
            "question_label": "Retake versus save decisions under economy or alive disadvantage",
            "primary_asset": "postplant_mart",
            "supporting_assets": ["economy_mart"],
        },
        {
            "question_id": 12,
            "question_label": "CT push depth and multi-player push frequency",
            "primary_asset": "spatial_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 13,
            "question_label": "Score-pressure impact on tempo decisions",
            "primary_asset": "tempo_decision_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 14,
            "question_label": "Smoke-share and flash-pattern utility tendencies",
            "primary_asset": "utility_mart",
            "supporting_assets": [],
        },
        {
            "question_id": 15,
            "question_label": "Role occupancy and recurring player responsibilities",
            "primary_asset": "spatial_mart",
            "supporting_assets": ["player_role_profile"],
        },
    ],
    "compatibility": {
        "requires_exact_contract_hash_match": True,
    },
}


def build_tactics_contract() -> dict[str, Any]:
    return json.loads(canonicalize_tactics_contract(TACTICS_CONTRACT))


def validate_tactics_contract_shape(contract: Mapping[str, Any]) -> None:
    required_top_level = {
        "contract_version",
        "contract_kind",
        "identity",
        "map_semantics",
        "scenario_rules",
        "storage_layout",
        "assets",
        "question_mapping",
        "compatibility",
    }
    missing = sorted(required_top_level - set(contract.keys()))
    if missing:
        raise ValueError(f"Tactics contract missing required keys: {missing}")

    if str(contract.get("contract_version", "")).strip() != TACTICS_CONTRACT_VERSION:
        raise ValueError(
            f"Tactics contract version mismatch: expected {TACTICS_CONTRACT_VERSION}, "
            f"got {contract.get('contract_version')!r}."
        )

    identity = contract["identity"]
    if identity.get("match_join_keys") != MATCH_JOIN_KEYS:
        raise ValueError(f"Tactics contract match join keys must equal {MATCH_JOIN_KEYS}.")
    if identity.get("round_join_keys") != ROUND_JOIN_KEYS:
        raise ValueError(f"Tactics contract round join keys must equal {ROUND_JOIN_KEYS}.")

    side_identity = identity.get("side_identity", {})
    if side_identity.get("side_column") != "team" or side_identity.get("org_identity_column") != "clan_name":
        raise ValueError("Tactics contract must keep team as side identity and clan_name as org identity.")
    if side_identity.get("allowed_side_values") != ALLOWED_SIDES:
        raise ValueError(f"Tactics contract allowed sides must equal {ALLOWED_SIDES}.")

    lineup_identity = identity.get("lineup_identity", {})
    if lineup_identity.get("player_token_preference") != ["steam_id_64", "player_hltv_id"]:
        raise ValueError("Lineup identity fallback order must prefer steam_id_64 then player_hltv_id.")
    if lineup_identity.get("expected_active_players") != 5:
        raise ValueError("Lineup identity must require exactly five active players.")

    map_semantics = contract["map_semantics"]
    if map_semantics.get("canonical_buckets") != CANONICAL_MAP_BUCKETS:
        raise ValueError(f"Map semantic buckets must equal {CANONICAL_MAP_BUCKETS}.")

    scenario_rules = contract["scenario_rules"]
    if sorted(scenario_rules.keys()) != sorted(SCENARIO_RULE_NAMES):
        raise ValueError(f"Scenario rule set must equal {SCENARIO_RULE_NAMES}.")

    assets = contract["assets"]
    missing_assets = [asset for asset in REQUIRED_PRIMARY_ASSETS if asset not in assets]
    if missing_assets:
        raise ValueError(f"Tactics contract is missing required assets: {missing_assets}")

    for asset_name, asset in assets.items():
        columns = asset.get("columns")
        if not isinstance(columns, list) or not columns:
            raise ValueError(f"Asset '{asset_name}' must declare a non-empty columns list.")

        column_names = [column.get("name") for column in columns if isinstance(column, dict)]
        if len(column_names) != len(columns) or any(not isinstance(name, str) or not name for name in column_names):
            raise ValueError(f"Asset '{asset_name}' contains invalid column declarations.")
        if len(set(column_names)) != len(column_names):
            raise ValueError(f"Asset '{asset_name}' has duplicate column names: {column_names}")

        if asset_name in REQUIRED_PRIMARY_ASSETS:
            for join_key in MATCH_JOIN_KEYS:
                if join_key not in column_names:
                    raise ValueError(f"Asset '{asset_name}' must include join key '{join_key}'.")
        completeness_checks = asset.get("completeness_checks")
        if completeness_checks is not None:
            if not isinstance(completeness_checks, list) or not completeness_checks:
                raise ValueError(f"Asset '{asset_name}' completeness_checks must be a non-empty list when declared.")
            for check in completeness_checks:
                if not isinstance(check, dict) or not check.get("name") or not check.get("severity"):
                    raise ValueError(f"Asset '{asset_name}' has an invalid completeness check declaration.")
        if asset_name not in {"lineup_index", "player_role_features", "player_role_profile", "team_map_profile"}:
            if "round_num" in asset.get("primary_keys", []) and "round_num" not in column_names:
                raise ValueError(f"Asset '{asset_name}' primary keys reference round_num but schema omits it.")

    question_mapping = contract["question_mapping"]
    if len(question_mapping) != 15:
        raise ValueError("Tactics contract must declare exactly 15 tactical questions.")

    question_ids = [entry.get("question_id") for entry in question_mapping]
    if sorted(question_ids) != list(range(1, 16)):
        raise ValueError(f"Tactics contract question ids must be 1..15, got {question_ids}.")

    asset_names = set(assets.keys())
    for entry in question_mapping:
        primary_asset = entry.get("primary_asset")
        if not isinstance(primary_asset, str) or primary_asset not in asset_names:
            raise ValueError(f"Question mapping has unknown primary asset: {primary_asset!r}")
        supporting_assets = entry.get("supporting_assets")
        if not isinstance(supporting_assets, list):
            raise ValueError(f"Question {entry.get('question_id')} supporting_assets must be a list.")
        for supporting_asset in supporting_assets:
            if supporting_asset not in asset_names:
                raise ValueError(
                    f"Question {entry.get('question_id')} references unknown supporting asset '{supporting_asset}'."
                )


def canonicalize_tactics_contract(contract: Mapping[str, Any]) -> str:
    return json.dumps(contract, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def tactics_contract_hash(contract: Mapping[str, Any]) -> str:
    payload = canonicalize_tactics_contract(contract).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def contract_template_path(root: Path | None = None) -> Path:
    base = Path(root) if root is not None else Path(__file__).resolve().parents[1]
    return base / "cs2_tactics" / "config" / "map_callout_aliases.template.json"
