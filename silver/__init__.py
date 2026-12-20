"""
CS Demo Parser - Silver Layer Transformations

This package contains Python/Spark transformations to convert raw bronze layer data
into processed silver layer data for CS2 demo analysis.

Created: 2025-11-03
Purpose: Move transformation logic from Go handlers (bronze layer) to Python/Spark tasks (silver layer)
"""

from __future__ import annotations

import importlib
from typing import Any

# Mapping of public names to their (module, attribute) source.  These are loaded
# on first access via PEP 562 __getattr__ so that import silver and
# import silver.maintenance.X do not eagerly import the PySpark transform
# modules.  Maintenance helpers live under silver.maintenance and never
# reference the modules below.
_EXPORTS: dict[str, tuple[str, str]] = {
    'TEAM_MAP': ('.enum_mappings', 'TEAM_MAP'),
    'HIT_GROUP_MAP': ('.enum_mappings', 'HIT_GROUP_MAP'),
    'EQUIPMENT_CLASS_MAP': ('.enum_mappings', 'EQUIPMENT_CLASS_MAP'),
    'WEAPON_TYPE_MAP': ('.enum_mappings', 'WEAPON_TYPE_MAP'),
    'WEAPON_CATEGORY_MAP': ('.enum_mappings', 'WEAPON_CATEGORY_MAP'),
    'GRENADE_TYPE_MAP': ('.enum_mappings', 'GRENADE_TYPE_MAP'),
    'GAME_PHASE_MAP': ('.enum_mappings', 'GAME_PHASE_MAP'),
    'ROUND_END_REASON_MAP': ('.enum_mappings', 'ROUND_END_REASON_MAP'),
    'BOMB_SITE_MAP': ('.enum_mappings', 'BOMB_SITE_MAP'),
    'WEAPON_TO_GRENADE_TYPE_MAP': ('.enum_mappings', 'WEAPON_TO_GRENADE_TYPE_MAP'),
    'transform_bomb_site': ('.bomb_events', 'transform_bomb_site'),
    'calculate_bomb_durations': ('.bomb_events', 'calculate_bomb_durations'),
    'filter_significant_damage': ('.damage_events', 'filter_significant_damage'),
    'transform_hit_group': ('.damage_events', 'transform_hit_group'),
    'detect_team_damage': ('.damage_events', 'detect_team_damage'),
    'detect_world_damage': ('.damage_events', 'detect_world_damage'),
    'map_weapon_id_to_name': ('.damage_events', 'map_weapon_id_to_name'),
    'transform_damage_events_silver': ('.damage_events', 'transform_damage_events_silver'),
    'filter_valid_kills': ('.kill_events', 'filter_valid_kills'),
    'calculate_kill_classifications': ('.kill_events', 'calculate_kill_classifications'),
    'transform_team_codes': ('.kill_events', 'transform_team_codes'),
    'transform_weapon_class': ('.kill_events', 'transform_weapon_class'),
    'transform_item_class': ('.economy_events', 'transform_item_class'),
    'transform_player_team': ('.economy_events', 'transform_player_team'),
    'transform_item_type_to_name': ('.economy_events', 'transform_item_type_to_name'),
    'transform_inventory_snapshot_to_names': ('.economy_events', 'transform_inventory_snapshot_to_names'),
    'transform_economy_events_silver': ('.economy_events', 'transform_economy_events_silver'),
    'get_economy_events_bronze_schema': ('.economy_events', 'get_economy_events_bronze_schema'),
    'filter_c4_pickups_drops': ('.economy_events', 'filter_c4_pickups_drops'),
    'calculate_flash_duration': ('.flash_events', 'calculate_flash_duration'),
    'detect_team_flash': ('.flash_events', 'detect_team_flash'),
    'transform_game_phase': ('.game_flow_events', 'transform_game_phase'),
    'sanitize_game_flow_values': ('.game_flow_events', 'sanitize_game_flow_values'),
    'transform_grenade_type': ('.grenade_events', 'transform_grenade_type'),
    'map_weapon_to_grenade_type': ('.grenade_events', 'map_weapon_to_grenade_type'),
    'associate_grenade_damage_optimized': ('.grenade_events', 'associate_grenade_damage_optimized'),
    'calculate_round_duration': ('.round_events', 'calculate_round_duration'),
    'transform_round_winner': ('.round_events', 'transform_round_winner'),
    'transform_round_end_reason': ('.round_events', 'transform_round_end_reason'),
    'transform_freeze_events': ('.freeze_events', 'transform_freeze_events'),
    'calculate_round_time': ('.clock_context', 'calculate_round_time'),
    'calculate_bomb_times': ('.clock_context', 'calculate_bomb_times'),
    'transform_weapon_type_to_name': ('.parser_output_compatibility', 'transform_weapon_type_to_name'),
    'transform_team_codes_to_strings': ('.parser_output_compatibility', 'transform_team_codes_to_strings'),
    'transform_hit_group_to_name': ('.parser_output_compatibility', 'transform_hit_group_to_name'),
    'rename_fields_for_parser_output': ('.parser_output_compatibility', 'rename_fields_for_parser_output'),
    'normalize_match_id': ('.parser_output_compatibility', 'normalize_match_id'),
    'transform_kills_to_parser_output': ('.parser_output_compatibility', 'transform_kills_to_parser_output'),
    'transform_damage_to_parser_output': ('.parser_output_compatibility', 'transform_damage_to_parser_output'),
    'transform_bomb_to_parser_output': ('.parser_output_compatibility', 'transform_bomb_to_parser_output'),
    'transform_player_states_to_parser_output': ('.parser_output_compatibility', 'transform_player_states_to_parser_output'),
    'transform_to_parser_output': ('.parser_output_compatibility', 'transform_to_parser_output'),
    'get_transformation_summary': ('.parser_output_compatibility', 'get_transformation_summary'),
    'transform_weapon_name': ('.weapon_fire_events', 'transform_weapon_name'),
    'transform_weapon_class_name': ('.weapon_fire_events', 'transform_weapon_class_name'),
    'transform_shooter_team': ('.weapon_fire_events', 'transform_shooter_team'),
    'calculate_weapon_fire_round_time': ('.weapon_fire_events', 'calculate_round_time'),
    'classify_fire_timing': ('.weapon_fire_events', 'classify_fire_timing'),
    'calculate_ammo_efficiency': ('.weapon_fire_events', 'calculate_ammo_efficiency'),
    'calculate_combat_readiness': ('.weapon_fire_events', 'calculate_combat_readiness'),
    'classify_weapon_category': ('.weapon_fire_events', 'classify_weapon_category'),
    'detect_eco_rounds': ('.weapon_fire_events', 'detect_eco_rounds'),
    'validate_weapon_fire_events': ('.weapon_fire_events', 'validate_weapon_fire_events'),
    'transform_weapon_fire_events_silver': ('.weapon_fire_events', 'transform_weapon_fire_events_silver'),
    'create_weapon_fire_summary': ('.weapon_fire_events', 'create_weapon_fire_summary'),
    'analyze_weapon_usage_patterns': ('.weapon_fire_events', 'analyze_weapon_usage_patterns'),
    'create_equipment_class_lookup': ('.economy_events', 'create_equipment_class_lookup'),
    'transform_equipment_class_broadcast': ('.economy_events', 'transform_equipment_class_broadcast'),
    'parse_inventory_snapshot': ('.economy_events', 'parse_inventory_snapshot'),
    'calculate_item_value': ('.economy_events', 'calculate_item_value'),
    'analyze_economy_transitions': ('.economy_events', 'analyze_economy_transitions'),
    'calculate_economy_efficiency': ('.economy_events', 'calculate_economy_efficiency'),
    'classify_buy_rounds': ('.economy_events', 'classify_buy_rounds'),
    'calculate_weapon_utilization': ('.economy_events', 'calculate_weapon_utilization'),
    'analyze_grenade_economy': ('.economy_events', 'analyze_grenade_economy'),
    'calculate_team_economy_synergy': ('.economy_events', 'calculate_team_economy_synergy'),
    'predict_economy_outcomes': ('.economy_events', 'predict_economy_outcomes'),
    'filter_economy_noise': ('.economy_events', 'filter_economy_noise'),
    'validate_clan_name_fields': ('.common', 'validate_clan_name_fields'),
    'validate_dataframe_schema': ('.common', 'validate_dataframe_schema'),
    'data_quality_framework': ('.data_quality_framework', 'data_quality_framework'),
}

__all__ = list(_EXPORTS.keys())

# Silver Layer Pipeline configuration is lightweight and conditionally exported
# as before.  Keeping this eager is safe: it only imports silver.pipeline
# (config dataclasses and, if available, the DuckDB engine), not the PySpark
# transform modules guarded above.
try:
    from .pipeline import (
        PipelineConfig,
        load_config,
    )
    _EXPORTS["PipelineConfig"] = (".pipeline", "PipelineConfig")
    _EXPORTS["load_config"] = (".pipeline", "load_config")
    __all__.extend([
        "PipelineConfig",
        "load_config",
    ])
    PIPELINE_AVAILABLE = True
except ImportError:
    PIPELINE_AVAILABLE = False


def __getattr__(name: str) -> Any:
    """PEP 562 lazy loader: import the backing module only when a name is
    actually accessed."""
    source = _EXPORTS.get(name)
    if source is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_path, attr_name = source
    module = importlib.import_module(module_path, package=__name__)
    return getattr(module, attr_name)


def __dir__() -> list[str]:
    """PEP 562: expose the lazily exported names for `dir(silver)` and
    tab-completion before any attribute has been accessed."""
    return list(_EXPORTS.keys())
