"""Configuration and constants for Map Prediction V2 family.

This module defines the contract boundaries for the v2 family of map prediction models:
- team_pick_unordered_v2: pre-veto team-specific map pick probabilities without starter conditioning
- team_pick_ordered_v2: pre-veto team-specific map pick probabilities conditioned on starting team
- leftover_v2: pre-veto probability that each active map becomes the final leftover map

The v2 family is designed to be additive to the existing v1 targets (occurrence, decider, ordered_matrix)
and uses a fixed active map pool to ensure stable contracts.
"""

from __future__ import annotations

from typing import FrozenSet

# =============================================================================
# V2 Target Names
# =============================================================================

V2_TARGET_NAMES: FrozenSet[str] = frozenset(
    [
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    ]
)

V2_TEAM_PICK_TARGETS: FrozenSet[str] = frozenset(
    [
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
    ]
)

# =============================================================================
# V2 Active Map Pool
# =============================================================================

# The active v2 map pool is fixed to the current competitive 7-map pool.
# This ensures v2 contracts are stable and don't drift as maps are added/removed.
V2_ACTIVE_MAP_POOL: FrozenSet[str] = frozenset(
    [
        "ancient",
        "anubis",
        "dust",
        "inferno",
        "mirage",
        "nuke",
        "overpass",
    ]
)

# Normalized lower-case map names for SQL filtering
V2_ACTIVE_MAP_POOL_SQL = ",".join(
    f"'{map_name}'" for map_name in sorted(V2_ACTIVE_MAP_POOL)
)

# =============================================================================
# V2 Target Specifications
# =============================================================================

# Label column names for each v2 target
# These will be used in SQL views and Python training code
V2_TARGET_LABEL_COLUMNS: dict[str, str] = {
    "team_pick_unordered_v2": "is_team_pick_unordered_label",
    "team_pick_ordered_v2": "is_team_pick_ordered_label",
    "leftover_v2": "is_leftover_label",
}

# =============================================================================
# V2 vs V1 Compatibility Notes
# =============================================================================

# V1 targets (must remain untouched):
# - occurrence: P(map appears in series) per map
# - decider: P(map is leftover/decider) per map
# - ordered_matrix: P(map is played in order slot) per (order_slot, candidate_map)

# V2 target semantics:
# - team_pick_unordered_v2: Pre-veto probability that a specific team picks a map
#   - Grain: one row per (match, team_role, candidate_map)
#   - Label: 1 if the team actually picked the map, 0 otherwise
#   - No starting_team conditioning
# - team_pick_ordered_v2: Pre-veto probability that a specific team picks a map
#   - Grain: one row per (match, team_role, candidate_map, starting_team)
#   - Label: 1 if the team actually picked the map, 0 otherwise
#   - Conditioned on which team starts the veto
# - leftover_v2: Pre-veto probability that a map becomes the final leftover
#   - Grain: one row per (match, candidate_map)
#   - Label: 1 if the map is the final leftover, 0 otherwise
#   - Only for active pool maps, excludes legacy maps like train

# Key differences from V1:
# - V2 uses a fixed 7-map pool, V1 uses dynamic map universe from data
# - V2 excludes train explicitly, V1 has partial filtering
# - V2 team_pick targets are team-specific (which team picks what)
# - V2 leftover is similar to V1 decider but with stricter active pool filtering
