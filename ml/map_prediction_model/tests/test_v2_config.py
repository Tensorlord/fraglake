"""Tests for v2 configuration and contract boundaries."""

from __future__ import annotations

import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from v2_config import (
    V2_ACTIVE_MAP_POOL,
    V2_ACTIVE_MAP_POOL_SQL,
    V2_TARGET_LABEL_COLUMNS,
    V2_TARGET_NAMES,
    V2_TEAM_PICK_TARGETS,
)


def test_v2_target_names_frozen():
    """V2 target names should be a frozen set for immutability."""
    assert isinstance(V2_TARGET_NAMES, frozenset)
    assert len(V2_TARGET_NAMES) == 3


def test_v2_target_names_content():
    """V2 target names should match PRD specification."""
    expected = {"team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"}
    assert V2_TARGET_NAMES == expected


def test_v2_team_pick_targets_subset():
    """Team pick targets should be a subset of all v2 targets."""
    assert V2_TEAM_PICK_TARGETS.issubset(V2_TARGET_NAMES)
    assert len(V2_TEAM_PICK_TARGETS) == 2


def test_v2_active_map_pool_size():
    """V2 active map pool should have exactly 7 maps."""
    assert len(V2_ACTIVE_MAP_POOL) == 7


def test_v2_active_map_pool_content():
    """V2 active map pool should match PRD specification."""
    expected = {
        "ancient",
        "anubis",
        "dust",
        "inferno",
        "mirage",
        "nuke",
        "overpass",
    }
    assert V2_ACTIVE_MAP_POOL == expected


def test_v2_excludes_train():
    """V2 active map pool should exclude train."""
    assert "train" not in V2_ACTIVE_MAP_POOL
    assert "Train" not in V2_ACTIVE_MAP_POOL


def test_v2_all_lower_case():
    """V2 map names should be normalized to lower case."""
    for map_name in V2_ACTIVE_MAP_POOL:
        assert map_name == map_name.lower()


def test_v2_label_columns_defined():
    """All v2 targets should have defined label columns."""
    assert set(V2_TARGET_LABEL_COLUMNS.keys()) == V2_TARGET_NAMES
    for label_col in V2_TARGET_LABEL_COLUMNS.values():
        assert label_col.startswith("is_")
        assert label_col.endswith("_label")


def test_v2_active_map_pool_sql_format():
    """SQL representation should be a comma-separated string of quoted names."""
    assert isinstance(V2_ACTIVE_MAP_POOL_SQL, str)
    assert V2_ACTIVE_MAP_POOL_SQL.count(",") == 6  # 7 maps, 6 commas
    assert V2_ACTIVE_MAP_POOL_SQL.startswith("'")
    assert V2_ACTIVE_MAP_POOL_SQL.endswith("'")


def test_no_v1_targets_in_v2_config():
    """V1 target names should not appear in v2 target names."""
    v1_targets = {"occurrence", "decider", "ordered_matrix"}
    assert V2_TARGET_NAMES.isdisjoint(v1_targets)


if __name__ == "__main__":
    # Run all tests
    test_v2_target_names_frozen()
    test_v2_target_names_content()
    test_v2_team_pick_targets_subset()
    test_v2_active_map_pool_size()
    test_v2_active_map_pool_content()
    test_v2_excludes_train()
    test_v2_all_lower_case()
    test_v2_label_columns_defined()
    test_v2_active_map_pool_sql_format()
    test_no_v1_targets_in_v2_config()
    print("All v2_config tests passed!")
