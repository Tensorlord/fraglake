"""Tests for v2 SQL contracts and map pool filtering."""

from __future__ import annotations

from pathlib import Path
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


def _read_sql(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_v2_active_map_pool_view_exists() -> None:
    """V2 active map pool view should be defined."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_active_map_pool AS" in sql_text


def _extract_view_body(sql_text: str, view_name: str) -> str:
    """Extract a CREATE OR REPLACE VIEW body up to the next CREATE statement."""
    view_start = sql_text.find(f"CREATE OR REPLACE VIEW {view_name} AS")
    assert view_start != -1, f"View not found: {view_name}"
    # Find next CREATE statement after a short offset so we skip this one
    next_create = sql_text.find("CREATE OR REPLACE", view_start + 100)
    if next_create == -1:
        next_create = len(sql_text)
    return sql_text[view_start:next_create]


def test_v2_active_map_pool_contains_all_7_maps() -> None:
    """V2 active map pool should contain exactly the 7 active maps.

    The active pool is now sourced from the versioned
    map_pool_version_history table instead of a static VALUES list, so the
    map names live in the versioning migration's seed rather than inline here.
    """
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # The view body must reference the version history table
    v2_pool_section = _extract_view_body(helper_sql, "hltv_ml.v_map_prediction_v2_active_map_pool")
    assert "map_pool_version_history" in v2_pool_section

    # The 7 required maps must all be present in the migration seed ARRAY
    pool_seed_sql = _read_sql(ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql")
    seed_array = pool_seed_sql.split("ARRAY[", 1)[1].split("]", 1)[0]
    required_maps = ["'ancient'", "'anubis'", "'dust'", "'inferno'", "'mirage'", "'nuke'", "'overpass'"]
    for map_name in required_maps:
        assert map_name in seed_array, f"Expected {map_name} in migration seed ARRAY"


def test_v2_active_map_pool_excludes_train() -> None:
    """V2 active map pool should explicitly exclude train.

    The active pool is sourced from map_pool_version_history.
    Verify 'train' is absent from both the view body and the migration seed.
    """
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # The view body must reference the version history table (not a static VALUES list)
    v2_pool_section = _extract_view_body(helper_sql, "hltv_ml.v_map_prediction_v2_active_map_pool")
    assert "map_pool_version_history" in v2_pool_section
    assert "'train'" not in v2_pool_section

    # 'train' must not appear in the migration seed array
    pool_seed_sql = _read_sql(ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql")
    seed_array = pool_seed_sql.split("ARRAY[", 1)[1].split("]", 1)[0]
    assert "'train'" not in seed_array


def test_v2_map_universe_view_exists() -> None:
    """V2 map universe view should be defined."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_map_universe AS" in sql_text


def test_v2_map_universe_filters_to_active_pool() -> None:
    """V2 map universe should filter maps to the active pool."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # Check that v2_map_universe references v2_active_map_pool
    v2_universe_start = sql_text.find("CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_map_universe AS")
    v2_universe_section = sql_text[v2_universe_start:v2_universe_start + 2000]

    assert "v_map_prediction_v2_active_map_pool" in v2_universe_section


def test_v2_map_universe_excludes_legacy_maps() -> None:
    """V2 map universe should exclude legacy maps from data sources."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # Check that v2_map_universe filters to active pool in both CTEs
    v2_universe_start = sql_text.find("CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_map_universe AS")
    v2_universe_section = sql_text[v2_universe_start:]

    # Should filter in maps_from_veto
    maps_from_veto_section = v2_universe_section[v2_universe_section.find("maps_from_veto"):v2_universe_section.find("maps_from_played")]
    assert "IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)" in maps_from_veto_section

    # Should filter in maps_from_played
    maps_from_played_section = v2_universe_section[v2_universe_section.find("maps_from_played"):]
    assert "IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)" in maps_from_played_section


def test_v1_map_universe_unchanged() -> None:
    """V1 map universe should remain unchanged for backward compatibility."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # Original v1 view should still exist and have same logic
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_map_universe AS" in sql_text
    assert "UNION" in sql_text  # Should still have union of veto and played maps
    assert "map_name <> 'train'" in sql_text  # Original train filtering


def test_v2_views_use_lowercase_map_names() -> None:
    """V2 views should normalize map names to lowercase."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # Check for LOWER() calls in v2 map universe
    v2_universe_start = sql_text.find("CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_map_universe AS")
    v2_universe_section = sql_text[v2_universe_start:]

    assert "LOWER(" in v2_universe_section


if __name__ == "__main__":
    # Run all tests
    test_v2_active_map_pool_view_exists()
    test_v2_active_map_pool_contains_all_7_maps()
    test_v2_active_map_pool_excludes_train()
    test_v2_map_universe_view_exists()
    test_v2_map_universe_filters_to_active_pool()
    test_v2_map_universe_excludes_legacy_maps()
    test_v1_map_universe_unchanged()
    test_v2_views_use_lowercase_map_names()
    print("All v2 SQL contracts tests passed!")
