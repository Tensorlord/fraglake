"""Tests for feature contract integrity: team-identity exclusion from v2 targets.

Acceptance criterion 1:
  team_hltv_id and opponent_hltv_id (v2 names) must NOT appear in
  resolved_feature_columns for any v2 target.

Also verifies belt-and-suspenders: the legacy team_x_hltv_id / team_y_hltv_id
columns are excluded too, so that leftover_v2 (which still uses the old names in
its scoring function) is correctly guarded.
"""

from __future__ import annotations

from pathlib import Path
import sys

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm
from feature_contract import load_returns_table_schema, scoring_feature_columns
from v2_config import V2_TARGET_NAMES

# ---------------------------------------------------------------------------
# SQL path for all v2 scoring functions (03_upcoming_match_scoring_function.sql)
# ---------------------------------------------------------------------------
V2_SCORING_SQL_PATH = ROOT_DIR / "03_upcoming_match_scoring_function.sql"

# Mapping of v2 target name to its scoring function name (mirrors TARGET_RUNTIME_DEFAULTS)
V2_TARGET_SCORING_FUNCTIONS = {
    "team_pick_unordered_v2": tmm.TEAM_PICK_UNORDERED_V2_SCORING_FUNCTION_NAME,
    "team_pick_ordered_v2": tmm.TEAM_PICK_ORDERED_V2_SCORING_FUNCTION_NAME,
    "leftover_v2": tmm.LEFTOVER_V2_SCORING_FUNCTION_NAME,
}

# All raw team-identity column names that must NEVER appear as model features.
BANNED_TEAM_ID_COLUMNS = {
    "team_hltv_id",       # v2 per-team scoring functions
    "opponent_hltv_id",   # v2 per-team scoring functions
    "team_x_hltv_id",     # legacy / leftover_v2 scoring function
    "team_y_hltv_id",     # legacy / leftover_v2 scoring function
    "starting_team_hltv_id",  # ordered_v2 starter conditioning (raw id; use starting_team_side instead)
}


def _resolved_features_for_v2_target(target_name: str) -> list[str]:
    """Return the resolved feature columns after applying NON_FEATURE_COLUMNS exclusion."""
    function_name = V2_TARGET_SCORING_FUNCTIONS[target_name]
    schema = load_returns_table_schema(V2_SCORING_SQL_PATH, function_name=function_name)
    return scoring_feature_columns(schema, excluded_columns=tmm.NON_FEATURE_COLUMNS)


# ---------------------------------------------------------------------------
# Tests: team_hltv_id and opponent_hltv_id excluded for all v2 targets
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("target_name", sorted(V2_TARGET_NAMES))
def test_team_hltv_id_not_in_resolved_feature_columns(target_name: str) -> None:
    """team_hltv_id must not appear as a model feature for any v2 target."""
    resolved = _resolved_features_for_v2_target(target_name)
    assert "team_hltv_id" not in resolved, (
        f"team_hltv_id found in resolved feature columns for {target_name}. "
        f"It is a raw identity integer and must be in NON_FEATURE_COLUMNS."
    )


@pytest.mark.parametrize("target_name", sorted(V2_TARGET_NAMES))
def test_opponent_hltv_id_not_in_resolved_feature_columns(target_name: str) -> None:
    """opponent_hltv_id must not appear as a model feature for any v2 target."""
    resolved = _resolved_features_for_v2_target(target_name)
    assert "opponent_hltv_id" not in resolved, (
        f"opponent_hltv_id found in resolved feature columns for {target_name}. "
        f"It is a raw identity integer and must be in NON_FEATURE_COLUMNS."
    )


@pytest.mark.parametrize("target_name", sorted(V2_TARGET_NAMES))
def test_team_x_hltv_id_not_in_resolved_feature_columns(target_name: str) -> None:
    """team_x_hltv_id must not appear as a model feature (legacy name, leftover_v2)."""
    resolved = _resolved_features_for_v2_target(target_name)
    assert "team_x_hltv_id" not in resolved, (
        f"team_x_hltv_id found in resolved feature columns for {target_name}. "
        f"Raw team identity integers must be excluded via NON_FEATURE_COLUMNS."
    )


@pytest.mark.parametrize("target_name", sorted(V2_TARGET_NAMES))
def test_team_y_hltv_id_not_in_resolved_feature_columns(target_name: str) -> None:
    """team_y_hltv_id must not appear as a model feature (legacy name, leftover_v2)."""
    resolved = _resolved_features_for_v2_target(target_name)
    assert "team_y_hltv_id" not in resolved, (
        f"team_y_hltv_id found in resolved feature columns for {target_name}. "
        f"Raw team identity integers must be excluded via NON_FEATURE_COLUMNS."
    )


@pytest.mark.parametrize("target_name", sorted(V2_TARGET_NAMES))
def test_no_banned_team_id_column_in_resolved_feature_columns(target_name: str) -> None:
    """Consolidated guard: none of the four banned team-identity columns appear as features."""
    resolved = set(_resolved_features_for_v2_target(target_name))
    leaked = resolved & BANNED_TEAM_ID_COLUMNS
    assert not leaked, (
        f"Team identity column(s) {sorted(leaked)} found in resolved feature "
        f"columns for {target_name}.  Add them to NON_FEATURE_COLUMNS in "
        f"train_map1_model.py."
    )


# ---------------------------------------------------------------------------
# Tests: NON_FEATURE_COLUMNS constant includes the required entries
# ---------------------------------------------------------------------------

def test_non_feature_columns_excludes_team_hltv_id() -> None:
    """NON_FEATURE_COLUMNS must contain team_hltv_id (v2 per-team scoring functions)."""
    assert "team_hltv_id" in tmm.NON_FEATURE_COLUMNS


def test_non_feature_columns_excludes_opponent_hltv_id() -> None:
    """NON_FEATURE_COLUMNS must contain opponent_hltv_id (v2 per-team scoring functions)."""
    assert "opponent_hltv_id" in tmm.NON_FEATURE_COLUMNS


def test_non_feature_columns_excludes_team_x_hltv_id() -> None:
    """NON_FEATURE_COLUMNS must contain team_x_hltv_id (legacy / leftover_v2)."""
    assert "team_x_hltv_id" in tmm.NON_FEATURE_COLUMNS


def test_non_feature_columns_excludes_team_y_hltv_id() -> None:
    """NON_FEATURE_COLUMNS must contain team_y_hltv_id (legacy / leftover_v2)."""
    assert "team_y_hltv_id" in tmm.NON_FEATURE_COLUMNS


# ---------------------------------------------------------------------------
# Tests: preprocessing.py DEFAULT_FORCED_CATEGORICAL_COLUMNS reconciled
# ---------------------------------------------------------------------------

def test_preprocessing_forced_categorical_includes_v2_team_names() -> None:
    """DEFAULT_FORCED_CATEGORICAL_COLUMNS must include both v2 team identity names."""
    import preprocessing as pp

    assert "team_hltv_id" in pp.DEFAULT_FORCED_CATEGORICAL_COLUMNS, (
        "team_hltv_id missing from DEFAULT_FORCED_CATEGORICAL_COLUMNS; "
        "v2 frame renamed team_x_hltv_id to team_hltv_id."
    )
    assert "opponent_hltv_id" in pp.DEFAULT_FORCED_CATEGORICAL_COLUMNS, (
        "opponent_hltv_id missing from DEFAULT_FORCED_CATEGORICAL_COLUMNS; "
        "v2 frame renamed team_y_hltv_id to opponent_hltv_id."
    )


# ---------------------------------------------------------------------------
# Tests: resolved feature columns are non-empty (sanity / regression guard)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("target_name", sorted(V2_TARGET_NAMES))
def test_resolved_feature_columns_non_empty(target_name: str) -> None:
    """After exclusions, each v2 target must still have at least one feature column."""
    resolved = _resolved_features_for_v2_target(target_name)
    assert len(resolved) > 0, (
        f"No feature columns remain for {target_name} after applying NON_FEATURE_COLUMNS. "
        f"Check for an over-broad exclusion list."
    )


if __name__ == "__main__":
    import subprocess, sys
    sys.exit(subprocess.call([sys.executable, "-m", "pytest", __file__, "-v"]))
