"""Bit-identical equality test for the vectorized engine rewrite.

Loads the deterministic fixture input + golden pickles captured from the
pre-refactor implementation, runs the NEW implementation, and asserts
pd.testing.assert_frame_equal(..., check_exact=True, check_dtype=True)
for BOTH aggregate_component_observations and run_state_space_rating_updates.
"""
from __future__ import annotations

import pickle
from pathlib import Path
import sys

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "map_prediction_model"))

DATA_DIR = ROOT / "tests" / "data"

from player_strength_rating.config import load_player_strength_config  # noqa: E402
from player_strength_rating.engine import (  # noqa: E402
    aggregate_component_observations,
    run_state_space_rating_updates,
)


@pytest.fixture(scope="module")
def fixture_input() -> pd.DataFrame:
    return pd.read_parquet(DATA_DIR / "engine_vectorization_fixture_input.parquet")


@pytest.fixture(scope="module")
def golden_comp() -> pd.DataFrame:
    with open(DATA_DIR / "engine_vectorization_golden_comp.pkl", "rb") as f:
        return pickle.load(f)


@pytest.fixture(scope="module")
def golden_hist() -> pd.DataFrame:
    with open(DATA_DIR / "engine_vectorization_golden_hist.pkl", "rb") as f:
        return pickle.load(f)


@pytest.fixture(scope="module")
def rating_cfg():
    return load_player_strength_config()


def test_config_hash_unchanged(rating_cfg) -> None:
    """Config hash must remain bit-for-bit identical to the canonical-identity live artifact.

    The hash 550312aa corresponds to gold_schema_version=canonical_identity_2026_06
    (introduced, single-sourced).
    """
    assert rating_cfg.config_hash == "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"


def test_aggregate_component_observations_bit_identical(
    fixture_input: pd.DataFrame,
    golden_comp: pd.DataFrame,
    rating_cfg,
) -> None:
    """New aggregate_component_observations output must be bit-identical to golden."""
    new_comp = aggregate_component_observations(fixture_input, rating_config=rating_cfg)
    pd.testing.assert_frame_equal(
        new_comp,
        golden_comp,
        check_exact=True,
        check_dtype=True,
        check_like=False,
        obj="aggregate_component_observations",
    )


def test_run_state_space_rating_updates_bit_identical(
    golden_comp: pd.DataFrame,
    golden_hist: pd.DataFrame,
    rating_cfg,
) -> None:
    """New run_state_space_rating_updates output must be bit-identical to golden."""
    new_hist = run_state_space_rating_updates(golden_comp, rating_config=rating_cfg)
    pd.testing.assert_frame_equal(
        new_hist,
        golden_hist,
        check_exact=True,
        check_dtype=True,
        check_like=False,
        obj="run_state_space_rating_updates",
    )


def test_fixture_covers_metric_row_missing(
    golden_comp: pd.DataFrame,
) -> None:
    """Fixture must contain at least one metric_row_missing case."""
    has_missing = any(
        any(reason == "metric_row_missing" for _, reason in row["metric_availability"])
        for _, row in golden_comp.iterrows()
        if isinstance(row["metric_availability"], tuple)
    )
    assert has_missing, "Fixture must contain metric_row_missing case"


def test_fixture_covers_unobserved_components(
    golden_comp: pd.DataFrame,
) -> None:
    """Fixture must contain unobserved component rows (skip_reason set)."""
    assert (~golden_comp["component_observed"]).any(), "Fixture must have unobserved components"


def test_fixture_covers_null_z(
    fixture_input: pd.DataFrame,
) -> None:
    """Fixture must contain rows with null z_score."""
    assert "z_score" in fixture_input.columns, "Fixture must have z_score column"
    assert fixture_input["z_score"].isna().any(), "Fixture must have null z_score rows"


def test_fixture_covers_multiple_components(
    golden_comp: pd.DataFrame,
) -> None:
    """Fixture must contain multiple components."""
    assert golden_comp["component"].nunique() >= 2, "Fixture must cover multiple components"


def test_fixture_covers_inf_z_treated_as_unavailable(
    fixture_input: pd.DataFrame,
    golden_comp: pd.DataFrame,
) -> None:
    """Inf z_score rows must be present in fixture and treated as z_score_unavailable (skipped).

    Finding 1: OLD code treated ±inf z as NOT observed (z_score_unavailable skip).
    NEW code must match: ±inf → NaN before clip gate → metric skipped.
    """
    # Fixture must contain +inf and -inf z_score rows
    z_vals = fixture_input["z_score"].dropna()
    assert (z_vals == float("inf")).any(), "Fixture must contain +inf z_score rows"
    assert (z_vals == float("-inf")).any(), "Fixture must contain -inf z_score rows"

    # Golden (from OLD code) must show inf-z metrics as z_score_unavailable
    # Player 99999003 has sniping component with only awp_kill_share at +inf → fully skipped
    inf_snipe = golden_comp[
        (golden_comp["player_steam_id"] == 99999003) & (golden_comp["component"] == "sniping")
    ]
    assert len(inf_snipe) == 1, "Expected 1 row for player 99999003 sniping"
    row = inf_snipe.iloc[0]
    assert not row["component_observed"], "inf-z sniping component should NOT be observed"
    assert row["component_skip_reason"] == "z_score_unavailable", (
        f"Expected z_score_unavailable, got {row['component_skip_reason']}"
    )

    # Player 99999001 has trading with +inf on one metric — the other metric is finite → still observed
    # but the inf metric must appear in skipped with z_score_unavailable reason
    inf_trade = golden_comp[
        (golden_comp["player_steam_id"] == 99999001) & (golden_comp["component"] == "trading")
    ]
    assert len(inf_trade) == 1, "Expected 1 row for player 99999001 trading"
    avail = dict(inf_trade.iloc[0]["metric_availability"])
    assert avail.get("trade_kill_conversion_rate") == "z_score_unavailable", (
        f"Expected z_score_unavailable for inf metric, got: {avail}"
    )


def test_fixture_covers_all_na_metadata_columns(
    fixture_input: pd.DataFrame,
    golden_comp: pd.DataFrame,
) -> None:
    """All-null metadata column rows must be present and produce object/None dtype (not float/NaN).

    Finding 2: OLD code's pd.DataFrame(rows) inferred object dtype with None for all-None scalars.
    NEW code must match: groupby coercion of None→NaN in object columns must be repaired to None.
    """
    # Fixture must contain rows where player_hltv_id and opponent_team_name are all null
    null_input = fixture_input[fixture_input["player_steam_id"].isin([99999010, 99999011])]
    assert len(null_input) > 0, "Fixture must contain null-meta player rows"
    assert null_input["player_hltv_id"].isna().all(), "player_hltv_id must be all-null for null-meta players"
    assert null_input["opponent_team_name"].isna().all(), "opponent_team_name must be all-null for null-meta players"

    # Golden (from OLD code) must have object dtype with None for object-source null columns
    null_comp = golden_comp[golden_comp["player_steam_id"].isin([99999010, 99999011])]
    assert len(null_comp) > 0, "Golden must contain null-meta player rows"

    for col in ("player_canonical_name", "player_team_name", "opponent_team_name"):
        if col not in null_comp.columns:
            continue
        s = null_comp[col]
        assert s.dtype == object, f"Old golden: {col} should be object dtype, got {s.dtype}"
        for val in s.tolist():
            assert val is None, f"Old golden: {col} should be None, got {val!r}"

    # Nullable-int columns that are all-null must be object dtype holding pd.NA
    import pandas as pd
    for col in ("player_hltv_id", "player_team_hltv_id", "opponent_team_hltv_id"):
        if col not in null_comp.columns:
            continue
        s = null_comp[col]
        assert s.dtype == object, f"Old golden: {col} should be object dtype (pd.NA), got {s.dtype}"
        for val in s.tolist():
            assert val is pd.NA, f"Old golden: {col} should be pd.NA, got {val!r}"
