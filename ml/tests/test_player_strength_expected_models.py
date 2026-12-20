from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "map_prediction_model"))

from player_strength_rating import load_player_strength_config  # noqa: E402
from player_strength_rating.expected_models import (  # noqa: E402
    DEFAULT_EXPECTED_CONTEXT_GROUPS,
    ExpectedModelConfig,
    score_expected_metric_observations,
)


def _base_rows(metric_id: str) -> list[dict]:
    return [
        {
            "metric_id": metric_id,
            "match_datetime": "2026-01-01T12:00:00",
            "match_key": "m1",
            "map_partition": "m1-map1",
            "match_id": "m1",
            "player_steam_id": "p1",
            "map_name": "mirage",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 1.0,
            "effective_n": 20.0,
        },
        {
            "metric_id": metric_id,
            "match_datetime": "2026-01-01T12:00:00",
            "match_key": "m1",
            "map_partition": "m1-map2",
            "match_id": "m1",
            "player_steam_id": "p2",
            "map_name": "mirage",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 1.0,
            "effective_n": 20.0,
        },
    ]


def test_default_expected_context_groups_cover_required_v1_contexts() -> None:
    groups = {group.name: group.columns for group in DEFAULT_EXPECTED_CONTEXT_GROUPS}

    assert tuple(groups) == (
        "map",
        "side",
        "team_strength",
        "opponent_strength",
        "strength_difference",
        "buy_matchup",
        "role_propensity",
        "pistol_followup",
        "loadout",
    )
    assert "team_strength" not in groups["team_strength"]
    assert "opponent_strength" not in groups["opponent_strength"]
    assert "strength_diff" not in groups["strength_difference"]
    assert "team_days_since_last_match" in groups["team_strength"]
    assert "opponent_days_since_last_match" in groups["opponent_strength"]
    assert "team_days_since_last_match_minus_opponent_days_since_last_match" in groups["strength_difference"]


def test_walk_forward_scoring_excludes_current_window_and_future_rows() -> None:
    rows = _base_rows("kills_per_round")
    rows.extend(
        [
            {
                "metric_id": "kills_per_round",
                "match_datetime": "2026-01-02T12:00:00",
                "match_key": "m2",
                "map_partition": "m2-map1",
                "match_id": "m2",
                "player_steam_id": "p3",
                "map_name": "ancient",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 1.0,
                "effective_n": 20.0,
            },
            {
                "metric_id": "kills_per_round",
                "match_datetime": "2026-01-02T12:00:00",
                "match_key": "m2",
                "map_partition": "m2-map2",
                "match_id": "m2",
                "player_steam_id": "p4",
                "map_name": "ancient",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 500.0,
                "effective_n": 20.0,
            },
        ]
    )
    for idx in range(20):
        rows.append(
            {
                "metric_id": "kills_per_round",
                "match_datetime": "2026-01-03T12:00:00",
                "match_key": f"m3-{idx:02d}",
                "map_partition": f"m3-map{idx:02d}",
                "match_id": f"m3-{idx:02d}",
                "player_steam_id": f"p_future_{idx:02d}",
                "map_name": "ancient",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 100.0,
                "effective_n": 20.0,
            }
        )

    scoring = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=1, min_train_windows=1),
    )
    scored = scoring.scored_rows
    second_window = scored.loc[
        pd.to_datetime(scored["match_datetime"], utc=True)
        == pd.Timestamp("2026-01-02T12:00:00Z")
    ]

    assert second_window["expected_value"].nunique() == 1
    assert second_window["expected_value"].iloc[0] == pytest.approx(1.0)
    assert second_window["expected_value"].iloc[0] < 10.0
    for diagnostic in second_window["expected_model_diagnostics"]:
        assert diagnostic["history_end"] == "2026-01-01T12:00:00"
        assert diagnostic["strategy"] in {"historical_mean", "ridge"}


def test_score_expected_metric_observations_accepts_timezone_aware_match_datetimes() -> None:
    rows = [
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-01T12:00:00Z",
            "match_key": "m1",
            "map_partition": "m1-map1",
            "match_id": "m1",
            "player_steam_id": "p1",
            "map_name": "mirage",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 1.0,
            "effective_n": 20.0,
        },
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-02T12:00:00Z",
            "match_key": "m2",
            "map_partition": "m2-map1",
            "match_id": "m2",
            "player_steam_id": "p2",
            "map_name": "mirage",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 2.0,
            "effective_n": 20.0,
        },
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-03T12:00:00Z",
            "match_key": "m3",
            "map_partition": "m3-map1",
            "match_id": "m3",
            "player_steam_id": "p3",
            "map_name": "mirage",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 3.0,
            "effective_n": 20.0,
        },
    ]

    scored = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=1, min_train_windows=1),
    ).scored_rows.sort_values("match_datetime")

    assert len(scored) == 3
    assert str(scored["match_datetime"].dtype) == "datetime64[ns, UTC]"
    assert pd.isna(scored.iloc[0]["expected_value"])
    assert scored.iloc[1]["expected_value"] == pytest.approx(1.0)
    assert scored.iloc[2]["expected_value"] == pytest.approx(1.5)
    assert scored.iloc[2]["residual"] == pytest.approx(1.5)
    assert scored.iloc[2]["expected_model_diagnostics"]["history_end"] == "2026-01-02T12:00:00"


def test_lower_is_better_metrics_invert_z_score_and_clip() -> None:
    rows = [
        {
            "metric_id": "opening_death_rate",
            "match_datetime": "2026-02-01T12:00:00",
            "match_key": "m1",
            "map_partition": "m1-map1",
            "match_id": "m1",
            "player_steam_id": "p1",
            "map_name": "inferno",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 0.40,
            "effective_n": 16.0,
        },
        {
            "metric_id": "opening_death_rate",
            "match_datetime": "2026-02-02T12:00:00",
            "match_key": "m2",
            "map_partition": "m2-map1",
            "match_id": "m2",
            "player_steam_id": "p2",
            "map_name": "inferno",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 0.42,
            "effective_n": 16.0,
        },
        {
            "metric_id": "opening_death_rate",
            "match_datetime": "2026-02-03T12:00:00",
            "match_key": "m3",
            "map_partition": "m3-map1",
            "match_id": "m3",
            "player_steam_id": "p3",
            "map_name": "inferno",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 0.38,
            "effective_n": 16.0,
        },
        {
            "metric_id": "opening_death_rate",
            "match_datetime": "2026-02-04T12:00:00",
            "match_key": "m4",
            "map_partition": "m4-map1",
            "match_id": "m4",
            "player_steam_id": "p4",
            "map_name": "inferno",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 0.10,
            "effective_n": 16.0,
        },
    ]

    scoring = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=1, min_train_windows=1),
    )
    scored = scoring.scored_rows.sort_values("match_datetime")
    last_row = scored.iloc[-1]

    assert last_row["expected_value"] == pytest.approx((0.40 + 0.42 + 0.38) / 3.0)
    assert last_row["residual"] < 0
    assert last_row["z_score"] > 0
    assert last_row["z_score"] <= load_player_strength_config().z_clip
    assert last_row["residual_std"] > 0
    assert last_row["expected_model_version"] == "player_strength_expected_v1"
    assert last_row["expected_model_config_hash"]


def test_null_actual_value_with_observed_flag_is_excluded_from_training_and_scoring() -> None:
    rows = [
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-01T00:00:00",
            "actual_value": 1.0,
            "is_observed": True,
            "effective_n": 20.0,
            "map_name": "mirage",
            "side_context": "all",
        },
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-02T00:00:00",
            "actual_value": None,
            "is_observed": True,
            "effective_n": 20.0,
            "map_name": "mirage",
            "side_context": "all",
        },
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-03T00:00:00",
            "actual_value": 2.0,
            "is_observed": True,
            "effective_n": 20.0,
            "map_name": "mirage",
            "side_context": "all",
        },
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-01-04T00:00:00",
            "actual_value": 3.0,
            "is_observed": True,
            "effective_n": 20.0,
            "map_name": "mirage",
            "side_context": "all",
        },
    ]

    scored = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=1, min_train_windows=1),
    ).scored_rows.sort_values("match_datetime")

    null_row = scored.iloc[1]
    third_row = scored.iloc[2]
    fourth_row = scored.iloc[3]

    assert pd.isna(null_row["residual"])
    assert pd.isna(null_row["z_score"])
    assert null_row["expected_value"] == pytest.approx(1.0)
    assert third_row["expected_value"] == pytest.approx(1.0)
    assert fourth_row["expected_value"] == pytest.approx(1.5)


def test_default_contexts_ignore_generic_strength_columns_even_when_present() -> None:
    rows = pd.DataFrame(
        [
            {
                "metric_id": "kills_per_round",
                "match_datetime": "2026-01-01T00:00:00",
                "actual_value": 1.0,
                "is_observed": True,
                "effective_n": 20.0,
                "map_name": "mirage",
                "side_context": "all",
                "team_rank_asof": 5,
                "opponent_rank_asof": 12,
                "team_points_asof": 900,
                "opponent_points_asof": 780,
                "team_win_rate_30d": 0.70,
                "opponent_win_rate_30d": 0.48,
                "team_win_rate_90d": 0.68,
                "opponent_win_rate_90d": 0.50,
                "team_win_rate_all": 0.66,
                "opponent_win_rate_all": 0.51,
                "team_days_since_last_match": 4.0,
                "opponent_days_since_last_match": 7.0,
                "team_strength": 9999.0,
                "opponent_strength": -9999.0,
                "strength_diff": 19998.0,
            },
            {
                "metric_id": "kills_per_round",
                "match_datetime": "2026-01-02T00:00:00",
                "actual_value": 2.0,
                "is_observed": True,
                "effective_n": 20.0,
                "map_name": "nuke",
                "side_context": "all",
                "team_rank_asof": 6,
                "opponent_rank_asof": 10,
                "team_points_asof": 890,
                "opponent_points_asof": 800,
                "team_win_rate_30d": 0.68,
                "opponent_win_rate_30d": 0.50,
                "team_win_rate_90d": 0.66,
                "opponent_win_rate_90d": 0.52,
                "team_win_rate_all": 0.64,
                "opponent_win_rate_all": 0.53,
                "team_days_since_last_match": 3.0,
                "opponent_days_since_last_match": 8.0,
                "team_strength": 8888.0,
                "opponent_strength": -8888.0,
                "strength_diff": 17776.0,
            },
        ]
    )

    scored = score_expected_metric_observations(
        rows,
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=1, min_train_windows=1),
    )

    selected = set(scored.metric_diagnostics["kills_per_round"]["selected_feature_columns"])
    assert "team_strength" not in selected
    assert "opponent_strength" not in selected
    assert "strength_diff" not in selected
    assert "team_rank_asof" in selected
    assert "opponent_rank_asof" in selected
    assert "team_days_since_last_match" in selected
    assert "opponent_days_since_last_match" in selected


# ---------------------------------------------------------------------------
# Team ranking as-of context — expected_models.py behavior tests
# ---------------------------------------------------------------------------

def _make_ranking_rows(
    *,
    n_history: int = 25,
    base_date: str = "2026-01-01",
    team_rank: int | None = 5,
    opponent_rank: int | None = 10,
    team_points: int | None = 1000,
    opponent_points: int | None = 800,
    score_date: str = "2026-02-01",
    actual_value: float = 1.5,
) -> list[dict]:
    """Build a minimal observation list with team ranking context for scoring tests."""
    rows = []
    import datetime as dt
    start = dt.date.fromisoformat(base_date)
    for i in range(n_history):
        d = start + dt.timedelta(days=i)
        rows.append(
            {
                "metric_id": "kills_per_round",
                "match_datetime": f"{d.isoformat()}T12:00:00",
                "match_key": f"hist-{i}",
                "map_partition": f"hist-{i}-map1",
                "match_id": f"hist-{i}",
                "player_steam_id": f"p{i}",
                "map_name": "mirage",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 1.0,
                "effective_n": 20.0,
                "team_rank_asof": team_rank,
                "opponent_rank_asof": opponent_rank,
                "team_points_asof": float(team_points) if team_points is not None else None,
                "opponent_points_asof": float(opponent_points) if opponent_points is not None else None,
                "team_rank_is_observed": team_rank is not None,
                "opponent_rank_is_observed": opponent_rank is not None,
            }
        )
    # Score row in a new window after all history.
    rows.append(
        {
            "metric_id": "kills_per_round",
            "match_datetime": f"{score_date}T12:00:00",
            "match_key": "score-match",
            "map_partition": "score-match-map1",
            "match_id": "score-match",
            "player_steam_id": "p_score",
            "map_name": "inferno",
            "side_context": "all",
            "is_observed": True,
            "actual_value": actual_value,
            "effective_n": 20.0,
            "team_rank_asof": team_rank,
            "opponent_rank_asof": opponent_rank,
            "team_points_asof": float(team_points) if team_points is not None else None,
            "opponent_points_asof": float(opponent_points) if opponent_points is not None else None,
            "team_rank_is_observed": team_rank is not None,
            "opponent_rank_is_observed": opponent_rank is not None,
        }
    )
    return rows


def test_team_rank_asof_used_as_context_feature_not_rated_metric() -> None:
    """
    AC2: team_rank_asof / opponent_rank_asof are consumed as expected-value context
    features only. They must appear in selected_feature_columns of the diagnostics
    but must NOT appear as any metric_id (they are never a rated metric).
    """
    rows = _make_ranking_rows(team_rank=3, opponent_rank=15)
    result = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=10, min_train_windows=2),
    )
    diag = result.metric_diagnostics["kills_per_round"]
    selected = set(diag["selected_feature_columns"])
    # Ranking features present as context
    assert "team_rank_asof" in selected, "team_rank_asof must be a context feature"
    assert "opponent_rank_asof" in selected, "opponent_rank_asof must be a context feature"
    assert "rank_diff_team_minus_opponent" in selected, "strength_difference group must include rank diff"
    # Ranking is never a metric_id in any row
    for row in result.scored_rows.itertuples():
        assert row.metric_id != "team_rank_asof", "team_rank_asof must not be a rated metric"
        assert row.metric_id != "opponent_rank_asof", "opponent_rank_asof must not be a rated metric"


def test_unranked_team_null_rank_propagates_gracefully_no_silent_zero() -> None:
    """
    AC3: when team_rank_asof / opponent_rank_asof are NULL (unranked teams),
    the expected-value model must not see a silent zero. Columns must be all-NaN
    for those groups, causing the group to drop from features (missing_context_groups)
    rather than polluting the model with zero-rank noise.
    """
    rows = _make_ranking_rows(team_rank=None, opponent_rank=None, team_points=None, opponent_points=None)
    result = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=10, min_train_windows=2),
    )
    diag = result.metric_diagnostics["kills_per_round"]
    selected = set(diag["selected_feature_columns"])
    missing = set(diag["missing_context_groups"])

    # Ranking context columns must NOT appear as selected features when all-NULL
    assert "team_rank_asof" not in selected, (
        "team_rank_asof must not be selected when all rows are NULL (no silent zero)"
    )
    assert "opponent_rank_asof" not in selected, (
        "opponent_rank_asof must not be selected when all rows are NULL"
    )
    # The team_strength / opponent_strength groups must be in missing_context_groups
    # (or strength_difference also absent since both sides are null)
    assert "team_strength" in missing or "opponent_strength" in missing, (
        "Unranked (all-NULL) ranking groups must appear in missing_context_groups"
    )
    # Scoring must still complete without error and produce valid residuals
    scored = result.scored_rows
    score_rows = scored[scored["match_id"] == "score-match"]
    assert not score_rows.empty
    assert score_rows["z_score"].notna().all(), "z_score must be computed even when team rank is absent"


def test_partial_ranking_availability_mixed_ranked_unranked() -> None:
    """
    AC3 + AC4: when some rows have rankings and some do not (mixed),
    ranked rows should use the context feature while overall scoring still works.
    The partial availability must not crash or produce silent zeros.
    """
    history_ranked = _make_ranking_rows(n_history=20, team_rank=7, opponent_rank=12)
    # Inject 5 unranked rows into the middle of history
    import datetime as dt
    base = dt.date(2026, 1, 21)
    for i in range(5):
        d = base + dt.timedelta(days=i)
        history_ranked.append(
            {
                "metric_id": "kills_per_round",
                "match_datetime": f"{d.isoformat()}T12:00:00",
                "match_key": f"unranked-{i}",
                "map_partition": f"unranked-{i}-map1",
                "match_id": f"unranked-{i}",
                "player_steam_id": f"p_unranked_{i}",
                "map_name": "nuke",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 0.8,
                "effective_n": 15.0,
                "team_rank_asof": None,   # unranked
                "opponent_rank_asof": None,
                "team_points_asof": None,
                "opponent_points_asof": None,
                "team_rank_is_observed": False,
                "opponent_rank_is_observed": False,
            }
        )
    result = score_expected_metric_observations(
        pd.DataFrame(history_ranked),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=10, min_train_windows=2),
    )
    # No crash, scores produced
    scored = result.scored_rows
    assert len(scored) == len(history_ranked)
    # Mixed NaN + value columns are allowed to be selected or dropped — either is valid;
    # critical property: no row gets a zero rank when it was supposed to be NULL.
    for _, row in scored.iterrows():
        if row.get("team_rank_is_observed") is False:
            # The model may have used the column if partially available,
            # but the actual rank value in the observation must not have been turned to 0.
            team_rank_val = row.get("team_rank_asof")
            assert pd.isna(team_rank_val) or team_rank_val is None, (
                f"Unranked row must have NULL team_rank_asof, got {team_rank_val}"
            )


def test_asof_join_does_not_use_same_window_data() -> None:
    """
    AC1 + AC4 (leakage guard): strength context from the current window must NOT
    influence the expected value for that same window. The walk-forward loop in
    score_expected_metric_observations only trains on history_mask (strictly prior
    windows), so even if ranking context is present in the current window, it only
    affects the *prediction step* (Ridge branch prediction using current-window features),
    not the training set.

    With 15 history rows and ranking features present, the model takes the Ridge branch
    (min_train_rows=10, min_train_windows=1 satisfied). The Ridge model is fit on the
    first-window history only, then applied to the second-window's rank context. Because
    the history rows all have actual_value=1.0 with uniform rank-5/10 context, the Ridge
    prediction for any rank context is still anchored near 1.0 (the training mean),
    so the expected value must be close to 1.0 regardless of the extreme rank-1 context
    passed in the scoring window.
    """
    # Two windows. Window 1: rank 5, Window 2 (score target): rank 1 (extreme elite)
    rows = []
    for i in range(15):
        rows.append(
            {
                "metric_id": "kills_per_round",
                "match_datetime": "2026-01-01T12:00:00",
                "match_key": f"hist-{i}",
                "map_partition": f"hist-{i}-map1",
                "match_id": f"hist-{i}",
                "player_steam_id": f"p{i}",
                "map_name": "mirage",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 1.0,
                "effective_n": 20.0,
                "team_rank_asof": 5,
                "opponent_rank_asof": 10,
                "team_points_asof": 900.0,
                "opponent_points_asof": 700.0,
            }
        )
    rows.append(
        {
            "metric_id": "kills_per_round",
            "match_datetime": "2026-02-01T12:00:00",
            "match_key": "score-m",
            "map_partition": "score-m-map1",
            "match_id": "score-m",
            "player_steam_id": "p_score",
            "map_name": "dust2",
            "side_context": "all",
            "is_observed": True,
            "actual_value": 2.0,
            "effective_n": 20.0,
            # Different rank context in the scoring window — must NOT retrain on this
            "team_rank_asof": 1,
            "opponent_rank_asof": 1,
            "team_points_asof": 2000.0,
            "opponent_points_asof": 2000.0,
        }
    )
    result = score_expected_metric_observations(
        pd.DataFrame(rows),
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=10, min_train_windows=1),
    )
    scored = result.scored_rows
    score_row = scored[scored["match_id"] == "score-m"].iloc[0]
    # Expected value must be anchored to history (rank-5 context mean ≈ 1.0),
    # not pulled toward the rank-1 score-window context.
    assert score_row["expected_value"] == pytest.approx(1.0, abs=0.3), (
        "Expected value must be based on history only — current-window ranking context "
        f"must not shift training. Got {score_row['expected_value']}"
    )
    diag = result.metric_diagnostics["kills_per_round"]
    # 16 total rows (15 history + 1 score row) are training-eligible by the observed+opportunity mask.
    # The walk-forward enforces strict prior-window-only training per window, not via this count.
    assert diag["training_eligible_row_count"] == 16, "All 16 eligible rows tracked in metric summary"
    assert diag["window_count"] == 2, "Should have exactly 2 distinct windows (Jan 1 + Feb 1)"


def test_bigint_to_integer_cast_contract_columns_accepted_by_model() -> None:
    """
    AC5 (BIGINT/INTEGER cast contract): the model accepts integer team rank values
    (which are the result of CAST(player_team_hltv_id AS INTEGER) in the SQL layer)
    without type errors or silent conversion to object dtype.
    """
    rows = _make_ranking_rows(
        team_rank=7,        # integer, as returned from the platform database integer column
        opponent_rank=23,   # integer
        team_points=1050,
        opponent_points=620,
    )
    # Simulate what the SQL layer returns: int64 for rank, float64 for points
    frame = pd.DataFrame(rows)
    frame["team_rank_asof"] = frame["team_rank_asof"].astype("Int64")        # nullable int
    frame["opponent_rank_asof"] = frame["opponent_rank_asof"].astype("Int64")
    frame["team_points_asof"] = frame["team_points_asof"].astype("float64")
    frame["opponent_points_asof"] = frame["opponent_points_asof"].astype("float64")

    result = score_expected_metric_observations(
        frame,
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=10, min_train_windows=2),
    )
    diag = result.metric_diagnostics["kills_per_round"]
    selected = set(diag["selected_feature_columns"])
    assert "team_rank_asof" in selected, (
        "team_rank_asof with Int64 dtype must be accepted as a numeric feature"
    )
    assert "opponent_rank_asof" in selected, (
        "opponent_rank_asof with Int64 dtype must be accepted as a numeric feature"
    )


# ---------------------------------------------------------------------------
# NIT-2: cross-n_jobs determinism — scoring output must be identical whether
# scored serially (n_jobs=1) or in a process pool (n_jobs=2).  This locks the
# determinism guarantee the adaptive-default (L-4) relies on.
# ---------------------------------------------------------------------------

def _multi_metric_rows() -> list[dict]:
    """Observation rows across THREE metrics so n_jobs=2 actually parallelizes.

    The scoring pool fans out over metric_id, so a single-metric fixture would
    silently run serial even at n_jobs=2.  Three configured combat metrics force
    the parallel path while keeping the test fast.
    """
    import datetime as dt

    metrics = ("kills_per_round", "damage_per_round", "survival_rate")
    start = dt.date(2026, 1, 1)
    rows: list[dict] = []
    for metric_id in metrics:
        for i in range(20):
            d = start + dt.timedelta(days=i)
            rows.append(
                {
                    "metric_id": metric_id,
                    "match_datetime": f"{d.isoformat()}T12:00:00",
                    "match_key": f"hist-{i}",
                    "map_partition": f"hist-{i}-map1",
                    "match_id": f"hist-{i}",
                    "player_steam_id": f"p{i}",
                    "map_name": "mirage",
                    "side_context": "all",
                    "is_observed": True,
                    "actual_value": 1.0 + (i % 5) * 0.1,
                    "effective_n": 20.0,
                }
            )
        # Score row in a new window after history.
        rows.append(
            {
                "metric_id": metric_id,
                "match_datetime": "2026-02-01T12:00:00",
                "match_key": "score-match",
                "map_partition": "score-match-map1",
                "match_id": "score-match",
                "player_steam_id": "p_score",
                "map_name": "inferno",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 1.4,
                "effective_n": 20.0,
            }
        )
    return rows


def _score_with_n_jobs(frame: pd.DataFrame, n_jobs: int, monkeypatch) -> "object":
    monkeypatch.setenv("SCORE_N_JOBS", str(n_jobs))
    return score_expected_metric_observations(
        frame,
        rating_config=load_player_strength_config(),
        expected_model_config=ExpectedModelConfig(min_train_rows=10, min_train_windows=2),
    )


def test_scoring_output_identical_across_n_jobs(monkeypatch) -> None:
    """NIT-2: scoring the SAME input at n_jobs=1 vs n_jobs=2 must be equal.

    n_jobs only changes scheduling, never results.  The fixture spans three
    metrics so n_jobs=2 genuinely exercises the process pool (the pool fans out
    over metric_id).  We assert both scored_rows and metric_diagnostics match.
    """
    from pandas.testing import assert_frame_equal

    frame = pd.DataFrame(_multi_metric_rows())

    serial = _score_with_n_jobs(frame.copy(), 1, monkeypatch)
    parallel = _score_with_n_jobs(frame.copy(), 2, monkeypatch)

    # scored_rows: identical content (sort to a canonical order first so any
    # incidental row-order difference doesn't mask a true equality check).
    sort_keys = ["metric_id", "match_id", "player_steam_id", "map_partition"]
    serial_rows = serial.scored_rows.sort_values(sort_keys).reset_index(drop=True)
    parallel_rows = parallel.scored_rows.sort_values(sort_keys).reset_index(drop=True)
    assert_frame_equal(serial_rows, parallel_rows, check_like=True)

    # metric_diagnostics: same set of metrics scored.
    assert set(serial.metric_diagnostics) == set(parallel.metric_diagnostics)
    assert set(serial.metric_diagnostics) == {
        "kills_per_round",
        "damage_per_round",
        "survival_rate",
    }, "fixture must score exactly the three configured metrics (parallel path)"
    # Per-metric diagnostics must be equal across schedulers.
    for metric_id in serial.metric_diagnostics:
        assert serial.metric_diagnostics[metric_id] == parallel.metric_diagnostics[metric_id], (
            f"metric_diagnostics for {metric_id} differ between n_jobs=1 and n_jobs=2"
        )
