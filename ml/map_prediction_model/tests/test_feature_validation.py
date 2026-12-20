from pathlib import Path
import sys

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import predict_match_maps as pmm


def _scoring_schema() -> list[pmm.ColumnSchema]:
    return [
        pmm.ColumnSchema(name="candidate_map", sql_type="TEXT"),
        pmm.ColumnSchema(name="x_strength", sql_type="DOUBLE PRECISION"),
        pmm.ColumnSchema(name="match_datetime", sql_type="TIMESTAMP"),
    ]


def test_build_model_matrix_returns_feature_order_subset() -> None:
    frame = pd.DataFrame(
        {
            "candidate_map": ["Ancient", "Nuke"],
            "x_strength": [0.72, 0.31],
            "match_datetime": pd.to_datetime(["2026-03-01 18:00:00", "2026-03-01 18:00:00"]),
        }
    )

    matrix = pmm.build_model_matrix(
        df=frame,
        feature_columns=["candidate_map", "x_strength"],
        scoring_schema=_scoring_schema(),
        allowed_non_feature_columns=["match_datetime"],
        target="occurrence",
    )

    assert matrix.columns.tolist() == ["candidate_map", "x_strength"]
    assert matrix["candidate_map"].tolist() == ["Ancient", "Nuke"]


def test_build_model_matrix_rejects_missing_required_feature() -> None:
    frame = pd.DataFrame(
        {
            "candidate_map": ["Ancient", "Nuke"],
            "match_datetime": pd.to_datetime(["2026-03-01 18:00:00", "2026-03-01 18:00:00"]),
        }
    )

    with pytest.raises(ValueError, match="missing required features"):
        pmm.build_model_matrix(
            df=frame,
            feature_columns=["candidate_map", "x_strength"],
            scoring_schema=_scoring_schema(),
            allowed_non_feature_columns=["match_datetime"],
            target="occurrence",
        )


def test_build_model_matrix_allows_extra_feature_and_subsets_to_contract() -> None:
    frame = pd.DataFrame(
        {
            "candidate_map": ["Ancient", "Nuke"],
            "x_strength": [0.72, 0.31],
            "leaky_signal": [1, 1],
        }
    )

    matrix = pmm.build_model_matrix(
        df=frame,
        feature_columns=["candidate_map", "x_strength"],
        scoring_schema=_scoring_schema(),
        allowed_non_feature_columns=[],
        target="occurrence",
    )

    assert matrix.columns.tolist() == ["candidate_map", "x_strength"]
    assert "leaky_signal" not in matrix.columns
