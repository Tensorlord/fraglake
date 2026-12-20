from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
MODEL_DIR = ROOT / "map_prediction_model"

import sys

sys.path.insert(0, str(MODEL_DIR))

from feature_contract import (  # noqa: E402
    ColumnSchema,
    load_returns_table_schema,
    load_top_level_select_output_columns,
    parse_returns_table_schema,
    validate_dataframe_against_schema,
    validate_required_feature_columns,
)


def test_scoring_alias_schema_matches_base_function() -> None:
    base_sql = (MODEL_DIR / "03_upcoming_match_scoring_function.sql").read_text(encoding="utf-8")
    alias_schema = load_returns_table_schema(MODEL_DIR / "05_map_prediction_scoring_function_alias.sql")
    base_schema = parse_returns_table_schema(base_sql, function_name="hltv_ml.f_map1_scoring_features")

    assert [(c.name, c.sql_type) for c in alias_schema] == [(c.name, c.sql_type) for c in base_schema]


def test_training_view_contains_all_scoring_columns() -> None:
    training_columns = load_top_level_select_output_columns(
        MODEL_DIR / "02_map1_training_features.sql",
        from_marker="FROM match_map_grid g",
    )
    scoring_schema = load_returns_table_schema(MODEL_DIR / "05_map_prediction_scoring_function_alias.sql")
    missing = [col.name for col in scoring_schema if col.name not in set(training_columns)]

    assert not missing, f"Training view is missing scoring columns: {missing}"


def test_validate_dataframe_against_schema_fails_on_missing_extra_or_order() -> None:
    schema = [
        ColumnSchema(name="candidate_map", sql_type="TEXT"),
        ColumnSchema(name="x_ban_rate_all", sql_type="NUMERIC"),
    ]

    wrong_order = pd.DataFrame(
        {"x_ban_rate_all": [Decimal("0.1")], "candidate_map": ["nuke"]}
    )
    with pytest.raises(ValueError, match="order"):
        validate_dataframe_against_schema(wrong_order, schema=schema, context="test")

    missing = pd.DataFrame({"candidate_map": ["nuke"]})
    with pytest.raises(ValueError, match="missing"):
        validate_dataframe_against_schema(missing, schema=schema, context="test")

    extra = pd.DataFrame(
        {
            "candidate_map": ["nuke"],
            "x_ban_rate_all": [Decimal("0.1")],
            "unexpected_col": [1],
        }
    )
    with pytest.raises(ValueError, match="extra"):
        validate_dataframe_against_schema(extra, schema=schema, context="test")


def test_validate_dataframe_against_schema_fails_on_dtype_mismatch() -> None:
    schema = [ColumnSchema(name="x_ban_rate_all", sql_type="NUMERIC")]
    bad_dtype = pd.DataFrame({"x_ban_rate_all": ["not-a-number"]})

    with pytest.raises(ValueError, match="dtype mismatch"):
        validate_dataframe_against_schema(bad_dtype, schema=schema, context="test")


def test_validate_required_feature_columns_detects_missing_extra_and_order() -> None:
    required = ["candidate_map", "x_ban_rate_all"]
    allowed_non_features = ["match_datetime"]

    with pytest.raises(ValueError, match="missing required features"):
        validate_required_feature_columns(
            actual_columns=["candidate_map", "match_datetime"],
            required_columns=required,
            allowed_non_feature_columns=allowed_non_features,
            context="test",
        )

    with pytest.raises(ValueError, match="unexpected extra features"):
        validate_required_feature_columns(
            actual_columns=["candidate_map", "x_ban_rate_all", "x_pick_rate_all"],
            required_columns=required,
            allowed_non_feature_columns=allowed_non_features,
            context="test",
        )

    with pytest.raises(ValueError, match="order mismatch"):
        validate_required_feature_columns(
            actual_columns=["x_ban_rate_all", "candidate_map", "match_datetime"],
            required_columns=required,
            allowed_non_feature_columns=allowed_non_features,
            context="test",
        )

