from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import preprocessing as pp


def test_infer_preprocessing_columns_respects_forced_categorical() -> None:
    frame = pd.DataFrame(
        {
            "team_x_hltv_id": [1, 2],
            "candidate_map": ["Nuke", "Mirage"],
            "x_ban_rate_all": [0.1, 0.2],
        }
    )

    categorical, numeric = pp.infer_preprocessing_columns(frame)

    assert "team_x_hltv_id" in categorical
    assert "candidate_map" in categorical
    assert "x_ban_rate_all" in numeric


def test_contract_hash_is_stable_and_validates_shape() -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    pp.validate_preprocessing_contract_shape(contract)

    hash_a = pp.preprocessing_contract_hash(contract)
    hash_b = pp.preprocessing_contract_hash(contract)
    assert hash_a == hash_b


def test_contract_shape_rejects_invalid_partition() -> None:
    bad_contract = {
        "contract_version": "1.0.0",
        "contract_kind": "sklearn_column_transformer_v1",
        "feature_columns": ["candidate_map", "x_ban_rate_all"],
        "categorical_columns": ["candidate_map"],
        "numeric_columns": ["x_ban_rate_all", "unexpected_col"],
        "forced_categorical_columns": ["candidate_map"],
        "imputation": {"categorical_strategy": "most_frequent", "numeric_strategy": "median"},
        "scaling": {"numeric_scaler": "standard", "with_mean": False},
        "encoding": {"categorical_encoder": "one_hot", "handle_unknown": "ignore"},
        "compatibility": {"requires_exact_contract_hash_match": True},
    }

    with pytest.raises(ValueError, match="partition"):
        pp.validate_preprocessing_contract_shape(bad_contract)


def test_contract_records_numeric_add_indicator() -> None:
    # The imputation block must record the add_indicator config so
    # the contract hash captures it and train/inference rebuild the identical
    # transformer.
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "team_rank_asof"],
        categorical_columns=["candidate_map"],
        numeric_columns=["team_rank_asof"],
    )
    pp.validate_preprocessing_contract_shape(contract)
    assert contract["contract_version"] == "1.2.0"
    assert contract["imputation"]["numeric_add_indicator"] is True


def test_numeric_add_indicator_changes_contract_hash() -> None:
    # Flipping add_indicator must change the hash so the just-
    # registered models are invalidated and a retrain is forced (no silent
    # parity break against an old fitted transformer).
    with_indicator = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "team_rank_asof"],
        categorical_columns=["candidate_map"],
        numeric_columns=["team_rank_asof"],
    )
    legacy = dict(with_indicator)
    legacy["contract_version"] = "1.1.0"
    legacy["imputation"] = {
        "categorical_strategy": pp.CAT_IMPUTER_STRATEGY,
        "numeric_strategy": pp.NUM_IMPUTER_STRATEGY,
    }
    assert pp.preprocessing_contract_hash(with_indicator) != pp.preprocessing_contract_hash(legacy)


def test_preprocessor_emits_missingness_indicator_and_flags_unranked() -> None:
    # A structurally-NULL numeric (unranked team -> NULL
    # team_rank_asof) gets a companion "was-missing" indicator that the model
    # sees; the unranked row is flagged distinctly from ranked rows. The already
    # COALESCE'd count feature (never NULL) must NOT receive an indicator.
    frame = pd.DataFrame(
        {
            "candidate_map": ["Nuke", "Mirage", "Inferno", "Nuke"],
            "team_rank_asof": [3.0, 10.0, 25.0, np.nan],  # row 3 = UNRANKED
            "team_series_wr_when_map_played_all": [0.6, np.nan, 0.5, 0.55],
            "h2h_match_count_all": [2, 0, 1, 0],  # COALESCE'd: never NULL
        }
    )
    categorical, numeric = pp.infer_preprocessing_columns(frame)
    pre = pp.build_preprocessor(categorical_columns=categorical, numeric_columns=numeric)
    transformed = pre.fit_transform(frame)
    transformed = transformed.toarray() if hasattr(transformed, "toarray") else np.asarray(transformed)
    names = list(pre.get_feature_names_out())

    indicator_names = [n for n in names if "missingindicator" in n.lower()]
    # is_unranked signal present and fed to the model.
    rank_indicators = [n for n in indicator_names if "team_rank_asof" in n]
    assert rank_indicators, "expected an is_unranked indicator for team_rank_asof"
    # No indicator for the never-NULL COALESCE'd count.
    assert not any("h2h_match_count_all" in n for n in indicator_names)

    rank_idx = names.index(rank_indicators[0])
    rank_col = transformed[:, rank_idx]
    # Ranked rows (0,1,2) share one value; the unranked row (3) is distinct.
    assert rank_col[3] != rank_col[0]
    assert rank_col[0] == rank_col[1] == rank_col[2]


def test_contract_shape_accepts_legacy_v1_without_scaling() -> None:
    legacy_contract = {
        "contract_version": "1.0.0",
        "contract_kind": "sklearn_column_transformer_v1",
        "feature_columns": ["candidate_map", "x_ban_rate_all"],
        "categorical_columns": ["candidate_map"],
        "numeric_columns": ["x_ban_rate_all"],
        "forced_categorical_columns": ["candidate_map"],
        "imputation": {"categorical_strategy": "most_frequent", "numeric_strategy": "median"},
        "encoding": {"categorical_encoder": "one_hot", "handle_unknown": "ignore"},
        "compatibility": {"requires_exact_contract_hash_match": True},
    }

    pp.validate_preprocessing_contract_shape(legacy_contract)
