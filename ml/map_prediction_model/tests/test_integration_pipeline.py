import argparse
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import predict_match_maps as pmm
import preprocessing as pp


FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "integration_pipeline_case.json"
ORDERED_FIXTURE_PATH = (
    Path(__file__).resolve().parent / "fixtures" / "ordered_integration_pipeline_cases.json"
)


class _FakeConnection:
    def execute(self, *_args, **_kwargs):
        return None


class _FakeEngine:
    def connect(self):
        return self

    def __enter__(self):
        return _FakeConnection()

    def __exit__(self, _exc_type, _exc, _tb):
        return False

    def dispose(self):
        return None


class _FixedProbModel:
    def __init__(self, positive_probs: list[float]) -> None:
        self._positive_probs = np.asarray(positive_probs, dtype=float)

    def predict_proba(self, features: pd.DataFrame) -> np.ndarray:
        if len(features) != len(self._positive_probs):
            raise AssertionError("Probability vector length mismatch.")
        return np.column_stack([1.0 - self._positive_probs, self._positive_probs])


def _write_scoring_sql(path: Path) -> None:
    path.write_text(
        """
CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_scoring_features()
RETURNS TABLE(
    candidate_map TEXT,
    x_strength DOUBLE PRECISION
)
LANGUAGE SQL
AS $$
SELECT
    'Ancient'::TEXT AS candidate_map,
    0.0::DOUBLE PRECISION AS x_strength
$$;
""".strip()
        + "\n",
        encoding="utf-8",
    )


def _write_ordered_scoring_sql(path: Path) -> None:
    path.write_text(
        """
CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_ordered_scoring_features()
RETURNS TABLE(
    order_slot INTEGER,
    slot_count INTEGER,
    starting_team_hltv_id INTEGER,
    starting_team_side TEXT,
    candidate_map TEXT,
    x_strength DOUBLE PRECISION
)
LANGUAGE SQL
AS $$
SELECT
    1::INTEGER AS order_slot,
    1::INTEGER AS slot_count,
    1::INTEGER AS starting_team_hltv_id,
    'team_x'::TEXT AS starting_team_side,
    'Ancient'::TEXT AS candidate_map,
    0.0::DOUBLE PRECISION AS x_strength
$$;
""".strip()
        + "\n",
        encoding="utf-8",
    )


def _load_ordered_integration_matrix() -> dict:
    return json.loads(ORDERED_FIXTURE_PATH.read_text(encoding="utf-8"))


def _ordered_rows_from_slot_scores(
    *,
    slot_raw_scores: dict[str, dict[str, float]],
    slot_count: int,
    starting_team_hltv_id: int,
    starting_team_side: str,
    feature_strength_by_map: dict[str, float],
) -> list[dict[str, float | int | str]]:
    rows: list[dict[str, float | int | str]] = []
    for slot in sorted(slot_raw_scores, key=int):
        for candidate_map in sorted(slot_raw_scores[slot]):
            rows.append(
                {
                    "order_slot": int(slot),
                    "slot_count": int(slot_count),
                    "starting_team_hltv_id": int(starting_team_hltv_id),
                    "starting_team_side": str(starting_team_side),
                    "candidate_map": str(candidate_map),
                    "x_strength": float(feature_strength_by_map[candidate_map]),
                }
            )
    return rows


def _ordered_prob_vector_from_rows(
    rows: list[dict[str, float | int | str]],
    slot_raw_scores: dict[str, dict[str, float]],
) -> list[float]:
    vector: list[float] = []
    for row in rows:
        slot = str(int(row["order_slot"]))
        candidate_map = str(row["candidate_map"])
        vector.append(float(slot_raw_scores[slot][candidate_map]))
    return vector


def test_run_prediction_legacy_mode_returns_retired_error_before_db_or_model_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _unexpected_read_sql(*_args, **_kwargs) -> pd.DataFrame:
        raise AssertionError("retired legacy mode must not query scoring SQL")

    def _unexpected_joblib_load(_path: Path) -> _FixedProbModel:
        raise AssertionError("retired legacy mode must not load artifacts")

    monkeypatch.setattr(pmm.pd, "read_sql", _unexpected_read_sql)
    monkeypatch.setattr(pmm.joblib, "load", _unexpected_joblib_load)

    args = argparse.Namespace(inference_mode="legacy")

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.run_prediction(args)

    assert exc.value.code == "model_family_retired"
    assert exc.value.field == "inference_mode"
    assert exc.value.details["retired_family"] == "legacy"


def test_registry_load_contract_validation_rejects_missing_required_tags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_strength"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_strength"],
    )
    contract_hash = pp.preprocessing_contract_hash(contract)
    report = {
        "feature_contract": {"feature_contract_hash": "expected-feature-contract-hash"},
        "targets": {
            "occurrence": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
            "decider": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
        },
    }

    monkeypatch.setattr(
        pmm,
        "load_models_from_registry",
        lambda **_kwargs: (
            {"occurrence": object(), "decider": object()},
            {
                "occurrence": SimpleNamespace(
                    model_uri="models:/occurrence_model/1",
                    tags={"preprocessing_contract_hash": contract_hash},
                ),
                "decider": SimpleNamespace(
                    model_uri="models:/decider_model/2",
                    tags={
                        "preprocessing_contract_hash": contract_hash,
                        "feature_contract_hash": "expected-feature-contract-hash",
                    },
                ),
            },
        ),
    )

    with pytest.raises(ValueError, match="missing feature_contract_hash tag"):
        pmm.load_models_from_registry_with_contract_validation(
            report=report,
            args=SimpleNamespace(
                mlflow_config="unused",
                registry_stage="Production",
                registry_version_occurrence=None,
                registry_version_decider=None,
            ),
        )


ORDERED_INTEGRATION_MATRIX = _load_ordered_integration_matrix()


@pytest.mark.parametrize("case", ORDERED_INTEGRATION_MATRIX["cases"], ids=lambda case: str(case["name"]))
def test_run_prediction_ordered_integration_matrix_executes_db_load_and_model_inference(
    case: dict,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _unexpected_read_sql(*_args, **_kwargs) -> pd.DataFrame:
        raise AssertionError("retired ordered mode must not query scoring SQL")

    def _unexpected_joblib_load(_path: Path) -> _FixedProbModel:
        raise AssertionError("retired ordered mode must not load artifacts")

    monkeypatch.setattr(pmm.pd, "read_sql", _unexpected_read_sql)
    monkeypatch.setattr(pmm.joblib, "load", _unexpected_joblib_load)

    args = argparse.Namespace(
        inference_mode="ordered",
        starting_team=case["request"]["starting_team"],
    )

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.run_prediction(args)

    assert exc.value.code == "model_family_retired"
    assert exc.value.field == "inference_mode"
    assert exc.value.details["retired_family"] == pmm.ORDERED_TARGET
