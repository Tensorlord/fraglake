from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import pandas as pd


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm


def _load_materialized_module():
    script_path = ROOT_DIR / "scripts" / "run_real_veto_feature_experiments.py"
    spec = importlib.util.spec_from_file_location("real_veto_feature_experiments", script_path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_load_training_frame_reads_parquet(tmp_path: Path) -> None:
    frame = pd.DataFrame(
        {
            "match_key": ["m2", "m1"],
            "match_datetime": ["2026-01-02 12:00:00", "2026-01-01 12:00:00"],
            "candidate_map": ["nuke", "ancient"],
            "best_of": [3, 3],
        }
    )
    parquet_path = tmp_path / "train.parquet"
    frame.to_parquet(parquet_path, index=False)

    loaded = tmm.load_training_frame(
        "postgresql://unused",
        "hltv_ml.v_unused",
        training_frame_parquet=str(parquet_path),
    )

    assert loaded["match_key"].tolist() == ["m1", "m2"]
    assert str(loaded["match_datetime"].dtype).startswith("datetime64")


def test_shortlist_target_feature_settings_prefers_best_unique_logit_settings() -> None:
    module = _load_materialized_module()

    results = [
        {
            "target": "leftover_v2",
            "model": "logit",
            "feature_profile": "transfer_priors",
            "weighting_regime": "uniform",
            "test_metrics": {"multiclass_logloss": 1.10},
        },
        {
            "target": "leftover_v2",
            "model": "logit",
            "feature_profile": "legacy_baseline",
            "weighting_regime": "uniform",
            "test_metrics": {"multiclass_logloss": 1.20},
        },
        {
            "target": "leftover_v2",
            "model": "logit",
            "feature_profile": "transfer_priors",
            "weighting_regime": "balanced_best_of",
            "test_metrics": {"multiclass_logloss": 1.05},
        },
        {
            "target": "leftover_v2",
            "model": "rf",
            "feature_profile": "transfer_priors",
            "weighting_regime": "uniform",
            "test_metrics": {"multiclass_logloss": 0.95},
        },
    ]

    shortlist = module.shortlist_target_feature_settings(
        results,
        target_name="leftover_v2",
        shortlist_size=2,
    )

    assert shortlist == [
        {"feature_profile": "transfer_priors", "weighting_regime": "balanced_best_of"},
        {"feature_profile": "transfer_priors", "weighting_regime": "uniform"},
    ]


def test_materialized_cache_round_trip(tmp_path: Path) -> None:
    module = _load_materialized_module()

    target_frames = {
        "leftover_v2": pd.DataFrame({"match_key": ["m1"], "candidate_map": ["ancient"], "is_leftover_label": [1]}),
        "team_pick_ordered_v2": pd.DataFrame(
            {"match_key": ["m1"], "candidate_map": ["ancient"], "team_role": ["team_x"], "is_team_pick_ordered_label": [1]}
        ),
        "team_pick_unordered_v2": pd.DataFrame(
            {"match_key": ["m1"], "candidate_map": ["ancient"], "team_role": ["team_x"], "is_team_pick_unordered_label": [1]}
        ),
    }

    manifest = module._write_materialized_cache(tmp_path, target_frames)
    loaded_frames, loaded_manifest = module._load_materialized_cache(tmp_path)

    assert manifest["signature"] == module._materialization_signature()
    assert loaded_manifest["signature"] == module._materialization_signature()
    assert loaded_frames is not None
    for target_name, frame in target_frames.items():
        assert target_name in loaded_frames
        assert loaded_frames[target_name].shape == frame.shape
