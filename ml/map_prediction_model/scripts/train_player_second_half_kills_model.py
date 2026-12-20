#!/usr/bin/env python3
"""Train player_second_half_kills_v1 regression models."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from player_second_half_kills_training import (  # noqa: E402
    IDENTITY_MODES,
    TARGET_NAME,
    BaselineGateError,
    GPUTrainingUnavailableError,
    PlayerSecondHalfKillsTrainingError,
    TrainingConfig,
    load_training_frame_for_cli,
    parse_model_list,
    train_player_second_half_kills_models,
    write_training_artifacts,
)
from player_second_half_kills_duckdb_loader import (  # noqa: E402
    DuckDBTrainingDataLoaderError,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Train and evaluate the player_second_half_kills_v1 GPU-first regression slate "
            "from the halftime training dataset read from the OVH lake."
        )
    )
    parser.add_argument("--target-name", default=TARGET_NAME, choices=[TARGET_NAME])
    parser.add_argument("--models", default=None, help="Comma-separated model list. Dummy baseline is always included.")
    parser.add_argument("--device", choices=["cuda", "cpu", "auto"], default="auto")
    parser.add_argument("--gpu-id", type=int, default=0)
    parser.add_argument("--require-gpu", action="store_true")
    parser.add_argument("--allow-cpu-fallback", action="store_true")
    parser.add_argument("--output-dir", default="map_prediction_model/artifacts/player_second_half_kills_v1")
    parser.add_argument("--input-cache", default=None, help="Optional .parquet, .csv, .pkl, or .pickle cache for smoke tests.")
    parser.add_argument(
        "--exposure-artifact",
        default=None,
        help=(
            "Optional player_second_half_exposure_v1 artifact output directory, metadata JSON, or bundle path. "
            "When provided, trains/evaluates a kill-rate candidate multiplied by expected remaining rounds."
        ),
    )
    parser.add_argument("--holdout-fraction", type=float, default=0.2)
    parser.add_argument("--random-state", type=int, default=42)
    parser.add_argument("--xgb-n-estimators", type=int, default=300)
    parser.add_argument("--xgb-learning-rate", type=float, default=0.05)
    parser.add_argument("--xgb-max-depth", type=int, default=6)
    parser.add_argument("--xgb-subsample", type=float, default=0.9)
    parser.add_argument("--xgb-colsample-bytree", type=float, default=0.9)
    parser.add_argument("--catboost-iterations", type=int, default=300)
    parser.add_argument("--catboost-learning-rate", type=float, default=0.05)
    parser.add_argument("--catboost-depth", type=int, default=6)
    parser.add_argument(
        "--identity-mode",
        choices=IDENTITY_MODES,
        default="none",
        help=(
            "Experimental player identity feature mode. The default 'none' preserves the common "
            "feature contract; 'catboost_steam_id' derives player_steam_id_cat for CatBoost specs only."
        ),
    )
    parser.add_argument("--slice-min-samples", type=int, default=1)
    parser.add_argument(
        "--no-require-beat-baseline",
        action="store_true",
        help="Write reports even when the best GPU challenger does not beat DummyRegressor.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        models = parse_model_list(args.models)
        df, dataset_source = load_training_frame_for_cli(
            input_cache=Path(args.input_cache) if args.input_cache else None
        )
        training_config = TrainingConfig(
            output_dir=Path(args.output_dir),
            models=models,
            device=args.device,
            gpu_id=args.gpu_id,
            require_gpu=args.require_gpu,
            allow_cpu_fallback=args.allow_cpu_fallback,
            holdout_fraction=args.holdout_fraction,
            random_state=args.random_state,
            xgb_n_estimators=args.xgb_n_estimators,
            xgb_learning_rate=args.xgb_learning_rate,
            xgb_max_depth=args.xgb_max_depth,
            xgb_subsample=args.xgb_subsample,
            xgb_colsample_bytree=args.xgb_colsample_bytree,
            catboost_iterations=args.catboost_iterations,
            catboost_learning_rate=args.catboost_learning_rate,
            catboost_depth=args.catboost_depth,
            identity_mode=args.identity_mode,
            slice_min_samples=args.slice_min_samples,
            require_beat_baseline=not args.no_require_beat_baseline,
            exposure_artifact_path=Path(args.exposure_artifact) if args.exposure_artifact else None,
        )
        outcome = train_player_second_half_kills_models(
            df,
            config=training_config,
            dataset_source=dataset_source,
        )
        outcome = write_training_artifacts(outcome, training_config.output_dir)
        if (
            training_config.require_beat_baseline
            and not outcome.report["readiness"]["best_gpu_challenger_beats_dummy"]
        ):
            print(
                "ERROR: Best GPU challenger did not beat DummyRegressor on holdout MAE for "
                "player_second_half_kills_v1. Failure report and artifacts were written.",
                file=sys.stderr,
            )
            print(json.dumps(outcome.report, indent=2, sort_keys=True))
            return 3
    except BaselineGateError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 3
    except (GPUTrainingUnavailableError, DuckDBTrainingDataLoaderError, PlayerSecondHalfKillsTrainingError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(outcome.report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
