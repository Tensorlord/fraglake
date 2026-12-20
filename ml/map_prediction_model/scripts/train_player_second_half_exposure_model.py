#!/usr/bin/env python3
"""Train player_second_half_exposure_v1 map-level exposure models."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from player_second_half_exposure_training import (  # noqa: E402
    LONG_MAP_FUTURE_ROUND_THRESHOLD,
    TARGET_NAME,
    ExposureDataQualityError,
    ExposureTrainingConfig,
    ExposureTrainingError,
    load_training_frame_for_cli,
    parse_model_list,
    train_player_second_half_exposure_models,
    write_exposure_artifacts,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Train and evaluate a separate map-level halftime exposure model for "
            "expected remaining rounds and overtime/long-map probabilities."
        )
    )
    parser.add_argument("--target-name", default=TARGET_NAME, choices=[TARGET_NAME])
    parser.add_argument("--models", default=None, help="Comma-separated model list. Dummy baseline is always included.")
    parser.add_argument("--output-dir", default="map_prediction_model/artifacts/player_second_half_exposure_v1")
    parser.add_argument(
        "--input-cache",
        required=True,
        help=(
            "Required .parquet, .csv, .pkl, or .pickle cache. Player-grain "
            "player_second_half_kills_v1 caches are automatically collapsed to map grain."
        ),
    )
    parser.add_argument("--holdout-fraction", type=float, default=0.2)
    parser.add_argument("--random-state", type=int, default=42)
    parser.add_argument("--rf-n-estimators", type=int, default=200)
    parser.add_argument("--min-samples-leaf", type=int, default=1)
    parser.add_argument("--slice-min-samples", type=int, default=1)
    parser.add_argument(
        "--long-map-future-round-threshold",
        type=int,
        default=LONG_MAP_FUTURE_ROUND_THRESHOLD,
        help="future_round_count threshold for long_map_label. Overtime remains future_round_count > 12.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        models = parse_model_list(args.models)
        df, dataset_source = load_training_frame_for_cli(
            input_cache=Path(args.input_cache),
            long_map_future_round_threshold=args.long_map_future_round_threshold,
        )
        config = ExposureTrainingConfig(
            output_dir=Path(args.output_dir),
            models=models,
            holdout_fraction=args.holdout_fraction,
            random_state=args.random_state,
            rf_n_estimators=args.rf_n_estimators,
            min_samples_leaf=args.min_samples_leaf,
            slice_min_samples=args.slice_min_samples,
            long_map_future_round_threshold=args.long_map_future_round_threshold,
        )
        outcome = train_player_second_half_exposure_models(
            df,
            config=config,
            dataset_source=dataset_source,
        )
        outcome = write_exposure_artifacts(outcome, config.output_dir)
    except (ExposureDataQualityError, ExposureTrainingError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(outcome.report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
