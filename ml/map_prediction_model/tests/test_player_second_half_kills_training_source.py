"""Source description returned by load_training_frame_for_cli.

Training records where its frame came from in the training report. The DuckDB
loader is replaced by a fake returning a small frame, so no lake is touched.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import player_second_half_kills_training as training  # noqa: E402
from player_second_half_kills_duckdb_loader import PlayerSecondHalfKillsDuckDBConfig  # noqa: E402


def test_duckdb_source_records_lake_prefixes_and_query_options(monkeypatch) -> None:
    frame = pd.DataFrame({"match_id": [1], "future_kills_r13_plus": [8]})
    config = PlayerSecondHalfKillsDuckDBConfig(
        gold_prefix="g", silver_prefix="s", limit=5, min_row_count=2, order_by="stable"
    )
    seen = {}

    def fake_load(received):
        seen["config"] = received
        return frame

    monkeypatch.setattr(training, "load_player_second_half_kills_training_frame_duckdb", fake_load)

    loaded, source = training.load_training_frame_for_cli(input_cache=None, duckdb_config=config)

    assert loaded is frame
    assert seen["config"] is config
    assert source == {
        "source_type": "duckdb",
        "gold_prefix": "g",
        "silver_prefix": "s",
        "limit": 5,
        "min_row_count": 2,
        "order_by": "stable",
    }
