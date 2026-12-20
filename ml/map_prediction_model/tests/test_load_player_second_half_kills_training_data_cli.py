"""CLI behavior of scripts/load_player_second_half_kills_training_data.py.

The loader itself is replaced by a fake so no lake or network is touched; the
tests pin how CLI flags become loader config and how failures are reported.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))

SCRIPT_PATH = PROJECT_DIR / "scripts" / "load_player_second_half_kills_training_data.py"
_spec = importlib.util.spec_from_file_location("load_second_half_kills_cli", SCRIPT_PATH)
cli = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cli)


def test_flags_become_loader_config_and_summary_is_printed(monkeypatch, capsys) -> None:
    seen = {}

    def fake_load(config):
        seen["config"] = config
        return pd.DataFrame({"a": [1, 2], "b": [3, 4]})

    monkeypatch.setattr(cli, "load_player_second_half_kills_training_frame_duckdb", fake_load)

    exit_code = cli.main(
        [
            "--gold-prefix", "warehouse/gold",
            "--silver-prefix", "silver",
            "--min-row-count", "2",
            "--limit", "5",
            "--order-by", "none",
            "--cache-path", "cache.parquet",
        ]
    )

    assert exit_code == 0
    config = seen["config"]
    assert (config.min_row_count, config.limit, config.order_by) == (2, 5, "none")
    assert config.cache_path == "cache.parquet"
    summary = json.loads(capsys.readouterr().out)
    assert summary["rows"] == 2
    assert summary["columns"] == 2
    assert summary["target_name"] == "player_second_half_kills_v1"
    assert summary["order_by"] == "none"


def test_loader_error_is_reported_with_its_code(monkeypatch, capsys) -> None:
    def fake_load(_config):
        raise cli.DuckDBTrainingDataLoaderError("insufficient_rows", "too few rows")

    monkeypatch.setattr(cli, "load_player_second_half_kills_training_frame_duckdb", fake_load)

    exit_code = cli.main([])

    assert exit_code == 1
    assert "ERROR [insufficient_rows]: too few rows" in capsys.readouterr().err


def test_trino_flags_are_gone() -> None:
    with pytest.raises(SystemExit):
        cli.main(["--trino-host", "localhost"])
