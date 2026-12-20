"""Training-frame validation and cache writing of the DuckDB loader.

The loader validates every frame it reads from the lake against the dataset
contract before it is handed to training. These tests drive the validator
directly with small in-memory frames (a valid frame plus one change per case).
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import player_second_half_kills_duckdb_loader as loader  # noqa: E402


def _expected_columns() -> list[str]:
    return loader.expected_training_dataset_columns()


def _frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    base: dict[str, Any] = {column: 0 for column in _expected_columns()}
    base.update(
        {
            "target_name": loader.TARGET_NAME,
            "dataset_contract_version": loader.DEFAULT_DATASET_CONTRACT_VERSION,
            "match_key": "m-1001",
            "match_date": "2024-01-01",
            "match_datetime": "2024-01-01 12:00:00",
            "map_name": "ancient",
            "first_half_side": "CT",
            "second_half_side": "T",
            "contact_history_depth_bucket": "medium",
            "future_kills_r13_plus": 8,
        }
    )
    return pd.DataFrame([{**base, **row} for row in rows])


def _valid_rows() -> list[dict[str, Any]]:
    return [
        {"match_id": 1002, "map_partition": 2, "player_steam_id": "2", "match_datetime": "2024-01-02 12:00:00"},
        {"match_id": 1001, "map_partition": 1, "player_steam_id": "1", "match_datetime": "2024-01-01 12:00:00"},
    ]


def _validate(df: pd.DataFrame, min_row_count: int = 1) -> tuple[pd.DataFrame, dict[str, Any]]:
    return loader._sort_and_validate_training_frame(
        df, expected_columns=_expected_columns(), min_row_count=min_row_count
    )


def test_valid_frame_is_sorted_by_the_stable_key_and_summarised() -> None:
    out, summary = _validate(_frame(_valid_rows()))

    assert out["match_id"].tolist() == [1001, 1002]
    assert summary["row_count"] == 2
    assert summary["sort_key"] == loader.STABLE_SORT_COLUMNS


def test_missing_contract_column_is_rejected_by_name() -> None:
    df = _frame(_valid_rows()).drop(columns=["future_kills_r13_plus"])

    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(df)

    assert exc.value.code == "schema_mismatch"
    assert "future_kills_r13_plus" in str(exc.value)


def test_empty_frame_is_rejected() -> None:
    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(_valid_rows()).iloc[0:0])

    assert exc.value.code == "empty_result"


def test_frame_below_min_row_count_is_rejected() -> None:
    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(_valid_rows()), min_row_count=3)

    assert exc.value.code == "insufficient_rows"
    assert "observed=2" in str(exc.value)
    assert "required=3" in str(exc.value)


def test_foreign_target_name_is_rejected() -> None:
    rows = _valid_rows()
    rows[0]["target_name"] = "other_target"

    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(rows))

    assert exc.value.code == "target_mismatch"


def test_unexpected_contract_version_is_rejected() -> None:
    rows = _valid_rows()
    rows[0]["dataset_contract_version"] = "player_second_half_kills_v0.9"

    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(rows))

    assert exc.value.code == "contract_version_mismatch"


def test_unparseable_match_datetime_is_rejected() -> None:
    rows = _valid_rows()
    rows[0]["match_datetime"] = "not-a-date"

    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(rows))

    assert exc.value.code == "invalid_match_datetime"


def test_duplicate_final_grain_is_rejected() -> None:
    rows = _valid_rows()
    rows[0].update(match_id=1001, map_partition=1, player_steam_id="1")

    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(rows))

    assert exc.value.code == "duplicate_final_grain"
    assert "duplicate_row_count=2" in str(exc.value)


def test_unstable_map_future_round_count_is_rejected() -> None:
    rows = [
        {"match_id": 1001, "map_partition": 1, "player_steam_id": "1", "future_round_count": 10},
        {"match_id": 1001, "map_partition": 1, "player_steam_id": "2", "future_round_count": 11},
    ]

    with pytest.raises(loader.DuckDBTrainingDataLoaderError) as exc:
        _validate(_frame(rows))

    assert exc.value.code == "unstable_map_future_round_count"


@pytest.mark.parametrize("suffix", [".csv", ".parquet", ".pkl"])
def test_cache_is_written_for_supported_extensions(tmp_path: Path, suffix: str) -> None:
    df, _ = _validate(_frame(_valid_rows()))
    cache_path = tmp_path / f"training_cache{suffix}"

    written = loader._write_cache(df, str(cache_path))

    assert written == cache_path.resolve()
    assert cache_path.exists()


def test_cache_rejects_unsupported_extension(tmp_path: Path) -> None:
    df, _ = _validate(_frame(_valid_rows()))

    with pytest.raises(ValueError, match="Unsupported training cache extension"):
        loader._write_cache(df, str(tmp_path / "training_cache.txt"))
