import argparse
from pathlib import Path
import sys

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import predict_match_maps as pmm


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


def _build_args(max_attempts: int = 3) -> argparse.Namespace:
    return argparse.Namespace(
        db_url="postgresql+psycopg2://map_model_infer_ro:pass@localhost:5432/db",
        db_expected_role="map_model_infer_ro",
        allow_legacy_db_env=False,
        match_datetime="2026-03-01 18:00:00",
        best_of=3,
        match_format="Online",
        team_x_hltv_id=6665,
        team_y_hltv_id=4608,
        db_connect_timeout_seconds=1,
        db_statement_timeout_ms=1000,
        db_max_attempts=max_attempts,
        db_retry_backoff_seconds=0.0,
    )


def test_fetch_scoring_features_retries_and_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=3)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    attempts = {"count": 0}

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise TimeoutError("temporary db timeout")
        return pd.DataFrame({"candidate_map": ["Ancient", "Nuke"]})

    monkeypatch.setattr(pmm, "create_engine", lambda *_args, **_kwargs: _FakeEngine())
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    df = pmm.fetch_scoring_features(args, scoring_schema=schema)

    assert attempts["count"] == 3
    assert df["candidate_map"].tolist() == ["Ancient", "Nuke"]


def test_fetch_scoring_features_raises_after_retry_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=2)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    attempts = {"count": 0}

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        raise TimeoutError("database unavailable")

    monkeypatch.setattr(pmm, "create_engine", lambda *_args, **_kwargs: _FakeEngine())
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    with pytest.raises(pmm.DatabaseAccessError):
        pmm.fetch_scoring_features(args, scoring_schema=schema)

    assert attempts["count"] == 2
