"""P0.3 characterization tests for the DB-fetch skeleton in predict_match_maps.py.

These pin CURRENT behavior (pre-refactor) for all four functions that share the
copy-pasted create_engine -> connect -> retry -> dispose skeleton:

  - fetch_scoring_features
  - fetch_ordered_scoring_features
  - fetch_v2_scoring_features (all three v2 targets)
  - check_database_connectivity

Each function is pinned on:
  - retry count honored (attempts == db_max_attempts on exhaustion / less on
    early success)
  - engine.dispose() ALWAYS called, once per attempt, even on failure
  - DatabaseAccessError raised after the retry budget is exhausted, chained
    (__cause__) to the last underlying error
  - schema validation is still applied to fetched frames (validate_dataframe_
    against_schema is invoked with the given schema)
  - the empty-frame ValueError path is honored for the three fetch functions
    (check_database_connectivity has no dataframe / no empty-check)

These tests must pass unchanged both BEFORE and AFTER the _execute_with_db_retry
extraction -- they are the behavior-preservation proof.
"""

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
    """Fake SQLAlchemy engine that counts dispose() calls."""

    def __init__(self, dispose_log: list) -> None:
        self._dispose_log = dispose_log

    def connect(self):
        return self

    def __enter__(self):
        return _FakeConnection()

    def __exit__(self, _exc_type, _exc, _tb):
        return False

    def dispose(self):
        self._dispose_log.append(True)


def _build_args(max_attempts: int = 3, **overrides) -> argparse.Namespace:
    base = dict(
        db_url="postgresql+psycopg2://map_model_infer_ro:pass@localhost:5432/db",
        db_expected_role="map_model_infer_ro",
        allow_legacy_db_env=False,
        match_datetime="2026-03-01 18:00:00",
        best_of=3,
        match_format="Online",
        team_x_hltv_id=6665,
        team_y_hltv_id=4608,
        starting_team="team_x",
        db_connect_timeout_seconds=1,
        db_statement_timeout_ms=1000,
        db_max_attempts=max_attempts,
        db_retry_backoff_seconds=0.0,
    )
    base.update(overrides)
    return argparse.Namespace(**base)


# ---------------------------------------------------------------------------
# fetch_scoring_features
# ---------------------------------------------------------------------------


def test_fetch_scoring_features_dispose_called_every_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=3)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise TimeoutError("temporary db timeout")
        return pd.DataFrame({"candidate_map": ["Ancient", "Nuke"]})

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    df = pmm.fetch_scoring_features(args, scoring_schema=schema)

    assert attempts["count"] == 3
    assert len(dispose_log) == 3
    assert df["candidate_map"].tolist() == ["Ancient", "Nuke"]


def test_fetch_scoring_features_raises_database_access_error_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=2)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}
    underlying = TimeoutError("database unavailable")

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        raise underlying

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.fetch_scoring_features(args, scoring_schema=schema)

    assert attempts["count"] == 2
    assert len(dispose_log) == 2
    assert exc_info.value.__cause__ is underlying
    assert "Failed to fetch scoring features after" in str(exc_info.value)


def test_fetch_scoring_features_empty_frame_retries_then_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=2)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        return pd.DataFrame()

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.fetch_scoring_features(args, scoring_schema=schema)

    # Empty-frame ValueError is retried like any other retryable error.
    assert attempts["count"] == 2
    assert len(dispose_log) == 2
    assert isinstance(exc_info.value.__cause__, ValueError)


def test_fetch_scoring_features_applies_schema_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=1)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    validation_calls = []

    def _fake_validate(df, *, schema, context):
        validation_calls.append((schema, context))

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine([]))
    monkeypatch.setattr(pmm.pd, "read_sql", lambda *_a, **_k: pd.DataFrame({"candidate_map": ["Ancient"]}))
    monkeypatch.setattr(pmm, "validate_dataframe_against_schema", _fake_validate)

    pmm.fetch_scoring_features(args, scoring_schema=schema)

    assert len(validation_calls) == 1
    assert validation_calls[0][0] is schema
    assert validation_calls[0][1] == "Fetched scoring SQL frame"


# ---------------------------------------------------------------------------
# fetch_ordered_scoring_features
# ---------------------------------------------------------------------------


def test_fetch_ordered_scoring_features_dispose_called_every_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=3)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise TimeoutError("temporary db timeout")
        return pd.DataFrame({"candidate_map": ["Ancient", "Nuke"]})

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    df = pmm.fetch_ordered_scoring_features(args, scoring_schema=schema)

    assert attempts["count"] == 3
    assert len(dispose_log) == 3
    assert df["candidate_map"].tolist() == ["Ancient", "Nuke"]


def test_fetch_ordered_scoring_features_raises_database_access_error_chained(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = _build_args(max_attempts=2)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}
    underlying = TimeoutError("database unavailable")

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        raise underlying

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.fetch_ordered_scoring_features(args, scoring_schema=schema)

    assert attempts["count"] == 2
    assert len(dispose_log) == 2
    assert exc_info.value.__cause__ is underlying
    assert "Failed to fetch ordered scoring features after" in str(exc_info.value)


def test_fetch_ordered_scoring_features_empty_frame_raises_value_error_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = _build_args(max_attempts=1)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", lambda *_a, **_k: pd.DataFrame())

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.fetch_ordered_scoring_features(args, scoring_schema=schema)

    assert len(dispose_log) == 1
    assert isinstance(exc_info.value.__cause__, ValueError)


def test_fetch_ordered_scoring_features_applies_schema_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=1)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    validation_calls = []

    def _fake_validate(df, *, schema, context):
        validation_calls.append((schema, context))

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine([]))
    monkeypatch.setattr(pmm.pd, "read_sql", lambda *_a, **_k: pd.DataFrame({"candidate_map": ["Ancient"]}))
    monkeypatch.setattr(pmm, "validate_dataframe_against_schema", _fake_validate)

    pmm.fetch_ordered_scoring_features(args, scoring_schema=schema)

    assert len(validation_calls) == 1
    assert validation_calls[0][1] == "Fetched ordered scoring SQL frame"


# ---------------------------------------------------------------------------
# fetch_v2_scoring_features
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "target",
    [pmm.TEAM_PICK_UNORDERED_V2_TARGET, pmm.TEAM_PICK_ORDERED_V2_TARGET, pmm.LEFTOVER_V2_TARGET],
)
def test_fetch_v2_scoring_features_dispose_called_every_attempt(
    monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    args = _build_args(max_attempts=3)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise TimeoutError("temporary db timeout")
        return pd.DataFrame({"candidate_map": ["Ancient"]})

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    df = pmm.fetch_v2_scoring_features(args, scoring_schema=schema, target=target)

    assert attempts["count"] == 3
    assert len(dispose_log) == 3
    assert df["candidate_map"].tolist() == ["Ancient"]


@pytest.mark.parametrize(
    "target",
    [pmm.TEAM_PICK_UNORDERED_V2_TARGET, pmm.TEAM_PICK_ORDERED_V2_TARGET, pmm.LEFTOVER_V2_TARGET],
)
def test_fetch_v2_scoring_features_raises_database_access_error_chained(
    monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    args = _build_args(max_attempts=2)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []
    attempts = {"count": 0}
    underlying = TimeoutError("database unavailable")

    def _fake_read_sql(*_args, **_kwargs):
        attempts["count"] += 1
        raise underlying

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.fetch_v2_scoring_features(args, scoring_schema=schema, target=target)

    assert attempts["count"] == 2
    assert len(dispose_log) == 2
    assert exc_info.value.__cause__ is underlying
    assert f"Failed to fetch {target} scoring features after" in str(exc_info.value)


def test_fetch_v2_scoring_features_empty_frame_raises_value_error_cause(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=1)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    dispose_log: list = []

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine(dispose_log))
    monkeypatch.setattr(pmm.pd, "read_sql", lambda *_a, **_k: pd.DataFrame())

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.fetch_v2_scoring_features(args, scoring_schema=schema, target=pmm.LEFTOVER_V2_TARGET)

    assert len(dispose_log) == 1
    assert isinstance(exc_info.value.__cause__, ValueError)


def test_fetch_v2_scoring_features_applies_schema_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=1)
    schema = [pmm.ColumnSchema(name="candidate_map", sql_type="TEXT")]

    validation_calls = []

    def _fake_validate(df, *, schema, context):
        validation_calls.append((schema, context))

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _FakeEngine([]))
    monkeypatch.setattr(pmm.pd, "read_sql", lambda *_a, **_k: pd.DataFrame({"candidate_map": ["Ancient"]}))
    monkeypatch.setattr(pmm, "validate_dataframe_against_schema", _fake_validate)

    pmm.fetch_v2_scoring_features(args, scoring_schema=schema, target=pmm.LEFTOVER_V2_TARGET)

    assert len(validation_calls) == 1
    assert validation_calls[0][1] == f"Fetched {pmm.LEFTOVER_V2_TARGET} scoring SQL frame"


def test_fetch_v2_scoring_features_unsupported_target_raises_immediately(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _build_args(max_attempts=3)

    dispose_log: list = []
    engine_calls = {"count": 0}

    def _tracking_create_engine(*_a, **_k):
        engine_calls["count"] += 1
        return _FakeEngine(dispose_log)

    monkeypatch.setattr(pmm, "create_engine", _tracking_create_engine)

    with pytest.raises(ValueError, match="Unsupported v2 target"):
        pmm.fetch_v2_scoring_features(args, scoring_schema=[], target="bogus_target")

    # Unsupported-target validation happens before any DB connection attempt
    # and is NOT retried / NOT wrapped in DatabaseAccessError.
    assert engine_calls["count"] == 0
    assert len(dispose_log) == 0


# ---------------------------------------------------------------------------
# check_database_connectivity
# ---------------------------------------------------------------------------


def _retry_policy(max_attempts: int = 3) -> pmm.DBRetryPolicy:
    return pmm.DBRetryPolicy(
        connect_timeout_seconds=1,
        statement_timeout_ms=1000,
        max_attempts=max_attempts,
        retry_backoff_seconds=0.0,
    )


def test_check_database_connectivity_dispose_called_every_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    policy = _retry_policy(max_attempts=3)
    dispose_log: list = []
    attempts = {"count": 0}

    class _FailThenSucceedConn(_FakeConnection):
        def execute(self, *args, **_kwargs):
            # The statement-timeout SET call (2 positional args: text + params
            # dict) is a separate conn.execute() from the readiness probe's
            # `SELECT 1` (1 positional arg) -- only count/fail the latter.
            if len(args) != 1:
                return None
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise TimeoutError("temporary db timeout")
            return None

    class _Engine(_FakeEngine):
        def __enter__(self):
            return _FailThenSucceedConn()

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _Engine(dispose_log))

    pmm.check_database_connectivity("postgresql://example", policy)

    assert attempts["count"] == 3
    assert len(dispose_log) == 3


def test_check_database_connectivity_raises_database_access_error_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    policy = _retry_policy(max_attempts=2)
    dispose_log: list = []
    attempts = {"count": 0}
    underlying = TimeoutError("database unavailable")

    class _FailingConn(_FakeConnection):
        def execute(self, *_args, **_kwargs):
            attempts["count"] += 1
            raise underlying

    class _Engine(_FakeEngine):
        def __enter__(self):
            return _FailingConn()

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _Engine(dispose_log))

    with pytest.raises(pmm.DatabaseAccessError) as exc_info:
        pmm.check_database_connectivity("postgresql://example", policy)

    assert attempts["count"] == 2
    assert len(dispose_log) == 2
    assert exc_info.value.__cause__ is underlying
    assert "Database readiness check failed after" in str(exc_info.value)


def test_check_database_connectivity_does_not_treat_value_error_as_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unlike the three fetch_* functions, check_database_connectivity's retry
    loop only catches (SQLAlchemyError, TimeoutError, OSError) -- NOT
    ValueError. A ValueError raised from inside the connection block must
    propagate immediately, uncaught and unwrapped, not be retried or wrapped
    in DatabaseAccessError."""
    policy = _retry_policy(max_attempts=3)
    dispose_log: list = []
    attempts = {"count": 0}

    class _RaisingConn(_FakeConnection):
        def execute(self, *_args, **_kwargs):
            attempts["count"] += 1
            raise ValueError("not a retryable db error")

    class _Engine(_FakeEngine):
        def __enter__(self):
            return _RaisingConn()

    monkeypatch.setattr(pmm, "create_engine", lambda *_a, **_k: _Engine(dispose_log))

    with pytest.raises(ValueError, match="not a retryable db error"):
        pmm.check_database_connectivity("postgresql://example", policy)

    # Single attempt only: ValueError is not retryable for this function.
    assert attempts["count"] == 1
    # dispose() still runs (it's in `finally`), even for a non-retried raise.
    assert len(dispose_log) == 1


def test_check_database_connectivity_missing_db_url_raises_without_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    policy = _retry_policy(max_attempts=3)
    engine_calls = {"count": 0}

    def _tracking_create_engine(*_a, **_k):
        engine_calls["count"] += 1
        return _FakeEngine([])

    monkeypatch.setattr(pmm, "create_engine", _tracking_create_engine)

    with pytest.raises(pmm.DatabaseAccessError, match="DB URL is required"):
        pmm.check_database_connectivity("", policy)

    assert engine_calls["count"] == 0
