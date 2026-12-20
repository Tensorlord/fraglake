"""Chunked write-path retry contract.

The NON-chunked delta-rs writes are wrapped with ``retry_with_backoff``.
The same retry now also covers the CHUNKED write path
(``_write_day_chunk_to_delta``), which carries the largest/longest-running
entities (kill_events, damage_events, player_states, economy_events, ...) and is
the most exposed to a transient S3/MinIO blip.

Contract asserted here (idempotency-critical):
    * The ``mode="overwrite"`` writes in the chunked path ARE retried on a
      transient error (an overwrite is idempotent -> safe to re-run).
    * The ``mode="append"`` write is NOT retried -- an append is NOT idempotent,
      so a retry would double-write. It must propagate the transient error
      immediately (called exactly once).

Pure unit test: the injected fake ``write_deltalake`` never touches a real Delta
table; ``time.sleep`` is patched out so retries are instant.
"""

from types import SimpleNamespace

import pyarrow as pa
import pytest

import deltalake
import silver.pipeline.retry_utils as retry_utils
from silver.pipeline.duckdb_entity_pipelines import (
    _ArrowDayChunkedEntityPipeline,
    _ArrowDayEntityPipeline,
    PlayerStatesDuckDBPipeline,
)


@pytest.fixture(autouse=True)
def _patch_retry_sleep(monkeypatch):
    """Patch the sleep default in retry_with_backoff so retries are instant.

    The retry decorator factory captures sleep as a keyword-only default parameter.
    Since _write_day_chunk_to_delta creates the decorated function on each call
    (not at module import time), patching __kwdefaults__ before the test runs
    makes subsequent retry_with_backoff() calls use the mocked sleep.
    This ensures the retry tests run instantly (~0.1s) rather than wall-clock
    waiting through backoff (~1.5s).
    """
    monkeypatch.setitem(
        retry_utils.retry_with_backoff.__kwdefaults__,
        "sleep",
        lambda *_a, **_k: None,
    )


def _chunked_stub():
    """Minimal stand-in ``self`` exposing only what the method touches.

    The method calls ``self._resolve_output_path``, ``self._get_storage_options``,
    ``self.entity_config.partition_columns`` and (only on the day-initialized
    overwrite branch) ``self._build_match_date_predicate``. The injected fake
    write ignores its args, so the returned values are inert.
    """
    return SimpleNamespace(
        _resolve_output_path=lambda output_path: "s3://bucket/kill_events/",
        _get_storage_options=lambda: {},
        entity_config=SimpleNamespace(partition_columns=[]),
        _build_match_date_predicate=lambda dates: "match_date IN ('2026-01-01')",
    )


def test_chunked_overwrite_write_is_retried_on_transient_error(monkeypatch):
    """target_exists=False -> first overwrite branch: transient N-1 then success; retries are instant."""
    calls = {"n": 0}

    def flaky_write(*_args, **_kwargs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise OSError("transient S3 blip")
        return None

    monkeypatch.setattr(deltalake, "write_deltalake", flaky_write)

    arrow = pa.table({"a": [1]})
    result = _ArrowDayChunkedEntityPipeline._write_day_chunk_to_delta(
        _chunked_stub(),
        arrow,
        "2026-01-01",
        None,
        target_exists=False,
        day_initialized=False,
    )

    assert result is True
    # 2 transient failures + 1 success => the overwrite call WAS retried.
    assert calls["n"] == 3


def test_chunked_day_window_overwrite_write_is_retried(monkeypatch):
    """target_exists=True, day_initialized=False -> predicate overwrite branch is retried; retries are instant."""
    calls = {"n": 0}

    def flaky_write(*_args, **_kwargs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise OSError("transient S3 blip")
        return None

    monkeypatch.setattr(deltalake, "write_deltalake", flaky_write)

    arrow = pa.table({"a": [1]})
    result = _ArrowDayChunkedEntityPipeline._write_day_chunk_to_delta(
        _chunked_stub(),
        arrow,
        "2026-01-01",
        None,
        target_exists=True,
        day_initialized=False,
    )

    assert result is True
    assert calls["n"] == 3


def test_chunked_append_write_is_NOT_retried(monkeypatch):
    """target_exists=True, day_initialized=True -> append branch: error propagates unretried.

    Negative control for the idempotency guarantee: if the append were (wrongly)
    wrapped, a transient OSError would be retried and ``calls['n']`` would be 3.
    Because the append is deliberately left unwrapped, it is called exactly once
    and fails fast rather than wall-clock waiting through backoff.
    """
    calls = {"n": 0}

    def always_fail(*_args, **_kwargs):
        calls["n"] += 1
        raise OSError("transient S3 blip")

    monkeypatch.setattr(deltalake, "write_deltalake", always_fail)

    arrow = pa.table({"a": [1]})
    with pytest.raises(OSError):
        _ArrowDayChunkedEntityPipeline._write_day_chunk_to_delta(
            _chunked_stub(),
            arrow,
            "2026-01-01",
            None,
            target_exists=True,
            day_initialized=True,
        )

    # Called exactly once => the append write was NOT retried (idempotency-safe).
    assert calls["n"] == 1


def test_pure_overwrite_chunk_class_write_is_retried(monkeypatch):
    """_ArrowDayEntityPipeline is pure-overwrite (no append); its overwrite is retried; retries are instant."""
    calls = {"n": 0}

    def flaky_write(*_args, **_kwargs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise OSError("transient S3 blip")
        return None

    monkeypatch.setattr(deltalake, "write_deltalake", flaky_write)

    arrow = pa.table({"a": [1]})
    # This class's method has no ``day_initialized`` parameter.
    result = _ArrowDayEntityPipeline._write_day_chunk_to_delta(
        _chunked_stub(),
        arrow,
        "2026-01-01",
        None,
        target_exists=False,
    )

    assert result is True
    assert calls["n"] == 3


def test_player_states_append_write_is_NOT_retried(monkeypatch):
    """PlayerStatesDuckDBPipeline append branch: error propagates unretried.

    Like _ArrowDayChunkedEntityPipeline, PlayerStatesDuckDBPipeline's
    _write_day_chunk_to_delta has an append branch when target_exists=True
    and day_initialized=True. The append is NOT idempotent and must propagate
    transient errors immediately without retry.
    """
    calls = {"n": 0}

    def always_fail(*_args, **_kwargs):
        calls["n"] += 1
        raise OSError("transient S3 blip")

    monkeypatch.setattr(deltalake, "write_deltalake", always_fail)

    arrow = pa.table({"a": [1]})
    with pytest.raises(OSError):
        PlayerStatesDuckDBPipeline._write_day_chunk_to_delta(
            _chunked_stub(),
            arrow,
            "2026-01-01",
            None,
            target_exists=True,
            day_initialized=True,
        )

    # Called exactly once => the append write was NOT retried (idempotency-safe).
    assert calls["n"] == 1
