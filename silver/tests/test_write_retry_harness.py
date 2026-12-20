"""T0.5 - bounded write-retry harness (LIVE gate; plan step 2.1 LANDED).

An earlier change (plan 2.1) added a ``retry_with_backoff`` decorator (silver/pipeline/
retry_utils.py) around the previously-unwrapped delta-rs writes and psycopg2
connect. This test asserts that decorator's contract. It was originally written
against the FUTURE API and carried an ``xfail`` hand-off marker; now that the
wrapper exists the marker has been REMOVED and this is a normal passing test — a
live regression gate going forward (acceptance criterion 5).

API (acceptance criterion 1):
    retry_with_backoff(max_attempts=3, base_delay, exceptions=(OSError, IOError, ...))
Behaviour under test (acceptance criterion 3):
    * a transient error raised N-1 times then success -> the wrapper reaches success;
    * a permanent / non-transient error -> re-raised (no swallow, no fail-open).

Pure unit test - no services, no network; the injected fake ``write_deltalake``
never touches a real Delta table. ``base_delay=0.0`` keeps it instant.
"""

import importlib

import pytest

# Where the retry decorator might be defined / exported. It wraps writes across
# these modules, so wherever it lands, this list lets T0.5 auto-discover it and
# flip to XPASS without needing an edit here.
_RETRY_IMPORT_CANDIDATES = (
    "silver.pipeline.retry_utils",
    "silver.pipeline.duckdb_base_pipeline",
    "silver.pipeline.duckdb_entity_pipelines",
    "silver.pipeline.identity_resolution",
    "silver.pipeline.duckdb_runner",
    "silver.pipeline",
)


def _import_retry_with_backoff():
    """Locate the future ``retry_with_backoff`` decorator or raise ImportError."""
    for module_name in _RETRY_IMPORT_CANDIDATES:
        try:
            module = importlib.import_module(module_name)
        except ImportError:
            continue
        candidate = getattr(module, "retry_with_backoff", None)
        if candidate is not None:
            return candidate
    raise ImportError(
        "retry_with_backoff not found in any of "
        f"{_RETRY_IMPORT_CANDIDATES}; pending plan step 2.1"
    )


def test_t0_5_transient_write_retried_then_succeeds_and_permanent_raises():
    # An earlier change landed the wrapper (silver/pipeline/retry_utils.py), so this
    # import now resolves and the assertions below run as a live gate. If a
    # future change removes/breaks retry_with_backoff, this fails loudly (the
    # xfail hand-off marker was removed deliberately — no more silent XPASS).
    retry_with_backoff = _import_retry_with_backoff()

    class _TransientWriteError(OSError):
        """Stand-in for a transient delta-rs / S3 flush error."""

    max_attempts = 3

    # --- transient N-1 times, then success: the wrapper must reach success ---
    write_calls = {"n": 0}

    @retry_with_backoff(
        max_attempts=max_attempts,
        base_delay=0.0,
        exceptions=(_TransientWriteError,),
    )
    def fake_write_deltalake(*_args, **_kwargs):
        write_calls["n"] += 1
        if write_calls["n"] < max_attempts:  # fail the first N-1 attempts
            raise _TransientWriteError("transient S3 flush failure")
        return "written"

    assert fake_write_deltalake("s3://bucket/table", data=object()) == "written"
    assert write_calls["n"] == max_attempts

    # --- permanent / non-transient error: must still propagate (no swallow) ---
    perm_calls = {"n": 0}

    @retry_with_backoff(
        max_attempts=max_attempts,
        base_delay=0.0,
        exceptions=(_TransientWriteError,),
    )
    def fake_write_permanent(*_args, **_kwargs):
        perm_calls["n"] += 1
        raise ValueError("permanent schema mismatch")

    with pytest.raises(ValueError):
        fake_write_permanent("s3://bucket/table")
    assert perm_calls["n"] == 1
