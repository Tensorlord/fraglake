"""LOW: `prometheus_exposition` DI-seam soft spot.

`prometheus_exposition(snapshot)` used to do `payload = snapshot or
metrics_snapshot()`. Because `or` tests falsiness, a caller that passes a
VALID but EMPTY/falsy snapshot dict (e.g. an injected/override store whose
`snapshot()` is legitimately empty) silently fell back to the module-level
`STORE`'s snapshot instead of honoring the explicitly-provided one -- a
latent dependency-injection seam bug (not triggered in production, where the
real snapshot is never empty).

This test proves the fix (`payload = snapshot if snapshot is not None else
metrics_snapshot()`): an explicit empty dict must render as an empty/zeroed
snapshot, not silently substitute the real (non-empty) `STORE` snapshot,
while `snapshot=None` must still fall back to `STORE` as before.
"""

from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import monitoring


@pytest.fixture(autouse=True)
def _reset_monitoring_store() -> None:
    monitoring.reset_metrics()
    yield
    monitoring.reset_metrics()


def test_explicit_empty_snapshot_is_honored_not_replaced_by_store() -> None:
    # Populate the module-level STORE with a real, non-empty snapshot so the
    # test can tell the two code paths apart.
    monitoring.record_request_result(latency_seconds=0.1, success=True)
    monitoring.record_request_result(latency_seconds=0.1, success=True)
    assert monitoring.metrics_snapshot()["service"]["requests_total"] == 2

    # snapshot=None (the default) must still use the STORE's real snapshot.
    none_output = monitoring.prometheus_exposition(None)
    assert "cs_map_prediction_service_requests_total 2" in none_output

    # An explicitly-provided EMPTY snapshot dict is a valid (if degenerate)
    # payload from an injected/override store and must be rendered as-is --
    # NOT silently swapped for the populated STORE snapshot.
    empty_output = monitoring.prometheus_exposition({})
    assert "cs_map_prediction_service_requests_total 0" in empty_output
    assert "cs_map_prediction_service_requests_total 2" not in empty_output
    assert empty_output != none_output


def test_prometheus_exposition_default_arg_still_uses_store() -> None:
    monitoring.record_request_result(latency_seconds=0.2, success=False, error_code="timeout")
    default_output = monitoring.prometheus_exposition()
    assert "cs_map_prediction_service_requests_total 1" in default_output
    assert "cs_map_prediction_service_requests_failed_total 1" in default_output
