"""Harden the `pending_predictions` buffer beyond the cap/TTL bound.

Two residuals from the audit, both exercised here:

  A) `pending_predictions_heap` uses lazy staleness (a stale tuple is only
     popped once it reaches the top of the min-heap). Repeated overwrites of
     the SAME key with a strictly *decreasing* `predicted_at_epoch` keep the
     newest (smallest) epoch permanently on top, so older/stale tuples for
     that key never bubble up and never get popped -- the heap could grow
     without bound even though the dict (the cap/count source of truth)
     stays tiny. Test below reproduces the audit's decreasing-epoch overwrite
     vector and asserts the heap stays bounded.

  B) A gross-future `predicted_at_epoch` (e.g. a ms-vs-s unit bug) was only
     ever clamped for the *watermark*, not for the stored entry itself, so a
     poison entry always looked "newest" and could only ever be evicted by
     the cap, never by TTL -- it would survive indefinitely (and accumulate
     without bound if repeated) in a long-lived process. Test below asserts
     the STORED epoch is now clamped and the poison entry TTL-ages like any
     other entry once it falls behind the (also-clamped) watermark by more
     than the TTL.

Determinism: both tests inject the event-time epochs (and, for the TTL test,
`monitoring._utc_timestamp_now`) explicitly rather than depending on the real
wall clock, so they are stable across repeated/cold runs.
"""

from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import monitoring


def _request(tag: str) -> dict:
    return {
        "match_datetime": f"2026-03-0{tag} 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": 1000 + int(tag),
        "team_y_hltv_id": 2000 + int(tag),
    }


@pytest.fixture(autouse=True)
def _reset_monitoring_store() -> None:
    monitoring.reset_metrics()
    yield
    monitoring.reset_metrics()


def test_repeated_decreasing_epoch_overwrites_of_one_key_keep_heap_bounded() -> None:
    """Residual A negative control: reproduces the audit's exact vector
    (heap=2000 while dict=1) and asserts it no longer happens.
    """
    request = _request("1")

    # All epochs are comfortably in the past (well below any real "now"), so
    # the future-outlier clamp (residual B) never engages here -- this
    # isolates residual A (heap growth under same-key overwrite) cleanly.
    overwrite_count = 2500
    max_observed_heap_len = 0
    for i in range(overwrite_count):
        epoch = float(overwrite_count - i)  # strictly decreasing: 2500, 2499, ..., 1
        monitoring.record_prediction_payload(
            request_payload=request,
            predictions=[{"candidate_map": "Ancient", "p_occurrence": 0.7}],
            predicted_at_epoch=epoch,
        )
        max_observed_heap_len = max(max_observed_heap_len, len(monitoring.STORE.pending_predictions_heap))

    # The dict (source of truth for cap accounting) has exactly one entry --
    # every call overwrote the same key.
    assert len(monitoring.STORE.pending_predictions) == 1

    # The heap must stay bounded -- nowhere close to the 2500 overwrites that
    # occurred (the audit's reproduction showed heap=2000 for dict=1, i.e.
    # unbounded 1:1 growth with the overwrite count). It is provably bounded
    # by the compaction threshold (max(MIN_SIZE, MULTIPLIER * live_count)),
    # never the overwrite count.
    compact_threshold = max(
        monitoring.PENDING_PREDICTION_HEAP_COMPACT_MIN_SIZE,
        monitoring.PENDING_PREDICTION_HEAP_COMPACT_MULTIPLIER * 1,
    )
    assert max_observed_heap_len <= compact_threshold + 1
    assert max_observed_heap_len < overwrite_count
    assert len(monitoring.STORE.pending_predictions_heap) <= compact_threshold + 1

    # And the within-window entry (the final, smallest-epoch overwrite) still
    # resolves identically -- the hardening must not change matching
    # semantics for the surviving entry.
    result = monitoring.record_delayed_label(request_payload=request, actual_map="Ancient")
    assert result["matched_prediction"] is True
    assert result["top1_correct"] is True


def test_gross_future_poison_entry_ttl_ages_once_stored_epoch_is_clamped(monkeypatch) -> None:
    """Residual B: a far-future `predicted_at_epoch` must TTL-age like every
    other entry once its STORED epoch is clamped, instead of surviving
    forever as "newest" (only ever cap-evictable, never TTL-evictable).
    """
    # Uses PRODUCTION TTL/slack defaults on purpose (mirrors the existing
    # `test_future_outlier_epoch_does_not_poison_watermark_and_wipe_buffer`
    # negative control) -- only the simulated wall clock is injected/advanced,
    # so this exercises the real 14-day TTL / 1h slack math, not a neutered
    # test-only version of it.
    fake_now = {"t": 1_000_000.0}
    monkeypatch.setattr(monitoring, "_utc_timestamp_now", lambda: fake_now["t"])

    legit_request = _request("1")
    monitoring.record_prediction_payload(
        request_payload=legit_request,
        predictions=[{"candidate_map": "Ancient", "p_occurrence": 0.7}],
        predicted_at_epoch=fake_now["t"],
    )

    poison_request = _request("9")
    poison_key = monitoring._request_key(poison_request)
    monitoring.record_prediction_payload(
        request_payload=poison_request,
        predictions=[{"candidate_map": "Nuke", "p_occurrence": 0.5}],
        predicted_at_epoch=fake_now["t"] + 10_000_000.0,  # grossly far future (e.g. ms-vs-s bug)
    )

    # The poison entry's STORED epoch must be clamped to now + slack, not
    # left at the raw far-future value.
    stored_epoch = monitoring.STORE.pending_predictions[poison_key].predicted_at_epoch
    assert stored_epoch == pytest.approx(
        fake_now["t"] + monitoring.PENDING_PREDICTION_STORED_EPOCH_FUTURE_SLACK_SECONDS, abs=1e-9
    )

    # Buffer is not wiped/pruned immediately -- both entries present, same as
    # the existing watermark-clamp behavior.
    snapshot = monitoring.STORE.snapshot()
    assert snapshot["model_behavior"]["delayed_label_performance"]["pending_predictions"] == 2

    # Advance simulated wall-clock time far enough that the poison entry's
    # (clamped) epoch is now older than TTL relative to the new watermark,
    # then record one more prediction to trigger a sweep. (`legit_request`
    # necessarily ages out too in this same sweep, since real time has
    # genuinely "passed" by more than the TTL in this simulation -- the point
    # of this test is specifically that the poison entry no longer survives
    # as an un-TTL-ageable special case.)
    fake_now["t"] = (
        fake_now["t"]
        + monitoring.PENDING_PREDICTION_STORED_EPOCH_FUTURE_SLACK_SECONDS
        + monitoring.PENDING_PREDICTION_TTL_SECONDS
        + 1.0
    )
    trigger_request = _request("8")
    monitoring.record_prediction_payload(
        request_payload=trigger_request,
        predictions=[{"candidate_map": "Inferno", "p_occurrence": 0.9}],
        predicted_at_epoch=fake_now["t"],
    )

    # The poison entry must now be gone -- TTL-evicted, not merely sitting
    # around waiting for a cap breach that (with a generous cap) may never
    # come. This is the closed ratchet: before the fix, its raw far-future
    # epoch would still look "newest" and it would never TTL-age.
    poison_result = monitoring.record_delayed_label(request_payload=poison_request, actual_map="Nuke")
    assert poison_result["matched_prediction"] is False

    # The freshly-recorded trigger entry is still present and resolves.
    trigger_result = monitoring.record_delayed_label(request_payload=trigger_request, actual_map="Inferno")
    assert trigger_result["matched_prediction"] is True
    assert trigger_result["top1_correct"] is True
