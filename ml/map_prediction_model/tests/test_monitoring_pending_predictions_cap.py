"""Bound the unbounded `pending_predictions` dict.

Verifies MonitoringStore evicts pending predictions past
MAX_PENDING_PREDICTIONS / PENDING_PREDICTION_TTL_SECONDS, while a
within-window entry still resolves identically via record_delayed_label
(matched, correct top-1/brier/lag numbers).

Determinism: the eviction clock is driven entirely by the caller-supplied
`predicted_at_epoch` values (an event-time high-water mark), not by
`time.time()`, so these tests never touch the real wall clock and are
stable across repeated/cold runs. MAX_PENDING_PREDICTIONS /
PENDING_PREDICTION_TTL_SECONDS are monkeypatched down to small test values
so scenarios stay small and readable; production defaults are asserted to
remain generous.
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


def test_production_defaults_are_generous() -> None:
    # Defaults must be generous enough not to drop labels that realistically
    # still arrive (esports delayed-label lag can be hours to a few days).
    assert monitoring.MAX_PENDING_PREDICTIONS >= 1000
    assert monitoring.PENDING_PREDICTION_TTL_SECONDS >= 7 * 24 * 60 * 60  # >= 7 days


def test_ttl_evicts_stale_entry_but_within_window_match_still_resolves(monkeypatch) -> None:
    monkeypatch.setattr(monitoring, "PENDING_PREDICTION_TTL_SECONDS", 100.0)

    stale_request = _request("1")
    recent_request = _request("2")

    monitoring.record_prediction_payload(
        request_payload=stale_request,
        predictions=[{"candidate_map": "Ancient", "p_occurrence": 0.7}],
        predicted_at_epoch=0.0,
    )

    # Advances the event-time high-water mark to 400.0. The stale entry's age
    # relative to that new watermark (400.0 - 0.0 = 400) now exceeds the
    # 100s TTL and must be swept on this insert.
    monitoring.record_prediction_payload(
        request_payload=recent_request,
        predictions=[
            {"candidate_map": "Mirage", "p_occurrence": 0.6},
            {"candidate_map": "Nuke", "p_occurrence": 0.4},
        ],
        predicted_at_epoch=400.0,
    )

    snapshot_after_insert = monitoring.STORE.snapshot()
    assert snapshot_after_insert["model_behavior"]["delayed_label_performance"]["pending_predictions"] == 1

    stale_result = monitoring.record_delayed_label(
        request_payload=stale_request,
        actual_map="Ancient",
        observed_at=410.0,
    )
    assert stale_result["matched_prediction"] is False

    # The within-window entry must still resolve identically to how it would
    # without any cap/TTL bound in place.
    recent_result = monitoring.record_delayed_label(
        request_payload=recent_request,
        actual_map="Mirage",
        observed_at=420.0,
    )
    assert recent_result["matched_prediction"] is True
    assert recent_result["top1_correct"] is True
    assert recent_result["predicted_top_map"] == "Mirage"
    assert recent_result["brier_score_occurrence"] == pytest.approx(0.16, abs=1e-12)
    assert recent_result["label_lag_seconds"] == pytest.approx(20.0, abs=1e-12)

    final_snapshot = monitoring.STORE.snapshot()
    delayed = final_snapshot["model_behavior"]["delayed_label_performance"]
    assert delayed["processed_total"] == 1  # only the matched (recent) label counted
    assert delayed["pending_predictions"] == 0


def test_cap_evicts_oldest_by_predicted_at_epoch_not_insertion_order(monkeypatch) -> None:
    monkeypatch.setattr(monitoring, "MAX_PENDING_PREDICTIONS", 2)

    # Inserted out of epoch order on purpose: request "5" is inserted FIRST
    # but has the NEWEST predicted_at_epoch; request "6" is inserted SECOND
    # but is actually the OLDEST by predicted_at_epoch. The cap must evict by
    # predicted_at_epoch (oldest first), not by insertion order.
    newest_by_epoch_but_first_inserted = _request("5")
    oldest_by_epoch_but_second_inserted = _request("6")
    middle_request = _request("7")

    monitoring.record_prediction_payload(
        request_payload=newest_by_epoch_but_first_inserted,
        predictions=[{"candidate_map": "Dust2", "p_occurrence": 1.0}],
        predicted_at_epoch=100.0,
    )
    monitoring.record_prediction_payload(
        request_payload=oldest_by_epoch_but_second_inserted,
        predictions=[{"candidate_map": "Overpass", "p_occurrence": 1.0}],
        predicted_at_epoch=10.0,
    )

    # Third insert pushes us over the cap of 2; the entry with the smallest
    # predicted_at_epoch (10.0, "request 6") must be evicted even though it
    # was NOT the first one inserted.
    monitoring.record_prediction_payload(
        request_payload=middle_request,
        predictions=[{"candidate_map": "Mirage", "p_occurrence": 1.0}],
        predicted_at_epoch=50.0,
    )

    snapshot = monitoring.STORE.snapshot()
    assert snapshot["model_behavior"]["delayed_label_performance"]["pending_predictions"] == 2

    evicted_result = monitoring.record_delayed_label(
        request_payload=oldest_by_epoch_but_second_inserted,
        actual_map="Overpass",
        observed_at=60.0,
    )
    assert evicted_result["matched_prediction"] is False

    # The two entries within the cap must still resolve identically.
    surviving_result_a = monitoring.record_delayed_label(
        request_payload=newest_by_epoch_but_first_inserted,
        actual_map="Dust2",
        observed_at=120.0,
    )
    assert surviving_result_a["matched_prediction"] is True
    assert surviving_result_a["top1_correct"] is True
    assert surviving_result_a["label_lag_seconds"] == pytest.approx(20.0, abs=1e-12)

    surviving_result_b = monitoring.record_delayed_label(
        request_payload=middle_request,
        actual_map="Mirage",
        observed_at=70.0,
    )
    assert surviving_result_b["matched_prediction"] is True
    assert surviving_result_b["top1_correct"] is True
    assert surviving_result_b["label_lag_seconds"] == pytest.approx(20.0, abs=1e-12)


def test_future_outlier_epoch_does_not_poison_watermark_and_wipe_buffer() -> None:
    """Negative control for the event-time watermark poisoning MAJOR finding.

    Uses PRODUCTION defaults (14-day TTL, no monkeypatching) on purpose: a
    single anomalous FUTURE `predicted_at_epoch` (e.g. a ms-vs-s unit bug
    feeding `now * 1000`) must not be able to drag the TTL high-water mark
    so far into the future that every legitimate in-flight prediction looks
    ancient on the very next eviction sweep -- wiping the whole buffer and
    permanently breaking delayed-label matching (since the watermark only
    ever moves forward and never recovers).
    """
    now = monitoring._utc_timestamp_now()

    legit_requests = [_request(str(i)) for i in range(1, 6)]
    for idx, req in enumerate(legit_requests):
        monitoring.record_prediction_payload(
            request_payload=req,
            predictions=[{"candidate_map": "Ancient", "p_occurrence": 0.7}],
            predicted_at_epoch=now - idx,  # all recent, well within the 14d TTL
        )

    snapshot_before_poison = monitoring.STORE.snapshot()
    assert snapshot_before_poison["model_behavior"]["delayed_label_performance"]["pending_predictions"] == 5

    # Poison: a single far-future epoch (ms-vs-s bug: now expressed in ms
    # instead of seconds is ~1000x the real epoch, i.e. tens of thousands of
    # years in the future).
    poison_request = _request("9")
    monitoring.record_prediction_payload(
        request_payload=poison_request,
        predictions=[{"candidate_map": "Nuke", "p_occurrence": 0.5}],
        predicted_at_epoch=now * 1000,
    )

    # Buffer must NOT be wiped: the 5 legit entries plus the poison entry
    # itself must all still be present.
    snapshot_after_poison = monitoring.STORE.snapshot()
    assert snapshot_after_poison["model_behavior"]["delayed_label_performance"]["pending_predictions"] == 6

    # A legit within-14d-TTL delayed label recorded BEFORE the poison must
    # still match.
    pre_poison_result = monitoring.record_delayed_label(
        request_payload=legit_requests[0],
        actual_map="Ancient",
    )
    assert pre_poison_result["matched_prediction"] is True
    assert pre_poison_result["top1_correct"] is True

    # A brand-new legit prediction recorded AFTER the poison must still
    # resolve its own label -- proving the watermark did not stay poisoned
    # (i.e. it did not permanently break matching going forward).
    post_poison_request = _request("8")
    monitoring.record_prediction_payload(
        request_payload=post_poison_request,
        predictions=[{"candidate_map": "Inferno", "p_occurrence": 0.9}],
        predicted_at_epoch=monitoring._utc_timestamp_now(),
    )
    post_poison_result = monitoring.record_delayed_label(
        request_payload=post_poison_request,
        actual_map="Inferno",
    )
    assert post_poison_result["matched_prediction"] is True
    assert post_poison_result["top1_correct"] is True

    # Sanity: production defaults were genuinely in effect throughout (no
    # TTL/cap neutering hiding the bug).
    assert monitoring.PENDING_PREDICTION_TTL_SECONDS == 14 * 24 * 60 * 60
    assert monitoring.MAX_PENDING_PREDICTIONS == 20_000
