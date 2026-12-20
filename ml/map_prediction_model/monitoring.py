"""Monitoring helpers for inference runtime, drift tracking, and delayed labels."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import heapq
import logging
import math
import threading
import time
from typing import Any, Dict, List, Sequence, Tuple

LOGGER = logging.getLogger(__name__)

DRIFT_BIN_COUNT = 10
MAX_LATENCY_SAMPLES = 2048
MAX_DEPENDENCY_LATENCY_SAMPLES = 512

# `pending_predictions` holds one entry per in-flight prediction awaiting a
# delayed ground-truth label (e.g. once the map is actually played). Labels
# for esports matches can realistically arrive hours to a few days after the
# prediction was made (delayed scoring/results reporting), so these bounds
# are set generous on purpose: they exist only to stop a permanent leak (a
# request that never gets a delayed label at all, e.g. a cancelled/void
# match) from growing the dict without bound, not to prune reasonably-late
# arrivals.
#
# The TTL is measured against a high-water mark of `predicted_at_epoch`
# values seen so far (an event-time clock), not `time.time()` directly.
# `predicted_at_epoch` already defaults to wall-clock time when callers don't
# supply one, so in production this behaves like a wall-clock TTL; but it
# also makes the bound correct/deterministic for callers (e.g. backtests,
# replay, or tests) that pass explicit synthetic epochs far from the real
# current time -- those entries age out relative to *each other*, not
# relative to whatever moment the test process happens to run.
#
# Guard: a single implausible FUTURE `predicted_at_epoch` (a ms-vs-s unit
# bug, an NTP/clock forward-glitch, or a synthetic/backtest epoch shared
# against the module-level STORE) must not be allowed to advance the
# watermark far beyond the real present -- doing so would make every
# legitimate in-flight entry look ancient on the very next TTL sweep and
# wipe the buffer permanently (the watermark never comes back down). We
# tolerate ordinary clock skew but reject gross future outliers: the
# watermark is never advanced past `time.time() + this slack`, no matter
# what `predicted_at_epoch` a caller supplies. This only clamps *future*
# outliers -- legitimate/synthetic epochs at or below the real present
# (including ancient sentinel epochs used in tests) are unaffected.
PENDING_PREDICTION_WATERMARK_FUTURE_SLACK_SECONDS = 60 * 60  # 1 hour
MAX_PENDING_PREDICTIONS = 20_000
PENDING_PREDICTION_TTL_SECONDS = 14 * 24 * 60 * 60  # 14 days

# The stored `predicted_at_epoch` for a gross-future outlier (same guard
# rationale as the watermark clamp above) is clamped by the same slack before
# it is written into `pending_predictions`/`pending_predictions_heap`. Without
# this, only the *watermark* was ever clamped -- the poison entry itself kept
# its raw far-future epoch, so it always looked "newest" and could only ever
# be removed by the cap (never by TTL), letting it survive indefinitely (and
# accumulate without bound if the caller repeats the mistake) in a
# long-lived process. Clamping the stored value lets a poison entry TTL-age
# like every other entry, relative to the (also-clamped) watermark. This only
# affects epochs that are unrealistically far in the future; ordinary
# past/near-present epochs (including ancient test sentinels) pass through
# `min()` unchanged.
PENDING_PREDICTION_STORED_EPOCH_FUTURE_SLACK_SECONDS = PENDING_PREDICTION_WATERMARK_FUTURE_SLACK_SECONDS
# CONSTRAINT: PENDING_PREDICTION_STORED_EPOCH_FUTURE_SLACK_SECONDS must remain <= PENDING_PREDICTION_WATERMARK_FUTURE_SLACK_SECONDS.
# If the stored-epoch slack were larger than the watermark slack, a poison entry would never become old enough
# to be TTL-aged (the clamped stored epoch could never fall more than TTL behind the clamped watermark),
# silently allowing it to survive indefinitely via cap-eviction only.

# `pending_predictions_heap` uses lazy staleness: a heap tuple for a key is
# only popped once it reaches the top of the (epoch-ordered) min-heap. That
# is fine for the common case, but repeated overwrites of the *same* key with
# a strictly *decreasing* `predicted_at_epoch` keep the newest (smallest)
# epoch permanently at the top, burying older (now-stale, larger-epoch)
# tuples for that key deeper in the heap where lazy invalidation never
# reaches them -- the heap can then grow without bound even though the dict
# (the cap/count source of truth) stays tiny. `_compact_pending_predictions_
# heap_locked` bounds this by periodically rebuilding the heap from only the
# live dict entries once stale tuples have accumulated far past what the
# live entry count could ever require.
PENDING_PREDICTION_HEAP_COMPACT_MULTIPLIER = 4
PENDING_PREDICTION_HEAP_COMPACT_MIN_SIZE = 256


def _utc_timestamp_now() -> float:
    return time.time()


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(out):
        return default
    return out


def _clamp_probability(value: Any) -> float:
    return max(0.0, min(1.0, _safe_float(value)))


def _parse_timestamp(raw: Any) -> float | None:
    if raw in (None, ""):
        return None
    if isinstance(raw, (int, float)):
        ts = float(raw)
        if math.isfinite(ts):
            return ts
        return None
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    if pct <= 0:
        return float(min(values))
    if pct >= 100:
        return float(max(values))
    ordered = sorted(float(v) for v in values)
    rank = (len(ordered) - 1) * (pct / 100.0)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    if lo == hi:
        return ordered[lo]
    weight = rank - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * weight


def _build_histogram(values: Sequence[float], bins: int = DRIFT_BIN_COUNT) -> List[float]:
    if bins <= 0:
        return []
    counts = [0.0 for _ in range(bins)]
    if not values:
        return counts
    for value in values:
        p = _clamp_probability(value)
        idx = min(int(p * bins), bins - 1)
        counts[idx] += 1.0
    total = float(len(values))
    return [c / total for c in counts]


def _total_variation_distance(reference: Sequence[float], current: Sequence[float]) -> float:
    if len(reference) != len(current) or not reference:
        return 0.0
    return 0.5 * sum(abs(float(a) - float(b)) for a, b in zip(reference, current))


def _request_key(request_payload: Dict[str, Any]) -> str:
    return "|".join(
        [
            str(request_payload.get("match_datetime", "")),
            str(request_payload.get("best_of", "")),
            str(request_payload.get("match_format", "")),
            str(request_payload.get("team_x_hltv_id", "")),
            str(request_payload.get("team_y_hltv_id", "")),
        ]
    )


def _prometheus_escape(raw: str) -> str:
    return raw.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_prometheus_sample(name: str, value: float, labels: Dict[str, str] | None = None) -> str:
    label_expr = ""
    if labels:
        ordered = sorted((str(k), str(v)) for k, v in labels.items())
        rendered = ",".join(f'{key}="{_prometheus_escape(val)}"' for key, val in ordered)
        label_expr = f"{{{rendered}}}"
    return f"{name}{label_expr} {value:.12g}"


def _top_prediction_map(predictions: Sequence[Dict[str, Any]]) -> str:
    if not predictions:
        return ""
    ordered = sorted(
        predictions,
        key=lambda row: (-_clamp_probability(row.get("p_occurrence")), str(row.get("candidate_map", ""))),
    )
    return str(ordered[0].get("candidate_map", ""))


def _brier_score_for_map_occurrence(predictions: Sequence[Dict[str, Any]], actual_map: str) -> float:
    if not predictions:
        return 0.0
    actual = str(actual_map)
    errors = []
    for row in predictions:
        p = _clamp_probability(row.get("p_occurrence"))
        y = 1.0 if str(row.get("candidate_map")) == actual else 0.0
        errors.append((p - y) ** 2)
    return float(sum(errors) / len(errors))


@dataclass
class DriftStats:
    baseline: List[float] | None = None
    last_drift: float = 0.0
    max_drift: float = 0.0
    updates: int = 0


@dataclass
class PendingPrediction:
    predicted_at_epoch: float
    predictions: List[Dict[str, Any]]


@dataclass
class LatencyTracker:
    """Owns request-result/latency state (`record_request_result`).

    All mutating/reading methods below assume the caller (`MonitoringStore`)
    already holds its single lock -- this class has no lock of its own, so
    that `MonitoringStore` retains the exact single-lock discipline of the
    pre-decomposition implementation (one critical section per public
    MonitoringStore call, not one per collaborator).
    """

    requests_total: int = 0
    requests_failed_total: int = 0
    request_latencies_seconds: List[float] = field(default_factory=list)
    errors_by_code: Dict[str, int] = field(default_factory=dict)

    def reset(self) -> None:
        self.requests_total = 0
        self.requests_failed_total = 0
        self.request_latencies_seconds.clear()
        self.errors_by_code.clear()

    def record_result_locked(self, latency: float, success: bool, error_code: str | None) -> None:
        self.requests_total += 1
        self.request_latencies_seconds.append(latency)
        if len(self.request_latencies_seconds) > MAX_LATENCY_SAMPLES:
            del self.request_latencies_seconds[0 : len(self.request_latencies_seconds) - MAX_LATENCY_SAMPLES]
        if not success:
            self.requests_failed_total += 1
            code = (error_code or "unknown_error").strip() or "unknown_error"
            self.errors_by_code[code] = self.errors_by_code.get(code, 0) + 1

    def snapshot(self) -> Dict[str, Any]:
        total = self.requests_total
        failures = self.requests_failed_total
        latency_values = list(self.request_latencies_seconds)
        latency_summary = {
            "count": len(latency_values),
            "avg_seconds": (sum(latency_values) / len(latency_values)) if latency_values else 0.0,
            "p50_seconds": _percentile(latency_values, 50.0),
            "p95_seconds": _percentile(latency_values, 95.0),
            "max_seconds": max(latency_values) if latency_values else 0.0,
        }
        return {
            "requests_total": total,
            "requests_failed_total": failures,
            "error_rate": (failures / total) if total > 0 else 0.0,
            "errors_by_code": dict(self.errors_by_code),
            "latency": latency_summary,
        }


@dataclass
class DriftTracker:
    """Owns prediction-distribution drift state (`record_prediction_distribution`).

    Caller (`MonitoringStore`) holds the single lock; see `LatencyTracker`
    docstring for the shared-lock rationale.
    """

    drift_by_metric: Dict[str, DriftStats] = field(default_factory=dict)

    def reset(self) -> None:
        self.drift_by_metric.clear()

    def record_locked(self, key: str, histogram: List[float]) -> float:
        stats = self.drift_by_metric.setdefault(key, DriftStats())
        if stats.baseline is None:
            stats.baseline = histogram
            drift = 0.0
        else:
            drift = _total_variation_distance(stats.baseline, histogram)
        stats.last_drift = drift
        stats.max_drift = max(stats.max_drift, drift)
        stats.updates += 1
        return drift

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        return {
            name: {
                "last": stats.last_drift,
                "max": stats.max_drift,
                "updates": stats.updates,
            }
            for name, stats in self.drift_by_metric.items()
        }


@dataclass
class DependencyHealthTracker:
    """Owns dependency-probe health state (`record_dependency_probe`).

    Caller (`MonitoringStore`) holds the single lock; see `LatencyTracker`
    docstring for the shared-lock rationale.
    """

    dependency_checks_total: Dict[str, int] = field(default_factory=dict)
    dependency_checks_failed_total: Dict[str, int] = field(default_factory=dict)
    dependency_latencies_seconds: Dict[str, List[float]] = field(default_factory=dict)
    dependency_errors_by_code: Dict[str, Dict[str, int]] = field(default_factory=dict)
    dependency_last_error_message: Dict[str, str] = field(default_factory=dict)
    dependency_consecutive_failures: Dict[str, int] = field(default_factory=dict)
    dependency_last_probe_success: Dict[str, bool] = field(default_factory=dict)

    def reset(self) -> None:
        self.dependency_checks_total.clear()
        self.dependency_checks_failed_total.clear()
        self.dependency_latencies_seconds.clear()
        self.dependency_errors_by_code.clear()
        self.dependency_last_error_message.clear()
        self.dependency_consecutive_failures.clear()
        self.dependency_last_probe_success.clear()

    def record_probe_locked(
        self,
        dependency_name: str,
        latency: float,
        success: bool,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        self.dependency_checks_total[dependency_name] = self.dependency_checks_total.get(dependency_name, 0) + 1
        latencies = self.dependency_latencies_seconds.setdefault(dependency_name, [])
        latencies.append(latency)
        if len(latencies) > MAX_DEPENDENCY_LATENCY_SAMPLES:
            del latencies[0 : len(latencies) - MAX_DEPENDENCY_LATENCY_SAMPLES]

        self.dependency_last_probe_success[dependency_name] = bool(success)
        if success:
            self.dependency_consecutive_failures[dependency_name] = 0
            return

        self.dependency_checks_failed_total[dependency_name] = (
            self.dependency_checks_failed_total.get(dependency_name, 0) + 1
        )
        self.dependency_consecutive_failures[dependency_name] = (
            self.dependency_consecutive_failures.get(dependency_name, 0) + 1
        )
        code = str(error_code or "unknown_error").strip() or "unknown_error"
        by_code = self.dependency_errors_by_code.setdefault(dependency_name, {})
        by_code[code] = by_code.get(code, 0) + 1
        message = str(error_message or "").strip()
        if message:
            self.dependency_last_error_message[dependency_name] = message
        LOGGER.warning(
            "dependency probe failed dependency=%s code=%s consecutive_failures=%d",
            dependency_name,
            code,
            self.dependency_consecutive_failures[dependency_name],
        )

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        dependencies: Dict[str, Dict[str, Any]] = {}
        dependency_names = set(self.dependency_checks_total.keys()) | set(self.dependency_checks_failed_total.keys())
        for dependency in sorted(dependency_names):
            total_checks = int(self.dependency_checks_total.get(dependency, 0))
            failed_checks = int(self.dependency_checks_failed_total.get(dependency, 0))
            dependency_latencies = list(self.dependency_latencies_seconds.get(dependency, []))
            dependencies[dependency] = {
                "checks_total": total_checks,
                "checks_failed_total": failed_checks,
                "error_rate": (failed_checks / total_checks) if total_checks > 0 else 0.0,
                "latency": {
                    "count": len(dependency_latencies),
                    "avg_seconds": (
                        (sum(dependency_latencies) / len(dependency_latencies))
                        if dependency_latencies
                        else 0.0
                    ),
                    "p50_seconds": _percentile(dependency_latencies, 50.0),
                    "p95_seconds": _percentile(dependency_latencies, 95.0),
                    "max_seconds": max(dependency_latencies) if dependency_latencies else 0.0,
                },
                "errors_by_code": dict(self.dependency_errors_by_code.get(dependency, {})),
                "last_error_message": self.dependency_last_error_message.get(dependency, ""),
                "consecutive_failures": int(self.dependency_consecutive_failures.get(dependency, 0)),
                "last_probe_success": self.dependency_last_probe_success.get(dependency),
            }
        return dependencies


@dataclass
class DelayedLabelTracker:
    """Owns `pending_predictions` + delayed-label matching state.

    Carries over the cap/TTL bound and the heap-compaction /
    future-outlier-clamp hardening UNCHANGED (moved, not re-implemented) --
    see the module-level `PENDING_PREDICTION_*` / `MAX_PENDING_PREDICTIONS`
    constants above for the full rationale of each guard; the logic here
    references those same module globals directly (not copied at
    construction time) so existing tests that monkeypatch
    `monitoring.PENDING_PREDICTION_TTL_SECONDS` / `monitoring.MAX_PENDING_PREDICTIONS`
    continue to take effect.

    Caller (`MonitoringStore`) holds the single lock; see `LatencyTracker`
    docstring for the shared-lock rationale. Methods suffixed `_locked`
    document (as before) that they must only be called while that lock is
    held.
    """

    pending_predictions: Dict[str, PendingPrediction] = field(default_factory=dict)
    # Min-heap of (predicted_at_epoch, key) pairs mirroring `pending_predictions`,
    # used to find the oldest-by-epoch entries for TTL/cap eviction without
    # re-sorting the whole buffer on every insert. Entries can go stale (a key
    # gets overwritten or deleted) -- staleness is checked lazily against
    # `pending_predictions` before acting on a heap entry; see
    # `_evict_pending_predictions_locked`.
    pending_predictions_heap: List[Tuple[float, str]] = field(default_factory=list, repr=False)
    # High-water mark of `predicted_at_epoch` values ever inserted; the TTL
    # sweep ages entries out relative to this event-time clock rather than
    # `time.time()` directly (see PENDING_PREDICTION_TTL_SECONDS above). A
    # future-outlier guard applies both here (PENDING_PREDICTION_WATERMARK_FUTURE_SLACK_SECONDS)
    # and to the stored entry epoch (PENDING_PREDICTION_STORED_EPOCH_FUTURE_SLACK_SECONDS) to
    # keep a single implausible future epoch from poisoning this reference or making entries un-TTL-ageable.
    pending_predictions_high_watermark_epoch: float = 0.0
    delayed_labels_processed_total: int = 0
    delayed_labels_top1_correct_total: int = 0
    delayed_labels_brier_sum: float = 0.0
    delayed_label_lag_seconds_sum: float = 0.0
    delayed_label_lag_samples: int = 0

    def reset(self) -> None:
        self.pending_predictions.clear()
        self.pending_predictions_heap.clear()
        self.pending_predictions_high_watermark_epoch = 0.0
        self.delayed_labels_processed_total = 0
        self.delayed_labels_top1_correct_total = 0
        self.delayed_labels_brier_sum = 0.0
        self.delayed_label_lag_seconds_sum = 0.0
        self.delayed_label_lag_samples = 0

    def _heap_top_is_live(self) -> Tuple[float, str] | None:
        """Pops stale heap entries (overwritten/deleted keys) and returns the
        live entry now at the top of `pending_predictions_heap`, or None if
        the heap is empty. Must be called with the store's lock already held.
        """
        heap = self.pending_predictions_heap
        while heap:
            epoch, key = heap[0]
            pending = self.pending_predictions.get(key)
            if pending is None or pending.predicted_at_epoch != epoch:
                heapq.heappop(heap)  # stale: superseded or already-deleted key
                continue
            return epoch, key
        return None

    def _compact_pending_predictions_heap_locked(self) -> None:
        """Rebuilds `pending_predictions_heap` when stale tuples pile up.

        Lazy invalidation (`_heap_top_is_live`) only pops a stale tuple once
        it reaches the top of the heap. A same-key overwrite with a strictly
        *decreasing* epoch never lets an older, superseded tuple for that key
        reach the top (the newest/smallest epoch is always on top), so those
        stale tuples would otherwise sit in the heap forever -- unbounded
        growth even though `pending_predictions` (the dict) stays small.
        Rebuilding from the live dict once the heap has grown far past what
        the live entry count could require bounds heap size to
        O(len(pending_predictions)). Must be called with the store's lock
        already held.
        """
        heap = self.pending_predictions_heap
        live_count = len(self.pending_predictions)
        threshold = max(
            PENDING_PREDICTION_HEAP_COMPACT_MIN_SIZE,
            PENDING_PREDICTION_HEAP_COMPACT_MULTIPLIER * live_count,
        )
        if len(heap) <= threshold:
            return
        rebuilt = [(pending.predicted_at_epoch, key) for key, pending in self.pending_predictions.items()]
        heapq.heapify(rebuilt)
        self.pending_predictions_heap = rebuilt

    def _evict_pending_predictions_locked(self) -> None:
        """Bounds `pending_predictions` so a never-labeled request cannot leak forever.

        Mirrors the latency-buffer trim pattern (see MAX_LATENCY_SAMPLES /
        MAX_DEPENDENCY_LATENCY_SAMPLES above), but pending predictions are keyed
        by request rather than appended in a flat list, so eviction is driven by
        `predicted_at_epoch` (an event-time clock, via
        `pending_predictions_high_watermark_epoch`), using
        `pending_predictions_heap` (a min-heap ordered by `predicted_at_epoch`)
        to find the oldest entries in O(log n) per eviction instead of
        re-scanning/re-sorting the whole buffer on every call. Must be called
        with the store's lock already held.
        """
        self._compact_pending_predictions_heap_locked()
        reference_epoch = self.pending_predictions_high_watermark_epoch

        if PENDING_PREDICTION_TTL_SECONDS > 0:
            # The heap is ordered ascending by predicted_at_epoch, so once the
            # live top-of-heap entry is not stale, no later (larger-epoch)
            # entry can be stale either -- safe to stop early.
            while True:
                top = self._heap_top_is_live()
                if top is None:
                    break
                epoch, key = top
                if (reference_epoch - epoch) > PENDING_PREDICTION_TTL_SECONDS:
                    heapq.heappop(self.pending_predictions_heap)
                    del self.pending_predictions[key]
                    continue
                break

        if MAX_PENDING_PREDICTIONS > 0:
            while len(self.pending_predictions) > MAX_PENDING_PREDICTIONS:
                top = self._heap_top_is_live()
                if top is None:
                    break
                _epoch, key = top
                heapq.heappop(self.pending_predictions_heap)
                del self.pending_predictions[key]

    def record_prediction_payload_locked(
        self,
        key: str,
        when: float,
        copied_predictions: List[Dict[str, Any]],
    ) -> None:
        # Future-outlier guard: never let a single implausible future
        # `when` (ms-vs-s bug, clock glitch, stray synthetic epoch) push
        # the watermark -- or the STORED entry itself -- past the real
        # present by more than a bounded slack. Clamping only the
        # watermark (as before) stops the buffer-wipe failure mode, but
        # leaves the poison entry's own `predicted_at_epoch` untouched,
        # so it always looks "newest" and can only ever be cap-evicted,
        # never TTL-evicted; clamping the stored value too closes that
        # ratchet. This only clamps *future* outliers -- ancient/past
        # epochs (e.g. test sentinels), which are always <= time.time(),
        # pass the min() unchanged.
        clamped_when = min(
            when, _utc_timestamp_now() + PENDING_PREDICTION_STORED_EPOCH_FUTURE_SLACK_SECONDS
        )
        self.pending_predictions_high_watermark_epoch = max(
            self.pending_predictions_high_watermark_epoch, clamped_when
        )
        self.pending_predictions[key] = PendingPrediction(
            predicted_at_epoch=clamped_when,
            predictions=copied_predictions,
        )
        heapq.heappush(self.pending_predictions_heap, (clamped_when, key))
        self._evict_pending_predictions_locked()

    def record_delayed_label_locked(
        self,
        key: str,
        actual_map_normalized: str,
        observed_at_epoch: float | None,
    ) -> Dict[str, Any]:
        self._evict_pending_predictions_locked()
        pending = self.pending_predictions.get(key)
        if pending is None:
            LOGGER.warning("delayed label unmatched: no pending prediction for request_key=%s", key)
            return {
                "matched_prediction": False,
                "request_key": key,
                "message": "No pending prediction found for delayed label payload.",
            }

        top_prediction = _top_prediction_map(pending.predictions)
        top1_correct = int(top_prediction == actual_map_normalized)
        brier = _brier_score_for_map_occurrence(pending.predictions, actual_map_normalized)
        lag_seconds = None
        if observed_at_epoch is not None:
            lag_seconds = max(0.0, observed_at_epoch - pending.predicted_at_epoch)
            self.delayed_label_lag_seconds_sum += lag_seconds
            self.delayed_label_lag_samples += 1

        self.delayed_labels_processed_total += 1
        self.delayed_labels_top1_correct_total += top1_correct
        self.delayed_labels_brier_sum += brier
        del self.pending_predictions[key]
        LOGGER.info(
            "delayed label matched request_key=%s top1_correct=%s brier=%.4f",
            key,
            bool(top1_correct),
            brier,
        )

        return {
            "matched_prediction": True,
            "request_key": key,
            "actual_map": actual_map_normalized,
            "predicted_top_map": top_prediction,
            "top1_correct": bool(top1_correct),
            "brier_score_occurrence": brier,
            "label_lag_seconds": lag_seconds,
        }

    def snapshot(self) -> Dict[str, Any]:
        delayed_total = self.delayed_labels_processed_total
        return {
            "processed_total": delayed_total,
            "top1_accuracy": (
                self.delayed_labels_top1_correct_total / delayed_total if delayed_total > 0 else 0.0
            ),
            "brier_score_mean": (
                self.delayed_labels_brier_sum / delayed_total if delayed_total > 0 else 0.0
            ),
            "average_label_lag_seconds": (
                self.delayed_label_lag_seconds_sum / self.delayed_label_lag_samples
                if self.delayed_label_lag_samples > 0
                else 0.0
            ),
            "lag_samples": self.delayed_label_lag_samples,
            "pending_predictions": len(self.pending_predictions),
        }


@dataclass
class MonitoringStore:
    """Composes the focused trackers below and delegates to them.

    Per-metric state (requests, drift, dependencies, delayed-label tracking)
    now lives in the composed trackers:
    - `latency` (LatencyTracker): request counts, latency samples, error codes
    - `drift` (DriftTracker): prediction-distribution drift by metric
    - `delayed_labels` (DelayedLabelTracker): pending predictions, delayed-label
      performance
    - `dependencies` (DependencyHealthTracker): dependency probe results and health

    The store itself owns only the single lock, data-quality (missing-feature)
    counters (which were not part of any tracker), and orchestration of the
    trackers' `record_*`/`reset`/`snapshot` calls.

    Former flat attributes (e.g., `requests_total`, `drift_by_metric`,
    `dependency_checks_total`, `delayed_labels_processed_total`, etc.) were
    intentionally moved to their respective trackers and are now reached via
    `self.latency`, `self.drift`, `self.delayed_labels`, or
    `self.dependencies`.

    Two back-compat read-only @property shims remain on the store:
    - `pending_predictions` → delegates to `self.delayed_labels.pending_predictions`
    - `pending_predictions_heap` → delegates to `self.delayed_labels.pending_predictions_heap`

    This composition helps existing consumers (e.g., tests) that read these two
    fields directly from the store, while guiding future consumers to reach other
    per-metric state through the trackers.
    """

    latency: LatencyTracker = field(default_factory=LatencyTracker)
    drift: DriftTracker = field(default_factory=DriftTracker)
    delayed_labels: DelayedLabelTracker = field(default_factory=DelayedLabelTracker)
    dependencies: DependencyHealthTracker = field(default_factory=DependencyHealthTracker)

    missing_feature_cells_total: int = 0
    observed_feature_cells_total: int = 0
    missing_feature_cells_by_target: Dict[str, Dict[str, int]] = field(default_factory=dict)

    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    @property
    def pending_predictions(self) -> Dict[str, PendingPrediction]:
        """Back-compat passthrough to `delayed_labels.pending_predictions`."""
        return self.delayed_labels.pending_predictions

    @property
    def pending_predictions_heap(self) -> List[Tuple[float, str]]:
        """Back-compat passthrough to `delayed_labels.pending_predictions_heap`."""
        return self.delayed_labels.pending_predictions_heap

    def reset(self) -> None:
        with self.lock:
            self.latency.reset()
            self.missing_feature_cells_total = 0
            self.observed_feature_cells_total = 0
            self.missing_feature_cells_by_target.clear()
            self.drift.reset()
            self.delayed_labels.reset()
            self.dependencies.reset()
        LOGGER.info("monitoring store reset")

    def record_request_result(self, latency_seconds: float, success: bool, error_code: str | None = None) -> None:
        latency = max(0.0, _safe_float(latency_seconds))
        with self.lock:
            self.latency.record_result_locked(latency, success, error_code)

    def record_missing_features(self, target: str, missing_cells: int, observed_cells: int) -> None:
        missing = max(0, int(missing_cells))
        observed = max(0, int(observed_cells))
        key = str(target or "unknown")
        with self.lock:
            self.missing_feature_cells_total += missing
            self.observed_feature_cells_total += observed
            by_target = self.missing_feature_cells_by_target.setdefault(
                key,
                {"missing_cells": 0, "observed_cells": 0},
            )
            by_target["missing_cells"] += missing
            by_target["observed_cells"] += observed

    def record_prediction_distribution(self, metric_name: str, values: Sequence[float]) -> float:
        key = str(metric_name or "unknown")
        histogram = _build_histogram(values)
        with self.lock:
            return self.drift.record_locked(key, histogram)

    def record_dependency_probe(
        self,
        dependency: str,
        latency_seconds: float,
        success: bool,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        dependency_name = str(dependency or "unknown_dependency").strip() or "unknown_dependency"
        latency = max(0.0, _safe_float(latency_seconds))
        with self.lock:
            self.dependencies.record_probe_locked(
                dependency_name,
                latency,
                success,
                error_code,
                error_message,
            )

    def record_prediction_payload(
        self,
        request_payload: Dict[str, Any],
        predictions: Sequence[Dict[str, Any]],
        predicted_at_epoch: float | None = None,
    ) -> None:
        key = _request_key(request_payload)
        when = _safe_float(predicted_at_epoch, _utc_timestamp_now())
        copied_predictions = [dict(row) for row in predictions]
        with self.lock:
            self.delayed_labels.record_prediction_payload_locked(key, when, copied_predictions)

    def record_delayed_label(
        self,
        request_payload: Dict[str, Any],
        actual_map: str,
        observed_at: Any = None,
    ) -> Dict[str, Any]:
        key = _request_key(request_payload)
        actual_map_normalized = str(actual_map or "").strip()
        observed_at_epoch = _parse_timestamp(observed_at)
        with self.lock:
            return self.delayed_labels.record_delayed_label_locked(key, actual_map_normalized, observed_at_epoch)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            service = self.latency.snapshot()
            missing_observed = self.observed_feature_cells_total

            missing_by_target: Dict[str, Dict[str, float]] = {}
            for target, counters in self.missing_feature_cells_by_target.items():
                target_observed = int(counters.get("observed_cells", 0))
                target_missing = int(counters.get("missing_cells", 0))
                missing_by_target[target] = {
                    "missing_cells": target_missing,
                    "observed_cells": target_observed,
                    "missing_feature_rate": (
                        (target_missing / target_observed) if target_observed > 0 else 0.0
                    ),
                }

            drift = self.drift.snapshot()
            delayed_metrics = self.delayed_labels.snapshot()
            dependencies = self.dependencies.snapshot()

            return {
                "service": service,
                "data_quality": {
                    "missing_feature_cells_total": self.missing_feature_cells_total,
                    "observed_feature_cells_total": missing_observed,
                    "missing_feature_rate": (
                        (self.missing_feature_cells_total / missing_observed) if missing_observed > 0 else 0.0
                    ),
                    "by_target": missing_by_target,
                },
                "model_behavior": {
                    "prediction_distribution_drift": drift,
                    "delayed_label_performance": delayed_metrics,
                },
                "dependencies": dependencies,
            }


STORE = MonitoringStore()


def reset_metrics() -> None:
    STORE.reset()


def record_request_result(latency_seconds: float, success: bool, error_code: str | None = None) -> None:
    STORE.record_request_result(latency_seconds=latency_seconds, success=success, error_code=error_code)


def record_missing_features(target: str, missing_cells: int, observed_cells: int) -> None:
    STORE.record_missing_features(target=target, missing_cells=missing_cells, observed_cells=observed_cells)


def record_prediction_distribution(metric_name: str, values: Sequence[float]) -> float:
    return STORE.record_prediction_distribution(metric_name=metric_name, values=values)


def record_dependency_probe(
    dependency: str,
    latency_seconds: float,
    success: bool,
    error_code: str | None = None,
    error_message: str | None = None,
) -> None:
    STORE.record_dependency_probe(
        dependency=dependency,
        latency_seconds=latency_seconds,
        success=success,
        error_code=error_code,
        error_message=error_message,
    )


def record_prediction_payload(
    request_payload: Dict[str, Any],
    predictions: Sequence[Dict[str, Any]],
    predicted_at_epoch: float | None = None,
) -> None:
    STORE.record_prediction_payload(
        request_payload=request_payload,
        predictions=predictions,
        predicted_at_epoch=predicted_at_epoch,
    )


def record_delayed_label(request_payload: Dict[str, Any], actual_map: str, observed_at: Any = None) -> Dict[str, Any]:
    return STORE.record_delayed_label(request_payload=request_payload, actual_map=actual_map, observed_at=observed_at)


def metrics_snapshot() -> Dict[str, Any]:
    return STORE.snapshot()


def prometheus_exposition(snapshot: Dict[str, Any] | None = None, metric_prefix: str = "cs_map_prediction") -> str:
    payload = snapshot if snapshot is not None else metrics_snapshot()
    lines: List[str] = []
    declared: set[str] = set()

    def emit(
        name: str,
        metric_type: str,
        description: str,
        value: Any,
        labels: Dict[str, str] | None = None,
    ) -> None:
        full_name = f"{metric_prefix}_{name}"
        if full_name not in declared:
            lines.append(f"# HELP {full_name} {description}")
            lines.append(f"# TYPE {full_name} {metric_type}")
            declared.add(full_name)
        lines.append(_format_prometheus_sample(full_name, _safe_float(value), labels))

    service = payload.get("service", {})
    latency = service.get("latency", {})
    emit("service_requests_total", "counter", "Total prediction requests.", service.get("requests_total", 0))
    emit(
        "service_requests_failed_total",
        "counter",
        "Total failed prediction requests.",
        service.get("requests_failed_total", 0),
    )
    emit("service_error_rate", "gauge", "Rolling service error rate.", service.get("error_rate", 0.0))
    emit(
        "service_latency_avg_seconds",
        "gauge",
        "Average request latency in seconds.",
        latency.get("avg_seconds", 0.0),
    )
    emit(
        "service_latency_p50_seconds",
        "gauge",
        "50th percentile request latency in seconds.",
        latency.get("p50_seconds", 0.0),
    )
    emit(
        "service_latency_p95_seconds",
        "gauge",
        "95th percentile request latency in seconds.",
        latency.get("p95_seconds", 0.0),
    )
    emit(
        "service_latency_max_seconds",
        "gauge",
        "Max request latency in seconds.",
        latency.get("max_seconds", 0.0),
    )
    for code, count in sorted((service.get("errors_by_code", {}) or {}).items()):
        emit(
            "service_errors_by_code_total",
            "counter",
            "Failed prediction requests partitioned by error code.",
            count,
            labels={"code": str(code)},
        )

    data_quality = payload.get("data_quality", {})
    emit(
        "data_missing_feature_cells_total",
        "counter",
        "Total missing feature cells seen at inference.",
        data_quality.get("missing_feature_cells_total", 0),
    )
    emit(
        "data_observed_feature_cells_total",
        "counter",
        "Total observed feature cells seen at inference.",
        data_quality.get("observed_feature_cells_total", 0),
    )
    emit(
        "data_missing_feature_rate",
        "gauge",
        "Missing feature cell ratio across all targets.",
        data_quality.get("missing_feature_rate", 0.0),
    )
    for target, metrics in sorted((data_quality.get("by_target", {}) or {}).items()):
        target_label = {"target": str(target)}
        emit(
            "data_missing_feature_cells_by_target_total",
            "counter",
            "Missing feature cells partitioned by target.",
            (metrics or {}).get("missing_cells", 0),
            labels=target_label,
        )
        emit(
            "data_observed_feature_cells_by_target_total",
            "counter",
            "Observed feature cells partitioned by target.",
            (metrics or {}).get("observed_cells", 0),
            labels=target_label,
        )
        emit(
            "data_missing_feature_rate_by_target",
            "gauge",
            "Missing feature cell ratio partitioned by target.",
            (metrics or {}).get("missing_feature_rate", 0.0),
            labels=target_label,
        )

    model_behavior = payload.get("model_behavior", {})
    drift = model_behavior.get("prediction_distribution_drift", {})
    for metric_name, stats in sorted((drift or {}).items()):
        metric_label = {"metric": str(metric_name)}
        emit(
            "model_prediction_distribution_drift_last",
            "gauge",
            "Last observed total variation drift from baseline distribution.",
            (stats or {}).get("last", 0.0),
            labels=metric_label,
        )
        emit(
            "model_prediction_distribution_drift_max",
            "gauge",
            "Max observed total variation drift from baseline distribution.",
            (stats or {}).get("max", 0.0),
            labels=metric_label,
        )
        emit(
            "model_prediction_distribution_drift_updates_total",
            "counter",
            "Number of drift updates per metric.",
            (stats or {}).get("updates", 0),
            labels=metric_label,
        )

    delayed = model_behavior.get("delayed_label_performance", {})
    emit(
        "model_delayed_labels_processed_total",
        "counter",
        "Total delayed labels processed.",
        delayed.get("processed_total", 0),
    )
    emit(
        "model_delayed_label_top1_accuracy",
        "gauge",
        "Top-1 accuracy from delayed-label evaluation.",
        delayed.get("top1_accuracy", 0.0),
    )
    emit(
        "model_delayed_label_brier_score_mean",
        "gauge",
        "Mean Brier score for occurrence probabilities from delayed labels.",
        delayed.get("brier_score_mean", 0.0),
    )
    emit(
        "model_delayed_label_average_lag_seconds",
        "gauge",
        "Average delayed-label arrival lag in seconds.",
        delayed.get("average_label_lag_seconds", 0.0),
    )
    emit(
        "model_delayed_label_lag_samples_total",
        "counter",
        "Number of delayed labels with an observed lag sample.",
        delayed.get("lag_samples", 0),
    )
    emit(
        "model_delayed_label_pending_predictions",
        "gauge",
        "Number of pending predictions awaiting delayed labels.",
        delayed.get("pending_predictions", 0),
    )

    dependencies = payload.get("dependencies", {})
    for dependency_name, dependency_stats in sorted((dependencies or {}).items()):
        dependency_label = {"dependency": str(dependency_name)}
        dep_latency = (dependency_stats or {}).get("latency", {})
        emit(
            "dependency_checks_total",
            "counter",
            "Total dependency probe checks.",
            (dependency_stats or {}).get("checks_total", 0),
            labels=dependency_label,
        )
        emit(
            "dependency_checks_failed_total",
            "counter",
            "Total failed dependency probe checks.",
            (dependency_stats or {}).get("checks_failed_total", 0),
            labels=dependency_label,
        )
        emit(
            "dependency_error_rate",
            "gauge",
            "Rolling dependency probe error rate.",
            (dependency_stats or {}).get("error_rate", 0.0),
            labels=dependency_label,
        )
        emit(
            "dependency_latency_avg_seconds",
            "gauge",
            "Average dependency probe latency in seconds.",
            dep_latency.get("avg_seconds", 0.0),
            labels=dependency_label,
        )
        emit(
            "dependency_latency_p95_seconds",
            "gauge",
            "95th percentile dependency probe latency in seconds.",
            dep_latency.get("p95_seconds", 0.0),
            labels=dependency_label,
        )
        emit(
            "dependency_latency_max_seconds",
            "gauge",
            "Max dependency probe latency in seconds.",
            dep_latency.get("max_seconds", 0.0),
            labels=dependency_label,
        )
        emit(
            "dependency_consecutive_failures",
            "gauge",
            "Current consecutive dependency probe failures.",
            (dependency_stats or {}).get("consecutive_failures", 0),
            labels=dependency_label,
        )
        last_probe_success = (dependency_stats or {}).get("last_probe_success")
        if last_probe_success is not None:
            emit(
                "dependency_up",
                "gauge",
                "Whether the latest dependency probe succeeded (1=up, 0=down).",
                1.0 if bool(last_probe_success) else 0.0,
                labels=dependency_label,
            )
        for code, count in sorted(((dependency_stats or {}).get("errors_by_code", {}) or {}).items()):
            emit(
                "dependency_errors_by_code_total",
                "counter",
                "Failed dependency probes partitioned by error code.",
                count,
                labels={"dependency": str(dependency_name), "code": str(code)},
            )

    return "\n".join(lines) + "\n"
