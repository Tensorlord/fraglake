"""
experiments/eval/backtest/lockbox.py
=====================================
Lock-box governance: rolling hold-out window computation,
write-once lock-box record persistence, and the once-per-candidate
evaluate_lockbox entry point.

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

import pathlib

import pandas as pd

from experiments.eval.backtest.constants import CONFIG_HASH
from experiments.eval.backtest.models import evaluate_map_outcome

# ---------------------------------------------------------------------------
# Lock-box governance constants
# ---------------------------------------------------------------------------
# The lock-box is the most-recent slice of the data, never touched during CV
# tuning.  It is opened exactly once per candidate, at graduation time.
#
# Sizing (fraction-based, preferred):
#   LOCKBOX_FRACTION controls what fraction of total maps (by unique
#   match_datetime count) is held out.  Default 0.14 (~14%) is derived from
#   the AC1 requirement.  compute_lockbox_window uses LOCKBOX_FRACTION
#   unless the caller explicitly provides lockbox_days.
#
#   Example: ~10,383 total maps -> ~1,453 lock-box maps (14%) -- enough for
#   paired CI.  As data grows the fraction stays ~14%; the absolute count grows.
#
# Days-based override (LOCKBOX_DAYS):
#   When the caller explicitly passes lockbox_days, the day-count is used
#   verbatim instead of the fraction.  This override exists for deterministic
#   reproducibility of archived runs.
#
# Purge gap (LOCKBOX_PURGE_DAYS):
#   cv_purge_cutoff = lockbox_start - LOCKBOX_PURGE_DAYS days.
#   The CV side is fit only on rows with match_datetime < cv_purge_cutoff.
#   Rows in [cv_purge_cutoff, lockbox_start) are excluded from BOTH CV and the
#   lock-box -- the gap genuinely separates the two windows.
#
# Lock-box exclusion in make_walkforward_folds:
#   When lockbox_start is provided (non-None), all rows >= lockbox_start are
#   excluded before folds are built.  Default (None) is a strict no-op so all
#   existing callers retain identical behaviour.
#
# Used by the graduation task (graduation-gating evidence source):
#   it calls evaluate_lockbox(candidate) once after the candidate is chosen
#   by CV.  The result here is the final confirmation on truly held-out data.
LOCKBOX_FRACTION: float = 0.14  # target fraction of maps held out for lock-box (~14%)


LOCKBOX_DAYS: int = 39          # day-count fallback/override (use fraction by default)


LOCKBOX_PURGE_DAYS: float = 3   # days of purge gap between CV tail and lock-box start


# NOTE: one extra .parent vs. the pre-split location, because
# this module now lives one directory deeper (experiments/eval/backtest/ vs.
# the original experiments/eval/predictive_backtest.py) -- resolves to the
# IDENTICAL ml/ repo root as before the split (verified: both equal
# ml/), so LOCKBOX_RECORDS_DIR below is unchanged.
_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent.parent


# Directory for write-once lock-box records (gitignored scratch; auto-created)
LOCKBOX_RECORDS_DIR = _REPO_ROOT / "tmp" / "lockbox_records"


def compute_lockbox_window(
    match_datetimes: "pd.Series",
    lockbox_days: "int | None" = None,
    lockbox_purge_days: float = LOCKBOX_PURGE_DAYS,
    lockbox_fraction: float = LOCKBOX_FRACTION,
):
    """Compute rolling lock-box start and CV purge cutoff from sorted datetimes.

    Sizing strategy
    ---------------
    By default (``lockbox_days=None``) the lock-box boundary is set so that
    approximately ``lockbox_fraction`` of the **unique match datetimes** fall in
    [lockbox_start, data_max].  This keeps the hold-out at ~14% of maps as data
    grows, rather than drifting toward a larger fraction as history accumulates.

    When ``lockbox_days`` is explicitly provided (not None) it is used verbatim
    to compute lockbox_start = data_max - timedelta(days=lockbox_days).  This
    override exists for deterministic reproducibility of archived runs.

    Purge gap
    ---------
    The CV portion ends at ``cv_purge_cutoff = lockbox_start - lockbox_purge_days``.
    Rows in the gap [cv_purge_cutoff, lockbox_start) are excluded from BOTH CV
    and the lock-box.  This gap genuinely separates the two windows; it is
    enforced by evaluate_lockbox (which fits on rows < cv_purge_cutoff) and by
    make_walkforward_folds (which excludes rows >= lockbox_start).

    Parameters
    ----------
    match_datetimes : pd.Series
        Series of match_datetime values (UTC-aware).  Need not be unique.
    lockbox_days : int | None
        Day-count override.  When None (default), the fraction-based approach
        (``lockbox_fraction``) is used.
    lockbox_purge_days : float
        Purge gap in days between CV tail and lock-box start; default LOCKBOX_PURGE_DAYS (3).
    lockbox_fraction : float
        Target fraction of unique datetimes in the lock-box; default LOCKBOX_FRACTION (0.14).
        Ignored when lockbox_days is explicitly provided.

    Returns
    -------
    dict with keys:
        data_max          : pd.Timestamp -- max(match_datetimes)
        lockbox_start     : pd.Timestamp -- start of hold-out window
        cv_purge_cutoff   : pd.Timestamp -- CV fits on rows < cv_purge_cutoff
        lockbox_days      : int | None   -- day-count used (None when fraction-based)
        lockbox_purge_days: float
        lockbox_fraction  : float        -- realised fraction (n_lockbox_dts / n_total_dts)
        n_lockbox_dts     : int -- unique datetimes in the lock-box window
        n_cv_dts          : int -- unique datetimes strictly before cv_purge_cutoff
    """
    from datetime import timedelta

    if len(match_datetimes) == 0:
        raise ValueError("compute_lockbox_window: match_datetimes is empty")

    data_max = match_datetimes.max()
    unique_dts_sorted = match_datetimes.drop_duplicates().sort_values().reset_index(drop=True)
    n_total = len(unique_dts_sorted)

    if lockbox_days is not None:
        # Day-count override: verbatim
        lockbox_start = data_max - timedelta(days=lockbox_days)
    else:
        # Fraction-based default: carve the last (lockbox_fraction) of unique datetimes
        # n_lb_target = number of unique dts to put in the lock-box
        n_lb_target = max(1, int(round(n_total * lockbox_fraction)))
        # lockbox_start = the datetime at position (n_total - n_lb_target)
        split_pos = max(0, n_total - n_lb_target)
        lockbox_start = unique_dts_sorted.iloc[split_pos]

    cv_purge_cutoff = lockbox_start - timedelta(days=lockbox_purge_days)

    n_lockbox_dts = int((unique_dts_sorted >= lockbox_start).sum())
    n_cv_dts = int((unique_dts_sorted < cv_purge_cutoff).sum())
    realised_fraction = n_lockbox_dts / n_total if n_total > 0 else 0.0

    return {
        "data_max":           data_max,
        "lockbox_start":      lockbox_start,
        "cv_purge_cutoff":    cv_purge_cutoff,
        "lockbox_days":       lockbox_days,
        "lockbox_purge_days": lockbox_purge_days,
        "lockbox_fraction":   realised_fraction,
        "n_lockbox_dts":      n_lockbox_dts,
        "n_cv_dts":           n_cv_dts,
    }


def _lockbox_record_path(
    config_hash: str,
    data_max: "pd.Timestamp",
) -> pathlib.Path:
    """Return the write-once record path for a (config_hash, data_max) key.

    MAJOR-2 fix: the key is (full config_hash, data_max_date) -- independent of
    lockbox_days/lockbox_start -- so the same candidate cannot open a second record
    with a different window size on the same data snapshot.  The window details are
    stored INSIDE the record for audit purposes.

    Key format: <full_hash>__datamax<data_max_date>.json
    The data_max date is ISO (YYYY-MM-DD); stable across intra-day re-runs.

    MINOR-1 fix: the full config_hash (not just 8 chars) is used in the filename
    to avoid 8-prefix collisions between two candidates that share a hash prefix.
    """
    end_str = str(data_max.date())
    fname = f"{config_hash}__datamax{end_str}.json"
    return LOCKBOX_RECORDS_DIR / fname


# ---------------------------------------------------------------------------
# Lock-box evaluation — H2 governance
# ---------------------------------------------------------------------------
#
# USAGE RULE (DO NOT RELAX):
#   CV (A2) selects the candidate; the lock-box CONFIRMS.
#   The lock-box is NOT used for tuning -- it is opened exactly once per
#   candidate.  Opening it a second time is a protocol violation (p-hacking
#   risk); the write-once guard below detects and refuses re-opens.
#
# Used by the graduation task (graduation-gating evidence source):
#   it calls evaluate_lockbox(candidate_map_features) once, reads the
#   written record, and uses the PAIRED delta-vs-baseline + A1 CI as the
#   final graduation confirmation.  The paired CI is ~2-3x tighter than the
#   marginal AUC CI because candidate and baseline predictions are correlated
#   on the same lock-box maps -- this is what makes ~1,480 maps sufficient.
#
# Write-once guard:
#   A lock-box record is keyed by (config_hash_short, lockbox_window_key)
#   where lockbox_window_key encodes lockbox_start and lockbox_end (data_max).
#   If a record already exists for that key, evaluate_lockbox emits a loud
#   WARNING and refuses to overwrite (re-open detection).  This is the
#   anti-p-hacking mechanism.
#
# Timestamp injection:
#   The record timestamp comes from the ``now_ts`` parameter (ISO-8601 string).
#   When None, the current wall-clock time is used.  Tests MUST inject a fixed
#   string to avoid non-determinism.  The wall-clock read is gated so it only
#   executes when now_ts is None -- no clock call breaks test determinism.
def evaluate_lockbox(
    map_features: pd.DataFrame,
    candidate_config_hash: str,
    lockbox_start: "pd.Timestamp | None" = None,
    lockbox_days: "int | None" = None,
    lockbox_purge_days: float = LOCKBOX_PURGE_DAYS,
    baseline_config_hash: str = CONFIG_HASH,
    now_ts: "str | None" = None,
    verbose: bool = False,
) -> dict:
    """Score ONE candidate on the lock-box; emit PAIRED delta-vs-baseline + A1 CI.

    This function is SEPARATE from evaluate_walkforward_cv by design.  It
    reuses compute_asof_ratings (called upstream; caller provides map_features
    which already has match_datetime) and compare_to_baseline.

    Lock-box window and purge gap
    -----------------------------
    If ``lockbox_start`` is explicitly provided, that Timestamp is used directly
    (must be UTC-aware).  Otherwise the rolling cutoff is computed via
    compute_lockbox_window using the fraction-based default (LOCKBOX_FRACTION ~14%).

    Only rows with match_datetime >= lockbox_start form the lock-box test set.

    The CV training portion is fit on rows with match_datetime < cv_purge_cutoff
    (= lockbox_start - lockbox_purge_days), NOT on all rows before lockbox_start.
    This enforces the 3-day purge gap between the CV tail and the lock-box start,
    preventing boundary-leakage (A6 target).  Rows in the gap
    [cv_purge_cutoff, lockbox_start) are excluded from BOTH sides.

    Write-once guard (MAJOR-2)
    --------------------------
    A JSON record is written under tmp/lockbox_records/ keyed by
    (full candidate_config_hash, data_max_date) -- independent of lockbox_days or
    lockbox_start.  This means the SAME candidate cannot open a second lock-box
    record with a different window size on the same data snapshot; the guard catches
    window-shopping regardless of which lockbox_days is used.
    If a record already exists for (candidate_config_hash, data_max_date):
        - A loud WARNING is emitted (re-open detection).
        - The function returns the CACHED record (no re-evaluation).
        - The file is NOT overwritten.

    Parameters
    ----------
    map_features : pd.DataFrame
        Full map_features DataFrame (match_datetime, rating_diff, win_label).
        Must span BOTH the CV portion AND the lock-box window.
    candidate_config_hash : str
        Full config_hash of the candidate being evaluated.
    lockbox_start : pd.Timestamp | None
        Explicit lock-box start.  None -> computed via compute_lockbox_window.
    lockbox_days : int | None
        Day-count override passed to compute_lockbox_window (used when
        lockbox_start is None).  None (default) means the fraction-based
        default (LOCKBOX_FRACTION ~14%) is used instead.
    lockbox_purge_days : float
        Purge gap in days between CV tail and lock-box start.  The CV fit uses
        rows with match_datetime < (lockbox_start - lockbox_purge_days).
    baseline_config_hash : str
        Config hash for the baseline (default: live published baseline).
    now_ts : str | None
        ISO-8601 timestamp string to embed in the record.  When None, the current
        wall-clock time is used.  INJECT a fixed string in tests to avoid
        non-determinism (do not let the clock call affect test outcomes).
    verbose : bool
        Print progress to stdout.  Default False (production path is quiet).

    Returns
    -------
    dict with keys:
        candidate_config_hash    : str
        baseline_config_hash     : str
        lockbox_start            : str (ISO date)
        data_max                 : str (ISO date)
        lockbox_days             : int
        n_lockbox_maps           : int
        n_lockbox_dts            : int
        candidate_auc            : float
        baseline_auc             : float
        significance             : dict  -- full compare_to_baseline result
        delta_auc                : float -- candidate_auc - baseline_auc
        ci_lo                    : float -- 95% CI lower (bootstrap)
        ci_hi                    : float -- 95% CI upper (bootstrap)
        p_value                  : float -- bootstrap p-value
        significance_label       : str
        record_path              : str
        timestamp                : str -- ISO-8601 when record was written
        reopen_detected          : bool -- True when write-once guard fired
    """
    import json
    import warnings as _w
    from datetime import timedelta
    from experiments.eval.significance import (
        load_baseline_preds,
        compare_to_baseline,
        FOLD_SCHEME_DEFAULT,
    )

    # -- Compute lock-box window ----------------------------------------------
    win = compute_lockbox_window(
        map_features["match_datetime"],
        lockbox_days=lockbox_days,       # None -> fraction-based (MAJOR-3)
        lockbox_purge_days=lockbox_purge_days,
    )
    if lockbox_start is None:
        lockbox_start = win["lockbox_start"]

    # cv_purge_cutoff is always derived from lockbox_start (MAJOR-1):
    # even if the caller overrides lockbox_start, we recompute the cutoff.
    cv_purge_cutoff = lockbox_start - timedelta(days=lockbox_purge_days)

    data_max = win["data_max"]

    # -- Carve out the lock-box test set --------------------------------------
    lb_df = map_features[map_features["match_datetime"] >= lockbox_start].copy()

    if len(lb_df) == 0:
        raise ValueError(
            f"evaluate_lockbox: lock-box window [{lockbox_start.date()} .. "
            f"{data_max.date()}] is EMPTY -- no rows in map_features. "
            f"Check lockbox_start vs data_max."
        )

    n_lb_maps = len(lb_df)
    n_lb_dts  = int(lb_df["match_datetime"].nunique())

    if verbose:
        print(f"\n  [Lockbox] Window: {lockbox_start.date()} .. {data_max.date()}")
        print(f"  [Lockbox] Maps: {n_lb_maps} | Unique datetimes: {n_lb_dts}")
        print(f"  [Lockbox] Candidate config_hash: {candidate_config_hash[:8]}...")

    # -- Check write-once guard (MAJOR-2) -------------------------------------
    # Key = (full candidate_config_hash, data_max_date) -- independent of
    # lockbox_days or lockbox_start -- so the SAME candidate cannot open a
    # second record with a different window size on the same data snapshot.
    record_path = _lockbox_record_path(candidate_config_hash, data_max)

    if record_path.exists():
        # Re-open detected: warn loudly and return cached record.
        # MINOR-1: also assert cached hash == requested hash (full-hash guard).
        with open(record_path, "r", encoding="utf-8") as f:
            cached = json.load(f)
        cached_hash = cached.get("candidate_config_hash", "")
        if cached_hash != candidate_config_hash:
            raise RuntimeError(
                f"[Lockbox] HASH COLLISION: record at {record_path.name} was "
                f"written for candidate_config_hash={cached_hash!r} but the "
                f"current request is for {candidate_config_hash!r}. "
                f"Full-hash collision detected -- this should not happen. "
                f"Delete the conflicting record and investigate."
            )
        _w.warn(
            f"[Lockbox] WRITE-ONCE GUARD FIRED: record already exists for "
            f"candidate={candidate_config_hash[:8]}... "
            f"data_max={data_max.date()} "
            f"at {record_path}. "
            f"The lock-box has already been opened for this candidate+data snapshot. "
            f"Re-running with a different lockbox_days would be window-shopping "
            f"(p-hacking risk). "
            f"Returning cached record without re-scoring.",
            stacklevel=2,
        )
        if verbose:
            print(
                f"  [Lockbox] WARNING: write-once guard fired. "
                f"Returning cached record from {record_path.name}"
            )
        cached["reopen_detected"] = True
        return cached

    # -- CV portion: train = everything before cv_purge_cutoff ---------------
    # MAJOR-1 fix: the model is fit on rows strictly before cv_purge_cutoff,
    # NOT before lockbox_start.  This enforces the declared 3-day purge gap
    # between the CV tail and the lock-box boundary.  Rows in the gap
    # [cv_purge_cutoff, lockbox_start) are excluded from BOTH sides so the
    # boundary leakage (A6) is genuinely prevented.
    # We use the FULL pre-purge-cutoff history as training data for this single
    # lock-box evaluation (maximises training data while honouring the purge gap).
    cv_df = map_features[map_features["match_datetime"] < cv_purge_cutoff].copy()

    if len(cv_df) == 0:
        raise ValueError(
            f"evaluate_lockbox: CV portion (rows before cv_purge_cutoff="
            f"{cv_purge_cutoff.date()}) is EMPTY -- cannot fit the model. "
            f"Consider reducing lockbox_purge_days or using more historical data."
        )

    # -- Degenerate class check ----------------------------------------------
    y_lb = lb_df["win_label"].values
    if len(y_lb) == 0 or len(set(y_lb)) < 2:
        raise ValueError(
            f"evaluate_lockbox: lock-box test set has degenerate class "
            f"distribution (classes={sorted(set(y_lb.tolist()))}). "
            f"AUC is undefined."
        )

    # -- Fit and score on lock-box -------------------------------------------
    # evaluate_map_outcome fits on train, evaluates on test.
    # feature_set defaults to FEATURE_SET_SINGLE (same default as evaluate_map_outcome)
    # so existing callers of evaluate_lockbox are unaffected.
    candidate_metrics = evaluate_map_outcome(cv_df, lb_df)
    y_test     = candidate_metrics["y_test"]
    prob_cand  = candidate_metrics["prob"]
    cand_auc   = candidate_metrics["auc"]

    if verbose:
        print(f"  [Lockbox] Candidate AUC on lock-box: {cand_auc:.4f}")

    # -- Load baseline predictions for the lock-box window -------------------
    # The baseline predictions are stored per fold_scheme.  For the lock-box we
    # use a dedicated scheme key: "lockbox_<start_date>_to_<end_date>".
    lockbox_scheme = (
        f"lockbox_{lockbox_start.date()}_to_{data_max.date()}"
    )

    # Attempt to load baseline preds for this lockbox window.
    # If absent, score the baseline on the same lock-box window and persist.
    from experiments.eval.significance import (
        persist_baseline_preds,
        load_baseline_preds,
        check_y_true_alignment,
    )

    cached_base = load_baseline_preds(baseline_config_hash, fold_scheme=lockbox_scheme)

    if cached_base is None:
        # No baseline prediction cache for this lock-box scheme.
        # MINOR-3: paired CI (delta-AUC vs baseline) requires a prior
        # evaluate_lockbox run using the BASELINE config_hash for this exact
        # lock-box scheme.  Until that run exists, the record is written without
        # a delta-CI (all CI/p-value fields are None) and a warning is issued.
        # To populate the cache: call evaluate_lockbox(...) with
        # candidate_config_hash == baseline_config_hash on the same data first,
        # then re-run with the actual candidate.
        if verbose:
            print(
                f"  [Lockbox] WARNING: no baseline cache for scheme={lockbox_scheme!r}. "
                f"Run evaluate_lockbox with the baseline config_hash first to populate "
                f"the cache, then re-run with the candidate."
            )
        _w.warn(
            f"[Lockbox] No baseline predictions cache for scheme={lockbox_scheme!r}. "
            f"Run evaluate_lockbox(baseline_map_features, candidate_config_hash=baseline_hash) "
            f"first to build the baseline cache for this lock-box window. "
            f"Paired delta-CI will be absent from this record.",
            stacklevel=2,
        )
        sig_result = None
        base_auc = float("nan")
    else:
        y_base, prob_base = cached_base
        if not check_y_true_alignment(y_base, y_test):
            _w.warn(
                f"[Lockbox] y_true mismatch between cached baseline and candidate "
                f"lock-box test set -- paired comparison SKIPPED. "
                f"The lock-box rows may have changed. Delete the baseline cache and re-run.",
                stacklevel=2,
            )
            sig_result = None
            base_auc = float("nan")
        else:
            sig_result = compare_to_baseline(prob_cand, prob_base, y_test)
            base_auc   = sig_result["delong"]["auc_base"]
            if verbose:
                s = sig_result["summary"]
                print(
                    f"  [Lockbox] Paired delta-AUC={s['delta_auc']:+.4f}  "
                    f"95%CI=[{s['ci_lo']:+.4f},{s['ci_hi']:+.4f}]  "
                    f"p={s['p_value']:.4f}  [{s['significance_label']}]"
                )

    # Persist this candidate's predictions so subsequent paired comparisons
    # (e.g. comparing two candidates against each other on the lock-box) are
    # possible.  Use candidate_config_hash so the cache is keyed to the
    # candidate (not the baseline).
    persist_baseline_preds(
        candidate_config_hash, y_test, prob_cand,
        fold_scheme=lockbox_scheme,
        overwrite=False,
    )

    # -- Build the record -----------------------------------------------------
    # Gate wall-clock read so tests can inject a deterministic timestamp.
    # MINOR-4: use datetime.now(UTC) instead of the deprecated utcnow().
    if now_ts is None:
        import datetime as _dt
        now_ts = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    record: dict = {
        "candidate_config_hash": candidate_config_hash,
        "baseline_config_hash":  baseline_config_hash,
        "lockbox_start":         str(lockbox_start.date()),
        "data_max":              str(data_max.date()),
        "lockbox_days":          lockbox_days,
        "n_lockbox_maps":        n_lb_maps,
        "n_lockbox_dts":         n_lb_dts,
        "candidate_auc":         round(cand_auc, 6),
        "baseline_auc":          round(base_auc, 6) if not (
            isinstance(base_auc, float) and base_auc != base_auc
        ) else None,
        "significance":          sig_result,
        "delta_auc":             round(sig_result["summary"]["delta_auc"], 6) if sig_result else None,
        "ci_lo":                 round(sig_result["summary"]["ci_lo"],     6) if sig_result else None,
        "ci_hi":                 round(sig_result["summary"]["ci_hi"],     6) if sig_result else None,
        "p_value":               round(sig_result["summary"]["p_value"],   6) if sig_result else None,
        "significance_label":    sig_result["summary"]["significance_label"] if sig_result else None,
        "lockbox_scheme":        lockbox_scheme,
        "record_path":           str(record_path),
        "timestamp":             now_ts,
        "reopen_detected":       False,
    }

    # -- Write-once: persist the record ---------------------------------------
    LOCKBOX_RECORDS_DIR.mkdir(parents=True, exist_ok=True)
    with open(record_path, "w", encoding="utf-8") as f:
        # json.dump handles basic types; significance sub-dicts contain only
        # Python scalars (int, float, bool, str, None) -- safe to serialize.
        json.dump(record, f, indent=2, default=str)

    if verbose:
        print(f"  [Lockbox] Record written -> {record_path.name}")
        print(f"  [Lockbox] Timestamp: {now_ts}")

    return record
