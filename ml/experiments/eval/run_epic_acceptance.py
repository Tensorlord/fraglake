"""
experiments/eval/run_epic_acceptance.py
=========================================
Epic acceptance runner (CODE-ONLY build; NO DB at import time).

## What this is

A single committed entry-point that orchestrates the already-landed backtest
helpers into one clean acceptance run:

  1. Baseline (config_hash 550312aa, canonical_identity_2026_06) on CV folds
     (evaluate_backtest with persist_as_baseline=True, n_folds=5).
  2. Each named candidate on the SAME folds via evaluate_backtest
     (injected_overall=<candidate frame>, run_significance=True,
     persist_as_baseline=False).
  3. Floor + ceiling brackets via run_bracket_comparison + compute_bracket_summary.
  4. The pre-registered single best candidate on the lock-box via evaluate_lockbox
     (write-once; reads experiments/eval/EPIC_LOCKBOX_PREREGISTRATION.md for the
     candidate choice + decision rule BEFORE opening the box).
  5. A deterministic ASCII report written to tmp/EPIC_ACCEPTANCE.md (idempotent).

## MODE CONSTRAINT

DO NOT run this file directly in this session -- the overnight batch does.
This module is import-safe (no DB, no file I/O, no subprocess at import time).
All entry points that touch a DB are GUARDED by "if __name__ == '__main__'" or
by the caller-injected map_features/history arguments.

## Candidate list (configurable)

CANDIDATES is a list of dicts.  Each entry:
    {
        "label": str,           -- short human label for report rows
        "reachable": bool,      -- True if injected_overall loader is callable on this branch
        "loader": callable,     -- fn(history_df, duckdb_con) -> injected_overall_df
                                   or None for non-reachable candidates
        "loader_note": str,     -- how to supply injected_overall for non-reachable ones
        "config_hash": str,     -- full 64-char hash of the candidate (for lock-box key)
    }

For candidates where reachable=False the runner SKIPS the actual backtest and
writes a SKIPPED row in the report (with a note explaining how to supply the frame).
It does NOT pretend the candidate ran.

## Reachable candidates (on the epic branch)

1. baseline            -- evaluate_backtest(history, n_folds=5, persist_as_baseline=True)
   loader: None (baseline uses view-based overall, no injection needed)
   config_hash: 550312aa (live canonical baseline; imported from predictive_backtest)
   This is the ONLY candidate that runs on the epic branch.

## Non-reachable candidates (skipped; deps live off the epic line)

2. null_rank_fill_sos  -- weak null-rank fill (sentinel200) + SoS coef=2.
   reachable: False
   The loader _load_null_rank_fill_sos imports experiments.scoring.nullrank_fill, which does
   NOT exist on this branch or main. Wiring it functionally is separate work and
   requires (a) that dep module ported onto the epic line and (b) a scored cache
   REGENERATED under the live 550312aa hash. The loader body is preserved as a
   reference for the later wiring work but is not registered as a runnable loader.

3. sos_mu_prior        -- SoS mu prior coef=2 (no fill variant, pure SoS shift)
   reachable: False
   The loader _load_sos_mu_prior imports experiments.weighting.sos_mu_prior, which does
   NOT exist on this branch or main. Same rationale as null_rank_fill_sos -- wiring it is separate work.

4. hierarchical        -- hierarchical engine
   reachable: False
   loader_note:
     "Hierarchical model lives on its own branch.  To include it:
      (a) check out the hierarchical-model experiment branch; run the engine; pickle the overall frame
          to <worktree>/tmp/hierarchical_injected_overall.pkl; copy to this worktree.
      (b) Pass the pickle path as --hierarchical-pkl <path> to run_epic_acceptance
          OR call run_epic_acceptance(extra_candidate_pkls={'hierarchical': '<path>'})."

## Pre-registered candidate (AC4)

The lock-box is opened for exactly ONE candidate.  Per the review and the task spec:

  Pre-registered pick: null_rank_fill_sos (weak null-rank fill sentinel200 + SoS coef=2, ~0.6062)
  Decision rule: "largest CV mean AUC mover across all reachable candidates;
                  ties (if any) broken by smallest magnitude SoS coef."
  Hypothesis: delta-AUC > 0 vs baseline on the lock-box window (consistent with
              ~+0.040 CV mean delta reported in the epic).
  Decision threshold: delta-AUC > 0 AND bootstrap p < 0.05 (alpha=0.05).

These are written to tmp/EPIC_LOCKBOX_PREREGISTRATION.md (one-time; idempotent).
The runner reads that file at startup and extracts the candidate label; if the file
does NOT exist the runner writes it and continues.  The runner NEVER hardcodes which
candidate is pre-registered -- it always reads the file.

## Expected ordering (from review)

  floor_AUC < baseline_AUC <= ceiling_AUC   (sane ordering check)

  Only null_rank_fill_sos (~+0.040), sos_mu_prior (~+0.034), and hierarchical (~+0.013) are
  expected to SURVIVE (CI excludes 0 / p < 0.05).  Smaller moves should be NOISE.
  Any surprise routes to the graduation-gating follow-up.

## Overnight command (SINGLE committed entry point)

  Prerequisites:
    (a) DB up: cs_platform on :5433, DuckDB gold on :8088, MinIO on :9000.
    (b) Scored cache: NOT required on the epic line -- the only
        reachable candidate is `baseline`, which uses the view-based overall and
        does not read any scored cache. A scored cache (regenerated under the live
        550312aa hash) only becomes a prerequisite once later work makes the
        null_rank_fill_sos / sos_mu_prior candidates reachable; at that point set the
        EVAL_SCORED_CACHE env var to the 550312aa-regenerated pickle.
    (c) Run from the epic worktree (PYTHONPATH=.)

  Command:
    PYTHONPATH=. python experiments/eval/run_epic_acceptance.py

  or, from PowerShell:
    $env:PYTHONPATH="."; python experiments/eval/run_epic_acceptance.py

  Output: tmp/EPIC_ACCEPTANCE.md (report) + printed progress.

## Report location

  tmp/EPIC_ACCEPTANCE.md  -- deterministic ASCII; safe to commit after the run.

## Design decisions

- NO new statistical/scoring logic.  This file ONLY orchestrates the already-landed
  helpers from predictive_backtest.py, significance.py, nullrank_fill.py,
  sos_mu_prior.py.

- SURVIVES/NOISE verdict rule (AC2):
    SURVIVES = paired bootstrap 95% CI excludes 0 (ci_lo > 0) AND p < 0.05
    NOISE    = otherwise (CI straddles 0 or p >= 0.05)
  The rule is implemented in classify_verdict() -- a pure function, unit-tested in
  tests/test_epic_acceptance.py.

- Expectation check (AC5):
    The review expects EXACTLY {null_rank_fill_sos, sos_mu_prior, hierarchical} to SURVIVE.
    The runner checks this against the actual verdict table and flags any mismatch
    (extra survivor or expected survivor that reads NOISE) with a routing note to
    the graduation-gating follow-up.

- Determinism: report is ASCII, folds use fixed n_folds=5/purge_days=0 (matching
  the landed baseline convention).  bootstrap seed=20240611 (from significance.py).
"""
from __future__ import annotations

import json
import pathlib
import textwrap
from typing import Any, Callable, Dict, List, Optional

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent

# Pre-registration doc (written once before the lock-box is opened)
PREREGISTRATION_PATH = _REPO_ROOT / "tmp" / "EPIC_LOCKBOX_PREREGISTRATION.md"

# Report output
REPORT_PATH = _REPO_ROOT / "tmp" / "EPIC_ACCEPTANCE.md"

# Default CV scheme (must match the landed baseline convention)
DEFAULT_N_FOLDS = 5
DEFAULT_PURGE_DAYS = 0

# Alpha level
ALPHA = 0.05

# Candidate config hashes (used for lock-box key; only baseline has the production hash).
# Import the canonical CONFIG_HASH from predictive_backtest as the SINGLE
# source of truth rather than re-declaring the 64-char literal here (which could drift).
# This import is import-safe: predictive_backtest only pulls numpy/pandas/stdlib at
# module level; all DB access (psycopg2/duckdb) is lazy inside functions.
# Current live value: 550312aa (canonical_identity_2026_06); was 19daeebc before.
from experiments.eval.predictive_backtest import CONFIG_HASH as _BASELINE_CONFIG_HASH

# Scored cache default path (read-only; override via EVAL_SCORED_CACHE env var).
# Was hardcoded to a pre-monorepo experiment worktree that is not part of the
# monorepo layout; now resolved relative to _REPO_ROOT (cs-platform/ml) like
# PREREGISTRATION_PATH/REPORT_PATH above.
_SCORED_CACHE_DEFAULT = _REPO_ROOT / "tmp" / "scored_fullhistory_19daeebc.pkl"

# Expected survivors (from review: only these large movers should clear the noise floor)
_EXPECTED_SURVIVORS = {"null_rank_fill_sos", "sos_mu_prior", "hierarchical"}

# Cross-link to graduation gating epic task
_GRADUATION_GATING_CROSSLINK = "the graduation-gating task"

# Pre-registered candidate label (hard-coded here only as the INITIAL pre-reg default;
# after first write the runner reads from file)
_PREREG_CANDIDATE_LABEL = "null_rank_fill_sos"
_PREREG_DECISION_RULE = (
    "largest CV mean AUC mover across all reachable candidates; "
    "ties (if any) broken by smallest magnitude SoS coef"
)
_PREREG_THRESHOLD = "delta-AUC > 0 AND bootstrap p < 0.05 (alpha=0.05)"
_PREREG_HYPOTHESIS = (
    "null_rank_fill_sos should show delta-AUC > 0 vs baseline on the lock-box window, "
    "consistent with the CV mean delta-AUC of approximately +0.040 from the epic."
)

# ---------------------------------------------------------------------------
# MAJOR-5: Across-fold pooled CI helper (pure function, unit-tested)
# ---------------------------------------------------------------------------

def pooled_delta_ci(
    per_fold_deltas: "list[float]",
    alpha: float = ALPHA,
) -> "tuple[float, float, float, float]":
    """Compute the across-fold pooled delta-AUC CI via a one-sample t-interval.

    This is the conservative across-fold paired CI described in the design:
    "across-fold mean +/- SD is the conservative headline".  Given the per-fold
    paired delta-AUCs (candidate minus baseline on each fold's test set), this
    function fits a one-sample t-distribution against H0: mean_delta = 0 and
    returns (delta, ci_lo, ci_hi, p_value).

    This IS NOT new statistical scoring logic -- it is verdict aggregation for
    the acceptance report, summarising the across-fold distribution of deltas
    that evaluate_backtest already computed.  The per-fold paired significance
    (bootstrap/DeLong) is computed per-fold inside predictive_backtest.py; this
    function pools those deltas into a single headline CI for the verdict table.

    Algorithm:
        n = len(per_fold_deltas)
        delta = mean(per_fold_deltas)
        sd    = std(per_fold_deltas, ddof=1)
        se    = sd / sqrt(n)
        ci_lo = delta - t_{n-1, 1-alpha/2} * se
        ci_hi = delta + t_{n-1, 1-alpha/2} * se
        p     = two-sided one-sample t-test p-value

    Guard cases:
        n == 0  -> (nan, nan, nan, nan)
        n == 1  -> (delta, nan, nan, nan)  (can't compute interval with 1 sample)
        sd == 0 -> (delta, delta, delta, 0.0 if delta != 0 else 1.0)

    Parameters
    ----------
    per_fold_deltas : list of per-fold delta-AUC values (candidate - baseline).
    alpha : significance level (default 0.05).

    Returns
    -------
    (delta, ci_lo, ci_hi, p_value) -- all floats; NaN on degenerate inputs.
    """
    import math

    nan = float("nan")

    if len(per_fold_deltas) == 0:
        return (nan, nan, nan, nan)

    from scipy import stats as _scipy_stats

    n = len(per_fold_deltas)
    delta = sum(per_fold_deltas) / n

    if n == 1:
        return (delta, nan, nan, nan)

    # Sample SD (ddof=1)
    var = sum((x - delta) ** 2 for x in per_fold_deltas) / (n - 1)
    sd = math.sqrt(var) if var >= 0 else nan

    if math.isnan(sd):
        return (delta, nan, nan, nan)

    if sd == 0.0:
        # Degenerate: all folds identical delta
        p = 0.0 if delta != 0.0 else 1.0
        return (delta, delta, delta, p)

    se = sd / math.sqrt(n)
    t_crit = _scipy_stats.t.ppf(1.0 - alpha / 2.0, df=n - 1)
    ci_lo = delta - t_crit * se
    ci_hi = delta + t_crit * se

    # Two-sided one-sample t-test p-value
    t_stat = delta / se
    p_value = float(2.0 * _scipy_stats.t.sf(abs(t_stat), df=n - 1))

    return (delta, ci_lo, ci_hi, p_value)


# ---------------------------------------------------------------------------
# AC2: Verdict rule (pure function, unit-tested)
# ---------------------------------------------------------------------------

def classify_verdict(
    ci_lo: float,
    ci_hi: float,
    p_value: float,
    alpha: float = ALPHA,
) -> str:
    """Classify a candidate as SURVIVES, REGRESSION, or NOISE.

    Rule (AC2, NIT-2):
        SURVIVES   = CI excludes 0 from below (ci_lo > 0) AND p < alpha
        REGRESSION = CI excludes 0 from above (ci_hi < 0) AND p < alpha
                     (significantly worse -- not harmless noise)
        NOISE      = otherwise (CI straddles 0, or p >= alpha, or either is NaN)

    This is a pure function with no side effects.

    Parameters
    ----------
    ci_lo : float -- lower bound of the paired bootstrap 95% CI for delta-AUC.
    ci_hi : float -- upper bound (used only to validate CI is not degenerate).
    p_value : float -- paired bootstrap p-value (two-sided).
    alpha : float -- significance level (default 0.05).

    Returns
    -------
    "SURVIVES", "REGRESSION", or "NOISE"

    Examples (all tested in tests/test_epic_acceptance.py):
        classify_verdict(0.01, 0.08, 0.003)   -> "SURVIVES"
        classify_verdict(-0.005, 0.08, 0.120) -> "NOISE"      # CI straddles 0
        classify_verdict(0.01, 0.08, 0.060)   -> "NOISE"      # p >= alpha
        classify_verdict(0.0, 0.08, 0.001)    -> "NOISE"      # ci_lo == 0, not > 0
        classify_verdict(float("nan"), 0.08, 0.001) -> "NOISE" # NaN guard
        classify_verdict(-0.050, -0.005, 0.002) -> "REGRESSION" # significantly worse
    """
    import math

    if math.isnan(ci_lo) or math.isnan(ci_hi) or math.isnan(p_value):
        return "NOISE"
    if ci_lo > 0.0 and p_value < alpha:
        return "SURVIVES"
    if ci_hi < 0.0 and p_value < alpha:
        return "REGRESSION"
    return "NOISE"


# ---------------------------------------------------------------------------
# AC5: Expectation check (pure function, unit-tested)
# ---------------------------------------------------------------------------

def check_expectation(
    verdict_table: "Dict[str, str]",
    expected_survivors: "frozenset[str] | set[str] | None" = None,
    skipped_labels: "frozenset[str] | set[str] | None" = None,
) -> "Dict[str, Any]":
    """Check whether the actual verdicts match the review's expectation.

    The review expects EXACTLY the candidates in _EXPECTED_SURVIVORS to SURVIVE.

    SKIPPED candidates (those not in verdict_table because they were not run) are
    excluded from the expectation verdict -- a candidate that was never evaluated
    is NOT the same as a candidate that was evaluated and found to be NOISE.
    Skipped-but-expected candidates are rendered as PENDING, not expected_but_noise,
    and do NOT cause expectation_holds=False (MAJOR-6 fix).

    Parameters
    ----------
    verdict_table : dict mapping candidate label -> verdict string
        Only evaluated candidates; skipped ones must NOT be in this dict.
        Any label whose verdict is "SKIPPED" is also treated as not evaluated.
    expected_survivors : set of candidate labels expected to SURVIVE.
        Defaults to _EXPECTED_SURVIVORS.
    skipped_labels : optional explicit set of skipped labels. If None, inferred
        as the labels in expected_survivors that are absent from verdict_table
        (or present with verdict == "SKIPPED").

    Returns
    -------
    dict with keys:
        expectation_holds : bool -- True if, AMONG EVALUATED candidates, actual
                                    survivors == expected survivors (skipped
                                    expected candidates are excluded).
        actual_survivors  : list[str] -- candidates that actually SURVIVE.
        expected_survivors: list[str] -- the full expected set (including pending).
        expected_evaluated : list[str] -- expected set intersected with evaluated.
        unexpected_survivors : list[str] -- survived but not in expected set.
        expected_but_noise   : list[str] -- evaluated, expected to survive, but NOISE.
        pending_not_evaluated : list[str] -- expected but skipped/not run (PENDING).
        routing_note : str -- human-readable routing (empty if expectation holds).
    """
    if expected_survivors is None:
        expected_survivors = _EXPECTED_SURVIVORS

    expected = frozenset(expected_survivors)

    # Determine which labels were actually evaluated (exclude SKIPPED verdicts)
    evaluated_labels = frozenset(
        k for k, v in verdict_table.items() if v != "SKIPPED"
    )
    actual = frozenset(k for k, v in verdict_table.items() if v == "SURVIVES")

    # Candidates in expected but never evaluated (PENDING -- not a failure)
    if skipped_labels is not None:
        pending = frozenset(skipped_labels) & expected
    else:
        pending = expected - evaluated_labels

    # Judge only on the evaluated subset
    expected_evaluated = expected & evaluated_labels
    unexpected = sorted(actual - expected)
    missed = sorted(expected_evaluated - actual)  # evaluated, expected, but NOISE

    holds = (not unexpected) and (not missed)

    if holds:
        routing = ""
    else:
        parts = []
        if unexpected:
            parts.append(
                f"Unexpected survivors: {unexpected}. "
                f"Investigate whether these represent real signal or are noise-floor artifacts. "
                f"Route to {_GRADUATION_GATING_CROSSLINK} for graduation-gating assessment."
            )
        if missed:
            parts.append(
                f"Expected survivors that read NOISE (evaluated): {missed}. "
                f"These candidates were run but did not clear significance. "
                f"Re-examine the CV evidence vs lock-box. "
                f"Route to {_GRADUATION_GATING_CROSSLINK} for revised graduation recommendation."
            )
        routing = " ".join(parts)

    return {
        "expectation_holds": holds,
        "actual_survivors": sorted(actual),
        "expected_survivors": sorted(expected),
        "expected_evaluated": sorted(expected_evaluated),
        "unexpected_survivors": unexpected,
        "expected_but_noise": missed,
        "pending_not_evaluated": sorted(pending),
        "routing_note": routing,
    }


# ---------------------------------------------------------------------------
# AC3: Floor-not-beaten flag helper (pure function, unit-tested)
# ---------------------------------------------------------------------------

def flag_floor_failures(
    bracket: dict,
) -> "Dict[str, bool]":
    """Return per-candidate failed_to_beat_floor flags from a bracket summary dict.

    Parameters
    ----------
    bracket : output of compute_bracket_summary (has key 'candidates').

    Returns
    -------
    dict mapping candidate label -> bool (True = failed to beat floor).
    """
    candidates = bracket.get("candidates", {})
    return {
        name: bool(info.get("failed_to_beat_floor", False))
        for name, info in candidates.items()
    }


# ---------------------------------------------------------------------------
# Pre-registration document
# ---------------------------------------------------------------------------

def _write_preregistration(
    candidate_label: str = _PREREG_CANDIDATE_LABEL,
    decision_rule: str = _PREREG_DECISION_RULE,
    threshold: str = _PREREG_THRESHOLD,
    hypothesis: str = _PREREG_HYPOTHESIS,
    fold_scheme: str = "walkfwd_k5_p0d",
    baseline_cv_auc_note: str = "~0.566 (to be confirmed by overnight run)",
    candidate_cv_auc_note: str = "~0.6062, delta ~+0.040 (from epic review)",
) -> pathlib.Path:
    """Write the lock-box pre-registration document.

    Write-once: if the file already exists, this function returns immediately
    without modifying it (the pre-registration is immutable once written).

    Returns the path to the pre-registration file.
    """
    if PREREGISTRATION_PATH.exists():
        return PREREGISTRATION_PATH

    PREREGISTRATION_PATH.parent.mkdir(parents=True, exist_ok=True)
    content = f"""\
# Lock-Box Pre-Registration
# Epic Acceptance Run

> GOVERNANCE RULE: This document records the candidate-selection decision BEFORE
> the lock-box is opened.  Modifying it after evaluate_lockbox() is called
> violates the pre-registration discipline (A6).  The lock-box guard is write-once;
> re-opening the same candidate+window combination is logged as a protocol violation.
>
> Cross-link: {_GRADUATION_GATING_CROSSLINK} (graduation-gating evidence source).

---

## Candidate Information

- candidate_label: {candidate_label}
- how candidate was chosen: {decision_rule}

## Pre-Registration Date

- date: (populated at run time by the overnight script)
- registered_by: experiments/eval/run_epic_acceptance.py (automated)

## Lock-Box Window

- lockbox_start: computed by compute_lockbox_window from data_max (default fraction ~14%)
- data_max: (populated from actual data at run time)
- lockbox_days: 39 (default LOCKBOX_DAYS)
- approx_maps: ~1,480 (based on typical data density; confirmed at run time)

## Hypothesis

{hypothesis}

## Primary Metric

- metric: AUC on lock-box maps (map-outcome prediction)
- comparison: paired delta-AUC vs baseline (config_hash {_BASELINE_CONFIG_HASH[:8]}...)
- method: paired bootstrap CI + DeLong cross-check (CI, significance.py)

## CV Evidence (motivating candidate selection)

- fold_scheme: {fold_scheme}
- candidate CV AUC: {candidate_cv_auc_note}
- baseline CV AUC: {baseline_cv_auc_note}
- Reference: experiments/eval/RESULTS.md + tmp/EPIC_ACCEPTANCE.md (post-run)

## Decision Threshold

- threshold: {threshold}
- rationale: same alpha (0.05) used throughout; lock-box ~1,480 maps gives
             tighter paired CI than the CV folds; bootstrap is primary estimator
             (DeLong is cross-check only per significance.py design).

---

## Governance Rule (DO NOT EDIT)

> CV (A2) selects the candidate; the lock-box CONFIRMS; the lock-box is NOT
> used for tuning.
>
> The lock-box is opened exactly once per candidate+window combination
> (enforced by the write-once guard in evaluate_lockbox()).  Any attempt to
> re-open is flagged as a protocol violation (reopen_detected=True in the record).
>
> After evaluate_lockbox() returns, the overnight runner pastes the result into
> tmp/EPIC_ACCEPTANCE.md (lock-box section) and this document is signed off.

---

## Lock-Box Result (fill in AFTER running evaluate_lockbox)

- candidate_auc: (TBD -- populated by overnight run)
- delta_auc: (TBD)
- 95% CI: (TBD)
- p_value: (TBD)
- significance_label: (TBD)
- record_path: (TBD -- tmp/lockbox_records/<hash>__datamax<date>.json)
- timestamp: (TBD)

## Graduation Decision

- [ ] PASS -- delta-AUC > 0 AND p < 0.05; recommend promoting candidate to graduation
- [ ] FAIL -- does not meet threshold; do NOT promote; investigate CV/lockbox gap

Decision signed: (pending overnight run) on (TBD)
"""
    PREREGISTRATION_PATH.write_text(content, encoding="ascii", errors="replace")
    return PREREGISTRATION_PATH


def _read_prereg_candidate_label() -> str:
    """Read the pre-registered candidate label from the pre-registration doc.

    Parses the 'candidate_label:' line.  If the file does not exist or the line
    is not found, writes the file first and returns the default label.

    This is the mechanism that ensures the runner never hardcodes which candidate
    to lock-box -- it always reads the file.
    """
    if not PREREGISTRATION_PATH.exists():
        _write_preregistration()
    text = PREREGISTRATION_PATH.read_text(encoding="ascii", errors="replace")
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("- candidate_label:"):
            parts = stripped.split(":", 1)
            if len(parts) == 2:
                return parts[1].strip()
    # Fallback: write and return default
    return _PREREG_CANDIDATE_LABEL


# ---------------------------------------------------------------------------
# Scored-cache hash guard
# ---------------------------------------------------------------------------

def _assert_cache_hash_matches(
    scored_df: "Any",
    expected_hash: str,
    cache_path: "pathlib.Path | str",
) -> None:
    """Hard guard: reject a scored cache whose config_hash is not the live hash.

    The default scored cache on disk (scored_fullhistory_19daeebc.pkl) is pinned
    to the OLD pre-canonical-gold hash. Mixing it against the live 550312aa
    baseline would silently corrupt candidate delta-AUC. This guard fails loud
    and early so a future run cannot accidentally feed stale-hash scored
    data into a 550312aa comparison.

    Raises
    ------
    RuntimeError
        If the frame has no ``config_hash`` column, or any value differs from
        ``expected_hash`` (full 64-char value).
    """
    if not hasattr(scored_df, "columns") or "config_hash" not in getattr(scored_df, "columns", []):
        raise RuntimeError(
            f"[scored-cache guard] cache at {cache_path} has no 'config_hash' "
            f"column -- cannot verify it matches the live baseline "
            f"({expected_hash[:8]}...). Refusing to use it. Regenerate the scored "
            f"cache under config_hash {expected_hash[:8]}."
        )
    distinct = set(scored_df["config_hash"].dropna().unique().tolist())
    if distinct != {expected_hash}:
        sample = sorted(str(h)[:8] for h in distinct)[:5]
        raise RuntimeError(
            f"[scored-cache guard] cache at {cache_path} contains config_hash "
            f"value(s) {sample} but the live baseline is {expected_hash[:8]}... . "
            f"This is almost certainly the stale scored_fullhistory_19daeebc.pkl "
            f"(OLD hash). Loading it would silently mix hash regimes and corrupt "
            f"the candidate comparison. Regenerate the scored cache under "
            f"config_hash {expected_hash[:8]} before running this candidate."
        )


# ---------------------------------------------------------------------------
# Candidate loaders (import-safe; no DB at module load time)
#
# NOTE: _load_null_rank_fill_sos and _load_sos_mu_prior are PRESERVED here as a
# reference for the later wiring work, but their candidates are registered with
# reachable=False and loader=None in CANDIDATES (below), so the acceptance
# runner never calls them on the epic line. They import dep modules
# (experiments.scoring.nullrank_fill, experiments.weighting.sos_mu_prior) that
# do NOT exist on this branch or main; calling them would raise ImportError.
# ---------------------------------------------------------------------------

def _load_null_rank_fill_sos(history_df, duckdb_con) -> "pd.DataFrame":
    """Load weak null-rank fill (sentinel200) + SoS coef=2 injected_overall.

    Steps (reusing landed helpers; no new logic):
      1. Load scored cache (READ-ONLY, pickle) from EVAL_SCORED_CACHE env or default.
      2. compute_fill_values -> select sentinel200 fill value.
      3. apply_null_rank_fill(df, fill_value) -> filled frame.
         Signature: apply_null_rank_fill(scored_df, fill_value) -- 2 params.
      4. rescore_filled_cache -> rescored overall with missingness-preserved encoding.
      5. run_engine -> per-(player,component,match) rated frame.
      6. apply_sos_mu_prior(rated, df_filled, coef=2) -> injected_overall.
         (fill_apply_sos internally builds opp_rank_df and computes sos_factors;
          we do NOT recompute them here -- that was dead code, removed by NIT-1.)

    All imports are local (no DB at import time of this module).
    """
    import os
    import pickle

    from experiments.eval.predictive_backtest import CONFIG_HASH
    from experiments.scoring.nullrank_fill import (
        compute_fill_values,
        apply_null_rank_fill,
        rescore_filled_cache,
        run_engine,
        apply_sos_mu_prior as fill_apply_sos,
    )

    cache_path = pathlib.Path(
        os.environ.get("EVAL_SCORED_CACHE", str(_SCORED_CACHE_DEFAULT))
    )
    print(f"  [null_rank_fill_sos] Loading scored cache: {cache_path}")
    with open(cache_path, "rb") as fh:
        original_scored_df = pickle.load(fh)

    # The default scored cache on disk is
    # scored_fullhistory_19daeebc.pkl -- the OLD (pre-canonical-gold) hash.
    # Loading old-hash scored data and comparing it against the live 550312aa
    # baseline would silently mix two incompatible hash regimes and corrupt the
    # candidate's delta-AUC. Reject any cache whose config_hash is not uniformly
    # the live CONFIG_HASH (550312aa). A later run must regenerate the cache under the
    # live hash before this loader can be made reachable again.
    _assert_cache_hash_matches(original_scored_df, CONFIG_HASH, cache_path)

    fill_values = compute_fill_values(original_scored_df)
    sentinel200_fill = fill_values["sentinel200"]

    # MAJOR-1 fix: apply_null_rank_fill(scored_df, fill_value) -- 2 params only.
    # Matched against nullrank_fill.py:253: def apply_null_rank_fill(scored_df, fill_value)
    df_filled = apply_null_rank_fill(original_scored_df, sentinel200_fill)
    rescored = rescore_filled_cache(df_filled, verbose=False)
    rated = run_engine(rescored)

    # NIT-1: fill_apply_sos internally recomputes opp_rank_df and sos_factors;
    # calling build_filled_opp_rank_df + compute_sos_factors here was dead code.
    injected_overall = fill_apply_sos(rated, df_filled, coef=2)
    return injected_overall


def _load_sos_mu_prior(history_df, duckdb_con) -> "pd.DataFrame":
    """Load SoS mu prior coef=2 injected_overall.

    Steps (reusing landed helpers):
      1. Extract baseline overall rows from history_df (component='overall').
      2. load_opponent_rank_per_player_match() -- reads a PICKLE (no DB).
         Signature: load_opponent_rank_per_player_match(cache_path=SCORED_CACHE_PATH)
         Matched against sos_mu_prior.py:142: def load_opponent_rank_per_player_match(
             cache_path: pathlib.Path = SCORED_CACHE_PATH) -> pd.DataFrame
         The fn does pd.read_pickle(cache_path); it does NOT use a duckdb_con.
         Call with no args to use the default SCORED_CACHE_PATH.
      3. compute_sos_factors -> sos_df.
      4. apply_sos_mu_prior(baseline_overall, sos_df, coef=2) -> injected_overall.
    """
    import os
    import pickle

    from experiments.eval.predictive_backtest import CONFIG_HASH
    from experiments.weighting.sos_mu_prior import (
        load_opponent_rank_per_player_match,
        compute_sos_factors,
        apply_sos_mu_prior as sos_apply,
    )

    # sos_mu_prior derives opponent ranks from the same
    # scored cache. Verify the cache config_hash is the live 550312aa BEFORE using
    # it, so a stale 19daeebc cache cannot silently corrupt this candidate.
    cache_path = pathlib.Path(
        os.environ.get("EVAL_SCORED_CACHE", str(_SCORED_CACHE_DEFAULT))
    )
    with open(cache_path, "rb") as fh:
        _scored_for_guard = pickle.load(fh)
    _assert_cache_hash_matches(_scored_for_guard, CONFIG_HASH, cache_path)

    # Extract overall rows from history (the same history evaluate_backtest loads)
    baseline_overall = history_df[history_df["component"] == "overall"].copy()

    # MAJOR-2 fix: call with no arg (uses default SCORED_CACHE_PATH pickle).
    # The duckdb_con arg was wrong -- this fn reads a pickle, not a DB.
    opp_rank_df = load_opponent_rank_per_player_match()
    sos_df, _, _ = compute_sos_factors(opp_rank_df)

    injected_overall = sos_apply(baseline_overall, sos_df, coef=2)
    return injected_overall


# ---------------------------------------------------------------------------
# Candidate registry (configurable; define CANDIDATES here)
# ---------------------------------------------------------------------------

CANDIDATES: "List[Dict[str, Any]]" = [
    {
        "label": "baseline",
        "reachable": True,
        "loader": None,           # None = no injection; evaluate_backtest uses view-based overall
        "loader_note": "Baseline uses the view-based overall component (config_hash 550312aa, "
                       "canonical_identity_2026_06). Becomes live after tonight's re-publish. "
                       "No injected_overall needed.",
        "config_hash": _BASELINE_CONFIG_HASH,
        "is_baseline": True,
    },
    {
        # NOT reachable on the epic line. The loader _load_null_rank_fill_sos
        # imports experiments.scoring.nullrank_fill, which does NOT exist on this
        # branch or main (it lives only in the null-rank-fill experiment branch). Leaving this
        # candidate reachable=True would hard-fail the acceptance run with
        # ImportError. Wiring it functionally is separate work: it requires
        # (a) experiments/scoring/nullrank_fill.py ported onto the epic line, and
        # (b) a scored cache REGENERATED under the live 550312aa hash (the only
        # scored cache on disk is scored_fullhistory_19daeebc.pkl -- the OLD hash).
        # The loader is preserved (reference for a later run) but is NOT registered as a
        # runnable loader while the candidate is unreachable.
        "label": "null_rank_fill_sos",
        "reachable": False,
        "loader": None,
        "loader_note": "NOT reachable on the epic line. The null_rank_fill_sos loader "
                       "imports experiments.scoring.nullrank_fill, which is absent on this "
                       "branch and on main. Making it functional is separate work: it needs "
                       "(a) experiments/scoring/nullrank_fill.py ported here, and "
                       "(b) a scored cache regenerated under the live 550312aa hash (the only "
                       "on-disk cache is scored_fullhistory_19daeebc.pkl -- the OLD hash, which "
                       "the load guard now rejects). Do NOT pull those deps forward.",
        "config_hash": _BASELINE_CONFIG_HASH,  # same production hash; candidate shifts mu only
        "is_baseline": False,
    },
    {
        # NOT reachable on the epic line. The loader _load_sos_mu_prior
        # imports experiments.weighting.sos_mu_prior, which does NOT exist on this
        # branch or main. Same rationale as null_rank_fill_sos -- wiring it is separate work.
        "label": "sos_mu_prior",
        "reachable": False,
        "loader": None,
        "loader_note": "NOT reachable on the epic line. The sos_mu_prior loader "
                       "imports experiments.weighting.sos_mu_prior, which is absent on this "
                       "branch and on main. Making it functional is separate work: it needs "
                       "experiments/weighting/sos_mu_prior.py ported here plus a 550312aa-"
                       "regenerated scored cache. Do NOT pull those deps forward.",
        "config_hash": _BASELINE_CONFIG_HASH,
        "is_baseline": False,
    },
    {
        "label": "hierarchical",
        "reachable": False,
        "loader": None,
        "loader_note": (
            "Hierarchical model lives on its own experiment branch. "
            "To include it in the acceptance run: "
            "(a) Checkout that branch; run the engine; pickle the injected_overall frame "
            "(schema: player_steam_id, match_id, match_datetime, mu, sigma, dashboard_rating, "
            "dashboard_uncertainty, history_depth, is_provisional, config_hash) "
            "to <worktree>/tmp/hierarchical_injected_overall.pkl and copy to this worktree. "
            "(b) Pass the pickle path via --hierarchical-pkl <path> to run_epic_acceptance "
            "OR call run_epic_acceptance(extra_candidate_pkls={'hierarchical': '<path>'}) directly."
        ),
        "config_hash": None,  # unknown until branch is checked out
        "is_baseline": False,
    },
]


# ---------------------------------------------------------------------------
# Report writer (idempotent, deterministic, ASCII-only)
# ---------------------------------------------------------------------------

def _fmt_float(x: "float | None", digits: int = 4) -> str:
    """Format a float for the report.  None -> 'N/A'.  ASCII only."""
    if x is None:
        return "N/A"
    try:
        if x != x:  # NaN test (float('nan') != float('nan'))
            return "NaN"
        return f"{x:.{digits}f}"
    except (TypeError, ValueError):
        return str(x)


def _fmt_ci(lo: "float | None", hi: "float | None") -> str:
    """Format a CI pair.  ASCII only, no brackets => use [ ]."""
    return f"[{_fmt_float(lo)}, {_fmt_float(hi)}]"


def write_report(
    results: "Dict[str, Any]",
    report_path: "pathlib.Path | None" = None,
) -> pathlib.Path:
    """Write the acceptance report to tmp/EPIC_ACCEPTANCE.md.

    Idempotent: overwrites on each call (so re-running the overnight script
    refreshes the report).  Deterministic given the same results dict.
    ASCII-only (no Unicode, no emojis).

    Parameters
    ----------
    results : dict with keys (see run_epic_acceptance for the schema):
        fold_scheme : str
        n_folds : int
        purge_days : float
        prereg_candidate : str
        prereg_decision_rule : str
        prereg_threshold : str
        candidate_rows : list[dict]  -- per-candidate result rows
        bracket : dict               -- from compute_bracket_summary
        bracket_floor_auc : float
        bracket_ceiling_auc : float
        lockbox_result : dict | None -- from evaluate_lockbox (None if not run)
        expectation_check : dict     -- from check_expectation
        run_date : str               -- ISO date when the run executed (or 'pending')

    report_path : pathlib.Path | None
        Override the output path.  Defaults to REPORT_PATH.

    Returns
    -------
    pathlib.Path -- the written report file path.
    """
    if report_path is None:
        report_path = REPORT_PATH

    report_path.parent.mkdir(parents=True, exist_ok=True)

    # Pull values from results dict (all with safe defaults)
    fold_scheme  = results.get("fold_scheme", "walkfwd_k5_p0d")
    n_folds      = results.get("n_folds", DEFAULT_N_FOLDS)
    purge_days   = results.get("purge_days", DEFAULT_PURGE_DAYS)
    prereg_cand  = results.get("prereg_candidate", _PREREG_CANDIDATE_LABEL)
    prereg_rule  = results.get("prereg_decision_rule", _PREREG_DECISION_RULE)
    prereg_thr   = results.get("prereg_threshold", _PREREG_THRESHOLD)
    run_date     = results.get("run_date", "pending")
    cand_rows    = results.get("candidate_rows", [])
    bracket      = results.get("bracket", {})
    floor_auc    = results.get("bracket_floor_auc")
    ceiling_auc  = results.get("bracket_ceiling_auc")
    floor_std    = results.get("bracket_floor_auc_std")
    ceiling_std  = results.get("bracket_ceiling_auc_std")
    lb_result    = results.get("lockbox_result")
    exp_check    = results.get("expectation_check", {})

    # ---- build the report string (ASCII only) ---------------------------------
    lines = []
    lines.append("=" * 78)
    lines.append("  EPIC ACCEPTANCE REPORT")
    lines.append(f"  Run date: {run_date}")
    lines.append("=" * 78)
    lines.append("")

    # Header section
    lines.append("## FOLD SCHEME")
    lines.append(f"  scheme        : {fold_scheme}")
    lines.append(f"  n_folds       : {n_folds}")
    lines.append(f"  purge_days    : {purge_days}")
    lines.append("")

    lines.append("## PRE-REGISTERED CANDIDATE")
    lines.append(f"  candidate     : {prereg_cand}")
    lines.append(f"  decision rule : {prereg_rule}")
    lines.append(f"  threshold     : {prereg_thr}")
    lines.append(f"  pre-reg doc   : {PREREGISTRATION_PATH}")
    lines.append("")

    # Floor / ceiling bracket
    lines.append("## FLOOR / CEILING BRACKET (A3)")
    floor_str = _fmt_float(floor_auc) + (
        f" +/- {_fmt_float(floor_std)}" if floor_std is not None else ""
    )
    ceiling_str = _fmt_float(ceiling_auc) + (
        f" +/- {_fmt_float(ceiling_std)}" if ceiling_std is not None else ""
    )
    gap = bracket.get("gap")
    ceiling_at_or_below = bracket.get("ceiling_at_or_below_floor", False)
    lines.append(f"  floor AUC     : {floor_str}  (HLTV rank-diff only)")
    lines.append(f"  ceiling AUC   : {ceiling_str}  (GBDT on full A5 features)")
    lines.append(f"  gap           : {_fmt_float(gap, 4)}")
    if ceiling_at_or_below:
        lines.append("  WARNING: ceiling_auc <= floor_auc -- gap_fraction undefined.")
        lines.append("  MAJOR FINDING: route for follow-up investigation.")
    lines.append("")

    # Per-candidate result table
    lines.append("## CANDIDATE RESULTS TABLE (A1+A2+A3+A4+A6 + correctness)")
    header = (
        f"  {'Candidate':<18} {'Status':<8} {'CV AUC':<12} {'Delta':<10} "
        f"{'95% CI':<22} {'p':<8} {'Floor Beat':<11} {'Gap%':<8} {'Verdict'}"
    )
    lines.append(header)
    lines.append("  " + "-" * 110)

    for row in cand_rows:
        label   = row.get("label", "?")
        status  = row.get("status", "?")    # "evaluated" | "skipped"
        cv_auc  = row.get("cv_auc")
        delta   = row.get("delta_auc")
        ci_lo   = row.get("ci_lo")
        ci_hi   = row.get("ci_hi")
        p_val   = row.get("p_value")
        verdict = row.get("verdict", "N/A")
        gap_frac = row.get("gap_fraction")
        failed  = row.get("failed_to_beat_floor", False)
        floor_flag = "NO (*)" if failed else ("YES" if not row.get("skipped") else "N/A")

        if status == "skipped":
            lines.append(
                f"  {label:<18} {'SKIPPED':<8} {'N/A':<12} {'N/A':<10} "
                f"{'N/A':<22} {'N/A':<8} {'N/A':<11} {'N/A':<8} N/A"
            )
        else:
            gap_pct = (
                f"{gap_frac*100:.1f}%" if gap_frac is not None and gap_frac == gap_frac
                else "NaN"
            )
            lines.append(
                f"  {label:<18} {'eval':<8} {_fmt_float(cv_auc):<12} "
                f"{_fmt_float(delta, 4):<10} "
                f"{_fmt_ci(ci_lo, ci_hi):<22} {_fmt_float(p_val, 4):<8} "
                f"{floor_flag:<11} {gap_pct:<8} {verdict}"
            )

    lines.append("")
    lines.append("  (*) Floor-not-beaten: MAJOR FINDING -- rating adds no value over")
    lines.append("      HLTV rank. Investigate before any graduation decision.")
    lines.append("")

    # Skipped candidates + reachability notes
    skipped = [r for r in cand_rows if r.get("status") == "skipped"]
    if skipped:
        lines.append("## SKIPPED CANDIDATES (not reachable from this branch)")
        for row in skipped:
            lines.append(f"  {row['label']}:")
            note = row.get("skip_note", "no loader available")
            for sub in textwrap.wrap(note, width=72):
                lines.append(f"    {sub}")
        lines.append("")

    # Lock-box section (A4 / A6)
    lines.append("## LOCK-BOX CONFIRMATION (A6)")
    if lb_result is None:
        lines.append("  Status: NOT RUN (pending overnight batch or pre-reg candidate not evaluated)")
    else:
        reopen = lb_result.get("reopen_detected", False)
        if reopen:
            lines.append("  WARNING: lock-box was already opened for this candidate+window.")
            lines.append("  The cached record is returned (write-once guard enforced).")
        lb_cand_auc = lb_result.get("candidate_auc") or lb_result.get("auc_cand")
        lb_delta    = lb_result.get("delta_auc")
        lb_ci_lo    = lb_result.get("ci_lo")
        lb_ci_hi    = lb_result.get("ci_hi")
        lb_p        = lb_result.get("p_value")
        lb_sig      = lb_result.get("significance_label", "N/A")
        lb_path     = lb_result.get("record_path", "N/A")
        lb_ts       = lb_result.get("timestamp", "N/A")
        lines.append(f"  pre-registered candidate : {prereg_cand}")
        lines.append(f"  lock-box AUC             : {_fmt_float(lb_cand_auc)}")
        lines.append(f"  delta-AUC vs baseline    : {_fmt_float(lb_delta, 4)}")
        lines.append(f"  95% CI                   : {_fmt_ci(lb_ci_lo, lb_ci_hi)}")
        lines.append(f"  p-value                  : {_fmt_float(lb_p, 4)}")
        lines.append(f"  significance             : {lb_sig}")
        lines.append(f"  record_path              : {lb_path}")
        lines.append(f"  timestamp                : {lb_ts}")

        # Graduation decision line (read threshold from pre-reg)
        if lb_delta is not None and lb_p is not None:
            verdict_lb = classify_verdict(
                ci_lo=lb_ci_lo if lb_ci_lo is not None else float("nan"),
                ci_hi=lb_ci_hi if lb_ci_hi is not None else float("nan"),
                p_value=lb_p,
            )
            lines.append(f"  lock-box verdict         : {verdict_lb}")
            if verdict_lb == "SURVIVES":
                lines.append("  Graduation: PASS -- recommend promoting to graduation.")
            else:
                lines.append("  Graduation: FAIL -- does not meet threshold. Do not promote.")
                lines.append(f"  Route: {_GRADUATION_GATING_CROSSLINK} for revised recommendation.")
    lines.append("")

    # Expectation check (AC5)
    lines.append("## EXPECTATION CHECK (AC5)")
    lines.append(f"  Review expectation: ONLY {sorted(_EXPECTED_SURVIVORS)} should SURVIVE.")
    holds = exp_check.get("expectation_holds", None)
    actual_surv = exp_check.get("actual_survivors", [])
    pending_not_eval = exp_check.get("pending_not_evaluated", [])
    lines.append(f"  Actual survivors  : {actual_surv}")
    if pending_not_eval:
        lines.append(f"  PENDING (not evaluated): {pending_not_eval}")
        lines.append(
            f"  -> Supply via --hierarchical-pkl or defer to {_GRADUATION_GATING_CROSSLINK}."
        )
    if holds is True:
        lines.append("  Result: EXPECTATION HOLDS -- matches review prediction.")
    elif holds is False:
        lines.append("  Result: EXPECTATION MISMATCH -- see routing note below.")
        routing = exp_check.get("routing_note", "")
        if routing:
            for sub in textwrap.wrap(routing, width=74):
                lines.append(f"  {sub}")
        unexp = exp_check.get("unexpected_survivors", [])
        missed = exp_check.get("expected_but_noise", [])
        if unexp:
            lines.append(f"  Unexpected survivors : {unexp}")
            lines.append(f"  -> Route to {_GRADUATION_GATING_CROSSLINK}: assess whether these represent")
            lines.append(f"     real signal or a noise-floor artifact.")
        if missed:
            lines.append(f"  Expected but NOISE (evaluated): {missed}")
            lines.append(f"  -> Route to {_GRADUATION_GATING_CROSSLINK}: revised graduation recommendation.")
    else:
        lines.append("  Result: PENDING (run has not completed yet).")
    lines.append("")

    # Sane ordering check
    lines.append("## SANE ORDERING CHECK")
    baseline_row = next((r for r in cand_rows if r.get("label") == "baseline"), None)
    baseline_auc = baseline_row["cv_auc"] if baseline_row else None
    if floor_auc is not None and ceiling_auc is not None and baseline_auc is not None:
        order_ok = (floor_auc < baseline_auc) and (baseline_auc <= ceiling_auc)
        lines.append(f"  floor ({_fmt_float(floor_auc)}) < baseline ({_fmt_float(baseline_auc)}) <= ceiling ({_fmt_float(ceiling_auc)}): {'OK' if order_ok else 'VIOLATION'}")
        if not order_ok:
            lines.append("  MAJOR FINDING: expected ordering violated.")
            if floor_auc >= baseline_auc:
                lines.append("  floor >= baseline: rating adds nothing over HLTV rank.")
            if baseline_auc > ceiling_auc:
                lines.append("  baseline > ceiling: GBDT ceiling is below the rating (data issue).")
            lines.append(f"  Route to {_GRADUATION_GATING_CROSSLINK} before any graduation decision.")
    else:
        lines.append("  Ordering check: PENDING (not all values available yet).")
    lines.append("")

    # Cross-link
    lines.append("## CROSS-LINKS")
    lines.append(f"  {_GRADUATION_GATING_CROSSLINK} -- synthesis + graduation recommendation (epic acceptance).")
    lines.append(f"  Pre-registration doc: {PREREGISTRATION_PATH}")
    lines.append(f"  Backtest review: {_REPO_ROOT / 'tmp' / 'BACKTEST_REVIEW_2026-06-11.md'}")
    lines.append("")
    lines.append("=" * 78)
    lines.append("  END OF EPIC ACCEPTANCE REPORT")
    lines.append("=" * 78)

    text = "\n".join(lines)
    # Enforce ASCII-only (replace any non-ASCII characters)
    text_ascii = text.encode("ascii", errors="replace").decode("ascii")
    report_path.write_text(text_ascii, encoding="ascii")
    return report_path


# ---------------------------------------------------------------------------
# Main acceptance runner
# ---------------------------------------------------------------------------

def run_epic_acceptance(
    n_folds: int = DEFAULT_N_FOLDS,
    purge_days: float = DEFAULT_PURGE_DAYS,
    candidates: "Optional[List[Dict[str, Any]]]" = None,
    extra_candidate_pkls: "Optional[Dict[str, str]]" = None,
    verbose: bool = True,
    report_path: "Optional[pathlib.Path]" = None,
) -> dict:
    """Run the full epic acceptance suite and write the report.

    This is the SINGLE committed overnight entry point for the epic acceptance run.
    It orchestrates evaluate_backtest, run_bracket_comparison, evaluate_lockbox,
    check_expectation, and write_report -- no new statistical logic.

    Parameters
    ----------
    n_folds : int
        Number of CV folds (default 5, matching the landed baseline convention).
    purge_days : float
        Purge gap in days between train and test windows (default 0).
    candidates : list of candidate dicts, optional
        Defaults to the module-level CANDIDATES list.  Pass a custom list to
        override (e.g. for testing or to add extra candidates).
    extra_candidate_pkls : dict, optional
        Mapping of candidate label -> path to a pre-scored injected_overall pickle.
        Use this to supply non-reachable candidates (e.g. hierarchical):
            {"hierarchical": "/path/to/hierarchical_injected_overall.pkl"}
        The pickle must contain a DataFrame with the injected_overall schema.
    verbose : bool
        Print progress to stdout (default True).
    report_path : pathlib.Path, optional
        Override the report output path (default: tmp/EPIC_ACCEPTANCE.md).

    Returns
    -------
    dict with all acceptance results (see write_report for schema).
    """
    import datetime
    import pickle

    # -- Local imports (all DB-touching imports are LOCAL to avoid import-time DB hits)
    from experiments.eval.predictive_backtest import (
        evaluate_backtest,
        load_history,
        run_bracket_comparison,
        build_map_outcome_features,
        build_floor_rank_diff,
        evaluate_lockbox,
        compute_lockbox_window,
    )
    from experiments.eval.baseline_manifest import register_baseline_result
    from player_strength_rating.duckdb_access import connect as duckdb_connect

    if candidates is None:
        candidates = CANDIDATES

    fold_scheme = f"walkfwd_k{n_folds}_p{int(purge_days)}d"
    run_date = datetime.date.today().isoformat()

    # -- Step 0: Write pre-registration doc (once; idempotent) ----------------
    if verbose:
        print("Writing pre-registration doc (if absent)...")
    _write_preregistration()
    prereg_label = _read_prereg_candidate_label()
    if verbose:
        print(f"Pre-registered candidate: {prereg_label}")

    # -- Step 1: Load shared history + open DuckDB connection -----------------
    if verbose:
        print("Loading history (cs_platform + DuckDB gold)...")
    history = load_history()
    duckdb_con = duckdb_connect()

    # -- Step 2: Resolve extra_candidate_pkls (non-reachable pre-scored frames) -
    extra_frames: "Dict[str, Any]" = {}
    if extra_candidate_pkls:
        for lbl, pkl_path in extra_candidate_pkls.items():
            if verbose:
                print(f"Loading pre-scored frame for '{lbl}' from {pkl_path}...")
            with open(pkl_path, "rb") as fh:
                extra_frames[lbl] = pickle.load(fh)

    # -- Step 3: Run baseline (persist_as_baseline=True) ----------------------
    if verbose:
        print(f"\nStep 1/4: Running BASELINE (n_folds={n_folds}, persist=True)...")
    baseline_result = evaluate_backtest(
        history=history,
        duckdb_con=duckdb_con,
        n_folds=n_folds,
        purge_days=purge_days,
        run_significance=True,
        persist_as_baseline=True,
        verbose=verbose,
    )
    baseline_auc = baseline_result["auc"]
    # Register in manifest (so callers have a SSOT)
    register_baseline_result(
        config_hash=_BASELINE_CONFIG_HASH,
        fold_scheme=fold_scheme,
        auc=baseline_auc,
        n=baseline_result.get("test_maps"),
        overwrite=True,
    )
    if verbose:
        print(f"Baseline CV AUC: {baseline_auc:.4f}")

    # -- Step 4: Run each candidate -------------------------------------------
    if verbose:
        print(f"\nStep 2/4: Running candidates...")
    candidate_rows: "List[Dict[str, Any]]" = []

    # Baseline row
    cv_res = baseline_result.get("cv_results", {})
    candidate_rows.append({
        "label": "baseline",
        "status": "evaluated",
        "cv_auc": baseline_auc,
        "cv_auc_std": cv_res.get("auc_std"),
        "delta_auc": 0.0,
        "ci_lo": 0.0,
        "ci_hi": 0.0,
        "p_value": 1.0,
        "verdict": "BASELINE",
        "gap_fraction": None,
        "failed_to_beat_floor": False,
        "skipped": False,
    })

    cand_aucs_for_bracket: "Dict[str, float]" = {"baseline": baseline_auc}

    # Candidate runs
    for cand in candidates:
        lbl = cand["label"]
        if lbl == "baseline":
            continue  # already handled

        is_reachable = cand.get("reachable", False)
        # Check if extra_frames supplies this non-reachable candidate
        if not is_reachable and lbl in extra_frames:
            is_reachable = True
            cand = {**cand, "loader": lambda h, c, _frame=extra_frames[lbl]: _frame}

        if not is_reachable:
            candidate_rows.append({
                "label": lbl,
                "status": "skipped",
                "skip_note": cand.get("loader_note", "no loader available"),
                "cv_auc": None,
                "delta_auc": None,
                "ci_lo": None,
                "ci_hi": None,
                "p_value": None,
                "verdict": "SKIPPED",
                "gap_fraction": None,
                "failed_to_beat_floor": False,
                "skipped": True,
            })
            if verbose:
                print(f"SKIPPED '{lbl}' (not reachable from this branch).")
            continue

        if verbose:
            print(f"Running candidate '{lbl}'...")

        loader = cand.get("loader")
        injected = None
        if loader is not None:
            injected = loader(history, duckdb_con)

        cand_result = evaluate_backtest(
            history=history,
            duckdb_con=duckdb_con,
            candidate_label=lbl,
            injected_overall=injected,
            n_folds=n_folds,
            purge_days=purge_days,
            run_significance=True,
            persist_as_baseline=False,
            verbose=verbose,
        )

        cand_cv_auc = cand_result["auc"]
        cand_aucs_for_bracket[lbl] = cand_cv_auc
        cand_cv_res = cand_result.get("cv_results", {})

        # MAJOR-5 fix: extract significance from the pooled CV result.
        # In CV mode (n_folds=5), significance_pooled has keys:
        #   delta_auc_mean, delta_auc_sd, delta_auc_per_fold (list),
        #   delta_auc_weighted_mean, bootstrap_p_per_fold (list),
        #   delong_p_per_fold (list), per_fold_significant (list).
        # There is NO "summary" sub-dict and NO scalar ci_lo/ci_hi/p_value.
        # We compute the across-fold pooled CI via pooled_delta_ci() -- a
        # one-sample t-interval on the per-fold deltas.
        sig_pooled = cand_cv_res.get("significance_pooled") or {}
        per_fold_deltas = sig_pooled.get("delta_auc_per_fold") or []
        delta_mean = sig_pooled.get("delta_auc_mean")

        if per_fold_deltas:
            _delta, ci_lo, ci_hi, p_val = pooled_delta_ci(per_fold_deltas, alpha=ALPHA)
            delta = delta_mean  # use the pre-computed mean (consistent with backtest display)
        else:
            # No per-fold data available (significance not run or all folds skipped)
            delta = delta_mean
            ci_lo = None
            ci_hi = None
            p_val = None

        verdict = classify_verdict(
            ci_lo=ci_lo if ci_lo is not None else float("nan"),
            ci_hi=ci_hi if ci_hi is not None else float("nan"),
            p_value=p_val if p_val is not None else float("nan"),
        )

        candidate_rows.append({
            "label": lbl,
            "status": "evaluated",
            "cv_auc": cand_cv_auc,
            "cv_auc_std": cand_cv_res.get("auc_std"),
            "delta_auc": delta,
            "ci_lo": ci_lo,
            "ci_hi": ci_hi,
            "p_value": p_val,
            "verdict": verdict,
            "gap_fraction": None,  # filled in after bracket
            "failed_to_beat_floor": False,  # filled in after bracket
            "skipped": False,
        })

        if verbose:
            print(f"'{lbl}': CV AUC={cand_cv_auc:.4f}  delta={delta}  verdict={verdict}")

    # -- Step 5: Floor + ceiling brackets -------------------------------------
    if verbose:
        print(f"\nStep 3/4: Running floor + ceiling brackets...")

    # Rebuild map_features for bracket (needs rank_diff column; uses baseline history)
    from experiments.eval.predictive_backtest import (
        compute_asof_ratings,
        build_map_outcome_features,
        load_map_outcomes,
        load_player_map_membership,
        load_team_rankings,   # MAJOR-4 fix: fn is load_team_rankings, not load_rankings
        build_floor_rank_diff,
    )

    # MAJOR-4 fix: matched against predictive_backtest.py:472:
    #   def load_team_rankings(duckdb_con) -> pd.DataFrame
    asof_overall = compute_asof_ratings(history)
    player_map = load_player_map_membership(duckdb_con)
    map_outcomes = load_map_outcomes(duckdb_con)
    rankings_df = load_team_rankings(duckdb_con)
    map_features = build_map_outcome_features(asof_overall, player_map, map_outcomes)
    map_features = build_floor_rank_diff(map_features, rankings_df)

    bracket_result = run_bracket_comparison(
        map_features=map_features,
        n_folds=n_folds,
        purge_days=purge_days,
        verbose=verbose,
        candidate_aucs=cand_aucs_for_bracket,
    )

    floor_cv    = bracket_result["floor_cv"]
    ceiling_cv  = bracket_result["ceiling_cv"]
    bracket     = bracket_result["bracket"]

    floor_auc      = floor_cv["auc_mean"]
    ceiling_auc    = ceiling_cv["auc_mean"]
    floor_auc_std  = floor_cv.get("auc_std")
    ceiling_auc_std = ceiling_cv.get("auc_std")

    # Fill gap_fraction + floor_flag back into candidate_rows
    per_cand_bracket = bracket.get("candidates", {})
    for row in candidate_rows:
        lbl = row["label"]
        if lbl in per_cand_bracket:
            row["gap_fraction"] = per_cand_bracket[lbl].get("gap_fraction")
            row["failed_to_beat_floor"] = per_cand_bracket[lbl].get("failed_to_beat_floor", False)

    # -- Step 6: Lock-box (pre-registered candidate only) ---------------------
    if verbose:
        print(f"\nStep 4/4: Running lock-box for pre-registered candidate '{prereg_label}'...")

    lockbox_result = None
    # Find the map_features for the pre-registered candidate's injected frame
    # (lock-box uses map_features built from the candidate's injected_overall if available)
    prereg_row = next((r for r in candidate_rows if r["label"] == prereg_label), None)
    if prereg_row is None or prereg_row.get("status") == "skipped":
        if verbose:
            print(f"Pre-registered candidate '{prereg_label}' was SKIPPED -- lock-box NOT run.")
    else:
        # Build map_features with the candidate's injected_overall for the lock-box.
        # MAJOR-3 fix: compute_asof_ratings(history) takes ONE arg -- no injected_overall
        # kwarg.  The canonical injection pattern (predictive_backtest.py ~3125-3145) is:
        #   (a) remove 'overall' rows from view-based history
        #   (b) stamp inj["component"] = "overall" + validate required columns
        #   (c) concat into history_for_asof
        #   (d) call compute_asof_ratings(history_for_asof)
        # Matched against predictive_backtest.py:493:
        #   def compute_asof_ratings(history: pd.DataFrame) -> pd.DataFrame
        prereg_cand_cfg = next((c for c in candidates if c["label"] == prereg_label), None)
        if prereg_cand_cfg is not None and prereg_cand_cfg.get("loader") is not None:
            import pandas as _pd_lockbox
            inj = prereg_cand_cfg["loader"](history, duckdb_con)
            # Replicate the splice from evaluate_backtest (predictive_backtest.py:3125-3145)
            history_for_asof = history[history["component"] != "overall"].copy()
            inj_stamped = inj.copy()
            inj_stamped["component"] = "overall"
            for _col in ["mu", "sigma", "dashboard_rating", "dashboard_uncertainty",
                         "history_depth", "is_provisional"]:
                if _col not in inj_stamped.columns:
                    raise ValueError(
                        f"[lockbox] injected_overall is missing required column '{_col}'"
                    )
            inj_stamped["match_id"] = inj_stamped["match_id"].astype(str)
            inj_stamped["player_steam_id"] = inj_stamped["player_steam_id"].astype(str)
            import pandas as _pd_lb
            inj_stamped["match_datetime"] = _pd_lb.to_datetime(
                inj_stamped["match_datetime"], utc=True
            )
            history_for_asof = _pd_lb.concat(
                [history_for_asof, inj_stamped], ignore_index=True
            )
            asof_cand = compute_asof_ratings(history_for_asof)
            mf_cand = build_map_outcome_features(asof_cand, player_map, map_outcomes)
            mf_cand = build_floor_rank_diff(mf_cand, rankings_df)
        else:
            mf_cand = map_features  # baseline: use baseline map_features

        lockbox_result = evaluate_lockbox(
            map_features=mf_cand,
            candidate_config_hash=_BASELINE_CONFIG_HASH,
            verbose=verbose,
        )
        if verbose:
            print(f"Lock-box done: delta={lockbox_result.get('delta_auc')}  "
                  f"reopen={lockbox_result.get('reopen_detected', False)}")

    # -- Step 7: Expectation check ------------------------------------------------
    # MAJOR-6 fix: exclude SKIPPED candidates from the expectation verdict.
    # A skipped candidate was never evaluated; treating it as "expected but NOISE"
    # causes a false expectation failure and a wrong exit(1).
    verdict_table = {
        r["label"]: r["verdict"]
        for r in candidate_rows
        if r.get("status") == "evaluated" and r["label"] != "baseline"
    }
    skipped_in_run = frozenset(
        r["label"] for r in candidate_rows if r.get("status") == "skipped"
    )
    expectation_check = check_expectation(verdict_table, skipped_labels=skipped_in_run)

    # -- Step 8: Assemble results dict -----------------------------------------
    results = {
        "fold_scheme": fold_scheme,
        "n_folds": n_folds,
        "purge_days": purge_days,
        "prereg_candidate": prereg_label,
        "prereg_decision_rule": _PREREG_DECISION_RULE,
        "prereg_threshold": _PREREG_THRESHOLD,
        "candidate_rows": candidate_rows,
        "bracket": bracket,
        "bracket_floor_auc": floor_auc,
        "bracket_floor_auc_std": floor_auc_std,
        "bracket_ceiling_auc": ceiling_auc,
        "bracket_ceiling_auc_std": ceiling_auc_std,
        "lockbox_result": lockbox_result,
        "expectation_check": expectation_check,
        "run_date": run_date,
        "baseline_result": baseline_result,
    }

    # -- Step 9: Write report --------------------------------------------------
    if verbose:
        print(f"\nWriting report to {report_path or REPORT_PATH}...")
    written = write_report(results, report_path=report_path)
    if verbose:
        print(f"Report written: {written}")
        print(f"Expectation holds: {expectation_check['expectation_holds']}")
        print("Acceptance run complete.")

    return results


# ---------------------------------------------------------------------------
# CLI entry point (overnight batch)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse
    import sys

    parser = argparse.ArgumentParser(
        description="Epic acceptance runner. "
                    "Runs the full CV + brackets + lock-box acceptance suite. "
                    "Requires DB access (cs_platform :5433, DuckDB gold :8088). "
                    "DO NOT run during the build/test phase."
    )
    parser.add_argument(
        "--n-folds", type=int, default=DEFAULT_N_FOLDS,
        help=f"Number of CV folds (default {DEFAULT_N_FOLDS}).",
    )
    parser.add_argument(
        "--purge-days", type=float, default=DEFAULT_PURGE_DAYS,
        help=f"Purge gap in days (default {DEFAULT_PURGE_DAYS}).",
    )
    parser.add_argument(
        "--hierarchical-pkl", type=str, default=None,
        help="Path to a pre-scored injected_overall pickle for the hierarchical candidate.",
    )
    parser.add_argument(
        "--report-path", type=str, default=None,
        help="Override the report output path.",
    )
    args = parser.parse_args()

    extra_pkls: "Optional[Dict[str, str]]" = None
    if args.hierarchical_pkl:
        extra_pkls = {"hierarchical": args.hierarchical_pkl}

    rpt_path = pathlib.Path(args.report_path) if args.report_path else None

    results = run_epic_acceptance(
        n_folds=args.n_folds,
        purge_days=args.purge_days,
        extra_candidate_pkls=extra_pkls,
        verbose=True,
        report_path=rpt_path,
    )

    exp_check = results.get("expectation_check", {})
    if not exp_check.get("expectation_holds", False):
        print(
            "\nWARNING: expectation mismatch -- see report for routing. "
            f"Route to {_GRADUATION_GATING_CROSSLINK}.",
            file=sys.stderr,
        )
        sys.exit(1)

    sys.exit(0)
