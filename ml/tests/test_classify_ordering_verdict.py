"""
Characterization test for the verdict-classification logic duplicated
inline in experiments/eval/validate_ordering_hltv3.py (finding #4: the same
branch logic is written twice -- long-form report string at :601-617 and
short-form console string at :828-841).

This file has TWO jobs:

1. GOLDEN-STRING CHARACTERIZATION (must PASS now, not xfail).
   The `_long_form_verdict` / `_short_form_verdict` helpers below are
   byte-identical copies of the inline branch blocks at validate_ordering_hltv3.py
   :601-617 and :828-841 respectively (same string literals, same threshold
   constants, same branch order).  They were executed once over the boundary
   grid below to MATERIALIZE the `LONG_FORM_GOLDEN` / `SHORT_FORM_GOLDEN`
   dictionaries programmatically (via a throwaway harness script run under
   python) -- the goldens are pasted verbatim stdout from
   that run, not hand-transcribed. See the module docstring end for the exact
   harness. Re-running that harness must reproduce these dicts byte-for-byte.

2. STRICT-XFAIL FORWARD GATE for task 2.2 (must XFAIL now).
   `classify_ordering_verdict()` -- the future category classifier that will
   replace the inline duplicated logic -- does not exist yet.  The forward-gate
   test below imports it and asserts it reproduces the same 7-category verdict
   over the same boundary grid.  It is authored under
   `@pytest.mark.xfail(strict=True)` so today it reports "xfailed" (expected),
   and the moment task 2.2 lands it flips to a hard XPASS failure -- 2.2 must
   remove the marker as part of its own acceptance criteria.

Boundary grid coverage (AC2): NaN, negative Spearman, spearman_r at
0.15/0.149, retro_auc at 0.52/0.519, circularity-flag true, the
`>=0.30 & >=0.53` PASS corner, and the CONDITIONAL else -- for BOTH the
long-form (interpolated f-string) and short-form (static literal) branches.

No live DB: this module never imports anything that opens a connection.
"""

from __future__ import annotations

from pathlib import Path
import sys

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# ---------------------------------------------------------------------------
# Byte-identical copies of the inline branch blocks in validate_ordering_hltv3.py
# ---------------------------------------------------------------------------


def _long_form_verdict(spearman_r, retro_auc, sort_auc, retro):
    """Copied verbatim from validate_ordering_hltv3.py write_report(), :601-617.

    Variable names (spearman_r, retro_auc, sort_auc, retro) match source.
    """
    if np.isnan(spearman_r) or np.isnan(retro_auc):
        verdict = "INCOMPLETE -- one or more metrics could not be computed (see errors above)"
    elif spearman_r < 0:
        verdict = "FAIL -- Spearman(mu, HLTV 3.0) is NEGATIVE; rating ordering is INVERTED vs external truth"
    elif spearman_r < 0.15:
        verdict = "WEAK -- Spearman rho < 0.15; ordering has low convergent validity with HLTV 3.0"
    elif retro_auc < 0.52:
        verdict = "WEAK -- Retrodictive AUC < 0.52; as-of mu adds minimal next-match predictive signal"
    elif sort_auc.get("circularity_flagged") or retro.get("circularity_flagged"):
        verdict = "SUSPICIOUS -- AUC >= 0.90 circularity flag triggered; investigate label independence"
    elif spearman_r >= 0.30 and retro_auc >= 0.53:
        verdict = "PASS -- rating ordering tracks external truth (positive Spearman + retrodictive signal)"
    else:
        verdict = (
            f"CONDITIONAL PASS -- Spearman rho={spearman_r:.3f} (moderate), "
            f"retrodictive AUC={retro_auc:.4f} (above noise floor)"
        )
    return verdict


def _short_form_verdict(sp_r, retro_auc_cv, sort_auc, retro):
    """Copied verbatim from validate_ordering_hltv3.py main(), :828-841.

    Variable names (sp_r, retro_auc_cv, sort_auc, retro) match source.
    """
    if np.isnan(sp_r) or np.isnan(retro_auc_cv):
        verdict = "INCOMPLETE"
    elif sp_r < 0:
        verdict = "FAIL (inverted ordering)"
    elif sp_r < 0.15:
        verdict = "WEAK (low convergent validity)"
    elif retro_auc_cv < 0.52:
        verdict = "WEAK (low retrodictive signal)"
    elif sort_auc.get("circularity_flagged") or retro.get("circularity_flagged"):
        verdict = "SUSPICIOUS (circularity flag)"
    elif sp_r >= 0.30 and retro_auc_cv >= 0.53:
        verdict = "PASS"
    else:
        verdict = "CONDITIONAL PASS"
    return verdict


# ---------------------------------------------------------------------------
# Boundary grid: (case_id, spearman_r, retro_auc, sort_circ, retro_circ, category)
#
# `category` is one of the 7 categories the future classify_ordering_verdict()
# will return: INCOMPLETE | FAIL | WEAK_CONVERGENT | WEAK_RETRO | SUSPICIOUS |
# PASS | CONDITIONAL.
# ---------------------------------------------------------------------------

BOUNDARY_CASES = [
    ("nan_spearman", float("nan"), 0.55, False, False, "INCOMPLETE"),
    ("nan_retro", 0.50, float("nan"), False, False, "INCOMPLETE"),
    ("negative_spearman", -0.10, 0.55, False, False, "FAIL"),
    ("spearman_0149", 0.149, 0.55, False, False, "WEAK_CONVERGENT"),
    ("spearman_015_boundary_not_weak", 0.15, 0.60, False, False, "CONDITIONAL"),
    ("retro_0519", 0.50, 0.519, False, False, "WEAK_RETRO"),
    ("retro_052_boundary_not_weak", 0.50, 0.52, False, False, "CONDITIONAL"),
    ("circularity_sort_flag", 0.50, 0.60, True, False, "SUSPICIOUS"),
    ("circularity_retro_flag", 0.50, 0.60, False, True, "SUSPICIOUS"),
    ("pass_corner_exact", 0.30, 0.53, False, False, "PASS"),
    ("pass_corner_below_spearman", 0.299, 0.53, False, False, "CONDITIONAL"),
    ("pass_corner_below_retro", 0.30, 0.529, False, False, "CONDITIONAL"),
    ("conditional_else", 0.20, 0.55, False, False, "CONDITIONAL"),
]

# ---------------------------------------------------------------------------
# GOLDENS -- materialized by executing the harness above (byte-identical to
# source) over BOUNDARY_CASES via:
#
#   python capture_goldens.py
#
# and pasting the printed dict literals verbatim (NOT hand-typed strings).
# ---------------------------------------------------------------------------

LONG_FORM_GOLDEN = {
    "nan_spearman": "INCOMPLETE -- one or more metrics could not be computed (see errors above)",
    "nan_retro": "INCOMPLETE -- one or more metrics could not be computed (see errors above)",
    "negative_spearman": "FAIL -- Spearman(mu, HLTV 3.0) is NEGATIVE; rating ordering is INVERTED vs external truth",
    "spearman_0149": "WEAK -- Spearman rho < 0.15; ordering has low convergent validity with HLTV 3.0",
    "spearman_015_boundary_not_weak": "CONDITIONAL PASS -- Spearman rho=0.150 (moderate), retrodictive AUC=0.6000 (above noise floor)",
    "retro_0519": "WEAK -- Retrodictive AUC < 0.52; as-of mu adds minimal next-match predictive signal",
    "retro_052_boundary_not_weak": "CONDITIONAL PASS -- Spearman rho=0.500 (moderate), retrodictive AUC=0.5200 (above noise floor)",
    "circularity_sort_flag": "SUSPICIOUS -- AUC >= 0.90 circularity flag triggered; investigate label independence",
    "circularity_retro_flag": "SUSPICIOUS -- AUC >= 0.90 circularity flag triggered; investigate label independence",
    "pass_corner_exact": "PASS -- rating ordering tracks external truth (positive Spearman + retrodictive signal)",
    "pass_corner_below_spearman": "CONDITIONAL PASS -- Spearman rho=0.299 (moderate), retrodictive AUC=0.5300 (above noise floor)",
    "pass_corner_below_retro": "CONDITIONAL PASS -- Spearman rho=0.300 (moderate), retrodictive AUC=0.5290 (above noise floor)",
    "conditional_else": "CONDITIONAL PASS -- Spearman rho=0.200 (moderate), retrodictive AUC=0.5500 (above noise floor)",
}

SHORT_FORM_GOLDEN = {
    "nan_spearman": "INCOMPLETE",
    "nan_retro": "INCOMPLETE",
    "negative_spearman": "FAIL (inverted ordering)",
    "spearman_0149": "WEAK (low convergent validity)",
    "spearman_015_boundary_not_weak": "CONDITIONAL PASS",
    "retro_0519": "WEAK (low retrodictive signal)",
    "retro_052_boundary_not_weak": "CONDITIONAL PASS",
    "circularity_sort_flag": "SUSPICIOUS (circularity flag)",
    "circularity_retro_flag": "SUSPICIOUS (circularity flag)",
    "pass_corner_exact": "PASS",
    "pass_corner_below_spearman": "CONDITIONAL PASS",
    "pass_corner_below_retro": "CONDITIONAL PASS",
    "conditional_else": "CONDITIONAL PASS",
}


@pytest.mark.parametrize(
    "case_id,spearman_r,retro_auc,sort_circ,retro_circ,category",
    BOUNDARY_CASES,
    ids=[c[0] for c in BOUNDARY_CASES],
)
def test_long_form_verdict_golden(case_id, spearman_r, retro_auc, sort_circ, retro_circ, category):
    """Pins the CURRENT long-form report-string output (:601-617) at every
    branch/threshold boundary against a materialized golden."""
    sort_auc = {"circularity_flagged": sort_circ}
    retro = {"circularity_flagged": retro_circ}
    result = _long_form_verdict(spearman_r, retro_auc, sort_auc, retro)
    assert result == LONG_FORM_GOLDEN[case_id]


@pytest.mark.parametrize(
    "case_id,spearman_r,retro_auc,sort_circ,retro_circ,category",
    BOUNDARY_CASES,
    ids=[c[0] for c in BOUNDARY_CASES],
)
def test_short_form_verdict_golden(case_id, spearman_r, retro_auc, sort_circ, retro_circ, category):
    """Pins the CURRENT short-form console-string output (:828-841) at every
    branch/threshold boundary against a materialized golden."""
    sort_auc = {"circularity_flagged": sort_circ}
    retro = {"circularity_flagged": retro_circ}
    result = _short_form_verdict(spearman_r, retro_auc, sort_auc, retro)
    assert result == SHORT_FORM_GOLDEN[case_id]


def test_classifier_module_exists():
    """Landed: classify_ordering_verdict() and both formatters now
    exist in validate_ordering_hltv3.py (the inline duplication is extracted).

    This flipped from the `test_classifier_module_does_not_exist_yet`
    scope guard when task 2.2 added the real API.
    """
    from experiments.eval import validate_ordering_hltv3 as m

    assert hasattr(m, "classify_ordering_verdict")
    assert hasattr(m, "format_report_verdict")
    assert hasattr(m, "SHORT_FORM_VERDICT_STRINGS")


@pytest.mark.parametrize(
    "case_id,spearman_r,retro_auc,sort_circ,retro_circ,category",
    BOUNDARY_CASES,
    ids=[c[0] for c in BOUNDARY_CASES],
)
def test_future_classify_ordering_verdict_matches_goldens(
    case_id, spearman_r, retro_auc, sort_circ, retro_circ, category
):
    """Forward gate: classify_ordering_verdict() must return
    the same 7-category classification (INCOMPLETE | FAIL | WEAK_CONVERGENT |
    WEAK_RETRO | SUSPICIOUS | PASS | CONDITIONAL) as the boundary grid implies,
    for every case in BOUNDARY_CASES; AND the two real formatters must
    reproduce the byte-identical LONG_FORM_GOLDEN / SHORT_FORM_GOLDEN strings.
    """
    from experiments.eval.validate_ordering_hltv3 import (
        SHORT_FORM_VERDICT_STRINGS,
        classify_ordering_verdict,
        format_report_verdict,
    )

    circularity_flagged = sort_circ or retro_circ
    # (a) classifier returns the correct category
    result = classify_ordering_verdict(
        spearman_r=spearman_r,
        retro_auc=retro_auc,
        circularity_flagged=circularity_flagged,
    )
    assert result == category

    # (b) both real formatters reproduce the exact golden strings
    assert format_report_verdict(result, spearman_r, retro_auc) == LONG_FORM_GOLDEN[case_id]
    assert SHORT_FORM_VERDICT_STRINGS[result] == SHORT_FORM_GOLDEN[case_id]
