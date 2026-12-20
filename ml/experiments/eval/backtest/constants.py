"""
experiments/eval/backtest/constants.py
=======================================
Shared constants for the predictive-backtest harness: the live canonical
config_hash, the feature-set labels used by cv/models/report, and the
multi-feature column list shared by models.py and floor_ceiling.py.

Extracted verbatim from experiments/eval/predictive_backtest.py as part of
the module split (see plan-07 2.3).  The public facade at
experiments/eval/predictive_backtest.py re-exports every name below;
downstream code should keep importing from predictive_backtest, not here,
unless it lives inside the backtest/ package itself.
"""
from __future__ import annotations

# Live canonical baseline: config_hash 550312aa, which includes
# gold_schema_version="canonical_identity_2026_06" in the config payload.
# This is the SINGLE SOURCE OF TRUTH for the harness config_hash -- the epic
# acceptance runner imports it (do not re-declare the literal elsewhere).
# History note: superseded the pre-canonical-gold hash.
CONFIG_HASH = "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"


CONFIG_HASH_SHORT = CONFIG_HASH[:8]


COMPONENT_WEIGHTS = {
    "combat": 0.50,
    "opening": 0.20,
    "trading": 0.15,
    "utility": 0.05,
    "clutch": 0.10,
    # sniping excluded
}


# ---------------------------------------------------------------------------
# A5 feature-set constants -- defined early so evaluate_walkforward_cv
# can reference them as default parameter values.
# ---------------------------------------------------------------------------

#: Feature set "single": control arm -- plain mean-mu diff only (AC5).
#: Numerically equivalent (<=1e-14) to the earlier mean-mu baseline; used for
#: 1-feature comparison arm.  Note: rating_diff is produced by the apply-based
#: _team_agg helper (which calls numpy mu.mean()), which may differ from a
#: direct .agg("mean") reduction by at most 1e-14 due to floating-point
#: reduction order -- a difference that is invisible in practice and well within
#: sklearn's floating-point noise floor.
FEATURE_SET_SINGLE = "single"


#: Feature set "multi": A5 multi-feature set (AC3).
#: precision-weighted mu diff + mu spread/max/min + sigma uncertainty + Elo/BT score.
FEATURE_SET_MULTI = "multi"


#: Feature columns for the multi-feature set (AC3).
#: Caller must ensure map_features has these columns (build_map_outcome_features does).
_MULTI_FEATURE_COLS = [
    "pw_rating_diff",          # precision-weighted mean diff (AC1)
    "team_mu_spread",          # intra-team spread diff
    "team_mu_max_diff",        # carry structure
    "team_mu_min_diff",        # floor structure
    "sigma_uncertainty_diff",  # sigma-aware uncertainty
    "elo_bt_expected_score",   # Elo/BT expected score (AC2)
]
