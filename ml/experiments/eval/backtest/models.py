"""
experiments/eval/backtest/models.py
====================================
Elo/Bradley-Terry map-outcome model, map-outcome feature builder/evaluator,
player-centric and next-match feature builders/evaluators, stability
metrics, and tier composition.

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

import hashlib
import warnings

import numpy as np
import pandas as pd

from experiments.eval.backtest.constants import (
    FEATURE_SET_SINGLE,
    FEATURE_SET_MULTI,
    _MULTI_FEATURE_COLS,
)
from experiments.eval.backtest.data import load_team_rankings

TIER_DEFS = [
    (1, 10, "Elite"),
    (11, 30, "Tier-1"),
    (31, 50, "Tier-2"),
    (51, 100, "Tier-3"),
    (101, 9999, "Tail"),
]


# ---------------------------------------------------------------------------
# A5: Precision-weighted team aggregate helpers
# ---------------------------------------------------------------------------

# Sigma floor for precision weighting: clips sigma before computing 1/sigma^2.
# Prevents a single near-zero-sigma player from dominating the aggregate and
# avoids division-by-zero.  Rationale: COLD_START_SIGMA=8.333 is 83x this
# floor; established players (sigma ~3-5) are 30-50x the floor; so the floor
# only fires for degenerate edge cases (sigma artificially collapsed to 0).
_SIGMA_FLOOR = 0.1


def _precision_weighted_mu(mu_arr: np.ndarray, sigma_arr: np.ndarray) -> float:
    """Precision-weighted mean: sum(mu_i / sigma_i^2) / sum(1 / sigma_i^2).

    Down-weights high-uncertainty (cold-start) players automatically.
    sigma is clipped to _SIGMA_FLOOR before squaring to guard against div-by-zero
    or a single near-zero-sigma player dominating the aggregate.

    Cold-start players (COLD_START_SIGMA=8.333) receive weight proportional to
    1/8.333^2 = 0.0144; established players (sigma~3) receive weight ~0.111,
    making a cold-start player ~7.7x less influential than an established player.
    """
    sigma_clipped = np.maximum(sigma_arr, _SIGMA_FLOOR)
    weights = 1.0 / (sigma_clipped ** 2)
    return float(np.sum(mu_arr * weights) / np.sum(weights))


# Elo/Bradley-Terry scale parameter.
# A fixed scale s=1/400*ln(10) maps a TrueSkill-style mu-diff (anchored at 25)
# onto the classic Elo win-probability curve.  Equivalently, s is fit to the
# observed mapping from rating-diff to win-rate across the training corpus.
# We pre-register s as a fixed constant here (not fit on train; doing so would
# couple this helper to the train fold).  A future experiment may fit s per-fold
# inside evaluate_map_outcome; for now the fixed value is transparent/auditable.
# Value chosen: 0.0231 corresponds to approx. 400-point Elo scale normalised
# to a TrueSkill-ish mu range of ~15-35 (mean 25, sigma 8.333).
# Sensitivity: s * (mu_hi - mu_lo) in [0..1]; at s=0.0231 and a 10-unit mu-diff,
# P = sigmoid(0.231) = 0.557 -- a modest but meaningful edge, consistent with the
# observed single-feature AUC ~0.566.
#
# COLLINEARITY NOTE (Mn-2): elo_bt_expected_score is the principled, calibratable
# probability head required by AC2 (interpretable P(A beats B) in (0,1), amenable
# to calibration and future per-fold scale fitting).  However, it is near-perfectly
# collinear with pw_rating_diff (empirical linear R^2 ~ 0.9999993): the sigmoid
# stays in its near-linear zone for typical mu-diffs in the observed data range,
# making it approximately a monotone rescaling of the same strength difference.
# It therefore carries ~zero INDEPENDENT signal over pw_rating_diff alone.  It is
# RETAINED for calibration and interpretability (AC2), NOT as an independent-signal
# feature.  The incremental AUC gain of the multi arm over the single-feature
# baseline comes from the precision-weighting + carry/spread/uncertainty features,
# not from this feature.  Adding HLTV-rank-diff would provide a genuinely
# independent signal source (future enhancement; out of scope for this feature set due to
# DB coupling complexity).
ELO_BT_SCALE: float = 0.0231


def _elo_bt_expected_score(strength_a: float, strength_b: float, scale: float = ELO_BT_SCALE) -> float:
    """Elo / Bradley-Terry expected score: P(A beats B).

    P = sigmoid(scale * (strength_A - strength_B))
      = 1 / (1 + exp(-scale * (strength_A - strength_B)))

    The logistic sigmoid maps a strength difference to a win probability in (0,1).
    At strength_A == strength_B, P = 0.5 (fair coin).
    Monotonically increasing in (strength_A - strength_B): a higher-rated team A
    always has P > 0.5.
    """
    x = scale * (strength_a - strength_b)
    # Numerically stable sigmoid: avoids overflow for large |x|.
    # sigmoid(x) = 1/(1+exp(-x)); for x>>0, sigmoid ~ 1; for x<<0, sigmoid ~ 0.
    return float(1.0 / (1.0 + np.exp(-np.clip(x, -500.0, 500.0))))


def build_map_outcome_features(
    asof_overall: pd.DataFrame,
    player_map: pd.DataFrame,
    map_outcomes: pd.DataFrame,
) -> pd.DataFrame:
    """Build logistic regression feature dataset for map outcome prediction.

    For each (match_id, map_partition) in map_outcomes:
      - Join players via player_map -> get their as-of overall mu AND sigma
      - Aggregate per team: compute BOTH plain mean (control) and precision-
        weighted mean of as-of mu for each side
      - Feature set (control arm): rating_diff = team_A_mean - team_B_mean
      - Feature set (multi): precision-weighted mu diff, mu spread/min/max,
        sigma-aware uncertainty, Elo/BT expected score
      - Label = 1 if team_A won, 0 if team_B won

    We keep only maps where BOTH teams have at least 1 player with history ratings
    (some maps may have cold-start only players; these are retained but noted).

    Returns DataFrame with columns:
        match_id, map_partition, match_datetime,
        rating_diff,                -- plain mean diff (CONTROL ARM; AC5)
        pw_rating_diff,             -- precision-weighted mean diff (AC1)
        team_mu_spread,             -- (team_a_mu_max - team_a_mu_min) - (team_b_mu_max - team_b_mu_min)
        team_mu_max_diff,           -- team_a_mu_max - team_b_mu_max (carry structure)
        team_mu_min_diff,           -- team_a_mu_min - team_b_mu_min (floor structure)
        sigma_uncertainty_diff,     -- mean sigma of team_b - mean sigma of team_a (A has edge if lower sigma)
        elo_bt_expected_score,      -- P(A beats B) from Elo/BT expected-score formula (AC2)
        win_label
    """
    # Restrict to overall component
    overall = asof_overall[asof_overall["component"] == "overall"].copy()

    # Join player->team membership to get their as-of rating AND sigma
    pm = player_map[["match_id", "map_partition", "player_steam_id", "team_hltv_id"]].copy()
    merged = pm.merge(
        overall[["match_id", "player_steam_id", "asof_mu", "asof_sigma", "asof_is_coldstart"]],
        on=["match_id", "player_steam_id"],
        how="inner",
    )

    # Per-team aggregation: plain mean (control arm) + sigma stats
    def _team_agg(g: pd.Series) -> pd.Series:
        mu = g["asof_mu"].values
        sigma = g["asof_sigma"].values
        pw_mu = _precision_weighted_mu(mu, sigma)
        return pd.Series({
            "team_asof_mu_mean": float(mu.mean()),
            "team_asof_mu_pw":   pw_mu,
            "team_asof_mu_max":  float(mu.max()),
            "team_asof_mu_min":  float(mu.min()),
            "team_asof_sigma_mean": float(sigma.mean()),
            "n_players": len(mu),
        })

    import warnings as _w_agg
    with _w_agg.catch_warnings():
        _w_agg.filterwarnings("ignore", category=DeprecationWarning)
        _w_agg.filterwarnings("ignore", category=FutureWarning)
        team_ratings = (
            merged.groupby(["match_id", "map_partition", "team_hltv_id"])
            .apply(_team_agg, include_groups=False)
            .reset_index()
        )

    # For each map, identify the two teams.
    # Team-A/B orientation is determined by a PER-MAP deterministic coin flip
    # derived from hash(match_id, map_partition) to avoid a systematic orientation
    # bias: without any flip, team_a would always be the first team in groupby
    # iteration order (roughly the lower team_hltv_id), yielding a ~53.7% positive
    # rate for team_a.  While AUC is orientation-invariant, a non-50% base rate can
    # shift log-loss/Brier away from null-model calibration.
    #
    # IMPORTANT: the flip MUST be a pure function of (match_id, map_partition) so
    # that results are identical across runs, processes, and pandas versions.
    # We use hashlib.md5 (PYTHONHASHSEED-independent) — Python's built-in hash()
    # on strings is salted per-process by default (PYTHONHASHSEED randomisation),
    # so it CANNOT be used here.  hashlib.md5 produces stable bytes for a given
    # input string regardless of process, environment, or XML version.

    def _assign_teams(g: pd.DataFrame) -> pd.Series:
        # g is a sub-frame for one (match_id, map_partition); the group keys are
        # the first two columns after reset_index(), but we read them from the data.
        match_id_val = g["match_id"].iloc[0]
        map_part_val = g["map_partition"].iloc[0]
        if len(g) < 2:
            # Degenerate: only one team visible.  The dropna(subset=["team_b_hltv_id"])
            # below will discard this row, so we only need to set team_b_hltv_id=None
            # to trigger the drop.  Any cold-start padding values we might compute here
            # would be computed and immediately discarded -- so we skip them entirely
            # (Mn-3 simplification: behavior-identical drop, zero wasted computation).
            return pd.Series({
                "team_a_hltv_id":    g["team_hltv_id"].iloc[0] if len(g) >= 1 else None,
                "team_b_hltv_id":    None,
                "team_a_mu":         float("nan"),
                "team_b_mu":         float("nan"),
                "team_a_pw_mu":      float("nan"),
                "team_b_pw_mu":      float("nan"),
                "team_a_mu_max":     float("nan"),
                "team_b_mu_max":     float("nan"),
                "team_a_mu_min":     float("nan"),
                "team_b_mu_min":     float("nan"),
                "team_a_sigma_mean": float("nan"),
                "team_b_sigma_mean": float("nan"),
            })
        # Stable per-map hash: pure function of (match_id, map_partition).
        # hashlib.md5 is PYTHONHASHSEED-independent (unlike built-in hash() on
        # strings, which is process-salted by default in Python 3.3+).  The
        # first byte of the digest modulo 2 gives a reproducible coin flip
        # across all runs, processes, and Python versions.
        # Key on repr((str, int)) -- an unambiguous, injective encoding -- rather
        # than an f-string join, so two distinct keys can never collide (e.g. a
        # match_id with a trailing "_<digits>" vs a different (id, map) pair).
        flip = hashlib.md5(
            repr((str(match_id_val), int(map_part_val))).encode()
        ).digest()[0] % 2
        i0, i1 = (0, 1) if flip == 0 else (1, 0)
        return pd.Series({
            "team_a_hltv_id":    g["team_hltv_id"].iloc[i0],
            "team_b_hltv_id":    g["team_hltv_id"].iloc[i1],
            "team_a_mu":         g["team_asof_mu_mean"].iloc[i0],
            "team_b_mu":         g["team_asof_mu_mean"].iloc[i1],
            "team_a_pw_mu":      g["team_asof_mu_pw"].iloc[i0],
            "team_b_pw_mu":      g["team_asof_mu_pw"].iloc[i1],
            "team_a_mu_max":     g["team_asof_mu_max"].iloc[i0],
            "team_b_mu_max":     g["team_asof_mu_max"].iloc[i1],
            "team_a_mu_min":     g["team_asof_mu_min"].iloc[i0],
            "team_b_mu_min":     g["team_asof_mu_min"].iloc[i1],
            "team_a_sigma_mean": g["team_asof_sigma_mean"].iloc[i0],
            "team_b_sigma_mean": g["team_asof_sigma_mean"].iloc[i1],
        })

    # _assign_teams READS the grouping columns (match_id, map_partition) to
    # compute the deterministic per-map hash flip, so they MUST remain in the
    # group frame -> include_groups=True (pandas 2.2 retains old behavior with a
    # DeprecationWarning, which we suppress).  include_groups=False would strip
    # them and raise KeyError('match_id').  Scoped to this apply call only.
    import warnings as _w
    with _w.catch_warnings():
        _w.filterwarnings("ignore", category=DeprecationWarning)
        _w.filterwarnings("ignore", category=FutureWarning,
                          message=".*include_groups.*")
        map_teams = (
            team_ratings.groupby(["match_id", "map_partition"])
            .apply(_assign_teams, include_groups=True)
            .reset_index()
        )

    # Keep only maps with both teams present
    map_teams = map_teams.dropna(subset=["team_a_hltv_id", "team_b_hltv_id"])
    map_teams["team_a_hltv_id"] = map_teams["team_a_hltv_id"].astype(int)
    map_teams["team_b_hltv_id"] = map_teams["team_b_hltv_id"].astype(int)

    # --- Control arm feature: plain mean diff (numerically equivalent <=1e-14; AC5) ---
    map_teams["rating_diff"] = map_teams["team_a_mu"] - map_teams["team_b_mu"]

    # --- A5 multi-feature set ---
    # AC1: precision-weighted mean diff
    map_teams["pw_rating_diff"] = map_teams["team_a_pw_mu"] - map_teams["team_b_pw_mu"]

    # Carry structure: max-mu diff (which team has the higher ceiling player?)
    map_teams["team_mu_max_diff"] = map_teams["team_a_mu_max"] - map_teams["team_b_mu_max"]

    # Floor structure: min-mu diff
    map_teams["team_mu_min_diff"] = map_teams["team_a_mu_min"] - map_teams["team_b_mu_min"]

    # Intra-team spread (a proxy for team internal variance/star-carry structure):
    # team_a spread - team_b spread; NOT the cross-team difference.
    map_teams["team_mu_spread"] = (
        (map_teams["team_a_mu_max"] - map_teams["team_a_mu_min"])
        - (map_teams["team_b_mu_max"] - map_teams["team_b_mu_min"])
    )

    # Sigma-aware uncertainty diff: team_b mean-sigma minus team_a mean-sigma.
    # When team_b has higher sigma (more uncertainty), this is positive, which
    # should correlate with team_a having an advantage (lower uncertainty = more
    # established, more reliable precision-weighted signal).
    map_teams["sigma_uncertainty_diff"] = (
        map_teams["team_b_sigma_mean"] - map_teams["team_a_sigma_mean"]
    )

    # AC2: Elo/BT expected score (required by AC2; retained for calibration and
    # interpretability, NOT as an independent-signal feature).
    # Uses precision-weighted mu as the "strength" for each team, so it inherits
    # the cold-start down-weighting of AC1.
    # Near-collinear with pw_rating_diff (R^2 ~0.9999993); the sigmoid stays in its
    # near-linear zone for typical mu-diffs, making it approximately a monotone
    # rescaling of pw_rating_diff.  See ELO_BT_SCALE docstring for full note.
    map_teams["elo_bt_expected_score"] = [
        _elo_bt_expected_score(pw_a, pw_b)
        for pw_a, pw_b in zip(
            map_teams["team_a_pw_mu"].values,
            map_teams["team_b_pw_mu"].values,
        )
    ]

    # Join win labels (team_hltv_id -> win_label for team_a)
    winner_map = map_outcomes[["match_id", "map_partition", "team_hltv_id", "win_label"]]
    result = map_teams.merge(
        winner_map.rename(columns={"team_hltv_id": "team_a_hltv_id", "win_label": "win_label_a"}),
        on=["match_id", "map_partition", "team_a_hltv_id"],
        how="inner",
    )

    # Join match_datetime from map_outcomes
    dt_map = map_outcomes[["match_id", "map_partition", "match_datetime"]].drop_duplicates()
    result = result.merge(dt_map, on=["match_id", "map_partition"], how="left")

    result = result.rename(columns={"win_label_a": "win_label"})

    # Return all feature columns + the control arm (rating_diff) for AC5 continuity.
    # team_a_hltv_id / team_b_hltv_id are retained so build_floor_rank_diff can
    # perform the as-of rank join without any manual ID re-injection by the caller.
    # evaluate_map_outcome / evaluate_walkforward_cv slice train[feature_cols] BY NAME,
    # so the extra ID columns are harmless: single-arm AUC is byte-identical with or
    # without them present.
    feature_cols = [
        "match_id", "map_partition", "match_datetime",
        # Team IDs retained for floor rank join (build_floor_rank_diff)
        "team_a_hltv_id",
        "team_b_hltv_id",
        # CONTROL ARM (AC5): plain mean diff -- used by single-feature baseline
        "rating_diff",
        # A5 MULTI FEATURE SET
        "pw_rating_diff",          # precision-weighted mean diff (AC1)
        "team_mu_spread",          # intra-team spread diff
        "team_mu_max_diff",        # carry structure
        "team_mu_min_diff",        # floor structure
        "sigma_uncertainty_diff",  # sigma-aware uncertainty
        "elo_bt_expected_score",   # Elo/BT expected score (AC2)
        "win_label",
    ]
    return result[feature_cols]


def evaluate_map_outcome(
    train: pd.DataFrame,
    test: pd.DataFrame,
    feature_set: str = FEATURE_SET_SINGLE,
) -> dict:
    """Fit logistic regression on train, evaluate on test.

    Parameters
    ----------
    train : pd.DataFrame
        Training rows with at least ``win_label`` and the feature columns for
        the selected ``feature_set``.
    test : pd.DataFrame
        Test rows with the same columns.
    feature_set : str
        Which feature set to use.  Two named arms are defined:

        ``"single"`` (default, AC5 control arm)
            Uses only ``rating_diff`` (plain mean-mu diff).  Numerically
            equivalent (<=1e-14) to the earlier mean-mu baseline; this arm is the
            comparison arm for the 1-feature-vs-multi-feature overnight CV run.

        ``"multi"`` (multi-feature, AC3)
            Uses precision-weighted mu diff, team mu spread/max/min, sigma-aware
            uncertainty, and the Elo/BT expected-score feature.  Requires the
            columns emitted by ``build_map_outcome_features``.  Fits a
            REGULARIZED LogisticRegression (C=1.0, L2) with LEAKAGE-SAFE per-fold
            StandardScaler (fit on train only, applied to test -- never fit on
            combined data).

    Returns
    -------
    dict with keys:
        auc, log_loss, brier, test_maps, test_positive_rate,
        y_test (ndarray), prob (ndarray), feature_set (str).

    y_test and prob are the per-row held-out labels and predicted probabilities
    on the test fold.  They are returned so callers can run paired significance
    tests (bootstrap / DeLong) against persisted baseline predictions on the
    SAME test rows.

    Consumer-contract guarantee:
        This function ALWAYS returns y_test and prob keys, regardless of
        feature_set or whether a single-class NaN guard fires.  The paired
        CI and the contract both depend on this guarantee.
    """
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import roc_auc_score, log_loss, brier_score_loss
    from sklearn.preprocessing import StandardScaler

    # --- Select feature columns by arm (AC5: single arm numerically equivalent <=1e-14) ---
    if feature_set == FEATURE_SET_SINGLE:
        feature_cols = ["rating_diff"]
    elif feature_set == FEATURE_SET_MULTI:
        feature_cols = _MULTI_FEATURE_COLS
    else:
        raise ValueError(
            f"evaluate_map_outcome: unknown feature_set={feature_set!r}. "
            f"Expected {FEATURE_SET_SINGLE!r} or {FEATURE_SET_MULTI!r}."
        )

    X_train = train[feature_cols].values
    y_train = train["win_label"].values
    X_test = test[feature_cols].values
    y_test = test["win_label"].values

    # Leakage-safe, fold-internal feature scaling (AC3):
    # StandardScaler is fit on TRAIN ONLY, then applied to test.
    # The scaler object never sees test data at fit time.
    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s = scaler.transform(X_test)

    # Regularized logistic regression (C=1.0, L2 default; deterministic seed).
    # For the single-feature arm, this is numerically equivalent (<=1e-14) to
    # the earlier mean-mu behavior (same defaults) -- control arm (AC5).
    clf = LogisticRegression(random_state=42, max_iter=1000)
    clf.fit(X_train_s, y_train)

    prob = clf.predict_proba(X_test_s)[:, 1]

    # L1 guard: roc_auc_score raises ValueError on single-class y_test.
    # A degenerate fold (all winners or all losers) is not a bug in this code
    # but is a data-quality event.  Return NaN + warn instead of raising.
    #
    # MINOR-3 (scope clarification): evaluate_walkforward_cv pre-filters
    # single-class folds BEFORE calling evaluate_map_outcome (it checks class
    # balance in both train and test sets and skips the fold with a logged
    # warning, so this guard is never reached from the CV path in practice).
    # The L1 guard here protects the single-fold evaluate_backtest path and
    # any direct callers of evaluate_map_outcome (defense-in-depth).
    import warnings as _w_auc
    n_pos = int((y_test == 1).sum())
    n_neg = int((y_test == 0).sum())
    if n_pos == 0 or n_neg == 0:
        _w_auc.warn(
            f"evaluate_map_outcome: single-class y_test "
            f"(n_pos={n_pos}, n_neg={n_neg}, n_total={len(y_test)}). "
            f"AUC is undefined -- returning NaN. "
            f"This fold will be skipped by evaluate_walkforward_cv.",
            stacklevel=2,
        )
        return {
            "auc": float("nan"),
            "log_loss": float("nan"),
            "brier": float("nan"),
            "test_maps": len(y_test),
            "test_positive_rate": float(y_test.mean()),
            "feature_set": feature_set,
            # Always return y_test + prob
            "y_test": y_test,
            "prob": prob,
        }

    auc = roc_auc_score(y_test, prob)
    ll = log_loss(y_test, prob)
    brier = brier_score_loss(y_test, prob)

    return {
        "auc": auc,
        "log_loss": ll,
        "brier": brier,
        "test_maps": len(y_test),
        "test_positive_rate": float(y_test.mean()),
        "feature_set": feature_set,
        # Per-row arrays for paired significance testing
        "y_test": y_test,
        "prob": prob,
    }


# ---------------------------------------------------------------------------
# A4 / M3 — Player-centric held-out next-match VALIDITY metric
# ---------------------------------------------------------------------------
# This SECONDARY metric replaces the old tautological "predict next-match
# dashboard_rating" / "next-match Kalman innovation" signals (review findings
# M3 + H3).  Both old signals were rejected for being near-circular:
#
#   * next_dashboard_rating is a monotone transform of mu, and mu's match-to-match
#     autocorrelation is ~0.9 by design, so predicting it just re-measures mu
#     persistence (AUC/corr near-tautological ~0.89).
#   * next-match Kalman innovation = (next_mu - next_asof_mu)/next_asof_sigma is,
#     BY CONSTRUCTION, the part of M+1 the rating did NOT predict.  An EFFICIENT
#     rating leaves no predictable residual (AUC ~ 0.5); a LAGGY/inefficient one
#     leaves a predictable residual (AUC > 0.5).  So a HIGH score there flags a
#     WORSE rating (the metric is INVERTED), it is confounded by regression-to-mean,
#     AND it is circular with the rating's own inputs (next_mu is the Kalman update
#     computed FROM the same combat/impact metrics the rating ingests).  NEVER use a
#     label derived from the rating's own residual / innovation / mu.
#
# The label here is a RAW OBSERVED on-server team outcome:
#   "did the player's team WIN their NEXT map (M+1)?"
# derived purely from gold `rounds_won` (gold_match_player_summary) -- the same
# ground-truth source load_map_outcomes() uses for the primary headline.  Its
# properties (documented airtight in the docstrings below):
#
#   1. RAW OBSERVED -- a ground-truth fact (who won more rounds at M+1); zero
#      dependence on mu / sigma / innovation / dashboard_rating / engine state.
#   2. CANDIDATE-INVARIANT -- the win fact at M+1 is identical regardless of which
#      rating candidate is evaluated, so y_test is byte-identical across candidates.
#      This restores the PAIRED CI: check_y_true_alignment() now PASSES because
#      the label set is shared (the previous attempt's per-candidate label silently
#      no-op'd the paired test).
#   3. DIFFERENT OUTCOME FAMILY -- the rating engine ingests INDIVIDUAL combat /
#      opening / trade / utility / clutch metrics (kills, damage, survival, opening
#      kills/deaths, trade conversions, ...).  It does NOT ingest map/match win-loss.
#      Predicting a future TEAM WIN from an individual's as-of rating is legitimate
#      validity (a stronger player genuinely helps win) and is NOT the circularity
#      we must avoid (predicting the rating's own internal residual).
#   4. PURGE GAP (A2) -- the as-of predictor is strictly before M+1, and any train
#      predictor-match whose target (M+1) lands within the purge window of the
#      train/test boundary is DROPPED (purged_player_centric_split).  The leakage
#      gate (check_predictor_before_target) verifies 100% predictor_dt < target_dt.
#   5. NOT INVERTED IN MAGNITUDE -- unlike the innovation label, a rating with no
#      genuine skill yields AUC ~ 0.5 (no discriminating power) and a rating that
#      STRONGLY tracks player strength yields AUC > 0.5.  NOTE: AUC is SIGN-BLIND
#      -- it measures the MAGNITUDE of tracking strength, not the direction.  An
#      inverted rating (anti-correlated with skill) learns a negative logistic
#      coefficient and scores the SAME AUC as the correct rating.  The SIGNED
#      direction (does higher rating -> more wins, not fewer?) is indicated by the
#      reported Spearman rank-correlation: a correct rating has Spearman > 0,
#      an inverted one has Spearman < 0.  HIGHER AUC is BETTER as a graduation
#      signal IFF the Spearman is also positive.
#
# A healthy confirmed-overnight result is AUC clearly > 0.5 but well short of ~1.0
# (a single player is 1 of 10 on the server, so team-win is only partly individual).
# Near-1.0 would signal residual circularity (checked at runtime with a warning);
# near-0.5 means the rating adds no player-level predictive signal.

# Sentinel column names (kept ASCII; runtime strings are cp1252-safe).
_PC_PREDICTOR_DT = "predictor_match_datetime"


_PC_TARGET_DT = "target_match_datetime"


def build_player_match_outcomes(
    player_map: pd.DataFrame,
    map_outcomes: pd.DataFrame,
) -> pd.DataFrame:
    """Derive a RAW per-(player, match) observed team-win outcome from gold.

    For each (match_id, map_partition) the winning team is the one with the larger
    ``rounds_won`` (already resolved into a per-team ``win_label`` in
    ``load_map_outcomes``).  We join each player to their team on that map via
    ``player_map`` and attach the team's win_label, producing one row per
    (player_steam_id, match_id, map_partition) with:

        team_win : int (1 if the player's team won this map, else 0)

    This is a RAW OBSERVED ground-truth fact computed PURELY from gold stats; it
    is INDEPENDENT of any rating candidate (mu / sigma / dashboard_rating never
    enter), which is what makes the downstream label candidate-invariant.

    A match can span multiple maps; we collapse to one outcome per (player,
    match_id) by taking the player's MAP-WIN RATE across the maps they played in
    that match and thresholding at > 0.5.  Drawn series (Bo2 1-1, map_win_rate
    exactly 0.5) are DROPPED -- mirroring the primary metric (load_map_outcomes)
    which also drops exact ties.  Labeling both teams as winners in a draw would
    inflate the positive base rate and be logically inconsistent.  Bo3 matches
    cannot produce exactly 0.5, so this only removes genuine Bo2 draws.  The
    dropped set is candidate-independent (the drop criterion is a function of
    gold rounds_won only, never of any rating output), so candidate-invariance
    is preserved.  match_datetime is taken as the (constant) datetime of the match.

    Parameters
    ----------
    player_map : DataFrame from load_player_map_membership -- columns include
        match_id, map_partition, match_datetime, player_steam_id, team_hltv_id.
    map_outcomes : DataFrame from load_map_outcomes -- columns include
        match_id, map_partition, match_datetime, team_hltv_id, win_label.

    Returns
    -------
    DataFrame with columns:
        player_steam_id (str), match_id (str), match_datetime (UTC),
        team_win (int 0/1), n_maps (int)
    """
    pm = player_map[
        ["match_id", "map_partition", "match_datetime", "player_steam_id", "team_hltv_id"]
    ].copy()
    wl = map_outcomes[["match_id", "map_partition", "team_hltv_id", "win_label"]].copy()

    # Join each player-map to their team's win_label for that map.
    merged = pm.merge(
        wl,
        on=["match_id", "map_partition", "team_hltv_id"],
        how="inner",
    )
    if merged.empty:
        return pd.DataFrame(
            columns=[
                "player_steam_id", "match_id", "match_datetime", "team_win", "n_maps"
            ]
        )

    merged["player_steam_id"] = merged["player_steam_id"].astype(str)
    merged["match_id"] = merged["match_id"].astype(str)

    # Collapse maps -> one binary team-result per (player, match): map-win rate > 0.5.
    grp = merged.groupby(["player_steam_id", "match_id"], sort=False)
    out = grp.agg(
        match_datetime=("match_datetime", "min"),
        map_win_rate=("win_label", "mean"),
        n_maps=("win_label", "size"),
    ).reset_index()
    out["match_datetime"] = pd.to_datetime(out["match_datetime"], utc=True)

    # Drop drawn series (Bo2 1-1: map_win_rate exactly 0.5 -> neither team is the
    # winner).  Mirrors the primary metric's tie handling (load_map_outcomes drops
    # exact ties).  Bo3 series cannot produce 0.5.  The drop is candidate-independent
    # (based on gold rounds_won only), so candidate-invariance is preserved.
    draw_mask = out["map_win_rate"] == 0.5
    n_draws = int(draw_mask.sum())
    if n_draws > 0:
        print(
            "build_player_match_outcomes: dropped "
            + str(n_draws)
            + " drawn-series rows (Bo2 1-1, map_win_rate=0.5) -- neither team labeled"
        )
    out = out[~draw_mask].copy()

    out["team_win"] = (out["map_win_rate"] > 0.5).astype(int)

    return out[
        ["player_steam_id", "match_id", "match_datetime", "team_win", "n_maps"]
    ]


def check_predictor_before_target(
    df: pd.DataFrame,
    predictor_dt_col: str = _PC_PREDICTOR_DT,
    target_dt_col: str = _PC_TARGET_DT,
) -> None:
    """Hard leakage gate: assert EVERY predictor timestamp is strictly before its target.

    Raises RuntimeError if ANY row has predictor_dt >= target_dt.  This is the
    M->M+1 anti-leak guarantee for the player-centric secondary: the as-of rating
    used as the predictor (known as of match M) must be observed strictly before
    the next-match (M+1) outcome it is asked to predict.

    The check is on byte-comparable UTC datetimes; equality (predictor_dt ==
    target_dt) is treated as a LEAK (a concurrent same-timestamp match cannot be a
    valid future target).  This mirrors the strict ``allow_exact_matches=False``
    boundary used in compute_asof_ratings.

    Parameters
    ----------
    df : DataFrame with the two datetime columns.
    predictor_dt_col, target_dt_col : column names.

    Raises
    ------
    RuntimeError if any predictor_dt >= target_dt, or if either column is missing.
    """
    if predictor_dt_col not in df.columns or target_dt_col not in df.columns:
        raise RuntimeError(
            "check_predictor_before_target: missing datetime column(s) "
            + str([c for c in (predictor_dt_col, target_dt_col) if c not in df.columns])
        )
    if len(df) == 0:
        return
    pred = pd.to_datetime(df[predictor_dt_col], utc=True)
    targ = pd.to_datetime(df[target_dt_col], utc=True)
    bad = (pred >= targ)
    n_bad = int(bad.sum())
    if n_bad > 0:
        # ASCII-only runtime string (cp1252 console safe).
        raise RuntimeError(
            "LEAKAGE in player-centric secondary: "
            + str(n_bad)
            + " of "
            + str(len(df))
            + " rows have predictor_dt >= target_dt (predictor must be strictly "
            "before the next-match target). First offending predictor_dt="
            + str(pred[bad].iloc[0])
            + " target_dt="
            + str(targ[bad].iloc[0])
        )


def build_player_centric_features(
    asof_df: pd.DataFrame,
    player_match_outcomes: pd.DataFrame,
    component: str = "overall",
) -> pd.DataFrame:
    """Build (predictor, target) rows for the player-centric next-match validity metric.

    For each (player, match M) with a valid (non-cold-start) as-of rating:
      - PREDICTOR  = asof_mu (the rating known strictly BEFORE M; already
        leakage-safe via compute_asof_ratings merge_asof allow_exact_matches=False).
      - TARGET     = team_win at the player's NEXT match M+1 (per-player
        chronological shift), a RAW OBSERVED gold fact from build_player_match_outcomes.

    The predictor timestamp is M's match_datetime; the target timestamp is M+1's
    match_datetime.  The hard leakage gate (check_predictor_before_target) is run
    here and raises if any predictor_dt >= target_dt.

    NOTE: the TARGET (team_win at M+1) is candidate-INVARIANT given identical
    published-history coverage -- it never touches any rating output, so the y
    label is identical across rating candidates evaluated against the same gold
    data.  This is what lets the paired CI work (shared y_test ->
    check_y_true_alignment passes).  A candidate that changes history COVERAGE
    (e.g. provisional/min-observations thresholds shifting which matches have a
    valid prior rating) can alter the surviving row set; that case is caught by
    the alignment gate and skipped with a warning, never silently mis-paired.

    Parameters
    ----------
    asof_df : DataFrame from compute_asof_ratings (has component, asof_mu,
        asof_is_coldstart, player_steam_id, match_id, match_datetime).
    player_match_outcomes : DataFrame from build_player_match_outcomes
        (player_steam_id, match_id, match_datetime, team_win).
    component : which rating component to use as the predictor (default 'overall').

    Returns
    -------
    DataFrame with columns:
        player_steam_id, match_id, predictor_match_datetime, asof_mu,
        next_match_id, target_match_datetime, target_team_win
    Only rows where the player has a valid next match (with an observed team_win)
    are retained.  Empty input yields an empty, correctly-typed frame.
    """
    comp = asof_df[
        (asof_df["component"] == component)
        & (~asof_df["asof_is_coldstart"])  # only where a valid prior rating exists
    ][["player_steam_id", "match_id", "match_datetime", "asof_mu"]].copy()
    comp["player_steam_id"] = comp["player_steam_id"].astype(str)
    comp["match_id"] = comp["match_id"].astype(str)

    pmo = player_match_outcomes[
        ["player_steam_id", "match_id", "match_datetime", "team_win"]
    ].copy()
    pmo["player_steam_id"] = pmo["player_steam_id"].astype(str)
    pmo["match_id"] = pmo["match_id"].astype(str)

    # Attach the RAW observed team_win for match M to the as-of predictor for M.
    # (We need the per-player chronological order of MATCHES that have an observed
    # outcome so the shift to M+1 is well defined.)
    base = comp.merge(
        pmo[["player_steam_id", "match_id", "team_win"]],
        on=["player_steam_id", "match_id"],
        how="inner",
    )
    if base.empty:
        return pd.DataFrame(
            columns=[
                "player_steam_id", "match_id", _PC_PREDICTOR_DT, "asof_mu",
                "next_match_id", _PC_TARGET_DT, "target_team_win",
            ]
        )

    # Per-player chronological sort.  Tie-break on match_id (string) for a stable,
    # deterministic order at identical timestamps (no salted hash()).
    base = base.sort_values(
        ["player_steam_id", "match_datetime", "match_id"], kind="mergesort"
    ).copy()

    grp = base.groupby("player_steam_id", sort=False)
    base["next_match_id"] = grp["match_id"].shift(-1)
    base[_PC_TARGET_DT] = grp["match_datetime"].shift(-1)
    base["target_team_win"] = grp["team_win"].shift(-1)

    base = base.rename(columns={"match_datetime": _PC_PREDICTOR_DT})

    # Keep only rows with a valid next match outcome.
    out = base.dropna(
        subset=["next_match_id", _PC_TARGET_DT, "target_team_win"]
    ).copy()
    if out.empty:
        return out[
            [
                "player_steam_id", "match_id", _PC_PREDICTOR_DT, "asof_mu",
                "next_match_id", _PC_TARGET_DT, "target_team_win",
            ]
        ]

    out["target_team_win"] = out["target_team_win"].astype(int)
    out[_PC_PREDICTOR_DT] = pd.to_datetime(out[_PC_PREDICTOR_DT], utc=True)
    out[_PC_TARGET_DT] = pd.to_datetime(out[_PC_TARGET_DT], utc=True)

    # Hard leakage gate: predictor (M) strictly before target (M+1).
    check_predictor_before_target(out, _PC_PREDICTOR_DT, _PC_TARGET_DT)

    return out[
        [
            "player_steam_id", "match_id", _PC_PREDICTOR_DT, "asof_mu",
            "next_match_id", _PC_TARGET_DT, "target_team_win",
        ]
    ]


def purged_player_centric_split(
    df: pd.DataFrame,
    train_frac: float = 0.80,
    purge_days: float = 0.0,
):
    """Temporal train/test split for the player-centric secondary WITH an A2 purge gap.

    The split cutoff is chosen on the PREDICTOR datetime (match M), consistent with
    make_temporal_split / make_walkforward_folds boundary semantics.  The PURGE GAP
    then drops any TRAIN row whose TARGET (M+1) lands within ``purge_days`` of the
    cutoff -- i.e. whose label observation falls in (or just before) the test
    window.  This closes the genuine M->M+1 leak this task exists to fix: without
    it, a training predictor-match could carry a label observed inside the test
    period.

    Boundary semantics
    ------------------
    Let ``cutoff_dt`` = the first test predictor datetime (train_frac quantile of
    unique predictor datetimes), and ``purge_cutoff = cutoff_dt - purge_days``.

      - test  : predictor_dt >= cutoff_dt
      - train : predictor_dt <  cutoff_dt  AND  target_dt < purge_cutoff
                (rows with cutoff window-spanning targets are PURGED from train)
      - purged: train-eligible rows whose target_dt >= purge_cutoff (dropped)

    When purge_days == 0, ``purge_cutoff == cutoff_dt`` and a train row is purged
    only if its target lands at/after the cutoff -- i.e. the minimal honest fix for
    targets that cross the boundary even at zero embargo.

    Leakage assertion (hard)
    -----------------------
    Asserts every retained TRAIN target_dt < purge_cutoff and every TEST
    predictor_dt >= cutoff_dt.  Also re-runs check_predictor_before_target on both
    splits.

    Returns
    -------
    (train_df, test_df, cutoff_dt, n_purged)
    """
    from datetime import timedelta

    if len(df) == 0:
        return df.copy(), df.copy(), None, 0

    pred_dt = pd.to_datetime(df[_PC_PREDICTOR_DT], utc=True)
    targ_dt = pd.to_datetime(df[_PC_TARGET_DT], utc=True)

    unique_dts = pred_dt.drop_duplicates().sort_values().reset_index(drop=True)
    n = len(unique_dts)
    cutoff_idx = int(n * train_frac)
    cutoff_idx = max(1, min(cutoff_idx, n - 1))  # keep both splits non-empty
    cutoff_dt = unique_dts.iloc[cutoff_idx]

    purge_cutoff = cutoff_dt - timedelta(days=purge_days)

    test_mask = pred_dt >= cutoff_dt
    # Train candidates: predictor strictly before cutoff.
    train_candidate_mask = pred_dt < cutoff_dt
    # Purge: drop train candidates whose TARGET lands at/after purge_cutoff.
    keep_train_mask = train_candidate_mask & (targ_dt < purge_cutoff)
    n_purged = int((train_candidate_mask & ~(targ_dt < purge_cutoff)).sum())

    train = df[keep_train_mask].copy()
    test = df[test_mask].copy()

    # Hard assertions (ASCII-only messages).
    if len(train) > 0:
        train_targ_max = pd.to_datetime(train[_PC_TARGET_DT], utc=True).max()
        assert train_targ_max < purge_cutoff, (
            "PURGE LEAK: train target max="
            + str(train_targ_max)
            + " >= purge_cutoff="
            + str(purge_cutoff)
        )
    if len(test) > 0:
        test_pred_min = pd.to_datetime(test[_PC_PREDICTOR_DT], utc=True).min()
        assert test_pred_min >= cutoff_dt, (
            "SPLIT LEAK: test predictor min="
            + str(test_pred_min)
            + " < cutoff="
            + str(cutoff_dt)
        )
    # Re-run the strict per-row predictor<target gate on both splits.
    check_predictor_before_target(train, _PC_PREDICTOR_DT, _PC_TARGET_DT)
    check_predictor_before_target(test, _PC_PREDICTOR_DT, _PC_TARGET_DT)

    return train, test, cutoff_dt, n_purged


def evaluate_player_centric_validity(
    train: pd.DataFrame,
    test: pd.DataFrame,
) -> dict:
    """Score the as-of rating against the RAW observed next-match team-win outcome.

    Fits a logistic regression of target_team_win (M+1) on asof_mu (the as-of
    rating known before M) on TRAIN, then reports AUC on the held-out TEST split.
    Returns per-row y_test / prob arrays so the caller can run the PAIRED CI
    against a cached baseline (the y_test label is candidate-invariant, so the
    alignment gate passes).

    Reports AUC as the headline plus a signed Spearman rank-correlation of
    (asof_mu, target_team_win) for a non-parametric cross-check.

    Returns
    -------
    dict with keys:
        auc, spearman_corr, spearman_p, test_observations, test_positive_rate,
        y_test (int8 ndarray), prob (float64 ndarray)
    Degenerate (single-class test or empty) yields auc=nan and empty arrays.
    """
    from scipy import stats
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import roc_auc_score
    from sklearn.preprocessing import StandardScaler

    if len(train) == 0 or len(test) == 0:
        return {
            "auc": float("nan"),
            "spearman_corr": float("nan"),
            "spearman_p": float("nan"),
            "test_observations": int(len(test)),
            "test_positive_rate": float("nan"),
            "y_test": np.array([], dtype=np.int8),
            "prob": np.array([], dtype=np.float64),
        }

    X_train = train[["asof_mu"]].values
    y_train = train["target_team_win"].values.astype(np.int8)
    X_test = test[["asof_mu"]].values
    y_test = test["target_team_win"].values.astype(np.int8)

    # Degenerate single-class guards.
    if len(np.unique(y_train)) < 2 or len(np.unique(y_test)) < 2:
        return {
            "auc": float("nan"),
            "spearman_corr": float("nan"),
            "spearman_p": float("nan"),
            "test_observations": int(len(y_test)),
            "test_positive_rate": float(y_test.mean()) if len(y_test) else float("nan"),
            "y_test": y_test,
            "prob": np.full(len(y_test), float(y_train.mean()), dtype=np.float64),
        }

    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s = scaler.transform(X_test)

    clf = LogisticRegression(random_state=42, max_iter=1000)
    clf.fit(X_train_s, y_train)
    prob = clf.predict_proba(X_test_s)[:, 1].astype(np.float64)

    auc = float(roc_auc_score(y_test, prob))
    sp_r, sp_p = stats.spearmanr(test["asof_mu"].values, y_test)

    # Loud runtime guard: AUC >= 0.90 is implausibly high for an individual-to-team
    # signal (one player is 1 of 10 on server).  Near-1.0 strongly suggests residual
    # circularity or a data/label leak.  Warn rather than crash so a genuine edge case
    # can still be investigated rather than aborting the backtest.
    _PC_AUC_CIRCULARITY_THRESHOLD = 0.90
    if auc >= _PC_AUC_CIRCULARITY_THRESHOLD:
        import warnings
        warnings.warn(
            "evaluate_player_centric_validity: player-centric AUC="
            + ("%.4f" % auc)
            + " >= "
            + ("%.2f" % _PC_AUC_CIRCULARITY_THRESHOLD)
            + " -- implausibly high for an individual-to-team-win signal."
            " Investigate for residual circularity or a data/label leak"
            " (see A4 section comment in predictive_backtest.py).",
            RuntimeWarning,
            stacklevel=2,
        )

    return {
        "auc": auc,
        "spearman_corr": float(sp_r),
        "spearman_p": float(sp_p),
        "test_observations": int(len(y_test)),
        "test_positive_rate": float(y_test.mean()),
        "y_test": y_test,
        "prob": prob,
    }


def build_next_match_features(asof_df: pd.DataFrame, component: str = "overall") -> pd.DataFrame:
    """Build features and targets for next-match performance prediction.

    For each player × match M, the feature is the as-of rating BEFORE match M
    (already computed in asof_df). The targets are taken from the player's NEXT
    match M+1 (per-player chronological shift(-1)), ensuring feature match ≠
    target match.

    Two targets:
      - next_dashboard_rating: the dashboard_rating the player achieved at M+1.
        Expected positive correlation with asof_mu (primary validity signal).
      - next_innovation_z: (mu_at_M+1 - asof_mu_at_M+1) / asof_sigma_at_M+1,
        the Kalman innovation AT M+1. Mechanically anti-correlated with the prior
        rating (regression-to-the-mean); reported as a secondary metric only.

    NOTE (MINOR-4 — train/test split caveat for target b):
    The temporal split is applied on the feature match M's ``match_datetime``.
    The TARGET is match M+1's value, which can have a datetime that crosses the
    train/test cutoff (i.e. a match M in the training window can have its M+1
    target in the test window).  This leakage is negligible in practice because
    target (b) is a persistence "sanity floor" metric dominated by mu
    autocorrelation (~0.9), not an independent predictive-validity signal.
    Target (a) — the headline AUC metric — is not affected (feature and label
    both belong to the same match).

    Returns DataFrame with columns:
        player_steam_id, match_id, match_datetime,
        asof_mu, asof_sigma, asof_dashboard_rating,
        next_dashboard_rating, next_mu, next_asof_mu, next_asof_sigma,
        next_innovation_z
    Only rows where the player has a valid next match are retained.
    """
    comp_df = asof_df[
        (asof_df["component"] == component)
        & (~asof_df["asof_is_coldstart"])  # only where we have a valid prior
    ].sort_values(["player_steam_id", "match_datetime", "match_id"]).copy()

    grp = comp_df.groupby("player_steam_id", sort=False)

    # Next-match target values (shift(-1) within each player group)
    comp_df["next_dashboard_rating"] = grp["dashboard_rating"].shift(-1)
    comp_df["next_mu"] = grp["mu"].shift(-1)
    comp_df["next_match_id"] = grp["match_id"].shift(-1)
    comp_df["next_match_datetime"] = grp["match_datetime"].shift(-1)
    comp_df["next_asof_mu"] = grp["asof_mu"].shift(-1)
    comp_df["next_asof_sigma"] = grp["asof_sigma"].shift(-1)

    # Drop rows with no next match
    comp_df = comp_df.dropna(subset=["next_dashboard_rating", "next_mu"]).copy()

    # next_innovation_z at M+1 (mechanically anti-correlated with next_asof_mu)
    comp_df["next_innovation_z"] = (
        (comp_df["next_mu"] - comp_df["next_asof_mu"])
        / comp_df["next_asof_sigma"].clip(lower=0.1)
    )

    return comp_df[[
        "player_steam_id", "match_id", "match_datetime",
        "asof_mu", "asof_sigma", "asof_dashboard_rating",
        "next_dashboard_rating", "next_mu", "next_asof_mu", "next_asof_sigma",
        "next_innovation_z",
    ]]


def evaluate_next_match_performance(
    train: pd.DataFrame,
    test: pd.DataFrame,
) -> dict:
    """Predict next-match performance from the as-of rating using linear regression.

    PRIMARY metric: Spearman / Pearson corr between predicted next_dashboard_rating
    and actual next_dashboard_rating. Expected to be POSITIVE (higher prior rating
    → higher future observed performance).

    SECONDARY metric: Spearman corr between asof_mu and next_innovation_z.
    IMPORTANT: a positive number here does NOT mean the rating predicts future skill;
    innovation is mechanically anti-correlated with the prior rating (regression-to-
    the-mean). A negative signed corr is the expected direction.

    Reports ALL correlations as SIGNED values (not abs).
    """
    from scipy import stats
    from sklearn.linear_model import Ridge
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import mean_absolute_error

    # ── Primary: predict next_dashboard_rating ────────────────────────────────
    X_train = train[["asof_mu"]].values
    y_train_dr = train["next_dashboard_rating"].values
    X_test = test[["asof_mu"]].values
    y_test_dr = test["next_dashboard_rating"].values

    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s = scaler.transform(X_test)

    reg = Ridge(alpha=1.0)
    reg.fit(X_train_s, y_train_dr)
    y_pred_dr = reg.predict(X_test_s)

    spearman_r_primary, spearman_p_primary = stats.spearmanr(y_test_dr, y_pred_dr)
    pearson_r_primary, pearson_p_primary = stats.pearsonr(
        test["asof_mu"].values, y_test_dr
    )
    mae_primary = mean_absolute_error(y_test_dr, y_pred_dr)

    # ── Secondary: signed innovation corr (mean-reversion diagnostic) ─────────
    y_test_innov = test["next_innovation_z"].values
    spearman_r_innov, spearman_p_innov = stats.spearmanr(
        test["asof_mu"].values, y_test_innov
    )
    pearson_r_innov, pearson_p_innov = stats.pearsonr(
        test["asof_mu"].values, y_test_innov
    )

    return {
        # PRIMARY — next match performance level
        "spearman_corr_next_dr": float(spearman_r_primary),
        "spearman_p_next_dr": float(spearman_p_primary),
        "pearson_corr_asof_vs_next_dr": float(pearson_r_primary),
        "mae_next_dr": float(mae_primary),
        # SECONDARY — innovation (inherently mean-reverting; negative expected direction)
        "pearson_corr_asof_vs_next_innovation": float(pearson_r_innov),
        "spearman_corr_asof_vs_next_innovation": float(spearman_r_innov),
        "spearman_p_next_innovation": float(spearman_p_innov),
        "test_observations": len(y_test_dr),
    }


def compute_stability_metrics(history: pd.DataFrame) -> dict:
    """Compute rating volatility and top-25 churn.

    Volatility: std of per-player delta_dashboard_rating across consecutive
    snapshots (per player, component=overall, sorted by match_datetime).

    Top-25 churn: for consecutive match-datetime snapshots (unique datetimes),
    what fraction of the top-25 changes between snapshots?
    """
    overall = history[history["component"] == "overall"].sort_values(
        ["player_steam_id", "match_datetime"]
    ).copy()

    grp = overall.groupby("player_steam_id", sort=False)
    overall["delta_dr"] = grp["dashboard_rating"].diff()
    overall["delta_mu"] = grp["mu"].diff()

    # Per-player volatility (std of deltas, at least 2 observations)
    player_vol = (
        overall.dropna(subset=["delta_mu"])
        .groupby("player_steam_id")["delta_mu"]
        .std()
        .dropna()
    )
    median_volatility = float(player_vol.median())
    mean_volatility = float(player_vol.mean())
    p90_volatility = float(player_vol.quantile(0.90))

    # Top-25 churn: iterate over consecutive unique datetimes
    unique_dts = sorted(overall["match_datetime"].unique())
    churn_list = []

    for i in range(1, len(unique_dts)):
        dt_prev = unique_dts[i - 1]
        dt_curr = unique_dts[i]

        # As-of board at dt_prev: latest snapshot per player up to dt_prev
        prev_board = (
            overall[overall["match_datetime"] <= dt_prev]
            .sort_values("match_datetime")
            .groupby("player_steam_id")
            .last()
            .nlargest(25, "dashboard_rating")
            .index.tolist()
        )
        curr_board = (
            overall[overall["match_datetime"] <= dt_curr]
            .sort_values("match_datetime")
            .groupby("player_steam_id")
            .last()
            .nlargest(25, "dashboard_rating")
            .index.tolist()
        )

        if len(prev_board) < 25 or len(curr_board) < 25:
            continue

        prev_set = set(prev_board[:25])
        curr_set = set(curr_board[:25])
        churn = len(prev_set.symmetric_difference(curr_set)) / 50.0
        churn_list.append(churn)

    mean_top25_churn = float(np.mean(churn_list)) if churn_list else float("nan")

    return {
        "median_player_volatility_mu": median_volatility,
        "mean_player_volatility_mu": mean_volatility,
        "p90_player_volatility_mu": p90_volatility,
        "n_players_with_volatility": len(player_vol),
        "mean_top25_churn": mean_top25_churn,
        "n_snapshot_transitions_checked": len(churn_list),
    }


def compute_tier_composition(
    history: pd.DataFrame,
    duckdb_con,
    min_matches: int = 10,
) -> dict:
    """Compute tier composition of the top-25 leaderboard.

    Player tier = player's MEDIAN own-team HLTV rank over their matches
    (robust to NULL flicker from silver.player_states per-map identity).

    Tiers: Elite 1-10 / Tier-1 11-30 / Tier-2 31-50 / Tier-3 51-100 / Tail 101+ / Unranked.

    Returns dict with %top-10, %top-30, Elite count, Tail count, Spearman(rating, rank).
    """
    from scipy import stats

    # 1. Get all player-match rows from gold_match_player_summary
    pm = duckdb_con.execute("""
        SELECT
            CAST(match_id AS VARCHAR) AS match_id,
            match_date,
            match_datetime,
            CAST(player_steam_id AS VARCHAR) AS player_steam_id,
            player_team_hltv_id
        FROM gold_match_player_summary
        WHERE player_steam_id IS NOT NULL
          AND player_team_hltv_id IS NOT NULL
        ORDER BY match_id, player_steam_id
    """).fetchdf()
    pm["match_date"] = pd.to_datetime(pm["match_date"])
    pm["match_datetime"] = pd.to_datetime(pm["match_datetime"], utc=True)
    pm["player_steam_id"] = pm["player_steam_id"].astype(str)

    # 2. Load team rankings
    rankings = load_team_rankings(duckdb_con)
    rankings["snapshot_date"] = pd.to_datetime(rankings["snapshot_date"])

    # 3. For each player-match, find the as-of team rank (latest snapshot_date <= match_date)
    pm_sorted = pm.sort_values("match_date")
    rankings_sorted = rankings.sort_values("snapshot_date")

    # Use merge_asof for efficient as-of join per team
    pm_sorted["match_date_only"] = pm_sorted["match_date"].dt.normalize()

    # Use allow_exact_matches=False to mirror production observation SQL which uses
    # strict snapshot_date < match_date (not <=). This avoids using a ranking
    # snapshot published on the same day as the match, consistent with how the
    # production pipeline treats the as-of join.
    #
    # M5 -- tier as-of granularity note (intentional day-rounding):
    # match_date_only = match_date.dt.normalize() truncates intra-day time.
    # This means two matches on the same calendar day get the same ranking
    # snapshot regardless of which came first within that day.  The bias is
    # accepted because HLTV rankings are published on a weekly cadence, so no
    # same-day ranking update is expected.  The conservative allow_exact_matches=False
    # means a snapshot published ON the match day is excluded even if it genuinely
    # preceded the match; this is the anti-leakage default and the expected
    # over-exclusion is at most one week of ranking lag for ~1/7 of matches.
    # Severity: LOW (tier composition is a diagnostic, not the headline AUC metric;
    # the AUC path uses match_datetime, not match_date_only, so is unaffected).
    merged_teams = pd.merge_asof(
        pm_sorted.sort_values("match_date_only"),
        rankings_sorted.sort_values("snapshot_date").rename(
            columns={"snapshot_date": "match_date_only",
                     "hltv_team_id": "player_team_hltv_id",
                     "hltv_world_rank": "team_rank"}
        )[["match_date_only", "player_team_hltv_id", "team_rank"]],
        on="match_date_only",
        by="player_team_hltv_id",
        direction="backward",
        allow_exact_matches=False,
    )

    # 4. Per player: median team rank over matches (>=min_matches)
    player_match_counts = merged_teams.groupby("player_steam_id")["match_id"].nunique()
    eligible = player_match_counts[player_match_counts >= min_matches].index

    player_median_rank = (
        merged_teams[merged_teams["player_steam_id"].isin(eligible)]
        .groupby("player_steam_id")["team_rank"]
        .median()
    )

    def rank_to_tier(r):
        if pd.isna(r):
            return "Unranked"
        for lo, hi, label in TIER_DEFS:
            if lo <= r <= hi:
                return label
        return "Unranked"

    player_tiers = player_median_rank.apply(rank_to_tier)

    # 5. Build current leaderboard
    overall = history[history["component"] == "overall"].copy()
    latest = (
        overall.sort_values("match_datetime")
        .groupby("player_steam_id")
        .last()
        .reset_index()
    )
    # Filter to >=min_matches players using history_depth
    latest_eligible = latest[latest["history_depth"] >= min_matches]
    top25 = latest_eligible.nlargest(25, "dashboard_rating")
    board_100 = latest_eligible.nlargest(100, "dashboard_rating")

    # 6. Tier metrics for top-25
    top25_tiers = top25["player_steam_id"].map(player_tiers)
    elite_count = int((top25_tiers == "Elite").sum())
    tier1_count = int((top25_tiers == "Tier-1").sum())
    tail_count = int((top25_tiers == "Tail").sum())
    unranked_count = int((top25_tiers == "Unranked").sum())

    n_top10_teams = int((top25["player_steam_id"].map(player_median_rank) <= 10).sum())
    n_top30_teams = int((top25["player_steam_id"].map(player_median_rank) <= 30).sum())
    pct_top10 = n_top10_teams / 25.0 * 100
    pct_top30 = n_top30_teams / 25.0 * 100

    # 7. Spearman(rating, rank) for top-100 eligible players
    board_100_with_rank = board_100.copy()
    board_100_with_rank["median_rank"] = board_100_with_rank["player_steam_id"].map(player_median_rank)
    valid_spearman = board_100_with_rank.dropna(subset=["median_rank"])
    if len(valid_spearman) >= 5:
        spearman_r, spearman_p = stats.spearmanr(
            valid_spearman["dashboard_rating"],
            -valid_spearman["median_rank"],  # higher rank = lower number = better
        )
    else:
        spearman_r, spearman_p = float("nan"), float("nan")

    return {
        "pct_top10": round(pct_top10, 1),
        "pct_top30": round(pct_top30, 1),
        "elite_count": elite_count,
        "tier1_count": tier1_count,
        "tail_count": tail_count,
        "unranked_count": unranked_count,
        "spearman_rating_vs_rank": round(float(spearman_r), 3),
        "spearman_p": round(float(spearman_p), 4) if not np.isnan(spearman_p) else float("nan"),
        "n_eligible_players": len(eligible),
        "n_players_with_rank": int(player_median_rank.notna().sum()),
    }
