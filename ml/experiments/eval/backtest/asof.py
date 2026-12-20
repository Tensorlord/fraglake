"""
experiments/eval/backtest/asof.py
==================================
As-of rating reconstruction (compute_asof_ratings) and the 80/20 temporal
train/test split (make_temporal_split).

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

COLD_START_MU = 25.0


COLD_START_SIGMA = 8.333


COLD_START_DASHBOARD_RATING = (COLD_START_MU - 25.0) / COLD_START_SIGMA * 20.0 + 50.0


def compute_asof_ratings(history: pd.DataFrame) -> pd.DataFrame:
    """For each (player_steam_id, component, match_id) in history, compute the
    as-of prior rating: the LAST snapshot strictly before the current match's
    match_datetime (per player+component), regardless of match_id.

    Algorithm (merge_asof, per player+component group):
      - Sort history by (player_steam_id, component, match_datetime, match_id).
      - For each row, the as-of prior = the last row with
        prior.match_datetime < current.match_datetime (strict; same-timestamp
        rows are excluded via allow_exact_matches=False).
      - This is implemented via pd.merge_asof with direction="backward" and
        allow_exact_matches=False, mirroring the as-of join pattern used in
        compute_tier_composition (see the merge_asof call in that function).
      - Cold-start (mu=25.0, sigma=8.333) applies ONLY when no strictly-prior
        match exists for that (player, component) — i.e. this is truly the
        player's first appearance, not a spurious cold-start caused by a
        concurrent same-timestamp match.

    NOTE — match_datetime granularity: ~31% of match_datetimes are shared by
    >=2 distinct match_ids (concurrent matches). The previous shift(1) approach
    caused spurious cold-starts for those concurrent matches because the
    immediately-prior row (shift(1)) shared the same timestamp and was therefore
    rejected by the `prior_dt < current_dt` guard, even though a real earlier
    prior existed at a lower timestamp.  merge_asof with
    allow_exact_matches=False correctly returns the last row with a strictly
    earlier timestamp, fixing the cold-start inflation.

    Returns DataFrame with added columns:
        asof_mu, asof_sigma, asof_dashboard_rating, asof_is_coldstart
    """
    # Deduplicate on (player, component, match_datetime): for a player who played
    # multiple maps of the same match, all rows share the same match_datetime.
    # The as-of lookup only needs the LAST state before each unique datetime, so
    # we build a "prior state" table keyed on (player, component, match_datetime)
    # by taking the last row at each unique datetime (after sorting by match_id
    # for determinism within a timestamp).
    df = history.sort_values(
        ["player_steam_id", "component", "match_datetime", "match_id"]
    ).copy()

    # Build a deduplicated "state at each datetime" table for the merge_asof lookup.
    # We take the LAST entry per (player, component, match_datetime) so that for
    # concurrent matches at the same timestamp the merge returns the correct state.
    state_at_dt = (
        df.groupby(["player_steam_id", "component", "match_datetime"], sort=False)
        .last()
        .reset_index()[
            ["player_steam_id", "component", "match_datetime",
             "mu", "sigma", "dashboard_rating"]
        ]
        .rename(columns={
            "match_datetime": "prior_match_datetime",
            "mu": "prior_mu",
            "sigma": "prior_sigma",
            "dashboard_rating": "prior_dashboard_rating",
        })
        # merge_asof with `by` requires the frame sorted by the `on` key ALONE
        # (globally monotonic); the `by` columns group internally.  Sorting by
        # [player, component, dt] leaves the dt column non-monotonic -> pandas
        # raises "keys must be sorted".  Sort by the on-key only.
        .sort_values("prior_match_datetime", kind="mergesort")
    )

    # For each unique (player, component, match_datetime) in df, find the last
    # prior state with prior_match_datetime STRICTLY before match_datetime.
    query_dts = (
        df[["player_steam_id", "component", "match_datetime"]]
        .drop_duplicates()
        # Sort by the on-key alone (see note above) for merge_asof + `by`.
        .sort_values("match_datetime", kind="mergesort")
    )

    # Suppress the pandas FutureWarning about merge_asof key dtype coercion
    # (datetime64 tz-aware vs tz-naive) — not applicable here (both UTC), but
    # older pandas versions emit it regardless.  Scoped to this call only.
    import warnings as _w
    with _w.catch_warnings():
        _w.filterwarnings("ignore", category=FutureWarning,
                          message=".*merge_asof.*")
        asof_lookup = pd.merge_asof(
            query_dts,
            state_at_dt,
            left_on="match_datetime",
            right_on="prior_match_datetime",
            by=["player_steam_id", "component"],
            direction="backward",
            allow_exact_matches=False,  # strictly before: prior_dt < current_dt
        )

    # asof_lookup now has one row per (player, component, match_datetime) with
    # prior_mu/prior_sigma/prior_dashboard_rating = NaN where no prior exists.
    df = df.merge(
        asof_lookup[["player_steam_id", "component", "match_datetime",
                     "prior_mu", "prior_sigma", "prior_dashboard_rating"]],
        on=["player_steam_id", "component", "match_datetime"],
        how="left",
    )

    valid_prior = df["prior_mu"].notna()

    df["asof_mu"] = np.where(valid_prior, df["prior_mu"], COLD_START_MU)
    df["asof_sigma"] = np.where(valid_prior, df["prior_sigma"], COLD_START_SIGMA)
    df["asof_dashboard_rating"] = np.where(
        valid_prior, df["prior_dashboard_rating"], COLD_START_DASHBOARD_RATING
    )
    df["asof_is_coldstart"] = ~valid_prior

    return df.drop(
        columns=["prior_mu", "prior_sigma", "prior_dashboard_rating"]
    )


def make_temporal_split(df: pd.DataFrame, train_frac: float = 0.80):
    """Split on unique match_datetimes. Returns (train_df, test_df).

    Asserts that ALL train match_datetimes strictly precede ALL test match_datetimes
    (no leakage at the boundary).
    """
    unique_dts = df["match_datetime"].drop_duplicates().sort_values()
    n = len(unique_dts)
    cutoff_idx = int(n * train_frac)
    cutoff_dt = unique_dts.iloc[cutoff_idx]

    train = df[df["match_datetime"] < cutoff_dt].copy()
    test = df[df["match_datetime"] >= cutoff_dt].copy()

    # Leakage assertion
    train_max = train["match_datetime"].max()
    test_min = test["match_datetime"].min()
    assert train_max < test_min, (
        f"LEAKAGE: train max={train_max} >= test min={test_min}"
    )

    return train, test, cutoff_dt
