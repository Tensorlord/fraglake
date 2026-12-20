"""
experiments/eval/backtest/data.py
==================================
DB / DuckDB loaders for the predictive-backtest harness: platform database rating
history, gold_match_player_summary map outcomes, player-map membership, and
HLTV team rankings.

Extracted verbatim from experiments/eval/predictive_backtest.py
(module split).  Re-exported by the facade at
experiments/eval/predictive_backtest.py.
"""
from __future__ import annotations

import pandas as pd

from experiments.eval.backtest.constants import CONFIG_HASH

def load_history(con_platform_pg=None) -> pd.DataFrame:
    """Load overall+component history from the platform database.

    Returns DataFrame with columns:
        player_steam_id, component, match_id, match_datetime, mu, sigma,
        dashboard_rating, dashboard_uncertainty, history_depth, is_provisional,
        config_hash
    """
    from experiments.eval import _db
    conn = _db.platform_pg_conn()
    # Read from the view (has overall rows pre-computed)
    q = """
    SELECT
        player_steam_id,
        component,
        match_id,
        match_datetime,
        mu,
        sigma,
        dashboard_rating,
        dashboard_uncertainty,
        history_depth,
        is_provisional,
        config_hash
    FROM hltv_ml.v_player_strength_ratings_history
    WHERE config_hash = %s
      AND player_steam_id IS NOT NULL
      AND player_steam_id <> '0'
      AND match_datetime IS NOT NULL
    ORDER BY player_steam_id, component, match_datetime
    """
    # Use read_sql_query (psycopg2-conn + text query) to avoid FutureWarning
    # from pd.read_sql with a raw DBAPI connection.
    df = pd.read_sql_query(q, conn, params=(CONFIG_HASH,))
    conn.close()
    # Ensure types
    df["match_id"] = df["match_id"].astype(str)
    df["player_steam_id"] = df["player_steam_id"].astype(str)
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], utc=True)
    return df


def load_map_outcomes(duckdb_con) -> pd.DataFrame:
    """Derive map-level win labels from gold_match_player_summary.

    Win label derivation (M2 -- documented + hardened):
    -------------------------------------------------------
    Step 1 -- SQL aggregation:
      For each (match_id, map_partition, player_team_hltv_id), take
      MAX(rounds_won).  rounds_won is constant within a team on a map
      (all players on the same team share the same value), so MAX is
      equivalent to ANY and is used as the dedup aggregation.
      ORDER BY ensures deterministic row order (L2 tiebreak) so downstream
      groupby and transform operations are stable across DuckDB versions.

    Step 2 -- Winner determination:
      The team with the strictly larger MAX(rounds_won) receives win_label=1;
      the other team receives win_label=0.  Ties (both teams same rounds_won)
      get label None, then are DROPPED (very rare; knife-round or forfeit ties).

    Step 3 -- Malformed-map guard (identity flicker, M2):
      After tie removal, each valid (match_id, map_partition) must have
      exactly 2 distinct team_hltv_id rows (one winner, one loser).  Any
      map with != 2 teams is DROPPED and COUNTED.  The primary cause is
      per-map identity flicker (silver.player_states resolves team identity
      per-map; multi-map series post-2026-03-17 can split a team into two
      distinct player_team_hltv_id values causing team_count > 2, while a
      map where all players have NULL team_hltv_id produces team_count < 2
      after the WHERE filter).  Logged with count so callers can track
      data-quality trends over time.

    Step 4 -- Win-label sanity assertion (M2):
      A standard CS2 map ends when one team reaches 13 rounds (regulation
      clinch) or an odd-numbered round in overtime (16, 19, ...).  The
      winner's rounds_won must be >= 13 on any valid map.  Maps where the
      winner has rounds_won < 13 are flagged as suspect (truncated parse,
      forfeit recorded as a low score, or a mis-join artifact) and DROPPED
      with a logged count.  Genuine OT maps (e.g. 19-16) pass because
      19 >= 13.

      TRADEOFF (MR12/MR8 assumption -- NIT-2): MIN_WINNER_ROUNDS=13 assumes
      the standard MR12 format (first to 13 wins).  Legitimate shortened
      formats (MR8, first-to-9; MR10, first-to-11) would have winners with
      rounds_won < 13 and would be DROPPED by this guard.  This is a
      conscious, visible choice: tier-1 competitive maps overwhelmingly use
      MR12 (or MR13 for ESL Pro League); non-standard formats are rare in
      the dataset and are treated as suspect rather than requiring a
      format-detection heuristic.  The drop count is always printed/logged
      so the caller can track any increase that might indicate a format
      change.  If shortened-format data is ever added, the threshold must be
      lowered (or format-aware) and this docstring updated.

    NOTE (MINOR-5): Win-label integrity depends on player_team_hltv_id being
    populated.  The WHERE clause filters NULL team IDs before aggregation, so
    teams with entirely NULL identities are invisible to the label computation
    (they surface as team_count < 2 and are dropped by Step 3).

    Returns DataFrame with columns:
        match_id (str), map_partition (int), match_datetime (UTC),
        team_hltv_id, win_label (int, 0 or 1), rounds_won (int)
    """
    import warnings as _w

    q = """
    SELECT
        CAST(match_id AS VARCHAR) AS match_id,
        map_partition,
        match_datetime,
        player_team_hltv_id AS team_hltv_id,
        player_team_id AS team_id,
        MAX(rounds_won) AS rounds_won
    FROM gold_match_player_summary
    WHERE player_team_hltv_id IS NOT NULL
    GROUP BY match_id, map_partition, match_datetime, player_team_hltv_id, player_team_id
    ORDER BY match_id, map_partition, player_team_hltv_id
    """
    df = duckdb_con.execute(q).fetchdf()
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], utc=True)
    df["match_id"] = df["match_id"].astype(str)

    n_maps_raw = df[["match_id", "map_partition"]].drop_duplicates().shape[0]

    # For each (match_id, map_partition), determine winner
    idx_max = (
        df.groupby(["match_id", "map_partition"])["rounds_won"]
        .transform("max")
    )
    df["win_label"] = (df["rounds_won"] == idx_max).astype(int)

    # Handle ties: if both teams have same rounds_won, both get label None; drop
    tie_mask = (
        df.groupby(["match_id", "map_partition"])["rounds_won"]
        .transform(lambda x: x.nunique() == 1)
    )
    n_tie_maps = int(tie_mask.sum() // 2)  # each tie affects 2 rows per map
    df.loc[tie_mask, "win_label"] = None
    df = df.dropna(subset=["win_label"]).copy()
    df["win_label"] = df["win_label"].astype(int)

    # --- Step 3: identity-flicker guard (M2) ---
    # Dropped maps with != 2 teams are counted and logged.  The count quantifies
    # the data-quality impact of silver.player_states per-map identity flicker
    # (documented in RANKING_SYSTEM_CONTEXT.md:82-96 and the M2 review finding).
    #
    # IMPORTANT: keep this guard.  It defends against per-map
    # player_team_hltv_id flicker which the canonical NAME change (dim_players /
    # dim_team) did NOT fix.  The engine snapshot-key now resolves
    # player names canonically, but player_team_hltv_id is still per-map from
    # silver.player_states (61 maps still flag != 2 teams as of 2026-06-24,
    # pending the identity fix/backfill).  Remove this guard ONLY after that fix lands AND
    # the gold DQ gate dq_team_exactly_two_per_map is green for all dates.
    team_counts = df.groupby(["match_id", "map_partition"])["team_hltv_id"].nunique()
    valid_maps = team_counts[team_counts == 2].index
    n_bad_teams = int((team_counts != 2).sum())
    if n_bad_teams > 0:
        _w.warn(
            f"load_map_outcomes: dropped {n_bad_teams} maps with != 2 teams after "
            f"tie removal (identity flicker or missing team IDs). "
            f"Raw map count: {n_maps_raw}, tie-maps dropped: {n_tie_maps}, "
            f"team-count bad: {n_bad_teams}.",
            stacklevel=2,
        )
    df = df.set_index(["match_id", "map_partition"]).loc[valid_maps].reset_index()

    # --- Step 4: win-label sanity assertion (M2) ---
    # On a standard CS2 map the winner reaches at least 13 rounds (regulation clinch).
    # Overtime extends this (16, 19, ...), so the real floor is 13.  Any map where
    # the winner has rounds_won < 13 is suspect (truncated parse, forfeit, mis-join)
    # and is dropped with a logged count.
    MIN_WINNER_ROUNDS = 13
    winner_rows = df[df["win_label"] == 1]
    suspect_win_mask = winner_rows["rounds_won"] < MIN_WINNER_ROUNDS
    n_suspect = int(suspect_win_mask.sum())
    if n_suspect > 0:
        suspect_keys = set(
            zip(
                winner_rows.loc[suspect_win_mask, "match_id"],
                winner_rows.loc[suspect_win_mask, "map_partition"],
            )
        )
        sample_key = next(iter(sorted(suspect_keys)))
        _w.warn(
            f"load_map_outcomes: {n_suspect} maps have winner rounds_won < "
            f"{MIN_WINNER_ROUNDS} (suspect labels -- truncated parse, forfeit, "
            f"or mis-join). Dropping. Sample: match_id={sample_key[0]}, "
            f"map_partition={sample_key[1]}",
            stacklevel=2,
        )
        # NIT-1: vectorized drop via MultiIndex.isin (behaviour-identical to the
        # previous row-wise df.apply with Python-set membership, but O(n) not O(n*k)).
        drop_mask = df.set_index(["match_id", "map_partition"]).index.isin(suspect_keys)
        df = df[~drop_mask].copy()

    return df


def load_player_map_membership(duckdb_con) -> pd.DataFrame:
    """Get (match_id, map_partition, player_steam_id, team_hltv_id) for joining.

    Returns DataFrame linking each player to their team on each map.
    """
    q = """
    SELECT
        CAST(match_id AS VARCHAR) AS match_id,
        map_partition,
        match_datetime,
        CAST(player_steam_id AS VARCHAR) AS player_steam_id,
        player_team_hltv_id AS team_hltv_id,
        player_team_id AS team_id,
        rounds_played
    FROM gold_match_player_summary
    WHERE player_team_hltv_id IS NOT NULL
      AND player_steam_id IS NOT NULL
    ORDER BY match_id, map_partition, player_steam_id
    """
    df = duckdb_con.execute(q).fetchdf()
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], utc=True)
    df["match_id"] = df["match_id"].astype(str)
    df["player_steam_id"] = df["player_steam_id"].astype(str)
    return df


def load_team_rankings(duckdb_con) -> pd.DataFrame:
    """Load HLTV team rankings snapshots for tier derivation.

    Returns (snapshot_date, hltv_team_id, hltv_world_rank).
    """
    q = """
    SELECT snapshot_date, hltv_team_id, hltv_world_rank
    FROM platform_pg.hltv_metadata_bronze.fact_team_rankings
    WHERE hltv_team_id IS NOT NULL
      AND hltv_world_rank IS NOT NULL
    ORDER BY snapshot_date, hltv_team_id
    """
    df = duckdb_con.execute(q).fetchdf()
    df["snapshot_date"] = pd.to_datetime(df["snapshot_date"])
    return df
