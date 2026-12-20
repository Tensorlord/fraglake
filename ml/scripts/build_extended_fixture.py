r"""
Build extended fixture input + capture golden outputs from OLD (origin/main) engine.

This script:
1. Loads the existing fixture input
2. Adds new rows covering:
   a. z_score = +inf  (Finding 1: should be treated as z_score_unavailable, NOT observed)
   b. z_score = -inf  (Finding 1: same)
   c. All-NA metadata columns: player_hltv_id=null, opponent_team_name=null across the entire frame
      (Finding 2: 100%-NA column should be object/None, not float64/NaN)
3. Loads OLD aggregate_component_observations from origin/main (injected here as old_engine)
4. Runs OLD aggregate_component_observations on extended input to produce golden_comp
5. Runs OLD run_state_space_rating_updates on golden_comp to produce golden_hist
6. Saves: extended input parquet, golden_comp pickle, golden_hist pickle

Usage:
    PYTHONPATH=. python scripts\build_extended_fixture.py
"""
from __future__ import annotations

import math
import pickle
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# We pull the old engine via git show and exec it as a module
import subprocess
import types


def main() -> None:
    # ---------------------------------------------------------------------------
    # Inject OLD engine from origin/main
    # ---------------------------------------------------------------------------
    ROOT = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(ROOT))

    # Get old engine source
    old_src = subprocess.check_output(
        ["git", "show", "origin/main:ml/player_strength_rating/engine.py"],
        cwd=str(ROOT),
        text=True,
    )

    old_engine = types.ModuleType("old_engine")
    old_engine.__file__ = str(ROOT / "player_strength_rating" / "engine.py")
    # Provide the package context so relative import works
    import player_strength_rating.config as _psr_config
    old_engine.PlayerStrengthConfig = _psr_config.PlayerStrengthConfig
    old_engine.load_player_strength_config = _psr_config.load_player_strength_config

    # Patch the relative import: replace `from .config import ...` with absolute import
    patched_src = old_src.replace(
        "from .config import PlayerStrengthConfig, load_player_strength_config",
        "# (patched) PlayerStrengthConfig and load_player_strength_config already injected",
    )
    # Register the synthetic module in sys.modules before exec: on Python 3.12,
    # dataclasses._is_type() resolves cls.__module__ via sys.modules.get(...) while
    # processing @dataclass-decorated classes defined in the exec'd source, and
    # raises AttributeError on None if the module isn't registered.
    sys.modules["old_engine"] = old_engine
    exec(compile(patched_src, "<old_engine>", "exec"), old_engine.__dict__)

    print("Old engine loaded OK")
    print("OLD aggregate_component_observations:", old_engine.aggregate_component_observations)

    # ---------------------------------------------------------------------------
    # Load config
    # ---------------------------------------------------------------------------
    from player_strength_rating.config import load_player_strength_config
    rating_cfg = load_player_strength_config()
    print("config_hash:", rating_cfg.config_hash)

    # ---------------------------------------------------------------------------
    # Load existing (pristine) fixture base
    # ---------------------------------------------------------------------------
    # Read from the read-only pristine seed (923 rows, no markers) rather than the
    # extended output path, so this script is idempotent: it never reads its own
    # prior output. The extended result (with the 99999xxx marker rows) is written
    # below to engine_vectorization_fixture_input.parquet, which is the file the
    # equality test (test_engine_vectorization_equality.py) actually consumes.
    DATA_DIR = ROOT / "tests" / "data"
    existing = pd.read_parquet(DATA_DIR / "engine_vectorization_fixture_base.parquet")
    print("Existing fixture shape:", existing.shape)

    # Verify no inf z_score in existing fixture
    assert not np.isinf(existing["z_score"].dropna()).any(), "Existing fixture already has inf z!"
    assert existing["player_hltv_id"].notna().all(), "Existing fixture already has null player_hltv_id!"
    assert existing["opponent_team_name"].notna().all(), "Existing fixture already has null opponent_team_name!"

    # ---------------------------------------------------------------------------
    # Build new rows: inf z_score cases (Finding 1)
    # ---------------------------------------------------------------------------
    # Use a dedicated player_steam_id and a fresh match to avoid collisions
    # We need one row per component/metric to exercise inf z for the 'trading' component
    # (trading has 2 metrics: trade_kill_conversion_rate, traded_death_rate)
    # We'll add:
    #  - Player 99999001: trading component with z_score=+inf on one metric (is_observed=True, good effective_n)
    #  - Player 99999002: trading component with z_score=-inf on one metric
    # Both should be treated as z_score_unavailable (skipped) by old code.

    # Use a reference row from existing for column structure
    ref_row = existing.iloc[0].copy()

    INF_MATCH_ID = int(existing["match_id"].max()) + 9001
    INF_MAP_PARTITION = int(existing["map_partition"].max()) + 9001
    INF_MATCH_KEY = int(existing["match_key"].max()) + 9001
    INF_MATCH_DATETIME = pd.Timestamp("2026-05-01 10:00:00", tz="UTC")
    INF_MATCH_DATE = pd.Timestamp("2026-05-01")

    def make_base_row(player_steam_id: int) -> dict:
        """Build a base row dict with all metadata columns."""
        return {
            "rating_version": rating_cfg.rating_version,
            "config_hash": rating_cfg.config_hash,
            "match_id": INF_MATCH_ID,
            "map_partition": INF_MAP_PARTITION,
            "match_key": INF_MATCH_KEY,
            "match_date": INF_MATCH_DATE,
            "match_datetime": INF_MATCH_DATETIME,
            "map_name": "de_inf",
            "event_key": 9999,
            "event_name": "Inf Test Event",
            "player_steam_id": player_steam_id,
            # These will be ALL-NULL in the all-NA fixture variant; here they have values
            "player_hltv_id": pd.array([77777], dtype="Int32")[0],
            "player_canonical_name": "inftest_player",
            "player_identity_status": "mapped",
            "player_name": "InfTestPlayer",
            "observation_context": "all",
            "side_context": "all",
            "player_team_hltv_id": pd.array([8888], dtype="Int32")[0],
            "player_team_name": "InfTestTeam",
            "opponent_team_hltv_id": pd.array([9999], dtype="Int64")[0],
            "opponent_team_name": "InfTestOpponent",
            # score columns
            "actual_value": 0.5,
            "opportunities": 15.0,
            "effective_n": 15.0,
            "is_observed": True,
            "availability_reason": None,
            "team_rank_asof": pd.array([10], dtype="Int32")[0],
            "team_points_asof": pd.array([1000], dtype="Int32")[0],
            "team_rank_is_observed": True,
            "team_rank_availability_reason": None,
            "opponent_rank_asof": pd.array([20], dtype="Int32")[0],
            "opponent_points_asof": pd.array([800], dtype="Int32")[0],
            "opponent_rank_is_observed": True,
            "opponent_rank_availability_reason": None,
            "rank_diff_team_minus_opponent": pd.array([-10], dtype="Int32")[0],
            "points_diff_team_minus_opponent": pd.array([200], dtype="Int32")[0],
            "expected_value": 0.5,
            "residual": 0.0,
            "residual_std": 1.0,
            "expected_model_version": "v1",
            "expected_model_config_hash": "abc123",
        }

    # Player 99999001: trading, +inf z on trade_kill_conversion_rate; normal z on traded_death_rate
    player_inf_pos_id = 99999001
    base_inf_pos = make_base_row(player_inf_pos_id)

    row_inf_pos_1 = {**base_inf_pos, "component": "trading", "metric_id": "trade_kill_conversion_rate", "z_score": float("inf")}
    row_inf_pos_2 = {**base_inf_pos, "component": "trading", "metric_id": "traded_death_rate", "z_score": 0.5}

    # Player 99999002: trading, -inf z on traded_death_rate; normal z on trade_kill_conversion_rate
    player_inf_neg_id = 99999002
    base_inf_neg = make_base_row(player_inf_neg_id)

    row_inf_neg_1 = {**base_inf_neg, "component": "trading", "metric_id": "trade_kill_conversion_rate", "z_score": 0.5}
    row_inf_neg_2 = {**base_inf_neg, "component": "trading", "metric_id": "traded_death_rate", "z_score": float("-inf")}

    # Player 99999003: sniping, BOTH metrics are +inf (only 1 metric for sniping: awp_kill_share)
    # Actually sniping has only 1 metric: awp_kill_share. So inf z → whole component skipped.
    player_inf_snipe_id = 99999003
    base_inf_snipe = make_base_row(player_inf_snipe_id)
    row_inf_snipe = {**base_inf_snipe, "component": "sniping", "metric_id": "awp_kill_share", "z_score": float("inf")}

    inf_rows = [row_inf_pos_1, row_inf_pos_2, row_inf_neg_1, row_inf_neg_2, row_inf_snipe]

    # ---------------------------------------------------------------------------
    # Build all-NA metadata rows (Finding 2)
    # All rows in a "slice" have player_hltv_id=None and opponent_team_name=None
    # We need ALL rows across the entire frame to be NA for the test to trigger.
    # Strategy: build a SEPARATE small fixture where ALL rows have these null.
    # Then concatenate it as a distinct set of observations with different player IDs.
    # ---------------------------------------------------------------------------
    # Player 99999010: combat component with all metadata nulled
    # We'll set player_hltv_id=pd.NA and opponent_team_name=None across all rows

    NULL_MATCH_ID = INF_MATCH_ID + 1
    NULL_MAP_PARTITION = INF_MAP_PARTITION + 1
    NULL_MATCH_KEY = INF_MATCH_KEY + 1
    NULL_MATCH_DATETIME = pd.Timestamp("2026-05-02 10:00:00", tz="UTC")
    NULL_MATCH_DATE = pd.Timestamp("2026-05-02")

    def make_null_meta_row(player_steam_id: int, component: str, metric_id: str, z_score: float) -> dict:
        return {
            "rating_version": rating_cfg.rating_version,
            "config_hash": rating_cfg.config_hash,
            "match_id": NULL_MATCH_ID,
            "map_partition": NULL_MAP_PARTITION,
            "match_key": NULL_MATCH_KEY,
            "match_date": NULL_MATCH_DATE,
            "match_datetime": NULL_MATCH_DATETIME,
            "map_name": "de_null_meta",
            "event_key": 9998,
            "event_name": "NullMeta Test Event",
            "player_steam_id": player_steam_id,
            # ALL-NULL metadata columns — every row in this slice is null
            "player_hltv_id": pd.NA,       # Int32 nullable → should become object/None in old code
            "player_canonical_name": None,
            "player_identity_status": None,
            "player_name": None,
            "observation_context": "all",
            "side_context": "all",
            "player_team_hltv_id": pd.NA,  # Int32 nullable
            "player_team_name": None,
            "opponent_team_hltv_id": pd.NA,  # Int64 nullable
            "opponent_team_name": None,       # object, but all null
            # component / metric (required by aggregate_component_observations)
            "component": component,
            "metric_id": metric_id,
            # scores
            "actual_value": 0.5,
            "opportunities": 15.0,
            "effective_n": 15.0,
            "is_observed": True,
            "availability_reason": None,
            "team_rank_asof": pd.NA,
            "team_points_asof": pd.NA,
            "team_rank_is_observed": True,
            "team_rank_availability_reason": None,
            "opponent_rank_asof": pd.NA,
            "opponent_points_asof": pd.NA,
            "opponent_rank_is_observed": True,
            "opponent_rank_availability_reason": None,
            "rank_diff_team_minus_opponent": pd.NA,
            "points_diff_team_minus_opponent": pd.NA,
            "expected_value": 0.5,
            "residual": 0.0,
            "residual_std": 1.0,
            "z_score": z_score,
            "expected_model_version": "v1",
            "expected_model_config_hash": "abc123",
        }

    # Two players, combat component (3 metrics), all null metadata
    null_meta_rows = []
    for pid in [99999010, 99999011]:
        null_meta_rows.append(make_null_meta_row(pid, "combat", "damage_per_round", 0.5))
        null_meta_rows.append(make_null_meta_row(pid, "combat", "kills_per_round", 0.7))
        null_meta_rows.append(make_null_meta_row(pid, "combat", "survival_rate", -0.3))

    # ---------------------------------------------------------------------------
    # Combine: existing + inf_rows + null_meta_rows
    # ---------------------------------------------------------------------------
    inf_df = pd.DataFrame(inf_rows)
    null_meta_df = pd.DataFrame(null_meta_rows)

    # Cast dtypes to match existing fixture
    for col in ["player_hltv_id", "player_team_hltv_id", "team_rank_asof", "team_points_asof",
                "opponent_rank_asof", "opponent_points_asof", "rank_diff_team_minus_opponent",
                "points_diff_team_minus_opponent"]:
        if col in inf_df.columns:
            inf_df[col] = inf_df[col].astype("Int32")
        if col in null_meta_df.columns:
            null_meta_df[col] = null_meta_df[col].astype("Int32")

    for col in ["opponent_team_hltv_id"]:
        if col in inf_df.columns:
            inf_df[col] = inf_df[col].astype("Int64")
        if col in null_meta_df.columns:
            null_meta_df[col] = null_meta_df[col].astype("Int64")

    inf_df["match_datetime"] = pd.to_datetime(inf_df["match_datetime"], utc=True)
    null_meta_df["match_datetime"] = pd.to_datetime(null_meta_df["match_datetime"], utc=True)

    # Align columns to existing
    all_cols = list(existing.columns)
    for col in all_cols:
        if col not in inf_df.columns:
            inf_df[col] = None
        if col not in null_meta_df.columns:
            null_meta_df[col] = None

    inf_df = inf_df[all_cols]
    null_meta_df = null_meta_df[all_cols]

    # Cast match_date
    inf_df["match_date"] = pd.to_datetime(inf_df["match_date"])
    null_meta_df["match_date"] = pd.to_datetime(null_meta_df["match_date"])

    extended = pd.concat([existing, inf_df, null_meta_df], ignore_index=True)
    print("Extended fixture shape:", extended.shape)

    # Verify inf z rows are present
    inf_zs = extended["z_score"].dropna()
    assert (inf_zs == float("inf")).any(), "Missing +inf z_score!"
    assert (inf_zs == float("-inf")).any(), "Missing -inf z_score!"
    print("inf z_score rows confirmed present")

    # Verify null metadata rows are present
    null_hltv = extended[extended["player_steam_id"].isin([99999010, 99999011])]
    assert null_hltv["player_hltv_id"].isna().all(), "player_hltv_id should be all-null for null_meta players"
    assert null_hltv["opponent_team_name"].isna().all(), "opponent_team_name should be all-null for null_meta players"
    print("All-null metadata rows confirmed")

    # ---------------------------------------------------------------------------
    # Save extended fixture input (parquet)
    # ---------------------------------------------------------------------------
    extended.to_parquet(DATA_DIR / "engine_vectorization_fixture_input.parquet", index=False)
    print(f"Saved extended fixture: {DATA_DIR / 'engine_vectorization_fixture_input.parquet'}")

    # ---------------------------------------------------------------------------
    # Run OLD aggregate_component_observations on extended input → golden_comp
    # ---------------------------------------------------------------------------
    print("\nRunning OLD aggregate_component_observations on extended fixture...")
    golden_comp = old_engine.aggregate_component_observations(extended, rating_config=rating_cfg)
    print("golden_comp shape:", golden_comp.shape)
    print()

    # Verify inf z rows → should be z_score_unavailable (skipped)
    inf_comp = golden_comp[golden_comp["player_steam_id"].isin([99999001, 99999002, 99999003])]
    print("Inf z component rows:")
    print(inf_comp[["player_steam_id", "component", "component_observed", "component_skip_reason",
                   "metric_availability"]].to_string())
    print()

    # Verify null-meta rows
    null_comp = golden_comp[golden_comp["player_steam_id"].isin([99999010, 99999011])]
    print("Null meta component rows:")
    print(null_comp[["player_steam_id", "component", "component_observed",
                      "player_hltv_id", "opponent_team_name"]].to_string())
    print()
    print("null player_hltv_id dtype:", null_comp["player_hltv_id"].dtype)
    print("null player_hltv_id values:", null_comp["player_hltv_id"].tolist())
    print("null opponent_team_name dtype:", null_comp["opponent_team_name"].dtype)
    print("null opponent_team_name values:", null_comp["opponent_team_name"].tolist())
    print()

    # ---------------------------------------------------------------------------
    # Run OLD run_state_space_rating_updates on golden_comp → golden_hist
    # ---------------------------------------------------------------------------
    print("Running OLD run_state_space_rating_updates on golden_comp...")
    golden_hist = old_engine.run_state_space_rating_updates(golden_comp, rating_config=rating_cfg)
    print("golden_hist shape:", golden_hist.shape)

    # ---------------------------------------------------------------------------
    # Save goldens
    # ---------------------------------------------------------------------------
    with open(DATA_DIR / "engine_vectorization_golden_comp.pkl", "wb") as f:
        pickle.dump(golden_comp, f, protocol=pickle.HIGHEST_PROTOCOL)
    print(f"Saved golden_comp: {DATA_DIR / 'engine_vectorization_golden_comp.pkl'}")

    with open(DATA_DIR / "engine_vectorization_golden_hist.pkl", "wb") as f:
        pickle.dump(golden_hist, f, protocol=pickle.HIGHEST_PROTOCOL)
    print(f"Saved golden_hist: {DATA_DIR / 'engine_vectorization_golden_hist.pkl'}")

    print("\nDone. Extended fixture + goldens from OLD code saved.")
    print("config_hash confirmed:", rating_cfg.config_hash)


if __name__ == "__main__":
    main()
