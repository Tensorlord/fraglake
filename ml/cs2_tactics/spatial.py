"""Spatial occupancy grids and map-normalized movement features for CS2 tactics."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Any, Mapping, Sequence

import pandas as pd

from .extraction import (
    AssetWriter,
    CsvAssetWriter,
    CsvDirectorySource,
    ExtractionAssetResult,
    ExtractionError,
    ExtractionRunResult,
    ExtractionSource,
    PartitionFilter,
)
from .semantic_contract import CANONICAL_MAP_BUCKETS, TACTICS_CONTRACT
from .state_windows import normalize_map_semantic_bucket


ROUND_KEY_COLUMNS = ["match_id", "map_partition", "round_num"]
MATCH_KEY_COLUMNS = ["match_id", "map_partition"]
SPATIAL_OCCUPANCY_GRID_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["spatial_occupancy_grid"]["columns"]
]
SPATIAL_MART_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["spatial_mart"]["columns"]]
SPATIAL_OCCUPANCY_GRID_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["spatial_occupancy_grid"]["partition_keys"]
SPATIAL_MART_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["spatial_mart"]["partition_keys"]
SPATIAL_BASE_TABLES = ("round_index", "lineup_index")
SPATIAL_WINDOW_TABLES = ("team_state_windows", "player_state_windows")
GRID_COLUMN_COUNT = 8
PHASE_BUCKET_ORDER = {"freeze_end": 0, "opening_duel_response": 1, "postplant": 2}
CT_DEPTH_WEIGHTS = {
    "spawn": 0.0,
    "site_A": 0.2,
    "site_B": 0.2,
    "rotation": 0.45,
    "mid": 0.7,
    "approach_A": 1.0,
    "approach_B": 1.0,
}
T_DEPTH_WEIGHTS = {
    "spawn": 0.0,
    "approach_A": 0.45,
    "approach_B": 0.45,
    "mid": 0.55,
    "rotation": 0.7,
    "site_A": 1.0,
    "site_B": 1.0,
}
AGGRESSIVE_BUCKETS = {
    "CT": {"approach_A", "approach_B", "mid"},
    "T": {"site_A", "site_B", "mid"},
}
PASSIVE_BUCKETS = {
    "CT": {"site_A", "site_B", "spawn", "rotation"},
    "T": {"spawn", "approach_A", "approach_B", "rotation"},
}


@dataclass
class SpatialAssetReport:
    row_count: int
    rounds_materialized: int
    unique_grid_cells: int
    unresolved_semantic_buckets: int

    def to_dict(self) -> dict[str, int]:
        return {
            "row_count": self.row_count,
            "rounds_materialized": self.rounds_materialized,
            "unique_grid_cells": self.unique_grid_cells,
            "unresolved_semantic_buckets": self.unresolved_semantic_buckets,
        }


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


def _sort_frame(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.reset_index(drop=True)
    return frame.sort_values(list(columns)).reset_index(drop=True)


def _normalize_text_token(value: Any) -> str:
    return "".join(character if character.isalnum() else " " for character in str(value).strip().lower()).strip()


def _grid_row(bucket: str) -> int:
    return CANONICAL_MAP_BUCKETS.index(bucket)


def _grid_col(map_name: str, bucket: str, callout_label: str) -> int:
    payload = f"{map_name}|{bucket}|{callout_label}"
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return int(digest[:8], 16) % GRID_COLUMN_COUNT


def _grid_cell_id(map_name: str, bucket: str, callout_label: str) -> str:
    payload = f"{map_name}|{bucket}|{callout_label}"
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return f"{map_name}:{bucket}:{digest[:12]}"


def _alive_state_bucket(enemy_alive_mean: Any) -> str:
    if pd.isna(enemy_alive_mean):
        return "enemy_alive_unknown"
    rounded = int(round(float(enemy_alive_mean)))
    if rounded >= 5:
        return "enemy_alive_5"
    if rounded == 4:
        return "enemy_alive_4"
    return "enemy_alive_3_or_less"


def _resolve_team_window_context(team_state_windows: pd.DataFrame) -> pd.DataFrame:
    _require_columns(
        team_state_windows,
        "team_state_windows",
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "window_name",
            "alive_count_mean",
        ],
    )

    team_window_context = team_state_windows[
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "window_name",
            "alive_count_mean",
        ]
    ].drop_duplicates()
    enemy_context = team_window_context.rename(
        columns={
            "team": "enemy_team",
            "clan_name": "enemy_clan_name",
            "lineup_id": "enemy_lineup_id",
            "lineup_index": "enemy_lineup_index",
            "alive_count_mean": "enemy_alive_mean",
        }
    )
    merged = team_window_context.merge(
        enemy_context,
        on=["match_date", "match_id", "map_partition", "round_num", "map_name", "window_name"],
        how="left",
    )
    merged = merged.loc[merged["team"] != merged["enemy_team"]].copy()
    merged["phase_bucket"] = merged["window_name"]
    merged["alive_state_bucket"] = merged["enemy_alive_mean"].map(_alive_state_bucket)
    return merged[
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "window_name",
            "phase_bucket",
            "enemy_alive_mean",
            "alive_state_bucket",
        ]
    ].reset_index(drop=True)


def _build_spatial_occupancy_grid(
    player_state_windows: pd.DataFrame,
    *,
    team_window_context: pd.DataFrame,
) -> tuple[pd.DataFrame, SpatialAssetReport]:
    _require_columns(
        player_state_windows,
        "player_state_windows",
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "window_name",
            "player_token",
            "raw_place_name",
            "map_semantic_bucket",
            "occupancy_share",
            "alive_share",
        ],
    )

    occupancy = player_state_windows.copy()
    occupancy["phase_bucket"] = occupancy["window_name"]
    occupancy["map_semantic_bucket"] = occupancy["map_semantic_bucket"].where(
        occupancy["map_semantic_bucket"].notna(),
        occupancy["raw_place_name"].map(normalize_map_semantic_bucket),
    )
    unresolved_semantic_buckets = int(occupancy["map_semantic_bucket"].isna().sum())
    occupancy = occupancy.loc[occupancy["map_semantic_bucket"].isin(CANONICAL_MAP_BUCKETS)].copy()
    occupancy = occupancy.merge(
        team_window_context,
        on=[
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "window_name",
            "phase_bucket",
        ],
        how="left",
    )
    occupancy["alive_state_bucket"] = occupancy["alive_state_bucket"].fillna("enemy_alive_unknown")
    occupancy["grid_cell_label"] = occupancy["raw_place_name"].map(_normalize_text_token)
    occupancy["grid_cell_label"] = occupancy["grid_cell_label"].where(
        occupancy["grid_cell_label"].astype(bool),
        occupancy["map_semantic_bucket"],
    )
    occupancy["grid_row"] = occupancy["map_semantic_bucket"].map(_grid_row).astype(int)
    occupancy["grid_col"] = occupancy.apply(
        lambda row: _grid_col(str(row["map_name"]), str(row["map_semantic_bucket"]), str(row["grid_cell_label"])),
        axis=1,
    )
    occupancy["grid_cell_id"] = occupancy.apply(
        lambda row: _grid_cell_id(str(row["map_name"]), str(row["map_semantic_bucket"]), str(row["grid_cell_label"])),
        axis=1,
    )
    occupancy["occupancy_value"] = occupancy["occupancy_share"].astype(float)
    occupancy["alive_value"] = occupancy["alive_share"].astype(float)

    grouped = (
        occupancy.groupby(
            [
                "match_date",
                "match_id",
                "map_partition",
                "round_num",
                "map_name",
                "lineup_id",
                "lineup_index",
                "clan_name",
                "team",
                "player_token",
                "phase_bucket",
                "alive_state_bucket",
                "map_semantic_bucket",
                "grid_cell_id",
                "grid_cell_label",
                "grid_row",
                "grid_col",
            ],
            sort=True,
            dropna=False,
        )
        .agg(
            occupancy_value=("occupancy_value", "sum"),
            alive_value=("alive_value", "sum"),
        )
        .reset_index()
    )

    report = SpatialAssetReport(
        row_count=len(grouped),
        rounds_materialized=int(grouped[ROUND_KEY_COLUMNS].drop_duplicates().shape[0]),
        unique_grid_cells=int(grouped["grid_cell_id"].nunique()),
        unresolved_semantic_buckets=unresolved_semantic_buckets,
    )
    return _sort_frame(
        grouped[SPATIAL_OCCUPANCY_GRID_COLUMNS],
        SPATIAL_OCCUPANCY_GRID_PARTITION_KEYS + ["round_num", "team", "phase_bucket", "player_token", "grid_cell_id"],
    ), report


def _dominant_bucket_rows(bucket_occupancy: pd.DataFrame) -> pd.DataFrame:
    if bucket_occupancy.empty:
        return pd.DataFrame(
            columns=[
                "match_date",
                "match_id",
                "map_partition",
                "round_num",
                "map_name",
                "lineup_id",
                "lineup_index",
                "clan_name",
                "team",
                "phase_bucket",
                "alive_state_bucket",
                "dominant_bucket",
            ]
        )

    ordered = bucket_occupancy.copy()
    ordered["_phase_order"] = ordered["phase_bucket"].map(PHASE_BUCKET_ORDER).fillna(len(PHASE_BUCKET_ORDER))
    ordered["_bucket_order"] = ordered["map_semantic_bucket"].map(CANONICAL_MAP_BUCKETS.index)
    ordered = ordered.sort_values(
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "team",
            "_phase_order",
            "occupancy_value",
            "_bucket_order",
        ],
        ascending=[True, True, True, True, True, True, True, True, False, True],
    )
    dominant = (
        ordered.groupby(
            [
                "match_date",
                "match_id",
                "map_partition",
                "round_num",
                "map_name",
                "lineup_id",
                "lineup_index",
                "clan_name",
                "team",
                "phase_bucket",
                "alive_state_bucket",
            ],
            as_index=False,
            sort=False,
        )
        .first()
        .rename(columns={"map_semantic_bucket": "dominant_bucket"})
    )
    dominant["_phase_order"] = dominant["phase_bucket"].map(PHASE_BUCKET_ORDER).fillna(len(PHASE_BUCKET_ORDER))
    dominant = dominant.sort_values(
        ["match_date", "match_id", "map_partition", "round_num", "map_name", "lineup_id", "team", "_phase_order"]
    ).reset_index(drop=True)
    dominant["previous_dominant_bucket"] = dominant.groupby(
        ["match_date", "match_id", "map_partition", "round_num", "map_name", "lineup_id", "team"]
    )["dominant_bucket"].shift(1)
    dominant["rotation_bucket"] = dominant.apply(
        lambda row: "hold"
        if pd.isna(row["previous_dominant_bucket"]) or row["previous_dominant_bucket"] == row["dominant_bucket"]
        else f"{row['previous_dominant_bucket']}_to_{row['dominant_bucket']}",
        axis=1,
    )
    return dominant[
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "phase_bucket",
            "alive_state_bucket",
            "rotation_bucket",
        ]
    ].reset_index(drop=True)


def _team_metrics(occupancy_grid: pd.DataFrame) -> pd.DataFrame:
    phase_keys = [
        "match_date",
        "match_id",
        "map_partition",
        "round_num",
        "map_name",
        "lineup_id",
        "lineup_index",
        "clan_name",
        "team",
        "phase_bucket",
        "alive_state_bucket",
    ]
    player_counts = (
        occupancy_grid.groupby(phase_keys, sort=True, dropna=False)["player_token"]
        .nunique()
        .reset_index(name="player_count")
    )
    per_player_bucket = (
        occupancy_grid.groupby(phase_keys + ["map_semantic_bucket", "player_token"], sort=True, dropna=False)
        .agg(bucket_occupancy=("occupancy_value", "sum"))
        .reset_index()
    )
    bucket_occupancy = (
        per_player_bucket.groupby(phase_keys + ["map_semantic_bucket"], sort=True, dropna=False)
        .agg(
            occupancy_sum=("bucket_occupancy", "sum"),
            occupied_players=("player_token", "nunique"),
        )
        .reset_index()
        .merge(player_counts, on=phase_keys, how="left")
    )
    bucket_occupancy["player_count"] = bucket_occupancy["player_count"].clip(lower=1)
    bucket_occupancy["occupancy_value"] = bucket_occupancy["occupancy_sum"] / bucket_occupancy["player_count"]

    def _push_metrics(frame: pd.DataFrame) -> pd.Series:
        team = str(frame.name[8]) if isinstance(frame.name, tuple) else str(frame["team"].iloc[0])
        depth_weights = CT_DEPTH_WEIGHTS if team == "CT" else T_DEPTH_WEIGHTS
        aggressive_buckets = AGGRESSIVE_BUCKETS.get(team, set())
        passive_buckets = PASSIVE_BUCKETS.get(team, set())

        occupancy_share = frame.set_index("map_semantic_bucket")["occupancy_value"]
        push_depth = float(
            sum(occupancy_share.get(bucket, 0.0) * depth_weights.get(bucket, 0.0) for bucket in CANONICAL_MAP_BUCKETS)
        )
        passive_hold_share = float(sum(occupancy_share.get(bucket, 0.0) for bucket in passive_buckets))

        aggressive = frame.loc[frame["map_semantic_bucket"].isin(aggressive_buckets)].copy()
        occupied_aggressive_buckets = int((aggressive["occupied_players"] > 0).sum())
        coordinated_pushes = int((aggressive["occupied_players"] >= 2).sum())
        multi_player_push_frequency = (
            coordinated_pushes / occupied_aggressive_buckets if occupied_aggressive_buckets else 0.0
        )

        site_total = float(
            occupancy_share.get("site_A", 0.0) + occupancy_share.get("site_B", 0.0)
        )
        return pd.Series(
            {
                "push_depth": push_depth,
                "passive_hold_share": passive_hold_share,
                "multi_player_push_frequency": multi_player_push_frequency,
                "ct_site_total": site_total,
            }
        )

    metrics = (
        bucket_occupancy.groupby(phase_keys, sort=True, dropna=False)
        .apply(_push_metrics, include_groups=False)
        .reset_index()
    )
    rotations = _dominant_bucket_rows(bucket_occupancy)
    return bucket_occupancy.merge(metrics, on=phase_keys, how="left").merge(rotations, on=phase_keys, how="left")


def _build_spatial_mart(
    occupancy_grid: pd.DataFrame,
) -> tuple[pd.DataFrame, SpatialAssetReport]:
    bucket_metrics = _team_metrics(occupancy_grid)
    bucket_metrics["ct_site_responsibility_share"] = bucket_metrics.apply(
        lambda row: float(row["occupancy_value"] / row["ct_site_total"])
        if row["team"] == "CT" and row["map_semantic_bucket"] in {"site_A", "site_B"} and row["ct_site_total"] > 0
        else 0.0,
        axis=1,
    )

    spatial_mart = bucket_metrics[
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "phase_bucket",
            "alive_state_bucket",
            "map_semantic_bucket",
            "occupancy_value",
            "rotation_bucket",
            "ct_site_responsibility_share",
            "push_depth",
            "multi_player_push_frequency",
            "passive_hold_share",
        ]
    ].copy()
    spatial_mart["rotation_bucket"] = spatial_mart["rotation_bucket"].fillna("hold")

    report = SpatialAssetReport(
        row_count=len(spatial_mart),
        rounds_materialized=int(spatial_mart[ROUND_KEY_COLUMNS].drop_duplicates().shape[0]),
        unique_grid_cells=int(occupancy_grid["grid_cell_id"].nunique()),
        unresolved_semantic_buckets=0,
    )
    return _sort_frame(
        spatial_mart[SPATIAL_MART_COLUMNS],
        SPATIAL_MART_PARTITION_KEYS + ["round_num", "team", "phase_bucket", "map_semantic_bucket"],
    ), report


def build_spatial_assets(
    source_tables: Mapping[str, pd.DataFrame],
) -> tuple[pd.DataFrame, SpatialAssetReport, pd.DataFrame, SpatialAssetReport]:
    round_index = source_tables["round_index"].copy()
    lineup_index = source_tables["lineup_index"].copy()
    team_state_windows = source_tables["team_state_windows"].copy()
    player_state_windows = source_tables["player_state_windows"].copy()

    _require_columns(round_index, "round_index", ["match_date", "match_id", "map_partition", "round_num", "map_name"])
    _require_columns(lineup_index, "lineup_index", ["match_id", "map_partition", "lineup_id", "lineup_index", "clan_name", "team"])

    allowed_rounds = round_index[ROUND_KEY_COLUMNS].drop_duplicates()
    player_state_windows = player_state_windows.merge(allowed_rounds, on=ROUND_KEY_COLUMNS, how="inner")
    team_state_windows = team_state_windows.merge(allowed_rounds, on=ROUND_KEY_COLUMNS, how="inner")

    lineup_keys = lineup_index[
        ["match_id", "map_partition", "lineup_id", "lineup_index", "clan_name", "team"]
    ].drop_duplicates()
    player_state_windows = player_state_windows.merge(
        lineup_keys,
        on=["match_id", "map_partition", "lineup_id", "lineup_index", "clan_name", "team"],
        how="inner",
    )
    team_state_windows = team_state_windows.merge(
        lineup_keys,
        on=["match_id", "map_partition", "lineup_id", "lineup_index", "clan_name", "team"],
        how="inner",
    )

    team_window_context = _resolve_team_window_context(team_state_windows)
    occupancy_grid, occupancy_report = _build_spatial_occupancy_grid(
        player_state_windows,
        team_window_context=team_window_context,
    )
    spatial_mart, spatial_report = _build_spatial_mart(occupancy_grid)
    return occupancy_grid, occupancy_report, spatial_mart, spatial_report


@dataclass
class SpatialExtractionRunner:
    base_asset_source: ExtractionSource
    window_asset_source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        source_tables = {
            table_name: self.base_asset_source.read_table(table_name, effective_filter)
            for table_name in SPATIAL_BASE_TABLES
        }
        source_tables.update(
            {
                table_name: self.window_asset_source.read_table(table_name, effective_filter)
                for table_name in SPATIAL_WINDOW_TABLES
            }
        )
        occupancy_grid, occupancy_report, spatial_mart, spatial_report = build_spatial_assets(source_tables)

        occupancy_path = self.writer.write_asset(
            "spatial_occupancy_grid",
            occupancy_grid,
            SPATIAL_OCCUPANCY_GRID_PARTITION_KEYS + ["round_num", "team", "phase_bucket", "player_token", "grid_cell_id"],
            mode,
            effective_filter,
        )
        spatial_path = self.writer.write_asset(
            "spatial_mart",
            spatial_mart,
            SPATIAL_MART_PARTITION_KEYS + ["round_num", "team", "phase_bucket", "map_semantic_bucket"],
            mode,
            effective_filter,
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=effective_filter,
            assets={
                "spatial_occupancy_grid": ExtractionAssetResult(
                    asset_name="spatial_occupancy_grid",
                    row_count=len(occupancy_grid),
                    output_path=occupancy_path,
                    completeness_report=occupancy_report.to_dict(),
                ),
                "spatial_mart": ExtractionAssetResult(
                    asset_name="spatial_mart",
                    row_count=len(spatial_mart),
                    output_path=spatial_path,
                    completeness_report=spatial_report.to_dict(),
                ),
            },
        )


__all__ = [
    "CsvAssetWriter",
    "CsvDirectorySource",
    "GRID_COLUMN_COUNT",
    "PartitionFilter",
    "SPATIAL_MART_COLUMNS",
    "SPATIAL_OCCUPANCY_GRID_COLUMNS",
    "SpatialExtractionRunner",
    "build_spatial_assets",
]
