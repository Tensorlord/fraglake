"""Reusable fixed-window state aggregation for CS2 tactics assets.

This module keeps raw team/player state scans inside the extraction layer while
anchoring each phase window from cached round_index metadata. Downstream marts
should consume the emitted window assets instead of rescanning raw tick tables.
"""

from __future__ import annotations

from dataclasses import dataclass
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
from .semantic_contract import TACTICS_CONTRACT, resolve_player_identity_token


DEFAULT_TICK_RATE = 64
ROUND_KEY_COLUMNS = ["match_id", "map_partition", "round_num"]
MATCH_KEY_COLUMNS = ["match_id", "map_partition"]
LINEUP_JOIN_COLUMNS = [*MATCH_KEY_COLUMNS, "clan_name", "team"]
ROUND_CONTEXT_COLUMNS = [
    "match_date",
    "match_id",
    "map_partition",
    "round_num",
    "map_name",
    "bomb_site",
    "freeze_end_tick",
    "plant_tick",
    "first_kill_tick",
    "first_kill_attacker_side",
    "first_kill_victim_side",
]
TEAM_STATE_WINDOW_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["team_state_windows"]["columns"]]
PLAYER_STATE_WINDOW_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["player_state_windows"]["columns"]]
TEAM_STATE_WINDOW_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["team_state_windows"]["partition_keys"]
PLAYER_STATE_WINDOW_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["player_state_windows"]["partition_keys"]
STATE_WINDOW_BASE_TABLES = ("round_index", "lineup_index")
STATE_WINDOW_RAW_TABLES = ("team_states", "player_states")


@dataclass(frozen=True)
class StateWindowDefinition:
    name: str
    anchor_column: str
    duration_seconds: int
    required_round_columns: tuple[str, ...]
    anchor_source: str = "round_index"
    requires_bomb_plant: bool = False

    @property
    def duration_ticks(self) -> int:
        return self.duration_seconds * DEFAULT_TICK_RATE

    def eligible_rounds(self, round_index: pd.DataFrame) -> pd.DataFrame:
        eligible = round_index.copy()
        eligible = eligible.loc[eligible[self.anchor_column].notna()].copy()
        if self.requires_bomb_plant:
            eligible = eligible.loc[eligible["bomb_site"].notna() & eligible["plant_tick"].notna()].copy()
        return eligible.reset_index(drop=True)


STATE_WINDOW_DEFINITIONS = (
    StateWindowDefinition(
        name="freeze_end",
        anchor_column="freeze_end_tick",
        duration_seconds=25,
        required_round_columns=("freeze_end_tick",),
    ),
    StateWindowDefinition(
        name="opening_duel_response",
        anchor_column="first_kill_tick",
        duration_seconds=20,
        required_round_columns=("first_kill_tick", "first_kill_attacker_side", "first_kill_victim_side"),
    ),
    StateWindowDefinition(
        name="postplant",
        anchor_column="plant_tick",
        duration_seconds=20,
        required_round_columns=("plant_tick", "bomb_site"),
        requires_bomb_plant=True,
    ),
)


@dataclass(frozen=True)
class StateWindowDependency:
    window_name: str
    anchor_source: str
    raw_state_tables: tuple[str, ...]
    description: str


def describe_state_window_dependencies() -> tuple[StateWindowDependency, ...]:
    return (
        StateWindowDependency(
            window_name="freeze_end",
            anchor_source="round_index.freeze_end_tick",
            raw_state_tables=("team_states", "player_states"),
            description="Read cached freeze anchors from round_index, then scan team_states and player_states only inside the post-freeze window.",
        ),
        StateWindowDependency(
            window_name="opening_duel_response",
            anchor_source="round_index.first_kill_tick",
            raw_state_tables=("team_states", "player_states"),
            description="Read the first non-team kill anchor from round_index, then aggregate state tables for the next 20 seconds.",
        ),
        StateWindowDependency(
            window_name="postplant",
            anchor_source="round_index.plant_tick",
            raw_state_tables=("team_states", "player_states"),
            description="Use cached plant anchors from round_index and only materialize windows for bomb-planted rounds.",
        ),
    )


@dataclass
class StateWindowAssetReport:
    row_count: int
    windows_materialized: int
    rounds_missing_lineup: int
    rounds_missing_state_ticks: int
    rounds_missing_required_anchor: int

    def to_dict(self) -> dict[str, int]:
        return {
            "row_count": self.row_count,
            "windows_materialized": self.windows_materialized,
            "rounds_missing_lineup": self.rounds_missing_lineup,
            "rounds_missing_state_ticks": self.rounds_missing_state_ticks,
            "rounds_missing_required_anchor": self.rounds_missing_required_anchor,
        }

    def raise_for_errors(self, *, asset_name: str) -> None:
        if self.rounds_missing_lineup:
            raise ExtractionError(
                f"{asset_name} completeness checks failed: rounds_missing_lineup={self.rounds_missing_lineup}"
            )


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


def _sort_frame(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.reset_index(drop=True)
    return frame.sort_values(list(columns)).reset_index(drop=True)


def _apply_round_scope(frame: pd.DataFrame, round_index: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()
    allowed_rounds = round_index[ROUND_KEY_COLUMNS].drop_duplicates()
    if set(ROUND_KEY_COLUMNS).issubset(frame.columns):
        return frame.merge(allowed_rounds, on=ROUND_KEY_COLUMNS, how="inner").reset_index(drop=True)
    return frame.copy().reset_index(drop=True)


def _normalize_text_token(value: Any) -> str:
    return "".join(character if character.isalnum() else " " for character in str(value).strip().lower()).strip()


def normalize_map_semantic_bucket(raw_place_name: Any) -> str | None:
    normalized = _normalize_text_token(raw_place_name)
    if not normalized:
        return None

    aliases = TACTICS_CONTRACT["map_semantics"]["generic_aliases"]
    for bucket, bucket_aliases in aliases.items():
        for alias in bucket_aliases:
            alias_token = _normalize_text_token(alias)
            if alias_token and alias_token in normalized:
                return bucket
    return None


def _resolve_player_alive(player_states: pd.DataFrame) -> pd.Series:
    if "is_alive" in player_states.columns:
        return player_states["is_alive"].fillna(False).astype(bool)
    if "health" in player_states.columns:
        return player_states["health"].fillna(0).astype(float) > 0
    raise ExtractionError("Source table 'player_states' is missing required columns: ['is_alive' or 'health']")


def _attach_round_and_lineup_context(
    frame: pd.DataFrame,
    *,
    table_name: str,
    round_index: pd.DataFrame,
    lineup_index: pd.DataFrame,
) -> tuple[pd.DataFrame, int]:
    contextual = _apply_round_scope(frame, round_index)
    contextual = contextual.merge(round_index[ROUND_CONTEXT_COLUMNS], on=ROUND_KEY_COLUMNS, how="left")
    contextual = contextual.merge(
        lineup_index[["match_id", "map_partition", "clan_name", "team", "lineup_id", "lineup_index"]],
        on=LINEUP_JOIN_COLUMNS,
        how="left",
    )
    rounds_missing_lineup = int(
        contextual.loc[contextual["lineup_id"].isna(), ROUND_KEY_COLUMNS].drop_duplicates().shape[0]
    )
    if table_name == "team_states":
        contextual["state_source"] = "team_states"
    else:
        contextual["state_source"] = "player_states"
    return contextual, rounds_missing_lineup


def _window_bounds(frame: pd.DataFrame, definition: StateWindowDefinition) -> pd.DataFrame:
    bounded = frame.loc[frame[definition.anchor_column].notna()].copy()
    anchor_ticks = bounded[definition.anchor_column].astype(int)
    bounded["window_name"] = definition.name
    bounded["anchor_source"] = definition.anchor_source
    bounded["anchor_tick"] = anchor_ticks
    bounded["window_start_tick"] = anchor_ticks
    bounded["window_end_tick"] = anchor_ticks + definition.duration_ticks
    bounded["window_duration_ticks"] = definition.duration_ticks
    bounded = bounded.loc[
        (bounded["tick"].astype(int) >= bounded["window_start_tick"])
        & (bounded["tick"].astype(int) <= bounded["window_end_tick"])
    ].copy()
    return bounded.reset_index(drop=True)


def _build_team_window_rows(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=TEAM_STATE_WINDOW_COLUMNS)

    group_columns = [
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
        "anchor_source",
        "state_source",
        "anchor_tick",
        "window_start_tick",
        "window_end_tick",
        "window_duration_ticks",
        "bomb_site",
        "first_kill_attacker_side",
        "first_kill_victim_side",
    ]
    rows: list[dict[str, Any]] = []

    for group_key, group_frame in frame.groupby(group_columns, sort=True, dropna=False):
        ordered = group_frame.sort_values("tick").reset_index(drop=True)
        first_row = ordered.iloc[0]
        last_row = ordered.iloc[-1]
        rows.append(
            {
                "match_date": group_key[0],
                "match_id": group_key[1],
                "map_partition": group_key[2],
                "round_num": group_key[3],
                "map_name": group_key[4],
                "lineup_id": group_key[5],
                "lineup_index": int(group_key[6]),
                "clan_name": group_key[7],
                "team": group_key[8],
                "window_name": group_key[9],
                "anchor_source": group_key[10],
                "state_source": group_key[11],
                "anchor_tick": int(group_key[12]),
                "window_start_tick": int(group_key[13]),
                "window_end_tick": int(group_key[14]),
                "window_duration_ticks": int(group_key[15]),
                "context_bomb_site": None if pd.isna(group_key[16]) else str(group_key[16]),
                "context_first_kill_attacker_side": None if pd.isna(group_key[17]) else str(group_key[17]),
                "context_first_kill_victim_side": None if pd.isna(group_key[18]) else str(group_key[18]),
                "sampled_ticks": int(len(ordered)),
                "alive_count_min": int(ordered["alive_count"].min()),
                "alive_count_max": int(ordered["alive_count"].max()),
                "alive_count_mean": float(ordered["alive_count"].mean()),
                "team_money_start": int(first_row["team_money"]),
                "team_money_end": int(last_row["team_money"]),
                "team_money_mean": float(ordered["team_money"].mean()),
                "equipment_value_start": int(first_row["equipment_value"]),
                "equipment_value_end": int(last_row["equipment_value"]),
                "equipment_value_mean": float(ordered["equipment_value"].mean()),
            }
        )

    return _sort_frame(pd.DataFrame(rows)[TEAM_STATE_WINDOW_COLUMNS], TEAM_STATE_WINDOW_PARTITION_KEYS + ["round_num", "team", "window_name"])


def _build_player_window_rows(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=PLAYER_STATE_WINDOW_COLUMNS)

    player_frame = frame.copy()
    player_frame["player_token"] = player_frame.apply(
        lambda row: resolve_player_identity_token(row.to_dict()),
        axis=1,
    )
    player_frame["raw_place_name"] = player_frame["player_last_place_name"].fillna("").astype(str)
    player_frame["map_semantic_bucket"] = player_frame["raw_place_name"].map(normalize_map_semantic_bucket)
    player_frame["is_alive_resolved"] = _resolve_player_alive(player_frame).astype(int)

    player_group_columns = [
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
        "anchor_source",
        "state_source",
        "anchor_tick",
        "window_start_tick",
        "window_end_tick",
        "window_duration_ticks",
        "player_token",
    ]
    occupancy_group_columns = [*player_group_columns, "raw_place_name", "map_semantic_bucket"]

    player_totals = (
        player_frame.groupby(player_group_columns, sort=True, dropna=False)
        .agg(sampled_ticks=("tick", "size"))
        .reset_index()
    )
    occupancy = (
        player_frame.groupby(occupancy_group_columns, sort=True, dropna=False)
        .agg(
            occupancy_ticks=("tick", "size"),
            alive_ticks=("is_alive_resolved", "sum"),
        )
        .reset_index()
    )
    occupancy = occupancy.merge(player_totals, on=player_group_columns, how="left")
    occupancy["occupancy_share"] = occupancy["occupancy_ticks"] / occupancy["sampled_ticks"]
    occupancy["alive_share"] = occupancy["alive_ticks"] / occupancy["sampled_ticks"]
    occupancy["lineup_index"] = occupancy["lineup_index"].astype(int)
    occupancy["anchor_tick"] = occupancy["anchor_tick"].astype(int)
    occupancy["window_start_tick"] = occupancy["window_start_tick"].astype(int)
    occupancy["window_end_tick"] = occupancy["window_end_tick"].astype(int)
    occupancy["window_duration_ticks"] = occupancy["window_duration_ticks"].astype(int)

    return _sort_frame(
        occupancy[PLAYER_STATE_WINDOW_COLUMNS],
        PLAYER_STATE_WINDOW_PARTITION_KEYS + ["round_num", "team", "window_name", "player_token", "raw_place_name"],
    )


def build_state_window_assets(
    source_tables: Mapping[str, pd.DataFrame],
) -> tuple[pd.DataFrame, StateWindowAssetReport, pd.DataFrame, StateWindowAssetReport]:
    round_index = source_tables["round_index"].copy()
    lineup_index = source_tables["lineup_index"].copy()
    team_states = source_tables["team_states"].copy()
    player_states = source_tables["player_states"].copy()

    _require_columns(
        round_index,
        "round_index",
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "bomb_site",
            "freeze_end_tick",
            "plant_tick",
            "first_kill_tick",
            "first_kill_attacker_side",
            "first_kill_victim_side",
        ],
    )
    _require_columns(lineup_index, "lineup_index", ["match_id", "map_partition", "clan_name", "team", "lineup_id", "lineup_index"])
    _require_columns(
        team_states,
        "team_states",
        ["match_id", "map_partition", "round_num", "tick", "clan_name", "team", "alive_count", "team_money", "equipment_value"],
    )
    _require_columns(
        player_states,
        "player_states",
        [
            "match_id",
            "map_partition",
            "round_num",
            "tick",
            "clan_name",
            "team",
            "player_hltv_id",
            "steam_id_64",
            "player_last_place_name",
        ],
    )

    if "is_active" in player_states.columns:
        player_states = player_states.loc[player_states["is_active"].fillna(False)].copy()

    team_states_context, team_missing_lineup = _attach_round_and_lineup_context(
        team_states,
        table_name="team_states",
        round_index=round_index,
        lineup_index=lineup_index,
    )
    player_states_context, player_missing_lineup = _attach_round_and_lineup_context(
        player_states,
        table_name="player_states",
        round_index=round_index,
        lineup_index=lineup_index,
    )

    team_window_frames: list[pd.DataFrame] = []
    player_window_frames: list[pd.DataFrame] = []
    team_missing_anchor_rounds = 0
    player_missing_anchor_rounds = 0
    team_missing_ticks = 0
    player_missing_ticks = 0

    for definition in STATE_WINDOW_DEFINITIONS:
        eligible_rounds = definition.eligible_rounds(round_index)
        scoped_team = team_states_context.merge(eligible_rounds[ROUND_KEY_COLUMNS], on=ROUND_KEY_COLUMNS, how="inner")
        scoped_player = player_states_context.merge(eligible_rounds[ROUND_KEY_COLUMNS], on=ROUND_KEY_COLUMNS, how="inner")

        team_missing_anchor_rounds += int(round_index.shape[0] - eligible_rounds.shape[0])
        player_missing_anchor_rounds += int(round_index.shape[0] - eligible_rounds.shape[0])

        team_window = _window_bounds(scoped_team, definition)
        player_window = _window_bounds(scoped_player, definition)

        expected_rounds = eligible_rounds[ROUND_KEY_COLUMNS].drop_duplicates()
        if not expected_rounds.empty:
            team_covered = team_window[ROUND_KEY_COLUMNS].drop_duplicates() if not team_window.empty else pd.DataFrame(columns=ROUND_KEY_COLUMNS)
            player_covered = player_window[ROUND_KEY_COLUMNS].drop_duplicates() if not player_window.empty else pd.DataFrame(columns=ROUND_KEY_COLUMNS)
            team_missing_ticks += int(
                expected_rounds.merge(team_covered, on=ROUND_KEY_COLUMNS, how="left", indicator=True)
                .loc[lambda frame: frame["_merge"] == "left_only"]
                .shape[0]
            )
            player_missing_ticks += int(
                expected_rounds.merge(player_covered, on=ROUND_KEY_COLUMNS, how="left", indicator=True)
                .loc[lambda frame: frame["_merge"] == "left_only"]
                .shape[0]
            )

        team_window_frames.append(_build_team_window_rows(team_window))
        player_window_frames.append(_build_player_window_rows(player_window))

    team_state_windows = _sort_frame(
        pd.concat(team_window_frames, ignore_index=True) if team_window_frames else pd.DataFrame(columns=TEAM_STATE_WINDOW_COLUMNS),
        TEAM_STATE_WINDOW_PARTITION_KEYS + ["round_num", "team", "window_name"],
    )
    player_state_windows = _sort_frame(
        pd.concat(player_window_frames, ignore_index=True) if player_window_frames else pd.DataFrame(columns=PLAYER_STATE_WINDOW_COLUMNS),
        PLAYER_STATE_WINDOW_PARTITION_KEYS + ["round_num", "team", "window_name", "player_token", "raw_place_name"],
    )

    team_report = StateWindowAssetReport(
        row_count=len(team_state_windows),
        windows_materialized=int(team_state_windows[["match_id", "map_partition", "round_num", "team", "window_name"]].drop_duplicates().shape[0]),
        rounds_missing_lineup=team_missing_lineup,
        rounds_missing_state_ticks=team_missing_ticks,
        rounds_missing_required_anchor=team_missing_anchor_rounds,
    )
    player_report = StateWindowAssetReport(
        row_count=len(player_state_windows),
        windows_materialized=int(
            player_state_windows[["match_id", "map_partition", "round_num", "team", "window_name", "player_token"]]
            .drop_duplicates()
            .shape[0]
        ),
        rounds_missing_lineup=player_missing_lineup,
        rounds_missing_state_ticks=player_missing_ticks,
        rounds_missing_required_anchor=player_missing_anchor_rounds,
    )
    team_report.raise_for_errors(asset_name="team_state_windows")
    player_report.raise_for_errors(asset_name="player_state_windows")
    return team_state_windows, team_report, player_state_windows, player_report


@dataclass
class StateWindowExtractionRunner:
    base_asset_source: ExtractionSource
    raw_state_source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        source_tables = {
            table_name: self.base_asset_source.read_table(table_name, effective_filter)
            for table_name in STATE_WINDOW_BASE_TABLES
        }
        source_tables.update(
            {
                table_name: self.raw_state_source.read_table(table_name, effective_filter)
                for table_name in STATE_WINDOW_RAW_TABLES
            }
        )
        team_state_windows, team_report, player_state_windows, player_report = build_state_window_assets(source_tables)

        team_path = self.writer.write_asset(
            "team_state_windows",
            team_state_windows,
            TEAM_STATE_WINDOW_PARTITION_KEYS + ["round_num", "team", "window_name"],
            mode,
            effective_filter,
        )
        player_path = self.writer.write_asset(
            "player_state_windows",
            player_state_windows,
            PLAYER_STATE_WINDOW_PARTITION_KEYS + ["round_num", "team", "window_name", "player_token"],
            mode,
            effective_filter,
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=effective_filter,
            assets={
                "team_state_windows": ExtractionAssetResult(
                    asset_name="team_state_windows",
                    row_count=len(team_state_windows),
                    output_path=team_path,
                    completeness_report=team_report.to_dict(),
                ),
                "player_state_windows": ExtractionAssetResult(
                    asset_name="player_state_windows",
                    row_count=len(player_state_windows),
                    output_path=player_path,
                    completeness_report=player_report.to_dict(),
                ),
            },
        )


__all__ = [
    "CsvAssetWriter",
    "CsvDirectorySource",
    "DEFAULT_TICK_RATE",
    "PartitionFilter",
    "STATE_WINDOW_DEFINITIONS",
    "StateWindowDefinition",
    "StateWindowExtractionRunner",
    "build_state_window_assets",
    "describe_state_window_dependencies",
    "normalize_map_semantic_bucket",
]
