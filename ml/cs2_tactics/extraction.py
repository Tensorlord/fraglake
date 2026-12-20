"""Reusable extraction scaffolding for CS2 tactics base indices."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence
import json

import pandas as pd

from .semantic_contract import (
    ALLOWED_SIDES,
    TACTICS_CONTRACT,
    TACTICS_CONTRACT_VERSION,
    build_lineup_id,
    resolve_lineup_identity_tokens,
)


ROUND_INDEX_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["round_index"]["columns"]]
LINEUP_INDEX_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["lineup_index"]["columns"]]
ROUND_INDEX_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["round_index"]["partition_keys"]
LINEUP_INDEX_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["lineup_index"]["partition_keys"]
ROUND_KEY_COLUMNS = ["match_id", "map_partition", "round_num"]
MATCH_KEY_COLUMNS = ["match_id", "map_partition"]
REQUIRED_SOURCE_TABLES = (
    "match_metadata",
    "round_events",
    "freeze_events",
    "bomb_plant_events",
    "bomb_defuses",
    "kill_events",
    "player_states",
)


class ExtractionError(ValueError):
    """Raised when extraction inputs or outputs are invalid."""


@dataclass(frozen=True)
class PartitionFilter:
    """Explicit partition filter for full and incremental loads."""

    match_dates: tuple[str, ...] = ()
    match_ids: tuple[str, ...] = ()
    map_partitions: tuple[str, ...] = ()

    @classmethod
    def from_values(
        cls,
        *,
        match_dates: Sequence[Any] | None = None,
        match_ids: Sequence[Any] | None = None,
        map_partitions: Sequence[Any] | None = None,
    ) -> "PartitionFilter":
        return cls(
            match_dates=tuple(sorted({str(value) for value in (match_dates or ()) if str(value).strip()})),
            match_ids=tuple(sorted({str(value) for value in (match_ids or ()) if str(value).strip()})),
            map_partitions=tuple(sorted({str(value) for value in (map_partitions or ()) if str(value).strip()})),
        )

    def is_empty(self) -> bool:
        return not (self.match_dates or self.match_ids or self.map_partitions)

    def require_explicit_incremental_scope(self) -> None:
        if self.is_empty():
            raise ExtractionError(
                "Incremental extraction requires an explicit partition filter on match_date, match_id, or map_partition."
            )

    def apply_to_frame(self, frame: pd.DataFrame) -> pd.DataFrame:
        filtered = frame.copy()
        if self.match_dates and "match_date" in filtered.columns:
            filtered = filtered[filtered["match_date"].astype(str).isin(set(self.match_dates))]
        if self.match_ids and "match_id" in filtered.columns:
            filtered = filtered[filtered["match_id"].astype(str).isin(set(self.match_ids))]
        if self.map_partitions and "map_partition" in filtered.columns:
            filtered = filtered[filtered["map_partition"].astype(str).isin(set(self.map_partitions))]
        return filtered.reset_index(drop=True)

    def to_serializable(self) -> dict[str, list[str]]:
        return {
            "match_dates": list(self.match_dates),
            "match_ids": list(self.match_ids),
            "map_partitions": list(self.map_partitions),
        }


class ExtractionSource(Protocol):
    def read_table(self, table_name: str, partition_filter: PartitionFilter) -> pd.DataFrame: ...


class AssetWriter(Protocol):
    def write_asset(
        self,
        asset_name: str,
        frame: pd.DataFrame,
        partition_keys: Sequence[str],
        mode: str,
        partition_filter: PartitionFilter,
    ) -> Path: ...


@dataclass
class InMemoryExtractionSource:
    tables: Mapping[str, pd.DataFrame]

    def read_table(self, table_name: str, partition_filter: PartitionFilter) -> pd.DataFrame:
        if table_name not in self.tables:
            raise ExtractionError(f"Missing required source table '{table_name}'.")
        return partition_filter.apply_to_frame(self.tables[table_name])


@dataclass
class CsvDirectorySource:
    root: Path

    def read_table(self, table_name: str, partition_filter: PartitionFilter) -> pd.DataFrame:
        path = self.root / f"{table_name}.csv"
        if not path.is_file():
            raise ExtractionError(f"Missing required source file '{path}'.")
        return partition_filter.apply_to_frame(pd.read_csv(path))


@dataclass
class CsvAssetWriter:
    output_dir: Path

    def write_asset(
        self,
        asset_name: str,
        frame: pd.DataFrame,
        partition_keys: Sequence[str],
        mode: str,
        partition_filter: PartitionFilter,
    ) -> Path:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        target = self.output_dir / f"{asset_name}.csv"
        materialized = frame.copy()

        if mode == "incremental" and target.is_file():
            existing = pd.read_csv(target)
            mask = pd.Series(True, index=existing.index)
            if partition_filter.match_dates and "match_date" in existing.columns:
                mask &= existing["match_date"].astype(str).isin(set(partition_filter.match_dates))
            if partition_filter.match_ids and "match_id" in existing.columns:
                mask &= existing["match_id"].astype(str).isin(set(partition_filter.match_ids))
            if partition_filter.map_partitions and "map_partition" in existing.columns:
                mask &= existing["map_partition"].astype(str).isin(set(partition_filter.map_partitions))
            existing = existing.loc[~mask].copy()
            materialized = pd.concat([existing, materialized], ignore_index=True)

        if partition_keys:
            materialized = materialized.sort_values(list(partition_keys)).reset_index(drop=True)
        materialized.to_csv(target, index=False)
        return target


@dataclass
class RoundIndexCompletenessReport:
    row_count: int
    duplicate_round_keys: int
    rounds_missing_match_metadata: int
    rounds_missing_freeze_event: int
    orphan_bomb_plant_events: int
    orphan_bomb_defuses: int
    orphan_kill_events: int

    def to_dict(self) -> dict[str, int]:
        return {
            "row_count": self.row_count,
            "duplicate_round_keys": self.duplicate_round_keys,
            "rounds_missing_match_metadata": self.rounds_missing_match_metadata,
            "rounds_missing_freeze_event": self.rounds_missing_freeze_event,
            "orphan_bomb_plant_events": self.orphan_bomb_plant_events,
            "orphan_bomb_defuses": self.orphan_bomb_defuses,
            "orphan_kill_events": self.orphan_kill_events,
        }

    def raise_for_errors(self) -> None:
        problems: list[str] = []
        if self.duplicate_round_keys:
            problems.append(f"duplicate_round_keys={self.duplicate_round_keys}")
        if self.rounds_missing_match_metadata:
            problems.append(f"rounds_missing_match_metadata={self.rounds_missing_match_metadata}")
        if problems:
            raise ExtractionError(f"round_index completeness checks failed: {', '.join(problems)}")


@dataclass
class LineupIndexCompletenessReport:
    row_count: int
    invalid_lineup_groups: int

    def to_dict(self) -> dict[str, int]:
        return {"row_count": self.row_count, "invalid_lineup_groups": self.invalid_lineup_groups}

    def raise_for_errors(self) -> None:
        if self.invalid_lineup_groups:
            raise ExtractionError(f"lineup_index completeness checks failed: invalid_lineup_groups={self.invalid_lineup_groups}")


@dataclass
class ExtractionAssetResult:
    asset_name: str
    row_count: int
    output_path: Path
    completeness_report: dict[str, int]


@dataclass
class ExtractionRunResult:
    mode: str
    partition_filter: PartitionFilter
    assets: dict[str, ExtractionAssetResult] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "partition_filter": self.partition_filter.to_serializable(),
            "assets": {
                name: {
                    "row_count": asset.row_count,
                    "output_path": str(asset.output_path),
                    "completeness_report": asset.completeness_report,
                }
                for name, asset in self.assets.items()
            },
        }


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


def _first_by_sort(
    frame: pd.DataFrame,
    group_columns: Sequence[str],
    sort_column: str,
    selected_columns: Sequence[str],
) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=[*group_columns, *selected_columns])
    ordered = frame.sort_values([*group_columns, sort_column]).copy()
    return ordered.groupby(list(group_columns), as_index=False).first()[[*group_columns, *selected_columns]]


def _orphan_count(child: pd.DataFrame, parent_keys: pd.DataFrame, key_columns: Sequence[str]) -> int:
    if child.empty:
        return 0
    merged = child.merge(parent_keys.drop_duplicates(list(key_columns)), on=list(key_columns), how="left", indicator=True)
    return int((merged["_merge"] == "left_only").sum())


def _apply_cross_table_partition_scope(
    source_tables: Mapping[str, pd.DataFrame],
    partition_filter: PartitionFilter,
) -> dict[str, pd.DataFrame]:
    scoped_tables = {name: frame.copy() for name, frame in source_tables.items()}
    if partition_filter.is_empty() or "match_metadata" not in scoped_tables:
        return scoped_tables

    metadata = partition_filter.apply_to_frame(scoped_tables["match_metadata"])
    scoped_tables["match_metadata"] = metadata.reset_index(drop=True)
    allowed_match_keys = metadata[MATCH_KEY_COLUMNS].drop_duplicates()

    for table_name, frame in list(scoped_tables.items()):
        if table_name == "match_metadata":
            continue
        if frame.empty or not set(MATCH_KEY_COLUMNS).issubset(frame.columns):
            scoped_tables[table_name] = partition_filter.apply_to_frame(frame)
            continue
        scoped_frame = frame.merge(allowed_match_keys, on=MATCH_KEY_COLUMNS, how="inner")
        scoped_tables[table_name] = partition_filter.apply_to_frame(scoped_frame).reset_index(drop=True)

    return scoped_tables


def _resolve_completed_plant_events(bomb_plant_events: pd.DataFrame) -> pd.DataFrame:
    _require_columns(
        bomb_plant_events,
        "bomb_plant_events",
        ["match_id", "map_partition", "round_num", "bomb_site", "bomb_plant_tick", "event_type", "tick"],
    )

    completed = bomb_plant_events.loc[bomb_plant_events["event_type"].astype(str) == "plant"].copy()
    if completed.empty:
        return pd.DataFrame(columns=[*ROUND_KEY_COLUMNS, "bomb_site", "plant_tick"])

    tick_series = pd.to_numeric(completed["tick"], errors="coerce")
    plant_tick_series = pd.to_numeric(completed["bomb_plant_tick"], errors="coerce")
    mismatch_rows = completed.loc[tick_series != plant_tick_series]
    if not mismatch_rows.empty:
        raise ExtractionError(
            "bomb_plant_events contains completed plant rows where tick != bomb_plant_tick."
        )

    completed["plant_tick"] = plant_tick_series.astype("Int64")
    return completed


def build_round_index(
    source_tables: Mapping[str, pd.DataFrame],
) -> tuple[pd.DataFrame, RoundIndexCompletenessReport]:
    match_metadata = source_tables["match_metadata"].copy()
    round_events = source_tables["round_events"].copy()
    freeze_events = source_tables["freeze_events"].copy()
    bomb_plant_events = source_tables["bomb_plant_events"].copy()
    bomb_defuses = source_tables["bomb_defuses"].copy()
    kill_events = source_tables["kill_events"].copy()

    _require_columns(match_metadata, "match_metadata", ["match_id", "map_partition", "match_date", "map_name", "t_clan_name", "ct_clan_name"])
    _require_columns(round_events, "round_events", ["match_id", "map_partition", "round_num", "winning_side", "t_score_start", "ct_score_start"])
    _require_columns(freeze_events, "freeze_events", ["match_id", "map_partition", "round_num", "freeze_end_tick"])
    _require_columns(bomb_defuses, "bomb_defuses", ["match_id", "map_partition", "round_num", "defuse_tick"])
    _require_columns(kill_events, "kill_events", ["match_id", "map_partition", "round_num", "kill_tick", "attacker_side", "victim_side"])
    completed_plant_events = _resolve_completed_plant_events(bomb_plant_events)

    duplicate_round_keys = int(round_events.duplicated(ROUND_KEY_COLUMNS).sum())

    round_base = round_events.merge(
        match_metadata[["match_id", "map_partition", "match_date", "map_name", "t_clan_name", "ct_clan_name"]],
        on=MATCH_KEY_COLUMNS,
        how="left",
    )
    rounds_missing_match_metadata = int(round_base["match_date"].isna().sum())

    freeze_first = _first_by_sort(freeze_events, ROUND_KEY_COLUMNS, "freeze_end_tick", ["freeze_end_tick"])
    plant_first = _first_by_sort(
        completed_plant_events,
        ROUND_KEY_COLUMNS,
        "plant_tick",
        ["bomb_site", "plant_tick"],
    )
    non_team_kills = kill_events.loc[kill_events["attacker_side"].astype(str) != kill_events["victim_side"].astype(str)].copy()
    first_kill = _first_by_sort(
        non_team_kills,
        ROUND_KEY_COLUMNS,
        "kill_tick",
        ["kill_tick", "attacker_side", "victim_side"],
    ).rename(
        columns={
            "kill_tick": "first_kill_tick",
            "attacker_side": "first_kill_attacker_side",
            "victim_side": "first_kill_victim_side",
        }
    )

    round_index = (
        round_base.merge(freeze_first, on=ROUND_KEY_COLUMNS, how="left")
        .merge(plant_first, on=ROUND_KEY_COLUMNS, how="left")
        .merge(first_kill, on=ROUND_KEY_COLUMNS, how="left")
    )

    round_index["bomb_planted"] = round_index["bomb_site"].notna()
    rounds_missing_freeze_event = int(round_index["freeze_end_tick"].isna().sum())
    orphan_bomb_plant_events = _orphan_count(
        bomb_plant_events[ROUND_KEY_COLUMNS],
        round_events[ROUND_KEY_COLUMNS],
        ROUND_KEY_COLUMNS,
    )
    orphan_bomb_defuses = _orphan_count(bomb_defuses[ROUND_KEY_COLUMNS], round_events[ROUND_KEY_COLUMNS], ROUND_KEY_COLUMNS)
    orphan_kill_events = _orphan_count(kill_events[ROUND_KEY_COLUMNS], round_events[ROUND_KEY_COLUMNS], ROUND_KEY_COLUMNS)

    round_index = round_index.sort_values(["match_date", "match_id", "map_partition", "round_num"]).reset_index(drop=True)
    round_index["round_index"] = round_index.groupby(MATCH_KEY_COLUMNS).cumcount() + 1
    round_index["winning_side"] = round_index["winning_side"].astype(str)
    invalid_side_values = sorted(set(round_index["winning_side"]) - set(ALLOWED_SIDES))
    if invalid_side_values:
        raise ExtractionError(f"round_events contained invalid winning_side values: {invalid_side_values}")

    round_index = round_index[ROUND_INDEX_COLUMNS]

    report = RoundIndexCompletenessReport(
        row_count=len(round_index),
        duplicate_round_keys=duplicate_round_keys,
        rounds_missing_match_metadata=rounds_missing_match_metadata,
        rounds_missing_freeze_event=rounds_missing_freeze_event,
        orphan_bomb_plant_events=orphan_bomb_plant_events,
        orphan_bomb_defuses=orphan_bomb_defuses,
        orphan_kill_events=orphan_kill_events,
    )
    report.raise_for_errors()
    return round_index, report


def build_lineup_index(
    source_tables: Mapping[str, pd.DataFrame],
) -> tuple[pd.DataFrame, LineupIndexCompletenessReport]:
    match_metadata = source_tables["match_metadata"].copy()
    player_states = source_tables["player_states"].copy()
    _require_columns(match_metadata, "match_metadata", ["match_id", "map_partition", "match_date", "map_name"])
    _require_columns(
        player_states,
        "player_states",
        ["match_id", "map_partition", "clan_name", "team", "player_hltv_id", "steam_id_64"],
    )

    if "is_active" in player_states.columns:
        player_states = player_states.loc[player_states["is_active"].fillna(False)].copy()

    player_states = player_states[
        ["match_id", "map_partition", "clan_name", "team", "player_hltv_id", "steam_id_64"]
    ].drop_duplicates().reset_index(drop=True)
    player_states = player_states.merge(
        match_metadata[["match_id", "map_partition", "match_date", "map_name"]],
        on=MATCH_KEY_COLUMNS,
        how="left",
    )
    if player_states["match_date"].isna().any():
        missing = int(player_states["match_date"].isna().sum())
        raise ExtractionError(f"lineup_index completeness checks failed: player_states_missing_match_metadata={missing}")

    group_columns = ["match_date", "match_id", "map_partition", "map_name", "clan_name", "team"]
    lineup_rows: list[dict[str, Any]] = []

    for group_key, frame in player_states.groupby(group_columns, sort=True, dropna=False):
        token_frame = frame[["player_hltv_id", "steam_id_64"]].drop_duplicates().to_dict("records")
        try:
            player_tokens = resolve_lineup_identity_tokens(token_frame)
        except ValueError as exc:
            raise ExtractionError(f"Invalid lineup group {group_key}: {exc}") from exc

        lineup_rows.append(
            {
                "match_date": group_key[0],
                "match_id": group_key[1],
                "map_partition": group_key[2],
                "map_name": group_key[3],
                "clan_name": group_key[4],
                "team": group_key[5],
                "lineup_id": build_lineup_id(token_frame),
                "player_tokens": json.dumps(list(player_tokens), separators=(",", ":")),
                "active_player_count": len(player_tokens),
                "lineup_hash_version": TACTICS_CONTRACT_VERSION,
            }
        )

    lineup_index = pd.DataFrame(lineup_rows)
    if lineup_index.empty:
        lineup_index = pd.DataFrame(columns=LINEUP_INDEX_COLUMNS)
    else:
        side_order = pd.Categorical(lineup_index["team"], categories=["CT", "T"], ordered=True)
        lineup_index = lineup_index.assign(_side_order=side_order).sort_values(
            ["match_date", "match_id", "map_partition", "_side_order", "clan_name", "lineup_id"]
        )
        lineup_index["lineup_index"] = lineup_index.groupby(MATCH_KEY_COLUMNS).cumcount() + 1
        lineup_index = lineup_index.drop(columns="_side_order")
        invalid_teams = sorted(set(lineup_index["team"]) - set(ALLOWED_SIDES))
        if invalid_teams:
            raise ExtractionError(f"player_states contained invalid team side values: {invalid_teams}")
        lineup_index = lineup_index[LINEUP_INDEX_COLUMNS].reset_index(drop=True)

    report = LineupIndexCompletenessReport(row_count=len(lineup_index), invalid_lineup_groups=0)
    report.raise_for_errors()
    return lineup_index, report


@dataclass
class TacticsExtractionRunner:
    source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        source_tables = {table_name: self.source.read_table(table_name, effective_filter) for table_name in REQUIRED_SOURCE_TABLES}
        source_tables = _apply_cross_table_partition_scope(source_tables, effective_filter)
        round_index, round_report = build_round_index(source_tables)
        lineup_index, lineup_report = build_lineup_index(source_tables)

        round_path = self.writer.write_asset(
            "round_index",
            round_index,
            ROUND_INDEX_PARTITION_KEYS + ["round_num"],
            mode,
            effective_filter,
        )
        lineup_path = self.writer.write_asset(
            "lineup_index",
            lineup_index,
            LINEUP_INDEX_PARTITION_KEYS + ["team"],
            mode,
            effective_filter,
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=effective_filter,
            assets={
                "round_index": ExtractionAssetResult(
                    asset_name="round_index",
                    row_count=len(round_index),
                    output_path=round_path,
                    completeness_report=round_report.to_dict(),
                ),
                "lineup_index": ExtractionAssetResult(
                    asset_name="lineup_index",
                    row_count=len(lineup_index),
                    output_path=lineup_path,
                    completeness_report=lineup_report.to_dict(),
                ),
            },
        )
