"""Model-ready scenario, role, and team-profile datasets from curated tactics marts."""

from __future__ import annotations

from dataclasses import dataclass
import json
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
from .semantic_contract import TACTICS_CONTRACT, TACTICS_CONTRACT_VERSION


MATCH_KEY_COLUMNS = ["match_id", "map_partition"]
ROUND_KEY_COLUMNS = [*MATCH_KEY_COLUMNS, "round_num"]
ROUND_SCOPE_COLUMNS = [
    "match_date",
    "match_id",
    "map_partition",
    "round_num",
    "map_name",
    "lineup_id",
    "lineup_index",
    "clan_name",
    "team",
]
LINEUP_SCOPE_COLUMNS = [
    "match_date",
    "match_id",
    "map_partition",
    "map_name",
    "lineup_id",
    "lineup_index",
    "clan_name",
    "team",
]
ROUND_SCENARIO_FEATURE_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["round_scenario_features"]["columns"]
]
PLAYER_ROLE_FEATURE_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["player_role_features"]["columns"]]
TEAM_MAP_PROFILE_FEATURE_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["team_map_profile_features"]["columns"]
]
PROTOTYPE_ROUND_INDEX_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["prototype_round_index"]["columns"]]
ROUND_SCENARIO_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["round_scenario_features"]["partition_keys"]
PLAYER_ROLE_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["player_role_features"]["partition_keys"]
TEAM_MAP_PROFILE_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["team_map_profile_features"]["partition_keys"]
PROTOTYPE_ROUND_INDEX_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["prototype_round_index"]["partition_keys"]
FEATURE_BASE_TABLES = ("round_index", "lineup_index")
FEATURE_MART_TABLES = (
    "economy_mart",
    "tempo_decision_mart",
    "utility_mart",
    "spatial_occupancy_grid",
    "spatial_mart",
    "postplant_mart",
)
SCENARIO_ORDER = ("economy", "tempo", "utility", "postplant", "spatial")
SCENARIO_ORDER_INDEX = {scenario: index for index, scenario in enumerate(SCENARIO_ORDER)}
UTILITY_GRENADE_TYPES = ("smoke", "flash", "molotov", "incendiary", "he", "decoy")
SPATIAL_PHASES = ("freeze_end", "opening_duel_response", "postplant")


@dataclass
class FeatureAssetReport:
    row_count: int
    entities_materialized: int
    prototype_rows: int

    def to_dict(self) -> dict[str, int]:
        return {
            "row_count": self.row_count,
            "entities_materialized": self.entities_materialized,
            "prototype_rows": self.prototype_rows,
        }


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


def _sort_frame(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.reset_index(drop=True)
    return frame.sort_values(list(columns)).reset_index(drop=True)


def _json_dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _text_token(value: Any) -> str:
    return "".join(character if character.isalnum() else "_" for character in str(value).strip().lower()).strip("_")


def _normalize_float(value: Any) -> float:
    if pd.isna(value):
        return 0.0
    return float(value)


def _normalize_flag(value: Any) -> float:
    if pd.isna(value):
        return 0.0
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes"}:
            return 1.0
        if lowered in {"false", "0", "no", ""}:
            return 0.0
    return 1.0 if bool(value) else 0.0


def _empty_feature_frame(columns: Sequence[str]) -> pd.DataFrame:
    return pd.DataFrame(columns=list(columns))


def _prototype_lookup_key(row: Mapping[str, Any], scenario_type: str) -> str:
    return (
        f"{scenario_type}::{row['match_id']}::{row['map_partition']}::{row['round_num']}::"
        f"{row['team']}::{row['lineup_id']}"
    )


def _role_lookup_key(row: Mapping[str, Any]) -> str:
    return f"role::{row['match_id']}::{row['map_partition']}::{row['lineup_id']}::{row['player_token']}"


def _numeric_feature_payload(feature_pairs: Sequence[tuple[str, float]]) -> tuple[str, str]:
    return _json_dumps([name for name, _ in feature_pairs]), _json_dumps([float(value) for _, value in feature_pairs])


def _sparse_feature_payload(feature_pairs: Sequence[tuple[str, float]]) -> tuple[str, str]:
    ordered = [(name, float(value)) for name, value in feature_pairs if str(name).strip()]
    return _json_dumps([name for name, _ in ordered]), _json_dumps([value for _, value in ordered])


def _embedding_text(
    *,
    scenario_type: str,
    row: Mapping[str, Any],
    numeric_pairs: Sequence[tuple[str, float]],
    sparse_pairs: Sequence[tuple[str, float]],
    prefix: str,
) -> str:
    numeric_text = ",".join(f"{name}={value:.4f}" for name, value in numeric_pairs)
    sparse_text = ",".join(f"{name}={value:.4f}" for name, value in sparse_pairs[:8])
    return (
        f"{prefix} scenario={scenario_type} map={row['map_name']} side={row['team']} clan={row['clan_name']} "
        f"lineup={row['lineup_id']} round={row.get('round_num', 'map')} numeric=[{numeric_text}] sparse=[{sparse_text}]"
    )


def _prototype_metadata(row: Mapping[str, Any], scenario_type: str, source_asset: str) -> str:
    return _json_dumps(
        {
            "clan_name": row["clan_name"],
            "lineup_id": row["lineup_id"],
            "lineup_index": int(row["lineup_index"]),
            "map_name": row["map_name"],
            "map_partition": row["map_partition"],
            "match_date": str(row["match_date"]),
            "match_id": row["match_id"],
            "round_num": int(row["round_num"]),
            "scenario_type": scenario_type,
            "source_asset": source_asset,
            "team": row["team"],
        }
    )


def _attach_round_context(frame: pd.DataFrame, round_index: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()
    context = round_index[["match_date", "match_id", "map_partition", "round_num", "map_name"]].drop_duplicates()
    contextual = frame.drop(columns=["match_date", "map_name"], errors="ignore").merge(
        context,
        on=ROUND_KEY_COLUMNS,
        how="left",
    )
    if contextual["match_date"].isna().any() or contextual["map_name"].isna().any():
        missing = int(contextual["match_date"].isna().sum() + contextual["map_name"].isna().sum())
        raise ExtractionError(f"Feature materialization lost round context for {missing} mart rows.")
    return contextual


def _round_feature_row(
    *,
    row: Mapping[str, Any],
    scenario_type: str,
    source_asset: str,
    numeric_pairs: Sequence[tuple[str, float]],
    sparse_pairs: Sequence[tuple[str, float]],
) -> dict[str, Any]:
    numeric_feature_names, numeric_feature_vector = _numeric_feature_payload(numeric_pairs)
    sparse_feature_keys, sparse_feature_values = _sparse_feature_payload(sparse_pairs)
    prototype_lookup_key = _prototype_lookup_key(row, scenario_type)
    return {
        "match_date": str(row["match_date"]),
        "match_id": row["match_id"],
        "map_partition": row["map_partition"],
        "round_num": int(row["round_num"]),
        "map_name": row["map_name"],
        "lineup_id": row["lineup_id"],
        "lineup_index": int(row["lineup_index"]),
        "clan_name": row["clan_name"],
        "team": row["team"],
        "scenario_type": scenario_type,
        "source_asset": source_asset,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "numeric_feature_names": numeric_feature_names,
        "numeric_feature_vector": numeric_feature_vector,
        "sparse_feature_keys": sparse_feature_keys,
        "sparse_feature_values": sparse_feature_values,
        "embedding_input_text": _embedding_text(
            scenario_type=scenario_type,
            row=row,
            numeric_pairs=numeric_pairs,
            sparse_pairs=sparse_pairs,
            prefix="round",
        ),
        "prototype_lookup_key": prototype_lookup_key,
        "prototype_metadata": _prototype_metadata(row, scenario_type, source_asset),
    }


def _build_economy_features(economy_mart: pd.DataFrame) -> pd.DataFrame:
    if economy_mart.empty:
        return _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(
        economy_mart,
        "economy_mart",
        ROUND_SCOPE_COLUMNS
        + [
            "scenario_low_econ",
            "scenario_score_pressure",
            "scenario_rush",
            "team_money",
            "equipment_value",
            "buy_composition",
            "prior_3_round_econ_transition",
            "streak_state",
            "retake_decision_under_low_money",
        ],
    )

    rows = []
    for _, mart_row in economy_mart.iterrows():
        numeric_pairs = [
            ("team_money", _normalize_float(mart_row["team_money"])),
            ("equipment_value", _normalize_float(mart_row["equipment_value"])),
            ("scenario_low_econ", _normalize_flag(mart_row["scenario_low_econ"])),
            ("scenario_score_pressure", _normalize_flag(mart_row["scenario_score_pressure"])),
            ("scenario_rush", _normalize_flag(mart_row["scenario_rush"])),
        ]
        sparse_pairs = [
            (f"buy_composition={_text_token(mart_row['buy_composition'])}", 1.0),
            (f"prior_transition={_text_token(mart_row['prior_3_round_econ_transition'])}", 1.0),
            (f"streak_state={_text_token(mart_row['streak_state'])}", 1.0),
            (f"retake_decision={_text_token(mart_row['retake_decision_under_low_money'])}", 1.0),
        ]
        rows.append(
            _round_feature_row(
                row=mart_row,
                scenario_type="economy",
                source_asset="economy_mart",
                numeric_pairs=numeric_pairs,
                sparse_pairs=sparse_pairs,
            )
        )
    return _sort_frame(
        pd.DataFrame(rows)[ROUND_SCENARIO_FEATURE_COLUMNS],
        ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "scenario_type"],
    )


def _tempo_bucket_indicators(value: Any) -> list[tuple[str, float]]:
    token = _text_token(value)
    return [
        ("t_disadvantage_minus_1", 1.0 if token == "minus_1" else 0.0),
        ("t_disadvantage_minus_2", 1.0 if token == "minus_2" else 0.0),
        ("t_disadvantage_minus_3_or_worse", 1.0 if token == "minus_3_or_worse" else 0.0),
    ]


def _build_tempo_features(tempo_mart: pd.DataFrame) -> pd.DataFrame:
    if tempo_mart.empty:
        return _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(
        tempo_mart,
        "tempo_decision_mart",
        ROUND_SCOPE_COLUMNS
        + [
            "scenario_rush",
            "scenario_opening_duel_loss_ct",
            "scenario_score_pressure",
            "scenario_t_disadvantage_bucket",
            "freeze_end_to_site_commit_seconds",
            "first_contact_seconds",
            "commit_after_opening_loss",
            "disadvantage_response_label",
            "score_pressure_delta",
        ],
    )

    rows = []
    for _, mart_row in tempo_mart.iterrows():
        numeric_pairs = [
            ("freeze_end_to_site_commit_seconds", _normalize_float(mart_row["freeze_end_to_site_commit_seconds"])),
            ("first_contact_seconds", _normalize_float(mart_row["first_contact_seconds"])),
            ("score_pressure_delta", _normalize_float(mart_row["score_pressure_delta"])),
            ("scenario_rush", _normalize_flag(mart_row["scenario_rush"])),
            ("scenario_opening_duel_loss_ct", _normalize_flag(mart_row["scenario_opening_duel_loss_ct"])),
            ("scenario_score_pressure", _normalize_flag(mart_row["scenario_score_pressure"])),
            *_tempo_bucket_indicators(mart_row["scenario_t_disadvantage_bucket"]),
        ]
        sparse_pairs = [
            (f"commit_after_opening_loss={_text_token(mart_row['commit_after_opening_loss'])}", 1.0),
            (f"disadvantage_response={_text_token(mart_row['disadvantage_response_label'])}", 1.0),
        ]
        rows.append(
            _round_feature_row(
                row=mart_row,
                scenario_type="tempo",
                source_asset="tempo_decision_mart",
                numeric_pairs=numeric_pairs,
                sparse_pairs=sparse_pairs,
            )
        )
    return _sort_frame(
        pd.DataFrame(rows)[ROUND_SCENARIO_FEATURE_COLUMNS],
        ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "scenario_type"],
    )


def _build_utility_features(utility_mart: pd.DataFrame, round_index: pd.DataFrame) -> pd.DataFrame:
    if utility_mart.empty:
        return _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(
        utility_mart,
        "utility_mart",
        [
            "match_id",
            "map_partition",
            "round_num",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "grenade_type",
            "throw_origin_bucket",
            "landing_bucket",
            "timing_window",
            "site_target_bucket",
            "site_target_density",
            "flash_pattern",
            "smoke_share_vs_field",
        ],
    )
    contextual = _attach_round_context(utility_mart, round_index)
    rows = []
    for group_key, frame in contextual.groupby(ROUND_SCOPE_COLUMNS, sort=True, dropna=False):
        grenade_counts = [
            (
                f"count_{grenade_type}",
                float((frame["grenade_type"].astype(str).str.lower() == grenade_type).sum()),
            )
            for grenade_type in UTILITY_GRENADE_TYPES
        ]
        numeric_pairs = [
            ("utility_rows", float(len(frame))),
            ("mean_site_target_density", float(frame["site_target_density"].fillna(0.0).mean())),
            ("mean_smoke_share_vs_field", float(frame["smoke_share_vs_field"].fillna(0.0).mean())),
            *grenade_counts,
        ]
        sparse_map: dict[str, float] = {}
        for _, mart_row in frame.iterrows():
            key = (
                f"utility::{_text_token(mart_row['grenade_type'])}::{_text_token(mart_row['throw_origin_bucket'])}::"
                f"{_text_token(mart_row['landing_bucket'])}::{_text_token(mart_row['timing_window'])}::"
                f"{_text_token(mart_row['site_target_bucket'])}::{_text_token(mart_row['flash_pattern'])}"
            )
            sparse_map[key] = sparse_map.get(key, 0.0) + max(_normalize_float(mart_row["site_target_density"]), 1.0)
        scope_row = dict(zip(ROUND_SCOPE_COLUMNS, group_key))
        rows.append(
            _round_feature_row(
                row=scope_row,
                scenario_type="utility",
                source_asset="utility_mart",
                numeric_pairs=numeric_pairs,
                sparse_pairs=sorted(sparse_map.items()),
            )
        )

    return _sort_frame(
        pd.DataFrame(rows)[ROUND_SCENARIO_FEATURE_COLUMNS],
        ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "scenario_type"],
    )


def _build_postplant_features(postplant_mart: pd.DataFrame) -> pd.DataFrame:
    if postplant_mart.empty:
        return _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(
        postplant_mart,
        "postplant_mart",
        ROUND_SCOPE_COLUMNS
        + [
            "scenario_retake",
            "planted_site_bucket",
            "ct_reentry_seconds",
            "retake_path_bucket",
            "postplant_utility_count",
            "retake_decision",
            "alive_disadvantage_bucket",
            "economy_disadvantage_flag",
        ],
    )

    rows = []
    for _, mart_row in postplant_mart.iterrows():
        disadvantage_token = _text_token(mart_row["alive_disadvantage_bucket"])
        numeric_pairs = [
            ("scenario_retake", _normalize_flag(mart_row["scenario_retake"])),
            ("ct_reentry_seconds", _normalize_float(mart_row["ct_reentry_seconds"])),
            ("postplant_utility_count", _normalize_float(mart_row["postplant_utility_count"])),
            ("economy_disadvantage_flag", _normalize_flag(mart_row["economy_disadvantage_flag"])),
            ("alive_disadvantage_minus_1", 1.0 if disadvantage_token == "minus_1" else 0.0),
            ("alive_disadvantage_minus_2", 1.0 if disadvantage_token == "minus_2" else 0.0),
            ("alive_disadvantage_minus_3_or_worse", 1.0 if disadvantage_token == "minus_3_or_worse" else 0.0),
        ]
        sparse_pairs = [
            (f"planted_site={_text_token(mart_row['planted_site_bucket'])}", 1.0),
            (f"retake_path={_text_token(mart_row['retake_path_bucket'])}", 1.0),
            (f"retake_decision={_text_token(mart_row['retake_decision'])}", 1.0),
        ]
        rows.append(
            _round_feature_row(
                row=mart_row,
                scenario_type="postplant",
                source_asset="postplant_mart",
                numeric_pairs=numeric_pairs,
                sparse_pairs=sparse_pairs,
            )
        )
    return _sort_frame(
        pd.DataFrame(rows)[ROUND_SCENARIO_FEATURE_COLUMNS],
        ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "scenario_type"],
    )


def _build_spatial_features(spatial_mart: pd.DataFrame, round_index: pd.DataFrame) -> pd.DataFrame:
    if spatial_mart.empty:
        return _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(
        spatial_mart,
        "spatial_mart",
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
        ],
    )
    contextual = _attach_round_context(spatial_mart, round_index)
    rows = []
    for group_key, frame in contextual.groupby(ROUND_SCOPE_COLUMNS, sort=True, dropna=False):
        metrics_frame = frame[
            [
                "phase_bucket",
                "push_depth",
                "multi_player_push_frequency",
                "passive_hold_share",
            ]
        ].drop_duplicates()

        numeric_pairs: list[tuple[str, float]] = []
        for phase in SPATIAL_PHASES:
            phase_frame = metrics_frame.loc[metrics_frame["phase_bucket"] == phase]
            if phase_frame.empty:
                numeric_pairs.extend(
                    [
                        (f"{phase}_push_depth", 0.0),
                        (f"{phase}_multi_player_push_frequency", 0.0),
                        (f"{phase}_passive_hold_share", 0.0),
                    ]
                )
                continue
            phase_row = phase_frame.sort_values(["push_depth", "multi_player_push_frequency"], ascending=[False, False]).iloc[0]
            numeric_pairs.extend(
                [
                    (f"{phase}_push_depth", _normalize_float(phase_row["push_depth"])),
                    (
                        f"{phase}_multi_player_push_frequency",
                        _normalize_float(phase_row["multi_player_push_frequency"]),
                    ),
                    (f"{phase}_passive_hold_share", _normalize_float(phase_row["passive_hold_share"])),
                ]
            )

        sparse_map: dict[str, float] = {}
        for _, mart_row in frame.iterrows():
            occupancy_key = (
                f"occupancy::{_text_token(mart_row['phase_bucket'])}::{_text_token(mart_row['alive_state_bucket'])}::"
                f"{_text_token(mart_row['map_semantic_bucket'])}"
            )
            sparse_map[occupancy_key] = sparse_map.get(occupancy_key, 0.0) + _normalize_float(mart_row["occupancy_value"])

            rotation_key = f"rotation::{_text_token(mart_row['phase_bucket'])}::{_text_token(mart_row['rotation_bucket'])}"
            sparse_map[rotation_key] = max(sparse_map.get(rotation_key, 0.0), 1.0)

            if mart_row["team"] == "CT" and _normalize_float(mart_row["ct_site_responsibility_share"]) > 0.0:
                responsibility_key = (
                    f"site_responsibility::{_text_token(mart_row['phase_bucket'])}::{_text_token(mart_row['map_semantic_bucket'])}"
                )
                sparse_map[responsibility_key] = _normalize_float(mart_row["ct_site_responsibility_share"])

        scope_row = dict(zip(ROUND_SCOPE_COLUMNS, group_key))
        rows.append(
            _round_feature_row(
                row=scope_row,
                scenario_type="spatial",
                source_asset="spatial_mart",
                numeric_pairs=numeric_pairs,
                sparse_pairs=sorted(sparse_map.items()),
            )
        )
    return _sort_frame(
        pd.DataFrame(rows)[ROUND_SCENARIO_FEATURE_COLUMNS],
        ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "scenario_type"],
    )


def _build_round_scenario_features(source_tables: Mapping[str, pd.DataFrame]) -> tuple[pd.DataFrame, FeatureAssetReport]:
    round_index = source_tables["round_index"].copy()
    feature_frames = [
        _build_economy_features(source_tables["economy_mart"].copy()),
        _build_tempo_features(source_tables["tempo_decision_mart"].copy()),
        _build_utility_features(source_tables["utility_mart"].copy(), round_index),
        _build_postplant_features(source_tables["postplant_mart"].copy()),
        _build_spatial_features(source_tables["spatial_mart"].copy(), round_index),
    ]
    materialized = pd.concat(feature_frames, ignore_index=True) if feature_frames else _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS)
    if materialized.empty:
        return _empty_feature_frame(ROUND_SCENARIO_FEATURE_COLUMNS), FeatureAssetReport(0, 0, 0)

    materialized["_scenario_order"] = materialized["scenario_type"].map(SCENARIO_ORDER_INDEX)
    materialized = materialized.sort_values(
        ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "_scenario_order", "clan_name", "lineup_id"]
    ).drop(columns="_scenario_order").reset_index(drop=True)
    report = FeatureAssetReport(
        row_count=len(materialized),
        entities_materialized=int(materialized[ROUND_SCOPE_COLUMNS].drop_duplicates().shape[0]),
        prototype_rows=len(materialized),
    )
    return materialized[ROUND_SCENARIO_FEATURE_COLUMNS], report


def _build_player_role_features(spatial_occupancy_grid: pd.DataFrame, round_index: pd.DataFrame) -> tuple[pd.DataFrame, FeatureAssetReport]:
    if spatial_occupancy_grid.empty:
        return _empty_feature_frame(PLAYER_ROLE_FEATURE_COLUMNS), FeatureAssetReport(0, 0, 0)

    _require_columns(
        spatial_occupancy_grid,
        "spatial_occupancy_grid",
        [
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "player_token",
            "phase_bucket",
            "alive_state_bucket",
            "grid_cell_id",
            "occupancy_value",
        ],
    )
    contextual = _attach_round_context(spatial_occupancy_grid, round_index)
    rows = []
    group_columns = [*LINEUP_SCOPE_COLUMNS, "player_token"]
    for group_key, frame in contextual.groupby(group_columns, sort=True, dropna=False):
        sparse_frame = (
            frame.groupby(["phase_bucket", "alive_state_bucket", "grid_cell_id"], sort=True, dropna=False)["occupancy_value"]
            .mean()
            .reset_index()
        )
        occupancy_pairs = [
            (
                f"occupancy::{_text_token(feature_row['phase_bucket'])}::{_text_token(feature_row['alive_state_bucket'])}::{feature_row['grid_cell_id']}",
                float(feature_row["occupancy_value"]),
            )
            for _, feature_row in sparse_frame.iterrows()
        ]
        scope_row = dict(zip(group_columns, group_key))
        rows.append(
            {
                "match_date": str(scope_row["match_date"]),
                "match_id": scope_row["match_id"],
                "map_partition": scope_row["map_partition"],
                "map_name": scope_row["map_name"],
                "lineup_id": scope_row["lineup_id"],
                "lineup_index": int(scope_row["lineup_index"]),
                "clan_name": scope_row["clan_name"],
                "team": scope_row["team"],
                "player_token": scope_row["player_token"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "rounds_played": int(frame["round_num"].nunique()),
                "occupancy_feature_keys": _json_dumps([name for name, _ in occupancy_pairs]),
                "occupancy_vector": _json_dumps([float(value) for _, value in occupancy_pairs]),
                "embedding_input_text": _embedding_text(
                    scenario_type="role",
                    row={**scope_row, "round_num": "map"},
                    numeric_pairs=[("rounds_played", float(frame["round_num"].nunique()))],
                    sparse_pairs=occupancy_pairs,
                    prefix="role",
                ),
                "prototype_lookup_key": _role_lookup_key(scope_row),
            }
        )
    materialized = _sort_frame(
        pd.DataFrame(rows)[PLAYER_ROLE_FEATURE_COLUMNS],
        PLAYER_ROLE_PARTITION_KEYS + ["team", "player_token"],
    )
    report = FeatureAssetReport(
        row_count=len(materialized),
        entities_materialized=int(materialized[LINEUP_SCOPE_COLUMNS].drop_duplicates().shape[0]),
        prototype_rows=len(materialized),
    )
    return materialized, report


def _aggregate_sparse_json(frame: pd.DataFrame, key_column: str, value_column: str) -> list[tuple[str, float]]:
    aggregated: dict[str, float] = {}
    for _, row in frame.iterrows():
        keys = json.loads(row[key_column])
        values = json.loads(row[value_column])
        for key, value in zip(keys, values):
            aggregated[str(key)] = aggregated.get(str(key), 0.0) + float(value)
    return sorted(aggregated.items())


def _build_team_map_profile_features(
    round_scenario_features: pd.DataFrame,
    player_role_features: pd.DataFrame,
) -> tuple[pd.DataFrame, FeatureAssetReport]:
    if round_scenario_features.empty:
        return _empty_feature_frame(TEAM_MAP_PROFILE_FEATURE_COLUMNS), FeatureAssetReport(0, 0, 0)

    rows = []
    for group_key, scenario_frame in round_scenario_features.groupby(LINEUP_SCOPE_COLUMNS, sort=True, dropna=False):
        scope_row = dict(zip(LINEUP_SCOPE_COLUMNS, group_key))
        role_frame = player_role_features.loc[
            (player_role_features["match_id"] == scope_row["match_id"])
            & (player_role_features["map_partition"] == scope_row["map_partition"])
            & (player_role_features["lineup_id"] == scope_row["lineup_id"])
            & (player_role_features["team"] == scope_row["team"])
        ].copy()

        round_count = int(scenario_frame["round_num"].nunique())
        total_rows = max(len(scenario_frame), 1)
        profile_feature_pairs = [("round_count", float(round_count))]
        for scenario_type in SCENARIO_ORDER:
            profile_feature_pairs.append(
                (
                    f"scenario_share_{scenario_type}",
                    float((scenario_frame["scenario_type"] == scenario_type).sum()) / float(total_rows),
                )
            )

        scenario_pairs = _aggregate_sparse_json(
            scenario_frame,
            key_column="sparse_feature_keys",
            value_column="sparse_feature_values",
        )
        role_pairs = (
            _aggregate_sparse_json(
                role_frame,
                key_column="occupancy_feature_keys",
                value_column="occupancy_vector",
            )
            if not role_frame.empty
            else []
        )
        rows.append(
            {
                "match_date": str(scope_row["match_date"]),
                "match_id": scope_row["match_id"],
                "map_partition": scope_row["map_partition"],
                "map_name": scope_row["map_name"],
                "lineup_id": scope_row["lineup_id"],
                "lineup_index": int(scope_row["lineup_index"]),
                "clan_name": scope_row["clan_name"],
                "team": scope_row["team"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "round_count": round_count,
                "profile_feature_vector": _json_dumps([value for _, value in profile_feature_pairs]),
                "scenario_feature_keys": _json_dumps([name for name, _ in scenario_pairs]),
                "scenario_feature_values": _json_dumps([float(value) for _, value in scenario_pairs]),
                "role_feature_keys": _json_dumps([name for name, _ in role_pairs]),
                "role_feature_values": _json_dumps([float(value) for _, value in role_pairs]),
                "embedding_input_text": _embedding_text(
                    scenario_type="team_profile",
                    row={**scope_row, "round_num": "map"},
                    numeric_pairs=profile_feature_pairs,
                    sparse_pairs=scenario_pairs[:6] + role_pairs[:6],
                    prefix="team",
                ),
            }
        )

    materialized = _sort_frame(
        pd.DataFrame(rows)[TEAM_MAP_PROFILE_FEATURE_COLUMNS],
        TEAM_MAP_PROFILE_PARTITION_KEYS + ["team", "clan_name", "lineup_id"],
    )
    report = FeatureAssetReport(
        row_count=len(materialized),
        entities_materialized=len(materialized),
        prototype_rows=0,
    )
    return materialized, report


def _build_prototype_round_index(round_scenario_features: pd.DataFrame) -> tuple[pd.DataFrame, FeatureAssetReport]:
    if round_scenario_features.empty:
        return _empty_feature_frame(PROTOTYPE_ROUND_INDEX_COLUMNS), FeatureAssetReport(0, 0, 0)

    materialized = round_scenario_features[
        [
            "prototype_lookup_key",
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "scenario_type",
            "source_asset",
            "feature_contract_version",
            "numeric_feature_names",
            "numeric_feature_vector",
            "sparse_feature_keys",
            "sparse_feature_values",
            "embedding_input_text",
            "prototype_metadata",
        ]
    ].copy()
    materialized = _sort_frame(
        materialized[PROTOTYPE_ROUND_INDEX_COLUMNS],
        PROTOTYPE_ROUND_INDEX_PARTITION_KEYS + ["round_num", "team", "scenario_type", "prototype_lookup_key"],
    )
    report = FeatureAssetReport(
        row_count=len(materialized),
        entities_materialized=int(materialized[ROUND_SCOPE_COLUMNS].drop_duplicates().shape[0]),
        prototype_rows=len(materialized),
    )
    return materialized, report


def build_model_ready_features(
    source_tables: Mapping[str, pd.DataFrame],
) -> tuple[
    pd.DataFrame,
    FeatureAssetReport,
    pd.DataFrame,
    FeatureAssetReport,
    pd.DataFrame,
    FeatureAssetReport,
    pd.DataFrame,
    FeatureAssetReport,
]:
    round_index = source_tables["round_index"].copy()
    lineup_index = source_tables["lineup_index"].copy()
    _require_columns(round_index, "round_index", ["match_date", "match_id", "map_partition", "round_num", "map_name"])
    _require_columns(
        lineup_index,
        "lineup_index",
        ["match_date", "match_id", "map_partition", "map_name", "lineup_id", "lineup_index", "clan_name", "team"],
    )

    round_scenario_features, round_report = _build_round_scenario_features(source_tables)
    player_role_features, player_report = _build_player_role_features(source_tables["spatial_occupancy_grid"].copy(), round_index)
    team_map_profile_features, team_report = _build_team_map_profile_features(round_scenario_features, player_role_features)
    prototype_round_index, prototype_report = _build_prototype_round_index(round_scenario_features)
    return (
        round_scenario_features,
        round_report,
        player_role_features,
        player_report,
        team_map_profile_features,
        team_report,
        prototype_round_index,
        prototype_report,
    )


@dataclass
class FeatureDatasetRunner:
    base_asset_source: ExtractionSource
    mart_asset_source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        source_tables = {
            table_name: self.base_asset_source.read_table(table_name, effective_filter)
            for table_name in FEATURE_BASE_TABLES
        }
        source_tables.update(
            {
                table_name: self.mart_asset_source.read_table(table_name, effective_filter)
                for table_name in FEATURE_MART_TABLES
            }
        )

        (
            round_scenario_features,
            round_report,
            player_role_features,
            player_report,
            team_map_profile_features,
            team_report,
            prototype_round_index,
            prototype_report,
        ) = build_model_ready_features(source_tables)

        round_path = self.writer.write_asset(
            "round_scenario_features",
            round_scenario_features,
            ROUND_SCENARIO_PARTITION_KEYS + ["round_num", "team", "scenario_type"],
            mode,
            effective_filter,
        )
        role_path = self.writer.write_asset(
            "player_role_features",
            player_role_features,
            PLAYER_ROLE_PARTITION_KEYS + ["team", "player_token"],
            mode,
            effective_filter,
        )
        team_path = self.writer.write_asset(
            "team_map_profile_features",
            team_map_profile_features,
            TEAM_MAP_PROFILE_PARTITION_KEYS + ["team", "clan_name", "lineup_id"],
            mode,
            effective_filter,
        )
        prototype_path = self.writer.write_asset(
            "prototype_round_index",
            prototype_round_index,
            PROTOTYPE_ROUND_INDEX_PARTITION_KEYS + ["round_num", "team", "scenario_type", "prototype_lookup_key"],
            mode,
            effective_filter,
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=effective_filter,
            assets={
                "round_scenario_features": ExtractionAssetResult(
                    asset_name="round_scenario_features",
                    row_count=len(round_scenario_features),
                    output_path=round_path,
                    completeness_report=round_report.to_dict(),
                ),
                "player_role_features": ExtractionAssetResult(
                    asset_name="player_role_features",
                    row_count=len(player_role_features),
                    output_path=role_path,
                    completeness_report=player_report.to_dict(),
                ),
                "team_map_profile_features": ExtractionAssetResult(
                    asset_name="team_map_profile_features",
                    row_count=len(team_map_profile_features),
                    output_path=team_path,
                    completeness_report=team_report.to_dict(),
                ),
                "prototype_round_index": ExtractionAssetResult(
                    asset_name="prototype_round_index",
                    row_count=len(prototype_round_index),
                    output_path=prototype_path,
                    completeness_report=prototype_report.to_dict(),
                ),
            },
        )


__all__ = [
    "CsvAssetWriter",
    "CsvDirectorySource",
    "FEATURE_MART_TABLES",
    "PLAYER_ROLE_FEATURE_COLUMNS",
    "PROTOTYPE_ROUND_INDEX_COLUMNS",
    "PartitionFilter",
    "ROUND_SCENARIO_FEATURE_COLUMNS",
    "TEAM_MAP_PROFILE_FEATURE_COLUMNS",
    "FeatureDatasetRunner",
    "build_model_ready_features",
]
