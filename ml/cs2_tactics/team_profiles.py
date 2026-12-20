"""Aggregate lineup-aware team profiles, similarity outputs, and prototype retrieval payloads."""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Mapping, Sequence

import numpy as np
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
from .scenario_models import SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS, SCENARIO_PROTOTYPE_DISTANCE_COLUMNS
from .semantic_contract import TACTICS_CONTRACT, TACTICS_CONTRACT_VERSION


MODELLED_SCENARIO_TYPES = ("economy", "tempo", "utility", "postplant")
PROFILE_SCENARIO_TYPES = (*MODELLED_SCENARIO_TYPES, "spatial")
PROFILE_SCOPE_COLUMNS = [
    "match_date",
    "match_id",
    "map_partition",
    "map_name",
    "lineup_id",
    "lineup_index",
    "clan_name",
    "team",
]
TEAM_MAP_PROFILE_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["team_map_profile"]["columns"]]
TEAM_SIMILARITY_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["team_similarity"]["columns"]]
PROTOTYPE_ROUND_INDEX_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["prototype_round_index"]["columns"]]
ROUND_SCENARIO_EMBEDDING_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["round_scenario_embedding"]["columns"]
]
TEAM_MAP_PROFILE_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["team_map_profile"]["partition_keys"]
TEAM_SIMILARITY_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["team_similarity"]["partition_keys"]


def _json_dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _read_json_array(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if pd.isna(value):
        return []
    text = str(value).strip()
    if not text:
        return []
    return list(json.loads(text))


def _safe_float_list(values: Sequence[Any]) -> list[float]:
    return [float(value) for value in values]


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


def _sort_frame(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.reset_index(drop=True)
    return frame.sort_values(list(columns)).reset_index(drop=True)


def _empty_frame(columns: Sequence[str]) -> pd.DataFrame:
    return pd.DataFrame(columns=list(columns))


def _resolved_output_filter(frame: pd.DataFrame, partition_filter: PartitionFilter) -> PartitionFilter:
    if frame.empty:
        return partition_filter
    return PartitionFilter.from_values(
        match_dates=sorted(frame["match_date"].astype(str).unique()) if "match_date" in frame.columns else partition_filter.match_dates,
        match_ids=sorted(frame["match_id"].astype(str).unique()) if "match_id" in frame.columns else partition_filter.match_ids,
        map_partitions=sorted(frame["map_partition"].astype(str).unique()) if "map_partition" in frame.columns else partition_filter.map_partitions,
    )


def _profile_vector_names() -> list[str]:
    return ["round_count", *[f"scenario_share_{scenario_type}" for scenario_type in PROFILE_SCENARIO_TYPES]]


def _normalized_sparse_map(keys: Sequence[Any], values: Sequence[Any]) -> dict[str, float]:
    raw = {str(key): float(value) for key, value in zip(keys, values) if str(key).strip()}
    total = sum(abs(value) for value in raw.values())
    if total <= 0.0:
        return {key: 0.0 for key in sorted(raw)}
    return {key: raw[key] / total for key in sorted(raw)}


def _mean_embedding_map(frame: pd.DataFrame) -> dict[str, float]:
    embedding_map: dict[str, float] = {}
    for scenario_type in MODELLED_SCENARIO_TYPES:
        scoped = frame.loc[frame["scenario_type"] == scenario_type].copy()
        if scoped.empty:
            continue
        embedding_rows = [_safe_float_list(_read_json_array(value)) for value in scoped["embedding"]]
        if not embedding_rows:
            continue
        width = max(len(row) for row in embedding_rows)
        padded = [row + [0.0] * (width - len(row)) for row in embedding_rows]
        mean_embedding = np.asarray(padded, dtype=float).mean(axis=0)
        for index, value in enumerate(mean_embedding.tolist()):
            embedding_map[f"embedding::{scenario_type}::{index}"] = float(value)
    return embedding_map


def _scenario_membership_summary(frame: pd.DataFrame) -> tuple[dict[str, float], dict[str, float]]:
    rate_counts = {scenario_type: 0.0 for scenario_type in PROFILE_SCENARIO_TYPES}
    mix_map: dict[str, float] = {}
    for scenario_type in MODELLED_SCENARIO_TYPES:
        scoped = frame.loc[frame["scenario_type"] == scenario_type].copy()
        rate_counts[scenario_type] = float(len(scoped))
        if scoped.empty:
            continue
        cluster_labels = [str(label) for label in _read_json_array(scoped.iloc[0]["cluster_labels"])]
        membership_rows = [_safe_float_list(_read_json_array(value)) for value in scoped["soft_membership"]]
        if not membership_rows:
            continue
        mean_membership = np.asarray(membership_rows, dtype=float).mean(axis=0).tolist()
        for label, value in zip(cluster_labels, mean_membership):
            mix_map[f"{scenario_type}::{label}"] = float(value)
    return rate_counts, mix_map


def _scenario_rate_summary(
    profile_feature_row: Mapping[str, Any],
    membership_counts: Mapping[str, float],
    round_count: int,
) -> dict[str, float]:
    names = _profile_vector_names()
    profile_vector = _safe_float_list(_read_json_array(profile_feature_row["profile_feature_vector"]))
    profile_map = {name: float(value) for name, value in zip(names, profile_vector)}
    share_by_scenario = {
        scenario_type: float(profile_map.get(f"scenario_share_{scenario_type}", 0.0))
        for scenario_type in PROFILE_SCENARIO_TYPES
    }
    non_spatial_share = sum(share_by_scenario[scenario_type] for scenario_type in MODELLED_SCENARIO_TYPES)
    modelled_row_count = sum(float(membership_counts.get(scenario_type, 0.0)) for scenario_type in MODELLED_SCENARIO_TYPES)
    if non_spatial_share > 0.0:
        estimated_total_rows = modelled_row_count / non_spatial_share
    else:
        estimated_total_rows = float(modelled_row_count or round_count)

    scenario_rates: dict[str, float] = {}
    denominator = float(max(round_count, 1))
    for scenario_type in PROFILE_SCENARIO_TYPES:
        estimated_count = share_by_scenario[scenario_type] * estimated_total_rows
        scenario_rates[scenario_type] = float(estimated_count) / denominator
    return scenario_rates


def _prototype_summary(
    frame: pd.DataFrame,
    prototype_round_index: pd.DataFrame,
    *,
    top_k: int = 3,
) -> tuple[list[str], list[float], list[dict[str, Any]], dict[str, list[str]]]:
    summary_rows: dict[tuple[str, str], list[float]] = {}
    for _, row in frame.iterrows():
        keys = [str(key) for key in _read_json_array(row["prototype_lookup_keys"])]
        distances = _safe_float_list(_read_json_array(row["prototype_distances"]))
        for key, distance in zip(keys, distances):
            summary_rows.setdefault((str(row["scenario_type"]), key), []).append(float(distance))

    prototype_keys: list[str] = []
    prototype_means: list[float] = []
    representative_rounds: list[dict[str, Any]] = []
    keys_by_scenario: dict[str, list[str]] = {scenario_type: [] for scenario_type in PROFILE_SCENARIO_TYPES}

    if not summary_rows:
        return prototype_keys, prototype_means, representative_rounds, keys_by_scenario

    index_lookup = prototype_round_index.set_index("prototype_lookup_key", drop=False)
    for scenario_type in PROFILE_SCENARIO_TYPES:
        ranked = [
            (key, float(np.mean(values)))
            for (summary_scenario, key), values in summary_rows.items()
            if summary_scenario == scenario_type
        ]
        ranked.sort(key=lambda row: (row[1], row[0]))
        for rank, (prototype_key, mean_distance) in enumerate(ranked[:top_k], start=1):
            prototype_keys.append(prototype_key)
            prototype_means.append(mean_distance)
            keys_by_scenario[scenario_type].append(prototype_key)
            if prototype_key not in index_lookup.index:
                continue
            source_row = index_lookup.loc[prototype_key]
            prototype_metadata = json.loads(str(source_row["prototype_metadata"]))
            representative_rounds.append(
                {
                    "rank": rank,
                    "scenario_type": scenario_type,
                    "prototype_lookup_key": prototype_key,
                    "prototype_distance_mean": mean_distance,
                    "source_match_id": source_row["match_id"],
                    "source_map_partition": source_row["map_partition"],
                    "source_round_num": int(source_row["round_num"]),
                    "source_map_name": source_row["map_name"],
                    "source_lineup_id": source_row["lineup_id"],
                    "source_lineup_index": int(source_row["lineup_index"]),
                    "source_clan_name": source_row["clan_name"],
                    "source_team": source_row["team"],
                    "source_asset": source_row["source_asset"],
                    "prototype_metadata": prototype_metadata,
                }
            )
    return prototype_keys, prototype_means, representative_rounds, keys_by_scenario


def _opposite_side(side: str) -> str:
    return "T" if side == "CT" else "CT"


def _build_probability_map(profile: Mapping[str, Any]) -> dict[str, float]:
    probabilities: dict[str, float] = {}
    scenario_rates = profile["scenario_rate_map"]
    mix_map = profile["scenario_mix_map"]
    for scenario_type in PROFILE_SCENARIO_TYPES:
        rate = max(float(scenario_rates.get(scenario_type, 0.0)), 0.0)
        if scenario_type == "spatial":
            probabilities[f"rate::{scenario_type}"] = rate
            continue
        scoped_mix = {
            label: float(value)
            for label, value in mix_map.items()
            if label.startswith(f"{scenario_type}::")
        }
        if not scoped_mix:
            probabilities[f"rate::{scenario_type}"] = rate
            continue
        for label, value in scoped_mix.items():
            probabilities[f"mix::{label}"] = rate * max(float(value), 0.0)
    total = sum(probabilities.values())
    if total <= 0.0:
        return {}
    return {key: value / total for key, value in probabilities.items()}


def _jensen_shannon_divergence(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    if not left and not right:
        return 0.0
    keys = sorted(set(left) | set(right))
    left_vector = np.asarray([float(left.get(key, 0.0)) for key in keys], dtype=float)
    right_vector = np.asarray([float(right.get(key, 0.0)) for key in keys], dtype=float)
    if left_vector.sum() <= 0.0:
        left_vector = np.full(len(keys), 1.0 / max(len(keys), 1), dtype=float)
    else:
        left_vector = left_vector / left_vector.sum()
    if right_vector.sum() <= 0.0:
        right_vector = np.full(len(keys), 1.0 / max(len(keys), 1), dtype=float)
    else:
        right_vector = right_vector / right_vector.sum()
    midpoint = 0.5 * (left_vector + right_vector)

    def _kl_divergence(probabilities: np.ndarray, mixture: np.ndarray) -> float:
        mask = probabilities > 0.0
        if not mask.any():
            return 0.0
        return float(np.sum(probabilities[mask] * np.log2(probabilities[mask] / mixture[mask])))

    return float(0.5 * _kl_divergence(left_vector, midpoint) + 0.5 * _kl_divergence(right_vector, midpoint))


def _cosine_distance(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    if not left and not right:
        return 0.0
    keys = sorted(set(left) | set(right))
    left_vector = np.asarray([float(left.get(key, 0.0)) for key in keys], dtype=float)
    right_vector = np.asarray([float(right.get(key, 0.0)) for key in keys], dtype=float)
    left_norm = float(np.linalg.norm(left_vector))
    right_norm = float(np.linalg.norm(right_vector))
    if left_norm == 0.0 and right_norm == 0.0:
        return 0.0
    if left_norm == 0.0 or right_norm == 0.0:
        return 1.0
    similarity = float(np.dot(left_vector, right_vector) / (left_norm * right_norm))
    return max(0.0, min(1.0, 1.0 - similarity))


def _mean_absolute_delta(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    keys = sorted(set(left) | set(right))
    if not keys:
        return 0.0
    return float(np.mean([abs(float(left.get(key, 0.0)) - float(right.get(key, 0.0))) for key in keys]))


def _prototype_overlap_distance(left: Mapping[str, list[str]], right: Mapping[str, list[str]]) -> tuple[float, int]:
    left_keys = {prototype_key for values in left.values() for prototype_key in values}
    right_keys = {prototype_key for values in right.values() for prototype_key in values}
    if not left_keys and not right_keys:
        return 0.0, 0
    shared = len(left_keys & right_keys)
    union = len(left_keys | right_keys)
    return 1.0 - (shared / float(max(union, 1))), shared


def _embedding_payload(
    *,
    scenario_rates: Mapping[str, float],
    scenario_mix_map: Mapping[str, float],
    embedding_map: Mapping[str, float],
    role_vector_map: Mapping[str, float],
    adaptation_rate_map: Mapping[str, float],
) -> tuple[list[str], list[float]]:
    feature_names: list[str] = []
    values: list[float] = []
    for scenario_type in PROFILE_SCENARIO_TYPES:
        feature_names.append(f"scenario_rate::{scenario_type}")
        values.append(float(scenario_rates.get(scenario_type, 0.0)))
    for label in sorted(scenario_mix_map):
        feature_names.append(f"scenario_mix::{label}")
        values.append(float(scenario_mix_map[label]))
    for label in sorted(embedding_map):
        feature_names.append(label)
        values.append(float(embedding_map[label]))
    for label in sorted(role_vector_map):
        feature_names.append(f"role::{label}")
        values.append(float(role_vector_map[label]))
    for scenario_type in PROFILE_SCENARIO_TYPES:
        feature_names.append(f"adaptation_rate::{scenario_type}")
        values.append(float(adaptation_rate_map.get(scenario_type, 0.0)))
    return feature_names, values


def build_team_profile_outputs(
    team_map_profile_features: pd.DataFrame,
    round_scenario_embedding: pd.DataFrame,
    scenario_cluster_membership: pd.DataFrame,
    scenario_prototype_distance: pd.DataFrame,
    prototype_round_index: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    _require_columns(
        team_map_profile_features,
        "team_map_profile_features",
        [column["name"] for column in TACTICS_CONTRACT["assets"]["team_map_profile_features"]["columns"]],
    )
    _require_columns(round_scenario_embedding, "round_scenario_embedding", ROUND_SCENARIO_EMBEDDING_COLUMNS)
    _require_columns(scenario_cluster_membership, "scenario_cluster_membership", SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS)
    _require_columns(scenario_prototype_distance, "scenario_prototype_distance", SCENARIO_PROTOTYPE_DISTANCE_COLUMNS)
    _require_columns(prototype_round_index, "prototype_round_index", PROTOTYPE_ROUND_INDEX_COLUMNS)

    if team_map_profile_features.empty:
        return _empty_frame(TEAM_MAP_PROFILE_COLUMNS), _empty_frame(TEAM_SIMILARITY_COLUMNS)

    embedding_context = scenario_cluster_membership[
        ["match_date", "match_id", "map_partition", "round_num", "map_name", "lineup_id", "lineup_index", "clan_name", "team", "scenario_type"]
    ].drop_duplicates()
    embedding_scope = round_scenario_embedding.merge(
        embedding_context,
        on=["match_id", "map_partition", "round_num", "clan_name", "team", "scenario_type"],
        how="inner",
    )

    raw_profiles: list[dict[str, Any]] = []
    for _, feature_row in team_map_profile_features.iterrows():
        scope_filter = (
            (scenario_cluster_membership["match_id"] == feature_row["match_id"])
            & (scenario_cluster_membership["map_partition"] == feature_row["map_partition"])
            & (scenario_cluster_membership["lineup_id"] == feature_row["lineup_id"])
            & (scenario_cluster_membership["clan_name"] == feature_row["clan_name"])
            & (scenario_cluster_membership["team"] == feature_row["team"])
        )
        membership_scope = scenario_cluster_membership.loc[scope_filter].copy()
        prototype_scope = scenario_prototype_distance.loc[scope_filter].copy()
        embedding_rows = embedding_scope.loc[
            (embedding_scope["match_id"] == feature_row["match_id"])
            & (embedding_scope["map_partition"] == feature_row["map_partition"])
            & (embedding_scope["lineup_id"] == feature_row["lineup_id"])
            & (embedding_scope["clan_name"] == feature_row["clan_name"])
            & (embedding_scope["team"] == feature_row["team"])
        ].copy()

        round_count = int(feature_row["round_count"])
        membership_counts, scenario_mix_map = _scenario_membership_summary(membership_scope)
        scenario_rate_map = _scenario_rate_summary(feature_row, membership_counts, round_count)
        role_vector_map = _normalized_sparse_map(
            _read_json_array(feature_row["role_feature_keys"]),
            _safe_float_list(_read_json_array(feature_row["role_feature_values"])),
        )
        embedding_map = _mean_embedding_map(embedding_rows)
        (
            prototype_lookup_keys,
            prototype_distance_means,
            representative_rounds,
            prototype_keys_by_scenario,
        ) = _prototype_summary(prototype_scope, prototype_round_index)

        raw_profiles.append(
            {
                **{column: feature_row[column] for column in PROFILE_SCOPE_COLUMNS},
                "feature_contract_version": feature_row["feature_contract_version"],
                "round_count": round_count,
                "scenario_rate_map": scenario_rate_map,
                "scenario_mix_map": scenario_mix_map,
                "role_vector_map": role_vector_map,
                "embedding_map": embedding_map,
                "prototype_lookup_keys_raw": prototype_lookup_keys,
                "prototype_distance_means_raw": prototype_distance_means,
                "prototype_keys_by_scenario": prototype_keys_by_scenario,
                "representative_rounds_raw": representative_rounds,
            }
        )

    opposite_lookup = {
        (
            profile["match_id"],
            profile["map_partition"],
            profile["clan_name"],
            profile["lineup_id"],
            profile["team"],
        ): profile
        for profile in raw_profiles
    }

    team_profile_rows: list[dict[str, Any]] = []
    for profile in raw_profiles:
        opposite = opposite_lookup.get(
            (
                profile["match_id"],
                profile["map_partition"],
                profile["clan_name"],
                profile["lineup_id"],
                _opposite_side(str(profile["team"])),
            )
        )
        adaptation_rate_map = {
            scenario_type: float(profile["scenario_rate_map"].get(scenario_type, 0.0))
            - float(opposite["scenario_rate_map"].get(scenario_type, 0.0) if opposite else 0.0)
            for scenario_type in PROFILE_SCENARIO_TYPES
        }
        embedding_feature_names, embedding_values = _embedding_payload(
            scenario_rates=profile["scenario_rate_map"],
            scenario_mix_map=profile["scenario_mix_map"],
            embedding_map=profile["embedding_map"],
            role_vector_map=profile["role_vector_map"],
            adaptation_rate_map=adaptation_rate_map,
        )
        team_profile_rows.append(
            {
                **{column: profile[column] for column in PROFILE_SCOPE_COLUMNS},
                "feature_contract_version": profile["feature_contract_version"],
                "round_count": profile["round_count"],
                "opposite_side": opposite["team"] if opposite else "",
                "scenario_rate_labels": _json_dumps(list(PROFILE_SCENARIO_TYPES)),
                "scenario_rates": _json_dumps([float(profile["scenario_rate_map"].get(scenario_type, 0.0)) for scenario_type in PROFILE_SCENARIO_TYPES]),
                "scenario_mix_labels": _json_dumps(sorted(profile["scenario_mix_map"])),
                "scenario_mix_values": _json_dumps(
                    [float(profile["scenario_mix_map"][label]) for label in sorted(profile["scenario_mix_map"])]
                ),
                "role_tendency_keys": _json_dumps(sorted(profile["role_vector_map"])),
                "role_tendency_values": _json_dumps(
                    [float(profile["role_vector_map"][label]) for label in sorted(profile["role_vector_map"])]
                ),
                "prototype_lookup_keys": _json_dumps(list(profile["prototype_lookup_keys_raw"])),
                "prototype_distance_means": _json_dumps([float(value) for value in profile["prototype_distance_means_raw"]]),
                "representative_rounds": _json_dumps(profile["representative_rounds_raw"]),
                "adaptation_delta_labels": _json_dumps(list(PROFILE_SCENARIO_TYPES)),
                "adaptation_delta_values": _json_dumps(
                    [float(adaptation_rate_map[scenario_type]) for scenario_type in PROFILE_SCENARIO_TYPES]
                ),
                "team_embedding_feature_names": _json_dumps(embedding_feature_names),
                "team_embedding": _json_dumps([float(value) for value in embedding_values]),
            }
        )
        profile["adaptation_rate_map"] = adaptation_rate_map

    team_map_profile = _sort_frame(
        pd.DataFrame(team_profile_rows)[TEAM_MAP_PROFILE_COLUMNS],
        TEAM_MAP_PROFILE_PARTITION_KEYS + ["team", "clan_name", "lineup_id"],
    )

    similarity_rows: list[dict[str, Any]] = []
    for _, group_frame in team_map_profile.groupby(["map_name", "team"], sort=True, dropna=False):
        group_profiles = [profile for profile in raw_profiles if profile["map_name"] == group_frame.iloc[0]["map_name"] and profile["team"] == group_frame.iloc[0]["team"]]
        for reference in group_profiles:
            for candidate in group_profiles:
                if (
                    reference["match_id"] == candidate["match_id"]
                    and reference["map_partition"] == candidate["map_partition"]
                    and reference["lineup_id"] == candidate["lineup_id"]
                    and reference["team"] == candidate["team"]
                ):
                    continue
                scenario_mix_divergence = _jensen_shannon_divergence(
                    _build_probability_map(reference),
                    _build_probability_map(candidate),
                )
                role_cosine_distance = _cosine_distance(reference["role_vector_map"], candidate["role_vector_map"])
                adaptation_delta_distance = _mean_absolute_delta(
                    reference["adaptation_rate_map"],
                    candidate["adaptation_rate_map"],
                )
                prototype_overlap_distance, shared_prototype_count = _prototype_overlap_distance(
                    reference["prototype_keys_by_scenario"],
                    candidate["prototype_keys_by_scenario"],
                )
                # Jensen-Shannon divergence is stable for mixture-style probability payloads.
                # Cosine distance handles normalized spatial role vectors, while the other
                # components keep side adaptation and prototype overlap visible to analysts.
                overall_distance = (
                    (0.55 * scenario_mix_divergence)
                    + (0.20 * role_cosine_distance)
                    + (0.15 * adaptation_delta_distance)
                    + (0.10 * prototype_overlap_distance)
                )
                similarity_rows.append(
                    {
                        "match_date": reference["match_date"],
                        "reference_match_id": reference["match_id"],
                        "reference_map_partition": reference["map_partition"],
                        "map_name": reference["map_name"],
                        "reference_lineup_id": reference["lineup_id"],
                        "reference_lineup_index": int(reference["lineup_index"]),
                        "reference_clan_name": reference["clan_name"],
                        "reference_team": reference["team"],
                        "candidate_match_date": candidate["match_date"],
                        "candidate_match_id": candidate["match_id"],
                        "candidate_map_partition": candidate["map_partition"],
                        "candidate_lineup_id": candidate["lineup_id"],
                        "candidate_lineup_index": int(candidate["lineup_index"]),
                        "candidate_clan_name": candidate["clan_name"],
                        "candidate_team": candidate["team"],
                        "comparison_context": "self_analysis"
                        if reference["clan_name"] == candidate["clan_name"]
                        else "opponent_scouting",
                        "distance_metric": "weighted_jsd_cosine_l1_jaccard",
                        "divergence_metric": "jensen_shannon",
                        "scenario_mix_divergence": float(scenario_mix_divergence),
                        "role_cosine_distance": float(role_cosine_distance),
                        "adaptation_delta_distance": float(adaptation_delta_distance),
                        "prototype_overlap_distance": float(prototype_overlap_distance),
                        "overall_distance": float(overall_distance),
                        "similarity_score": float(max(0.0, 1.0 - overall_distance)),
                        "shared_prototype_count": int(shared_prototype_count),
                        "distance_components": _json_dumps(
                            {
                                "scenario_mix_divergence": float(scenario_mix_divergence),
                                "role_cosine_distance": float(role_cosine_distance),
                                "adaptation_delta_distance": float(adaptation_delta_distance),
                                "prototype_overlap_distance": float(prototype_overlap_distance),
                            }
                        ),
                    }
                )

    team_similarity = _sort_frame(
        pd.DataFrame(similarity_rows, columns=TEAM_SIMILARITY_COLUMNS),
        TEAM_SIMILARITY_PARTITION_KEYS + ["reference_team", "reference_clan_name", "reference_lineup_id", "overall_distance", "candidate_clan_name"],
    )
    return team_map_profile, team_similarity


def retrieve_team_prototype_rounds(
    team_map_profile: pd.DataFrame,
    *,
    lineup_id: str,
    match_id: str | None = None,
    map_partition: str | None = None,
    team: str | None = None,
    scenario_type: str | None = None,
) -> pd.DataFrame:
    _require_columns(team_map_profile, "team_map_profile", TEAM_MAP_PROFILE_COLUMNS)
    scoped = team_map_profile.loc[team_map_profile["lineup_id"].astype(str) == str(lineup_id)].copy()
    if match_id is not None:
        scoped = scoped.loc[scoped["match_id"].astype(str) == str(match_id)].copy()
    if map_partition is not None:
        scoped = scoped.loc[scoped["map_partition"].astype(str) == str(map_partition)].copy()
    if team is not None:
        scoped = scoped.loc[scoped["team"].astype(str) == str(team)].copy()

    rows: list[dict[str, Any]] = []
    for _, profile_row in scoped.iterrows():
        for round_row in json.loads(str(profile_row["representative_rounds"])):
            if scenario_type is not None and str(round_row["scenario_type"]) != str(scenario_type):
                continue
            rows.append(
                {
                    "match_date": profile_row["match_date"],
                    "match_id": profile_row["match_id"],
                    "map_partition": profile_row["map_partition"],
                    "map_name": profile_row["map_name"],
                    "lineup_id": profile_row["lineup_id"],
                    "clan_name": profile_row["clan_name"],
                    "team": profile_row["team"],
                    **round_row,
                }
            )
    if not rows:
        return _empty_frame(
            [
                "match_date",
                "match_id",
                "map_partition",
                "map_name",
                "lineup_id",
                "clan_name",
                "team",
                "rank",
                "scenario_type",
                "prototype_lookup_key",
                "prototype_distance_mean",
                "source_match_id",
                "source_map_partition",
                "source_round_num",
                "source_map_name",
                "source_lineup_id",
                "source_lineup_index",
                "source_clan_name",
                "source_team",
                "source_asset",
                "prototype_metadata",
            ]
        )
    return _sort_frame(
        pd.DataFrame(rows),
        ["match_date", "match_id", "map_partition", "team", "scenario_type", "rank"],
    )


def search_team_similarity(
    team_similarity: pd.DataFrame,
    *,
    reference_lineup_id: str,
    reference_match_id: str | None = None,
    map_name: str | None = None,
    team: str | None = None,
    comparison_context: str | None = None,
    top_k: int = 5,
) -> pd.DataFrame:
    _require_columns(team_similarity, "team_similarity", TEAM_SIMILARITY_COLUMNS)
    scoped = team_similarity.loc[team_similarity["reference_lineup_id"].astype(str) == str(reference_lineup_id)].copy()
    if reference_match_id is not None:
        scoped = scoped.loc[scoped["reference_match_id"].astype(str) == str(reference_match_id)].copy()
    if map_name is not None:
        scoped = scoped.loc[scoped["map_name"].astype(str) == str(map_name)].copy()
    if team is not None:
        scoped = scoped.loc[scoped["reference_team"].astype(str) == str(team)].copy()
    if comparison_context is not None:
        scoped = scoped.loc[scoped["comparison_context"].astype(str) == str(comparison_context)].copy()
    scoped = scoped.sort_values(["overall_distance", "similarity_score"], ascending=[True, False]).reset_index(drop=True)
    if top_k > 0:
        scoped = scoped.head(top_k).reset_index(drop=True)
    return scoped


@dataclass
class TeamProfileRunner:
    feature_asset_source: ExtractionSource
    scenario_asset_source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        team_map_profile_features = self.feature_asset_source.read_table("team_map_profile_features", effective_filter)
        prototype_round_index = self.feature_asset_source.read_table("prototype_round_index", effective_filter)
        round_scenario_embedding = self.scenario_asset_source.read_table("round_scenario_embedding", effective_filter)
        scenario_cluster_membership = self.scenario_asset_source.read_table("scenario_cluster_membership", effective_filter)
        scenario_prototype_distance = self.scenario_asset_source.read_table("scenario_prototype_distance", effective_filter)

        team_map_profile, team_similarity = build_team_profile_outputs(
            team_map_profile_features,
            round_scenario_embedding,
            scenario_cluster_membership,
            scenario_prototype_distance,
            prototype_round_index,
        )
        output_filter = _resolved_output_filter(team_map_profile, effective_filter)

        team_profile_path = self.writer.write_asset(
            "team_map_profile",
            team_map_profile,
            TEAM_MAP_PROFILE_PARTITION_KEYS + ["team", "clan_name", "lineup_id"],
            mode,
            output_filter,
        )
        team_similarity_path = self.writer.write_asset(
            "team_similarity",
            team_similarity,
            TEAM_SIMILARITY_PARTITION_KEYS + ["reference_team", "reference_clan_name", "reference_lineup_id", "overall_distance"],
            mode,
            output_filter,
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=output_filter,
            assets={
                "team_map_profile": ExtractionAssetResult(
                    asset_name="team_map_profile",
                    row_count=len(team_map_profile),
                    output_path=team_profile_path,
                    completeness_report={
                        "row_count": len(team_map_profile),
                        "lineup_count": int(team_map_profile["lineup_id"].nunique()) if not team_map_profile.empty else 0,
                    },
                ),
                "team_similarity": ExtractionAssetResult(
                    asset_name="team_similarity",
                    row_count=len(team_similarity),
                    output_path=team_similarity_path,
                    completeness_report={
                        "row_count": len(team_similarity),
                        "reference_lineup_count": int(team_similarity["reference_lineup_id"].nunique()) if not team_similarity.empty else 0,
                    },
                ),
            },
        )


__all__ = [
    "CsvAssetWriter",
    "CsvDirectorySource",
    "TEAM_MAP_PROFILE_COLUMNS",
    "TEAM_SIMILARITY_COLUMNS",
    "PartitionFilter",
    "TeamProfileRunner",
    "build_team_profile_outputs",
    "retrieve_team_prototype_rounds",
    "search_team_similarity",
]
