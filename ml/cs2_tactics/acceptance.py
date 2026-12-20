"""Acceptance-layer evaluation, tactic cards, and demo workflow artifacts for CS2 tactics."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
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
from .features import PLAYER_ROLE_FEATURE_COLUMNS, ROUND_SCENARIO_FEATURE_COLUMNS
from .scenario_models import (
    ROUND_SCENARIO_EMBEDDING_COLUMNS,
    SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS,
    SCENARIO_PROTOTYPE_DISTANCE_COLUMNS,
)
from .semantic_contract import TACTICS_CONTRACT, TACTICS_CONTRACT_VERSION
from .team_profiles import TEAM_MAP_PROFILE_COLUMNS, TEAM_SIMILARITY_COLUMNS


MODELLED_SCENARIO_TYPES = ("economy", "tempo", "utility", "postplant")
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
    "scenario_type",
]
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
CLUSTER_STABILITY_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["cluster_stability_evidence"]["columns"]
]
TEMPORAL_ROBUSTNESS_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["temporal_robustness_evidence"]["columns"]
]
NEAREST_NEIGHBOR_SANITY_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["nearest_neighbor_sanity"]["columns"]
]
TACTIC_CARD_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["tactic_cards"]["columns"]]
DEMO_WORKFLOW_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["demo_workflow_artifacts"]["columns"]
]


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


def _extract_map(labels_value: Any, values_value: Any) -> dict[str, float]:
    labels = [str(label) for label in _read_json_array(labels_value)]
    values = _safe_float_list(_read_json_array(values_value))
    return {label: float(value) for label, value in zip(labels, values)}


def _mean_mapping(records: Sequence[Mapping[str, float]]) -> dict[str, float]:
    if not records:
        return {}
    sums: dict[str, float] = {}
    for record in records:
        for key, value in record.items():
            sums[str(key)] = sums.get(str(key), 0.0) + float(value)
    count = float(len(records))
    return {key: value / count for key, value in sums.items()}


def _top_signature_rows(
    cluster_map: Mapping[str, float],
    baseline_map: Mapping[str, float],
    *,
    top_k: int = 3,
) -> list[dict[str, float | str]]:
    rows = [
        {
            "feature_name": key,
            "cluster_mean": float(cluster_map.get(key, 0.0)),
            "scenario_mean": float(baseline_map.get(key, 0.0)),
            "delta": float(cluster_map.get(key, 0.0) - baseline_map.get(key, 0.0)),
        }
        for key in sorted(set(cluster_map) | set(baseline_map))
    ]
    rows.sort(key=lambda row: (-abs(float(row["delta"])), str(row["feature_name"])))
    return rows[:top_k]


def _top_sparse_rows(cluster_map: Mapping[str, float], *, top_k: int = 3) -> list[dict[str, float | str]]:
    rows = [
        {"feature_key": key, "cluster_mean": float(value)}
        for key, value in cluster_map.items()
        if float(value) > 0.0
    ]
    rows.sort(key=lambda row: (-float(row["cluster_mean"]), str(row["feature_key"])))
    return rows[:top_k]


def _jensen_shannon_divergence(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    keys = sorted(set(left) | set(right))
    if not keys:
        return 0.0
    left_vector = np.asarray([float(left.get(key, 0.0)) for key in keys], dtype=float)
    right_vector = np.asarray([float(right.get(key, 0.0)) for key in keys], dtype=float)
    left_total = float(left_vector.sum())
    right_total = float(right_vector.sum())
    if left_total <= 0.0:
        left_vector = np.full(len(keys), 1.0 / float(len(keys)), dtype=float)
    else:
        left_vector = left_vector / left_total
    if right_total <= 0.0:
        right_vector = np.full(len(keys), 1.0 / float(len(keys)), dtype=float)
    else:
        right_vector = right_vector / right_total
    midpoint = 0.5 * (left_vector + right_vector)

    def _kl_divergence(probabilities: np.ndarray, mixture: np.ndarray) -> float:
        mask = probabilities > 0.0
        if not mask.any():
            return 0.0
        return float(np.sum(probabilities[mask] * np.log2(probabilities[mask] / mixture[mask])))

    return float(0.5 * _kl_divergence(left_vector, midpoint) + 0.5 * _kl_divergence(right_vector, midpoint))


def _jaccard_ratio(left: Sequence[str], right: Sequence[str]) -> float:
    left_set = {str(value) for value in left if str(value).strip()}
    right_set = {str(value) for value in right if str(value).strip()}
    if not left_set and not right_set:
        return 1.0
    return float(len(left_set & right_set)) / float(max(len(left_set | right_set), 1))


def _round_key_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "match_date": str(row["match_date"]),
        "match_id": str(row["match_id"]),
        "map_partition": str(row["map_partition"]),
        "round_num": int(row["round_num"]),
        "clan_name": str(row["clan_name"]),
        "team": str(row["team"]),
    }


def _build_scenario_evidence(
    round_scenario_features: pd.DataFrame,
    round_scenario_embedding: pd.DataFrame,
    scenario_cluster_membership: pd.DataFrame,
    scenario_prototype_distance: pd.DataFrame,
) -> pd.DataFrame:
    _require_columns(round_scenario_features, "round_scenario_features", ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(round_scenario_embedding, "round_scenario_embedding", ROUND_SCENARIO_EMBEDDING_COLUMNS)
    _require_columns(scenario_cluster_membership, "scenario_cluster_membership", SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS)
    _require_columns(scenario_prototype_distance, "scenario_prototype_distance", SCENARIO_PROTOTYPE_DISTANCE_COLUMNS)

    if round_scenario_features.empty:
        return pd.DataFrame()

    join_columns = ["match_id", "map_partition", "round_num", "clan_name", "team", "scenario_type"]
    prototype_columns = join_columns + ["artifact_key", "prototype_lookup_keys", "prototype_distances"]
    feature_columns = ROUND_SCOPE_COLUMNS + [
        "numeric_feature_names",
        "numeric_feature_vector",
        "sparse_feature_keys",
        "sparse_feature_values",
    ]
    merged = scenario_cluster_membership.merge(
        round_scenario_embedding[join_columns + ["embedding"]],
        on=join_columns,
        how="inner",
    ).merge(
        round_scenario_features[feature_columns],
        on=ROUND_SCOPE_COLUMNS,
        how="inner",
    ).merge(
        scenario_prototype_distance[prototype_columns],
        on=join_columns + ["artifact_key"],
        how="left",
    )

    rows: list[dict[str, Any]] = []
    for _, row in merged.iterrows():
        numeric_feature_map = _extract_map(row["numeric_feature_names"], row["numeric_feature_vector"])
        sparse_feature_map = _extract_map(row["sparse_feature_keys"], row["sparse_feature_values"])
        soft_membership = _safe_float_list(_read_json_array(row["soft_membership"]))
        prototype_lookup_keys = [str(value) for value in _read_json_array(row.get("prototype_lookup_keys", []))]
        prototype_distances = _safe_float_list(_read_json_array(row.get("prototype_distances", [])))
        rows.append(
            {
                **{column: row[column] for column in ROUND_SCOPE_COLUMNS},
                "artifact_key": str(row["artifact_key"]),
                "model_family": str(row["model_family"]),
                "feature_contract_version": str(row["feature_contract_version"]),
                "cluster_labels_raw": [str(value) for value in _read_json_array(row["cluster_labels"])],
                "primary_cluster_label": str(row["primary_cluster_label"]),
                "soft_membership_raw": soft_membership,
                "membership_confidence": float(max(soft_membership) if soft_membership else 0.0),
                "embedding_vector": _safe_float_list(_read_json_array(row["embedding"])),
                "prototype_lookup_keys_raw": prototype_lookup_keys,
                "prototype_distances_raw": prototype_distances,
                "nearest_prototype_distance": float(min(prototype_distances) if prototype_distances else 0.0),
                "numeric_feature_map": numeric_feature_map,
                "sparse_feature_map": sparse_feature_map,
            }
        )
    return pd.DataFrame(rows)


def _build_cluster_signature_lookup(scenario_evidence: pd.DataFrame) -> dict[tuple[str, str, str], dict[str, Any]]:
    if scenario_evidence.empty:
        return {}

    baseline_numeric = {
        str(scenario_type): _mean_mapping(frame["numeric_feature_map"].tolist())
        for scenario_type, frame in scenario_evidence.groupby("scenario_type", sort=True, dropna=False)
    }
    lookup: dict[tuple[str, str, str], dict[str, Any]] = {}
    for (map_name, scenario_type, cluster_label), frame in scenario_evidence.groupby(
        ["map_name", "scenario_type", "primary_cluster_label"],
        sort=True,
        dropna=False,
    ):
        cluster_numeric = _mean_mapping(frame["numeric_feature_map"].tolist())
        cluster_sparse = _mean_mapping(frame["sparse_feature_map"].tolist())
        lookup[(str(map_name), str(scenario_type), str(cluster_label))] = {
            "numeric_signature": _top_signature_rows(cluster_numeric, baseline_numeric.get(str(scenario_type), {})),
            "sparse_signature": _top_sparse_rows(cluster_sparse),
            "support_round_count": int(len(frame)),
        }
    return lookup


def build_cluster_stability_evidence(
    scenario_evidence: pd.DataFrame,
    *,
    bootstrap_iterations: int = 24,
    sample_fraction: float = 0.75,
    random_state: int = 42,
) -> pd.DataFrame:
    if scenario_evidence.empty:
        return _empty_frame(CLUSTER_STABILITY_COLUMNS)

    rng = np.random.default_rng(random_state)
    rows: list[dict[str, Any]] = []
    for (map_name, scenario_type, artifact_key, cluster_label), frame in scenario_evidence.groupby(
        ["map_name", "scenario_type", "artifact_key", "primary_cluster_label"],
        sort=True,
        dropna=False,
    ):
        embeddings = np.asarray(frame["embedding_vector"].tolist(), dtype=float)
        if embeddings.size == 0:
            continue
        support = int(len(frame))
        sample_size = max(1, min(support, int(math.ceil(support * sample_fraction))))
        centroid = embeddings.mean(axis=0)
        centroid_distances: list[float] = []
        support_ratios: list[float] = []
        for _ in range(bootstrap_iterations):
            sampled_indexes = rng.integers(0, support, size=sample_size)
            sampled = embeddings[sampled_indexes]
            sampled_centroid = sampled.mean(axis=0)
            centroid_distances.append(float(np.linalg.norm(sampled_centroid - centroid)))
            support_ratios.append(float(len(set(sampled_indexes.tolist()))) / float(max(support, 1)))

        mean_membership = float(frame["membership_confidence"].mean())
        mean_prototype_distance = float(frame["nearest_prototype_distance"].mean())
        centroid_distance_mean = float(np.mean(centroid_distances)) if centroid_distances else 0.0
        support_ratio_mean = float(np.mean(support_ratios)) if support_ratios else 0.0
        stability_score = float(
            np.clip(
                mean_membership
                * (1.0 / (1.0 + centroid_distance_mean))
                * max(support_ratio_mean, 1.0 / float(max(support, 1))),
                0.0,
                1.0,
            )
        )
        rows.append(
            {
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "map_name": str(map_name),
                "scenario_type": str(scenario_type),
                "artifact_key": str(artifact_key),
                "primary_cluster_label": str(cluster_label),
                "cluster_support_rounds": support,
                "bootstrap_iterations": int(bootstrap_iterations),
                "bootstrap_sample_size": int(sample_size),
                "mean_membership_confidence": mean_membership,
                "mean_primary_prototype_distance": mean_prototype_distance,
                "bootstrap_centroid_distance_mean": centroid_distance_mean,
                "bootstrap_centroid_distance_std": float(np.std(centroid_distances)) if centroid_distances else 0.0,
                "bootstrap_support_ratio_mean": support_ratio_mean,
                "stability_score": stability_score,
                "stability_pass": bool(stability_score >= 0.35 and support >= 2),
                "evidence_round_keys": _json_dumps([_round_key_payload(row) for _, row in frame.iterrows()]),
            }
        )
    return _sort_frame(
        pd.DataFrame(rows, columns=CLUSTER_STABILITY_COLUMNS),
        ["map_name", "scenario_type", "primary_cluster_label"],
    )


def build_temporal_robustness_evidence(team_map_profile: pd.DataFrame) -> pd.DataFrame:
    _require_columns(team_map_profile, "team_map_profile", TEAM_MAP_PROFILE_COLUMNS)
    if team_map_profile.empty:
        return _empty_frame(TEMPORAL_ROBUSTNESS_COLUMNS)

    enriched_rows: list[dict[str, Any]] = []
    for _, row in team_map_profile.iterrows():
        scenario_rate_map = _extract_map(row["scenario_rate_labels"], row["scenario_rates"])
        scenario_mix_map = _extract_map(row["scenario_mix_labels"], row["scenario_mix_values"])
        representative_rounds = list(json.loads(str(row["representative_rounds"])))
        representative_by_scenario: dict[str, list[str]] = {}
        for round_row in representative_rounds:
            representative_by_scenario.setdefault(str(round_row["scenario_type"]), []).append(
                str(round_row["prototype_lookup_key"])
            )
        enriched_rows.append(
            {
                **{column: row[column] for column in PROFILE_SCOPE_COLUMNS},
                "scenario_rate_map": scenario_rate_map,
                "scenario_mix_map": scenario_mix_map,
                "representative_by_scenario": representative_by_scenario,
            }
        )

    rows: list[dict[str, Any]] = []
    enriched = pd.DataFrame(enriched_rows)
    for (_, lineup_id, team), frame in enriched.groupby(["map_name", "lineup_id", "team"], sort=True, dropna=False):
        ordered = frame.sort_values(["match_date", "match_id", "map_partition"]).reset_index(drop=True)
        for left_index in range(len(ordered) - 1):
            left = ordered.iloc[left_index]
            right = ordered.iloc[left_index + 1]
            for scenario_type in MODELLED_SCENARIO_TYPES:
                left_mix = {
                    label: float(value)
                    for label, value in left["scenario_mix_map"].items()
                    if label.startswith(f"{scenario_type}::")
                }
                right_mix = {
                    label: float(value)
                    for label, value in right["scenario_mix_map"].items()
                    if label.startswith(f"{scenario_type}::")
                }
                if not left_mix and not right_mix:
                    continue
                left_label = max(left_mix, key=left_mix.get) if left_mix else ""
                right_label = max(right_mix, key=right_mix.get) if right_mix else ""
                mix_divergence = _jensen_shannon_divergence(left_mix, right_mix)
                prototype_overlap_ratio = _jaccard_ratio(
                    left["representative_by_scenario"].get(scenario_type, []),
                    right["representative_by_scenario"].get(scenario_type, []),
                )
                scenario_rate_delta = abs(
                    float(left["scenario_rate_map"].get(scenario_type, 0.0))
                    - float(right["scenario_rate_map"].get(scenario_type, 0.0))
                )
                robustness_score = float(
                    np.clip(
                        1.0
                        - (
                            (0.5 * mix_divergence)
                            + (0.3 * (1.0 - prototype_overlap_ratio))
                            + (0.2 * min(scenario_rate_delta, 1.0))
                        ),
                        0.0,
                        1.0,
                    )
                )
                rows.append(
                    {
                        "feature_contract_version": TACTICS_CONTRACT_VERSION,
                        "map_name": str(left["map_name"]),
                        "scenario_type": scenario_type,
                        "lineup_id": str(lineup_id),
                        "clan_name": str(left["clan_name"]),
                        "team": str(team),
                        "reference_match_date": str(left["match_date"]),
                        "reference_match_id": str(left["match_id"]),
                        "reference_map_partition": str(left["map_partition"]),
                        "comparison_match_date": str(right["match_date"]),
                        "comparison_match_id": str(right["match_id"]),
                        "comparison_map_partition": str(right["map_partition"]),
                        "reference_primary_cluster_label": str(left_label),
                        "comparison_primary_cluster_label": str(right_label),
                        "scenario_mix_divergence": mix_divergence,
                        "prototype_overlap_ratio": prototype_overlap_ratio,
                        "scenario_rate_delta": scenario_rate_delta,
                        "temporal_robustness_score": robustness_score,
                        "temporal_pass": bool(robustness_score >= 0.35),
                    }
                )
    return _sort_frame(
        pd.DataFrame(rows, columns=TEMPORAL_ROBUSTNESS_COLUMNS),
        ["map_name", "lineup_id", "team", "reference_match_date", "scenario_type"],
    )


def build_nearest_neighbor_sanity(
    scenario_evidence: pd.DataFrame,
    *,
    top_k: int = 2,
) -> pd.DataFrame:
    if scenario_evidence.empty:
        return _empty_frame(NEAREST_NEIGHBOR_SANITY_COLUMNS)

    rows: list[dict[str, Any]] = []
    for (map_name, scenario_type), frame in scenario_evidence.groupby(["map_name", "scenario_type"], sort=True, dropna=False):
        if len(frame) < 2:
            continue
        embeddings = np.asarray(frame["embedding_vector"].tolist(), dtype=float)
        distances = np.linalg.norm(embeddings[:, None, :] - embeddings[None, :, :], axis=2)
        np.fill_diagonal(distances, np.inf)
        neighbor_order = np.argsort(distances, axis=1)
        scoped_top_k = min(int(top_k), len(frame) - 1)
        for row_index, (_, reference) in enumerate(frame.reset_index(drop=True).iterrows()):
            for rank, neighbor_index in enumerate(neighbor_order[row_index, :scoped_top_k], start=1):
                candidate = frame.reset_index(drop=True).iloc[int(neighbor_index)]
                rows.append(
                    {
                        "feature_contract_version": TACTICS_CONTRACT_VERSION,
                        "map_name": str(map_name),
                        "scenario_type": str(scenario_type),
                        "reference_match_date": str(reference["match_date"]),
                        "reference_match_id": str(reference["match_id"]),
                        "reference_map_partition": str(reference["map_partition"]),
                        "reference_round_num": int(reference["round_num"]),
                        "reference_lineup_id": str(reference["lineup_id"]),
                        "reference_clan_name": str(reference["clan_name"]),
                        "reference_team": str(reference["team"]),
                        "reference_primary_cluster_label": str(reference["primary_cluster_label"]),
                        "neighbor_rank": int(rank),
                        "neighbor_match_date": str(candidate["match_date"]),
                        "neighbor_match_id": str(candidate["match_id"]),
                        "neighbor_map_partition": str(candidate["map_partition"]),
                        "neighbor_round_num": int(candidate["round_num"]),
                        "neighbor_lineup_id": str(candidate["lineup_id"]),
                        "neighbor_clan_name": str(candidate["clan_name"]),
                        "neighbor_team": str(candidate["team"]),
                        "neighbor_primary_cluster_label": str(candidate["primary_cluster_label"]),
                        "neighbor_distance": float(distances[row_index, int(neighbor_index)]),
                        "same_cluster": bool(
                            str(reference["primary_cluster_label"]) == str(candidate["primary_cluster_label"])
                        ),
                        "shared_prototype_overlap_ratio": _jaccard_ratio(
                            reference["prototype_lookup_keys_raw"],
                            candidate["prototype_lookup_keys_raw"],
                        ),
                    }
                )
    return _sort_frame(
        pd.DataFrame(rows, columns=NEAREST_NEIGHBOR_SANITY_COLUMNS),
        ["map_name", "scenario_type", "reference_match_date", "reference_round_num", "neighbor_rank"],
    )


def _build_card_summary(
    *,
    primary_cluster_label: str,
    primary_cluster_share: float,
    scenario_rate: float,
    numeric_signature: Sequence[Mapping[str, Any]],
    sparse_signature: Sequence[Mapping[str, Any]],
    prototype_rounds: Sequence[Mapping[str, Any]],
) -> str:
    parts = [
        f"Primary cluster {primary_cluster_label} at {primary_cluster_share:.3f} share",
        f"scenario rate {scenario_rate:.3f}",
    ]
    if numeric_signature:
        numeric_text = ", ".join(
            f"{row['feature_name']}={float(row['cluster_mean']):.3f}" for row in numeric_signature[:2]
        )
        parts.append(f"centroid numeric signature {numeric_text}")
    if sparse_signature:
        sparse_text = ", ".join(str(row["feature_key"]) for row in sparse_signature[:2])
        parts.append(f"centroid sparse signature {sparse_text}")
    if prototype_rounds:
        prototype_text = ", ".join(
            f"{row['source_match_id']}:{int(row['source_round_num'])}" for row in prototype_rounds[:2]
        )
        parts.append(f"prototype rounds {prototype_text}")
    return "; ".join(parts)


def build_tactic_cards(
    round_scenario_features: pd.DataFrame,
    round_scenario_embedding: pd.DataFrame,
    scenario_cluster_membership: pd.DataFrame,
    scenario_prototype_distance: pd.DataFrame,
    team_map_profile: pd.DataFrame,
) -> pd.DataFrame:
    _require_columns(team_map_profile, "team_map_profile", TEAM_MAP_PROFILE_COLUMNS)
    if team_map_profile.empty:
        return _empty_frame(TACTIC_CARD_COLUMNS)

    scenario_evidence = _build_scenario_evidence(
        round_scenario_features,
        round_scenario_embedding,
        scenario_cluster_membership,
        scenario_prototype_distance,
    )
    signature_lookup = _build_cluster_signature_lookup(scenario_evidence)

    rows: list[dict[str, Any]] = []
    for _, row in team_map_profile.iterrows():
        scenario_rate_map = _extract_map(row["scenario_rate_labels"], row["scenario_rates"])
        scenario_mix_map = _extract_map(row["scenario_mix_labels"], row["scenario_mix_values"])
        role_tendency_map = _extract_map(row["role_tendency_keys"], row["role_tendency_values"])
        role_tendency_snapshot = [
            {"feature_key": key, "value": float(value)}
            for key, value in sorted(role_tendency_map.items(), key=lambda item: (-abs(item[1]), item[0]))[:3]
        ]
        representative_rounds = list(json.loads(str(row["representative_rounds"])))
        for scenario_type in MODELLED_SCENARIO_TYPES:
            scenario_mix = {
                label: float(value)
                for label, value in scenario_mix_map.items()
                if label.startswith(f"{scenario_type}::")
            }
            if not scenario_mix:
                continue
            primary_mix_label = max(scenario_mix, key=scenario_mix.get)
            primary_cluster_label = (
                primary_mix_label.split("::", 1)[1] if "::" in primary_mix_label else primary_mix_label
            )
            primary_cluster_share = float(scenario_mix[primary_mix_label])
            signature = signature_lookup.get((str(row["map_name"]), scenario_type, primary_cluster_label), {})
            prototype_rounds = [
                prototype_row
                for prototype_row in representative_rounds
                if str(prototype_row["scenario_type"]) == scenario_type
            ]
            card_id = "::".join(
                [
                    str(row["match_id"]),
                    str(row["map_partition"]),
                    str(row["lineup_id"]),
                    str(row["team"]),
                    scenario_type,
                ]
            )
            rows.append(
                {
                    "feature_contract_version": TACTICS_CONTRACT_VERSION,
                    "match_date": str(row["match_date"]),
                    "match_id": str(row["match_id"]),
                    "map_partition": str(row["map_partition"]),
                    "map_name": str(row["map_name"]),
                    "lineup_id": str(row["lineup_id"]),
                    "lineup_index": int(row["lineup_index"]),
                    "clan_name": str(row["clan_name"]),
                    "team": str(row["team"]),
                    "scenario_type": scenario_type,
                    "card_id": card_id,
                    "primary_cluster_label": str(primary_cluster_label),
                    "primary_cluster_share": primary_cluster_share,
                    "scenario_rate": float(scenario_rate_map.get(scenario_type, 0.0)),
                    "centroid_numeric_signature": _json_dumps(signature.get("numeric_signature", [])),
                    "centroid_sparse_signature": _json_dumps(signature.get("sparse_signature", [])),
                    "prototype_rounds": _json_dumps(prototype_rounds),
                    "role_tendency_snapshot": _json_dumps(role_tendency_snapshot),
                    "summary_text": _build_card_summary(
                        primary_cluster_label=str(primary_cluster_label),
                        primary_cluster_share=primary_cluster_share,
                        scenario_rate=float(scenario_rate_map.get(scenario_type, 0.0)),
                        numeric_signature=signature.get("numeric_signature", []),
                        sparse_signature=signature.get("sparse_signature", []),
                        prototype_rounds=prototype_rounds,
                    ),
                    "traceability_sources": _json_dumps(
                        {
                            "scenario_mix_labels": sorted(scenario_mix.keys()),
                            "prototype_lookup_keys": [row["prototype_lookup_key"] for row in prototype_rounds],
                            "cluster_support_round_count": int(signature.get("support_round_count", 0)),
                        }
                    ),
                }
            )
    return _sort_frame(
        pd.DataFrame(rows, columns=TACTIC_CARD_COLUMNS),
        ["match_date", "match_id", "map_partition", "team", "scenario_type"],
    )


def _build_player_snapshot(
    player_role_features: pd.DataFrame,
    *,
    match_id: str,
    map_partition: str,
    lineup_id: str,
    team: str,
) -> list[dict[str, Any]]:
    if player_role_features.empty:
        return []
    scoped = player_role_features.loc[
        (player_role_features["match_id"].astype(str) == str(match_id))
        & (player_role_features["map_partition"].astype(str) == str(map_partition))
        & (player_role_features["lineup_id"].astype(str) == str(lineup_id))
        & (player_role_features["team"].astype(str) == str(team))
    ].copy()
    if scoped.empty:
        return []
    scoped = scoped.sort_values(["rounds_played", "player_token"], ascending=[False, True]).reset_index(drop=True)
    rows: list[dict[str, Any]] = []
    for _, row in scoped.iterrows():
        occupancy_map = _extract_map(row["occupancy_feature_keys"], row["occupancy_vector"])
        top_features = [
            {"feature_key": key, "value": float(value)}
            for key, value in sorted(occupancy_map.items(), key=lambda item: (-abs(item[1]), item[0]))[:3]
        ]
        rows.append(
            {
                "player_token": str(row["player_token"]),
                "rounds_played": int(row["rounds_played"]),
                "prototype_lookup_key": str(row["prototype_lookup_key"]),
                "top_occupancy_features": top_features,
            }
        )
    return rows[:3]


def build_demo_workflow_artifacts(
    player_role_features: pd.DataFrame,
    team_map_profile: pd.DataFrame,
    team_similarity: pd.DataFrame,
    tactic_cards: pd.DataFrame,
    nearest_neighbor_sanity: pd.DataFrame,
) -> pd.DataFrame:
    _require_columns(player_role_features, "player_role_features", PLAYER_ROLE_FEATURE_COLUMNS)
    _require_columns(team_map_profile, "team_map_profile", TEAM_MAP_PROFILE_COLUMNS)
    _require_columns(team_similarity, "team_similarity", TEAM_SIMILARITY_COLUMNS)
    _require_columns(tactic_cards, "tactic_cards", TACTIC_CARD_COLUMNS)
    _require_columns(nearest_neighbor_sanity, "nearest_neighbor_sanity", NEAREST_NEIGHBOR_SANITY_COLUMNS)

    if team_similarity.empty:
        return _empty_frame(DEMO_WORKFLOW_COLUMNS)

    profile_lookup = {
        (str(row["match_id"]), str(row["map_partition"]), str(row["lineup_id"]), str(row["team"])): row
        for _, row in team_map_profile.iterrows()
    }
    rows: list[dict[str, Any]] = []
    for workflow_type in ("self_analysis", "opponent_scouting"):
        scoped = team_similarity.loc[team_similarity["comparison_context"].astype(str) == workflow_type].copy()
        if scoped.empty:
            continue
        scoped = scoped.sort_values(
            ["similarity_score", "shared_prototype_count", "overall_distance"],
            ascending=[False, False, True],
        ).reset_index(drop=True)
        similarity_row = scoped.iloc[0]
        reference_key = (
            str(similarity_row["reference_match_id"]),
            str(similarity_row["reference_map_partition"]),
            str(similarity_row["reference_lineup_id"]),
            str(similarity_row["reference_team"]),
        )
        candidate_key = (
            str(similarity_row["candidate_match_id"]),
            str(similarity_row["candidate_map_partition"]),
            str(similarity_row["candidate_lineup_id"]),
            str(similarity_row["candidate_team"]),
        )
        reference_profile = profile_lookup.get(reference_key)
        candidate_profile = profile_lookup.get(candidate_key)
        if reference_profile is None or candidate_profile is None:
            continue

        reference_cards = tactic_cards.loc[
            (tactic_cards["match_id"].astype(str) == reference_key[0])
            & (tactic_cards["map_partition"].astype(str) == reference_key[1])
            & (tactic_cards["lineup_id"].astype(str) == reference_key[2])
            & (tactic_cards["team"].astype(str) == reference_key[3])
        ].copy()
        candidate_cards = tactic_cards.loc[
            (tactic_cards["match_id"].astype(str) == candidate_key[0])
            & (tactic_cards["map_partition"].astype(str) == candidate_key[1])
            & (tactic_cards["lineup_id"].astype(str) == candidate_key[2])
            & (tactic_cards["team"].astype(str) == candidate_key[3])
        ].copy()
        reference_players = _build_player_snapshot(
            player_role_features,
            match_id=reference_key[0],
            map_partition=reference_key[1],
            lineup_id=reference_key[2],
            team=reference_key[3],
        )
        candidate_players = _build_player_snapshot(
            player_role_features,
            match_id=candidate_key[0],
            map_partition=candidate_key[1],
            lineup_id=candidate_key[2],
            team=candidate_key[3],
        )
        nearest_neighbor_examples = nearest_neighbor_sanity.loc[
            (nearest_neighbor_sanity["reference_match_id"].astype(str) == reference_key[0])
            & (nearest_neighbor_sanity["reference_map_partition"].astype(str) == reference_key[1])
            & (nearest_neighbor_sanity["reference_lineup_id"].astype(str) == reference_key[2])
            & (nearest_neighbor_sanity["reference_team"].astype(str) == reference_key[3])
            & (nearest_neighbor_sanity["neighbor_rank"] == 1)
        ].copy()
        nearest_neighbor_examples = nearest_neighbor_examples.sort_values(
            ["scenario_type", "neighbor_distance"],
            ascending=[True, True],
        ).head(4)
        acceptance_gaps: list[str] = []
        if reference_cards.empty or candidate_cards.empty:
            acceptance_gaps.append("missing_tactic_cards")
        if not reference_players or not candidate_players:
            acceptance_gaps.append("missing_player_role_features")
        if nearest_neighbor_examples.empty:
            acceptance_gaps.append("missing_nearest_neighbor_examples")
        reference_prototypes = list(json.loads(str(reference_profile["representative_rounds"])))[:4]
        summary = (
            f"{workflow_type.replace('_', ' ')} uses "
            f"{len(reference_cards)} reference cards, {len(candidate_cards)} comparison cards, "
            f"{len(reference_players)} reference player snapshots, and "
            f"{len(reference_prototypes)} prototype rounds on {reference_profile['map_name']}."
        )
        rows.append(
            {
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "workflow_type": workflow_type,
                "map_name": str(reference_profile["map_name"]),
                "reference_match_date": str(reference_profile["match_date"]),
                "reference_match_id": str(reference_key[0]),
                "reference_map_partition": str(reference_key[1]),
                "reference_lineup_id": str(reference_key[2]),
                "reference_clan_name": str(reference_profile["clan_name"]),
                "reference_team": str(reference_key[3]),
                "candidate_match_date": str(candidate_profile["match_date"]),
                "candidate_match_id": str(candidate_key[0]),
                "candidate_map_partition": str(candidate_key[1]),
                "candidate_lineup_id": str(candidate_key[2]),
                "candidate_clan_name": str(candidate_profile["clan_name"]),
                "candidate_team": str(candidate_key[3]),
                "similarity_score": float(similarity_row["similarity_score"]),
                "overall_distance": float(similarity_row["overall_distance"]),
                "reference_player_snapshot": _json_dumps(reference_players),
                "candidate_player_snapshot": _json_dumps(candidate_players),
                "reference_card_ids": _json_dumps(reference_cards["card_id"].tolist()),
                "candidate_card_ids": _json_dumps(candidate_cards["card_id"].tolist()),
                "prototype_rounds": _json_dumps(reference_prototypes),
                "nearest_neighbor_examples": nearest_neighbor_examples.to_json(orient="records"),
                "workflow_summary": summary,
                "acceptance_gaps": _json_dumps(acceptance_gaps),
            }
        )
    return _sort_frame(pd.DataFrame(rows, columns=DEMO_WORKFLOW_COLUMNS), ["workflow_type", "reference_match_date"])


def build_acceptance_outputs(
    round_scenario_features: pd.DataFrame,
    player_role_features: pd.DataFrame,
    round_scenario_embedding: pd.DataFrame,
    scenario_cluster_membership: pd.DataFrame,
    scenario_prototype_distance: pd.DataFrame,
    team_map_profile: pd.DataFrame,
    team_similarity: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    scenario_evidence = _build_scenario_evidence(
        round_scenario_features,
        round_scenario_embedding,
        scenario_cluster_membership,
        scenario_prototype_distance,
    )
    cluster_stability = build_cluster_stability_evidence(scenario_evidence)
    temporal_robustness = build_temporal_robustness_evidence(team_map_profile)
    nearest_neighbor_sanity = build_nearest_neighbor_sanity(scenario_evidence)
    tactic_cards = build_tactic_cards(
        round_scenario_features,
        round_scenario_embedding,
        scenario_cluster_membership,
        scenario_prototype_distance,
        team_map_profile,
    )
    demo_workflow_artifacts = build_demo_workflow_artifacts(
        player_role_features,
        team_map_profile,
        team_similarity,
        tactic_cards,
        nearest_neighbor_sanity,
    )
    return (
        cluster_stability,
        temporal_robustness,
        nearest_neighbor_sanity,
        tactic_cards,
        demo_workflow_artifacts,
    )


@dataclass
class AcceptanceRunner:
    feature_asset_source: ExtractionSource
    scenario_asset_source: ExtractionSource
    profile_asset_source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        round_scenario_features = self.feature_asset_source.read_table("round_scenario_features", effective_filter)
        player_role_features = self.feature_asset_source.read_table("player_role_features", effective_filter)
        round_scenario_embedding = self.scenario_asset_source.read_table("round_scenario_embedding", effective_filter)
        scenario_cluster_membership = self.scenario_asset_source.read_table(
            "scenario_cluster_membership",
            effective_filter,
        )
        scenario_prototype_distance = self.scenario_asset_source.read_table(
            "scenario_prototype_distance",
            effective_filter,
        )
        team_map_profile = self.profile_asset_source.read_table("team_map_profile", effective_filter)
        team_similarity = self.profile_asset_source.read_table("team_similarity", effective_filter)

        (
            cluster_stability,
            temporal_robustness,
            nearest_neighbor_sanity,
            tactic_cards,
            demo_workflow_artifacts,
        ) = build_acceptance_outputs(
            round_scenario_features,
            player_role_features,
            round_scenario_embedding,
            scenario_cluster_membership,
            scenario_prototype_distance,
            team_map_profile,
            team_similarity,
        )

        output_filter = _resolved_output_filter(team_map_profile, effective_filter)
        stability_path = self.writer.write_asset(
            "cluster_stability_evidence",
            cluster_stability,
            ["map_name", "scenario_type", "primary_cluster_label"],
            mode,
            output_filter,
        )
        temporal_path = self.writer.write_asset(
            "temporal_robustness_evidence",
            temporal_robustness,
            ["map_name", "lineup_id", "team", "reference_match_date", "scenario_type"],
            mode,
            output_filter,
        )
        neighbor_path = self.writer.write_asset(
            "nearest_neighbor_sanity",
            nearest_neighbor_sanity,
            ["map_name", "scenario_type", "reference_match_date", "reference_round_num", "neighbor_rank"],
            mode,
            output_filter,
        )
        card_path = self.writer.write_asset(
            "tactic_cards",
            tactic_cards,
            ["match_date", "match_id", "map_partition", "team", "scenario_type"],
            mode,
            output_filter,
        )
        demo_path = self.writer.write_asset(
            "demo_workflow_artifacts",
            demo_workflow_artifacts,
            ["workflow_type", "reference_match_date"],
            mode,
            output_filter,
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=output_filter,
            assets={
                "cluster_stability_evidence": ExtractionAssetResult(
                    asset_name="cluster_stability_evidence",
                    row_count=len(cluster_stability),
                    output_path=stability_path,
                    completeness_report={"row_count": len(cluster_stability), "cluster_count": len(cluster_stability)},
                ),
                "temporal_robustness_evidence": ExtractionAssetResult(
                    asset_name="temporal_robustness_evidence",
                    row_count=len(temporal_robustness),
                    output_path=temporal_path,
                    completeness_report={
                        "row_count": len(temporal_robustness),
                        "comparison_count": len(temporal_robustness),
                    },
                ),
                "nearest_neighbor_sanity": ExtractionAssetResult(
                    asset_name="nearest_neighbor_sanity",
                    row_count=len(nearest_neighbor_sanity),
                    output_path=neighbor_path,
                    completeness_report={
                        "row_count": len(nearest_neighbor_sanity),
                        "reference_round_count": int(nearest_neighbor_sanity["reference_round_num"].nunique())
                        if not nearest_neighbor_sanity.empty
                        else 0,
                    },
                ),
                "tactic_cards": ExtractionAssetResult(
                    asset_name="tactic_cards",
                    row_count=len(tactic_cards),
                    output_path=card_path,
                    completeness_report={
                        "row_count": len(tactic_cards),
                        "card_count": len(tactic_cards),
                    },
                ),
                "demo_workflow_artifacts": ExtractionAssetResult(
                    asset_name="demo_workflow_artifacts",
                    row_count=len(demo_workflow_artifacts),
                    output_path=demo_path,
                    completeness_report={
                        "row_count": len(demo_workflow_artifacts),
                        "workflow_count": len(demo_workflow_artifacts),
                    },
                ),
            },
        )


__all__ = [
    "AcceptanceRunner",
    "CLUSTER_STABILITY_COLUMNS",
    "CsvAssetWriter",
    "CsvDirectorySource",
    "DEMO_WORKFLOW_COLUMNS",
    "NEAREST_NEIGHBOR_SANITY_COLUMNS",
    "PartitionFilter",
    "TACTIC_CARD_COLUMNS",
    "TEMPORAL_ROBUSTNESS_COLUMNS",
    "build_acceptance_outputs",
]
