"""CPU-first spatial embeddings and role profiles from player occupancy features."""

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
from .semantic_contract import TACTICS_CONTRACT, TACTICS_CONTRACT_VERSION


SPATIAL_EMBEDDING_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["spatial_embedding"]["columns"]]
PLAYER_ROLE_PROFILE_COLUMNS = [column["name"] for column in TACTICS_CONTRACT["assets"]["player_role_profile"]["columns"]]
SPATIAL_EMBEDDING_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["spatial_embedding"]["partition_keys"]
PLAYER_ROLE_PROFILE_PARTITION_KEYS = TACTICS_CONTRACT["assets"]["player_role_profile"]["partition_keys"]
ROLE_MODEL_FEATURE_TABLES = ("player_role_features",)

ROLE_ANALYSIS_WINDOW = "full_map"
EMBEDDING_DIMENSION = 6
EPSILON = 1e-9

ROLE_SCOPE_COLUMNS = [
    "match_date",
    "match_id",
    "map_partition",
    "map_name",
    "lineup_id",
    "lineup_index",
    "clan_name",
    "team",
    "player_token",
    "prototype_lookup_key",
]


@dataclass
class SpatialModelAssetReport:
    row_count: int
    scopes_materialized: int
    clusters_materialized: int

    def to_dict(self) -> dict[str, int]:
        return {
            "row_count": self.row_count,
            "scopes_materialized": self.scopes_materialized,
            "clusters_materialized": self.clusters_materialized,
        }


def _empty_frame(columns: Sequence[str]) -> pd.DataFrame:
    return pd.DataFrame(columns=list(columns))


def _sort_frame(frame: pd.DataFrame, sort_columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.reset_index(drop=True)
    return frame.sort_values(list(sort_columns), kind="mergesort").reset_index(drop=True)


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


def _json_loads(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if value is None:
        return []
    if isinstance(value, float) and np.isnan(value):
        return []
    payload = str(value).strip()
    if not payload:
        return []
    return list(json.loads(payload))


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), sort_keys=isinstance(value, dict))


def _semantic_bucket_from_key(feature_key: str) -> str:
    parts = str(feature_key).split("::", 3)
    if len(parts) != 4:
        return "unknown"
    grid_cell_id = parts[3]
    bucket_parts = grid_cell_id.split(":")
    if len(bucket_parts) >= 2:
        return bucket_parts[1]
    return "unknown"


def _normalize_rows(matrix: np.ndarray) -> np.ndarray:
    if matrix.size == 0:
        return matrix
    row_sums = matrix.sum(axis=1, keepdims=True)
    row_sums = np.where(row_sums <= EPSILON, 1.0, row_sums)
    return matrix / row_sums


def _project_embeddings(matrix: np.ndarray, dimension: int) -> tuple[np.ndarray, np.ndarray]:
    if matrix.size == 0:
        return np.zeros((0, dimension), dtype=float), np.zeros(dimension, dtype=float)

    centered = matrix - matrix.mean(axis=0, keepdims=True)
    if centered.shape[0] <= 1 or centered.shape[1] == 0 or np.allclose(centered, 0.0):
        return np.zeros((centered.shape[0], dimension), dtype=float), np.zeros(dimension, dtype=float)

    _, singular_values, right_vectors = np.linalg.svd(centered, full_matrices=False)
    rank = min(dimension, right_vectors.shape[0])
    projection = centered @ right_vectors[:rank].T
    embedding = np.zeros((centered.shape[0], dimension), dtype=float)
    embedding[:, :rank] = projection[:, :rank]

    variance = singular_values**2
    total_variance = float(variance.sum())
    explained = np.zeros(dimension, dtype=float)
    if total_variance > EPSILON:
        explained[:rank] = variance[:rank] / total_variance
    return embedding, explained


def _resolve_cluster_count(sample_count: int) -> int:
    if sample_count <= 1:
        return 1
    if sample_count <= 5:
        return 2
    if sample_count <= 10:
        return 3
    return 4


def _initialize_centroids(matrix: np.ndarray, cluster_count: int) -> np.ndarray:
    norms = np.linalg.norm(matrix, axis=1)
    seed_index = int(np.argmax(norms))
    chosen = [seed_index]
    while len(chosen) < cluster_count:
        centroid_stack = matrix[chosen]
        distances = np.linalg.norm(matrix[:, None, :] - centroid_stack[None, :, :], axis=2)
        min_distance = distances.min(axis=1)
        min_distance[chosen] = -1.0
        next_index = int(np.argmax(min_distance))
        if next_index in chosen:
            break
        chosen.append(next_index)
    while len(chosen) < cluster_count:
        chosen.append(chosen[-1])
    return matrix[chosen].copy()


def _fit_clusters(matrix: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    sample_count = matrix.shape[0]
    if sample_count == 0:
        return np.zeros(0, dtype=int), np.zeros((0, matrix.shape[1]), dtype=float)
    if sample_count == 1 or np.allclose(matrix, matrix[0]):
        return np.zeros(sample_count, dtype=int), matrix[[0]].copy()

    cluster_count = min(_resolve_cluster_count(sample_count), sample_count)
    centroids = _initialize_centroids(matrix, cluster_count)
    assignments = np.zeros(sample_count, dtype=int)

    for _ in range(20):
        distances = np.linalg.norm(matrix[:, None, :] - centroids[None, :, :], axis=2)
        next_assignments = distances.argmin(axis=1)
        if np.array_equal(assignments, next_assignments):
            break
        assignments = next_assignments
        for cluster_index in range(cluster_count):
            members = matrix[assignments == cluster_index]
            if len(members) == 0:
                centroids[cluster_index] = matrix[int(np.argmax(distances[:, cluster_index]))]
            else:
                centroids[cluster_index] = members.mean(axis=0)

    centroids = centroids[: int(assignments.max()) + 1].copy()
    remap = {cluster_id: index for index, cluster_id in enumerate(sorted(np.unique(assignments).tolist()))}
    normalized_assignments = np.array([remap[int(cluster_id)] for cluster_id in assignments], dtype=int)
    normalized_centroids = np.vstack([centroids[cluster_id] for cluster_id in sorted(remap)])
    return normalized_assignments, normalized_centroids


def _soft_membership(matrix: np.ndarray, centroids: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    if matrix.size == 0 or centroids.size == 0:
        return np.zeros((matrix.shape[0], 0), dtype=float), np.zeros((matrix.shape[0], 0), dtype=float)
    distances = np.linalg.norm(matrix[:, None, :] - centroids[None, :, :], axis=2)
    temperature = float(np.median(distances[distances > EPSILON])) if np.any(distances > EPSILON) else 1.0
    logits = -distances / max(temperature, EPSILON)
    logits -= logits.max(axis=1, keepdims=True)
    weights = np.exp(logits)
    weights_sum = weights.sum(axis=1, keepdims=True)
    weights_sum = np.where(weights_sum <= EPSILON, 1.0, weights_sum)
    return weights / weights_sum, distances


def _role_metrics(feature_keys: Sequence[str], feature_values: Sequence[float]) -> dict[str, float]:
    bucket_totals: dict[str, float] = {}
    phase_totals: dict[str, float] = {}
    total = 0.0
    for feature_key, value in zip(feature_keys, feature_values):
        numeric_value = float(value)
        total += numeric_value
        parts = str(feature_key).split("::", 3)
        if len(parts) != 4:
            continue
        phase_bucket = parts[1]
        bucket = _semantic_bucket_from_key(str(feature_key))
        phase_totals[phase_bucket] = phase_totals.get(phase_bucket, 0.0) + numeric_value
        bucket_totals[bucket] = bucket_totals.get(bucket, 0.0) + numeric_value

    normalizer = max(total, EPSILON)
    approach_share = (bucket_totals.get("approach_A", 0.0) + bucket_totals.get("approach_B", 0.0)) / normalizer
    mid_share = bucket_totals.get("mid", 0.0) / normalizer
    opening_share = phase_totals.get("opening_duel_response", 0.0) / normalizer
    freeze_share = phase_totals.get("freeze_end", 0.0) / normalizer
    rotation_share = bucket_totals.get("rotation", 0.0) / normalizer
    spawn_share = bucket_totals.get("spawn", 0.0) / normalizer
    aggression_score = approach_share + mid_share + (0.5 * opening_share)
    passivity_score = rotation_share + spawn_share + (0.5 * freeze_share)
    return {
        "site_a_responsibility": bucket_totals.get("site_A", 0.0) / normalizer,
        "site_b_responsibility": bucket_totals.get("site_B", 0.0) / normalizer,
        "mid_responsibility": mid_share,
        "aggression_score": aggression_score,
        "passivity_score": passivity_score,
    }


def _tag_cluster(metrics_frame: pd.DataFrame) -> tuple[str, dict[str, float]]:
    averages = {
        "site_a_responsibility": float(metrics_frame["site_a_responsibility"].mean()),
        "site_b_responsibility": float(metrics_frame["site_b_responsibility"].mean()),
        "mid_responsibility": float(metrics_frame["mid_responsibility"].mean()),
        "aggression_score": float(metrics_frame["aggression_score"].mean()),
        "passivity_score": float(metrics_frame["passivity_score"].mean()),
    }
    site_tag = "flex_rotator"
    site_scores = {
        "a_site": averages["site_a_responsibility"],
        "b_site": averages["site_b_responsibility"],
        "mid": averages["mid_responsibility"],
    }
    dominant_site = max(site_scores, key=site_scores.get)
    if site_scores[dominant_site] >= 0.25:
        site_tag = dominant_site

    style_delta = averages["aggression_score"] - averages["passivity_score"]
    if site_tag == "a_site":
        role_tag = "a_site_aggressor" if style_delta > 0.05 else "a_site_anchor" if style_delta < -0.05 else "a_site_rotator"
    elif site_tag == "b_site":
        role_tag = "b_site_aggressor" if style_delta > 0.05 else "b_site_anchor" if style_delta < -0.05 else "b_site_rotator"
    elif site_tag == "mid":
        role_tag = "mid_lurker" if style_delta > 0.05 else "mid_holder" if style_delta < -0.05 else "mid_rotator"
    else:
        role_tag = "space_taker" if style_delta > 0.05 else "late_rotator" if style_delta < -0.05 else "flex_rotator"
    return role_tag, averages


def _embedding_scope_key(map_name: str, side: str, analysis_window: str) -> str:
    return f"{map_name}::{side}::{analysis_window}"


def build_spatial_role_outputs(
    source_tables: Mapping[str, pd.DataFrame],
) -> tuple[pd.DataFrame, SpatialModelAssetReport, pd.DataFrame, SpatialModelAssetReport]:
    player_role_features = source_tables["player_role_features"].copy()
    if player_role_features.empty:
        empty_report = SpatialModelAssetReport(0, 0, 0)
        return _empty_frame(SPATIAL_EMBEDDING_COLUMNS), empty_report, _empty_frame(PLAYER_ROLE_PROFILE_COLUMNS), empty_report

    _require_columns(
        player_role_features,
        "player_role_features",
        [
            "match_date",
            "match_id",
            "map_partition",
            "map_name",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "player_token",
            "feature_contract_version",
            "occupancy_feature_keys",
            "occupancy_vector",
            "prototype_lookup_key",
        ],
    )

    embedding_rows: list[dict[str, Any]] = []
    role_rows: list[dict[str, Any]] = []
    scopes_materialized = 0
    clusters_materialized = 0
    sort_columns = ["map_name", "team", "match_date", "match_id", "map_partition", "lineup_id", "player_token"]
    ordered = _sort_frame(player_role_features, sort_columns)

    for (map_name, side), scope_frame in ordered.groupby(["map_name", "team"], sort=True, dropna=False):
        scopes_materialized += 1
        parsed_features = []
        vocabulary: set[str] = set()
        metrics_rows = []
        for _, feature_row in scope_frame.iterrows():
            feature_keys = [str(value) for value in _json_loads(feature_row["occupancy_feature_keys"])]
            feature_values = [float(value) for value in _json_loads(feature_row["occupancy_vector"])]
            sparse_map = {key: value for key, value in zip(feature_keys, feature_values)}
            vocabulary.update(sparse_map.keys())
            parsed_features.append(sparse_map)
            metrics_rows.append(_role_metrics(feature_keys, feature_values))

        feature_order = sorted(vocabulary)
        dense = np.zeros((len(scope_frame), len(feature_order)), dtype=float)
        feature_index = {feature_key: index for index, feature_key in enumerate(feature_order)}
        for row_index, sparse_map in enumerate(parsed_features):
            for feature_key, value in sparse_map.items():
                dense[row_index, feature_index[feature_key]] = float(value)

        normalized = _normalize_rows(dense)
        embeddings, explained = _project_embeddings(normalized, EMBEDDING_DIMENSION)
        assignments, centroids = _fit_clusters(embeddings)
        memberships, distances = _soft_membership(embeddings, centroids)
        cluster_labels = [f"role_{index + 1:02d}" for index in range(centroids.shape[0])]
        clusters_materialized += len(cluster_labels)

        metrics_frame = pd.DataFrame(metrics_rows)
        cluster_tag_lookup: dict[int, str] = {}
        cluster_summary_lookup: dict[int, dict[str, float]] = {}
        for cluster_index, cluster_label in enumerate(cluster_labels):
            member_mask = assignments == cluster_index
            cluster_metrics = metrics_frame.loc[member_mask].copy()
            if cluster_metrics.empty:
                cluster_metrics = metrics_frame.copy()
            role_tag, averages = _tag_cluster(cluster_metrics)
            cluster_tag_lookup[cluster_index] = role_tag
            cluster_summary_lookup[cluster_index] = {"cluster_index": cluster_index, "cluster_label": cluster_label, **averages}

        scope_key = _embedding_scope_key(str(map_name), str(side), ROLE_ANALYSIS_WINDOW)
        for row_index, (_, feature_row) in enumerate(scope_frame.iterrows()):
            membership_row = memberships[row_index] if memberships.size else np.array([1.0], dtype=float)
            distance_row = distances[row_index] if distances.size else np.array([0.0], dtype=float)
            order = np.argsort(-membership_row)
            primary_cluster_index = int(order[0]) if len(order) else 0
            secondary_cluster_index = int(order[1]) if len(order) > 1 else primary_cluster_index
            primary_role_cluster = cluster_labels[primary_cluster_index] if cluster_labels else "role_01"
            secondary_role_cluster = cluster_labels[secondary_cluster_index] if len(cluster_labels) > 1 else ""
            secondary_role_tag = cluster_tag_lookup[secondary_cluster_index] if len(cluster_labels) > 1 else ""
            secondary_summary = cluster_summary_lookup.get(secondary_cluster_index, {}) if len(cluster_labels) > 1 else {}
            embedding_rows.append(
                {
                    "match_date": str(feature_row["match_date"]),
                    "match_id": feature_row["match_id"],
                    "map_partition": feature_row["map_partition"],
                    "map_name": feature_row["map_name"],
                    "lineup_id": feature_row["lineup_id"],
                    "lineup_index": int(feature_row["lineup_index"]),
                    "clan_name": feature_row["clan_name"],
                    "side": feature_row["team"],
                    "player_id": feature_row["player_token"],
                    "analysis_window": ROLE_ANALYSIS_WINDOW,
                    "prototype_lookup_key": feature_row["prototype_lookup_key"],
                    "feature_contract_version": TACTICS_CONTRACT_VERSION,
                    "embedding_scope_key": scope_key,
                    "embedding_dimension": EMBEDDING_DIMENSION,
                    "spatial_embedding": _json_dumps([float(value) for value in embeddings[row_index].tolist()]),
                    "explained_variance_ratio": _json_dumps([float(value) for value in explained.tolist()]),
                }
            )
            role_metric = metrics_rows[row_index]
            role_rows.append(
                {
                    "match_date": str(feature_row["match_date"]),
                    "match_id": feature_row["match_id"],
                    "map_partition": feature_row["map_partition"],
                    "map_name": feature_row["map_name"],
                    "lineup_id": feature_row["lineup_id"],
                    "lineup_index": int(feature_row["lineup_index"]),
                    "clan_name": feature_row["clan_name"],
                    "player_id": feature_row["player_token"],
                    "side": feature_row["team"],
                    "analysis_window": ROLE_ANALYSIS_WINDOW,
                    "prototype_lookup_key": feature_row["prototype_lookup_key"],
                    "feature_contract_version": TACTICS_CONTRACT_VERSION,
                    "embedding_scope_key": scope_key,
                    "primary_role_cluster": primary_role_cluster,
                    "secondary_role_cluster": secondary_role_cluster,
                    "primary_role_tag": cluster_tag_lookup[primary_cluster_index],
                    "secondary_role_tag": secondary_role_tag,
                    "role_cluster_labels": _json_dumps(cluster_labels),
                    "soft_role_membership": _json_dumps([float(value) for value in membership_row.tolist()]),
                    "role_cluster_distances": _json_dumps([float(value) for value in distance_row.tolist()]),
                    "site_a_responsibility": float(role_metric["site_a_responsibility"]),
                    "site_b_responsibility": float(role_metric["site_b_responsibility"]),
                    "mid_responsibility": float(role_metric["mid_responsibility"]),
                    "aggression_score": float(role_metric["aggression_score"]),
                    "passivity_score": float(role_metric["passivity_score"]),
                    "role_tag_summary": _json_dumps(
                        {
                            "primary": cluster_summary_lookup[primary_cluster_index],
                            "secondary": secondary_summary,
                        }
                    ),
                }
            )

    spatial_embedding = _sort_frame(
        pd.DataFrame(embedding_rows)[SPATIAL_EMBEDDING_COLUMNS],
        [*SPATIAL_EMBEDDING_PARTITION_KEYS, "side", "lineup_id", "player_id"],
    )
    player_role_profile = _sort_frame(
        pd.DataFrame(role_rows)[PLAYER_ROLE_PROFILE_COLUMNS],
        [*PLAYER_ROLE_PROFILE_PARTITION_KEYS, "side", "lineup_id", "player_id"],
    )
    embedding_report = SpatialModelAssetReport(
        row_count=len(spatial_embedding),
        scopes_materialized=scopes_materialized,
        clusters_materialized=clusters_materialized,
    )
    profile_report = SpatialModelAssetReport(
        row_count=len(player_role_profile),
        scopes_materialized=scopes_materialized,
        clusters_materialized=clusters_materialized,
    )
    return spatial_embedding, embedding_report, player_role_profile, profile_report


@dataclass
class SpatialModelRunner:
    feature_asset_source: ExtractionSource
    writer: AssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        source_tables = {
            table_name: self.feature_asset_source.read_table(table_name, effective_filter)
            for table_name in ROLE_MODEL_FEATURE_TABLES
        }
        spatial_embedding, embedding_report, player_role_profile, profile_report = build_spatial_role_outputs(source_tables)

        spatial_embedding_path = self.writer.write_asset(
            "spatial_embedding",
            spatial_embedding,
            SPATIAL_EMBEDDING_PARTITION_KEYS,
            mode,
            effective_filter,
        )
        player_role_profile_path = self.writer.write_asset(
            "player_role_profile",
            player_role_profile,
            PLAYER_ROLE_PROFILE_PARTITION_KEYS,
            mode,
            effective_filter,
        )
        return ExtractionRunResult(
            mode=mode,
            partition_filter=effective_filter,
            assets={
                "spatial_embedding": ExtractionAssetResult(
                    asset_name="spatial_embedding",
                    row_count=len(spatial_embedding),
                    output_path=spatial_embedding_path,
                    completeness_report=embedding_report.to_dict(),
                ),
                "player_role_profile": ExtractionAssetResult(
                    asset_name="player_role_profile",
                    row_count=len(player_role_profile),
                    output_path=player_role_profile_path,
                    completeness_report=profile_report.to_dict(),
                ),
            },
        )


__all__ = [
    "CsvAssetWriter",
    "CsvDirectorySource",
    "PLAYER_ROLE_PROFILE_COLUMNS",
    "SPATIAL_EMBEDDING_COLUMNS",
    "SpatialModelRunner",
    "build_spatial_role_outputs",
]
