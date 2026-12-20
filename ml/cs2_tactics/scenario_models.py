"""Train and persist non-spatial scenario models from model-ready tactics features."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
from typing import Any, Mapping, Sequence

import joblib
import numpy as np
import pandas as pd
from sklearn.cluster import DBSCAN, KMeans
from sklearn.decomposition import NMF, PCA
from sklearn.feature_extraction import DictVectorizer
from sklearn.neighbors import NearestNeighbors
from sklearn.preprocessing import RobustScaler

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
from .features import ROUND_SCENARIO_FEATURE_COLUMNS
from .semantic_contract import TACTICS_CONTRACT, TACTICS_CONTRACT_VERSION


ROUND_SCENARIO_EMBEDDING_COLUMNS = [
    column["name"] for column in TACTICS_CONTRACT["assets"]["round_scenario_embedding"]["columns"]
]
SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS = [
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
    "artifact_key",
    "model_family",
    "feature_contract_version",
    "cluster_labels",
    "primary_cluster_label",
    "soft_membership",
]
SCENARIO_PROTOTYPE_DISTANCE_COLUMNS = [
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
    "artifact_key",
    "feature_contract_version",
    "prototype_lookup_keys",
    "prototype_distances",
]
UTILITY_MOTIF_WEIGHT_COLUMNS = [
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
    "artifact_key",
    "feature_contract_version",
    "motif_labels",
    "motif_weights",
]
SCENARIO_MODEL_REGISTRY_COLUMNS = [
    "artifact_key",
    "scenario_type",
    "team_scope",
    "model_family",
    "feature_contract_version",
    "artifact_path",
    "metadata_path",
    "cluster_labels",
    "prototype_lookup_keys",
    "motif_labels",
    "embedding_dimension",
    "training_row_count",
]
MODEL_OUTPUT_PARTITION_KEYS = ["match_date", "match_id", "map_partition"]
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
SCENARIO_TYPES = ("economy", "tempo", "utility", "postplant")
DENSITY_SCENARIOS = {"economy", "tempo"}
RANDOM_STATE = 42


def _json_dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _rounded_vector(values: Sequence[Any], digits: int = 12) -> list[float]:
    rounded: list[float] = []
    for value in values:
        normalized = round(float(value), digits)
        rounded.append(0.0 if normalized == 0.0 else normalized)
    return rounded


def _sort_frame(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.reset_index(drop=True)
    return frame.sort_values(list(columns)).reset_index(drop=True)


def _require_columns(frame: pd.DataFrame, table_name: str, required_columns: Sequence[str]) -> None:
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ExtractionError(f"Source table '{table_name}' is missing required columns: {missing}")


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


def _stable_softmax(distances: np.ndarray) -> np.ndarray:
    if distances.size == 0:
        return np.zeros(0, dtype=float)
    if distances.shape[1] == 1:
        return np.ones((distances.shape[0], 1), dtype=float)
    scale = np.maximum(np.median(distances, axis=1, keepdims=True), 1e-6)
    scores = -distances / scale
    scores = scores - scores.max(axis=1, keepdims=True)
    exp_scores = np.exp(scores)
    return exp_scores / np.clip(exp_scores.sum(axis=1, keepdims=True), 1e-12, None)


def _embedding_to_json_rows(embedding: np.ndarray) -> list[str]:
    return [_json_dumps(_rounded_vector(row)) for row in embedding.tolist()]


def _select_component_count(row_count: int, feature_count: int, max_components: int = 3) -> int:
    if row_count <= 1 or feature_count <= 0:
        return 1 if feature_count == 0 else min(1, feature_count)
    return max(1, min(max_components, row_count, feature_count))


def _build_dense_matrix(frame: pd.DataFrame) -> tuple[np.ndarray, list[str]]:
    feature_names: list[str] = []
    for names in frame["numeric_feature_names"]:
        for name in _read_json_array(names):
            token = str(name)
            if token not in feature_names:
                feature_names.append(token)

    if not feature_names:
        return np.zeros((len(frame), 0), dtype=float), []

    matrix = np.zeros((len(frame), len(feature_names)), dtype=float)
    name_to_index = {name: index for index, name in enumerate(feature_names)}
    for row_index, (_, row) in enumerate(frame.iterrows()):
        names = _read_json_array(row["numeric_feature_names"])
        values = _safe_float_list(_read_json_array(row["numeric_feature_vector"]))
        for name, value in zip(names, values):
            matrix[row_index, name_to_index[str(name)]] = float(value)
    return matrix, feature_names


def _build_sparse_records(frame: pd.DataFrame) -> list[dict[str, float]]:
    records: list[dict[str, float]] = []
    for _, row in frame.iterrows():
        keys = _read_json_array(row["sparse_feature_keys"])
        values = _safe_float_list(_read_json_array(row["sparse_feature_values"]))
        record: dict[str, float] = {}
        for key, value in zip(keys, values):
            if str(key).strip():
                record[str(key)] = float(value)
        records.append(record)
    return records


def _utility_records(frame: pd.DataFrame) -> list[dict[str, float]]:
    records = _build_sparse_records(frame)
    for row_index, (_, row) in enumerate(frame.iterrows()):
        names = _read_json_array(row["numeric_feature_names"])
        values = _safe_float_list(_read_json_array(row["numeric_feature_vector"]))
        for name, value in zip(names, values):
            if float(value) > 0.0:
                records[row_index][f"metric::{name}"] = float(value)
    return records


def _vectorize_records(records: Sequence[Mapping[str, float]]) -> tuple[np.ndarray, DictVectorizer | None]:
    if not records:
        return np.zeros((0, 0), dtype=float), None
    if not any(record for record in records):
        return np.zeros((len(records), 0), dtype=float), None
    vectorizer = DictVectorizer(sparse=False)
    matrix = vectorizer.fit_transform(records)
    return np.asarray(matrix, dtype=float), vectorizer


def _transform_records(records: Sequence[Mapping[str, float]], vectorizer: DictVectorizer | None) -> np.ndarray:
    if not records:
        return np.zeros((0, 0), dtype=float)
    if vectorizer is None:
        return np.zeros((len(records), 0), dtype=float)
    return np.asarray(vectorizer.transform(records), dtype=float)


def _fit_reducer(matrix: np.ndarray) -> tuple[np.ndarray, RobustScaler | None, PCA | None]:
    if matrix.shape[0] == 0:
        return np.zeros((0, 1), dtype=float), None, None
    if matrix.shape[1] == 0:
        return np.zeros((matrix.shape[0], 1), dtype=float), None, None

    scaler = RobustScaler()
    scaled = scaler.fit_transform(matrix)
    if matrix.shape[0] == 1 or matrix.shape[1] == 1 or float(np.var(scaled)) == 0.0:
        return np.asarray(scaled, dtype=float), scaler, None

    component_count = _select_component_count(matrix.shape[0], matrix.shape[1])
    reducer = PCA(n_components=component_count, random_state=RANDOM_STATE)
    embedding = reducer.fit_transform(scaled)
    return np.asarray(embedding, dtype=float), scaler, reducer


def _transform_with_reducer(matrix: np.ndarray, scaler: RobustScaler | None, reducer: PCA | None) -> np.ndarray:
    if matrix.shape[0] == 0:
        return np.zeros((0, 1), dtype=float)
    if matrix.shape[1] == 0:
        return np.zeros((matrix.shape[0], 1), dtype=float)
    transformed = scaler.transform(matrix) if scaler is not None else matrix
    if reducer is None:
        return np.asarray(transformed, dtype=float)
    return np.asarray(reducer.transform(transformed), dtype=float)


def _density_cluster_labels(embedding: np.ndarray) -> np.ndarray:
    row_count = embedding.shape[0]
    if row_count <= 1:
        return np.zeros(row_count, dtype=int)

    neighbor_count = min(max(2, int(math.sqrt(row_count))), row_count)
    if neighbor_count <= 1:
        return np.zeros(row_count, dtype=int)

    neighbors = NearestNeighbors(n_neighbors=neighbor_count)
    neighbors.fit(embedding)
    distances = neighbors.kneighbors(embedding)[0][:, -1]
    eps = float(max(np.median(distances) * 1.1, 1e-6))
    labels = DBSCAN(eps=eps, min_samples=min(2, row_count)).fit_predict(embedding)
    if set(labels.tolist()) == {-1}:
        return np.zeros(row_count, dtype=int)
    return labels.astype(int)


def _kmeans_cluster_labels(embedding: np.ndarray, requested_clusters: int = 3) -> np.ndarray:
    row_count = embedding.shape[0]
    if row_count <= 1:
        return np.zeros(row_count, dtype=int)
    cluster_count = max(1, min(requested_clusters, row_count))
    if cluster_count == 1:
        return np.zeros(row_count, dtype=int)
    model = KMeans(n_clusters=cluster_count, n_init=10, random_state=RANDOM_STATE)
    return model.fit_predict(embedding).astype(int)


def _canonical_cluster_payload(
    *,
    frame: pd.DataFrame,
    embedding: np.ndarray,
    raw_labels: np.ndarray,
    label_prefix: str,
) -> tuple[list[str], list[str], np.ndarray]:
    if embedding.shape[0] == 0:
        return [], [], np.zeros((0, 0), dtype=float)

    effective_labels = raw_labels.copy()
    non_noise = sorted({int(label) for label in effective_labels.tolist() if int(label) >= 0})
    if not non_noise:
        effective_labels = np.zeros(len(frame), dtype=int)
        non_noise = [0]

    cluster_rows: list[dict[str, Any]] = []
    for raw_label in non_noise:
        member_indexes = np.flatnonzero(effective_labels == raw_label)
        member_vectors = embedding[member_indexes]
        centroid = member_vectors.mean(axis=0)
        distances = np.linalg.norm(member_vectors - centroid, axis=1)
        medoid_index = int(member_indexes[int(distances.argmin())])
        cluster_rows.append(
            {
                "raw_label": raw_label,
                "prototype_lookup_key": str(frame.iloc[medoid_index]["prototype_lookup_key"]),
                "prototype_vector": embedding[medoid_index],
            }
        )

    cluster_rows = sorted(cluster_rows, key=lambda row: row["prototype_lookup_key"])
    cluster_labels = [f"{label_prefix}{index:02d}" for index in range(len(cluster_rows))]
    prototype_lookup_keys = [row["prototype_lookup_key"] for row in cluster_rows]
    prototype_vectors = np.vstack([row["prototype_vector"] for row in cluster_rows]).astype(float)
    return cluster_labels, prototype_lookup_keys, prototype_vectors


def _membership_payload(
    *,
    embedding: np.ndarray,
    cluster_labels: Sequence[str],
    prototype_vectors: np.ndarray,
) -> tuple[list[str], list[str], list[str]]:
    if embedding.shape[0] == 0:
        return [], [], []
    if not cluster_labels:
        raise ExtractionError("Cluster label payload cannot be empty when embedding rows exist.")

    distances = np.linalg.norm(embedding[:, None, :] - prototype_vectors[None, :, :], axis=2)
    memberships = _stable_softmax(distances)
    primary_labels = [cluster_labels[int(index)] for index in memberships.argmax(axis=1)]
    membership_rows = [_json_dumps(_rounded_vector(row)) for row in memberships.tolist()]
    prototype_rows = [_json_dumps(_rounded_vector(row)) for row in distances.tolist()]
    return primary_labels, membership_rows, prototype_rows


def _canonicalize_motifs(
    *,
    components: np.ndarray,
    feature_names: Sequence[str],
    motif_weights: np.ndarray,
) -> tuple[list[int], list[str], list[str], np.ndarray, np.ndarray]:
    if components.shape[0] == 0:
        return [], [], [], motif_weights, components

    motif_rows: list[dict[str, Any]] = []
    feature_names_list = [str(name) for name in feature_names]
    for component_index, component in enumerate(components):
        top_indexes = np.argsort(component)[::-1][: min(5, len(feature_names_list))]
        top_features = [feature_names_list[index] for index in top_indexes if component[index] > 0]
        motif_rows.append(
            {
                "component_index": component_index,
                "signature": "|".join(top_features) or f"component_{component_index}",
                "definition": top_features,
            }
        )

    motif_rows = sorted(motif_rows, key=lambda row: row["signature"])
    ordered_indexes = [int(row["component_index"]) for row in motif_rows]
    ordered_components = components[ordered_indexes]
    ordered_weights = motif_weights[:, ordered_indexes]
    motif_labels = [f"utility_motif_{index:02d}" for index in range(len(ordered_indexes))]
    motif_definitions = [_json_dumps(row["definition"]) for row in motif_rows]
    return ordered_indexes, motif_labels, motif_definitions, ordered_weights, ordered_components


def _fit_utility_motifs(
    records: Sequence[Mapping[str, float]]
) -> tuple[np.ndarray, DictVectorizer | None, NMF | None, list[int], list[str], list[str]]:
    matrix, vectorizer = _vectorize_records(records)
    if matrix.shape[0] == 0:
        return np.zeros((0, 1), dtype=float), vectorizer, None, [], [], []
    if matrix.shape[1] == 0:
        return np.ones((matrix.shape[0], 1), dtype=float), None, None, [0], ["utility_motif_00"], [_json_dumps([])]

    component_count = max(1, min(3, matrix.shape[0], matrix.shape[1]))
    model = NMF(n_components=component_count, init="nndsvda", max_iter=500, random_state=RANDOM_STATE)
    model.fit(matrix)
    motif_weights = model.transform(matrix)
    motif_component_order, motif_labels, motif_definitions, motif_weights, _ = _canonicalize_motifs(
        components=np.asarray(model.components_, dtype=float),
        feature_names=getattr(vectorizer, "feature_names_", []),
        motif_weights=np.asarray(motif_weights, dtype=float),
    )
    return motif_weights, vectorizer, model, motif_component_order, motif_labels, motif_definitions


def _transform_utility_motifs(
    records: Sequence[Mapping[str, float]],
    vectorizer: DictVectorizer | None,
    model: NMF | None,
    motif_labels: Sequence[str],
    motif_component_order: Sequence[int],
) -> np.ndarray:
    if not records:
        return np.zeros((0, max(len(motif_labels), 1)), dtype=float)
    if vectorizer is None or model is None:
        if motif_labels:
            return np.ones((len(records), len(motif_labels)), dtype=float)
        return np.ones((len(records), 1), dtype=float)
    matrix = _transform_records(records, vectorizer)
    motif_weights = np.asarray(model.transform(matrix), dtype=float)
    ordered_indexes = [int(index) for index in motif_component_order]
    if ordered_indexes:
        motif_weights = motif_weights[:, ordered_indexes]
    return motif_weights


def _serialize_artifact(artifact_path: Path, payload: Mapping[str, Any]) -> None:
    artifact_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(dict(payload), artifact_path)


def _write_metadata(metadata_path: Path, payload: Mapping[str, Any]) -> None:
    metadata_path.parent.mkdir(parents=True, exist_ok=True)
    metadata_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")


def _resolved_output_filter(frame: pd.DataFrame, partition_filter: PartitionFilter) -> PartitionFilter:
    if frame.empty:
        return partition_filter
    return PartitionFilter.from_values(
        match_dates=sorted(frame["match_date"].astype(str).unique()) if "match_date" in frame.columns else partition_filter.match_dates,
        match_ids=sorted(frame["match_id"].astype(str).unique()) if "match_id" in frame.columns else partition_filter.match_ids,
        map_partitions=sorted(frame["map_partition"].astype(str).unique()) if "map_partition" in frame.columns else partition_filter.map_partitions,
    )


def load_scenario_model_artifact(path: Path | str) -> dict[str, Any]:
    payload = joblib.load(Path(path))
    if not isinstance(payload, dict):
        raise ExtractionError(f"Scenario model artifact '{path}' is invalid.")
    return payload


def _transform_density_family(frame: pd.DataFrame, artifact: Mapping[str, Any]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    dense_matrix, _ = _build_dense_matrix(frame)
    sparse_matrix = _transform_records(_build_sparse_records(frame), artifact.get("vectorizer"))
    model_matrix = np.hstack([dense_matrix, sparse_matrix]) if sparse_matrix.size else dense_matrix
    embedding = _transform_with_reducer(model_matrix, artifact.get("scaler"), artifact.get("reducer"))
    cluster_labels = [str(label) for label in artifact["cluster_labels"]]
    prototype_lookup_keys = [str(key) for key in artifact["prototype_lookup_keys"]]
    prototype_vectors = np.asarray(artifact["prototype_vectors"], dtype=float)
    primary_labels, membership_rows, prototype_rows = _membership_payload(
        embedding=embedding,
        cluster_labels=cluster_labels,
        prototype_vectors=prototype_vectors,
    )
    return _build_output_rows(
        frame=frame,
        artifact=artifact,
        embedding=embedding,
        cluster_labels=cluster_labels,
        prototype_lookup_keys=prototype_lookup_keys,
        primary_labels=primary_labels,
        membership_rows=membership_rows,
        prototype_rows=prototype_rows,
    )


def _transform_utility_family(frame: pd.DataFrame, artifact: Mapping[str, Any]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    motif_labels = [str(label) for label in artifact["motif_labels"]]
    motif_weights = _transform_utility_motifs(
        _utility_records(frame),
        artifact.get("vectorizer"),
        artifact.get("motif_model"),
        motif_labels,
        artifact.get("motif_component_order", []),
    )
    cluster_labels = [str(label) for label in artifact["cluster_labels"]]
    prototype_lookup_keys = [str(key) for key in artifact["prototype_lookup_keys"]]
    prototype_vectors = np.asarray(artifact["prototype_vectors"], dtype=float)
    primary_labels, membership_rows, prototype_rows = _membership_payload(
        embedding=motif_weights,
        cluster_labels=cluster_labels,
        prototype_vectors=prototype_vectors,
    )
    embedding_rows, membership_frame, prototype_frame = _build_output_rows(
        frame=frame,
        artifact=artifact,
        embedding=motif_weights,
        cluster_labels=cluster_labels,
        prototype_lookup_keys=prototype_lookup_keys,
        primary_labels=primary_labels,
        membership_rows=membership_rows,
        prototype_rows=prototype_rows,
    )
    motif_frame = pd.DataFrame(
        [
            {
                **{column: row[column] for column in ROUND_SCOPE_COLUMNS},
                "scenario_type": row["scenario_type"],
                "artifact_key": artifact["artifact_key"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "motif_labels": _json_dumps(list(motif_labels)),
                "motif_weights": _json_dumps(_rounded_vector(motif_weights[row_index].tolist())),
            }
            for row_index, (_, row) in enumerate(frame.iterrows())
        ]
    )
    motif_frame = _sort_frame(
        motif_frame[UTILITY_MOTIF_WEIGHT_COLUMNS],
        MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
    )
    return embedding_rows, membership_frame, prototype_frame, motif_frame


def _transform_postplant_family(frame: pd.DataFrame, artifacts: Sequence[Mapping[str, Any]]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    embedding_frames: list[pd.DataFrame] = []
    membership_frames: list[pd.DataFrame] = []
    prototype_frames: list[pd.DataFrame] = []
    for artifact in artifacts:
        team_scope = artifact["team_scope"]
        scoped = frame.loc[frame["team"] == team_scope].copy()
        if scoped.empty:
            continue
        embedding_frame, membership_frame, prototype_frame = _transform_density_family(scoped, artifact)
        embedding_frames.append(embedding_frame)
        membership_frames.append(membership_frame)
        prototype_frames.append(prototype_frame)
    if not embedding_frames:
        empty_embedding = pd.DataFrame(columns=ROUND_SCENARIO_EMBEDDING_COLUMNS)
        empty_membership = pd.DataFrame(columns=SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS)
        empty_prototype = pd.DataFrame(columns=SCENARIO_PROTOTYPE_DISTANCE_COLUMNS)
        return empty_embedding, empty_membership, empty_prototype
    return (
        _sort_frame(pd.concat(embedding_frames, ignore_index=True), ["match_id", "map_partition", "round_num", "team"]),
        _sort_frame(
            pd.concat(membership_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
        ),
        _sort_frame(
            pd.concat(prototype_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
        ),
    )


def _build_output_rows(
    *,
    frame: pd.DataFrame,
    artifact: Mapping[str, Any],
    embedding: np.ndarray,
    cluster_labels: Sequence[str],
    prototype_lookup_keys: Sequence[str],
    primary_labels: Sequence[str],
    membership_rows: Sequence[str],
    prototype_rows: Sequence[str],
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    embedding_frame = pd.DataFrame(
        [
            {
                "match_id": row["match_id"],
                "map_partition": row["map_partition"],
                "round_num": int(row["round_num"]),
                "clan_name": row["clan_name"],
                "team": row["team"],
                "scenario_type": row["scenario_type"],
                "embedding": _json_dumps(_rounded_vector(embedding[row_index].tolist())),
                "soft_membership": membership_rows[row_index],
            }
            for row_index, (_, row) in enumerate(frame.iterrows())
        ]
    )
    membership_frame = pd.DataFrame(
        [
            {
                **{column: row[column] for column in ROUND_SCOPE_COLUMNS},
                "scenario_type": row["scenario_type"],
                "artifact_key": artifact["artifact_key"],
                "model_family": artifact["model_family"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "cluster_labels": _json_dumps(list(cluster_labels)),
                "primary_cluster_label": primary_labels[row_index],
                "soft_membership": membership_rows[row_index],
            }
            for row_index, (_, row) in enumerate(frame.iterrows())
        ]
    )
    prototype_frame = pd.DataFrame(
        [
            {
                **{column: row[column] for column in ROUND_SCOPE_COLUMNS},
                "scenario_type": row["scenario_type"],
                "artifact_key": artifact["artifact_key"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "prototype_lookup_keys": _json_dumps(list(prototype_lookup_keys)),
                "prototype_distances": prototype_rows[row_index],
            }
            for row_index, (_, row) in enumerate(frame.iterrows())
        ]
    )
    return (
        _sort_frame(embedding_frame[ROUND_SCENARIO_EMBEDDING_COLUMNS], ["match_id", "map_partition", "round_num", "team"]),
        _sort_frame(
            membership_frame[SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS],
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
        ),
        _sort_frame(
            prototype_frame[SCENARIO_PROTOTYPE_DISTANCE_COLUMNS],
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
        ),
    )


def _fit_density_family(
    *,
    frame: pd.DataFrame,
    artifact_key: str,
    label_prefix: str,
    model_family: str,
    artifact_dir: Path,
) -> tuple[dict[str, Any], pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    dense_matrix, dense_feature_names = _build_dense_matrix(frame)
    sparse_records = _build_sparse_records(frame)
    sparse_matrix, vectorizer = _vectorize_records(sparse_records)
    model_matrix = np.hstack([dense_matrix, sparse_matrix]) if sparse_matrix.size else dense_matrix
    embedding, scaler, reducer = _fit_reducer(model_matrix)
    raw_labels = _density_cluster_labels(embedding) if frame.iloc[0]["scenario_type"] in DENSITY_SCENARIOS else _kmeans_cluster_labels(embedding, requested_clusters=2)
    cluster_labels, prototype_lookup_keys, prototype_vectors = _canonical_cluster_payload(
        frame=frame,
        embedding=embedding,
        raw_labels=raw_labels,
        label_prefix=label_prefix,
    )
    primary_labels, membership_rows, prototype_rows = _membership_payload(
        embedding=embedding,
        cluster_labels=cluster_labels,
        prototype_vectors=prototype_vectors,
    )
    artifact_path = artifact_dir / f"{artifact_key}.joblib"
    metadata_path = artifact_dir / f"{artifact_key}.metadata.json"
    artifact = {
        "artifact_key": artifact_key,
        "scenario_type": str(frame.iloc[0]["scenario_type"]),
        "team_scope": None,
        "model_family": model_family,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "random_state": RANDOM_STATE,
        "dense_feature_names": tuple(dense_feature_names),
        "vectorizer": vectorizer,
        "scaler": scaler,
        "reducer": reducer,
        "cluster_labels": tuple(cluster_labels),
        "prototype_lookup_keys": tuple(prototype_lookup_keys),
        "prototype_vectors": prototype_vectors,
        "artifact_path": str(artifact_path),
        "metadata_path": str(metadata_path),
        "embedding_dimension": int(embedding.shape[1]),
        "training_row_count": int(len(frame)),
    }
    _serialize_artifact(artifact_path, artifact)
    _write_metadata(
        metadata_path,
        {
            "artifact_key": artifact_key,
            "scenario_type": artifact["scenario_type"],
            "team_scope": artifact["team_scope"],
            "model_family": model_family,
            "cluster_labels": list(cluster_labels),
            "prototype_lookup_keys": list(prototype_lookup_keys),
            "embedding_dimension": int(embedding.shape[1]),
            "training_row_count": int(len(frame)),
        },
    )
    embedding_frame, membership_frame, prototype_frame = _build_output_rows(
        frame=frame,
        artifact=artifact,
        embedding=embedding,
        cluster_labels=cluster_labels,
        prototype_lookup_keys=prototype_lookup_keys,
        primary_labels=primary_labels,
        membership_rows=membership_rows,
        prototype_rows=prototype_rows,
    )
    return artifact, embedding_frame, membership_frame, prototype_frame


def _fit_utility_family(frame: pd.DataFrame, artifact_dir: Path) -> tuple[dict[str, Any], pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    motif_weights, vectorizer, motif_model, motif_component_order, motif_labels, motif_definitions = _fit_utility_motifs(
        _utility_records(frame)
    )
    raw_labels = _kmeans_cluster_labels(motif_weights, requested_clusters=3)
    cluster_labels, prototype_lookup_keys, prototype_vectors = _canonical_cluster_payload(
        frame=frame,
        embedding=motif_weights,
        raw_labels=raw_labels,
        label_prefix="utility_cluster_",
    )
    primary_labels, membership_rows, prototype_rows = _membership_payload(
        embedding=motif_weights,
        cluster_labels=cluster_labels,
        prototype_vectors=prototype_vectors,
    )
    artifact_key = "utility"
    artifact_path = artifact_dir / f"{artifact_key}.joblib"
    metadata_path = artifact_dir / f"{artifact_key}.metadata.json"
    artifact = {
        "artifact_key": artifact_key,
        "scenario_type": "utility",
        "team_scope": None,
        "model_family": "motif_nmf_plus_kmeans",
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "random_state": RANDOM_STATE,
        "vectorizer": vectorizer,
        "motif_model": motif_model,
        "motif_component_order": tuple(motif_component_order),
        "motif_labels": tuple(motif_labels),
        "motif_definitions": tuple(motif_definitions),
        "cluster_labels": tuple(cluster_labels),
        "prototype_lookup_keys": tuple(prototype_lookup_keys),
        "prototype_vectors": prototype_vectors,
        "artifact_path": str(artifact_path),
        "metadata_path": str(metadata_path),
        "embedding_dimension": int(motif_weights.shape[1]),
        "training_row_count": int(len(frame)),
    }
    _serialize_artifact(artifact_path, artifact)
    _write_metadata(
        metadata_path,
        {
            "artifact_key": artifact_key,
            "scenario_type": "utility",
            "team_scope": None,
            "model_family": artifact["model_family"],
            "motif_labels": list(motif_labels),
            "motif_definitions": [json.loads(definition) for definition in motif_definitions],
            "motif_component_order": list(motif_component_order),
            "cluster_labels": list(cluster_labels),
            "prototype_lookup_keys": list(prototype_lookup_keys),
            "embedding_dimension": int(motif_weights.shape[1]),
            "training_row_count": int(len(frame)),
        },
    )
    embedding_frame, membership_frame, prototype_frame = _build_output_rows(
        frame=frame,
        artifact=artifact,
        embedding=motif_weights,
        cluster_labels=cluster_labels,
        prototype_lookup_keys=prototype_lookup_keys,
        primary_labels=primary_labels,
        membership_rows=membership_rows,
        prototype_rows=prototype_rows,
    )
    motif_frame = pd.DataFrame(
        [
            {
                **{column: row[column] for column in ROUND_SCOPE_COLUMNS},
                "scenario_type": row["scenario_type"],
                "artifact_key": artifact_key,
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "motif_labels": _json_dumps(list(motif_labels)),
                "motif_weights": _json_dumps(_rounded_vector(motif_weights[row_index].tolist())),
            }
            for row_index, (_, row) in enumerate(frame.iterrows())
        ]
    )
    motif_frame = _sort_frame(
        motif_frame[UTILITY_MOTIF_WEIGHT_COLUMNS],
        MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
    )
    return artifact, embedding_frame, membership_frame, prototype_frame, motif_frame


def _fit_postplant_families(frame: pd.DataFrame, artifact_dir: Path) -> tuple[list[dict[str, Any]], pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    artifacts: list[dict[str, Any]] = []
    embedding_frames: list[pd.DataFrame] = []
    membership_frames: list[pd.DataFrame] = []
    prototype_frames: list[pd.DataFrame] = []
    for team_scope, label_prefix in (("CT", "postplant_ct_cluster_"), ("T", "postplant_t_cluster_")):
        scoped = frame.loc[frame["team"] == team_scope].copy()
        if scoped.empty:
            continue
        artifact, embedding_frame, membership_frame, prototype_frame = _fit_density_family(
            frame=scoped,
            artifact_key=f"postplant_{team_scope.lower()}",
            label_prefix=label_prefix,
            model_family="robust_pca_plus_kmeans",
            artifact_dir=artifact_dir,
        )
        artifact["team_scope"] = team_scope
        _serialize_artifact(Path(artifact["artifact_path"]), artifact)
        _write_metadata(
            Path(artifact["metadata_path"]),
            {
                "artifact_key": artifact["artifact_key"],
                "scenario_type": artifact["scenario_type"],
                "team_scope": artifact["team_scope"],
                "model_family": artifact["model_family"],
                "cluster_labels": list(artifact["cluster_labels"]),
                "prototype_lookup_keys": list(artifact["prototype_lookup_keys"]),
                "embedding_dimension": artifact["embedding_dimension"],
                "training_row_count": artifact["training_row_count"],
            },
        )
        artifacts.append(artifact)
        embedding_frames.append(embedding_frame)
        membership_frames.append(membership_frame)
        prototype_frames.append(prototype_frame)

    if not artifacts:
        empty_embedding = pd.DataFrame(columns=ROUND_SCENARIO_EMBEDDING_COLUMNS)
        empty_membership = pd.DataFrame(columns=SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS)
        empty_prototype = pd.DataFrame(columns=SCENARIO_PROTOTYPE_DISTANCE_COLUMNS)
        return artifacts, empty_embedding, empty_membership, empty_prototype

    return (
        artifacts,
        _sort_frame(pd.concat(embedding_frames, ignore_index=True), ["match_id", "map_partition", "round_num", "team"]),
        _sort_frame(
            pd.concat(membership_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
        ),
        _sort_frame(
            pd.concat(prototype_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "artifact_key"],
        ),
    )


def build_scenario_model_outputs(
    round_scenario_features: pd.DataFrame,
    *,
    artifact_dir: Path,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    _require_columns(round_scenario_features, "round_scenario_features", ROUND_SCENARIO_FEATURE_COLUMNS)
    feature_frame = round_scenario_features.loc[round_scenario_features["scenario_type"].isin(SCENARIO_TYPES)].copy()
    if feature_frame.empty:
        return (
            pd.DataFrame(columns=ROUND_SCENARIO_EMBEDDING_COLUMNS),
            pd.DataFrame(columns=SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS),
            pd.DataFrame(columns=UTILITY_MOTIF_WEIGHT_COLUMNS),
            pd.DataFrame(columns=SCENARIO_PROTOTYPE_DISTANCE_COLUMNS),
            pd.DataFrame(columns=SCENARIO_MODEL_REGISTRY_COLUMNS),
        )

    artifact_dir.mkdir(parents=True, exist_ok=True)
    registry_rows: list[dict[str, Any]] = []
    embedding_frames: list[pd.DataFrame] = []
    membership_frames: list[pd.DataFrame] = []
    motif_frames: list[pd.DataFrame] = []
    prototype_frames: list[pd.DataFrame] = []

    for scenario_type in ("economy", "tempo"):
        scoped = feature_frame.loc[feature_frame["scenario_type"] == scenario_type].copy()
        if scoped.empty:
            continue
        artifact, embedding_frame, membership_frame, prototype_frame = _fit_density_family(
            frame=scoped,
            artifact_key=scenario_type,
            label_prefix=f"{scenario_type}_cluster_",
            model_family="robust_pca_plus_density",
            artifact_dir=artifact_dir,
        )
        registry_rows.append(
            {
                "artifact_key": artifact["artifact_key"],
                "scenario_type": artifact["scenario_type"],
                "team_scope": "",
                "model_family": artifact["model_family"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "artifact_path": artifact["artifact_path"],
                "metadata_path": artifact["metadata_path"],
                "cluster_labels": _json_dumps(list(artifact["cluster_labels"])),
                "prototype_lookup_keys": _json_dumps(list(artifact["prototype_lookup_keys"])),
                "motif_labels": _json_dumps([]),
                "embedding_dimension": int(artifact["embedding_dimension"]),
                "training_row_count": int(artifact["training_row_count"]),
            }
        )
        embedding_frames.append(embedding_frame)
        membership_frames.append(membership_frame)
        prototype_frames.append(prototype_frame)

    utility_frame = feature_frame.loc[feature_frame["scenario_type"] == "utility"].copy()
    if not utility_frame.empty:
        artifact, embedding_frame, membership_frame, prototype_frame, motif_frame = _fit_utility_family(utility_frame, artifact_dir)
        registry_rows.append(
            {
                "artifact_key": artifact["artifact_key"],
                "scenario_type": artifact["scenario_type"],
                "team_scope": "",
                "model_family": artifact["model_family"],
                "feature_contract_version": TACTICS_CONTRACT_VERSION,
                "artifact_path": artifact["artifact_path"],
                "metadata_path": artifact["metadata_path"],
                "cluster_labels": _json_dumps(list(artifact["cluster_labels"])),
                "prototype_lookup_keys": _json_dumps(list(artifact["prototype_lookup_keys"])),
                "motif_labels": _json_dumps(list(artifact["motif_labels"])),
                "embedding_dimension": int(artifact["embedding_dimension"]),
                "training_row_count": int(artifact["training_row_count"]),
            }
        )
        embedding_frames.append(embedding_frame)
        membership_frames.append(membership_frame)
        prototype_frames.append(prototype_frame)
        motif_frames.append(motif_frame)

    postplant_frame = feature_frame.loc[feature_frame["scenario_type"] == "postplant"].copy()
    if not postplant_frame.empty:
        artifacts, embedding_frame, membership_frame, prototype_frame = _fit_postplant_families(postplant_frame, artifact_dir)
        for artifact in artifacts:
            registry_rows.append(
                {
                    "artifact_key": artifact["artifact_key"],
                    "scenario_type": artifact["scenario_type"],
                    "team_scope": artifact["team_scope"] or "",
                    "model_family": artifact["model_family"],
                    "feature_contract_version": TACTICS_CONTRACT_VERSION,
                    "artifact_path": artifact["artifact_path"],
                    "metadata_path": artifact["metadata_path"],
                    "cluster_labels": _json_dumps(list(artifact["cluster_labels"])),
                    "prototype_lookup_keys": _json_dumps(list(artifact["prototype_lookup_keys"])),
                    "motif_labels": _json_dumps([]),
                    "embedding_dimension": int(artifact["embedding_dimension"]),
                    "training_row_count": int(artifact["training_row_count"]),
                }
            )
        embedding_frames.append(embedding_frame)
        membership_frames.append(membership_frame)
        prototype_frames.append(prototype_frame)

    embeddings = (
        _sort_frame(pd.concat(embedding_frames, ignore_index=True), ["match_id", "map_partition", "round_num", "team", "scenario_type"])
        if embedding_frames
        else pd.DataFrame(columns=ROUND_SCENARIO_EMBEDDING_COLUMNS)
    )
    memberships = (
        _sort_frame(
            pd.concat(membership_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
        )
        if membership_frames
        else pd.DataFrame(columns=SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS)
    )
    motif_weights = (
        _sort_frame(
            pd.concat(motif_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
        )
        if motif_frames
        else pd.DataFrame(columns=UTILITY_MOTIF_WEIGHT_COLUMNS)
    )
    prototype_distances = (
        _sort_frame(
            pd.concat(prototype_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
        )
        if prototype_frames
        else pd.DataFrame(columns=SCENARIO_PROTOTYPE_DISTANCE_COLUMNS)
    )
    registry = _sort_frame(
        pd.DataFrame(registry_rows, columns=SCENARIO_MODEL_REGISTRY_COLUMNS),
        ["scenario_type", "team_scope", "artifact_key"],
    )
    return embeddings, memberships, motif_weights, prototype_distances, registry


def transform_round_scenario_features(
    round_scenario_features: pd.DataFrame,
    registry: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    _require_columns(round_scenario_features, "round_scenario_features", ROUND_SCENARIO_FEATURE_COLUMNS)
    _require_columns(registry, "scenario_model_registry", SCENARIO_MODEL_REGISTRY_COLUMNS)

    feature_frame = round_scenario_features.loc[round_scenario_features["scenario_type"].isin(SCENARIO_TYPES)].copy()
    embedding_frames: list[pd.DataFrame] = []
    membership_frames: list[pd.DataFrame] = []
    motif_frames: list[pd.DataFrame] = []
    prototype_frames: list[pd.DataFrame] = []

    for _, registry_row in registry.iterrows():
        artifact = load_scenario_model_artifact(registry_row["artifact_path"])
        scenario_type = str(registry_row["scenario_type"])
        team_scope = str(registry_row["team_scope"]).strip()
        scoped = feature_frame.loc[feature_frame["scenario_type"] == scenario_type].copy()
        if team_scope:
            scoped = scoped.loc[scoped["team"] == team_scope].copy()
        if scoped.empty:
            continue
        if scenario_type == "utility":
            embedding_frame, membership_frame, prototype_frame, motif_frame = _transform_utility_family(scoped, artifact)
            motif_frames.append(motif_frame)
        else:
            embedding_frame, membership_frame, prototype_frame = _transform_density_family(scoped, artifact)
        embedding_frames.append(embedding_frame)
        membership_frames.append(membership_frame)
        prototype_frames.append(prototype_frame)

    embeddings = (
        _sort_frame(pd.concat(embedding_frames, ignore_index=True), ["match_id", "map_partition", "round_num", "team", "scenario_type"])
        if embedding_frames
        else pd.DataFrame(columns=ROUND_SCENARIO_EMBEDDING_COLUMNS)
    )
    memberships = (
        _sort_frame(
            pd.concat(membership_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
        )
        if membership_frames
        else pd.DataFrame(columns=SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS)
    )
    motif_weights = (
        _sort_frame(
            pd.concat(motif_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
        )
        if motif_frames
        else pd.DataFrame(columns=UTILITY_MOTIF_WEIGHT_COLUMNS)
    )
    prototype_distances = (
        _sort_frame(
            pd.concat(prototype_frames, ignore_index=True),
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
        )
        if prototype_frames
        else pd.DataFrame(columns=SCENARIO_PROTOTYPE_DISTANCE_COLUMNS)
    )
    return embeddings, memberships, motif_weights, prototype_distances


@dataclass
class ScenarioModelRunner:
    feature_asset_source: ExtractionSource
    writer: AssetWriter
    artifact_dir: Path

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported extraction mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        round_scenario_features = self.feature_asset_source.read_table("round_scenario_features", effective_filter)
        embeddings, memberships, motif_weights, prototype_distances, registry = build_scenario_model_outputs(
            round_scenario_features,
            artifact_dir=self.artifact_dir,
        )
        output_filter = _resolved_output_filter(round_scenario_features, effective_filter)

        embedding_path = self.writer.write_asset(
            "round_scenario_embedding",
            embeddings,
            ["match_id", "map_partition", "round_num", "team", "scenario_type"],
            mode,
            output_filter,
        )
        membership_path = self.writer.write_asset(
            "scenario_cluster_membership",
            memberships,
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
            mode,
            output_filter,
        )
        motif_path = self.writer.write_asset(
            "utility_motif_weights",
            motif_weights,
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
            mode,
            output_filter,
        )
        prototype_path = self.writer.write_asset(
            "scenario_prototype_distance",
            prototype_distances,
            MODEL_OUTPUT_PARTITION_KEYS + ["round_num", "team", "scenario_type", "artifact_key"],
            mode,
            output_filter,
        )
        registry_path = self.writer.write_asset(
            "scenario_model_registry",
            registry,
            ["scenario_type", "team_scope", "artifact_key"],
            mode,
            PartitionFilter(),
        )

        return ExtractionRunResult(
            mode=mode,
            partition_filter=output_filter,
            assets={
                "round_scenario_embedding": ExtractionAssetResult(
                    asset_name="round_scenario_embedding",
                    row_count=len(embeddings),
                    output_path=embedding_path,
                    completeness_report={"row_count": len(embeddings), "scenario_count": int(embeddings["scenario_type"].nunique()) if not embeddings.empty else 0},
                ),
                "scenario_cluster_membership": ExtractionAssetResult(
                    asset_name="scenario_cluster_membership",
                    row_count=len(memberships),
                    output_path=membership_path,
                    completeness_report={"row_count": len(memberships), "artifact_count": int(memberships["artifact_key"].nunique()) if not memberships.empty else 0},
                ),
                "utility_motif_weights": ExtractionAssetResult(
                    asset_name="utility_motif_weights",
                    row_count=len(motif_weights),
                    output_path=motif_path,
                    completeness_report={"row_count": len(motif_weights), "motif_rows": len(motif_weights)},
                ),
                "scenario_prototype_distance": ExtractionAssetResult(
                    asset_name="scenario_prototype_distance",
                    row_count=len(prototype_distances),
                    output_path=prototype_path,
                    completeness_report={"row_count": len(prototype_distances), "prototype_rows": len(prototype_distances)},
                ),
                "scenario_model_registry": ExtractionAssetResult(
                    asset_name="scenario_model_registry",
                    row_count=len(registry),
                    output_path=registry_path,
                    completeness_report={"row_count": len(registry), "artifact_count": len(registry)},
                ),
            },
        )


__all__ = [
    "CsvAssetWriter",
    "CsvDirectorySource",
    "ROUND_SCENARIO_EMBEDDING_COLUMNS",
    "SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS",
    "SCENARIO_MODEL_REGISTRY_COLUMNS",
    "SCENARIO_PROTOTYPE_DISTANCE_COLUMNS",
    "UTILITY_MOTIF_WEIGHT_COLUMNS",
    "PartitionFilter",
    "ScenarioModelRunner",
    "build_scenario_model_outputs",
    "load_scenario_model_artifact",
    "transform_round_scenario_features",
]
