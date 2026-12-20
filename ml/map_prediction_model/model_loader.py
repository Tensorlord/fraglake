"""Model/report path resolution and model-contract validation helpers for
predict_match_maps.py.

Extracted from predict_match_maps.py as part of R7: pure code
motion. These functions are safe to relocate because none of them are
targeted by ``monkeypatch.setattr(pmm, "<symbol>", ...)`` in the test suite.
``load_models_with_contract_validation`` needs ``_require_runtime_dependencies``
(which itself references the bare-patched ``create_engine``/``text`` names and
therefore must stay in predict_match_maps.py) -- it reaches that function via a
lazy, qualified ``import predict_match_maps as pmm; pmm._require_runtime_dependencies()``
inside the function body to avoid a module-level circular import while still
calling the exact same function.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence

if TYPE_CHECKING:
    import pandas as pd

try:
    import joblib
except ImportError:
    joblib = None

from preprocessing import preprocessing_contract_hash, validate_preprocessing_contract_shape
from feature_contract import ColumnSchema

from schemas import (
    LEFTOVER_V2_TARGET,
    ORDERED_TARGET,
    TARGETS,
    TEAM_PICK_ORDERED_V2_TARGET,
    TEAM_PICK_UNORDERED_V2_TARGET,
    PredictionContractError,
    resolve_inference_mode,
)
from v2_config import V2_TARGET_NAMES

NON_FEATURE_COLUMNS = {
    "is_map1_label",
    "is_map_occurrence_label",
    "is_decider_map_label",
    "actual_map1",
    "hltv_match_id",
    "match_key",
    "match_datetime",
    "match_date",
}


def load_json(path: Path) -> Dict:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def resolve_model_source(args: Any) -> str:
    source = str(getattr(args, "model_source", "artifacts")).strip().lower()
    if source not in {"registry", "artifacts"}:
        raise ValueError(f"Unsupported model source: {source!r}")
    return source


def resolve_model_paths(args: Any) -> Dict[str, Path]:
    artifacts_dir = Path(getattr(args, "artifacts_dir", "./artifacts"))

    occurrence_override = getattr(args, "occurrence_model", None)
    decider_override = getattr(args, "decider_model", None)
    occurrence_model = Path(occurrence_override) if occurrence_override else artifacts_dir / "map_model_occurrence_best.joblib"
    decider_model = Path(decider_override) if decider_override else artifacts_dir / "map_model_decider_best.joblib"

    paths = {
        "occurrence": occurrence_model,
        "decider": decider_model,
    }

    for target, path in paths.items():
        if not path.exists():
            raise FileNotFoundError(f"Missing {target} model file: {path}")

    return paths


def resolve_ordered_model_path(args: Any) -> Path:
    artifacts_dir = Path(getattr(args, "artifacts_dir", "./artifacts"))
    override = getattr(args, "ordered_model", None)
    path = Path(override) if override else artifacts_dir / "map_model_ordered_matrix_best.joblib"
    if not path.exists():
        raise FileNotFoundError(f"Missing ordered_matrix model file: {path}")
    return path


def resolve_registry_version_pins(args: Any) -> Dict[str, str]:
    pins: Dict[str, str] = {}
    occurrence_version = str(getattr(args, "registry_version_occurrence", "") or "").strip()
    decider_version = str(getattr(args, "registry_version_decider", "") or "").strip()
    ordered_version = str(getattr(args, "registry_version_ordered_matrix", "") or "").strip()
    team_pick_unordered_v2_version = str(
        getattr(args, "registry_version_team_pick_unordered_v2", "") or ""
    ).strip()
    team_pick_ordered_v2_version = str(
        getattr(args, "registry_version_team_pick_ordered_v2", "") or ""
    ).strip()
    leftover_v2_version = str(getattr(args, "registry_version_leftover_v2", "") or "").strip()
    if occurrence_version:
        pins["occurrence"] = occurrence_version
    if decider_version:
        pins["decider"] = decider_version
    if ordered_version:
        pins[ORDERED_TARGET] = ordered_version
    if team_pick_unordered_v2_version:
        pins[TEAM_PICK_UNORDERED_V2_TARGET] = team_pick_unordered_v2_version
    if team_pick_ordered_v2_version:
        pins[TEAM_PICK_ORDERED_V2_TARGET] = team_pick_ordered_v2_version
    if leftover_v2_version:
        pins[LEFTOVER_V2_TARGET] = leftover_v2_version
    return pins


def resolve_registry_alias_pins(args: Any) -> Dict[str, str]:
    pins: Dict[str, str] = {}
    aliases = {
        "occurrence": getattr(args, "registry_alias_occurrence", ""),
        "decider": getattr(args, "registry_alias_decider", ""),
        ORDERED_TARGET: getattr(args, "registry_alias_ordered_matrix", ""),
        TEAM_PICK_UNORDERED_V2_TARGET: getattr(args, "registry_alias_team_pick_unordered_v2", ""),
        TEAM_PICK_ORDERED_V2_TARGET: getattr(args, "registry_alias_team_pick_ordered_v2", ""),
        LEFTOVER_V2_TARGET: getattr(args, "registry_alias_leftover_v2", ""),
    }
    for target, alias in aliases.items():
        alias_text = str(alias or "").strip()
        if alias_text:
            pins[target] = alias_text
    return pins


def resolve_registry_targets_for_mode(args: Any) -> tuple[str, ...]:
    mode = resolve_inference_mode(args)
    if mode == "ordered":
        return (ORDERED_TARGET,)
    if mode in V2_TARGET_NAMES:
        return (mode,)
    return TARGETS


def _candidate_artifacts_dirs(args: Any) -> List[Path]:
    configured = Path(getattr(args, "artifacts_dir", "./artifacts"))
    project_dir = Path(__file__).resolve().parents[1]
    workspace_dir = Path(__file__).resolve().parents[2]

    candidates = [
        configured,
        project_dir / "artifacts",
        workspace_dir / "artifacts" / "map_models",
        workspace_dir / "artifacts",
    ]

    out: List[Path] = []
    seen: set[str] = set()
    for candidate in candidates:
        normalized = str(candidate.resolve(strict=False)).lower()
        if normalized in seen:
            continue
        seen.add(normalized)
        out.append(candidate)
    return out


def _report_contains_target(path: Path, target: str) -> bool:
    try:
        payload = load_json(path)
    except Exception:
        return False
    return _report_payload_contains_target(payload, target)


def _report_payload_contains_target(payload: Dict[str, Any], target: str) -> bool:
    targets = payload.get("targets")
    if not isinstance(targets, dict):
        return False
    target_payload = targets.get(target)
    return isinstance(target_payload, dict) and bool(target_payload)


def _parse_feature_profile_payload(
    profile_payload: Dict[str, Any],
    *,
    context: str,
) -> Dict[str, Any]:
    feature_profile_hash = str(profile_payload.get("feature_profile_hash", "")).strip()
    base_profile = str(profile_payload.get("base_profile", "")).strip()
    resolved = profile_payload.get("resolved_feature_columns")

    normalized_resolved: List[str] | None = None
    if resolved is not None:
        if not isinstance(resolved, list) or not all(isinstance(x, str) and x.strip() for x in resolved):
            raise ValueError(f"{context} has invalid resolved_feature_columns in feature_profile metadata.")
        normalized_resolved = [str(x).strip() for x in resolved]
        if len(set(normalized_resolved)) != len(normalized_resolved):
            raise ValueError(f"{context} has duplicate columns in feature_profile.resolved_feature_columns.")

    return {
        "feature_profile_hash": feature_profile_hash,
        "base_profile": base_profile,
        "resolved_feature_columns": normalized_resolved,
    }


def expected_feature_profile(report: Dict[str, Any], target: str) -> Dict[str, Any] | None:
    target_payload: Dict[str, Any] | None = None
    try:
        target_payload = report["targets"][target].get("feature_profile")
    except Exception:
        target_payload = None

    global_payload = report.get("feature_profile")

    target_profile = None
    if isinstance(target_payload, dict):
        target_profile = _parse_feature_profile_payload(
            target_payload,
            context=f"targets.{target}.feature_profile",
        )
    global_profile = None
    if isinstance(global_payload, dict):
        global_profile = _parse_feature_profile_payload(global_payload, context="feature_profile")

    if target_profile is not None and global_profile is not None:
        target_hash = str(target_profile.get("feature_profile_hash", "")).strip()
        global_hash = str(global_profile.get("feature_profile_hash", "")).strip()
        if target_hash and global_hash and target_hash != global_hash:
            raise ValueError(
                f"training_report feature_profile hash mismatch for target '{target}': "
                f"target={target_hash} global={global_hash}"
            )
    return target_profile or global_profile


def expected_feature_columns(report: Dict, target: str) -> List[str]:
    try:
        target_node = report["targets"][target]
        best_model = target_node["best_model"]
        feature_columns = list(target_node["feature_info"][best_model]["feature_columns"])
    except Exception as exc:
        raise ValueError(f"Could not resolve feature columns for target '{target}' from training_report.json") from exc

    profile = expected_feature_profile(report, target)
    if profile is not None and profile.get("resolved_feature_columns") is not None:
        profile_columns = list(profile["resolved_feature_columns"])
        if feature_columns != profile_columns:
            raise ValueError(
                f"training_report feature profile mismatch for target '{target}': "
                "feature_info columns do not match feature_profile.resolved_feature_columns."
            )
    return feature_columns


def _normalize_map_name_sequence(values: Sequence[Any]) -> List[str]:
    normalized: List[str] = []
    seen: set[str] = set()
    for value in values:
        map_name = str(value).strip().lower()
        if not map_name or map_name in seen:
            continue
        normalized.append(map_name)
        seen.add(map_name)
    return normalized


def expected_active_map_pool(report: Dict[str, Any], target: str) -> List[str] | None:
    try:
        target_node = report["targets"][target]
    except Exception:
        return None

    pool = ((target_node.get("ordered_active_map_filter") or {}).get("pool") or {})
    active_maps_raw = pool.get("active_maps")
    if not isinstance(active_maps_raw, list):
        return None

    normalized = _normalize_map_name_sequence(active_maps_raw)
    if not normalized:
        return None
    return normalized


def expected_active_maps(report: Dict[str, Any], target: str) -> Optional[set[str]]:
    pool = expected_active_map_pool(report, target)
    if pool is None:
        return None
    return set(pool)


def _extract_candidate_map_domain_from_ordered_model(ordered_model: Any) -> List[str] | None:
    named_steps = getattr(ordered_model, "named_steps", {})
    if not isinstance(named_steps, dict):
        return None
    preprocessor = named_steps.get("pre")
    if preprocessor is None:
        return None

    transformers = getattr(preprocessor, "transformers_", None)
    if not isinstance(transformers, list):
        return None

    for transformer_info in transformers:
        if not isinstance(transformer_info, tuple) or len(transformer_info) < 3:
            continue
        _, transformer, columns = transformer_info[0], transformer_info[1], transformer_info[2]
        if isinstance(columns, str):
            continue
        try:
            candidate_columns = [str(column) for column in list(columns)]
        except TypeError:
            continue
        if "candidate_map" not in candidate_columns:
            continue

        cat_idx = candidate_columns.index("candidate_map")
        transformer_steps = getattr(transformer, "named_steps", {})
        if not isinstance(transformer_steps, dict):
            continue
        onehot = transformer_steps.get("onehot")
        categories = getattr(onehot, "categories_", None)
        if not isinstance(categories, list) or cat_idx >= len(categories):
            continue

        raw_domain = categories[cat_idx]
        if isinstance(raw_domain, str):
            continue
        try:
            raw_values = list(raw_domain)
        except TypeError:
            continue
        domain = _normalize_map_name_sequence(raw_values)
        if domain:
            return domain
    return None


def validate_ordered_model_active_map_alignment(
    *,
    report: Dict[str, Any],
    ordered_model: Any,
    target: str = ORDERED_TARGET,
    require_model_domain: bool = True,
) -> Dict[str, Any]:
    active_pool = expected_active_map_pool(report, target)
    if not active_pool:
        raise PredictionContractError(
            "ordered_active_map_pool_missing",
            (
                "training_report ordered active map pool is missing for ordered_matrix. "
                "Deployment may be stale; regenerate and deploy matching ordered artifacts."
            ),
            field=f"targets.{target}.ordered_active_map_filter.pool.active_maps",
        )

    model_domain = _extract_candidate_map_domain_from_ordered_model(ordered_model)
    if not model_domain:
        if not require_model_domain:
            return {
                "target": target,
                "configured_active_maps": active_pool,
                "model_candidate_map_domain": [],
            }
        raise PredictionContractError(
            "ordered_model_domain_unavailable",
            (
                "Unable to resolve candidate_map domain from ordered model preprocessing pipeline. "
                "Deployment may be stale or model artifact is incompatible."
            ),
            field=f"targets.{target}.feature_info",
        )

    active_set = set(active_pool)
    model_set = set(model_domain)
    unexpected_in_model = sorted(model_set - active_set)
    missing_in_model = sorted(active_set - model_set)
    if unexpected_in_model or missing_in_model:
        raise PredictionContractError(
            "stale_model_report_deployment",
            (
                "Ordered model candidate-map domain does not match training_report active map pool. "
                "Deployment artifacts appear stale or mismatched; deploy matching model/report versions or rollback."
            ),
            field=f"targets.{target}.ordered_active_map_filter.pool.active_maps",
            details={
                "target": target,
                "configured_active_maps": active_pool,
                "model_candidate_map_domain": model_domain,
                "unexpected_in_model_domain": unexpected_in_model,
                "missing_from_model_domain": missing_in_model,
            },
        )

    return {
        "target": target,
        "configured_active_maps": active_pool,
        "model_candidate_map_domain": model_domain,
    }


def validate_ordered_candidate_maps_match_active_pool(
    candidate_maps: Sequence[Any],
    *,
    report: Dict[str, Any],
    target: str = ORDERED_TARGET,
    context: str = "ordered_scoring_frame",
) -> List[str]:
    active_pool = expected_active_map_pool(report, target)
    if not active_pool:
        if target != ORDERED_TARGET:
            return _normalize_map_name_sequence(candidate_maps)
        raise PredictionContractError(
            "ordered_active_map_pool_missing",
            (
                "training_report ordered active map pool is missing for ordered_matrix. "
                "Cannot validate inference map domain."
            ),
            field=f"targets.{target}.ordered_active_map_filter.pool.active_maps",
        )

    active_set = set(active_pool)
    observed = _normalize_map_name_sequence(candidate_maps)
    unexpected = sorted(set(observed) - active_set)
    if unexpected:
        raise PredictionContractError(
            "inactive_candidate_map_detected",
            (
                "Ordered inference received candidate maps outside the configured active pool. "
                "This indicates stale SQL/model/report deployment state."
            ),
            field="candidate_map",
            details={
                "target": target,
                "context": context,
                "unexpected_candidate_maps": unexpected,
                "configured_active_maps": active_pool,
            },
        )
    return active_pool


def filter_scoring_frame_by_active_maps(
    df: pd.DataFrame,
    *,
    report: Dict[str, Any],
    target: str,
) -> pd.DataFrame:
    if "candidate_map" not in df.columns:
        raise ValueError("Scoring frame must include candidate_map for active-map filtering.")

    validate_ordered_candidate_maps_match_active_pool(
        df["candidate_map"].tolist(),
        report=report,
        target=target,
        context="ordered_scoring_frame",
    )
    return df


def _expected_preprocessing_contract(report: Dict[str, Any], target: str) -> tuple[Dict[str, Any], str]:
    try:
        target_node = report["targets"][target]
        best_model = target_node["best_model"]
        feature_info = target_node["feature_info"][best_model]
        contract = feature_info["preprocessing_contract"]
    except Exception as exc:
        raise ValueError(
            f"Missing preprocessing contract in training_report.json for target '{target}'. "
            "Regenerate artifacts with train_map1_model.py."
        ) from exc

    if not isinstance(contract, dict):
        raise ValueError(f"Invalid preprocessing contract payload for target '{target}'.")
    validate_preprocessing_contract_shape(contract)

    expected_hash = str(feature_info.get("preprocessing_contract_hash", "")).strip()
    computed_hash = preprocessing_contract_hash(contract)
    if expected_hash and expected_hash != computed_hash:
        raise ValueError(
            f"training_report preprocessing contract hash mismatch for target '{target}': "
            f"reported={expected_hash} computed={computed_hash}"
        )
    if not expected_hash:
        expected_hash = computed_hash
    return contract, expected_hash


def resolve_model_metadata_path(model_path: Path) -> Path:
    return model_path.with_suffix(".metadata.json")


def _normalize_metadata_contract_hash(metadata: Dict[str, Any]) -> str:
    hash_value = str(metadata.get("preprocessing_contract_hash", "")).strip()
    if hash_value:
        return hash_value
    contract = metadata.get("preprocessing_contract")
    if isinstance(contract, dict):
        validate_preprocessing_contract_shape(contract)
        return preprocessing_contract_hash(contract)
    return ""


def _validate_model_preprocessing_contract(
    target: str,
    model_path: Path,
    metadata: Dict[str, Any],
    expected_contract: Dict[str, Any],
    expected_hash: str,
    expected_feature_contract_hash: str,
    expected_feature_profile: Dict[str, Any] | None = None,
) -> None:
    expected_version = str(expected_contract["contract_version"])
    actual_version = str(metadata.get("preprocessing_contract_version", "")).strip()
    if not actual_version:
        raise ValueError(
            f"{target} model metadata is missing preprocessing_contract_version: {model_path}. "
            "Regenerate artifacts with train_map1_model.py."
        )
    if actual_version != expected_version:
        raise ValueError(
            f"{target} preprocessing contract version mismatch for {model_path}: "
            f"model={actual_version} expected={expected_version}"
        )

    actual_hash = _normalize_metadata_contract_hash(metadata)
    if not actual_hash:
        raise ValueError(
            f"{target} model metadata is missing preprocessing_contract_hash: {model_path}. "
            "Regenerate artifacts with train_map1_model.py."
        )
    if actual_hash != expected_hash:
        raise ValueError(
            f"{target} preprocessing contract mismatch for {model_path}: "
            f"model_hash={actual_hash} expected_hash={expected_hash}"
        )

    if expected_feature_contract_hash:
        actual_feature_hash = str(metadata.get("feature_contract_hash", "")).strip()
        if not actual_feature_hash:
            raise ValueError(
                f"{target} model metadata is missing feature_contract_hash: {model_path}. "
                "Regenerate artifacts with train_map1_model.py."
            )
        if actual_feature_hash != expected_feature_contract_hash:
            raise ValueError(
                f"{target} feature contract mismatch for {model_path}: "
                f"model_hash={actual_feature_hash} expected_hash={expected_feature_contract_hash}"
            )

    if expected_feature_profile is not None:
        expected_profile_hash = str(expected_feature_profile.get("feature_profile_hash", "")).strip()
        expected_base_profile = str(expected_feature_profile.get("base_profile", "")).strip()
        expected_profile_columns = expected_feature_profile.get("resolved_feature_columns")

        metadata_profile_payload = metadata.get("feature_profile")
        metadata_profile_hash = str(metadata.get("feature_profile_hash", "")).strip()
        metadata_base_profile = str(metadata.get("feature_profile_base", "")).strip()
        metadata_profile_columns = None
        if isinstance(metadata_profile_payload, dict):
            if not metadata_profile_hash:
                metadata_profile_hash = str(metadata_profile_payload.get("feature_profile_hash", "")).strip()
            if not metadata_base_profile:
                metadata_base_profile = str(metadata_profile_payload.get("base_profile", "")).strip()
            candidate_columns = metadata_profile_payload.get("resolved_feature_columns")
            if isinstance(candidate_columns, list) and all(
                isinstance(x, str) and str(x).strip() for x in candidate_columns
            ):
                metadata_profile_columns = [str(x).strip() for x in candidate_columns]

        if expected_profile_hash:
            if not metadata_profile_hash:
                raise ValueError(
                    f"{target} model metadata is missing feature_profile_hash: {model_path}. "
                    "Regenerate artifacts with train_map1_model.py."
                )
            if metadata_profile_hash != expected_profile_hash:
                raise ValueError(
                    f"{target} feature profile mismatch for {model_path}: "
                    f"model_hash={metadata_profile_hash} expected_hash={expected_profile_hash}"
                )

        if expected_base_profile and metadata_base_profile and metadata_base_profile != expected_base_profile:
            raise ValueError(
                f"{target} feature profile base mismatch for {model_path}: "
                f"model_base={metadata_base_profile} expected_base={expected_base_profile}"
            )

        if isinstance(expected_profile_columns, list) and metadata_profile_columns is not None:
            if metadata_profile_columns != expected_profile_columns:
                raise ValueError(
                    f"{target} feature profile columns mismatch for {model_path}: "
                    "model feature_profile columns differ from training_report."
                )


def load_models_with_contract_validation(
    report: Dict[str, Any],
    model_paths: Dict[str, Path],
    *,
    targets: Sequence[str] = TARGETS,
) -> Dict[str, Any]:
    import predict_match_maps as pmm

    pmm._require_runtime_dependencies()
    loaded: Dict[str, Any] = {}
    expected_feature_contract_hash = str(report.get("feature_contract", {}).get("feature_contract_hash", "")).strip()

    for target in targets:
        expected_contract, expected_hash = _expected_preprocessing_contract(report, target)
        expected_profile = expected_feature_profile(report, target)
        if target not in model_paths:
            raise ValueError(f"Missing model path for target '{target}'.")
        model_path = model_paths[target]
        metadata_path = resolve_model_metadata_path(model_path)
        if not metadata_path.exists():
            raise ValueError(
                f"Missing model metadata sidecar for {target}: {metadata_path}. "
                "Regenerate artifacts with train_map1_model.py."
            )
        metadata = load_json(metadata_path)
        _validate_model_preprocessing_contract(
            target=target,
            model_path=model_path,
            metadata=metadata,
            expected_contract=expected_contract,
            expected_hash=expected_hash,
            expected_feature_contract_hash=expected_feature_contract_hash,
            expected_feature_profile=expected_profile,
        )
        loaded[target] = joblib.load(model_path)

    return loaded


def _validate_registry_model_contract_tags(
    *,
    target: str,
    model_uri: str,
    tags: Dict[str, str],
    expected_preprocessing_hash: str,
    expected_feature_contract_hash: str,
    expected_feature_profile_hash: str = "",
    expected_feature_profile_base: str = "",
) -> None:
    actual_preprocessing_hash = str(tags.get("preprocessing_contract_hash", "")).strip()
    if not actual_preprocessing_hash:
        raise ValueError(
            f"Registry model {model_uri} is missing preprocessing_contract_hash tag for target '{target}'."
        )
    if actual_preprocessing_hash != expected_preprocessing_hash:
        raise ValueError(
            f"{target} preprocessing contract mismatch for registry model {model_uri}: "
            f"model_hash={actual_preprocessing_hash} expected_hash={expected_preprocessing_hash}"
        )

    if expected_feature_contract_hash:
        actual_feature_hash = str(tags.get("feature_contract_hash", "")).strip()
        if not actual_feature_hash:
            raise ValueError(
                f"Registry model {model_uri} is missing feature_contract_hash tag for target '{target}'."
            )
        if actual_feature_hash != expected_feature_contract_hash:
            raise ValueError(
                f"{target} feature contract mismatch for registry model {model_uri}: "
                f"model_hash={actual_feature_hash} expected_hash={expected_feature_contract_hash}"
            )

    if expected_feature_profile_hash:
        actual_profile_hash = str(tags.get("feature_profile_hash", "")).strip()
        if not actual_profile_hash:
            raise ValueError(
                f"Registry model {model_uri} is missing feature_profile_hash tag for target '{target}'."
            )
        if actual_profile_hash != expected_feature_profile_hash:
            raise ValueError(
                f"{target} feature profile mismatch for registry model {model_uri}: "
                f"model_hash={actual_profile_hash} expected_hash={expected_feature_profile_hash}"
            )

    if expected_feature_profile_base:
        actual_base = str(tags.get("feature_profile_base", "")).strip()
        if not actual_base:
            raise ValueError(
                f"Registry model {model_uri} is missing feature_profile_base tag for target '{target}'."
            )
        if actual_base != expected_feature_profile_base:
            raise ValueError(
                f"{target} feature profile base mismatch for registry model {model_uri}: "
                f"model_base={actual_base} expected_base={expected_feature_profile_base}"
            )


def resolve_allowed_non_feature_columns(report: Dict, scoring_schema: Sequence[ColumnSchema]) -> List[str]:
    schema_names = [c.name for c in scoring_schema]

    contract = report.get("feature_contract", {})
    from_report = contract.get("excluded_non_feature_columns")
    if isinstance(from_report, list) and all(isinstance(x, str) for x in from_report):
        allowed = [c for c in from_report if c in schema_names]
        if allowed:
            return allowed

    return [c for c in schema_names if c in NON_FEATURE_COLUMNS]
