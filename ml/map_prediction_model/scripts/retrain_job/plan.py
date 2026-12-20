"""Training-plan building (concern 2 of the retrain_job package split).

Pure code motion: every function here was moved verbatim from
``scripts/retrain_job.py``. Covers loading + snapshotting the retraining
config, validating/filtering active v2 retraining targets, building the
per-run training CLI command(s), and materializing the full training
command plan written to ``training_command_plan.json``.

Note: ``load_retraining_config`` is one of the two names
``tests/test_retrain_job.py`` monkeypatches (``monkeypatch.setattr(rj,
"load_retraining_config", fake)``). That patch works regardless of where
this function is *defined* -- it mutates the package ``__init__`` module's
namespace, and the only requirement is that ``run_retraining_job`` (which
calls it) is itself defined in ``__init__.py`` so the unqualified call
resolves through that same namespace at call time. See ``__init__.py``'s
module docstring for the full explanation.
"""
from __future__ import annotations

import copy
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .constants import (
    ACTIVE_RETRAINING_TARGETS,
    ALL_V2_TARGET_SELECTOR,
    PROJECT_DIR,
    RETIRED_RETRAINING_TARGETS,
    RETRAINING_TRIGGER_REASONS,
)
from .utils import (
    _canonical_json,
    _dedupe_preserve_order,
    _merge_env_json_object,
    _parse_bool,
    _slugify_identifier,
    _split_cli_tokens,
    _utc_iso,
)


def config_snapshot_hash(config: Mapping[str, Any]) -> str:
    content = _canonical_json(config).encode("utf-8")
    return hashlib.sha256(content).hexdigest()


def _load_yaml_or_json(content: str, source: str) -> Dict[str, Any]:
    try:
        import yaml  # type: ignore
    except ImportError:
        yaml = None

    parsed: Any
    if yaml is not None:
        parsed = yaml.safe_load(content)
    else:
        try:
            parsed = json.loads(content)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "Missing dependency PyYAML and config is not JSON-compatible YAML. "
                f"Install pyyaml or use JSON-compatible YAML in {source}."
            ) from exc

    if parsed is None:
        return {}
    if not isinstance(parsed, dict):
        raise ValueError(f"Config must be a mapping/object: {source}")
    return parsed


def load_retraining_config(path: str) -> Dict[str, Any]:
    cfg_path = Path(path)
    if not cfg_path.exists():
        raise ValueError(f"Retraining config file not found: {cfg_path}")
    return _load_yaml_or_json(cfg_path.read_text(encoding="utf-8"), str(cfg_path))


def write_config_snapshot(
    *,
    run_dir: Path,
    config: Mapping[str, Any],
    config_source_path: Path,
    generated_at_utc: str,
) -> Dict[str, str]:
    run_dir.mkdir(parents=True, exist_ok=True)
    snapshot_hash = config_snapshot_hash(config)
    snapshot_payload = {
        "generated_at_utc": generated_at_utc,
        "config_source_path": str(config_source_path.resolve()),
        "config_snapshot_sha256": snapshot_hash,
        "config": dict(config),
    }
    snapshot_path = run_dir / "config_snapshot.json"
    snapshot_path.write_text(json.dumps(snapshot_payload, indent=2), encoding="utf-8")
    return {
        "path": str(snapshot_path.resolve()),
        "sha256": snapshot_hash,
    }


def _value_to_cli_args(key: str, value: Any) -> List[str]:
    cli_key = f"--{key.replace('_', '-')}"
    if isinstance(value, bool):
        return [cli_key] if value else []
    if value is None:
        return []
    if isinstance(value, Mapping):
        return [cli_key, _canonical_json(dict(value))]
    if isinstance(value, (list, tuple, set)):
        joined = ",".join(str(v) for v in value)
        return [cli_key, joined] if joined else []
    return [cli_key, str(value)]


def build_training_command(
    *,
    training_config: Mapping[str, Any],
    output_dir: Path,
    reports_dir: Path,
) -> List[str]:
    args = training_config.get("args", {})
    if args is None:
        args = {}
    if not isinstance(args, Mapping):
        raise ValueError("training.args must be a mapping/object")

    command = [
        sys.executable,
        str((PROJECT_DIR / "train_map1_model.py").resolve()),
        "--output-dir",
        str(output_dir.resolve()),
        "--reports-dir",
        str(reports_dir.resolve()),
    ]
    for key in sorted(args.keys()):
        if key in {"output_dir", "reports_dir"}:
            continue
        command.extend(_value_to_cli_args(str(key), args[key]))
    return command


def materialize_training_run_specs(training_config: Mapping[str, Any]) -> List[Dict[str, Any]]:
    base_args = training_config.get("args") or {}
    if not isinstance(base_args, Mapping):
        raise ValueError("training.args must be a mapping/object")
    base_env = training_config.get("env") or {}
    if not isinstance(base_env, Mapping):
        raise ValueError("training.env must be a mapping/object")

    raw_runs = training_config.get("runs")
    if raw_runs is None:
        return [
            {
                "name": "default",
                "args": dict(base_args),
                "env": {str(k): str(v) for k, v in base_env.items() if v is not None},
            }
        ]
    if not isinstance(raw_runs, list) or not raw_runs:
        raise ValueError("training.runs must be a non-empty list when provided")

    run_specs: List[Dict[str, Any]] = []
    seen_names: set[str] = set()
    for index, raw_run in enumerate(raw_runs, start=1):
        if not isinstance(raw_run, Mapping):
            raise ValueError("training.runs entries must be mappings/objects")
        name = _slugify_identifier(str(raw_run.get("name") or f"run_{index}"))
        if name in seen_names:
            raise ValueError(f"Duplicate training.runs name after normalization: {name}")
        seen_names.add(name)

        run_args = raw_run.get("args") or {}
        if not isinstance(run_args, Mapping):
            raise ValueError(f"training.runs.{name}.args must be a mapping/object")
        merged_args = dict(base_args)
        merged_args.update(dict(run_args))

        run_env = raw_run.get("env") or {}
        if not isinstance(run_env, Mapping):
            raise ValueError(f"training.runs.{name}.env must be a mapping/object")
        merged_env = {str(k): str(v) for k, v in base_env.items() if v is not None}
        merged_env.update({str(k): str(v) for k, v in run_env.items() if v is not None})

        run_specs.append({"name": name, "args": merged_args, "env": merged_env})
    return run_specs


def _is_experiment_matrix_enabled(config: Mapping[str, Any]) -> bool:
    matrix = config.get("experiment_matrix") or {}
    return isinstance(matrix, Mapping) and _parse_bool(matrix.get("enabled", False))


def _targets_from_run_specs(run_specs: Sequence[Mapping[str, Any]]) -> List[str]:
    targets: List[str] = []
    for run_spec in run_specs:
        args = run_spec.get("args") or {}
        if not isinstance(args, Mapping):
            continue
        targets.extend(_split_cli_tokens(args.get("targets")))
    return _dedupe_preserve_order(targets)


def _validate_no_retired_retraining_targets(targets: Sequence[str], *, context: str) -> None:
    retired = [target for target in targets if target in RETIRED_RETRAINING_TARGETS]
    if retired:
        raise ValueError(
            f"{context} includes retired retraining targets {retired}. "
            f"Active retraining targets must be {list(ACTIVE_RETRAINING_TARGETS)}."
        )
    unknown = [target for target in targets if target not in ACTIVE_RETRAINING_TARGETS]
    if unknown:
        raise ValueError(
            f"{context} includes unsupported retraining targets {unknown}. "
            f"Active retraining targets must be {list(ACTIVE_RETRAINING_TARGETS)}."
        )


def validate_active_retraining_config(config: Mapping[str, Any]) -> None:
    training_cfg = config.get("training") or {}
    if not isinstance(training_cfg, Mapping):
        raise ValueError("training must be a mapping/object")
    run_specs = materialize_training_run_specs(training_cfg)
    configured_targets = _targets_from_run_specs(run_specs)
    if not configured_targets:
        raise ValueError("Active retraining config must set training targets explicitly.")
    _validate_no_retired_retraining_targets(configured_targets, context="Active retraining config")

    gates = config.get("promotion_gates") or {}
    if isinstance(gates, Mapping):
        gate_targets = _dedupe_preserve_order(_split_cli_tokens(gates.get("targets")))
        if gate_targets:
            _validate_no_retired_retraining_targets(gate_targets, context="Promotion gates")

    if _is_experiment_matrix_enabled(config):
        return

    expected = list(ACTIVE_RETRAINING_TARGETS)
    if configured_targets != expected:
        raise ValueError(
            "Scheduled retraining config must contain exactly the active v2 targets "
            f"{expected}; found {configured_targets}."
        )

    for run_spec in run_specs:
        run_name = str(run_spec.get("name") or "default")
        args = run_spec.get("args") or {}
        run_targets = _split_cli_tokens(args.get("targets")) if isinstance(args, Mapping) else []
        if len(run_targets) != 1:
            raise ValueError(
                "Scheduled retraining must use one target per run. "
                f"Run {run_name!r} resolves targets {run_targets}."
            )


def apply_retraining_target_filter(config: Mapping[str, Any], target_selector: str) -> Dict[str, Any]:
    selector = str(target_selector or ALL_V2_TARGET_SELECTOR).strip()
    if selector == ALL_V2_TARGET_SELECTOR:
        return copy.deepcopy(dict(config))
    if selector not in ACTIVE_RETRAINING_TARGETS:
        raise ValueError(
            f"Unsupported retraining target selector {selector!r}; "
            f"expected {ALL_V2_TARGET_SELECTOR!r} or one of {list(ACTIVE_RETRAINING_TARGETS)}."
        )
    if _is_experiment_matrix_enabled(config):
        raise ValueError("Manual single-target filtering is not supported for experiment_matrix retraining configs.")

    filtered = copy.deepcopy(dict(config))
    training_cfg = filtered.get("training") or {}
    if not isinstance(training_cfg, Mapping):
        raise ValueError("training must be a mapping/object")
    raw_runs = training_cfg.get("runs")
    if not isinstance(raw_runs, list) or not raw_runs:
        raise ValueError("Manual single-target retraining requires training.runs with one target per run.")

    selected_runs: List[Dict[str, Any]] = []
    for raw_run in raw_runs:
        if not isinstance(raw_run, Mapping):
            continue
        run_args = raw_run.get("args") or {}
        run_targets = _split_cli_tokens(run_args.get("targets")) if isinstance(run_args, Mapping) else []
        if run_targets == [selector]:
            selected_runs.append(copy.deepcopy(dict(raw_run)))

    if len(selected_runs) != 1:
        raise ValueError(
            f"Manual single-target retraining expected exactly one run for {selector!r}; "
            f"found {len(selected_runs)}."
        )

    mutable_training = dict(training_cfg)
    mutable_training["runs"] = selected_runs
    filtered["training"] = mutable_training

    gates = filtered.get("promotion_gates")
    if isinstance(gates, Mapping):
        mutable_gates = dict(gates)
        mutable_gates["targets"] = [selector]
        filtered["promotion_gates"] = mutable_gates
    return filtered


def _normalize_optional_text(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def _validate_optional_utc_timestamp(value: Optional[str], *, field_name: str) -> Optional[str]:
    normalized = _normalize_optional_text(value)
    if normalized is None:
        return None
    try:
        parsed = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be an ISO-8601 UTC timestamp.") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise ValueError(f"{field_name} must include UTC timezone offset, for example 2026-05-18T04:00:00Z.")
    return _utc_iso(parsed.astimezone(timezone.utc))


def build_retraining_operation_metadata(
    *,
    target_selector: str,
    trigger_reason: str,
    backfill_window_start_utc: Optional[str],
    backfill_window_end_utc: Optional[str],
    map_pool_change_id: Optional[str],
    incident_id: Optional[str],
    operator_note: Optional[str],
) -> Dict[str, str]:
    selector = str(target_selector or ALL_V2_TARGET_SELECTOR).strip()
    if selector != ALL_V2_TARGET_SELECTOR and selector not in ACTIVE_RETRAINING_TARGETS:
        raise ValueError(f"Unsupported retraining target selector: {selector}")
    reason = str(trigger_reason or "scheduled").strip()
    if reason not in RETRAINING_TRIGGER_REASONS:
        raise ValueError(f"Unsupported retraining trigger reason: {reason}")

    start_utc = _validate_optional_utc_timestamp(
        backfill_window_start_utc,
        field_name="backfill_window_start_utc",
    )
    end_utc = _validate_optional_utc_timestamp(
        backfill_window_end_utc,
        field_name="backfill_window_end_utc",
    )
    if (start_utc is None) != (end_utc is None):
        raise ValueError("Manual backfills must provide both backfill window start and end UTC values.")
    if start_utc is not None and end_utc is not None:
        start_dt = datetime.fromisoformat(start_utc.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_utc.replace("Z", "+00:00"))
        if start_dt >= end_dt:
            raise ValueError("backfill_window_start_utc must be before backfill_window_end_utc.")

    metadata = {
        "retraining_target_selector": selector,
        "retraining_trigger_reason": reason,
    }
    optional_fields = {
        "backfill_window_start_utc": start_utc,
        "backfill_window_end_utc": end_utc,
        "map_pool_change_id": _normalize_optional_text(map_pool_change_id),
        "incident_id": _normalize_optional_text(incident_id),
        "operator_note": _normalize_optional_text(operator_note),
    }
    metadata.update({key: value for key, value in optional_fields.items() if value is not None})
    return metadata


def apply_retraining_operation_metadata(
    config: Mapping[str, Any],
    metadata: Mapping[str, str],
) -> Dict[str, Any]:
    updated = copy.deepcopy(dict(config))
    updated["operation"] = dict(metadata)

    training_cfg = updated.get("training") or {}
    if not isinstance(training_cfg, Mapping):
        raise ValueError("training must be a mapping/object")
    training_env = training_cfg.get("env") or {}
    if not isinstance(training_env, Mapping):
        raise ValueError("training.env must be a mapping/object")

    mutable_training = dict(training_cfg)
    mutable_env = {str(k): str(v) for k, v in training_env.items() if v is not None}
    mutable_env["MAP_MODEL_MLFLOW_RUN_TAGS_JSON"] = _merge_env_json_object(
        mutable_env,
        "MAP_MODEL_MLFLOW_RUN_TAGS_JSON",
        metadata,
    )
    mutable_training["env"] = mutable_env
    updated["training"] = mutable_training
    return updated


def build_training_command_plan(
    *,
    training_config: Mapping[str, Any],
    run_dir: Path,
) -> List[Dict[str, Any]]:
    run_specs = materialize_training_run_specs(training_config)
    multi_run = len(run_specs) > 1
    plan: List[Dict[str, Any]] = []
    for run_spec in run_specs:
        run_name = str(run_spec["name"])
        run_base_dir = run_dir / "training_runs" / run_name if multi_run else run_dir
        artifacts_dir = run_base_dir / "training_artifacts"
        reports_dir = run_base_dir / "training_reports"
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        reports_dir.mkdir(parents=True, exist_ok=True)
        command = build_training_command(
            training_config={"args": run_spec["args"], "env": run_spec["env"]},
            output_dir=artifacts_dir,
            reports_dir=reports_dir,
        )
        plan.append(
            {
                "name": run_name,
                "command": command,
                "env": dict(run_spec["env"]),
                "artifacts_dir": str(artifacts_dir.resolve()),
                "reports_dir": str(reports_dir.resolve()),
                "stdout_path": str((run_base_dir / "train_stdout.log").resolve()),
                "stderr_path": str((run_base_dir / "train_stderr.log").resolve()),
                "training_report_path": str((artifacts_dir / "training_report.json").resolve()),
            }
        )
    return plan
