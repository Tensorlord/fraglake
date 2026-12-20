import json
import os
from pathlib import Path
import time
from types import SimpleNamespace
import sys
import uuid

import numpy as np
import pytest
from sklearn.linear_model import LogisticRegression

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mlflow_utils import MlflowTracker, load_mlflow_tracking_config
import predict_match_maps as pmm
import registry_loader as rl


class _DummyModelVersion:
    def __init__(self, name: str, version: str, stage: str, run_id: str, tags=None) -> None:
        self.name = name
        self.version = str(version)
        self.current_stage = stage
        self.run_id = run_id
        self.tags = dict(tags or {})


class _DummyClient:
    def __init__(
        self,
        versions_by_model: dict[str, list[_DummyModelVersion]],
        aliases_by_model: dict[str, dict[str, str]] | None = None,
    ) -> None:
        self._versions_by_model = versions_by_model
        self._aliases_by_model = aliases_by_model or {}

    def _versions(self, name: str) -> list[_DummyModelVersion]:
        if name not in self._versions_by_model:
            raise KeyError(name)
        return self._versions_by_model[name]

    def get_latest_versions(self, name: str, stages: list[str]):
        candidates = [v for v in self._versions(name) if v.current_stage in set(stages)]
        return sorted(candidates, key=lambda row: int(row.version), reverse=True)

    def get_model_version(self, name: str, version: str):
        for row in self._versions(name):
            if str(row.version) == str(version):
                return row
        raise KeyError(f"{name}:{version}")

    def get_model_version_by_alias(self, name: str, alias: str):
        version = self._aliases_by_model.get(name, {}).get(alias)
        if version is None:
            raise KeyError(f"{name}@{alias}")
        return self.get_model_version(name, version)

    def set_registered_model_alias(self, name: str, alias: str, version: str):
        self.get_model_version(name, version)
        self._aliases_by_model.setdefault(name, {})[str(alias)] = str(version)

    def search_model_versions(self, filter_string: str):
        name = filter_string.split("='", 1)[1].rstrip("'")
        return list(self._versions(name))

    def transition_model_version_stage(self, name: str, version: str, stage: str, archive_existing_versions: bool):
        if stage == "Production" and archive_existing_versions:
            for row in self._versions(name):
                if row.current_stage == "Production" and str(row.version) != str(version):
                    row.current_stage = "Archived"
        target = self.get_model_version(name, version)
        target.current_stage = stage

    def set_model_version_tag(self, name: str, version: str, key: str, value: str):
        target = self.get_model_version(name, version)
        target.tags[str(key)] = str(value)


class _DummySklearn:
    def __init__(self) -> None:
        self.loaded_uris: list[str] = []

    def load_model(self, model_uri: str):
        self.loaded_uris.append(model_uri)
        return {"uri": model_uri}


class _DummyMlflow:
    def __init__(self, client: _DummyClient, sklearn_module: _DummySklearn) -> None:
        self._client = client
        self.sklearn = sklearn_module
        self.tracking = SimpleNamespace(MlflowClient=lambda **_kwargs: client)
        self.tracking_uri = ""
        self.registry_uri = ""

    def set_tracking_uri(self, uri: str) -> None:
        self.tracking_uri = uri

    def set_registry_uri(self, uri: str) -> None:
        self.registry_uri = uri


def _runtime_package_tags(**overrides: str) -> dict[str, str]:
    versions = rl.collect_runtime_package_versions()
    tags = {rl.package_version_tag_key(package): version for package, version in versions.items()}
    tags.update(overrides)
    return tags


def _patch_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        rl,
        "load_mlflow_tracking_config",
        lambda _path: SimpleNamespace(
            tracking_uri="sqlite:///tmp/tracking.db",
            registry_uri="sqlite:///tmp/tracking.db",
            registered_models={
                "occurrence": "occ_model",
                "decider": "dec_model",
                "team_pick_unordered_v2": "team_pick_unordered_v2_model",
                "team_pick_ordered_v2": "team_pick_ordered_v2_model",
                "leftover_v2": "leftover_v2_model",
            },
        ),
    )


def _passing_v2_gate_summary(
    *,
    target: str = "leftover_v2",
    model_name: str = "leftover_v2_model",
    candidate_version: str = "12",
    previous_version: str = "10",
) -> dict:
    return {
        "target": target,
        "candidate_registered_model_name": model_name,
        "candidate_registered_model_version": candidate_version,
        "candidate_model_uri": f"models:/{model_name}/{candidate_version}",
        "candidate_run_id": f"run-{candidate_version}",
        "previous_registered_model_version": previous_version,
        "gate_decision": "go",
        "recommendation": "manual_promotion_review_required",
        "failed_reasons": [],
        "gate_status": {
            "data_quality": True,
            "rolling_backtest": True,
            "primary_metric": True,
            "calibration": True,
            "slice": True,
            "slices": True,
            "registry_reference": True,
        },
    }


def test_checked_in_mlflow_config_maps_all_v2_targets() -> None:
    config_path = Path(__file__).resolve().parents[1] / "config" / "mlflow.yaml"
    cfg = load_mlflow_tracking_config(str(config_path))

    assert {target: cfg.registered_models.get(target) for target in rl.V2_TARGETS} == {
        "team_pick_unordered_v2": "cs_map_prediction_team_pick_unordered_v2",
        "team_pick_ordered_v2": "cs_map_prediction_team_pick_ordered_v2",
        "leftover_v2": "cs_map_prediction_leftover_v2",
    }


def test_resolve_model_references_from_stage_and_pin(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "occ_model": [
                _DummyModelVersion("occ_model", "4", "Production", "run-4"),
                _DummyModelVersion("occ_model", "3", "Staging", "run-3", tags={"preprocessing_contract_hash": "h-occ"}),
            ],
            "dec_model": [
                _DummyModelVersion("dec_model", "7", "Staging", "run-7", tags={"preprocessing_contract_hash": "h-dec"}),
            ],
            "team_pick_unordered_v2_model": [
                _DummyModelVersion(
                    "team_pick_unordered_v2_model",
                    "5",
                    "Staging",
                    "run-5",
                    tags={"preprocessing_contract_hash": "h-tpu"},
                ),
            ],
            "team_pick_ordered_v2_model": [
                _DummyModelVersion(
                    "team_pick_ordered_v2_model",
                    "6",
                    "Staging",
                    "run-6",
                    tags={"preprocessing_contract_hash": "h-tpo"},
                ),
            ],
            "leftover_v2_model": [
                _DummyModelVersion("leftover_v2_model", "2", "Staging", "run-2", tags={"preprocessing_contract_hash": "h-left"}),
            ],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    refs = rl.resolve_model_references(
        mlflow_config_path="unused.yaml",
        stage="Staging",
        version_pins={"occurrence": "3"},
    )

    assert refs["occurrence"].resolved_version == "3"
    assert refs["occurrence"].model_uri == "models:/occ_model/3"
    assert refs["decider"].resolved_version == "7"
    assert refs["team_pick_unordered_v2"].resolved_version == "5"
    assert refs["team_pick_ordered_v2"].resolved_version == "6"
    assert refs["leftover_v2"].resolved_version == "2"


def test_load_models_from_registry_loads_sklearn_uris(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "10", "Production", "run-10", tags={"preprocessing_contract_hash": "occ"})],
            "dec_model": [_DummyModelVersion("dec_model", "11", "Production", "run-11", tags={"preprocessing_contract_hash": "dec"})],
            "team_pick_unordered_v2_model": [
                _DummyModelVersion(
                    "team_pick_unordered_v2_model",
                    "12",
                    "Production",
                    "run-12",
                    tags=_runtime_package_tags(),
                )
            ],
            "team_pick_ordered_v2_model": [
                _DummyModelVersion(
                    "team_pick_ordered_v2_model",
                    "13",
                    "Production",
                    "run-13",
                    tags=_runtime_package_tags(),
                )
            ],
            "leftover_v2_model": [
                _DummyModelVersion("leftover_v2_model", "14", "Production", "run-14", tags=_runtime_package_tags())
            ],
        }
    )
    sklearn = _DummySklearn()
    mlflow = _DummyMlflow(client=client, sklearn_module=sklearn)
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    models, refs = rl.load_models_from_registry(mlflow_config_path="unused.yaml", stage="Production")

    assert models["occurrence"]["uri"] == "models:/occ_model/10"
    assert models["decider"]["uri"] == "models:/dec_model/11"
    assert models["team_pick_unordered_v2"]["uri"] == "models:/team_pick_unordered_v2_model/12"
    assert models["team_pick_ordered_v2"]["uri"] == "models:/team_pick_ordered_v2_model/13"
    assert models["leftover_v2"]["uri"] == "models:/leftover_v2_model/14"
    assert refs["occurrence"].resolved_version == "10"
    assert refs["decider"].resolved_version == "11"
    assert refs["team_pick_unordered_v2"].resolved_version == "12"
    assert refs["team_pick_ordered_v2"].resolved_version == "13"
    assert refs["leftover_v2"].resolved_version == "14"
    assert sorted(sklearn.loaded_uris) == [
        "models:/dec_model/11",
        "models:/leftover_v2_model/14",
        "models:/occ_model/10",
        "models:/team_pick_ordered_v2_model/13",
        "models:/team_pick_unordered_v2_model/12",
    ]


def test_resolve_model_references_supports_ordered_target_selection(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        rl,
        "load_mlflow_tracking_config",
        lambda _path: SimpleNamespace(
            tracking_uri="sqlite:///tmp/tracking.db",
            registry_uri="sqlite:///tmp/tracking.db",
            registered_models={
                "occurrence": "occ_model",
                "decider": "dec_model",
                "ordered_matrix": "ordered_model",
            },
        ),
    )
    client = _DummyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "10", "Production", "run-10")],
            "dec_model": [_DummyModelVersion("dec_model", "11", "Production", "run-11")],
            "ordered_model": [_DummyModelVersion("ordered_model", "4", "Production", "run-4")],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    refs = rl.resolve_model_references(
        mlflow_config_path="unused.yaml",
        stage="Production",
        targets=("ordered_matrix",),
        version_pins={"ordered_matrix": "4"},
    )

    assert list(refs.keys()) == ["ordered_matrix"]
    assert refs["ordered_matrix"].registered_model_name == "ordered_model"
    assert refs["ordered_matrix"].resolved_version == "4"


def test_resolve_model_references_supports_v2_target_selection(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        rl,
        "load_mlflow_tracking_config",
        lambda _path: SimpleNamespace(
            tracking_uri="sqlite:///tmp/tracking.db",
            registry_uri="sqlite:///tmp/tracking.db",
            registered_models={
                "occurrence": "occ_model",
                "decider": "dec_model",
                "team_pick_unordered_v2": "team_pick_unordered_model",
                "team_pick_ordered_v2": "team_pick_ordered_model",
                "leftover_v2": "leftover_model",
            },
        ),
    )
    client = _DummyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "10", "Production", "run-10")],
            "dec_model": [_DummyModelVersion("dec_model", "11", "Production", "run-11")],
            "team_pick_unordered_model": [
                _DummyModelVersion("team_pick_unordered_model", "21", "Production", "run-21")
            ],
            "team_pick_ordered_model": [
                _DummyModelVersion("team_pick_ordered_model", "22", "Production", "run-22")
            ],
            "leftover_model": [_DummyModelVersion("leftover_model", "23", "Production", "run-23")],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    refs = rl.resolve_model_references(
        mlflow_config_path="unused.yaml",
        stage="Production",
        targets=("team_pick_ordered_v2", "leftover_v2"),
        version_pins={"leftover_v2": "23"},
    )

    assert list(refs.keys()) == ["team_pick_ordered_v2", "leftover_v2"]
    assert refs["team_pick_ordered_v2"].registered_model_name == "team_pick_ordered_model"
    assert refs["team_pick_ordered_v2"].resolved_version == "22"
    assert refs["leftover_v2"].registered_model_name == "leftover_model"
    assert refs["leftover_v2"].resolved_version == "23"


def test_load_models_from_registry_loads_v2_target_uris(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        rl,
        "load_mlflow_tracking_config",
        lambda _path: SimpleNamespace(
            tracking_uri="sqlite:///tmp/tracking.db",
            registry_uri="sqlite:///tmp/tracking.db",
            registered_models={
                "occurrence": "occ_model",
                "decider": "dec_model",
                "team_pick_unordered_v2": "team_pick_unordered_model",
                "leftover_v2": "leftover_model",
            },
        ),
    )
    client = _DummyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "10", "Production", "run-10")],
            "dec_model": [_DummyModelVersion("dec_model", "11", "Production", "run-11")],
            "team_pick_unordered_model": [
                _DummyModelVersion(
                    "team_pick_unordered_model",
                    "31",
                    "Production",
                    "run-31",
                    tags=_runtime_package_tags(),
                )
            ],
            "leftover_model": [
                _DummyModelVersion("leftover_model", "32", "Production", "run-32", tags=_runtime_package_tags())
            ],
        }
    )
    sklearn = _DummySklearn()
    mlflow = _DummyMlflow(client=client, sklearn_module=sklearn)
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    models, refs = rl.load_models_from_registry(
        mlflow_config_path="unused.yaml",
        stage="Production",
        targets=("team_pick_unordered_v2", "leftover_v2"),
    )

    assert models["team_pick_unordered_v2"]["uri"] == "models:/team_pick_unordered_model/31"
    assert models["leftover_v2"]["uri"] == "models:/leftover_model/32"
    assert refs["team_pick_unordered_v2"].resolved_version == "31"
    assert refs["leftover_v2"].resolved_version == "32"
    assert sorted(sklearn.loaded_uris) == [
        "models:/leftover_model/32",
        "models:/team_pick_unordered_model/31",
    ]


def test_load_models_from_registry_fails_for_v2_target_missing_package_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "leftover_v2_model": [_DummyModelVersion("leftover_v2_model", "32", "Production", "run-32")],
        }
    )
    sklearn = _DummySklearn()
    mlflow = _DummyMlflow(client=client, sklearn_module=sklearn)
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    with pytest.raises(rl.RegistryLoadError, match="missing package version tag\\(s\\).*leftover_v2"):
        rl.load_models_from_registry(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("leftover_v2",),
        )

    assert sklearn.loaded_uris == []


def test_load_models_from_registry_fails_for_v2_target_incompatible_sklearn_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "leftover_v2_model": [
                _DummyModelVersion(
                    "leftover_v2_model",
                    "32",
                    "Production",
                    "run-32",
                    tags=_runtime_package_tags(package_version_scikit_learn="1.8.0"),
                )
            ],
        }
    )
    sklearn = _DummySklearn()
    mlflow = _DummyMlflow(client=client, sklearn_module=sklearn)
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    with pytest.raises(rl.RegistryLoadError, match="scikit-learn artifact=1\\.8\\.0 runtime="):
        rl.load_models_from_registry(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("leftover_v2",),
        )

    assert sklearn.loaded_uris == []


def test_resolve_model_references_fails_when_requested_target_missing_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "10", "Production", "run-10")],
            "dec_model": [_DummyModelVersion("dec_model", "11", "Production", "run-11")],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    with pytest.raises(rl.RegistryLoadError, match="registered_models.ordered_matrix"):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("ordered_matrix",),
        )


@pytest.mark.parametrize(
    "target",
    (
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    ),
)
def test_resolve_model_references_fails_when_requested_v2_target_missing_mapping(
    monkeypatch: pytest.MonkeyPatch,
    target: str,
) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "10", "Production", "run-10")],
            "dec_model": [_DummyModelVersion("dec_model", "11", "Production", "run-11")],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    with pytest.raises(rl.RegistryLoadError, match=rf"registered_models\.{target}"):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=(target,),
        )


def test_resolve_model_references_rejects_stale_v2_version_pin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "leftover_v2_model": [
                _DummyModelVersion("leftover_v2_model", "17", "Archived", "run-17"),
            ],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    with pytest.raises(
        rl.RegistryReferencePolicyError,
        match="Stale MLflow registry version pin.*leftover_v2.*MAP_MODEL_REGISTRY_VERSION_LEFTOVER_V2",
    ):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("leftover_v2",),
            version_pins={"leftover_v2": "17"},
        )


def test_resolve_model_references_rejects_stale_v2_alias_pin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _DummyClient(
        {
            "team_pick_ordered_v2_model": [
                _DummyModelVersion("team_pick_ordered_v2_model", "21", "Production", "run-21"),
                _DummyModelVersion("team_pick_ordered_v2_model", "22", "Staging", "run-22"),
            ],
        },
        aliases_by_model={"team_pick_ordered_v2_model": {"candidate": "21"}},
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    with pytest.raises(
        rl.RegistryReferencePolicyError,
        match="alias 'candidate' resolves to version '21'.*version pin requests '22'",
    ):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("team_pick_ordered_v2",),
            version_pins={"team_pick_ordered_v2": "22"},
            alias_pins={"team_pick_ordered_v2": "candidate"},
        )


def test_promote_model_transitions_and_tags(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "8", "Production", "run-8")
    candidate = _DummyModelVersion(
        "occ_model",
        "9",
        "Staging",
        "run-9",
        tags={"preprocessing_contract_hash": "h", "feature_contract_hash": "f"},
    )
    client = _DummyClient(
        {
            "occ_model": [current_prod, candidate],
            "dec_model": [_DummyModelVersion("dec_model", "4", "Production", "run-4")],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    actions = rl.promote_model(
        mlflow_config_path="unused.yaml",
        target="occurrence",
        version="9",
        actor="operator",
        reason="release gate passed",
    )

    assert len(actions) == 1
    assert candidate.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert candidate.tags["last_transition_action"] == "promote"
    assert current_prod.tags["demoted_reason"] == "Promoted version 9"


def test_promote_model_uses_latest_from_stage_when_version_unspecified(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("leftover_v2_model", "10", "Production", "run-10")
    older_candidate = _DummyModelVersion("leftover_v2_model", "11", "Staging", "run-11")
    latest_candidate = _DummyModelVersion("leftover_v2_model", "12", "Staging", "run-12")
    client = _DummyClient(
        {
            "leftover_v2_model": [current_prod, older_candidate, latest_candidate],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    actions = rl.promote_model(
        mlflow_config_path="unused.yaml",
        target="leftover_v2",
        actor="operator",
        reason="release gate passed",
    )

    assert len(actions) == 1
    assert actions[0]["target"] == "leftover_v2"
    assert actions[0]["version"] == "12"
    assert latest_candidate.current_stage == "Production"
    assert older_candidate.current_stage == "Staging"
    assert current_prod.current_stage == "Archived"
    assert latest_candidate.tags["last_transition_action"] == "promote"
    assert current_prod.tags["demoted_reason"] == "Promoted version 12"


def test_promote_v2_model_requires_v2_target_and_passing_gate_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("leftover_v2_model", "10", "Production", "run-10")
    candidate = _DummyModelVersion("leftover_v2_model", "12", "Staging", "run-12")
    client = _DummyClient({"leftover_v2_model": [current_prod, candidate]})
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    actions = rl.promote_v2_model(
        mlflow_config_path="unused.yaml",
        target="leftover_v2",
        candidate_version="12",
        previous_version="10",
        gate_summary=_passing_v2_gate_summary(),
        approver_note="release review ticket approved",
        actor="operator",
        production_alias="production",
    )

    assert len(actions) == 1
    assert actions[0]["target"] == "leftover_v2"
    assert candidate.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert client.get_model_version_by_alias("leftover_v2_model", "production").version == "12"
    assert candidate.tags["last_transition_action"] == "promote_v2"
    assert candidate.tags["promotion_previous_version"] == "10"
    assert candidate.tags["promoted_approver_note"] == "release review ticket approved"
    assert current_prod.tags["demoted_reason"] == "Promoted v2 version 12"


@pytest.mark.parametrize("target", ["occurrence", "decider", "ordered_matrix"])
def test_promote_v2_model_rejects_retired_model_families(
    monkeypatch: pytest.MonkeyPatch,
    target: str,
) -> None:
    _patch_config(monkeypatch)

    with pytest.raises(rl.RegistryTransitionError, match="V2 manual promotion only supports"):
        rl.promote_v2_model(
            mlflow_config_path="unused.yaml",
            target=target,
            candidate_version="12",
            previous_version="10",
            gate_summary=_passing_v2_gate_summary(),
            approver_note="release review ticket approved",
            actor="operator",
            dry_run=True,
        )


def test_promote_v2_model_rejects_failed_calibration_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    gate_summary = _passing_v2_gate_summary()
    gate_summary["gate_decision"] = "no_go"
    gate_summary["recommendation"] = "do_not_promote"
    gate_summary["failed_reasons"] = ["calibration_ece_gate_failed"]
    gate_summary["gate_status"]["calibration"] = False

    with pytest.raises(rl.RegistryTransitionError, match="gate_decision='no_go'"):
        rl.promote_v2_model(
            mlflow_config_path="unused.yaml",
            target="leftover_v2",
            candidate_version="12",
            previous_version="10",
            gate_summary=gate_summary,
            approver_note="release review ticket approved",
            actor="operator",
            dry_run=True,
        )


def test_promote_v2_model_requires_candidate_previous_gate_summary_and_approver_note(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)

    with pytest.raises(rl.RegistryTransitionError, match="candidate_version is required"):
        rl.promote_v2_model(
            mlflow_config_path="unused.yaml",
            target="leftover_v2",
            candidate_version="",
            previous_version="10",
            gate_summary=_passing_v2_gate_summary(),
            approver_note="release review ticket approved",
            dry_run=True,
        )
    with pytest.raises(rl.RegistryTransitionError, match="previous_version is required"):
        rl.promote_v2_model(
            mlflow_config_path="unused.yaml",
            target="leftover_v2",
            candidate_version="12",
            previous_version="",
            gate_summary=_passing_v2_gate_summary(),
            approver_note="release review ticket approved",
            dry_run=True,
        )
    with pytest.raises(rl.RegistryTransitionError, match="gate_summary is required"):
        rl.promote_v2_model(
            mlflow_config_path="unused.yaml",
            target="leftover_v2",
            candidate_version="12",
            previous_version="10",
            gate_summary={},
            approver_note="release review ticket approved",
            dry_run=True,
        )
    with pytest.raises(rl.RegistryTransitionError, match="approver_note is required"):
        rl.promote_v2_model(
            mlflow_config_path="unused.yaml",
            target="leftover_v2",
            candidate_version="12",
            previous_version="10",
            gate_summary=_passing_v2_gate_summary(),
            approver_note="",
            dry_run=True,
        )


def test_rollback_v2_model_restores_previous_version_and_alias_from_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("leftover_v2_model", "12", "Production", "run-12")
    previous = _DummyModelVersion("leftover_v2_model", "10", "Archived", "run-10")
    client = _DummyClient(
        {"leftover_v2_model": [current_prod, previous]},
        aliases_by_model={"leftover_v2_model": {"production": "12"}},
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    actions = rl.rollback_v2_model(
        mlflow_config_path="unused.yaml",
        target="leftover_v2",
        current_version="12",
        restore_version="10",
        approver_note="rollback approved in incident log",
        actor="operator",
        production_alias="production",
    )

    assert len(actions) == 1
    assert previous.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert client.get_model_version_by_alias("leftover_v2_model", "production").version == "10"
    assert previous.tags["last_transition_action"] == "rollback_v2"
    assert previous.tags["rollback_from_version"] == "12"
    assert current_prod.tags["rollback_replaced_by_version"] == "10"


def test_rollback_model_uses_previous_version_when_unspecified(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "12", "Production", "run-12")
    previous = _DummyModelVersion("occ_model", "11", "Archived", "run-11")
    oldest = _DummyModelVersion("occ_model", "10", "Archived", "run-10")
    client = _DummyClient(
        {
            "occ_model": [current_prod, previous, oldest],
            "dec_model": [_DummyModelVersion("dec_model", "5", "Production", "run-5")],
        }
    )
    mlflow = _DummyMlflow(client=client, sklearn_module=_DummySklearn())
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)

    actions = rl.rollback_model(
        mlflow_config_path="unused.yaml",
        target="occurrence",
        actor="operator",
        reason="online metric degradation",
    )

    assert len(actions) == 1
    assert previous.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert previous.tags["last_transition_action"] == "rollback"
    assert current_prod.tags["rollback_replaced_by_version"] == "11"


def _is_remote_mlflow_e2e_enabled() -> bool:
    return str(os.getenv("MAP_MODEL_MLFLOW_E2E_ENABLED", "")).strip().lower() in {"1", "true", "yes", "on"}


def _wait_for_model_version_ready(client, model_name: str, version: str, timeout_seconds: int = 90) -> None:
    deadline = time.time() + timeout_seconds
    latest_status = "unknown"
    while time.time() < deadline:
        model_version = client.get_model_version(name=model_name, version=version)
        latest_status = str(getattr(model_version, "status", "")).upper()
        if not latest_status or "READY" in latest_status:
            return
        if "FAILED_REGISTRATION" in latest_status:
            raise AssertionError(
                f"Model version registration failed for {model_name} v{version}: status={latest_status}"
            )
        time.sleep(1.0)
    raise AssertionError(
        f"Timed out waiting for model version readiness for {model_name} v{version}: status={latest_status}"
    )


def test_remote_mlflow_e2e_register_promote_and_registry_load_for_inference_contracts(tmp_path: Path) -> None:
    if not _is_remote_mlflow_e2e_enabled():
        pytest.skip("Remote MLflow E2E gate disabled. Set MAP_MODEL_MLFLOW_E2E_ENABLED=1 to run.")

    tracking_uri = str(os.getenv("MAP_MODEL_MLFLOW_TRACKING_URI", "")).strip()
    registry_uri = str(os.getenv("MAP_MODEL_MLFLOW_REGISTRY_URI", "")).strip() or tracking_uri
    if not tracking_uri:
        pytest.skip("MAP_MODEL_MLFLOW_TRACKING_URI must be set for remote MLflow E2E.")

    try:
        import mlflow
    except ImportError:
        pytest.skip("mlflow package not installed in test runtime.")

    unique_suffix = uuid.uuid4().hex[:12]
    feature_contract_hash = f"feature-e2e-{unique_suffix}"
    preprocessing_contract_hash = f"preprocess-e2e-{unique_suffix}"

    mlflow_cfg_payload = {
        "enabled": True,
        "tracking_uri": tracking_uri,
        "registry_uri": registry_uri,
        "experiment_name": f"cs_map_prediction_ci_e2e_{unique_suffix}",
        "run_name_prefix": "map_prediction_ci_e2e",
        "registered_models": {
            "occurrence": f"cs_map_prediction_occurrence_ci_e2e_{unique_suffix}",
            "decider": f"cs_map_prediction_decider_ci_e2e_{unique_suffix}",
        },
        "run_tags": {
            "suite": "ci-e2e-registry-flow",
        },
    }
    mlflow_cfg_path = tmp_path / "mlflow_ci_e2e.yaml"
    mlflow_cfg_path.write_text(json.dumps(mlflow_cfg_payload, indent=2), encoding="utf-8")
    mlflow_cfg = load_mlflow_tracking_config(str(mlflow_cfg_path))

    feature_matrix = np.asarray(
        [
            [0.0, 0.0],
            [0.0, 1.0],
            [1.0, 0.0],
            [1.0, 1.0],
        ],
        dtype=float,
    )
    labels = np.asarray([0, 0, 1, 1], dtype=int)
    occurrence_model = LogisticRegression(solver="liblinear", random_state=0).fit(feature_matrix, labels)
    decider_model = LogisticRegression(solver="liblinear", random_state=1).fit(feature_matrix, labels)

    tracker = MlflowTracker(
        config=mlflow_cfg,
        run_name=f"{mlflow_cfg.run_name_prefix}_{unique_suffix}",
        run_tags={"gate": "remote_registry_e2e"},
    )
    try:
        occurrence_registration = tracker.register_model(
            model=occurrence_model,
            target="occurrence",
            artifact_path="registry_models/occurrence",
            registered_model_name=mlflow_cfg.registered_models["occurrence"],
            version_tags={
                "feature_contract_hash": feature_contract_hash,
                "preprocessing_contract_hash": preprocessing_contract_hash,
            },
        )
        decider_registration = tracker.register_model(
            model=decider_model,
            target="decider",
            artifact_path="registry_models/decider",
            registered_model_name=mlflow_cfg.registered_models["decider"],
            version_tags={
                "feature_contract_hash": feature_contract_hash,
                "preprocessing_contract_hash": preprocessing_contract_hash,
            },
        )
    finally:
        tracker.close(status="FINISHED")

    client = mlflow.tracking.MlflowClient(
        tracking_uri=mlflow_cfg.tracking_uri,
        registry_uri=mlflow_cfg.registry_uri,
    )
    _wait_for_model_version_ready(
        client,
        mlflow_cfg.registered_models["occurrence"],
        occurrence_registration["registered_model_version"],
    )
    _wait_for_model_version_ready(
        client,
        mlflow_cfg.registered_models["decider"],
        decider_registration["registered_model_version"],
    )

    rl.promote_model(
        mlflow_config_path=str(mlflow_cfg_path),
        target="occurrence",
        from_stage="None",
        to_stage="Production",
        version=occurrence_registration["registered_model_version"],
        actor="ci-e2e",
        reason="remote e2e gate validation",
    )
    rl.promote_model(
        mlflow_config_path=str(mlflow_cfg_path),
        target="decider",
        from_stage="None",
        to_stage="Production",
        version=decider_registration["registered_model_version"],
        actor="ci-e2e",
        reason="remote e2e gate validation",
    )

    # Load exactly the targets this test registered: without `targets` the loader resolves
    # every target in registry_loader.TARGETS (the v2 targets too), which this registry lacks.
    models, refs = rl.load_models_from_registry(
        mlflow_config_path=str(mlflow_cfg_path),
        stage="Production",
        targets=("occurrence", "decider"),
    )

    assert refs["occurrence"].resolved_version == occurrence_registration["registered_model_version"]
    assert refs["decider"].resolved_version == decider_registration["registered_model_version"]
    assert refs["occurrence"].current_stage == "Production"
    assert refs["decider"].current_stage == "Production"

    for target in ("occurrence", "decider"):
        assert refs[target].tags["feature_contract_hash"] == feature_contract_hash
        assert refs[target].tags["preprocessing_contract_hash"] == preprocessing_contract_hash
        pmm._validate_registry_model_contract_tags(
            target=target,
            model_uri=refs[target].model_uri,
            tags=refs[target].tags,
            expected_preprocessing_hash=preprocessing_contract_hash,
            expected_feature_contract_hash=feature_contract_hash,
        )
        assert hasattr(models[target], "predict_proba")
