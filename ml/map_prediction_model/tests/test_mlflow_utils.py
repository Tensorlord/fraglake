from pathlib import Path
import importlib
import sys
import types
from typing import Any, Dict, List

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mlflow_utils import (
    MlflowTracker,
    is_transient_mlflow_error,
    package_version_tag_key,
    load_mlflow_tracking_config,
)


_MAP_MODEL_MLFLOW_ENV_KEYS = (
    "MAP_MODEL_MLFLOW_ENABLED",
    "MAP_MODEL_MLFLOW_TRACKING_URI",
    "MAP_MODEL_MLFLOW_REGISTRY_URI",
    "MAP_MODEL_MLFLOW_EXPERIMENT_NAME",
    "MAP_MODEL_MLFLOW_RUN_NAME_PREFIX",
    "MAP_MODEL_MLFLOW_REGISTERED_MODEL_OCCURRENCE",
    "MAP_MODEL_MLFLOW_REGISTERED_MODEL_DECIDER",
    "MAP_MODEL_MLFLOW_REGISTERED_MODEL_ORDERED_MATRIX",
    "MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_UNORDERED_V2",
    "MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_ORDERED_V2",
    "MAP_MODEL_MLFLOW_REGISTERED_MODEL_LEFTOVER_V2",
    "MAP_MODEL_MLFLOW_RUN_TAGS_JSON",
)


@pytest.fixture(autouse=True)
def _isolate_mlflow_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in _MAP_MODEL_MLFLOW_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


class _DummyMlflowClient:
    def __init__(self, parent: "_DummyMlflow") -> None:
        self._parent = parent

    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None:
        self._parent.version_tags.append(
            {"name": name, "version": version, "key": key, "value": value}
        )

    def transition_model_version_stage(
        self,
        name: str,
        version: str,
        stage: str,
        archive_existing_versions: bool,
    ) -> None:
        self._parent.stage_transitions.append(
            {
                "name": name,
                "version": version,
                "stage": stage,
                "archive_existing_versions": archive_existing_versions,
            }
        )

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self._parent.alias_assignments.append({"name": name, "alias": alias, "version": version})


class _DummyTrackingModule:
    def __init__(self, parent: "_DummyMlflow") -> None:
        self._parent = parent

    def MlflowClient(self) -> _DummyMlflowClient:
        return _DummyMlflowClient(self._parent)


class _DummySklearnModule:
    def __init__(self, parent: "_DummyMlflow") -> None:
        self._parent = parent

    def log_model(self, sk_model: Any, artifact_path: str) -> None:
        self._parent.logged_models.append(
            {"sk_model": sk_model, "artifact_path": artifact_path}
        )


class _DummyMlflow:
    def __init__(self) -> None:
        self.tracking_uri: str = ""
        self.registry_uri: str = ""
        self.experiment_name: str = ""
        self.start_run_calls: List[Dict[str, Any]] = []
        self.end_run_calls: List[str] = []
        self.logged_params: Dict[str, str] = {}
        self.logged_metrics: List[Dict[str, float]] = []
        self.logged_artifacts: List[Dict[str, Any]] = []
        self.logged_models: List[Dict[str, Any]] = []
        self.register_model_calls: List[Dict[str, str]] = []
        self.version_tags: List[Dict[str, str]] = []
        self.stage_transitions: List[Dict[str, Any]] = []
        self.alias_assignments: List[Dict[str, str]] = []
        self.sklearn = _DummySklearnModule(self)
        self.tracking = _DummyTrackingModule(self)

    def set_tracking_uri(self, tracking_uri: str) -> None:
        self.tracking_uri = tracking_uri

    def set_registry_uri(self, registry_uri: str) -> None:
        self.registry_uri = registry_uri

    def set_experiment(self, experiment_name: str) -> None:
        self.experiment_name = experiment_name

    def start_run(self, run_name: str, tags: Dict[str, str]) -> Any:
        self.start_run_calls.append({"run_name": run_name, "tags": tags})
        return types.SimpleNamespace(info=types.SimpleNamespace(run_id="run-123"))

    def end_run(self, status: str) -> None:
        self.end_run_calls.append(status)

    def set_tags(self, tags: Dict[str, str]) -> None:
        self.start_run_calls[-1]["tags"].update(tags)

    def log_param(self, key: str, value: str) -> None:
        self.logged_params[key] = value

    def log_params(self, params: Dict[str, str]) -> None:
        # MlflowTracker.log_params now batches via mlflow.log_params();
        # mirror log_param's recording so the assertions still see the same params.
        self.logged_params.update(params)

    def log_metrics(self, metrics: Dict[str, float]) -> None:
        self.logged_metrics.append(metrics)

    def log_artifact(self, local_path: str, artifact_path: str | None = None) -> None:
        self.logged_artifacts.append({"local_path": local_path, "artifact_path": artifact_path})

    def register_model(self, model_uri: str, name: str) -> Any:
        self.register_model_calls.append({"model_uri": model_uri, "name": name})
        return types.SimpleNamespace(version=7)


def _make_config_file(tmp_path: Path) -> Path:
    path = tmp_path / "mlflow.yaml"
    path.write_text(
        """
{
  "enabled": true,
  "tracking_uri": "sqlite:///./tmp/mlflow.db",
  "registry_uri": "sqlite:///./tmp/mlflow.db",
  "experiment_name": "exp",
  "run_name_prefix": "prefix",
  "registered_models": {
    "occurrence": "occ_model",
    "decider": "dec_model",
    "team_pick_unordered_v2": "team_pick_unordered_v2_model",
    "team_pick_ordered_v2": "team_pick_ordered_v2_model",
    "leftover_v2": "leftover_v2_model"
  },
  "post_registration": {
    "stage": "Staging",
    "aliases": {
      "team_pick_ordered_v2": "candidate"
    }
  },
  "run_tags": {
    "project": "cs"
  }
}
        """.strip(),
        encoding="utf-8",
    )
    return path


def _make_v2_config_file(tmp_path: Path) -> Path:
    path = tmp_path / "mlflow_v2.yaml"
    path.write_text(
        """
{
  "enabled": true,
  "tracking_uri": "sqlite:///./tmp/mlflow.db",
  "registry_uri": "sqlite:///./tmp/mlflow.db",
  "experiment_name": "exp",
  "run_name_prefix": "prefix",
  "registered_models": {
    "occurrence": "occ_model",
    "decider": "dec_model",
    "team_pick_unordered_v2": "team_pick_unordered_model",
    "team_pick_ordered_v2": "team_pick_ordered_model",
    "leftover_v2": "leftover_model"
  },
  "run_tags": {
    "project": "cs"
  }
}
        """.strip(),
        encoding="utf-8",
    )
    return path


def test_load_mlflow_tracking_config_applies_env_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_config_file(tmp_path)
    monkeypatch.setenv("MAP_MODEL_MLFLOW_ENABLED", "false")
    monkeypatch.setenv("MAP_MODEL_MLFLOW_EXPERIMENT_NAME", "override-exp")
    monkeypatch.setenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_DECIDER", "decider-v2")
    monkeypatch.setenv(
        "MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_ORDERED_V2",
        "team-pick-ordered-v2-override",
    )
    monkeypatch.setenv("MAP_MODEL_MLFLOW_RUN_TAGS_JSON", '{"env":"ci"}')

    cfg = load_mlflow_tracking_config(str(cfg_path))

    assert cfg.enabled is False
    assert cfg.experiment_name == "override-exp"
    assert cfg.registered_models["occurrence"] == "occ_model"
    assert cfg.registered_models["decider"] == "decider-v2"
    assert cfg.registered_models["ordered_matrix"] == "cs_map_prediction_ordered_matrix"
    assert cfg.registered_models["team_pick_unordered_v2"] == "team_pick_unordered_v2_model"
    assert cfg.registered_models["team_pick_ordered_v2"] == "team-pick-ordered-v2-override"
    assert cfg.registered_models["leftover_v2"] == "leftover_v2_model"
    assert cfg.post_registration_stage == "Staging"
    assert cfg.post_registration_aliases["team_pick_ordered_v2"] == "candidate"
    assert cfg.run_tags["project"] == "cs"
    assert cfg.run_tags["env"] == "ci"


def test_load_mlflow_tracking_config_preserves_v2_registered_models(tmp_path: Path) -> None:
    cfg_path = _make_v2_config_file(tmp_path)

    cfg = load_mlflow_tracking_config(str(cfg_path))

    assert cfg.registered_models["team_pick_unordered_v2"] == "team_pick_unordered_model"
    assert cfg.registered_models["team_pick_ordered_v2"] == "team_pick_ordered_model"
    assert cfg.registered_models["leftover_v2"] == "leftover_model"


def test_tracker_registered_model_name_for_target_supports_v2_targets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_v2_config_file(tmp_path)
    monkeypatch.setenv("MAP_MODEL_MLFLOW_ENABLED", "false")
    cfg = load_mlflow_tracking_config(str(cfg_path))

    tracker = MlflowTracker(config=cfg, run_name="disabled-v2")

    assert tracker.registered_model_name_for_target("team_pick_ordered_v2") == "team_pick_ordered_model"
    assert tracker.registered_model_name_for_target("leftover_v2") == "leftover_model"
def test_load_mlflow_tracking_config_rejects_registered_model_name_collisions(
    tmp_path: Path,
) -> None:
    cfg_path = tmp_path / "mlflow-collision.yaml"
    cfg_path.write_text(
        """
{
  "enabled": true,
  "tracking_uri": "sqlite:///./tmp/mlflow.db",
  "registry_uri": "sqlite:///./tmp/mlflow.db",
  "experiment_name": "exp",
  "run_name_prefix": "prefix",
  "registered_models": {
    "occurrence": "shared-model",
    "decider": "shared-model"
  }
}
        """.strip(),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Registered model names must be unique"):
        load_mlflow_tracking_config(str(cfg_path))


def test_tracker_logs_metrics_and_registers_models(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _DummyMlflow()

    original_import_module = importlib.import_module

    def _fake_import(name: str, package: str | None = None) -> Any:
        if name == "mlflow":
            return dummy_mlflow
        return original_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)

    tracker = MlflowTracker(config=cfg, run_name="test-run", run_tags={"owner": "agent3"})
    tracker.log_params({"models": ["logit", "rf"], "random_state": 42})
    tracker.log_metrics({"train": {"loss": 0.21, "valid": True, "ignored": None}}, prefix="occurrence.logit")

    artifact = tmp_path / "artifact.txt"
    artifact.write_text("ok", encoding="utf-8")
    tracker.log_artifact(str(artifact), artifact_path="reports")

    result = tracker.register_model(
        model={"pipeline": "stub"},
        target="occurrence",
        artifact_path="registry_models/occurrence",
        registered_model_name=cfg.registered_models["occurrence"],
        version_tags={"feature_contract_hash": "abc123"},
    )
    tracker.close(status="FINISHED")

    assert tracker.run_id == "run-123"
    assert dummy_mlflow.tracking_uri == "sqlite:///./tmp/mlflow.db"
    assert dummy_mlflow.experiment_name == "exp"
    assert dummy_mlflow.logged_params["models"] == "logit,rf"
    assert dummy_mlflow.logged_params["random_state"] == "42"
    assert dummy_mlflow.logged_metrics[0]["occurrence.logit.train.loss"] == 0.21
    assert dummy_mlflow.logged_metrics[0]["occurrence.logit.train.valid"] == 1.0
    assert dummy_mlflow.register_model_calls[0]["model_uri"] == "runs:/run-123/registry_models/occurrence"
    assert dummy_mlflow.register_model_calls[0]["name"] == "occ_model"
    assert dummy_mlflow.stage_transitions[0] == {
        "name": "occ_model",
        "version": "7",
        "stage": "Staging",
        "archive_existing_versions": False,
    }
    assert dummy_mlflow.end_run_calls == ["FINISHED"]
    assert result["model_uri"] == "models:/occ_model/7"
    assert result["run_id"] == "run-123"
    assert result["promotion_review"]["stage"] == "Staging"
    assert result["promotion_review"]["manual_promotion_required"] is True
    assert any(tag["key"] == "feature_contract_hash" for tag in dummy_mlflow.version_tags)
    assert any(tag["key"] == package_version_tag_key("scikit-learn") for tag in dummy_mlflow.version_tags)


def test_tracker_register_model_assigns_configured_review_alias(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _DummyMlflow()

    original_import_module = importlib.import_module

    def _fake_import(name: str, package: str | None = None) -> Any:
        if name == "mlflow":
            return dummy_mlflow
        return original_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)

    tracker = MlflowTracker(config=cfg, run_name="alias-run")
    result = tracker.register_model(
        model={"pipeline": "stub"},
        target="team_pick_ordered_v2",
        artifact_path="registry_models/team_pick_ordered_v2",
        registered_model_name=cfg.registered_models["team_pick_ordered_v2"],
    )

    assert dummy_mlflow.alias_assignments == [
        {"name": "team_pick_ordered_v2_model", "alias": "candidate", "version": "7"}
    ]
    assert result["promotion_review"]["alias"] == "candidate"


def test_tracker_is_noop_when_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = _make_config_file(tmp_path)
    monkeypatch.setenv("MAP_MODEL_MLFLOW_ENABLED", "false")
    cfg = load_mlflow_tracking_config(str(cfg_path))

    tracker = MlflowTracker(config=cfg, run_name="disabled")
    tracker.log_params({"x": 1})
    tracker.log_metrics({"a": 1.0})
    tracker.close(status="FAILED")

    assert tracker.enabled is False
    assert tracker.run_id is None


def test_tracker_register_model_uses_name_for_mlflow3_style_api(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _DummyMlflow()
    logged: List[Dict[str, Any]] = []

    class _DummySklearnModuleMlflow3:
        def log_model(self, sk_model: Any, name: str) -> None:
            logged.append({"sk_model": sk_model, "name": name})

    dummy_mlflow.sklearn = _DummySklearnModuleMlflow3()
    original_import_module = importlib.import_module

    def _fake_import(name: str, package: str | None = None) -> Any:
        if name == "mlflow":
            return dummy_mlflow
        return original_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)

    tracker = MlflowTracker(config=cfg, run_name="test-run-mlflow3")
    result = tracker.register_model(
        model={"pipeline": "stub"},
        target="occurrence",
        artifact_path="registry_models/occurrence",
        registered_model_name=cfg.registered_models["occurrence"],
    )
    tracker.close(status="FINISHED")

    assert logged[0]["name"] == "registry_models_occurrence"
    assert dummy_mlflow.register_model_calls[0]["model_uri"] == "runs:/run-123/registry_models_occurrence"
    assert result["source_model_uri"] == "runs:/run-123/registry_models_occurrence"


# ---------------------------------------------------------------------------
# is_transient_mlflow_error: direct classification unit tests
# (review follow-up). `.error_code` is documented as always being the `str`
# enum NAME for any real `MlflowException`/`RestException` (mlflow's own
# `__init__` normalizes int/other forms to that string via
# `ErrorCode.Name(...)`), so the classifier only ever matches the `str`
# form and treats anything else as non-retryable -- fail-safe, never a
# crash. These pin down that documented contract at the unit level.
# ---------------------------------------------------------------------------


class _ErrorCodeExc(RuntimeError):
    """Minimal exception double exposing an arbitrary `.error_code` value.

    Unlike `mlflow.exceptions.MlflowException`, this does NOT normalize
    `error_code` -- it is used to probe `is_transient_mlflow_error`'s
    handling of forms other than the `str` enum name mlflow itself always
    produces.
    """

    def __init__(self, error_code: Any) -> None:
        super().__init__("error-code-probe")
        self.error_code = error_code


def test_is_transient_mlflow_error_true_for_known_transient_str_code() -> None:
    assert is_transient_mlflow_error(_ErrorCodeExc("TEMPORARILY_UNAVAILABLE")) is True


def test_is_transient_mlflow_error_false_for_known_deterministic_str_code() -> None:
    assert is_transient_mlflow_error(_ErrorCodeExc("RESOURCE_DOES_NOT_EXIST")) is False


def test_is_transient_mlflow_error_false_for_unrecognized_str_code() -> None:
    assert is_transient_mlflow_error(_ErrorCodeExc("SOME_FUTURE_CODE_NOT_IN_ALLOWLIST")) is False


def test_is_transient_mlflow_error_false_for_int_error_code_even_if_numerically_transient() -> None:
    """A non-str `.error_code` (e.g. an int enum value) is never classified
    as transient, even if it would numerically correspond to a transient
    code -- the classifier does not attempt to interpret it. This is the
    documented fail-safe: no crash, just non-retryable."""
    import mlflow.protos.databricks_pb2 as databricks_pb2

    transient_int_code = databricks_pb2.ErrorCode.Value("TEMPORARILY_UNAVAILABLE")
    assert isinstance(transient_int_code, int)
    assert is_transient_mlflow_error(_ErrorCodeExc(transient_int_code)) is False


def test_is_transient_mlflow_error_false_for_missing_error_code_attribute() -> None:
    assert is_transient_mlflow_error(RuntimeError("plain error, no .error_code")) is False


def test_is_transient_mlflow_error_true_for_connection_error() -> None:
    assert is_transient_mlflow_error(ConnectionError("network blip")) is True


def test_is_transient_mlflow_error_real_mlflow_exception_error_code_is_always_str() -> None:
    """Ground the module-level comment's claim: mlflow's own
    `MlflowException.__init__` normalizes any `error_code` it is
    constructed with (including an int enum value) to the `str` enum name,
    so this classifier's `isinstance(error_code, str)` guard is not a
    limitation in practice -- real mlflow exceptions never expose a
    non-str `.error_code`."""
    from mlflow.exceptions import MlflowException
    import mlflow.protos.databricks_pb2 as databricks_pb2

    transient_int_code = databricks_pb2.ErrorCode.Value("TEMPORARILY_UNAVAILABLE")
    exc = MlflowException("service busy", error_code=transient_int_code)

    assert isinstance(exc.error_code, str)
    assert exc.error_code == "TEMPORARILY_UNAVAILABLE"
    assert is_transient_mlflow_error(exc) is True
