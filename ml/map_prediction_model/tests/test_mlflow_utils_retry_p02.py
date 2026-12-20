"""P0.2 characterization tests: retry-with-backoff at the mlflow_utils
MlflowTracker MLflow client boundary, narrowed to transient-only
failures.

Same fail-then-succeed / permanent-failure pattern as
test_registry_loader_retry_p02.py, applied to MlflowTracker.__init__
(mlflow.start_run) and MlflowTracker.register_model (sklearn log_model,
mlflow.register_model, set_model_version_tag, transition_model_version_stage,
set_registered_model_alias) -- the flaky/permanent doubles now inject a
TRANSIENT failure (`_TransientMlflowError`, a `ConnectionError` subclass) so
retry-then-success and exhaust-then-raise still hold under the narrowed
`mlflow_utils.is_transient_mlflow_error` scope.

Separately, a DETERMINISTIC failure double
(`_DeterministicMlflowError`, carrying `.error_code = "RESOURCE_DOES_NOT_EXIST"`)
proves the narrowed scope: it fails on the first attempt, zero backoff.
"""

from __future__ import annotations

import importlib
import types
from pathlib import Path
from typing import Any, Dict, List
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import _retry
from mlflow_utils import MlflowTracker, load_mlflow_tracking_config


_MAP_MODEL_MLFLOW_ENV_KEYS = (
    "MAP_MODEL_MLFLOW_ENABLED",
    "MAP_MODEL_MLFLOW_TRACKING_URI",
    "MAP_MODEL_MLFLOW_REGISTRY_URI",
    "MAP_MODEL_MLFLOW_EXPERIMENT_NAME",
    "MAP_MODEL_MLFLOW_RUN_NAME_PREFIX",
)


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in _MAP_MODEL_MLFLOW_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep retry-backoff sleeps out of wall-clock test time (deterministic + fast)."""
    monkeypatch.setattr(_retry.time, "sleep", lambda _seconds: None)


class _TransientMlflowError(ConnectionError):
    """Stand-in for a transient MLflow tracking-server hiccup.

    Subclasses `ConnectionError` so `mlflow_utils.is_transient_mlflow_error`
    classifies it as retryable (network-level failure).
    """


class _DeterministicMlflowError(RuntimeError):
    """Stand-in for a deterministic/contract MLflow error (fails every attempt).

    Carries an `.error_code` attribute the way `mlflow.exceptions.MlflowException`
    does, set to a code NOT in `is_transient_mlflow_error`'s allowlist.
    """

    def __init__(self, message: str, error_code: str = "RESOURCE_DOES_NOT_EXIST") -> None:
        super().__init__(message)
        self.error_code = error_code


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


class _FlakyMlflowClient:
    def __init__(self, parent: "_FlakyMlflow") -> None:
        self._parent = parent

    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None:
        self._parent._maybe_fail("set_model_version_tag")
        self._parent.version_tags.append({"name": name, "version": version, "key": key, "value": value})

    def transition_model_version_stage(
        self, name: str, version: str, stage: str, archive_existing_versions: bool
    ) -> None:
        self._parent._maybe_fail("transition_model_version_stage")
        self._parent.stage_transitions.append(
            {"name": name, "version": version, "stage": stage, "archive_existing_versions": archive_existing_versions}
        )

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self._parent._maybe_fail("set_registered_model_alias")
        self._parent.alias_assignments.append({"name": name, "alias": alias, "version": version})


class _FlakyTrackingModule:
    def __init__(self, parent: "_FlakyMlflow") -> None:
        self._parent = parent

    def MlflowClient(self) -> _FlakyMlflowClient:
        return _FlakyMlflowClient(self._parent)


class _FlakySklearnModule:
    def __init__(self, parent: "_FlakyMlflow") -> None:
        self._parent = parent

    def log_model(self, sk_model: Any, artifact_path: str) -> None:
        self._parent._maybe_fail("log_model")
        self._parent.logged_models.append({"sk_model": sk_model, "artifact_path": artifact_path})


class _FlakyMlflow:
    def __init__(
        self,
        *,
        fail_counts: Dict[str, int] | None = None,
        permanent_failures: set[str] | None = None,
        deterministic_failures: set[str] | None = None,
    ) -> None:
        self._fail_counts = dict(fail_counts or {})
        self._permanent_failures = set(permanent_failures or set())
        self._deterministic_failures = set(deterministic_failures or set())
        self.call_counts: Dict[str, int] = {}

        self.tracking_uri: str = ""
        self.registry_uri: str = ""
        self.experiment_name: str = ""
        self.start_run_calls: List[Dict[str, Any]] = []
        self.end_run_calls: List[str] = []
        self.logged_models: List[Dict[str, Any]] = []
        self.register_model_calls: List[Dict[str, str]] = []
        self.version_tags: List[Dict[str, str]] = []
        self.stage_transitions: List[Dict[str, Any]] = []
        self.alias_assignments: List[Dict[str, str]] = []
        self.sklearn = _FlakySklearnModule(self)
        self.tracking = _FlakyTrackingModule(self)

    def _maybe_fail(self, method: str) -> None:
        self.call_counts[method] = self.call_counts.get(method, 0) + 1
        if method in self._deterministic_failures:
            raise _DeterministicMlflowError(f"{method} resource does not exist")
        if method in self._permanent_failures:
            raise _TransientMlflowError(f"{method} permanently unavailable")
        remaining = self._fail_counts.get(method, 0)
        if remaining > 0:
            self._fail_counts[method] = remaining - 1
            raise _TransientMlflowError(f"{method} transient failure")

    def set_tracking_uri(self, tracking_uri: str) -> None:
        self.tracking_uri = tracking_uri

    def set_registry_uri(self, registry_uri: str) -> None:
        self.registry_uri = registry_uri

    def set_experiment(self, experiment_name: str) -> None:
        self.experiment_name = experiment_name

    def start_run(self, run_name: str, tags: Dict[str, str]) -> Any:
        self._maybe_fail("start_run")
        self.start_run_calls.append({"run_name": run_name, "tags": tags})
        return types.SimpleNamespace(info=types.SimpleNamespace(run_id="run-123"))

    def end_run(self, status: str) -> None:
        self.end_run_calls.append(status)

    def register_model(self, model_uri: str, name: str) -> Any:
        self._maybe_fail("register_model")
        self.register_model_calls.append({"model_uri": model_uri, "name": name})
        return types.SimpleNamespace(version=7)


def _install_mlflow(monkeypatch: pytest.MonkeyPatch, dummy_mlflow: _FlakyMlflow) -> None:
    original_import_module = importlib.import_module

    def _fake_import(name: str, package: str | None = None) -> Any:
        if name == "mlflow":
            return dummy_mlflow
        return original_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)


# ---------------------------------------------------------------------------
# Boundary 1: MlflowTracker.__init__ -> mlflow.start_run
# ---------------------------------------------------------------------------


def test_tracker_init_flaky_start_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(fail_counts={"start_run": 2})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="flaky-run")

    assert tracker.run_id == "run-123"
    assert dummy_mlflow.call_counts["start_run"] == 3


def test_tracker_init_permanent_start_run_failure_raises_same_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(permanent_failures={"start_run"})
    _install_mlflow(monkeypatch, dummy_mlflow)

    with pytest.raises(_TransientMlflowError):
        MlflowTracker(config=cfg, run_name="always-fails")

    import mlflow_utils as mu

    assert dummy_mlflow.call_counts["start_run"] == mu._mlflow_tracker_retry_policy().max_attempts


def test_tracker_init_deterministic_start_run_fails_fast(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deterministic error (e.g. RESOURCE_DOES_NOT_EXIST) is NOT
    retried -- it fails on the very first attempt, with zero backoff sleeps."""
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(deterministic_failures={"start_run"})
    _install_mlflow(monkeypatch, dummy_mlflow)

    with pytest.raises(_DeterministicMlflowError):
        MlflowTracker(config=cfg, run_name="deterministic-fail")

    # Exactly ONE attempt -- no retry, no backoff -- for a deterministic error.
    assert dummy_mlflow.call_counts["start_run"] == 1


# ---------------------------------------------------------------------------
# Boundary 2: MlflowTracker.register_model -> sklearn.log_model /
# mlflow.register_model / client.set_model_version_tag /
# client.transition_model_version_stage / client.set_registered_model_alias
# ---------------------------------------------------------------------------


def test_tracker_register_model_flaky_log_model(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(fail_counts={"log_model": 2})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="test-run")
    result = tracker.register_model(
        model={"pipeline": "stub"},
        target="occurrence",
        artifact_path="registry_models/occurrence",
        registered_model_name=cfg.registered_models["occurrence"],
    )

    assert result["model_uri"] == "models:/occ_model/7"
    assert dummy_mlflow.call_counts["log_model"] == 3


def test_tracker_register_model_flaky_register_model(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(fail_counts={"register_model": 2})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="test-run")
    result = tracker.register_model(
        model={"pipeline": "stub"},
        target="occurrence",
        artifact_path="registry_models/occurrence",
        registered_model_name=cfg.registered_models["occurrence"],
    )

    assert result["model_uri"] == "models:/occ_model/7"
    assert dummy_mlflow.call_counts["register_model"] == 3


def test_tracker_register_model_flaky_set_model_version_tag(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(fail_counts={"set_model_version_tag": 2})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="test-run")
    tracker.register_model(
        model={"pipeline": "stub"},
        target="occurrence",
        artifact_path="registry_models/occurrence",
        registered_model_name=cfg.registered_models["occurrence"],
    )

    assert len(dummy_mlflow.version_tags) > 0
    assert dummy_mlflow.call_counts["set_model_version_tag"] >= 3


def test_tracker_register_model_flaky_transition_stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(fail_counts={"transition_model_version_stage": 2})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="test-run")
    tracker.register_model(
        model={"pipeline": "stub"},
        target="occurrence",
        artifact_path="registry_models/occurrence",
        registered_model_name=cfg.registered_models["occurrence"],
    )

    assert dummy_mlflow.stage_transitions[0]["stage"] == "Staging"
    assert dummy_mlflow.call_counts["transition_model_version_stage"] == 3


def test_tracker_register_model_flaky_set_registered_model_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(fail_counts={"set_registered_model_alias": 2})
    _install_mlflow(monkeypatch, dummy_mlflow)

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
    assert dummy_mlflow.call_counts["set_registered_model_alias"] == 3


def test_tracker_register_model_permanent_register_model_failure_raises_same_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(permanent_failures={"register_model"})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="test-run")

    with pytest.raises(_TransientMlflowError):
        tracker.register_model(
            model={"pipeline": "stub"},
            target="occurrence",
            artifact_path="registry_models/occurrence",
            registered_model_name=cfg.registered_models["occurrence"],
        )

    import mlflow_utils as mu

    assert dummy_mlflow.call_counts["register_model"] == mu._mlflow_tracker_retry_policy().max_attempts


def test_tracker_register_model_deterministic_register_model_fails_fast(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deterministic error at the register_model boundary (a
    non-idempotent write -- see the retry-site comment in mlflow_utils.py)
    is NOT retried -- it fails on the very first attempt, zero backoff."""
    cfg_path = _make_config_file(tmp_path)
    cfg = load_mlflow_tracking_config(str(cfg_path))
    dummy_mlflow = _FlakyMlflow(deterministic_failures={"register_model"})
    _install_mlflow(monkeypatch, dummy_mlflow)

    tracker = MlflowTracker(config=cfg, run_name="test-run")

    with pytest.raises(_DeterministicMlflowError):
        tracker.register_model(
            model={"pipeline": "stub"},
            target="occurrence",
            artifact_path="registry_models/occurrence",
            registered_model_name=cfg.registered_models["occurrence"],
        )

    # Exactly ONE attempt -- no retry, no backoff -- for a deterministic error.
    assert dummy_mlflow.call_counts["register_model"] == 1
