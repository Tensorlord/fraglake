from pathlib import Path
import os
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest

from desktop_app.config import DesktopConfigError, load_runtime_config
from desktop_app.presenter import AVAILABLE_MODES, DesktopFormInput, UserVisibleError, V2DesktopPresenter
import v2_inference_client as client_mod
from scripts.build_desktop_package import PackageBuildError, assert_no_joblib_artifacts


_DESKTOP_ENV_NAMES = (
    "CS_MAP_PREDICTOR_CONFIG",
    "CS_MAP_PREDICTOR_ENABLE_LOCAL_ARTIFACTS_DEBUG",
    "CS_MAP_PREDICTOR_SERVICE_URL",
    "MAP_MODEL_ARTIFACTS_DIR",
    "MAP_MODEL_INFERENCE_MODEL_SOURCE",
    "MAP_MODEL_INFER_DB_ROLE",
    "MAP_MODEL_INFER_DB_URL",
    "MAP_MODEL_MLFLOW_REGISTRY_URI",
    "MAP_MODEL_MLFLOW_TRACKING_URI",
    "MAP_MODEL_REGISTRY_STAGE",
)


@pytest.fixture(autouse=True)
def _restore_desktop_environment() -> None:
    original = {name: os.environ.get(name) for name in _DESKTOP_ENV_NAMES}
    yield
    for name, value in original.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


def _form(mode: str) -> DesktopFormInput:
    return DesktopFormInput(
        mode=mode,
        match_datetime="2026-03-01 18:00:00",
        best_of="3",
        match_format="Online",
        team_x_hltv_id="6665",
        team_y_hltv_id="4608",
        starting_team="team_x",
    )


def _metadata(target: client_mod.V2InferenceTarget) -> client_mod.ModelReferenceMetadata:
    return client_mod.ModelReferenceMetadata(
        target=target,
        model_source="mlflow_registry",
        registered_model_name=f"cs_map_prediction_{target.value}",
        resolved_version="42",
        requested_alias="champion",
        requested_version=None,
        current_stage="Production",
        model_uri=f"models:/cs_map_prediction_{target.value}/42",
        registry_stage="Production",
        prediction={"prediction_count": 2},
    )


def _response(target: client_mod.V2InferenceTarget) -> client_mod.V2PredictionResponse:
    if target == client_mod.V2InferenceTarget.LEFTOVER_V2:
        predictions = [
            client_mod.LeftoverPrediction(candidate_map="Ancient", probability=0.61, rank=1),
            client_mod.LeftoverPrediction(candidate_map="Mirage", probability=0.39, rank=2),
        ]
    else:
        predictions = [
            client_mod.TeamPickPrediction(team_role="team_x", candidate_map="Ancient", probability=0.58, rank=1),
            client_mod.TeamPickPrediction(team_role="team_y", candidate_map="Mirage", probability=0.55, rank=1),
        ]
    return client_mod.V2PredictionResponse(
        target=target,
        request=_form(target.value).__dict__,
        metadata=_metadata(target),
        predictions=predictions,
        invariants={"rank_tie_break": "candidate_map_ascending"},
    )


class _FakeClient:
    def __init__(self, _config) -> None:
        self.calls = []

    def predict(self, target, request, *, starting_team=None):
        self.calls.append((target, request, starting_team))
        return _response(target)

    def close(self) -> None:
        pass


class _FailingClient:
    def __init__(self, _config) -> None:
        pass

    def predict(self, target, request, *, starting_team=None):
        raise client_mod.V2InferenceServiceError(
            "model_registry_unavailable",
            "MLflow registry unavailable",
            status_code=503,
            details={"user_action": "Check MLflow availability and model aliases."},
        )

    def close(self) -> None:
        pass


def test_desktop_exposes_exactly_three_v2_modes() -> None:
    assert AVAILABLE_MODES == (
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    )
    selectable_text = " ".join(AVAILABLE_MODES).lower()
    for retired_term in ("legacy", "occurrence", "decider", "ordered_matrix"):
        assert retired_term not in selectable_text


def test_presenter_runs_successful_prediction_for_each_v2_mode() -> None:
    presenter = V2DesktopPresenter(client_factory=_FakeClient)

    for mode in AVAILABLE_MODES:
        view_model = presenter.predict(_form(mode))

        assert not isinstance(view_model, UserVisibleError)
        assert view_model.mode == mode
        assert view_model.metadata.model_source == "mlflow_registry"
        assert view_model.metadata.resolved_version == "42"
        assert view_model.rows[0].candidate_map == "Ancient"
        assert view_model.rows[0].probability_percent.endswith("%")


def test_presenter_maps_each_mode_to_matching_v2_client_target() -> None:
    calls = []

    class _RecordingClient:
        def __init__(self, _config) -> None:
            pass

        def predict(self, target, request, *, starting_team=None):
            calls.append((target, request, starting_team))
            return _response(target)

        def close(self) -> None:
            pass

    presenter = V2DesktopPresenter(client_factory=_RecordingClient)

    for mode in AVAILABLE_MODES:
        outcome = presenter.predict(_form(mode))
        assert not isinstance(outcome, UserVisibleError)

    assert [target.value for target, _request, _starting_team in calls] == list(AVAILABLE_MODES)
    assert [starting_team for _target, _request, starting_team in calls] == [None, "team_x", None]
    assert all(isinstance(request, client_mod.V2PredictionRequest) for _target, request, _starting_team in calls)


def test_ordered_mode_requires_starting_team() -> None:
    presenter = V2DesktopPresenter(client_factory=_FakeClient)
    form = DesktopFormInput(
        mode="team_pick_ordered_v2",
        match_datetime="2026-03-01 18:00:00",
        best_of="3",
        team_x_hltv_id="6665",
        team_y_hltv_id="4608",
        starting_team="",
    )

    outcome = presenter.predict(form)

    assert isinstance(outcome, UserVisibleError)
    assert "starting_team" in outcome.message
    assert "Traceback" not in outcome.formatted()


@pytest.mark.parametrize("mode", AVAILABLE_MODES)
def test_presenter_returns_actionable_error_without_stack_trace_for_each_v2_mode(mode: str) -> None:
    presenter = V2DesktopPresenter(client_factory=_FailingClient)

    outcome = presenter.predict(_form(mode))

    assert isinstance(outcome, UserVisibleError)
    assert outcome.code == "model_registry_unavailable"
    assert "MLflow registry unavailable" in outcome.message
    assert "Traceback" not in outcome.formatted()


def test_presenter_validates_match_and_team_context_before_prediction() -> None:
    presenter = V2DesktopPresenter(client_factory=_FakeClient)
    form = DesktopFormInput(
        mode="leftover_v2",
        match_datetime="not a datetime",
        best_of="2",
        team_x_hltv_id="4608",
        team_y_hltv_id="4608",
    )

    outcome = presenter.predict(form)

    assert isinstance(outcome, UserVisibleError)
    assert "match_datetime" in outcome.message
    assert "best_of" in outcome.message
    assert "team_y_hltv_id" in outcome.message


def test_desktop_window_runs_prediction_without_blocking_ui_thread(monkeypatch) -> None:
    monkeypatch.setenv("QT_QPA_PLATFORM", "offscreen")

    from PySide6.QtWidgets import QApplication

    from desktop_app.config import DesktopRuntimeConfig
    from desktop_app.main import MapPredictorWindow

    class _SlowPresenter:
        def predict(self, _form):
            time.sleep(0.25)
            return UserVisibleError("Slow result", "slow_done", code="slow_done")

    app = QApplication.instance() or QApplication([])
    window = MapPredictorWindow(
        presenter=_SlowPresenter(),
        runtime_config=DesktopRuntimeConfig(service_base_url="http://127.0.0.1:18080"),
    )
    try:
        started = time.perf_counter()
        window._run_prediction()
        elapsed = time.perf_counter() - started

        assert elapsed < 0.1
        assert not window.predict_button.isEnabled()

        deadline = time.perf_counter() + 5.0
        while time.perf_counter() < deadline and not window.predict_button.isEnabled():
            app.processEvents()
            time.sleep(0.01)

        assert window.predict_button.isEnabled()
        assert "slow_done" in window.error_label.text()
    finally:
        window.close()
        app.processEvents()


def test_desktop_source_contains_no_retired_targets_or_route_literals() -> None:
    desktop_dir = Path(__file__).resolve().parents[1] / "desktop_app"
    source_text = "\n".join(path.read_text(encoding="utf-8") for path in desktop_dir.glob("*.py"))
    lower_source = source_text.lower()

    assert '"/predict"' not in source_text
    assert "'/predict'" not in source_text
    assert '"/predict/ordered"' not in source_text
    assert "'/predict/ordered'" not in source_text
    for retired_term in ("legacy", "occurrence", "decider", "ordered_matrix"):
        assert retired_term not in lower_source


def test_runtime_config_loads_external_endpoints_and_env_overrides(tmp_path, monkeypatch) -> None:
    config_path = tmp_path / "desktop_app.config.json"
    config_path.write_text(
        """
{
  "service_base_url": "http://packaged-service:8080",
  "timeout_seconds": 7.5,
  "mlflow_tracking_uri": "http://mlflow-production:5000",
  "mlflow_registry_uri": "http://mlflow-registry:5000",
  "registry_stage": "Production",
  "database_url": "postgresql://db-prod/cs",
  "database_role": "map_prediction_inference"
    }
    """,
        encoding="utf-8",
    )
    for env_name in (
        "MAP_MODEL_MLFLOW_TRACKING_URI",
        "MAP_MODEL_MLFLOW_REGISTRY_URI",
        "MAP_MODEL_REGISTRY_STAGE",
        "MAP_MODEL_INFER_DB_URL",
        "MAP_MODEL_INFER_DB_ROLE",
    ):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("CS_MAP_PREDICTOR_SERVICE_URL", "http://override-service:8088")

    config = load_runtime_config(config_path=config_path, require_config=True)
    config.apply_environment()

    assert config.service_base_url == "http://override-service:8088"
    assert config.timeout_seconds == 7.5
    assert config.mlflow_tracking_uri == "http://mlflow-production:5000"
    assert config.mlflow_registry_uri == "http://mlflow-registry:5000"
    assert config.database_url == "postgresql://db-prod/cs"
    assert config.config_path == config_path.resolve()
    assert "MAP_MODEL_INFERENCE_MODEL_SOURCE" in os.environ
    assert os.environ["MAP_MODEL_INFERENCE_MODEL_SOURCE"] == "registry"


def test_missing_required_config_returns_first_run_error(monkeypatch) -> None:
    monkeypatch.delenv("CS_MAP_PREDICTOR_CONFIG", raising=False)
    monkeypatch.delenv("APPDATA", raising=False)
    monkeypatch.chdir(Path(__file__).resolve().parents[1])

    with pytest.raises(DesktopConfigError, match="Desktop app configuration was not found"):
        load_runtime_config(require_config=True)


def test_local_artifact_mode_requires_hidden_debug_gate(tmp_path, monkeypatch) -> None:
    config_path = tmp_path / "desktop_app.config.json"
    config_path.write_text(
        """
{
  "service_base_url": "http://packaged-service:8080",
  "allow_local_artifacts_debug": true,
  "local_artifacts_dir": "C:/debug-artifacts"
}
""",
        encoding="utf-8",
    )
    monkeypatch.delenv("CS_MAP_PREDICTOR_ENABLE_LOCAL_ARTIFACTS_DEBUG", raising=False)
    monkeypatch.delenv("MAP_MODEL_INFERENCE_MODEL_SOURCE", raising=False)

    config = load_runtime_config(config_path=config_path, require_config=True)
    config.apply_environment()

    assert os.environ["MAP_MODEL_INFERENCE_MODEL_SOURCE"] == "registry"
    monkeypatch.setenv("CS_MAP_PREDICTOR_ENABLE_LOCAL_ARTIFACTS_DEBUG", "1")
    config.apply_environment()
    assert os.environ["MAP_MODEL_INFERENCE_MODEL_SOURCE"] == "artifacts"


def test_package_artifact_scan_rejects_joblibs(tmp_path) -> None:
    package_dir = tmp_path / "CSMapPredictor"
    package_dir.mkdir()
    assert_no_joblib_artifacts(package_dir)

    artifact = package_dir / "map_model_team_pick_unordered_v2.joblib"
    artifact.write_bytes(b"debug model")
    with pytest.raises(PackageBuildError, match="contains joblib artifact"):
        assert_no_joblib_artifacts(package_dir)
