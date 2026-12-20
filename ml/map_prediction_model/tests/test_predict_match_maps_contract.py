import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import predict_match_maps as pmm
import preprocessing as pp


def _valid_request() -> dict:
    return {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": 6665,
        "team_y_hltv_id": 4608,
    }


def _valid_ordered_request() -> dict:
    return {
        **_valid_request(),
        "starting_team": "team_x",
    }


def _clear_db_secret_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for env_name in (
        "MAP_MODEL_INFER_DB_URL",
        "MAP_MODEL_INFER_DB_ROLE",
        "MAP_MODEL_INFER_DB_SECRET_PROVIDER",
        "MAP_MODEL_INFER_DB_URL_SECRET_ENV",
        "MAP_MODEL_INFER_DB_URL_SECRET_FILE",
        "MAP_MODEL_DATABASE_URL",
        "DATABASE_URL",
        "MAP_MODEL_ALLOW_LEGACY_DB_ENV",
    ):
        monkeypatch.delenv(env_name, raising=False)


def test_validate_request_payload_accepts_valid_input() -> None:
    payload = {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": "3",
        "match_format": "Online",
        "team_x_hltv_id": "6665",
        "team_y_hltv_id": "4608",
    }

    validated = pmm.validate_request_payload(payload)

    assert validated["best_of"] == 3
    assert validated["team_x_hltv_id"] == 6665
    assert validated["team_y_hltv_id"] == 4608


def test_validate_request_payload_accepts_missing_match_format() -> None:
    payload = _valid_request()
    payload.pop("match_format")

    validated = pmm.validate_request_payload(payload)

    assert validated["best_of"] == 3
    assert "match_format" not in validated


def test_validate_ordered_request_payload_accepts_valid_input() -> None:
    validated = pmm.validate_ordered_request_payload(
        {
            "match_datetime": "2026-03-01 18:00:00",
            "best_of": "3",
            "match_format": "Online",
            "team_x_hltv_id": "6665",
            "team_y_hltv_id": "4608",
            "starting_team": "TEAM_X",
        }
    )

    assert validated["best_of"] == 3
    assert validated["starting_team"] == "team_x"


@pytest.mark.parametrize(
    ("starting_team", "expected_hltv_id"),
    [
        ("team_x", 6665),
        ("team_y", 4608),
    ],
)
def test_resolve_starting_team_hltv_id_maps_selected_team(starting_team: str, expected_hltv_id: int) -> None:
    resolved = pmm._resolve_starting_team_hltv_id(
        {
            "starting_team": starting_team,
            "team_x_hltv_id": 6665,
            "team_y_hltv_id": 4608,
        }
    )
    assert resolved == expected_hltv_id


def test_resolve_starting_team_hltv_id_rejects_invalid_team() -> None:
    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm._resolve_starting_team_hltv_id(
            {
                "starting_team": "coin_flip",
                "team_x_hltv_id": 6665,
                "team_y_hltv_id": 4608,
            }
        )

    assert exc.value.code == "invalid_input"
    assert exc.value.field == "starting_team"


def test_normalize_probability_within_groups_zero_sum_slot_falls_back_to_uniform() -> None:
    normalized = pmm.normalize_probability_within_groups(
        raw_prob=[0.0, 0.0, 2.0, 1.0],
        groups=[1, 1, 2, 2],
    )

    assert normalized.tolist() == pytest.approx([0.5, 0.5, 2.0 / 3.0, 1.0 / 3.0], abs=1e-12)
    assert (normalized[0] + normalized[1]) == pytest.approx(1.0, abs=1e-12)
    assert (normalized[2] + normalized[3]) == pytest.approx(1.0, abs=1e-12)


def test_parse_args_defaults_to_strict_mode_and_ignores_legacy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_db_secret_env(monkeypatch)
    monkeypatch.setenv("MAP_MODEL_DATABASE_URL", "postgresql://legacy_user:pass@localhost:5432/db")
    monkeypatch.setenv("DATABASE_URL", "postgresql://legacy_user:pass@localhost:5432/db")
    monkeypatch.setattr(sys, "argv", ["predict_match_maps.py"])

    args = pmm.parse_args()

    assert args.db_url is None
    assert args.allow_legacy_db_env is False
    assert args.model_source == "registry"
    assert args.registry_fallback_to_artifacts is False


@pytest.mark.parametrize(
    ("mode", "expected_family"),
    [
        ("legacy", "legacy"),
        ("ordered", pmm.ORDERED_TARGET),
    ],
)
def test_cli_retired_modes_emit_explicit_error_before_prediction_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    mode: str,
    expected_family: str,
) -> None:
    # run_legacy_prediction/run_ordered_prediction no longer exist (an earlier change deleted
    # them as runtime-dead code) -- ensure_inference_mode_not_retired() rejects these
    # modes before run_prediction() would ever dispatch to a prediction implementation,
    # so there is nothing left to monkeypatch; this test now just pins the CLI-level
    # rejection contract below.
    monkeypatch.setattr(sys, "argv", ["predict_match_maps.py", "--inference-mode", mode])

    with pytest.raises(SystemExit) as exc:
        pmm.main()

    assert exc.value.code == 2
    stderr_payload = json.loads(capsys.readouterr().err)
    error = stderr_payload["error"]
    assert error["code"] == "model_family_retired"
    assert error["field"] == "inference_mode"
    assert expected_family == error["details"]["retired_family"]
    assert pmm.TEAM_PICK_UNORDERED_V2_TARGET in error["details"]["replacement"]["cli_modes"]
    assert pmm.TEAM_PICK_ORDERED_V2_TARGET in error["details"]["replacement"]["cli_modes"]
    assert pmm.LEFTOVER_V2_TARGET in error["details"]["replacement"]["cli_modes"]
    assert "compatibility window" in error["details"]["compatibility_window_note"]


def test_resolve_registry_version_pins_includes_ordered_target() -> None:
    pins = pmm.resolve_registry_version_pins(
        SimpleNamespace(
            registry_version_occurrence="12",
            registry_version_decider="7",
            registry_version_ordered_matrix="4",
            registry_version_team_pick_unordered_v2="13",
            registry_version_team_pick_ordered_v2="14",
            registry_version_leftover_v2="15",
        )
    )

    assert pins == {
        "occurrence": "12",
        "decider": "7",
        "ordered_matrix": "4",
        "team_pick_unordered_v2": "13",
        "team_pick_ordered_v2": "14",
        "leftover_v2": "15",
    }


def test_resolve_registry_alias_pins_includes_v2_targets() -> None:
    pins = pmm.resolve_registry_alias_pins(
        SimpleNamespace(
            registry_alias_occurrence="prod",
            registry_alias_decider="prod",
            registry_alias_ordered_matrix="prod",
            registry_alias_team_pick_unordered_v2="candidate-unordered",
            registry_alias_team_pick_ordered_v2="candidate-ordered",
            registry_alias_leftover_v2="candidate-leftover",
        )
    )

    assert pins == {
        "occurrence": "prod",
        "decider": "prod",
        "ordered_matrix": "prod",
        "team_pick_unordered_v2": "candidate-unordered",
        "team_pick_ordered_v2": "candidate-ordered",
        "leftover_v2": "candidate-leftover",
    }


def test_check_registry_readiness_uses_ordered_target_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict = {}

    def _fake_resolve_model_references(**kwargs):
        captured["targets"] = kwargs["targets"]
        return {
            "ordered_matrix": SimpleNamespace(
                registered_model_name="ordered_model",
                resolved_version="4",
                current_stage="Production",
                model_uri="models:/ordered_model/4",
            ),
        }

    monkeypatch.setattr(pmm, "resolve_model_references", _fake_resolve_model_references)

    refs = pmm.check_registry_readiness(
        SimpleNamespace(
            inference_mode="ordered",
            mlflow_config="unused.yaml",
            registry_stage="Production",
            registry_version_occurrence=None,
            registry_version_decider=None,
            registry_version_ordered_matrix="4",
        )
    )

    assert captured["targets"] == ("ordered_matrix",)
    assert refs["ordered_matrix"]["resolved_version"] == "4"


@pytest.mark.parametrize(
    ("mode", "expected_targets"),
    [
        ("team_pick_unordered_v2", ("team_pick_unordered_v2",)),
        ("team_pick_ordered_v2", ("team_pick_ordered_v2",)),
        ("leftover_v2", ("leftover_v2",)),
    ],
)
def test_check_registry_readiness_uses_v2_target_scope(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    expected_targets: tuple[str, ...],
) -> None:
    captured: dict = {}

    def _fake_resolve_model_references(**kwargs):
        captured["targets"] = kwargs["targets"]
        target = expected_targets[0]
        return {
            target: SimpleNamespace(
                registered_model_name=f"{target}_model",
                resolved_version="9",
                current_stage="Production",
                model_uri=f"models:/{target}/9",
            )
        }

    monkeypatch.setattr(pmm, "resolve_model_references", _fake_resolve_model_references)

    refs = pmm.check_registry_readiness(
        SimpleNamespace(
            inference_mode=mode,
            mlflow_config="unused.yaml",
            registry_stage="Production",
            registry_version_occurrence=None,
            registry_version_decider=None,
            registry_version_ordered_matrix=None,
            registry_version_team_pick_unordered_v2=None,
            registry_version_team_pick_ordered_v2=None,
            registry_version_leftover_v2=None,
        )
    )

    assert captured["targets"] == expected_targets
    assert refs[expected_targets[0]]["resolved_version"] == "9"


def test_check_registry_readiness_forwards_v2_alias_pin(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict = {}

    def _fake_resolve_model_references(**kwargs):
        captured["targets"] = kwargs["targets"]
        captured["alias_pins"] = kwargs["alias_pins"]
        return {
            "leftover_v2": SimpleNamespace(
                registered_model_name="leftover_v2_model",
                resolved_version="15",
                current_stage="Production",
                model_uri="models:/leftover_v2_model/15",
            )
        }

    monkeypatch.setattr(pmm, "resolve_model_references", _fake_resolve_model_references)

    refs = pmm.check_registry_readiness(
        SimpleNamespace(
            inference_mode="leftover_v2",
            mlflow_config="unused.yaml",
            registry_stage="Production",
            registry_version_occurrence=None,
            registry_version_decider=None,
            registry_version_ordered_matrix=None,
            registry_version_team_pick_unordered_v2=None,
            registry_version_team_pick_ordered_v2=None,
            registry_version_leftover_v2=None,
            registry_alias_leftover_v2="candidate-leftover",
        )
    )

    assert captured["targets"] == ("leftover_v2",)
    assert captured["alias_pins"] == {"leftover_v2": "candidate-leftover"}
    assert refs["leftover_v2"]["resolved_version"] == "15"


def test_validate_request_payload_rejects_invalid_best_of() -> None:
    payload = _valid_request()
    payload["best_of"] = 7

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_request_payload(payload)

    assert exc.value.code == "invalid_input"
    assert exc.value.field == "best_of"


def test_validate_ordered_request_payload_rejects_missing_starting_team() -> None:
    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_ordered_request_payload(_valid_request())

    assert exc.value.code == "invalid_input"
    assert exc.value.field == "starting_team"


def test_validate_team_pick_unordered_request_payload_accepts_bo1_for_not_applicable_handling() -> None:
    payload = _valid_request()
    payload["best_of"] = 1

    validated = pmm.validate_team_pick_request_payload(payload, require_starting_team=False)

    assert validated["best_of"] == 1


def test_validate_team_pick_ordered_request_payload_requires_starting_team() -> None:
    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_team_pick_request_payload(_valid_request(), require_starting_team=True)

    assert exc.value.code == "invalid_input"
    assert exc.value.field == "starting_team"


def test_validate_team_pick_ordered_request_payload_accepts_bo1_for_not_applicable_handling() -> None:
    payload = _valid_ordered_request()
    payload["best_of"] = 1

    validated = pmm.validate_team_pick_request_payload(payload, require_starting_team=True)

    assert validated["best_of"] == 1


@pytest.mark.parametrize("require_starting_team", [False, True])
def test_validate_team_pick_request_payload_rejects_non_integer_team_ids(require_starting_team: bool) -> None:
    payload = _valid_ordered_request() if require_starting_team else _valid_request()
    payload["team_x_hltv_id"] = "not-an-int"

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_team_pick_request_payload(payload, require_starting_team=require_starting_team)

    assert exc.value.code == "invalid_input"
    assert exc.value.field == "team_x_hltv_id"


def test_validate_leftover_v2_args_does_not_require_starting_team(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pmm, "_validate_base_args", lambda _args: None)
    args = SimpleNamespace(starting_team=None, **_valid_request())

    validated = pmm.validate_leftover_v2_args(args)

    assert validated["best_of"] == 3


def test_validate_leftover_v2_args_rejects_non_integer_best_of(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pmm, "_validate_base_args", lambda _args: None)
    args = SimpleNamespace(starting_team=None, **_valid_request())
    args.best_of = "bo3"

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_leftover_v2_args(args)

    assert exc.value.code == "invalid_input"
    assert exc.value.field == "best_of"


def test_fetch_v2_scoring_features_leftover_does_not_require_starting_team(monkeypatch: pytest.MonkeyPatch) -> None:
    args = SimpleNamespace(
        db_url="postgresql://example",
        db_connect_timeout_seconds=1,
        db_statement_timeout_ms=1000,
        db_max_attempts=1,
        db_retry_backoff_seconds=0.0,
        match_datetime="2026-03-01 18:00:00",
        best_of=3,
        match_format="Online",
        team_x_hltv_id=6665,
        team_y_hltv_id=4608,
        starting_team=None,
    )

    monkeypatch.setattr(
        pmm,
        "_resolve_starting_team_hltv_id",
        lambda _payload: (_ for _ in ()).throw(AssertionError("starting_team should not be resolved")),
    )
    monkeypatch.setattr(pmm, "validate_dataframe_against_schema", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(pmm, "_maybe_set_statement_timeout", lambda *_args, **_kwargs: None)

    captured = {}

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    class _Engine:
        def connect(self):
            return _Conn()

        def dispose(self):
            return None

    monkeypatch.setattr(pmm, "create_engine", lambda *_args, **_kwargs: _Engine())
    monkeypatch.setattr(pmm, "text", lambda value: value)

    def _fake_read_sql(sql, conn, params=None):
        captured["sql"] = sql
        captured["params"] = dict(params or {})
        return pd.DataFrame({"candidate_map": ["ancient"]})

    monkeypatch.setattr(pmm.pd, "read_sql", _fake_read_sql)

    df = pmm.fetch_v2_scoring_features(args, scoring_schema=[], target=pmm.LEFTOVER_V2_TARGET)

    assert list(df["candidate_map"]) == ["ancient"]
    assert "starting_team_hltv_id" not in captured["params"]
    assert "f_leftover_v2_scoring_features" in captured["sql"]


def test_validate_team_pick_response_payload_accepts_not_applicable_unordered_response() -> None:
    payload = {
        "request": {k: v for k, v in _valid_request().items() if k != "match_format"} | {"best_of": 1},
        "status": "not_applicable",
        "detail": {
            "reason": pmm.TEAM_PICK_NOT_APPLICABLE_REASON,
            "best_of": 1,
            "supported_best_of_values": [3, 5],
        },
    }

    pmm.validate_team_pick_response_payload(
        payload,
        require_starting_team=False,
        require_probability_sums=False,
    )


def test_run_team_pick_unordered_v2_prediction_returns_not_applicable_for_bo1(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pmm, "_validate_base_args", lambda _args: None)
    args = SimpleNamespace(inference_mode="team_pick_unordered_v2", starting_team=None, **_valid_request())
    args.best_of = 1

    request_payload, prediction_df, response_payload = pmm.run_team_pick_unordered_v2_prediction(args)

    assert request_payload["best_of"] == 1
    assert prediction_df.empty
    assert response_payload["status"] == "not_applicable"


def test_run_team_pick_ordered_v2_prediction_returns_not_applicable_for_bo1(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pmm, "_validate_base_args", lambda _args: None)
    args = SimpleNamespace(inference_mode="team_pick_ordered_v2", **_valid_ordered_request())
    args.best_of = 1

    request_payload, prediction_df, response_payload = pmm.run_team_pick_ordered_v2_prediction(args)

    assert request_payload["best_of"] == 1
    assert prediction_df.empty
    assert response_payload["status"] == "not_applicable"


def test_expected_active_maps_returns_none_when_not_present() -> None:
    report = {"targets": {"ordered_matrix": {}}}
    assert pmm.expected_active_maps(report, "ordered_matrix") is None


def _ordered_model_with_candidate_domain(domain: list[str]) -> SimpleNamespace:
    onehot = SimpleNamespace(categories_=[domain])
    cat_transformer = SimpleNamespace(named_steps={"onehot": onehot})
    preprocessor = SimpleNamespace(transformers_=[("cat", cat_transformer, ["candidate_map"])])
    return SimpleNamespace(named_steps={"pre": preprocessor})


def test_expected_active_map_pool_preserves_order_and_normalizes() -> None:
    report = {
        "targets": {
            "ordered_matrix": {
                "ordered_active_map_filter": {
                    "pool": {
                        "active_maps": [" Mirage ", "Nuke", "mirage", "Ancient"],
                    }
                }
            }
        }
    }

    assert pmm.expected_active_map_pool(report, "ordered_matrix") == ["mirage", "nuke", "ancient"]


def test_filter_scoring_frame_by_active_maps_rejects_inactive_maps() -> None:
    report = {
        "targets": {
            "ordered_matrix": {
                "ordered_active_map_filter": {
                    "pool": {
                        "active_maps": ["ancient", "inferno", "mirage"],
                    }
                }
            }
        }
    }
    df = pd.DataFrame(
        {
            "order_slot": [1, 1, 1, 1],
            "candidate_map": ["ancient", "inferno", "cache", "cobblestone"],
        }
    )

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.filter_scoring_frame_by_active_maps(df, report=report, target="ordered_matrix")

    assert exc.value.code == "inactive_candidate_map_detected"
    assert sorted(exc.value.details["unexpected_candidate_maps"]) == ["cache", "cobblestone"]


def test_filter_scoring_frame_by_active_maps_returns_frame_when_pool_matches() -> None:
    report = {
        "targets": {
            "ordered_matrix": {
                "ordered_active_map_filter": {
                    "pool": {
                        "active_maps": ["mirage", "nuke"],
                    }
                }
            }
        }
    }
    df = pd.DataFrame(
        {
            "order_slot": [1, 1],
            "candidate_map": ["mirage", "nuke"],
        }
    )

    out = pmm.filter_scoring_frame_by_active_maps(df, report=report, target="ordered_matrix")
    assert out.equals(df)


def test_filter_scoring_frame_by_active_maps_skips_missing_pool_for_v2_target() -> None:
    report = {"targets": {"leftover_v2": {"best_model": "rf"}}}
    df = pd.DataFrame({"candidate_map": ["ancient", "nuke"]})

    out = pmm.filter_scoring_frame_by_active_maps(df, report=report, target="leftover_v2")

    assert out.equals(df)


def test_resolve_report_path_prefers_report_containing_requested_target(tmp_path: Path) -> None:
    stale_dir = tmp_path / "stale"
    stale_dir.mkdir()
    fresh_dir = tmp_path / "fresh"
    fresh_dir.mkdir()

    (stale_dir / "training_report.json").write_text(
        '{"targets":{"ordered_matrix":{"best_model":"rf"}}}',
        encoding="utf-8",
    )
    (fresh_dir / "training_report.json").write_text(
        '{"targets":{"leftover_v2":{"best_model":"rf"}}}',
        encoding="utf-8",
    )

    args = SimpleNamespace(artifacts_dir=str(stale_dir))

    original = pmm._candidate_artifacts_dirs
    try:
        pmm._candidate_artifacts_dirs = lambda _args: [stale_dir, fresh_dir]
        resolved = pmm.resolve_report_path(args, target="leftover_v2")
    finally:
        pmm._candidate_artifacts_dirs = original

    assert resolved == fresh_dir / "training_report.json"


def test_load_inference_report_downloads_registry_report_when_local_report_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report_payload = {"targets": {"leftover_v2": {"best_model": "rf"}}, "feature_contract": {}}

    class _FakeMlflowClient:
        def download_artifacts(self, run_id: str, artifact_path: str, dst_path: str) -> str:
            assert run_id == "run-leftover"
            assert artifact_path == "reports/training_report.json"
            report_path = Path(dst_path) / artifact_path
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report_payload), encoding="utf-8")
            return str(report_path)

    fake_mlflow = SimpleNamespace(
        tracking=SimpleNamespace(MlflowClient=lambda: _FakeMlflowClient())
    )
    monkeypatch.setitem(sys.modules, "mlflow", fake_mlflow)
    monkeypatch.setattr(
        pmm,
        "resolve_report_path",
        lambda _args, target=None: (_ for _ in ()).throw(FileNotFoundError("missing local report")),
    )
    monkeypatch.setattr(pmm, "resolve_model_source", lambda _args: "registry")
    monkeypatch.setattr(
        pmm,
        "resolve_model_references",
        lambda **_kwargs: {
            "leftover_v2": SimpleNamespace(
                run_id="run-leftover",
                model_uri="models:/cs_map_prediction_leftover_v2/3",
            )
        },
    )

    report = pmm.load_inference_report(
        SimpleNamespace(mlflow_config="unused", registry_stage="Staging"),
        target="leftover_v2",
    )

    assert report == report_payload


def test_load_inference_report_uses_registry_report_when_local_report_lacks_v2_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_report = tmp_path / "training_report.json"
    local_report.write_text('{"targets":{"occurrence":{"best_model":"rf"}}}', encoding="utf-8")
    registry_report = {"targets": {"team_pick_unordered_v2": {"best_model": "gbt"}}}

    class _FakeMlflowClient:
        def download_artifacts(self, _run_id: str, artifact_path: str, dst_path: str) -> str:
            report_path = Path(dst_path) / artifact_path
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(registry_report), encoding="utf-8")
            return str(report_path)

    fake_mlflow = SimpleNamespace(
        tracking=SimpleNamespace(MlflowClient=lambda: _FakeMlflowClient())
    )
    monkeypatch.setitem(sys.modules, "mlflow", fake_mlflow)
    monkeypatch.setattr(pmm, "resolve_report_path", lambda _args, target=None: local_report)
    monkeypatch.setattr(pmm, "resolve_model_source", lambda _args: "registry")
    monkeypatch.setattr(
        pmm,
        "resolve_model_references",
        lambda **_kwargs: {
            "team_pick_unordered_v2": SimpleNamespace(
                run_id="run-unordered",
                model_uri="models:/cs_map_prediction_team_pick_unordered_v2/4",
            )
        },
    )

    report = pmm.load_inference_report(
        SimpleNamespace(mlflow_config="unused", registry_stage="Staging"),
        target="team_pick_unordered_v2",
    )

    assert report == registry_report


def test_load_inference_report_keeps_explicit_report_override_strict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        pmm,
        "resolve_report_path",
        lambda _args, target=None: (_ for _ in ()).throw(FileNotFoundError("missing explicit report")),
    )

    with pytest.raises(FileNotFoundError, match="missing explicit report"):
        pmm.load_inference_report(
            SimpleNamespace(report_path="missing.json", model_source="registry"),
            target="leftover_v2",
        )


def test_validate_ordered_model_active_map_alignment_rejects_stale_deployment() -> None:
    report = {
        "targets": {
            "ordered_matrix": {
                "ordered_active_map_filter": {
                    "pool": {
                        "active_maps": ["ancient", "inferno", "mirage"],
                    }
                }
            }
        }
    }
    ordered_model = _ordered_model_with_candidate_domain(["ancient", "inferno", "cache"])

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_ordered_model_active_map_alignment(report=report, ordered_model=ordered_model)

    assert exc.value.code == "stale_model_report_deployment"
    assert exc.value.details["unexpected_in_model_domain"] == ["cache"]


def test_validate_ordered_model_active_map_alignment_accepts_matching_domain() -> None:
    report = {
        "targets": {
            "ordered_matrix": {
                "ordered_active_map_filter": {
                    "pool": {
                        "active_maps": ["ancient", "inferno", "mirage"],
                    }
                }
            }
        }
    }
    ordered_model = _ordered_model_with_candidate_domain(["mirage", "ancient", "inferno"])

    result = pmm.validate_ordered_model_active_map_alignment(report=report, ordered_model=ordered_model)
    assert sorted(result["configured_active_maps"]) == ["ancient", "inferno", "mirage"]


def test_validate_team_pick_response_payload_accepts_team_specific_ranks() -> None:
    response = {
        "request": _valid_request(),
        "predictions": [
            {"team_role": "team_x", "candidate_map": "Mirage", "probability": 0.8, "rank": 2},
            {"team_role": "team_x", "candidate_map": "Ancient", "probability": 0.8, "rank": 1},
            {"team_role": "team_y", "candidate_map": "Nuke", "probability": 0.4, "rank": 1},
            {"team_role": "team_y", "candidate_map": "Inferno", "probability": 0.3, "rank": 2},
        ],
        "invariants": {
            "rank_tie_break": "candidate_map_ascending_within_team_role",
        },
    }

    pmm.validate_team_pick_response_payload(
        response,
        require_starting_team=False,
        require_probability_sums=False,
    )


def test_build_team_pick_response_payload_bounds_tiny_probability_sum_overflow() -> None:
    out_df = pd.DataFrame(
        [
            {"team_role": "team_x", "candidate_map": "Ancient", "probability": 0.6, "rank": 1},
            {"team_role": "team_x", "candidate_map": "Nuke", "probability": 0.40000000000000013, "rank": 2},
            {"team_role": "team_y", "candidate_map": "Mirage", "probability": 1.0, "rank": 1},
        ]
    )

    response = pmm.build_team_pick_response_payload(
        _valid_ordered_request(),
        out_df,
        include_probability_sums=True,
    )

    assert response["invariants"]["team_probability_sums"][0]["probability_sum"] == 1.0
    pmm.validate_team_pick_response_payload(
        response,
        require_starting_team=True,
        require_probability_sums=True,
    )


def test_validate_team_pick_ordered_response_payload_rejects_non_normalized_team_sums() -> None:
    response = {
        "request": _valid_ordered_request(),
        "predictions": [
            {"team_role": "team_x", "candidate_map": "Ancient", "probability": 0.7, "rank": 1},
            {"team_role": "team_x", "candidate_map": "Nuke", "probability": 0.2, "rank": 2},
            {"team_role": "team_y", "candidate_map": "Mirage", "probability": 0.6, "rank": 1},
            {"team_role": "team_y", "candidate_map": "Inferno", "probability": 0.4, "rank": 2},
        ],
        "invariants": {
            "team_probability_sums": [
                {"team_role": "team_x", "probability_sum": 0.9},
                {"team_role": "team_y", "probability_sum": 1.0},
            ],
            "team_probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
            "rank_tie_break": "candidate_map_ascending_within_team_role",
        },
    }

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_team_pick_response_payload(
            response,
            require_starting_team=True,
            require_probability_sums=True,
        )

    assert exc.value.code == "invalid_output"
    assert exc.value.field == "predictions"


def test_validate_team_pick_ordered_response_payload_rejects_duplicate_candidate_map() -> None:
    response = {
        "request": _valid_ordered_request(),
        "predictions": [
            {"team_role": "team_x", "candidate_map": "Ancient", "probability": 0.6, "rank": 1},
            {"team_role": "team_x", "candidate_map": "Ancient", "probability": 0.4, "rank": 2},
            {"team_role": "team_y", "candidate_map": "Mirage", "probability": 0.5, "rank": 1},
            {"team_role": "team_y", "candidate_map": "Nuke", "probability": 0.5, "rank": 2},
        ],
        "invariants": {
            "team_probability_sums": [
                {"team_role": "team_x", "probability_sum": 1.0},
                {"team_role": "team_y", "probability_sum": 1.0},
            ],
            "team_probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
            "rank_tie_break": "candidate_map_ascending_within_team_role",
        },
    }

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_team_pick_response_payload(
            response,
            require_starting_team=True,
            require_probability_sums=True,
        )

    assert exc.value.code == "invalid_output"
    assert exc.value.field == "predictions"


def test_validate_leftover_v2_response_payload_accepts_normalized_output() -> None:
    response = {
        "request": _valid_request(),
        "predictions": [
            {"candidate_map": "Ancient", "probability": 0.5, "rank": 1},
            {"candidate_map": "Nuke", "probability": 0.3, "rank": 2},
            {"candidate_map": "Mirage", "probability": 0.2, "rank": 3},
        ],
        "invariants": {
            "probability_sum": 1.0,
            "probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
            "rank_tie_break": "candidate_map_ascending",
        },
    }

    pmm.validate_leftover_v2_response_payload(response)


def test_validate_leftover_v2_response_payload_rejects_duplicate_candidate_map() -> None:
    response = {
        "request": _valid_request(),
        "predictions": [
            {"candidate_map": "Ancient", "probability": 0.5, "rank": 1},
            {"candidate_map": "Ancient", "probability": 0.3, "rank": 2},
            {"candidate_map": "Mirage", "probability": 0.2, "rank": 3},
        ],
        "invariants": {
            "probability_sum": 1.0,
            "probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
            "rank_tie_break": "candidate_map_ascending",
        },
    }

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.validate_leftover_v2_response_payload(response)

    assert exc.value.code == "invalid_output"
    assert exc.value.field == "predictions"


def test_preprocessing_contract_hash_mismatch_rejected() -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    expected_hash = pp.preprocessing_contract_hash(contract)

    with pytest.raises(ValueError, match="mismatch"):
        pmm._validate_model_preprocessing_contract(
            target="occurrence",
            model_path=Path("artifacts/map_model_occurrence_best.joblib"),
            metadata={
                "preprocessing_contract_version": contract["contract_version"],
                "preprocessing_contract_hash": "deadbeef",
                "feature_contract_hash": "featurehash",
            },
            expected_contract=contract,
            expected_hash=expected_hash,
            expected_feature_contract_hash="featurehash",
        )


def test_expected_preprocessing_contract_uses_computed_hash_if_missing() -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    report = {
        "targets": {
            "occurrence": {
                "best_model": "rf",
                "feature_info": {
                    "rf": {
                        "preprocessing_contract": contract,
                    }
                },
            }
        }
    }

    resolved_contract, resolved_hash = pmm._expected_preprocessing_contract(report, "occurrence")

    assert resolved_contract == contract
    assert resolved_hash == pp.preprocessing_contract_hash(contract)


def test_feature_contract_hash_mismatch_rejected() -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    expected_hash = pp.preprocessing_contract_hash(contract)

    with pytest.raises(ValueError, match="feature contract mismatch"):
        pmm._validate_model_preprocessing_contract(
            target="occurrence",
            model_path=Path("artifacts/map_model_occurrence_best.joblib"),
            metadata={
                "preprocessing_contract_version": contract["contract_version"],
                "preprocessing_contract_hash": expected_hash,
                "feature_contract_hash": "mismatch",
            },
            expected_contract=contract,
            expected_hash=expected_hash,
            expected_feature_contract_hash="expected",
        )


def test_feature_profile_hash_mismatch_rejected() -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    expected_hash = pp.preprocessing_contract_hash(contract)

    with pytest.raises(ValueError, match="feature profile mismatch"):
        pmm._validate_model_preprocessing_contract(
            target="occurrence",
            model_path=Path("artifacts/map_model_occurrence_best.joblib"),
            metadata={
                "preprocessing_contract_version": contract["contract_version"],
                "preprocessing_contract_hash": expected_hash,
                "feature_contract_hash": "feature-hash",
                "feature_profile_hash": "profile-hash-actual",
                "feature_profile_base": "full",
            },
            expected_contract=contract,
            expected_hash=expected_hash,
            expected_feature_contract_hash="feature-hash",
            expected_feature_profile={
                "feature_profile_hash": "profile-hash-expected",
                "base_profile": "full",
                "resolved_feature_columns": ["candidate_map", "x_ban_rate_all"],
            },
        )


def test_expected_feature_columns_rejects_profile_mismatch() -> None:
    report = {
        "feature_profile": {
            "feature_profile_hash": "profile-hash",
            "base_profile": "full",
            "resolved_feature_columns": ["candidate_map", "x_strength", "unexpected"],
        },
        "targets": {
            "occurrence": {
                "best_model": "rf",
                "feature_info": {
                    "rf": {
                        "feature_columns": ["candidate_map", "x_strength"],
                    }
                },
            }
        },
    }

    with pytest.raises(ValueError, match="feature profile mismatch"):
        pmm.expected_feature_columns(report, "occurrence")


def test_registry_contract_validation_requires_feature_profile_tags_when_declared(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    contract_hash = pp.preprocessing_contract_hash(contract)
    report = {
        "feature_contract": {"feature_contract_hash": "feature-hash"},
        "feature_profile": {
            "feature_profile_hash": "profile-hash",
            "base_profile": "full",
            "resolved_feature_columns": ["candidate_map", "x_ban_rate_all"],
        },
        "targets": {
            "occurrence": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
            "decider": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
        },
    }

    models = {"occurrence": object(), "decider": object()}
    refs = {
        "occurrence": SimpleNamespace(
            model_uri="models:/occ/12",
            tags={"preprocessing_contract_hash": contract_hash, "feature_contract_hash": "feature-hash"},
        ),
        "decider": SimpleNamespace(
            model_uri="models:/dec/22",
            tags={"preprocessing_contract_hash": contract_hash, "feature_contract_hash": "feature-hash"},
        ),
    }
    monkeypatch.setattr(pmm, "load_models_from_registry", lambda **_kwargs: (models, refs))

    with pytest.raises(ValueError, match="feature_profile_hash"):
        pmm.load_models_from_registry_with_contract_validation(
            report=report,
            args=SimpleNamespace(
                mlflow_config="unused",
                registry_stage="Production",
                registry_version_occurrence=None,
                registry_version_decider=None,
            ),
        )


def test_registry_contract_validation_accepts_matching_tags(monkeypatch: pytest.MonkeyPatch) -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    contract_hash = pp.preprocessing_contract_hash(contract)
    report = {
        "feature_contract": {"feature_contract_hash": "feature-hash"},
        "targets": {
            "occurrence": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
            "decider": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
        },
    }

    models = {"occurrence": object(), "decider": object()}
    refs = {
        "occurrence": SimpleNamespace(
            model_uri="models:/occ/12",
            tags={"preprocessing_contract_hash": contract_hash, "feature_contract_hash": "feature-hash"},
        ),
        "decider": SimpleNamespace(
            model_uri="models:/dec/22",
            tags={"preprocessing_contract_hash": contract_hash, "feature_contract_hash": "feature-hash"},
        ),
    }
    monkeypatch.setattr(pmm, "load_models_from_registry", lambda **_kwargs: (models, refs))

    loaded = pmm.load_models_from_registry_with_contract_validation(
        report=report,
        args=SimpleNamespace(
            mlflow_config="unused",
            registry_stage="Production",
            registry_version_occurrence=None,
            registry_version_decider=None,
        ),
    )

    assert loaded == models


def test_registry_contract_validation_accepts_matching_v2_tags(monkeypatch: pytest.MonkeyPatch) -> None:
    contract = pp.build_preprocessing_contract(
        feature_columns=["candidate_map", "x_ban_rate_all"],
        categorical_columns=["candidate_map"],
        numeric_columns=["x_ban_rate_all"],
    )
    contract_hash = pp.preprocessing_contract_hash(contract)
    report = {
        "feature_contract": {"feature_contract_hash": "feature-hash-v2"},
        "targets": {
            "leftover_v2": {
                "best_model": "rf",
                "feature_info": {"rf": {"preprocessing_contract": contract, "preprocessing_contract_hash": contract_hash}},
            },
        },
    }

    models = {"leftover_v2": object()}
    refs = {
        "leftover_v2": SimpleNamespace(
            model_uri="models:/leftover/22",
            tags={"preprocessing_contract_hash": contract_hash, "feature_contract_hash": "feature-hash-v2"},
        ),
    }
    monkeypatch.setattr(pmm, "load_models_from_registry", lambda **_kwargs: (models, refs))

    loaded = pmm.load_models_from_registry_with_contract_validation(
        report=report,
        args=SimpleNamespace(
            mlflow_config="unused",
            registry_stage="Production",
            registry_version_leftover_v2=None,
        ),
        targets=("leftover_v2",),
    )

    assert loaded == models


def test_registry_load_fallbacks_to_artifacts(monkeypatch: pytest.MonkeyPatch) -> None:
    report = {"targets": {}, "feature_contract": {}}
    model_paths = {"occurrence": Path("a"), "decider": Path("b")}

    monkeypatch.setattr(
        pmm,
        "load_models_from_registry_with_contract_validation",
        lambda **_kwargs: (_ for _ in ()).throw(pmm.RegistryLoadError("registry down")),
    )
    monkeypatch.setattr(
        pmm,
        "load_models_with_contract_validation",
        lambda _report, _paths, **_kwargs: {"occurrence": "local-occ", "decider": "local-dec"},
    )

    loaded = pmm.load_models_for_inference(
        report=report,
        model_paths=model_paths,
        args=SimpleNamespace(model_source="registry", registry_fallback_to_artifacts=True),
    )

    assert loaded == {"occurrence": "local-occ", "decider": "local-dec"}


def test_registry_load_without_fallback_raises_registry_error(monkeypatch: pytest.MonkeyPatch) -> None:
    report = {"targets": {}, "feature_contract": {}}
    model_paths = {"occurrence": Path("a"), "decider": Path("b")}

    monkeypatch.setattr(
        pmm,
        "load_models_from_registry_with_contract_validation",
        lambda **_kwargs: (_ for _ in ()).throw(pmm.RegistryLoadError("registry down")),
    )

    with pytest.raises(pmm.RegistryLoadError, match="registry down"):
        pmm.load_models_for_inference(
            report=report,
            model_paths=model_paths,
            args=SimpleNamespace(model_source="registry", registry_fallback_to_artifacts=False),
        )


def test_resolve_inference_db_url_surfaces_secret_retrieval_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_db_secret_env(monkeypatch)
    args = SimpleNamespace(
        db_url=None,
        db_expected_role="map_model_infer_ro",
        allow_legacy_db_env=False,
    )

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.resolve_inference_db_url(args)

    assert exc.value.code == "secret_retrieval_failed"


def test_resolve_inference_db_url_surfaces_role_validation_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_db_secret_env(monkeypatch)
    args = SimpleNamespace(
        db_url="postgresql://wrong_user:pass@localhost:5432/db",
        db_expected_role="map_model_infer_ro",
        allow_legacy_db_env=False,
    )

    with pytest.raises(pmm.PredictionContractError) as exc:
        pmm.resolve_inference_db_url(args)

    assert exc.value.code == "db_role_validation_failed"
