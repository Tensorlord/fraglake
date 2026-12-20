from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import security_secrets as ss


def _clear_secret_env(monkeypatch: pytest.MonkeyPatch) -> None:
    env_names = [
        "MAP_MODEL_INFER_DB_URL",
        "MAP_MODEL_INFER_DB_ROLE",
        "MAP_MODEL_INFER_DB_SECRET_PROVIDER",
        "MAP_MODEL_INFER_DB_URL_SECRET_ENV",
        "MAP_MODEL_INFER_DB_URL_SECRET_FILE",
        "MAP_MODEL_TRAIN_DB_URL",
        "MAP_MODEL_TRAIN_DB_ROLE",
        "MAP_MODEL_TRAIN_DB_SECRET_PROVIDER",
        "MAP_MODEL_TRAIN_DB_URL_SECRET_ENV",
        "MAP_MODEL_TRAIN_DB_URL_SECRET_FILE",
        "MAP_MODEL_DATABASE_URL",
        "DATABASE_URL",
        "INFER_DB_SECRET",
    ]
    for env_name in env_names:
        monkeypatch.delenv(env_name, raising=False)


def test_resolve_workload_db_access_from_env_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_secret_env(monkeypatch)
    monkeypatch.setenv("MAP_MODEL_INFER_DB_SECRET_PROVIDER", "env")
    monkeypatch.setenv("MAP_MODEL_INFER_DB_URL_SECRET_ENV", "INFER_DB_SECRET")
    monkeypatch.setenv("INFER_DB_SECRET", "postgresql://map_model_infer_ro:pass@localhost:5432/db")

    resolution = ss.resolve_workload_db_access(
        workload="infer",
        explicit_db_url=None,
        explicit_expected_role=None,
        allow_legacy_env=False,
    )

    assert resolution.db_url == "postgresql://map_model_infer_ro:pass@localhost:5432/db"
    assert resolution.source == "env:INFER_DB_SECRET"
    assert resolution.expected_role == ss.DEFAULT_INFERENCE_DB_ROLE


def test_resolve_workload_db_access_rejects_malformed_rotated_secret(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_secret_env(monkeypatch)
    secret_file = tmp_path / "infer_secret.txt"
    secret_file.write_text("not-a-db-url", encoding="utf-8")
    monkeypatch.setenv("MAP_MODEL_INFER_DB_SECRET_PROVIDER", "file")
    monkeypatch.setenv("MAP_MODEL_INFER_DB_URL_SECRET_FILE", str(secret_file))

    with pytest.raises(ss.SecretAccessError) as exc:
        ss.resolve_workload_db_access(
            workload="infer",
            explicit_db_url=None,
            explicit_expected_role=None,
            allow_legacy_env=False,
        )

    assert exc.value.code == "secret_rotation_failed"


def test_resolve_workload_db_access_rejects_role_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_secret_env(monkeypatch)

    with pytest.raises(ss.SecretAccessError) as exc:
        ss.resolve_workload_db_access(
            workload="train",
            explicit_db_url="postgresql://wrong_role:pass@localhost:5432/db",
            explicit_expected_role="map_model_train_rw",
            allow_legacy_env=False,
        )

    assert exc.value.code == "db_role_validation_failed"
    assert exc.value.details["expected_role"] == "map_model_train_rw"
    assert exc.value.details["actual_role"] == "wrong_role"


def test_resolve_workload_db_access_supports_legacy_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_secret_env(monkeypatch)
    monkeypatch.setenv("MAP_MODEL_DATABASE_URL", "postgresql://legacy_user:pass@localhost:5432/db")

    resolution = ss.resolve_workload_db_access(
        workload="infer",
        explicit_db_url=None,
        explicit_expected_role="legacy_user",
        allow_legacy_env=True,
    )

    assert resolution.db_url == "postgresql://legacy_user:pass@localhost:5432/db"
    assert resolution.source == "MAP_MODEL_DATABASE_URL"
