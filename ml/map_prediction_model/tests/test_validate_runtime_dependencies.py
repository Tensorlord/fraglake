from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType


def _load_module() -> ModuleType:
    module_path = Path(__file__).resolve().parents[1] / "scripts" / "validate_runtime_dependencies.py"
    spec = importlib.util.spec_from_file_location("validate_runtime_dependencies", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_parse_requirement_names_extracts_normalized_names(tmp_path: Path) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text(
        "\n".join(
            [
                "fastapi==0.115.12",
                "mlflow[extras]==3.10.1",
                "PyYAML>=6.0  # yaml parser",
                "--extra-index-url https://example.com/simple",
                "",
            ]
        ),
        encoding="utf-8",
    )

    discovered = vrd.parse_requirement_names(requirements)

    assert discovered >= {"fastapi", "mlflow", "pyyaml"}


def test_parse_pinned_requirement_versions_extracts_exact_pins(tmp_path: Path) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text(
        "\n".join(
            [
                "mlflow[extras]==3.10.1",
                "PyYAML==6.0.3  # yaml parser",
                "numpy>=2.0",
                "--extra-index-url https://example.com/simple",
            ]
        ),
        encoding="utf-8",
    )

    pins = vrd.parse_pinned_requirement_versions(requirements)

    assert pins == {"mlflow": "3.10.1", "pyyaml": "6.0.3"}


def test_validate_requirement_names_reports_missing(tmp_path: Path) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text("fastapi==0.115.12\n", encoding="utf-8")

    missing = vrd.validate_requirement_names(requirements, ("mlflow", "pyyaml"))

    assert missing == ["mlflow", "pyyaml"]


def test_validate_installed_versions_reports_mismatches(tmp_path: Path) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text("mlflow==3.10.1\nnumpy==2.4.4\n", encoding="utf-8")

    mismatches = vrd.validate_installed_versions(
        requirements,
        ("mlflow", "numpy", "pandas"),
        installed_versions={"mlflow": "3.10.1", "numpy": "1.26.4"},
    )

    assert mismatches == [
        "numpy: installed 1.26.4, expected 2.4.4",
        "pandas: missing exact == pin",
    ]


def test_validate_imports_reports_missing_modules(monkeypatch) -> None:
    vrd = _load_module()

    def _fake_find_spec(name: str):
        if name == "mlflow":
            return object()
        return None

    monkeypatch.setattr(vrd.importlib.util, "find_spec", _fake_find_spec)

    missing = vrd.validate_imports(("mlflow", "yaml"))

    assert missing == ["yaml"]


def test_main_succeeds_when_requirements_and_imports_present(tmp_path: Path, monkeypatch) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text(
        "\n".join(
            [
                "mlflow==3.10.1",
                "pyyaml==6.0.3",
                "numpy==2.4.4",
                "pandas==2.3.3",
                "scikit-learn==1.5.2",
            ]
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(vrd.importlib.util, "find_spec", lambda _name: object())
    monkeypatch.setattr(
        vrd.importlib.metadata,
        "version",
        lambda name: {
            "mlflow": "3.10.1",
            "pyyaml": "6.0.3",
            "numpy": "2.4.4",
            "pandas": "2.3.3",
            "scikit-learn": "1.5.2",
        }[name],
    )

    exit_code = vrd.main(["--requirements", str(requirements), "--profile", "registry-runtime"])

    assert exit_code == 0


def test_main_fails_when_installed_versions_drift_from_pins(tmp_path: Path, monkeypatch) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text(
        "\n".join(
            [
                "mlflow==3.10.1",
                "pyyaml==6.0.3",
                "numpy==2.4.4",
                "pandas==2.3.3",
                "scikit-learn==1.5.2",
            ]
        ),
        encoding="utf-8",
    )

    versions = {
        "mlflow": "3.10.1",
        "pyyaml": "6.0.3",
        "numpy": "1.26.4",
        "pandas": "2.3.3",
        "scikit-learn": "1.5.2",
    }
    monkeypatch.setattr(vrd.importlib.util, "find_spec", lambda _name: object())
    monkeypatch.setattr(vrd.importlib.metadata, "version", lambda name: versions[name])

    exit_code = vrd.main(["--requirements", str(requirements), "--profile", "registry-runtime"])

    assert exit_code == 1


def test_desktop_runtime_profile_requires_pyside_and_pyinstaller(tmp_path: Path, monkeypatch) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text(
        "\n".join(
            [
                "mlflow==3.10.1",
                "pyyaml==6.0.3",
                "numpy==2.4.4",
                "pandas==2.3.3",
                "scikit-learn==1.5.2",
                "PySide6==6.10.1",
                "pyinstaller==6.16.0",
            ]
        ),
        encoding="utf-8",
    )

    versions = {
        "mlflow": "3.10.1",
        "pyyaml": "6.0.3",
        "numpy": "2.4.4",
        "pandas": "2.3.3",
        "scikit-learn": "1.5.2",
        "pyside6": "6.10.1",
        "pyinstaller": "6.16.0",
    }
    monkeypatch.setattr(vrd.importlib.util, "find_spec", lambda _name: object())
    monkeypatch.setattr(vrd.importlib.metadata, "version", lambda name: versions[name.lower()])

    exit_code = vrd.main(["--requirements", str(requirements), "--profile", "desktop-runtime"])

    assert exit_code == 0


def test_player_second_half_kills_gpu_training_profile_requires_tree_boosters(
    tmp_path: Path,
    monkeypatch,
) -> None:
    vrd = _load_module()
    requirements = tmp_path / "requirements.txt"
    requirements.write_text(
        "\n".join(
            [
                "joblib==1.4.2",
                "numpy==2.4.4",
                "pandas==2.3.3",
                "scikit-learn==1.5.2",
                "xgboost==2.1.4",
                "catboost==1.2.8",
            ]
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(vrd.importlib.util, "find_spec", lambda _name: object())
    monkeypatch.setattr(
        vrd.importlib.metadata,
        "version",
        lambda name: {
            "joblib": "1.4.2",
            "numpy": "2.4.4",
            "pandas": "2.3.3",
            "scikit-learn": "1.5.2",
            "xgboost": "2.1.4",
            "catboost": "1.2.8",
        }[name],
    )

    exit_code = vrd.main(
        [
            "--requirements",
            str(requirements),
            "--profile",
            "player-second-half-kills-gpu-training",
        ]
    )

    assert exit_code == 0
