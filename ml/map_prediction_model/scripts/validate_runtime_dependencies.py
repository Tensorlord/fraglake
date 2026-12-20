#!/usr/bin/env python3
"""Validate registry runtime dependencies for map prediction workflows."""

from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import re
import sys
from pathlib import Path
from typing import Iterable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env

load_project_env()

REQUIREMENT_NAME_PATTERN = re.compile(r"^\s*([A-Za-z0-9_.-]+)")
PINNED_REQUIREMENT_PATTERN = re.compile(
    r"^\s*([A-Za-z0-9_.-]+)(?:\[[^\]]+\])?\s*==\s*([^\s;#]+)"
)

PROFILE_REQUIREMENT_NAMES = {
    "registry-runtime": ("mlflow", "pyyaml", "numpy", "pandas", "scikit-learn"),
    "desktop-runtime": ("mlflow", "pyyaml", "numpy", "pandas", "scikit-learn", "pyside6", "pyinstaller"),
    "player-second-half-kills-gpu-training": (
        "joblib",
        "numpy",
        "pandas",
        "scikit-learn",
        "xgboost",
        "catboost",
    ),
}

PROFILE_IMPORT_NAMES = {
    "registry-runtime": ("mlflow", "yaml", "numpy", "pandas", "sklearn"),
    "desktop-runtime": ("mlflow", "yaml", "numpy", "pandas", "sklearn", "PySide6", "PyInstaller"),
    "player-second-half-kills-gpu-training": (
        "joblib",
        "numpy",
        "pandas",
        "sklearn",
        "xgboost",
        "catboost",
    ),
}


def _normalize_requirement_name(name: str) -> str:
    return name.strip().lower().replace("_", "-").replace(".", "-")


def _extract_requirement_name(line: str) -> str | None:
    candidate = line.split("#", 1)[0].strip()
    if not candidate:
        return None
    if candidate.startswith(("-", "--")):
        return None

    match = REQUIREMENT_NAME_PATTERN.match(candidate)
    if not match:
        return None
    return _normalize_requirement_name(match.group(1))


def parse_requirement_names(requirements_path: Path) -> set[str]:
    if not requirements_path.exists():
        raise FileNotFoundError(f"Requirements file not found: {requirements_path}")

    names: set[str] = set()
    for line in requirements_path.read_text(encoding="utf-8").splitlines():
        name = _extract_requirement_name(line)
        if name:
            names.add(name)
    return names


def parse_pinned_requirement_versions(requirements_path: Path) -> dict[str, str]:
    if not requirements_path.exists():
        raise FileNotFoundError(f"Requirements file not found: {requirements_path}")

    pins: dict[str, str] = {}
    for line in requirements_path.read_text(encoding="utf-8").splitlines():
        candidate = line.split("#", 1)[0].strip()
        if not candidate or candidate.startswith(("-", "--")):
            continue
        match = PINNED_REQUIREMENT_PATTERN.match(candidate)
        if match:
            pins[_normalize_requirement_name(match.group(1))] = match.group(2).strip()
    return pins


def validate_requirement_names(requirements_path: Path, required_names: Sequence[str]) -> list[str]:
    discovered = parse_requirement_names(requirements_path)
    normalized_required = [_normalize_requirement_name(name) for name in required_names]
    return sorted(name for name in normalized_required if name not in discovered)


def validate_installed_versions(
    requirements_path: Path,
    required_names: Sequence[str],
    *,
    installed_versions: Mapping[str, str] | None = None,
) -> list[str]:
    pins = parse_pinned_requirement_versions(requirements_path)
    normalized_required = [_normalize_requirement_name(name) for name in required_names]
    versions = {
        _normalize_requirement_name(name): str(version)
        for name, version in (installed_versions or {}).items()
    }
    mismatches: list[str] = []
    for package_name in normalized_required:
        expected = pins.get(package_name)
        if expected is None:
            mismatches.append(f"{package_name}: missing exact == pin")
            continue
        if package_name in versions:
            actual = versions[package_name]
        else:
            try:
                actual = importlib.metadata.version(package_name)
            except importlib.metadata.PackageNotFoundError:
                actual = "not_installed"
        if actual != expected:
            mismatches.append(f"{package_name}: installed {actual}, expected {expected}")
    return mismatches


def validate_imports(required_modules: Iterable[str]) -> list[str]:
    missing_modules: list[str] = []
    for module_name in required_modules:
        if importlib.util.find_spec(module_name) is None:
            missing_modules.append(module_name)
    return missing_modules


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate that registry runtime dependencies are pinned and importable.",
    )
    parser.add_argument(
        "--requirements",
        default="map_prediction_model/requirements.txt",
        help="Path to requirements file to validate.",
    )
    parser.add_argument(
        "--profile",
        choices=sorted(PROFILE_REQUIREMENT_NAMES.keys()),
        default="registry-runtime",
        help="Dependency validation profile.",
    )
    parser.add_argument(
        "--skip-import-check",
        action="store_true",
        help="Skip import-time validation and only check pinned requirements.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    requirements_path = Path(args.requirements)
    required_names = PROFILE_REQUIREMENT_NAMES[args.profile]
    required_modules = PROFILE_IMPORT_NAMES[args.profile]

    try:
        missing_requirements = validate_requirement_names(requirements_path, required_names)
    except FileNotFoundError as exc:
        print(f"ERROR: {exc}")
        return 2

    if missing_requirements:
        print(
            "ERROR: Missing required pinned dependencies in "
            f"{requirements_path}: {', '.join(missing_requirements)}"
        )
        return 1

    if args.skip_import_check:
        print(
            "OK: requirements include required dependencies "
            f"for profile '{args.profile}'."
        )
        return 0

    missing_modules = validate_imports(required_modules)
    if missing_modules:
        print(
            "ERROR: Missing importable runtime modules for "
            f"profile '{args.profile}': {', '.join(missing_modules)}"
        )
        return 1

    version_mismatches = validate_installed_versions(requirements_path, required_names)
    if version_mismatches:
        print(
            "ERROR: Installed package versions do not match pinned requirements "
            f"for profile '{args.profile}': {'; '.join(version_mismatches)}"
        )
        return 1

    print(
        f"OK: requirements and imports validated for profile '{args.profile}'."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
