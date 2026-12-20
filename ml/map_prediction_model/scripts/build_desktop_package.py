"""Build the Windows desktop MVP package with PyInstaller."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = BASE_DIR.parent
SPEC_PATH = BASE_DIR / "desktop_app" / "map_predictor.spec"
DEFAULT_DIST_DIR = REPO_ROOT / "dist" / "desktop"
DEFAULT_WORK_DIR = REPO_ROOT / "build" / "desktop"
BUILD_INFO_FILENAME = "desktop_build_info.json"


class PackageBuildError(RuntimeError):
    pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build the CS map predictor desktop package.")
    parser.add_argument("--dist-dir", type=Path, default=DEFAULT_DIST_DIR)
    parser.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR)
    parser.add_argument("--version", default=os.getenv("CS_MAP_PREDICTOR_BUILD_VERSION", "0.0.0-dev"))
    parser.add_argument("--commit", default=os.getenv("CS_MAP_PREDICTOR_BUILD_COMMIT"))
    parser.add_argument("--no-clean", action="store_true", help="Keep existing PyInstaller work/dist contents.")
    parser.add_argument("--skip-artifact-check", action="store_true", help="Do not scan package output for joblibs.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    commit = args.commit or _git_commit()
    work_dir = args.work_dir.resolve()
    dist_dir = args.dist_dir.resolve()

    if not args.no_clean:
        _remove_path(work_dir)
        _remove_path(dist_dir)

    build_info_path = _write_build_info(work_dir / BUILD_INFO_FILENAME, version=args.version, commit=commit)
    _run_pyinstaller(spec_path=SPEC_PATH, work_dir=work_dir, dist_dir=dist_dir, build_info_path=build_info_path)

    package_dir = dist_dir / "CSMapPredictor"
    if not package_dir.is_dir():
        raise PackageBuildError(f"Expected PyInstaller package directory was not created: {package_dir}")
    if not args.skip_artifact_check:
        assert_no_joblib_artifacts(package_dir)

    print(f"Desktop package ready: {package_dir}")
    return 0


def assert_no_joblib_artifacts(package_dir: Path) -> None:
    if not package_dir.is_dir():
        raise PackageBuildError(f"Package directory does not exist: {package_dir}")
    offenders = sorted(
        path.relative_to(package_dir)
        for path in package_dir.rglob("*")
        if path.is_file() and path.suffix.lower() == ".joblib"
    )
    if offenders:
        details = ", ".join(str(path) for path in offenders[:10])
        raise PackageBuildError(
            "Packaged desktop app contains joblib artifact files. "
            f"Remove production artifacts from the package. Found: {details}"
        )


def _run_pyinstaller(*, spec_path: Path, work_dir: Path, dist_dir: Path, build_info_path: Path) -> None:
    try:
        import PyInstaller.__main__ as pyinstaller
    except ImportError as exc:
        raise PackageBuildError(
            "PyInstaller is required to build the desktop package. "
            "Install map_prediction_model/requirements.txt and retry."
        ) from exc

    os.environ["CS_MAP_PREDICTOR_BUILD_INFO_FILE"] = str(build_info_path)
    pyinstaller.run(
        [
            str(spec_path),
            "--noconfirm",
            "--clean",
            "--distpath",
            str(dist_dir),
            "--workpath",
            str(work_dir),
        ]
    )


def _write_build_info(path: Path, *, version: str, commit: str) -> Path:
    sys.path.insert(0, str(BASE_DIR))
    from desktop_app.config import write_build_info

    return write_build_info(path, version=version, commit=commit)


def _git_commit() -> str:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return result.stdout.strip() or "unknown"


def _remove_path(path: Path) -> None:
    if not path.exists():
        return
    resolved = path.resolve()
    repo_root = REPO_ROOT.resolve()
    if repo_root not in resolved.parents and resolved != repo_root:
        raise PackageBuildError(f"Refusing to remove path outside repository: {resolved}")
    if path.is_dir():
        shutil.rmtree(path)
    else:
        path.unlink()


if __name__ == "__main__":
    raise SystemExit(main())
