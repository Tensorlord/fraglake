"""Tests for publish_index.sh argument validation and --only/--local behavior.

These drive the shell script directly (it is the release-path entry point);
they never touch the VPS -- only --local mode and pre-ssh validation failures
are exercised.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
from scripts.release import release_lib

SCRIPT = (
    Path(__file__).resolve().parents[1] / "scripts" / "release" / "publish_index.sh"
)

_BASH = shutil.which("bash")
if _BASH is None:
    # Module-level skip (NoReturn) instead of a pytestmark skipif: identical
    # skip behaviour, and it narrows _BASH at module top level so BASH can be
    # declared str -- mypy cannot narrow a module global's Optional inside
    # the function bodies that build subprocess argv lists below.
    # Deliberate trade-off: when bash is absent, skip reporting changes from
    # 6 per-test skips to 1 module-level skip (gate behaviour and skip reason
    # are unchanged); the typing pattern above is required, so this is accepted.
    pytest.skip("publish_index.sh requires bash", allow_module_level=True)
BASH: str = _BASH

KNOWN_DISTS_RE = re.compile(r'^KNOWN_DISTS="([^"]+)"$', re.MULTILINE)


def test_known_dists_matches_release_lib_packages() -> None:
    """Drift guard: KNOWN_DISTS in publish_index.sh mirrors release_lib.PACKAGES."""
    match = KNOWN_DISTS_RE.search(SCRIPT.read_text(encoding="utf-8"))
    assert match is not None, "no KNOWN_DISTS assignment found in publish_index.sh"
    assert set(match.group(1).split()) == {spec.dist for spec in release_lib.PACKAGES}


def _posix(path: Path) -> str:
    """Convert to a bash-usable path (Git Bash on Windows mangles C:\\...)."""
    if shutil.which("cygpath"):
        return subprocess.check_output(["cygpath", "-u", str(path)], text=True).strip()
    return str(path)


def _make_index(root: Path) -> Path:
    """A minimal two-project PEP 503 index on disk."""
    index = root / "index"
    (index / "packages").mkdir(parents=True)
    (index / "packages" / "cs2_metric_contracts-0.1.2-py3-none-any.whl").write_bytes(b"aaa")
    (index / "packages" / "cs2_semantic_registry-0.3.1-py3-none-any.whl").write_bytes(b"bbb")
    for project in ("cs2-metric-contracts", "cs2-semantic-registry"):
        page_dir = index / "simple" / project
        page_dir.mkdir(parents=True)
        (page_dir / "index.html").write_text(f"<html>{project}</html>", encoding="utf-8")
    (index / "simple" / "index.html").write_text("<html>root</html>", encoding="utf-8")
    return index


def _run(*args: str | Path, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    full_env = dict(os.environ)
    if env:
        full_env.update(env)
    posix_args = [_posix(a) if isinstance(a, Path) else a for a in args]
    return subprocess.run(
        [BASH, _posix(SCRIPT), *posix_args],
        capture_output=True,
        text=True,
        env=full_env,
        check=False,
    )


def test_only_rejects_unknown_dist(tmp_path: Path) -> None:
    index = _make_index(tmp_path)
    result = _run("--index", index, "--local", tmp_path / "out", "--only", "cs2-semantik-registry")
    assert result.returncode == 2
    assert "unknown distribution" in result.stderr
    assert "cs2-semantic-registry" in result.stderr  # names the known set


def test_only_rejects_dist_missing_from_index(tmp_path: Path) -> None:
    index = _make_index(tmp_path)  # has only 2 of the 4 known dists
    result = _run("--index", index, "--local", tmp_path / "out", "--only", "cs2-analytics-agent")
    assert result.returncode == 2
    assert "not found" in result.stderr


def test_local_only_copies_single_project_and_preserves_dest(tmp_path: Path) -> None:
    index = _make_index(tmp_path)
    dest = tmp_path / "out"

    # Full publish first, then a single-distribution re-publish.
    result = _run("--index", index, "--local", dest)
    assert result.returncode == 0, result.stderr

    # Change only one project's payload in the source index.
    (index / "packages" / "cs2_semantic_registry-0.3.1-py3-none-any.whl").write_bytes(b"bbb-v2")
    (index / "simple" / "cs2-semantic-registry" / "index.html").write_text(
        "<html>cs2-semantic-registry v2</html>", encoding="utf-8"
    )
    # Sentinel: an unrelated file already in the dest must survive --only.
    sentinel = dest / "packages" / "unrelated-1.0-py3-none-any.whl"
    sentinel.write_bytes(b"keepme")

    result = _run("--index", index, "--local", dest, "--only", "cs2-semantic-registry")
    assert result.returncode == 0, result.stderr

    # The selected project was refreshed...
    registry_wheel = dest / "packages" / "cs2_semantic_registry-0.3.1-py3-none-any.whl"
    assert registry_wheel.read_bytes() == b"bbb-v2"
    page = dest / "simple" / "cs2-semantic-registry" / "index.html"
    assert "v2" in page.read_text(encoding="utf-8")
    # ...the other project's wheel was NOT re-copied (stays at its old bytes)...
    contracts_wheel = dest / "packages" / "cs2_metric_contracts-0.1.2-py3-none-any.whl"
    assert contracts_wheel.read_bytes() == b"aaa"
    # ...and pre-existing dest content was not wiped.
    assert sentinel.read_bytes() == b"keepme"


def test_local_only_fails_when_no_matching_wheel(tmp_path: Path) -> None:
    index = _make_index(tmp_path)
    # Project page exists but the wheel is gone.
    (index / "packages" / "cs2_metric_contracts-0.1.2-py3-none-any.whl").unlink()
    result = _run(
        "--index", index, "--local", tmp_path / "out", "--only", "cs2-metric-contracts"
    )
    assert result.returncode == 1
    assert "no cs2_metric_contracts-*.whl" in result.stderr


def test_vps_mode_requires_minio_credentials(tmp_path: Path) -> None:
    index = _make_index(tmp_path)
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")
    }
    result = subprocess.run(
        [BASH, _posix(SCRIPT), "--index", _posix(index), "--vps", "203.0.113.1"],
        capture_output=True,
        text=True,
        env=env,
        check=False,
        timeout=30,
    )
    assert result.returncode == 2
    assert "AWS_ACCESS_KEY_ID" in result.stderr
    assert "AWS_SECRET_ACCESS_KEY" in result.stderr


def test_publish_never_makes_the_index_public() -> None:
    """The index bucket is private: the script grants no anonymous read on the bucket or any object."""
    text = SCRIPT.read_text(encoding="utf-8")
    assert "public-read" not in text
    assert "mc anonymous" not in text
