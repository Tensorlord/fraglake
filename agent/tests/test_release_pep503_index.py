"""Tests for the static PEP 503 index builder."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

import pytest
from scripts.release import build_pep503_index


def _make_wheel(wheels_dir: Path, filename: str, payload: bytes) -> Path:
    wheel = wheels_dir / filename
    wheel.write_bytes(payload)
    return wheel


def test_normalize_project_name() -> None:
    assert build_pep503_index.normalize_project_name("Cs2_Metric.Contracts") == (
        "cs2-metric-contracts"
    )
    assert build_pep503_index.normalize_project_name("cs2-analytics-agent") == (
        "cs2-analytics-agent"
    )


def test_build_index_layout_hashes_and_resolvable_anchors(tmp_path: Path) -> None:
    wheels_dir = tmp_path / "wheels"
    wheels_dir.mkdir()
    first = _make_wheel(wheels_dir, "cs2_metric_contracts-0.1.2-py3-none-any.whl", b"aaa")
    second = _make_wheel(wheels_dir, "cs2_semantic_registry-0.3.1-py3-none-any.whl", b"bbb")
    out = tmp_path / "index"

    projects = build_pep503_index.build_index(wheels_dir, out)
    assert sorted(projects) == ["cs2-metric-contracts", "cs2-semantic-registry"]

    # Root page links every project.
    root_page = (out / "simple" / "index.html").read_text(encoding="utf-8")
    for project in projects:
        assert f'href="{project}/"' in root_page

    # Project pages: one anchor per file, sha256 fragment matches the payload,
    # and every href resolves to a real file under packages/.
    for project, wheel in (
        ("cs2-metric-contracts", first),
        ("cs2-semantic-registry", second),
    ):
        page = (out / "simple" / project / "index.html").read_text(encoding="utf-8")
        assert 'name="pypi:repository-version"' in page
        digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
        assert f"#sha256={digest}" in page
        hrefs = re.findall(r'href="([^"]+)"', page)
        assert hrefs, f"{project}: no anchors"
        for href in hrefs:
            target, _, fragment = href.partition("#")
            resolved = (out / "simple" / project / target).resolve()
            assert resolved.is_file(), f"{project}: anchor {target} does not resolve"
            assert fragment == f"sha256={digest}"


def test_build_index_fail_closed_on_empty_wheels_dir(tmp_path: Path) -> None:
    wheels_dir = tmp_path / "empty"
    wheels_dir.mkdir()
    with pytest.raises(ValueError, match=r"no \*\.whl"):
        build_pep503_index.build_index(wheels_dir, tmp_path / "index")


def test_main_require_missing_project_fails(tmp_path: Path) -> None:
    wheels_dir = tmp_path / "wheels"
    wheels_dir.mkdir()
    _make_wheel(wheels_dir, "cs2_metric_contracts-0.1.2-py3-none-any.whl", b"aaa")
    rc = build_pep503_index.main(
        [
            "--wheels",
            str(wheels_dir),
            "--out",
            str(tmp_path / "index"),
            "--require",
            "cs2-metric-contracts",
            "--require",
            "cs2-analytics-agent",
        ]
    )
    assert rc == 1


def test_main_happy_path(tmp_path: Path) -> None:
    wheels_dir = tmp_path / "wheels"
    wheels_dir.mkdir()
    _make_wheel(wheels_dir, "cs2_metric_contracts-0.1.2-py3-none-any.whl", b"aaa")
    rc = build_pep503_index.main(
        [
            "--wheels",
            str(wheels_dir),
            "--out",
            str(tmp_path / "index"),
            "--require",
            "cs2-metric-contracts",
        ]
    )
    assert rc == 0
