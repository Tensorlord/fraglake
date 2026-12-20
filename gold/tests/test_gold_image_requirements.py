"""The cs-gold-dbt image must install the dependencies the parity harness needs.

Requirement: the harness dependency is installed by the image.
``gold_pipeline.parity_harness`` reads DuckDB results with ``fetchdf()``, which
needs pandas. The image installs only the requirements file its Dockerfile
copies and passes to ``pip install -r``, so the check follows that chain
instead of assuming a file name.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

GOLD_DIR = Path(__file__).resolve().parents[1]
DOCKERFILE = GOLD_DIR.parent / "pipeline" / "docker" / "Dockerfile.gold-dbt"

_PIP_INSTALL_R = re.compile(r"pip install[^\n]*?-r\s+(\S+)")
_COPY = re.compile(r"^COPY\s+(\S+)\s+(\S+)\s*$", re.MULTILINE)


def _requirements_installed_by_image() -> str:
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    installed_paths = _PIP_INSTALL_R.findall(dockerfile)
    assert installed_paths, "Dockerfile has no `pip install -r <file>` step"
    sources = {dest: src for src, dest in _COPY.findall(dockerfile)}
    texts = [
        # build context is gold/ (docker-compose build.context: ../gold)
        (GOLD_DIR / sources[path]).read_text(encoding="utf-8")
        for path in installed_paths
        if path in sources
    ]
    assert texts, f"pip-installed {installed_paths} is not copied from the build context"
    return "\n".join(texts)


def _requirement_names(requirements: str) -> set[str]:
    names = set()
    for line in requirements.splitlines():
        line = line.split("#", 1)[0].strip()
        match = re.match(r"[A-Za-z0-9][A-Za-z0-9._-]*", line)
        if match:
            names.add(match.group(0).lower().replace("_", "-"))
    return names


def test_image_installs_pandas_for_parity_harness() -> None:
    requirements = _requirements_installed_by_image()
    assert "pandas" in _requirement_names(requirements)


def test_pandas_requirement_is_pinned_or_bounded() -> None:
    requirements = _requirements_installed_by_image()
    (line,) = [
        ln.split("#", 1)[0].strip()
        for ln in requirements.splitlines()
        if ln.strip().lower().startswith("pandas")
    ]
    assert "==" in line or "<" in line, f"pandas must be pinned or upper-bounded: {line!r}"


@pytest.mark.parametrize("name", ["deltalake", "duckdb", "pyarrow"])
def test_image_lake_stack_is_pinned_exactly(name: str) -> None:
    """CI and the image install this file, so an exact pin keeps a new upstream
    release out of both until someone raises it."""
    lines = [ln.split("#", 1)[0].strip() for ln in _requirements_installed_by_image().splitlines()]
    (line,) = [ln for ln in lines if _requirement_names(ln) == {name}]
    assert re.fullmatch(rf"{name}==\d+(\.\d+)+", line), f"{name} must be pinned exactly: {line!r}"


def test_name_parser_ignores_comments_and_case() -> None:
    names = _requirement_names("# pandas\nPandas==2.2.3  # harness\n\nduckdb>=1.1,<2.0\n")
    assert names == {"pandas", "duckdb"}
