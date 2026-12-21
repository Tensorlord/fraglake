"""Static config checks for the cs-gold-dbt image.

These tests parse pipeline/docker/Dockerfile.gold-dbt directly (no Docker daemon
required). They assert INVARIANTS (pins from requirements-dbt.txt, extensions baked
at build time, no runtime pip) rather than incidental cardinalities. The compose
service that ran this image ad hoc was retired with the local stack;
lake_runs builds and runs the image on the home server.
"""

from __future__ import annotations

from pathlib import Path

import pytest

PIPELINE_DIR = Path(__file__).resolve().parents[2]
DOCKERFILE_PATH = PIPELINE_DIR / "docker" / "Dockerfile.gold-dbt"


@pytest.fixture(scope="module")
def dockerfile_text() -> str:
    return DOCKERFILE_PATH.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# AC1: image built from docker/Dockerfile.gold-dbt, deps baked at build time
# ---------------------------------------------------------------------------
def test_dockerfile_exists_and_bakes_pinned_deps(dockerfile_text: str) -> None:
    assert "FROM python:3.12-slim" in dockerfile_text
    assert "requirements-dbt.txt" in dockerfile_text
    # The single source of truth for pins is requirements-dbt.txt itself --
    # this Dockerfile must not duplicate/hardcode a dbt-core/dbt-duckdb version.
    assert "dbt-core==" not in dockerfile_text
    assert "dbt-duckdb==" not in dockerfile_text


def test_dockerfile_bakes_extensions_no_runtime_download(dockerfile_text: str) -> None:
    for ext in ("httpfs", "delta", "postgres"):
        assert f"INSTALL {ext}" in dockerfile_text, f"missing INSTALL {ext} at build time"
        assert f"LOAD {ext}" in dockerfile_text, f"missing LOAD {ext} at build time"
    # The extension bake must happen at build time (inside a RUN), never deferred
    # to the entrypoint/CMD (which would be a runtime download).
    entrypoint_and_cmd = "\n".join(
        line
        for line in dockerfile_text.splitlines()
        if line.strip().startswith(("ENTRYPOINT", "CMD"))
    )
    assert "INSTALL" not in entrypoint_and_cmd


def test_dockerfile_has_no_runtime_pip_install(dockerfile_text: str) -> None:
    """No `pip install` may run outside a build-time RUN layer."""
    entrypoint_and_cmd = "\n".join(
        line
        for line in dockerfile_text.splitlines()
        if line.strip().startswith(("ENTRYPOINT", "CMD"))
    )
    assert "pip install" not in entrypoint_and_cmd


def test_dockerfile_takes_the_silver_libraries_from_the_silver_image(dockerfile_text: str) -> None:
    """A silver-gold lake run calls silver's ``python`` in /opt/silver-venv (lake_runs/layout.py)."""
    assert "FROM ${SILVER_IMAGE} AS silver" in dockerfile_text
    assert "python -m venv /opt/silver-venv" in dockerfile_text
    assert (
        "COPY --from=silver /usr/local/lib/python3.12/site-packages/ "
        "/opt/silver-venv/lib/python3.12/site-packages/"
    ) in dockerfile_text
    assert "COPY --from=silver /root/.duckdb/extensions/ /root/.duckdb/extensions/" in dockerfile_text
