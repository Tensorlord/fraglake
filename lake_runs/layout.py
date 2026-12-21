"""Paths inside a run container: where the launcher mounts things and the supervisor finds them."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

SECRETS_DIR = "/run/secrets/cs-platform"
HOME_DIR = "/tmp/home"
RUNNER_DIR = "/opt/lake-runs"


@dataclass(frozen=True)
class ContainerLayout:
    # silver_dir's parent is the repository root of ``python -m silver.groundtruth_replay``.
    silver_dir: Path = Path("/opt/silver")
    pipeline_dir: Path = Path("/opt/CS_data_pipeline")
    common_dir: Path = Path("/opt/cs-platform-common")
    gold_dir: Path = Path("/opt/gold")
    # The silver libraries of the gold image, apart from gold's (a silver-gold run).
    silver_libraries_dir: Path = Path("/opt/silver-venv")
    # Host disk: status, logs and reports of the run.
    run_dir: Path = Path("/run/lake-run")
    # Host disk: DuckDB spill and database files, emptied when the run ends.
    work_dir: Path = Path("/work")
    # Container tmpfs: nothing under it ever reaches the host disk.
    temporary_dir: Path = Path("/tmp/lake-run")
    # DuckDB extensions installed when the image was built.
    baked_extensions_dir: Path = Path("/root/.duckdb/extensions")
