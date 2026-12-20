"""``docker/run_silver_window.sh``: the output prefix is the silver root of the whole run.

The script runs under bash with a stub ``python`` that records every invocation and keeps a copy of
the config it was given. The input config is the checked-in ``config_local.yaml``.
"""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.skipif(
    os.name != "posix", reason="runs the container entrypoint under bash"
)

SILVER = Path(__file__).resolve().parents[1]
SCRIPT = SILVER / "docker" / "run_silver_window.sh"
CHECKED_IN_CONFIG = SILVER / "pipeline" / "config_local.yaml"
SCRATCH = "s3a://test-bucket/scratch/lake-runs/smoke/silver"

STUB_PYTHON = """#!/bin/sh
echo "$*" >> "$STUB_DIR/calls.txt"
while [ $# -gt 0 ]; do
    if [ "$1" = "--config" ]; then cp "$2" "$STUB_DIR/config.yaml"; fi
    shift
done
"""


def run_script(tmp_path, config=CHECKED_IN_CONFIG, **overrides):
    stub = tmp_path / "bin" / "python"
    stub.parent.mkdir()
    stub.write_text(STUB_PYTHON)
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR)
    config_copy = tmp_path / "input_config.yaml"
    shutil.copy(config, config_copy)
    env = {
        "PATH": f"{stub.parent}{os.pathsep}{os.environ['PATH']}",
        "STUB_DIR": str(tmp_path),
        "CS_SECRETS_DIR": str(tmp_path / "no-secrets"),
        "SILVER_CONFIG_FILE": str(config_copy),
        "MATCH_DATE_FROM": "2026-04-11",
        "MATCH_DATE_TO": "2026-04-11",
        "DUCKDB_THREADS": "2",
        "DUCKDB_MEMORY_LIMIT": "6GB",
        "DUCKDB_TEMP_DIRECTORY": str(tmp_path / "spill"),
        "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
        "OVH_S3_ACCESS_KEY_ID": "test-key",
        "OVH_S3_SECRET_ACCESS_KEY": "test-secret",
        "OVH_S3_BUCKET": "test-bucket",
        "OVH_S3_REGION": "test",
        **overrides,
    }
    result = subprocess.run(
        ["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60
    )
    calls = (
        (tmp_path / "calls.txt").read_text().splitlines()
        if (tmp_path / "calls.txt").exists()
        else []
    )
    return result, calls


def patched_config(tmp_path):
    return yaml.safe_load((tmp_path / "config.yaml").read_text(encoding="utf-8"))


def test_the_config_silver_root_follows_a_scratch_output(tmp_path):
    result, calls = run_script(tmp_path, SILVER_OUTPUT_PREFIX=SCRATCH)

    assert result.returncode == 0, result.stdout + result.stderr
    config = patched_config(tmp_path)
    # Phase A2 reads the steam id authority from, and some tables default to, this root.
    assert config["delta"]["silver_base_path"] == SCRATCH
    assert config["bronze"]["base_path"] == "s3a://test-bucket/bronze"
    assert len(calls) == 2
    assert all(f"--output {SCRATCH}" in call for call in calls)


def test_without_an_output_prefix_the_root_stays_the_bucket_silver(tmp_path):
    result, calls = run_script(tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr
    assert patched_config(tmp_path)["delta"]["silver_base_path"] == "s3a://test-bucket/silver"
    assert all("--output s3a://test-bucket/silver" in call for call in calls)


def test_date_selection_gets_the_same_silver_root(tmp_path):
    result, calls = run_script(
        tmp_path, SILVER_OUTPUT_PREFIX=SCRATCH, SILVER_SELECT_MODE="backfill"
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert patched_config(tmp_path)["delta"]["silver_base_path"] == SCRATCH
    assert len(calls) == 1
    assert "pipeline.window_selection" in calls[0]


def test_a_config_whose_silver_root_cannot_be_set_stops_before_any_phase(tmp_path):
    broken = tmp_path / "without_root.yaml"
    document = yaml.safe_load(CHECKED_IN_CONFIG.read_text(encoding="utf-8"))
    del document["delta"]["silver_base_path"]
    broken.write_text(yaml.safe_dump(document), encoding="utf-8")

    result, calls = run_script(tmp_path, config=broken, SILVER_OUTPUT_PREFIX=SCRATCH)

    assert result.returncode != 0
    assert "silver_base_path" in result.stdout + result.stderr
    assert calls == []
