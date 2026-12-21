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
    # The entities that read the steam id authority from silver, and some tables, use this root.
    assert config["delta"]["silver_base_path"] == SCRATCH
    assert config["bronze"]["base_path"] == "s3a://test-bucket/bronze"
    assert len(calls) == 1
    assert f"--output {SCRATCH}" in calls[0]


def test_without_an_output_prefix_the_root_stays_the_bucket_silver(tmp_path):
    result, calls = run_script(tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr
    assert patched_config(tmp_path)["delta"]["silver_base_path"] == "s3a://test-bucket/silver"
    assert len(calls) == 1
    assert "--output s3a://test-bucket/silver" in calls[0]


def test_one_runner_process_builds_economy_events_first_and_reads_it_for_the_rest(tmp_path):
    result, calls = run_script(tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr
    assert len(calls) == 1
    arguments = calls[0].split()
    entities = arguments[arguments.index("--entities") + 1 :]
    entities = entities[: next(i for i, a in enumerate(entities) if a.startswith("--"))]
    assert entities[0] == "economy_events"
    assert entities.count("economy_events") == 1
    assert entities[-1] == "dq_rejected_maps"
    assert {"kill_events", "player_states", "round_events"} <= set(entities)
    assert "match_metadata" not in entities  # the runner puts it first, once
    assert arguments[arguments.index("--steam-id-authority-source") + 1] == "economy_events"
    # Every entity reads the silver economy table except economy_events itself.
    assert arguments[arguments.index("--steam-id-authority-layer") + 1] == "silver"
    assert arguments[arguments.index("--steam-id-authority-layer-for") + 1] == "economy_events=bronze"
    assert arguments.count("--steam-id-authority-layer-for") == 1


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


def test_a_window_copy_directory_reaches_the_runner(tmp_path):
    result, calls = run_script(tmp_path, SILVER_WINDOW_COPY_DIRECTORY=str(tmp_path / "copy"))

    assert result.returncode == 0, result.stdout + result.stderr
    arguments = calls[0].split()
    assert arguments[arguments.index("--window-copy-directory") + 1] == str(tmp_path / "copy")


def test_without_a_window_copy_directory_the_runner_keeps_none(tmp_path):
    result, calls = run_script(tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "--window-copy-directory" not in calls[0]
