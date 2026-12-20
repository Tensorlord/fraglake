from __future__ import annotations

import json
import sys
from collections import namedtuple
from pathlib import Path

import pytest
from scripts.benchmarks import query_engine_resource_evidence as resource_evidence


def test_memory_probe_accepts_observed_peak_when_cgroup_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(resource_evidence, "_read_cgroup_memory_limit", lambda: None)

    probe = resource_evidence.memory_limit_probe(
        "4gb",
        observed_peak_memory_bytes=3 * 1024**3,
        observed_peak_memory_source="docker_stats",
    )

    assert probe.status == "observed_within_limit"
    assert probe.evidence["memory_evidence_mode"] == "observed_peak"
    assert probe.evidence["observed_peak_memory_source"] == "docker_stats"
    assert probe.evidence["observed_peak_memory_within_limit"] is True


def test_memory_probe_blocks_observed_peak_above_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(resource_evidence, "_read_cgroup_memory_limit", lambda: None)

    probe = resource_evidence.memory_limit_probe(
        "4gb",
        observed_peak_memory_bytes=5 * 1024**3,
        observed_peak_memory_source="docker_stats",
    )

    assert probe.status == "exceeded"
    assert probe.evidence["observed_peak_memory_within_limit"] is False


def test_disk_footprint_probe_records_large_filesystem_without_blocker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    usage = namedtuple("usage", ["total", "used", "free"])
    monkeypatch.setattr(
        "scripts.benchmarks.query_engine_resource_evidence.shutil.disk_usage",
        lambda _path: usage(total=500 * 1000**3, used=12 * 1000**3, free=488 * 1000**3),
    )

    probe = resource_evidence.disk_footprint_probe("4gb", tmp_path, slop_bytes=1024**3)

    assert probe.name == "disk_footprint"
    assert probe.status == "observed"
    assert probe.evidence["disk_capacity_within_profile"] is False
    assert probe.evidence["observed_total_exceeds_profile"] is True
    assert probe.evidence["disk_evidence_mode"] == "observed_footprint"


def test_resource_evidence_gate_allows_large_disk_when_memory_peak_fits(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(resource_evidence, "_read_cgroup_memory_limit", lambda: None)
    output = tmp_path / "resource_evidence.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "query_engine_resource_evidence.py",
            "--profile",
            "4gb",
            "--quota-root",
            str(tmp_path),
            "--observed-peak-memory-bytes",
            str(3 * 1024**3),
            "--observed-peak-memory-source",
            "docker_stats",
            "--output",
            str(output),
            "--fail-on-blockers",
        ],
    )

    assert resource_evidence.main() == 0

    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["blockers"] == []
    assert payload["memory_profile_satisfied"] is True
    assert payload["disk_footprint_recorded"] is True
    assert payload["resource_limits_enforced"] is False
