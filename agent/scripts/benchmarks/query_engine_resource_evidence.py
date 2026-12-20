#!/usr/bin/env python3
"""Collect resource and health evidence for query-engine benchmark prerequisites."""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

RESOURCE_PROFILES: dict[str, dict[str, int]] = {
    "4gb": {
        "memory_limit_bytes": 4 * 1024**3,
        "disk_limit_bytes": 40 * 1000**3,
    },
    "8gb": {
        "memory_limit_bytes": 8 * 1024**3,
        "disk_limit_bytes": 80 * 1000**3,
    },
}


@dataclass
class EvidenceProbe:
    name: str
    status: str
    detail: str
    evidence: dict[str, Any]


def http_probe(name: str, url: str, timeout_seconds: float = 3.0) -> EvidenceProbe:
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout_seconds) as response:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            return EvidenceProbe(
                name=name,
                status="available",
                detail=f"HTTP probe succeeded for {url}",
                evidence={
                    "url": url,
                    "status_code": response.status,
                    "elapsed_ms": elapsed_ms,
                    "body_prefix": response.read(256).decode("utf-8", errors="replace"),
                },
            )
    except (TimeoutError, OSError, urllib.error.URLError) as exc:
        return EvidenceProbe(
            name=name,
            status="missing",
            detail=f"HTTP probe failed for {url}: {exc}",
            evidence={"url": url},
        )


def memory_limit_probe(
    profile: str,
    observed_peak_memory_bytes: int | None = None,
    observed_peak_memory_source: str | None = None,
) -> EvidenceProbe:
    target = RESOURCE_PROFILES[profile]["memory_limit_bytes"]
    cgroup = _read_cgroup_memory_limit()
    evidence: dict[str, Any] = {"target_memory_limit_bytes": target}
    if cgroup is not None:
        evidence["observed_cgroup_memory_limit_bytes"] = cgroup
    if observed_peak_memory_bytes is not None:
        evidence.update(
            {
                "observed_peak_memory_bytes": observed_peak_memory_bytes,
                "observed_peak_memory_source": observed_peak_memory_source or "caller_supplied",
                "observed_peak_memory_within_limit": observed_peak_memory_bytes <= target,
            }
        )

    if observed_peak_memory_bytes is not None and observed_peak_memory_bytes > target:
        status = "exceeded"
        detail = "Observed peak memory exceeded the benchmark target."
        evidence["memory_evidence_mode"] = "observed_peak"
    elif cgroup is not None and cgroup <= target:
        status = "enforced"
        detail = "Readable cgroup memory limit is at or below the benchmark target."
        evidence["memory_evidence_mode"] = "cgroup_enforced"
    elif observed_peak_memory_bytes is not None:
        status = "observed_within_limit"
        detail = (
            "No enforced memory limit was required for this evidence path; observed peak "
            "memory stayed at or below the benchmark target."
        )
        evidence["memory_evidence_mode"] = "observed_peak"
    elif cgroup is None:
        status = "not_observed"
        detail = (
            "No Linux cgroup memory limit was readable and no observed peak memory value "
            "was supplied."
        )
        evidence["memory_evidence_mode"] = "none"
    else:
        status = "not_enforced"
        detail = "Readable cgroup memory limit is above the benchmark target."
        evidence["memory_evidence_mode"] = "cgroup_not_enforced"

    return EvidenceProbe(
        name="memory_limit",
        status=status,
        detail=detail,
        evidence=evidence,
    )


def disk_footprint_probe(profile: str, quota_root: Path, slop_bytes: int) -> EvidenceProbe:
    target = RESOURCE_PROFILES[profile]["disk_limit_bytes"]
    if not quota_root.exists():
        return EvidenceProbe(
            name="disk_footprint",
            status="missing",
            detail=f"Disk evidence root does not exist: {quota_root}",
            evidence={
                "disk_root": str(quota_root),
                "target_disk_profile_bytes": target,
            },
        )
    usage = shutil.disk_usage(quota_root)
    capacity_within_profile = usage.total <= target + slop_bytes
    return EvidenceProbe(
        name="disk_footprint",
        status="observed",
        detail=(
            "Disk footprint and filesystem capacity were recorded. Filesystem capacity "
            "is compared with the benchmark profile, but disk capacity is not a hard "
            "readiness blocker."
        ),
        evidence={
            "disk_root": str(quota_root),
            "target_disk_profile_bytes": target,
            "allowed_slop_bytes": slop_bytes,
            "disk_capacity_within_profile": capacity_within_profile,
            "observed_total_bytes": usage.total,
            "observed_used_bytes": usage.used,
            "observed_free_bytes": usage.free,
            "observed_total_exceeds_profile": not capacity_within_profile,
            "disk_evidence_mode": "observed_footprint",
        },
    )


def _read_cgroup_memory_limit() -> int | None:
    candidates = [
        Path("/sys/fs/cgroup/memory.max"),
        Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
    ]
    for candidate in candidates:
        try:
            value = candidate.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if not value or value == "max":
            continue
        try:
            parsed = int(value)
        except ValueError:
            continue
        if parsed > 0:
            return parsed
    return None


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Collect resource-limit and engine health evidence for benchmark setup.",
    )
    parser.add_argument("--profile", default="4gb", choices=sorted(RESOURCE_PROFILES))
    parser.add_argument(
        "--quota-root",
        required=True,
        help="Benchmark data/artifact root used for disk footprint evidence.",
    )
    parser.add_argument(
        "--output",
        default="artifacts/benchmarks/prereqs/resource_evidence.json",
        help="JSON evidence output path.",
    )
    parser.add_argument(
        "--disk-slop-bytes",
        type=int,
        default=1024**3,
        help="Allowed filesystem size overhead above the nominal disk target.",
    )
    parser.add_argument(
        "--observed-peak-memory-bytes",
        type=int,
        help=(
            "Peak memory observed during the benchmark run. When supplied, staying at or "
            "below the profile target satisfies the memory bottleneck evidence even if "
            "this process cannot read an enforced cgroup limit."
        ),
    )
    parser.add_argument(
        "--observed-peak-memory-source",
        help="Human-readable source for --observed-peak-memory-bytes, such as docker_stats.",
    )
    parser.add_argument(
        "--trino-url",
        default=os.getenv("TRINO_URL", "http://127.0.0.1:18088/v1/info"),
    )
    parser.add_argument(
        "--clickhouse-url",
        default=os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123/ping"),
    )
    parser.add_argument("--expect-trino", action="store_true")
    parser.add_argument("--expect-clickhouse", action="store_true")
    parser.add_argument("--fail-on-blockers", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    probes = [
        memory_limit_probe(
            args.profile,
            args.observed_peak_memory_bytes,
            args.observed_peak_memory_source,
        ),
        disk_footprint_probe(args.profile, Path(args.quota_root), args.disk_slop_bytes),
    ]
    if args.expect_trino:
        probes.append(http_probe("trino_http", args.trino_url))
    if args.expect_clickhouse:
        probes.append(http_probe("clickhouse_http", args.clickhouse_url))

    blocking_statuses = {"missing", "not_enforced", "not_observed", "exceeded", "error"}
    blockers = [probe.name for probe in probes if probe.status in blocking_statuses]
    memory_probe = next(probe for probe in probes if probe.name == "memory_limit")
    disk_probe = next(probe for probe in probes if probe.name == "disk_footprint")
    payload = {
        "profile": args.profile,
        "generated_at_epoch": int(time.time()),
        "platform": platform.platform(),
        "target_resource_profile": RESOURCE_PROFILES[args.profile],
        "probes": [asdict(probe) for probe in probes],
        "blockers": blockers,
        "resource_limits_enforced": (
            memory_probe.status == "enforced"
            and bool(disk_probe.evidence.get("disk_capacity_within_profile"))
        ),
        "memory_profile_satisfied": memory_probe.status
        in {"enforced", "observed_within_limit"},
        "disk_footprint_recorded": disk_probe.status == "observed",
        "disk_capacity_enforced": bool(disk_probe.evidence.get("disk_capacity_within_profile")),
        "engine_health_available": {
            probe.name: probe.status == "available"
            for probe in probes
            if probe.name in {"trino_http", "clickhouse_http"}
        },
    }
    write_json(Path(args.output), payload)
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 2 if args.fail_on_blockers and blockers else 0


if __name__ == "__main__":
    raise SystemExit(main())
