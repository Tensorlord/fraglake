"""Invariants on the checked-in Delta table properties manifest.

These are static assertions against silver/pipeline/delta_table_properties.yaml
(the single source of truth the driver script, the compaction,
and the recurring maintenance all read) -- no MinIO/Delta connection
required. They intentionally assert properties/ranges/cross-references, not
hardcoded literals that would drift if the manifest is retuned later.
"""
from __future__ import annotations

import re

from silver.maintenance.set_silver_table_properties import PROPERTIES_MANIFEST, load_properties
from silver.maintenance.vacuum_silver_orphans import RETENTION_HOURS

MIB = 1024 * 1024
_INTERVAL_HOURS_RE = re.compile(r"^interval (\d+) hours$")

REQUIRED_KEYS = {
    "delta.targetFileSize",
    "delta.deletedFileRetentionDuration",
    "delta.logRetentionDuration",
    "delta.checkpointInterval",
}


def _interval_hours(value: str) -> int:
    match = _INTERVAL_HOURS_RE.match(value)
    assert match, f"expected a 'interval N hours' string, got {value!r}"
    return int(match.group(1))


def test_manifest_file_exists():
    assert PROPERTIES_MANIFEST.exists(), (
        f"{PROPERTIES_MANIFEST} is the checked-in single source of truth for "
        "silver Delta table properties and must exist"
    )


def test_manifest_carries_every_required_property():
    properties = load_properties()
    missing = REQUIRED_KEYS - properties.keys()
    assert not missing, f"manifest is missing required properties: {missing}"


def test_target_file_size_is_within_the_compaction_band():
    """AC1: targetFileSize must match the 128-256 MiB band the
    compaction task is scoped to -- assert the bound, not one exact value, so
    a future retune within the band doesn't need a test edit."""
    properties = load_properties()
    target_bytes = int(properties["delta.targetFileSize"])
    assert 128 * MIB <= target_bytes <= 256 * MIB, (
        f"delta.targetFileSize={target_bytes} bytes is outside the 128-256 MiB "
        "band the compaction is scoped to"
    )


def test_deleted_file_retention_matches_the_epic_vacuum_retention():
    """AC1: deletedFileRetentionDuration must be consistent with the 168h
    vacuum retention the epic standardises on -- compared against
    the RETENTION_HOURS constant (the other half of that epic
    standard) rather than a second hardcoded 168 literal, so the two can
    never silently drift apart."""
    properties = load_properties()
    hours = _interval_hours(properties["delta.deletedFileRetentionDuration"])
    assert hours == RETENTION_HOURS


def test_log_retention_outlives_deleted_file_retention():
    """Delta protocol invariant: log/checkpoint retention must be >= tombstone
    retention, or a checkpoint can be cleaned up while it still references a
    live tombstone."""
    properties = load_properties()
    deleted_hours = _interval_hours(properties["delta.deletedFileRetentionDuration"])
    log_hours = _interval_hours(properties["delta.logRetentionDuration"])
    assert log_hours >= deleted_hours


def test_checkpoint_interval_is_a_positive_integer():
    properties = load_properties()
    interval = int(properties["delta.checkpointInterval"])
    assert interval > 0
