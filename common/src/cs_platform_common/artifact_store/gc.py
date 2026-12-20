"""Retention: delete old versions that no promoted model and no consumer needs.

Models are kept forever. A version of any other kind is collected when it was created more than
``retention_days`` before ``now`` and is not protected. Protected are the versions a promoted model
needs: the registry's models and gate reports and, through the inputs their manifests record, every
version they were made from, directly or through further versions. A consumer whose next run
continues a stored version names it in ``keep``; only the named versions are protected by that, not
their inputs, so the caller names every version it reads. Collecting deletes the objects
that the collected versions list and no remaining version lists, then the manifests of the versions
whose objects are all gone; a run that was stopped or refused is finished by the next one. A
registry or manifest that cannot be read refuses the whole run before anything is deleted. No
version may be stored while ``collect(..., apply=True)`` runs.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from cs_platform_common.artifact_store.errors import require
from cs_platform_common.artifact_store.identity import MODEL_KIND
from cs_platform_common.artifact_store.manifest import VersionManifest, parse_timestamp
from cs_platform_common.artifact_store.registry import RegistryEntry, read_registry
from cs_platform_common.artifact_store.store import ArtifactStore

__all__ = ["CollectionPlan", "CollectionReport", "collect", "plan_collection", "protected_versions"]


@dataclass(frozen=True)
class CollectionPlan:
    versions: tuple[VersionManifest, ...]
    objects: Mapping[str, int]


@dataclass(frozen=True)
class CollectionReport:
    applied: bool
    plan: CollectionPlan
    deleted_versions: tuple[str, ...]
    deleted_objects: tuple[str, ...]
    problems: tuple[str, ...]


def protected_versions(
    manifests: Iterable[VersionManifest], registered: Mapping[str, RegistryEntry]
) -> set[str]:
    """Content ids of the promoted models, their gate reports and everything they were made from."""
    by_id = {manifest.content_id: manifest for manifest in manifests}
    pending = [
        identifier
        for entry in registered.values()
        for identifier in (entry.content_id, entry.gate_report.content_id)
    ]
    protected: set[str] = set()
    while pending:
        identifier = pending.pop()
        if identifier in protected:
            continue
        protected.add(identifier)
        manifest = by_id.get(identifier)
        if manifest is not None:
            pending.extend(ref.content_id for ref in manifest.inputs)
    return protected


def plan_collection(
    manifests: Iterable[VersionManifest],
    registered: Mapping[str, RegistryEntry],
    *,
    now: datetime,
    retention_days: int,
    keep: Collection[str] = (),
) -> CollectionPlan:
    """The versions to collect and, by sha256, the size of every object no other version lists."""
    require(
        type(retention_days) is int and retention_days > 0,
        "retention_invalid",
        "retention_days is not a positive whole number",
    )
    require(now.tzinfo is not None, "timestamp_invalid", "now needs a time zone")
    listed = list(manifests)
    protected = protected_versions(listed, registered) | set(keep)
    cutoff = now - timedelta(days=retention_days)
    collected: list[VersionManifest] = []
    remaining: set[str] = set()
    for manifest in listed:
        if (
            manifest.kind != MODEL_KIND
            and manifest.content_id not in protected
            and parse_timestamp(manifest.created_at) < cutoff
        ):
            collected.append(manifest)
        else:
            remaining.update(entry.sha256 for entry in manifest.files)
    unshared = {
        entry.sha256: entry.size
        for manifest in collected
        for entry in manifest.files
        if entry.sha256 not in remaining
    }
    return CollectionPlan(
        tuple(sorted(collected, key=lambda item: item.content_id)), dict(sorted(unshared.items()))
    )


def collect(
    store: ArtifactStore,
    registry_directory: Path,
    *,
    now: datetime,
    retention_days: int,
    apply: bool,
    keep: Collection[str] = (),
) -> CollectionReport:
    """Plan the collection; with ``apply`` also delete it (objects first, then manifests)."""
    registered = read_registry(registry_directory)
    plan = plan_collection(
        store.versions(), registered, now=now, retention_days=retention_days, keep=keep
    )
    if not apply:
        return CollectionReport(False, plan, (), (), ())
    problems: list[str] = []
    refused_objects = store.delete_objects(plan.objects)
    problems.extend(f"{code}: object {sha256}" for sha256, code in sorted(refused_objects.items()))
    emptied = [
        manifest
        for manifest in plan.versions
        if not any(entry.sha256 in refused_objects for entry in manifest.files)
    ]
    refused_manifests = store.delete_manifests(emptied)
    problems.extend(
        f"{code}: manifest of {identifier}"
        for identifier, code in sorted(refused_manifests.items())
    )
    return CollectionReport(
        applied=True,
        plan=plan,
        deleted_versions=tuple(
            manifest.content_id
            for manifest in emptied
            if manifest.content_id not in refused_manifests
        ),
        deleted_objects=tuple(sha256 for sha256 in plan.objects if sha256 not in refused_objects),
        problems=tuple(problems),
    )
