"""The model registry: one JSON file per promoted model in a directory of the git checkout.

A registry file is ``<registry directory>/<content id>.json`` with members ``schema_version,
content_id, digest, release, aliases, metrics{evaluation_month, log_loss, references},
gate_report{content_id, passed}``. Only models are promoted, so a reference names the registry as
``model``: ``model@production`` (an alias) or ``model@1.2.0`` (a release).

``promote`` gives a stored model a release number and aliases. A model promoted for the first time
needs a passed gate report in the store (the newest ``gate-report`` version that lists the model as
an input decides) and a release number above every release in the registry. Promoting a model
again under its own release only moves aliases to it, which is how a rollback is done. An alias
names one model: promoting it to a model takes it from the one that held it. The registry files are
the whole result; committing them is the caller's step.

Gate report contract (written by the producer of the gate report): a ``gate-report`` version whose
inputs list the model, with ``facts.passed`` (boolean) and, when it passed, ``facts.metrics`` in
the registry's ``metrics`` form.
"""

from __future__ import annotations

import json
import math
import os
import re
import secrets
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cs_platform_common.artifact_store.canonical import parse_strict_json
from cs_platform_common.artifact_store.errors import ArtifactStoreError, require
from cs_platform_common.artifact_store.identity import MODEL_KIND, is_sha256, kind_of
from cs_platform_common.artifact_store.manifest import VersionManifest
from cs_platform_common.artifact_store.store import ArtifactStore

__all__ = [
    "GATE_REPORT_KIND",
    "REGISTRY_NAME",
    "REGISTRY_SCHEMA_VERSION",
    "GateReportRef",
    "Metrics",
    "PromotionResult",
    "RegistryEntry",
    "find_gate_report",
    "is_alias",
    "is_release",
    "promote",
    "read_registry",
    "resolve",
]

REGISTRY_SCHEMA_VERSION = 1
REGISTRY_NAME = MODEL_KIND
GATE_REPORT_KIND = "gate-report"
_SUFFIX = ".json"
_MAXIMUM_FILE_BYTES = 1024 * 1024
_RELEASE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
_ALIAS = re.compile(r"[a-z][a-z0-9]*(-[a-z0-9]+)*")
_MAXIMUM_ALIAS_CHARACTERS = 40
_MONTH = re.compile(r"\d{4}-(0[1-9]|1[0-2])")
_REFERENCE_NAME = re.compile(r"[a-z][a-z0-9_]*")
_INVALID = "registry_file_invalid"
_ENTRY_MEMBERS = frozenset(
    {"schema_version", "content_id", "digest", "release", "aliases", "metrics", "gate_report"}
)
_METRIC_MEMBERS = frozenset({"evaluation_month", "log_loss", "references"})


def is_release(text: object) -> bool:
    """``MAJOR.MINOR.PATCH`` of whole numbers without leading zeros."""
    return isinstance(text, str) and _RELEASE.fullmatch(text) is not None


def is_alias(text: object) -> bool:
    """Lowercase letters, digits and single hyphens, beginning with a letter."""
    return (
        isinstance(text, str)
        and len(text) <= _MAXIMUM_ALIAS_CHARACTERS
        and _ALIAS.fullmatch(text) is not None
    )


def _release_order(release: str) -> tuple[int, ...]:
    return tuple(int(part) for part in release.split("."))


def _is_number(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(value)  # type: ignore[arg-type]


@dataclass(frozen=True)
class Metrics:
    """The candidate's evaluation: its month, its log loss and the references' log losses."""

    evaluation_month: str
    log_loss: float
    references: Mapping[str, float]

    @classmethod
    def from_document(cls, value: object, refusal: str) -> Metrics:
        require(
            isinstance(value, dict) and set(value) == _METRIC_MEMBERS,
            refusal,
            f"metrics do not hold exactly {', '.join(sorted(_METRIC_MEMBERS))}",
        )
        assert isinstance(value, dict)
        month, log_loss = value["evaluation_month"], value["log_loss"]
        references = value["references"]
        require(
            isinstance(month, str) and _MONTH.fullmatch(month) is not None,
            refusal,
            "metrics.evaluation_month is not YYYY-MM",
        )
        require(_is_number(log_loss), refusal, "metrics.log_loss is not a finite number")
        require(
            isinstance(references, dict)
            and all(
                isinstance(name, str) and _REFERENCE_NAME.fullmatch(name) and _is_number(number)
                for name, number in references.items()
            ),
            refusal,
            "metrics.references is not an object of reference names and finite numbers",
        )
        return cls(month, float(log_loss), dict(sorted(references.items())))

    def to_document(self) -> dict[str, Any]:
        return {
            "evaluation_month": self.evaluation_month,
            "log_loss": self.log_loss,
            "references": dict(sorted(self.references.items())),
        }


@dataclass(frozen=True)
class GateReportRef:
    content_id: str
    passed: bool


@dataclass(frozen=True)
class RegistryEntry:
    """One promoted model."""

    content_id: str
    digest: str
    release: str
    aliases: tuple[str, ...]
    metrics: Metrics
    gate_report: GateReportRef

    def to_document(self) -> dict[str, Any]:
        return {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            "content_id": self.content_id,
            "digest": self.digest,
            "release": self.release,
            "aliases": sorted(self.aliases),
            "metrics": self.metrics.to_document(),
            "gate_report": {
                "content_id": self.gate_report.content_id,
                "passed": self.gate_report.passed,
            },
        }

    def with_aliases(self, aliases: Iterable[str]) -> RegistryEntry:
        return RegistryEntry(
            self.content_id,
            self.digest,
            self.release,
            tuple(sorted(set(aliases))),
            self.metrics,
            self.gate_report,
        )


def _encode(entry: RegistryEntry) -> bytes:
    text = json.dumps(entry.to_document(), indent=1, sort_keys=True, allow_nan=False)
    return (text + "\n").encode("utf-8")


def _parse_entry(content: bytes) -> RegistryEntry:
    require(len(content) <= _MAXIMUM_FILE_BYTES, _INVALID, "larger than a registry file may be")
    document = parse_strict_json(content, _INVALID)
    require(
        isinstance(document, dict) and set(document) == _ENTRY_MEMBERS,
        _INVALID,
        f"does not hold exactly {', '.join(sorted(_ENTRY_MEMBERS))}",
    )
    require(
        type(document["schema_version"]) is int
        and document["schema_version"] == REGISTRY_SCHEMA_VERSION,
        _INVALID,
        f"schema_version is not {REGISTRY_SCHEMA_VERSION}",
    )
    identifier, digest = document["content_id"], document["digest"]
    try:
        kind = kind_of(identifier)
    except ArtifactStoreError:
        kind = None
    require(kind == MODEL_KIND, _INVALID, f"{identifier!r} is not the content id of a model")
    require(
        is_sha256(digest) and identifier.endswith("-" + digest[:8]),
        _INVALID,
        "the content id is not that of the digest",
    )
    require(is_release(document["release"]), _INVALID, "release is not MAJOR.MINOR.PATCH")
    aliases = document["aliases"]
    require(
        isinstance(aliases, list)
        and all(is_alias(alias) for alias in aliases)
        and aliases == sorted(set(aliases)),
        _INVALID,
        "aliases are not a sorted list of distinct aliases",
    )
    gate = document["gate_report"]
    require(
        isinstance(gate, dict) and set(gate) == {"content_id", "passed"},
        _INVALID,
        "gate_report does not hold exactly content_id, passed",
    )
    try:
        gate_kind = kind_of(gate["content_id"])
    except ArtifactStoreError:
        gate_kind = None
    require(gate_kind == GATE_REPORT_KIND, _INVALID, "gate_report.content_id is not a gate report")
    require(gate["passed"] is True, _INVALID, "a promoted model's gate report must have passed")
    return RegistryEntry(
        content_id=identifier,
        digest=digest,
        release=document["release"],
        aliases=tuple(aliases),
        metrics=Metrics.from_document(document["metrics"], _INVALID),
        gate_report=GateReportRef(gate["content_id"], True),
    )


def _require_unambiguous(entries: Iterable[RegistryEntry]) -> None:
    """A release and an alias each name at most one model."""
    owners: dict[str, str] = {}
    for entry in entries:
        for refusal, reference in (
            ("registry_release_duplicate", entry.release),
            *(("registry_alias_duplicate", alias) for alias in entry.aliases),
        ):
            require(
                reference not in owners,
                refusal,
                f"{REGISTRY_NAME}@{reference} names both {owners.get(reference)} "
                f"and {entry.content_id}",
            )
            owners[reference] = entry.content_id


def read_registry(directory: Path) -> dict[str, RegistryEntry]:
    """Every registry file by content id; a missing directory is an empty registry.

    The directory's parent must exist (a misconfigured path is refused rather than read as empty).
    Anything in the directory that is not a valid registry file under its own name is refused.
    """
    directory = Path(directory)
    require(
        directory.parent.is_dir(),
        "registry_unavailable",
        f"{directory} cannot be a registry: its parent directory does not exist",
    )
    if not directory.exists():
        return {}
    require(directory.is_dir(), "registry_unavailable", f"{directory} is not a directory")
    entries: dict[str, RegistryEntry] = {}
    for path in sorted(directory.iterdir()):
        require(
            not path.is_symlink() and path.is_file() and path.suffix == _SUFFIX,
            "registry_stray_entry",
            path.name,
        )
        with path.open("rb") as stream:
            content = stream.read(_MAXIMUM_FILE_BYTES + 1)
        try:
            entry = _parse_entry(content)
        except ArtifactStoreError as error:
            raise ArtifactStoreError(error.name, f"{path.name}: {error.detail}") from None
        require(
            path.name == entry.content_id + _SUFFIX,
            "registry_file_name",
            f"{path.name} holds the entry of {entry.content_id}",
        )
        entries[entry.content_id] = entry
    _require_unambiguous(entries.values())
    return entries


def resolve(directory: Path, reference: str) -> RegistryEntry:
    """The registry entry ``model@<alias>`` or ``model@<release>`` names."""
    name, separator, label = reference.partition("@")
    require(
        separator == "@" and name == REGISTRY_NAME and (is_alias(label) or is_release(label)),
        "reference_invalid",
        f"{reference!r} is not {REGISTRY_NAME}@<alias> or {REGISTRY_NAME}@<release>",
    )
    for entry in read_registry(directory).values():
        if label == entry.release or label in entry.aliases:
            return entry
    raise ArtifactStoreError("reference_unknown", f"the registry has no {reference}")


def find_gate_report(store: ArtifactStore, model: VersionManifest) -> VersionManifest | None:
    """The newest stored gate report that lists ``model`` (same digest) as an input, or None."""
    reference = model.as_input()
    judging = [
        manifest for manifest in store.versions([GATE_REPORT_KIND]) if reference in manifest.inputs
    ]
    return max(judging, key=lambda item: (item.created_at, item.content_id), default=None)


@dataclass(frozen=True)
class PromotionResult:
    content_id: str
    release: str
    aliases: tuple[str, ...]
    previous_release: str | None
    files_changed: tuple[Path, ...]


def _replace(path: Path, content: bytes) -> None:
    """Write one registry file whole or not at all; the partial file lies outside the registry."""
    partial = path.parent.parent / f".{path.name}.{secrets.token_hex(8)}.partial"
    try:
        with open(partial, "xb") as target:
            target.write(content)
        os.replace(partial, path)
    finally:
        partial.unlink(missing_ok=True)


def _record(
    directory: Path, registered: dict[str, RegistryEntry], entry: RegistryEntry
) -> list[Path]:
    """Write ``entry``, taking its aliases from the other entries; those are written first, so a
    registry left half written lacks an alias and never holds one twice."""
    moved = set(entry.aliases)
    changed = [
        other.with_aliases(alias for alias in other.aliases if alias not in moved)
        for identifier, other in sorted(registered.items())
        if identifier != entry.content_id and moved & set(other.aliases)
    ]
    if registered.get(entry.content_id) != entry:
        changed.append(entry)
    _require_unambiguous({**registered, **{item.content_id: item for item in changed}}.values())
    if changed:
        directory.mkdir(exist_ok=True)
    written = []
    for item in changed:
        path = directory / f"{item.content_id}{_SUFFIX}"
        _replace(path, _encode(item))
        written.append(path)
    return written


def _gate_of(store: ArtifactStore, model: VersionManifest) -> tuple[GateReportRef, Metrics]:
    report = find_gate_report(store, model)
    require(
        report is not None,
        "gate_report_missing",
        f"the store holds no gate report of {model.content_id}",
    )
    assert report is not None
    passed = report.facts.get("passed")
    require(
        type(passed) is bool,
        "gate_report_invalid",
        f"{report.content_id}: facts.passed is not a boolean",
    )
    require(passed is True, "gate_report_failed", f"{report.content_id} did not pass")
    try:
        metrics = Metrics.from_document(report.facts.get("metrics"), "gate_report_invalid")
    except ArtifactStoreError as error:
        raise ArtifactStoreError(error.name, f"{report.content_id}: {error.detail}") from None
    return GateReportRef(report.content_id, True), metrics


def promote(
    store: ArtifactStore,
    directory: Path,
    content_id: str,
    *,
    release: str,
    aliases: Iterable[str],
) -> PromotionResult:
    """Give the stored model ``content_id`` the release ``release`` and ``aliases``.

    Refusals (``ArtifactStoreError.name``): ``content_id_invalid``/``not_a_model``,
    ``release_invalid``, ``alias_invalid``, ``version_unknown``, ``gate_report_missing``,
    ``gate_report_failed``, ``gate_report_invalid``, ``release_already_used``,
    ``release_not_after_latest``, ``version_already_promoted`` (another release for a promoted
    model), ``registry_version_differs`` (registry and store disagree on the digest).
    """
    require(kind_of(content_id) == MODEL_KIND, "not_a_model", f"{content_id} is not a model")
    require(is_release(release), "release_invalid", f"{release!r} is not MAJOR.MINOR.PATCH")
    wanted = tuple(sorted(set(aliases)))
    for alias in wanted:
        require(
            is_alias(alias),
            "alias_invalid",
            f"{alias!r}: lowercase letters, digits and single hyphens, beginning with a letter",
        )
    directory = Path(directory)
    registered = read_registry(directory)
    model = store.require_version(content_id)
    latest = max((entry.release for entry in registered.values()), key=_release_order, default=None)
    entry = registered.get(content_id)
    if entry is not None:
        require(
            entry.digest == model.digest,
            "registry_version_differs",
            f"the registry holds {content_id} with digest {entry.digest}, "
            f"the store with {model.digest}",
        )
        require(
            release == entry.release,
            "version_already_promoted",
            f"{content_id} is release {entry.release}: give that release to move aliases to it",
        )
        promoted = entry.with_aliases({*entry.aliases, *wanted})
    else:
        holder = next((item for item in registered.values() if item.release == release), None)
        require(
            holder is None,
            "release_already_used",
            f"{REGISTRY_NAME}@{release} is {holder.content_id if holder else ''}",
        )
        require(
            latest is None or _release_order(release) > _release_order(latest),
            "release_not_after_latest",
            f"{release} does not follow the latest release {latest}",
        )
        gate_report, metrics = _gate_of(store, model)
        promoted = RegistryEntry(
            content_id=content_id,
            digest=model.digest,
            release=release,
            aliases=wanted,
            metrics=metrics,
            gate_report=gate_report,
        )
    changed = _record(directory, registered, promoted)
    return PromotionResult(
        content_id=content_id,
        release=promoted.release,
        aliases=promoted.aliases,
        previous_release=latest,
        files_changed=tuple(changed),
    )
