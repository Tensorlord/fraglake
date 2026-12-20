"""Release identity and ``release.json``: which sources a delivered release is made of.

A release id is ``<yyyymmdd>t<hhmmss>z-<commit12>``: the newest commit time (UTC) among the public
commit and the layers, then the public commit, then, for a release with layers or a caller's stack,
a digest of them. Ids sort by the age of the newest source, the same sources give the same id (a
repeated delivery reuses the release) and different sources give different ids. A release delivered
before release ids existed is named by its 40-digit commit and has a version 1 manifest.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

from platform_release.stack_definition import StackDefinition

MANIFEST_FILE = "release.json"
MANIFEST_VERSION = 2
_DIGEST_LENGTH = 12
_COMMIT = re.compile(r"[0-9a-f]{40}")
_RELEASE_ID = re.compile(r"[0-9]{8}t[0-9]{6}z-[0-9a-f]{12}(-[0-9a-f]{12})?")
# No '.', so a layer is never '..', 'release.json' or a partial directory.
_LAYER_NAME = re.compile(r"[a-z][a-z0-9_-]*")


class ManifestError(ValueError):
    """A ``release.json`` that does not describe its release."""


def is_commit(text: object) -> bool:
    return isinstance(text, str) and _COMMIT.fullmatch(text) is not None


def is_release_id(text: object) -> bool:
    return is_commit(text) or (isinstance(text, str) and _RELEASE_ID.fullmatch(text) is not None)


def is_layer_name(text: object) -> bool:
    return isinstance(text, str) and _LAYER_NAME.fullmatch(text) is not None


def new_release_id(
    commit: str,
    source_time: int,
    layers: Mapping[str, tuple[str, str]],
    stack: StackDefinition,
) -> str:
    """``layers`` maps each name to its commit and the digest of its archive."""
    release_id = f"{datetime.fromtimestamp(source_time, UTC):%Y%m%dt%H%M%Sz}-{commit[:12]}"
    if layers or stack != StackDefinition():
        content = json.dumps(
            {"layers": dict(layers), "stack": dataclasses.asdict(stack)}, sort_keys=True
        )
        release_id += f"-{hashlib.sha256(content.encode('utf-8')).hexdigest()[:_DIGEST_LENGTH]}"
    return release_id


@dataclass(frozen=True)
class ReleaseManifest:
    release_id: str
    commit: str
    # Layer name to the commit its archive was made from.
    layers: dict[str, str] = field(default_factory=dict)
    stack: StackDefinition = StackDefinition()

    def render(self) -> str:
        return json.dumps({"version": MANIFEST_VERSION, **dataclasses.asdict(self)})


def parse(text: str, release_id: str) -> ReleaseManifest:
    """The ``release.json`` of the release directory ``release_id``."""
    try:
        document = json.loads(text)
        version = document["version"]
        commit = document["commit"]
        if version == 1:
            # Delivered before release ids: the release is named by its commit.
            named, layers, stack = commit, {}, StackDefinition()
        elif version == MANIFEST_VERSION:
            named = document["release_id"]
            layers = dict(document["layers"])
            stack = StackDefinition(**document["stack"])
        else:
            raise ValueError(f"unsupported version {version!r}")
        if named != release_id or not is_release_id(release_id):
            raise ValueError("it does not name this release")
        if not is_commit(commit):
            raise ValueError("'commit' is not a full commit")
        if not all(is_layer_name(name) and is_commit(sha) for name, sha in layers.items()):
            raise ValueError("'layers' must map layer names to full commits")
    except (ValueError, KeyError, TypeError) as exc:
        raise ManifestError(
            f"{MANIFEST_FILE} of release {release_id} is unusable: {exc!r}"
        ) from exc
    return ReleaseManifest(release_id, commit, layers, stack)


def own_release_id(text: str) -> str:
    """The release id in the ``release.json`` of the tree a program runs from."""
    try:
        document = json.loads(text)
        release_id = document["commit" if document["version"] == 1 else "release_id"]
    except (ValueError, KeyError, TypeError) as exc:
        raise ManifestError(f"{MANIFEST_FILE} is unusable: {exc!r}") from exc
    return parse(text, release_id).release_id
