"""Release layers: source archives a caller adds, each unpacked to ``<release>/<name>/``.

A layer is the uncompressed tar ``git archive`` writes: it names its commit in the global header and
holds only files and directories inside its root. It is checked here, before anything is sent, so
the host never unpacks a member that would land outside the layer.
"""

from __future__ import annotations

import hashlib
import io
import tarfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

from platform_release.release_manifest import is_commit, is_layer_name


class LayerError(ValueError):
    """A layer argument or its archive cannot be delivered."""


@dataclass(frozen=True)
class Layer:
    name: str
    commit: str
    commit_time: int
    archive: bytes = field(repr=False)
    # Paths of the files, relative to the layer's root.
    files: frozenset[str] = field(repr=False)

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.archive).hexdigest()


def _load(argument: str, reserved: Sequence[str]) -> Layer:
    name, _, path = argument.partition("=")
    if not path:
        raise LayerError(f"layer {argument!r} must be NAME=ARCHIVE")
    if not is_layer_name(name) or name in reserved:
        raise LayerError(
            f"layer name {name!r} must be lower-case letters, digits, '_' and '-', starting with "
            f"a letter, and none of {', '.join(reserved)}"
        )
    try:
        data = Path(path).read_bytes()
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            members = archive.getmembers()
            commit = archive.pax_headers.get("comment")
            end = archive.offset
    except OSError as exc:
        raise LayerError(f"layer {name}: cannot read {path}: {exc.strerror}") from exc
    except tarfile.TarError as exc:
        raise LayerError(f"layer {name}: {path} is not an uncompressed tar archive: {exc}") from exc
    # tarfile stops silently at a damaged header, GNU tar on the host skips it and unpacks what
    # follows: everything after the last member read must be the zero blocks that end an archive.
    if data[end:].strip(b"\0"):
        raise LayerError(f"layer {name}: {path} is damaged: data follows its last readable member")
    if not is_commit(commit):
        raise LayerError(f"layer {name}: {path} names no commit: make it with 'git archive'")
    for member in members:
        inside = PurePosixPath(member.name)
        # No links at all: a link can redirect a later member outside the layer.
        if inside.is_absolute() or ".." in inside.parts or not (member.isfile() or member.isdir()):
            raise LayerError(
                f"layer {name}: archive member {member.name!r} is not a plain file or directory "
                "inside the layer"
            )
    files = [member for member in members if member.isfile()]
    if not files:
        raise LayerError(f"layer {name}: {path} holds no files")
    return Layer(
        name=name,
        commit=commit,
        commit_time=max(int(member.mtime) for member in files),
        archive=data,
        files=frozenset(str(PurePosixPath(member.name)) for member in files),
    )


def load_layers(arguments: Sequence[str], *, reserved: Sequence[str]) -> tuple[Layer, ...]:
    """Layers from ``NAME=ARCHIVE`` arguments; ``reserved`` names belong to the release itself."""
    layers = tuple(_load(argument, reserved) for argument in arguments)
    names = [layer.name for layer in layers]
    if len(set(names)) != len(names):
        raise LayerError(f"a layer name is given twice: {', '.join(names)}")
    return layers
