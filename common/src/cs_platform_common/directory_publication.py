"""Publish an output directory as a whole: stage it, then move it into place."""

from __future__ import annotations

import shutil
import uuid
from collections.abc import Callable
from pathlib import Path


def publish_directory(final: Path, write: Callable[[Path], None]) -> Path:
    """Write into a staging directory next to ``final``, then move it into place over ``final``.

    The staging directory is ``.<name>.<uuid>.tmp`` in the parent of ``final``, so the final
    rename stays on one file system.  ``write`` receives the staging directory.  When ``write``
    or the replacement raises (``KeyboardInterrupt`` included), the staging directory is removed
    and the exception propagates unchanged; an existing ``final`` survives a failing ``write``.
    """
    final.parent.mkdir(parents=True, exist_ok=True)
    staging = final.parent / f".{final.name}.{uuid.uuid4().hex}.tmp"
    staging.mkdir()
    try:
        write(staging)
        if final.exists():
            shutil.rmtree(final)
        staging.rename(final)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return final
