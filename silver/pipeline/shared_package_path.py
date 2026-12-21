"""Shared ``cs_data_pipeline`` package-path resolver for silver DuckDB modules.

DRY home of the resolver formerly duplicated byte-for-byte as
``identity_resolution.ensure_shared_identity_package_path`` and
``map_name_repair.ensure_shared_map_package_path`` (the ``C:\\`` sibling fallback
was already removed from both). Both of those public
names are now thin wrappers around :func:`ensure_shared_package_path`.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import List, Optional

# Directory names that hold the ``cs_data_pipeline`` package: ``pipeline`` in a checkout of this
# repository, ``CS_data_pipeline`` where a lake run mounts it next to ``silver``.
_PACKAGE_ROOT_NAMES = ("pipeline", "CS_data_pipeline")


def ensure_shared_package_path(
    shared_package_path_env: str = "CS_IDENTITY_PACKAGE_PATH",
    *,
    module_file: Optional[str] = None,
) -> Optional[str]:
    """Add the shared resolver package root to sys.path when it is available.

    Resolution order: the ``shared_package_path_env`` environment variable
    (default ``CS_IDENTITY_PACKAGE_PATH``) first, then a parent-walk from the
    caller module's own file looking for a ``pipeline`` or ``CS_data_pipeline``
    directory that holds the ``cs_data_pipeline`` package. There is no hardcoded
    absolute-path fallback. If the layout differs from what the parent-walk
    expects, operators must set ``CS_IDENTITY_PACKAGE_PATH`` to the shared
    package root explicitly. Returns ``None`` when nothing resolves.

    ``module_file`` is the ``__file__`` the parent-walk anchors on. The public
    wrappers pass their own module's ``__file__`` so the walk resolves exactly
    as it did when the body lived inline in each module (and so a caller that
    monkeypatches its module's ``__file__`` still steers the walk). When
    omitted it defaults to this module's ``__file__``.
    """

    candidates: List[Path] = []
    configured = os.getenv(shared_package_path_env)
    if configured:
        candidates.append(Path(configured))

    base_file = module_file if module_file is not None else __file__
    for parent in Path(base_file).resolve().parents:
        candidates.extend(parent / name for name in _PACKAGE_ROOT_NAMES)

    for candidate in candidates:
        if candidate.exists() and (candidate / "cs_data_pipeline").exists():
            resolved = str(candidate.resolve())
            if resolved not in sys.path:
                sys.path.insert(0, resolved)
            return resolved
    return None
