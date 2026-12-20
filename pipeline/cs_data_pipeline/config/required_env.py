"""Read an environment variable that has no default.

A bucket or an input directory belongs to the deployment, so code holds none: an unset or blank
variable fails at the point of use with a message naming it.
"""

from __future__ import annotations

import os


def require_env(name: str) -> str:
    """Return the value of ``name``, stripped; raise ``ValueError`` naming it when unset or blank."""
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} is not set; it is required and has no default")
    return value
