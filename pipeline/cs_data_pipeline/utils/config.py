"""Shared config-resolution helper for the simple client/connector constructors.

Centralizes the ``arg > env > default`` precedence pattern that several
constructors in this package implement inline (``ClickHouseClient``,
``MinIOClient``, ``S3DirectLoader``). Mirrors the
*falsy*-triggered ``arg or os.getenv(env_key, default)`` idiom those
constructors already use -- an explicit falsy ``arg`` (``None``, ``""``,
``0``) falls through to the environment variable, exactly like the inline
``x or ...`` expressions being replaced. This is intentionally NOT a
``None``-triggered ``arg if arg is not None else ...`` check, to preserve
existing behavior bit-for-bit.
"""

import os
from typing import Any, Optional


def resolve(arg: Any, env_key: str, default: Optional[str] = None) -> Any:
    """Resolve a config value using arg > env > default precedence.

    Equivalent to the common ``arg or os.getenv(env_key, default)`` pattern
    used across this package's simple constructors: a falsy ``arg`` (e.g.
    ``None``, ``""``, ``0``) falls through to the environment variable
    ``env_key``, then to ``default`` if that env var is unset.

    Args:
        arg: Explicit value passed to the constructor (may be ``None``/falsy).
        env_key: Environment variable name to fall back to.
        default: Default value if neither ``arg`` nor the env var is set.

    Returns:
        The resolved value (``arg``, the env var's string value, or ``default``).
    """
    return arg or os.getenv(env_key, default)
