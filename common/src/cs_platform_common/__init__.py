"""Shared CS platform primitives.

Capability modules are imported explicitly (``cs_platform_common.lake_access``,
``cs_platform_common.redaction``); importing the package itself loads none of them.
"""


def _resolve_version() -> str:
    """Best-effort distribution version (agent release pipeline).

    Precedence: the ``_build_info.py`` stamp baked into the wheel at build time, then the
    installed distribution metadata, then a sentinel for a bare source checkout with neither.
    Same contract as the four ``cs2-*`` distributions.
    """
    import importlib
    import importlib.metadata

    try:
        stamp = importlib.import_module(f"{__name__}._build_info")
        stamped = getattr(stamp, "__version__", None)
        if isinstance(stamped, str) and stamped:
            return stamped
    except ImportError:
        pass
    try:
        return importlib.metadata.version("cs-platform-common")
    except importlib.metadata.PackageNotFoundError:
        return "0.0.0+unknown"


__version__ = _resolve_version()
