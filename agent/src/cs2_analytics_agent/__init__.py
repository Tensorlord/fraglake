"""CS2 analytics agent package."""

from cs2_analytics_agent.settings import Settings, get_settings

__all__ = ["Settings", "get_settings"]


def _resolve_version() -> str:
    """Best-effort distribution version.

    Precedence: the ``_build_info.py`` stamp baked into the wheel at build
    time, then the installed distribution metadata, then a sentinel for a
    bare source checkout with neither.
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
        return importlib.metadata.version("cs2-analytics-agent")
    except importlib.metadata.PackageNotFoundError:
        return "0.0.0+unknown"


__version__ = _resolve_version()
