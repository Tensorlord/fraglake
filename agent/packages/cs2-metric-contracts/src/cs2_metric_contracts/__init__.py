"""Typed contracts for governed CS2 metric queries (Phase 2.5).

This distribution is the L1 layer of the cs2-analytics-agent four-layer
architecture, extracted as the pilot package split. It depends on nothing
first-party -- only the standard library and pydantic.

The contracts live in :mod:`cs2_metric_contracts.contracts`; consumers import
from that module (``from cs2_metric_contracts.contracts import MetricQuery``).
A curated top-level re-export surface is a Phase 8 decision, not part of this
pilot, which is a pure move.
"""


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
        return importlib.metadata.version("cs2-metric-contracts")
    except importlib.metadata.PackageNotFoundError:
        return "0.0.0+unknown"


__version__ = _resolve_version()
