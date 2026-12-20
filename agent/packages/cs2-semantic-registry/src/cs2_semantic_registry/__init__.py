"""Lightweight semantic metric registry."""

from cs2_semantic_registry.registry import (
    DispersionInner,
    Measure,
    MetricComposition,
    MetricDefinition,
    RegistryMetadata,
    RegistryRetrievalConfig,
    ScopedMetricContext,
    SemanticMetricRegistry,
    SemanticModel,
    SemanticRegistryError,
    StagedMetricError,
    UnknownMeasureError,
    UnknownMetricError,
    UnknownSemanticModelError,
    UnsupportedDimensionError,
    configure_registry,
    get_registry,
    get_registry_cache_status,
    normalize_lookup_key,
    parse_derived_measure_refs,
    registry_error_payload,
    reset_registry_cache,
)

__all__ = [
    "DispersionInner",
    "Measure",
    "MetricComposition",
    "MetricDefinition",
    "RegistryMetadata",
    "RegistryRetrievalConfig",
    "ScopedMetricContext",
    "SemanticMetricRegistry",
    "SemanticModel",
    "SemanticRegistryError",
    "StagedMetricError",
    "UnknownMeasureError",
    "UnknownMetricError",
    "UnknownSemanticModelError",
    "UnsupportedDimensionError",
    "configure_registry",
    "get_registry",
    "get_registry_cache_status",
    "normalize_lookup_key",
    "parse_derived_measure_refs",
    "registry_error_payload",
    "reset_registry_cache",
]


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
        return importlib.metadata.version("cs2-semantic-registry")
    except importlib.metadata.PackageNotFoundError:
        return "0.0.0+unknown"


__version__ = _resolve_version()
