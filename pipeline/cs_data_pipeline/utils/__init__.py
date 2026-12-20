"""Utility modules for CS data pipeline.

Exports are loaded lazily so optional runtime dependencies do not break import
of unrelated modules during test collection.
"""

from importlib import import_module

__all__ = ["ClickHouseClient", "MinIOClient"]

_MODULE_BY_EXPORT = {
    "ClickHouseClient": "clickhouse_client",
    "MinIOClient": "minio_client",
}


def __getattr__(name: str):
    module_name = _MODULE_BY_EXPORT.get(name)
    if not module_name:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = import_module(f".{module_name}", __name__)
    value = getattr(module, name)
    globals()[name] = value
    return value
