import importlib.util
import sys

import pytest

pytest_plugins = ["tests.fixtures.databricks_mock"]

# The installed ``deltalake`` is a native extension that panics when it is initialised twice in one
# process. It is loaded here, before any test file puts a fake in its place, so every test's
# snapshot below holds it and it is never unloaded.
if importlib.util.find_spec("deltalake") is not None:
    import deltalake
    import deltalake.exceptions  # noqa: F401

# --- Hermetic sys.modules isolation for airflow/dags/tasks stubs ---
#
# A number of unit tests need to import real production modules (e.g.
# ``dags.cs2_demo_processing_split_strict_backfill``) that transitively
# import the ``airflow`` package, which is not installed in this offline
# test environment. Rather than requiring a real airflow install, each such
# test file installs lightweight fake modules into ``sys.modules`` (for
# ``airflow*``, the ``tasks.*`` DAG-task helper modules the production DAG
# imports, ``deltalake``, ``minio``, ``clickhouse_connect``, ...) before
# importing the module under test.
#
# Because ``sys.modules`` is process-global and these fakes are installed
# with plain assignment / ``sys.modules.setdefault(...)`` (never torn down),
# whichever test happens to install a stub for a given module name *first*
# in the run silently wins for the rest of the pytest session -- including
# for later tests whose own (possibly more complete) stub was skipped by a
# ``setdefault`` guard, or whose own module-level stub gets clobbered by a
# later-collected file's incomplete one. That collision is what produced the
# `ImportError: cannot import name 'AirflowFailException'` /
# `TypeError: object() takes no arguments` cross-file failures fixed by
# A file would genuinely pass in isolation but fail only when run as
# part of the full suite, purely due to import/collection order.
#
# This autouse, function-scoped fixture makes that pollution self-healing:
# it snapshots the relevant sys.modules entries before each test and restores
# them exactly afterward, so no test's stub installation can leak into the
# next test. Each test file's own stub-installer therefore always runs
# against a clean baseline for these names and reliably wins its own
# ``setdefault``/module-level assignment, regardless of collection or
# execution order.
_ISOLATED_SYS_MODULES_PREFIXES = (
    "airflow",
    "dags",
    "tasks",
    "deltalake",
    "minio",
    "clickhouse_connect",
)


def _is_isolated_module_name(name: str) -> bool:
    return any(name == prefix or name.startswith(prefix + ".") for prefix in _ISOLATED_SYS_MODULES_PREFIXES)


# The buckets, demo directories and parser sampling rate have no default in code, so every test
# starts from a configured deployment; a test of a missing value removes it.
_DEPLOYMENT_ENVIRONMENT = {
    "PARSER_SAMPLING_RATE": "128",
    "S3_BUCKET_BRONZE": "example-legacy-lake-bucket",
    "S3_BUCKET_DEMOS": "example-demo-files",
    "PARSER_ALLOWED_INPUT_BASES": "/data/demos,/opt/airflow/data/demos",
    "SPLIT_STRICT_DEMO_INPUT_BASE_DIR": "/data/demos",
    "AIRFLOW_DEMO_MOUNT_BASE": "/data/demos",
}


@pytest.fixture(autouse=True)
def _deployment_environment(monkeypatch):
    for name, value in _DEPLOYMENT_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)


@pytest.fixture(autouse=True)
def _isolate_stubbed_sys_modules():
    before = {name: module for name, module in sys.modules.items() if _is_isolated_module_name(name)}
    try:
        yield
    finally:
        for name in [name for name in sys.modules if _is_isolated_module_name(name)]:
            if name not in before:
                del sys.modules[name]
        sys.modules.update(before)
