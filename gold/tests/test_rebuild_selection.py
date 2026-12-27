"""What the legacy gold rebuild driver selects.

``scripts/rebuild_gold_dbt_weekly.py`` builds the frozen legacy ``gold`` layer and ends with one
``dbt test`` over the accumulated history, with no window. It creates no ``silver_window``
relation (only the gold_v2 driver prefetches them), so its selection holds no node of the gold_v2
lineage, and every test it runs compiles without a window.

The checks are offline: ``dbt ls`` and ``dbt compile`` on the driver's own argv, with a fake lake
contract.
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import sys
from pathlib import Path

import pytest

GOLD_ROOT = Path(__file__).resolve().parents[1]
DRIVER_MODULE = "rebuild_gold_dbt_weekly"
DRIVER_PATH = GOLD_ROOT / "scripts" / f"{DRIVER_MODULE}.py"

# The shared object-storage contract (the OVH_S3_* variables, docs/development.md); fake values.
CONTRACT_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "contract-bucket",
    "OVH_S3_REGION": "waw",
}
WINDOWED_SILVER_SOURCE_PREFIX = "source.gold_layer.silver_window."


def _load_driver():
    if DRIVER_MODULE in sys.modules:
        return sys.modules[DRIVER_MODULE]
    spec = importlib.util.spec_from_file_location(DRIVER_MODULE, DRIVER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[DRIVER_MODULE] = module
    spec.loader.exec_module(module)
    return module


driver = _load_driver()


def _final_test_args() -> list[str]:
    """The arguments of the driver's final ``dbt test``, without the executable, the verb and
    ``--threads`` (``ls`` has no such option). Every per-window build selects the same nodes."""
    args = driver.build_dbt_test_argv(threads=1, dbt_exe="dbt", target="duckdb")[2:]
    threads = args.index("--threads")
    return args[:threads] + args[threads + 2 :]


@pytest.fixture(scope="module")
def project(tmp_path_factory: pytest.TempPathFactory):
    """Parse the project once (offline); yield ``(manifest, invoke)`` with no window set."""
    from dbt.cli.main import dbtRunner

    work = tmp_path_factory.mktemp("rebuild_selection")
    profiles = work / "profiles"
    profiles.mkdir()
    shutil.copy(GOLD_ROOT / "profiles.yml.example", profiles / "profiles.yml")
    common = [
        "--project-dir", str(GOLD_ROOT),
        "--profiles-dir", str(profiles),
        "--target-path", str(work / "target"),
        "--log-path", str(work / "logs"),
    ]
    with pytest.MonkeyPatch.context() as mp:
        for name in ("SILVER_PREFIX", "GOLD_V2_BUCKET", *driver.WINDOW_ENV_NAMES):
            mp.delenv(name, raising=False)
        for name, value in CONTRACT_ENV.items():
            mp.setenv(name, value)
        mp.setenv("DBT_TARGET", "duckdb")
        mp.setenv("DBT_DUCKDB_PATH", str(work / "unused.duckdb"))
        parsed = dbtRunner().invoke(["parse", "--quiet", *common, "--target", "duckdb"])
        assert parsed.success, parsed.exception
        runner = dbtRunner(manifest=parsed.result)

        def invoke(argv: list[str]):
            result = runner.invoke([*argv, *common])
            assert result.success, result.exception
            return result.result

        yield parsed.result, invoke


def _gold_v2_lineage(manifest) -> set[str]:
    """Every gold_v2 model and test, and every ``silver_window`` source."""
    nodes = {
        unique_id
        for unique_id, node in manifest.nodes.items()
        if "gold_v2" in node.tags or "gold_v2" in node.fqn
    }
    sources = {
        unique_id
        for unique_id in manifest.sources
        if unique_id.startswith(WINDOWED_SILVER_SOURCE_PREFIX)
    }
    assert nodes and sources
    return nodes | sources


def test_selection_holds_no_gold_v2_node_and_reads_none(project) -> None:
    manifest, invoke = project
    rows = [
        json.loads(line)
        for line in invoke(
            ["ls", *_final_test_args(), "--output", "json", "--output-keys", "unique_id", "depends_on"]
        )
    ]
    selected = {row["unique_id"] for row in rows}
    read = {parent for row in rows for parent in row.get("depends_on", {}).get("nodes", [])}
    lineage = _gold_v2_lineage(manifest)

    assert rows, "the selection is empty"
    assert sorted(selected & lineage) == []
    assert sorted(read & lineage) == []


def test_every_final_test_compiles_without_a_window(project) -> None:
    """A node that requires a window fails to compile when none is set."""
    _, invoke = project
    argv = _final_test_args()
    selector = argv.index("--select") + 1
    argv[selector] = f"{argv[selector]},resource_type:test"
    # The schema contract tests list the Delta log of their table while they compile (they need
    # storage, not a window), so they are left out of this offline check.
    compiled = invoke(["compile", "--quiet", *argv, "--exclude", "tag:schema_contract"])

    assert compiled.results, "no test was compiled"
