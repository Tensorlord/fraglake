"""Import-smoke test for every driver in ``scripts/``.

``scripts/`` is not a package (no ``__init__.py``), so each module is loaded
directly via ``importlib.util.spec_from_file_location`` -- the same pattern
already used in ``tests/test_rebuild_windows.py`` (lines ~19-26) to import
``rebuild_gold_dbt_weekly.py``.

This test enumerates all scripts in ``scripts/`` and REQUIRES all of them to
import cleanly. The two trades-reprocess drivers (``reprocess_trades_weekly.py`` /
``reprocess_team_trades_weekly.py``) were previously known-broken (plan-10
Finding 1: they imported stale symbols -- ``DEFAULT_CONTAINER`` et al. --
that no longer existed in ``rebuild_gold_dbt_weekly.py``) and were marked
``xfail(strict=True)``. Phase 1.2 repaired both scripts, so the strict xfail
markers have been removed and all scripts are now required-import. A
future stale cross-script import will fail this gate instead of silently
xfailing.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts"

# All scripts are required to import cleanly (the seven legacy drivers
# plus the gold_v2 driver rebuild_gold_v2_dbt_weekly.py, the
# ops script t6_postrun_spot_check.py, which imports only
# stdlib at module level — duckdb is a local import inside main(), and the
# two pinned-read tools build_parity_snapshot_manifest.py /
# verify_pinned_read_determinism.py, whose heavy imports — duckdb/deltalake/
# boto3/pyarrow — are all lazy inside functions).  An earlier fix added the
# parity-harness CLI run_parity_harness.py, which was missing from this list; its
# module-level imports (stdlib + yaml + gold_pipeline.parity_harness, whose
# own heavy imports are lazy) are CI-safe.
GOOD_SCRIPTS = [
    "rebuild_gold_dbt_weekly",
    "rebuild_gold_v2_dbt_weekly",
    "reprocess_combat_weekly",
    "reprocess_economy_weekly",
    "reprocess_match_summary_weekly",
    "reprocess_trades_weekly",
    "reprocess_team_trades_weekly",
    "t6_postrun_spot_check",
    "build_parity_snapshot_manifest",
    "verify_pinned_read_determinism",
    "run_parity_harness",
    # parity demo driver (one KPI per metric family); heavy imports (duckdb) are lazy inside
    # main()/_sample_values, module level is stdlib + gold_pipeline only.
    "demo_parity_metric_families",
]

ALL_SCRIPTS = GOOD_SCRIPTS


def _import_script(name: str):
    """Load ``scripts/<name>.py`` via spec_from_file_location and exec it.

    Mirrors the pattern in ``tests/test_rebuild_windows.py``.
    """
    script_path = SCRIPTS_DIR / f"{name}.py"
    assert script_path.is_file(), f"expected script not found: {script_path}"

    spec = importlib.util.spec_from_file_location(name, script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(name, None)
    return module


def test_all_scripts_enumerated() -> None:
    """Sanity-check that scripts/ still contains exactly the enumerated set."""
    on_disk = {p.stem for p in SCRIPTS_DIR.glob("*.py")}
    assert on_disk == set(ALL_SCRIPTS), (
        f"scripts/*.py drifted from the enumerated list: "
        f"on_disk={sorted(on_disk)} enumerated={sorted(ALL_SCRIPTS)}"
    )


@pytest.mark.parametrize("script_name", GOOD_SCRIPTS)
def test_good_script_imports_cleanly(script_name: str) -> None:
    _import_script(script_name)
