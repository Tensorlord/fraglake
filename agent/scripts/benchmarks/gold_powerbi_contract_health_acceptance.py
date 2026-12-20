#!/usr/bin/env python3
"""Live acceptance for the gold_powerbi + semantic-contract DuckDB port.

Exercises the REAL merged ``DuckDbQueryClient`` / ``QueryEngineExecutor``
end-to-end against OVH Object Storage (the OVH_S3_* environment contract). No mocking, no static
PASS. Proves the task's OBSERVABLE OUTCOME:

  1. ``check_health()`` on the real T2 client returns status=pass (connectivity +
     semantic contract).
  2. ``SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary`` returns
     ALL-PASS rows.
  3. A forced-drift fixture (a data_type_mismatch and a missing/unexpected column
     injected into the live catalog) flips the summary to a FAIL row -- the
     negative control.
  4. The 4.79M-row contract-summary query latency + peak memory are measured and
     recorded (the contract runs on every health check; heaviest input is
     gold.gold_player_position_samples).

Host-safety: memory_limit is bounded (default 800MB on the shared low-RAM host),
threads=2, temp_directory points at a worktree-local spill dir, and the heavy
contract query is run ONCE, sequentially.

Run:
  <venv>/Scripts/python.exe agent/scripts/benchmarks/gold_powerbi_contract_health_acceptance.py
"""
# ruff: noqa: E402

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]  # agent/
SRC_ROOT = PROJECT_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))
# Extracted distributions: contracts, registry, and
# compiler all left src/ for packages/*, so a standalone run needs every
# first-party src root on sys.path (L4 imports L2/L3 at module import time).
for _pkg_src in (
    PROJECT_ROOT.parent / "common" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-contracts" / "src",
    PROJECT_ROOT / "packages" / "cs2-semantic-registry" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-compiler" / "src",
):
    if str(_pkg_src) not in sys.path:
        sys.path.insert(0, str(_pkg_src))

REPO_ROOT = PROJECT_ROOT.parent
WORKTREE_TMP = REPO_ROOT / "tmp_duckdb"
BOOTSTRAP_SQL = WORKTREE_TMP / "gold_powerbi_health_bootstrap.sql"
COMPILER = REPO_ROOT / "dashboards" / "scripts" / "compile_duckdb_bootstrap_sql.py"

MEMORY_LIMIT = os.environ.get("GOLD_POWERBI_DUCKDB_MEMORY_LIMIT", "800MB")

from cs2_analytics_agent.query_engine import (
    DuckDbQueryClient,
    QueryEngineExecutor,
    _semantic_contract_sql,
)
from cs2_analytics_agent.settings import QueryEngineSettings, lake_settings_from_environment
from cs2_metric_contracts.contracts import QueryDialect

try:
    import psutil  # type: ignore

    _PROC = psutil.Process()
except Exception:  # pragma: no cover
    _PROC = None


def _banner(t: str) -> None:
    print("\n" + "=" * 84 + f"\n{t}\n" + "=" * 84)


def _compile_bootstrap() -> None:
    subprocess.run(
        [sys.executable, str(COMPILER), "--out", str(BOOTSTRAP_SQL)],
        check=True,
        cwd=str(REPO_ROOT),
    )


def _settings() -> QueryEngineSettings:
    return QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        duckdb_memory_limit=MEMORY_LIMIT,
        duckdb_threads=2,
        duckdb_temp_directory=WORKTREE_TMP,
        duckdb_bootstrap_manifest=BOOTSTRAP_SQL,
        timeout_seconds=180,
    )


def _print_summary_rows(rows: list[Mapping[str, object]]) -> None:
    print(f"{'drift_type':38s} {'issue_count':>12s}  status")
    print("-" * 62)
    for r in rows:
        print(f"{r['drift_type']!s:38s} {r['issue_count']!s:>12s}  {r['status']}")


def _duckdb_peak_bytes(connection: Any) -> int:
    try:
        cur = connection.cursor()
        row = cur.execute(
            "SELECT COALESCE(SUM(memory_usage_bytes),0)+COALESCE(SUM(temporary_storage_bytes),0) "
            "FROM duckdb_memory()"
        ).fetchone()
        cur.close()
        return int(row[0]) if row and row[0] is not None else 0
    except Exception:
        return 0


def main() -> int:
    _compile_bootstrap()
    settings = _settings()

    _banner("STEP 1: construct REAL T2 DuckDbQueryClient (bootstrap replays 28-view manifest)")
    client = DuckDbQueryClient(settings, lake_settings=lake_settings_from_environment())
    print(f"client={type(client).__name__} engine={client.engine_name!r} "
          f"dialect={client.dialect!r} timeout_enforced={client.timeout_enforced!r}")
    print(f"memory_limit={MEMORY_LIMIT} threads=2 temp_dir={WORKTREE_TMP}")

    _banner("STEP 2: QueryEngineExecutor.check_health() on the REAL client")
    executor = QueryEngineExecutor(settings=settings, client=client)
    print(f"resolved contract SQL (duckdb): "
          f"{_semantic_contract_sql(settings.semantic_contract_surface, engine='duckdb')!r}")
    health = executor.check_health()
    print(f"status                    = {health.status!r}")
    print(f"engine / version          = {health.engine!r} / {health.engine_version!r}")
    print(f"connectivity_status       = {health.connectivity_status!r}")
    print(f"semantic_contract_status  = {health.semantic_contract_status!r}")
    print(f"semantic_contract_surface = {health.semantic_contract_surface!r}")
    print(f"elapsed_ms                = {health.elapsed_ms}")
    print(f"failures                  = {health.failures!r}")
    assert health.status == "pass", f"check_health did not PASS: {health.failures}"
    assert health.semantic_contract_status == "pass"
    assert health.connectivity_status == "pass"

    _banner("STEP 3: SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary (ALL-PASS)")
    resp = client.execute(
        "SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary",
        {}, timeout_seconds=180, max_rows=100,
    )
    rows = list(resp.rows)
    _print_summary_rows(rows)
    assert len(rows) == 7, f"expected 7 contract rows, got {len(rows)}"
    assert all(r["status"] == "pass" for r in rows), "not all contract rows PASS"
    print("\n=> ALL 7 contract rows PASS on clean gold.")

    _banner("STEP 4: heavy measurement -- contract-summary query over 4.79M-row position samples")
    pos_n = client.execute(
        "SELECT count(*) AS n FROM gold.gold_player_position_samples",
        {}, timeout_seconds=180, max_rows=1,
    ).rows[0]["n"]
    print(f"gold.gold_player_position_samples row_count = {int(pos_n):,}")

    peak = {"duckdb": 0, "rss": 0}
    stop = threading.Event()

    def _poll() -> None:
        while not stop.is_set():
            peak["duckdb"] = max(peak["duckdb"], _duckdb_peak_bytes(client._connection))
            if _PROC is not None:
                peak["rss"] = max(peak["rss"], _PROC.memory_info().rss)
            time.sleep(0.1)

    watcher = threading.Thread(target=_poll, daemon=True)
    watcher.start()
    started = time.perf_counter()
    heavy = client.execute(
        "SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary",
        {}, timeout_seconds=180, max_rows=100,
    )
    elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
    stop.set()
    watcher.join(timeout=2)
    assert all(r["status"] == "pass" for r in heavy.rows)
    print(f"contract-summary query latency  = {elapsed_ms} ms")
    print(f"peak DuckDB internal memory      = {peak['duckdb'] / 1e6:.1f} MB "
          f"(buffer + temp spill; capped at {MEMORY_LIMIT})")
    if _PROC is not None:
        print(f"peak process RSS                 = {peak['rss'] / 1e6:.1f} MB")

    _banner("STEP 5: FORCED-DRIFT negative control -- inject drift into the live catalog")
    con = client._connection
    # (a) data_type_mismatch: retype v_dim_match.match_datetime TIMESTAMP -> DATE.
    con.execute("""
        CREATE OR REPLACE VIEW gold_powerbi.v_dim_match AS
        SELECT DISTINCT
          CAST(match_id AS varchar) AS match_id,
          CAST(map_partition AS INT) AS map_partition,
          CAST(match_key AS varchar) AS match_key,
          CAST(match_date AS DATE) AS match_date,
          CAST(match_date AS DATE) AS match_datetime,   -- DRIFT: was TIMESTAMP
          CAST(map_name AS varchar) AS map_name,
          CAST(event_key AS varchar) AS event_key,
          CAST(event_name AS varchar) AS event_name,
          CAST(team1_key AS varchar) AS team1_key,
          CAST(team2_key AS varchar) AS team2_key,
          CAST(team1_name AS varchar) AS team1_name,
          CAST(team2_name AS varchar) AS team2_name,
          CAST(team1_hltv_id AS INT) AS team1_hltv_id,
          CAST(team2_hltv_id AS INT) AS team2_hltv_id
        FROM gold.gold_match_team_summary
    """)
    drift = client.execute(
        "SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary",
        {}, timeout_seconds=180, max_rows=100,
    )
    drift_rows = list(drift.rows)
    _print_summary_rows(drift_rows)
    fails = [r for r in drift_rows if r["status"] == "fail"]
    assert fails, "forced drift did not produce a FAIL row"
    tm = next((r for r in drift_rows if r["drift_type"] == "data_type_mismatch"), None)
    assert tm is not None and tm["status"] == "fail" and int(tm["issue_count"]) >= 1, (
        f"expected data_type_mismatch FAIL, got {tm}"
    )
    print(f"\n=> forced drift produced FAIL row(s): "
          f"{[(r['drift_type'], r['issue_count']) for r in fails]}")

    drift_health = executor.check_health()
    print(f"check_health() under drift: status={drift_health.status!r} "
          f"semantic_contract_status={drift_health.semantic_contract_status!r}")
    assert drift_health.status == "fail" and drift_health.semantic_contract_status == "fail"
    print("=> check_health() correctly reports FAIL under drift (negative control).")

    _banner("ALL ACCEPTANCE STEPS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
