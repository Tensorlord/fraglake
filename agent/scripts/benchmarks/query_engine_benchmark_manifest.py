#!/usr/bin/env python3
"""Dry-run manifest helper for the gold-only query-engine benchmark.

The helper intentionally does not choose a query engine. It records whether the
local machine has the data and engine surfaces needed to execute the benchmark
plan, and emits deterministic workload/candidate manifests for later runners.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import platform
import shutil
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Collection, Mapping
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = PROJECT_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))
# Extracted distributions: contracts, registry, and
# compiler all left src/ for packages/*, so a standalone run needs every
# first-party src root on sys.path (L4 imports L2/L3 at module import time).
for _pkg_src in (
    PROJECT_ROOT / "packages" / "cs2-metric-contracts" / "src",
    PROJECT_ROOT / "packages" / "cs2-semantic-registry" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-compiler" / "src",
):
    if str(_pkg_src) not in sys.path:
        sys.path.insert(0, str(_pkg_src))

# ---------------------------------------------------------------------------
# Phase-1a composed ``player_round_combat`` parity workloads.
#
# The 13 staged composed metrics plus one min_rounds-guarded variant
# are registered as governed parity workloads so the DuckDB<->Trino parity gate
# (``duckdb_governed_parity.py``) covers every composed aggregation SHAPE:
#   - ratio, SUM denominator      : kd_ratio, damage_per_kill, opening_kill_share
#   - ratio, COUNT(*) denominator : kast, adr, multikill_rate, survival_rate,
#                                   damage_taken_per_round
#   - derived division            : kda_ratio
#   - derived subtraction         : kd_diff
#   - simple SUM                  : kills, deaths, assists
#   - min_rounds -> COUNT(*) HAVING guard : W22 (kast + ``min_rounds >= 20``)
#
# Phase-1a adds NO new source_sql body, so the compiled Trino and DuckDB SQL are
# byte-identical modulo the ``main`` catalog prefix -> parity is preserved by
# construction (proved structurally in ``test_benchmark_manifest.py``). These
# metrics are STAGED, so each spec carries ``include_staged=True`` for the
# governed compiler. The window is event-state-safe (>= 2026-03-17) to match the
# ``duckdb_governed_parity`` window pin.
# ---------------------------------------------------------------------------
_PLAYER_ROUND_WINDOW: dict[str, date] = {"start": date(2026, 3, 17), "end": date(2026, 3, 31)}
_PLAYER_ROUND_SURFACE = "main.evidence_views.v_player_round_combat"


def _player_round_workload(
    workload_id: str,
    metric_id: str,
    shape: str,
    dimensions: tuple[str, ...],
    *,
    filters: tuple[dict[str, Any], ...] = (),
) -> tuple[dict[str, str], dict[str, Any]]:
    """Build the (metadata, spec) pair for one composed player_round workload.

    Keeping the WORKLOADS metadata entry and the METRIC_WORKLOAD_SPECS entry in a
    single factory guarantees the two stay in sync (the compiled-manifest builder
    spreads the metadata over the spec, so a missing id would KeyError).
    """
    metadata: dict[str, str] = {
        "id": workload_id,
        "family": "player_round_combat",
        "intent": f"Composed player_round metric {metric_id} ({shape})",
        "required_shape": (
            f"event-state-safe window >= 2026-03-17, player_round grain, {shape}"
        ),
        "baseline_surface": _PLAYER_ROUND_SURFACE,
    }
    spec: dict[str, Any] = {
        "id": workload_id,
        "metric_ids": [metric_id],
        "dimensions": list(dimensions),
        "grain": "player_round",
        "time_window": dict(_PLAYER_ROUND_WINDOW),
        "filters": list(filters),
        "limit": 100,
        "sort": [{"field": "metric_value", "direction": "desc"}],
        # Phase-1a metrics are STAGED; the governed compiler must be told to
        # include them (accepted metrics ignore this flag).
        "include_staged": True,
    }
    return metadata, spec


_PLAYER_ROUND_COMBAT_WORKLOADS: tuple[tuple[dict[str, str], dict[str, Any]], ...] = (
    _player_round_workload("W09", "player.kd_ratio", "ratio/SUM-denominator", ("player", "team")),
    _player_round_workload("W10", "player.kda_ratio", "derived-division", ("player", "team")),
    _player_round_workload("W11", "player.kast", "ratio/COUNT(*)-denominator", ("player", "team")),
    _player_round_workload(
        "W12", "player.adr", "ratio/COUNT(*)-denominator", ("player", "team", "map")
    ),
    _player_round_workload(
        "W13", "player.damage_per_kill", "ratio/SUM-denominator", ("player", "team")
    ),
    _player_round_workload(
        "W14", "player.opening_kill_share", "ratio/SUM-denominator", ("player", "team")
    ),
    _player_round_workload(
        "W15", "player.multikill_rate", "ratio/COUNT(*)-denominator", ("player", "team")
    ),
    _player_round_workload(
        "W16", "player.survival_rate", "ratio/COUNT(*)-denominator", ("player", "team")
    ),
    _player_round_workload("W17", "player.kills", "simple-SUM", ("player", "team")),
    _player_round_workload("W18", "player.deaths", "simple-SUM", ("player", "team")),
    _player_round_workload("W19", "player.assists", "simple-SUM", ("player", "team")),
    _player_round_workload("W20", "player.kd_diff", "derived-subtraction", ("player", "team")),
    _player_round_workload(
        "W21", "player.damage_taken_per_round", "ratio/COUNT(*)-denominator", ("player", "team")
    ),
    _player_round_workload(
        "W22",
        "player.kast",
        "min_rounds->COUNT(*) HAVING guard",
        ("player", "team"),
        filters=({"field": "min_rounds", "operator": "gte", "value": 20},),
    ),
    # W23 = player.avg_flash_duration (STAGED, Phase-1b). It is
    # registered specifically to exercise the float-safety mechanism end-to-end: its
    # compiled metric is CAST(SUM("enemy_flash_duration_seconds") AS DOUBLE) /
    # NULLIF(SUM("enemy_flashes"), 0). The numerator sums a FRACTIONAL-DOUBLE column,
    # so unlike the integer-domain W09-W22 sums this is order-sensitive across
    # engines -> the harness flags it float_exact_safe=False and value-compares it
    # with the absolute+relative TOLERANCE path. Same event-state-safe window /
    # player_round grain / limit / DESC sort as W09-W21; no min_rounds guard.
    _player_round_workload(
        "W23",
        "player.avg_flash_duration",
        "ratio/SUM-denominator, fractional-DOUBLE numerator (float-unsafe)",
        ("player", "team"),
    ),
)

WORKLOADS: list[dict[str, str]] = [
    {
        "id": "W01",
        "family": "opening",
        "intent": "Player opening success rate leaderboard",
        "required_shape": "since 2026-03-01, min 100 rounds, player/team top 25",
        "baseline_surface": "main.gold_powerbi or governed opening metric view",
    },
    {
        "id": "W02",
        "family": "utility",
        "intent": "Player flash assist or effective utility rate",
        "required_shape": "known gold date range, player/team/map",
        "baseline_surface": "main.gold_powerbi or governed utility metric view",
    },
    {
        "id": "W03",
        "family": "trading",
        "intent": "Trade kill participation and trade opportunities",
        "required_shape": "since 2026-03-01, player/team top 25",
        "baseline_surface": "main.gold_powerbi or governed trading metric view",
    },
    {
        "id": "W04",
        "family": "economy",
        "intent": "Team or player economy conversion after buy state",
        "required_shape": "team/economy bucket/map with round count and conversion rate",
        "baseline_surface": "main.gold_powerbi or governed economy metric view",
    },
    {
        "id": "W05",
        "family": "objective",
        "intent": "Bomb plant/defuse or objective-round conversion metric",
        "required_shape": "team/map/side with minimum opportunities",
        "baseline_surface": "main.gold_powerbi or governed objective metric view",
    },
    {
        "id": "W06",
        "family": "role_metric",
        "intent": "Approved role metric that previously stressed Trino memory",
        "required_shape": "same joins, filters, and result grain as semantic layer",
        "baseline_surface": "main.evidence_views role metric template",
    },
    {
        "id": "W07",
        "family": "broad_aggregation",
        "intent": "Wide gold aggregation over rounds, maps, players, teams, and dates",
        "required_shape": "full approved gold range, bounded result set",
        "baseline_surface": "main.gold bounded aggregate template",
    },
    {
        "id": "W08",
        "family": "semantic_contract",
        "intent": "Semantic contract validation summary",
        "required_shape": "all validation rows must return pass",
        "baseline_surface": "main.gold_powerbi.v_semantic_contract_validation_summary",
    },
    *(metadata for metadata, _spec in _PLAYER_ROUND_COMBAT_WORKLOADS),
]

METRIC_WORKLOAD_SPECS: tuple[dict[str, Any], ...] = (
    {
        "id": "W01",
        "metric_ids": ["player.opening_success_rate"],
        "dimensions": ["player", "team"],
        "grain": "player_match",
        "time_window": {"start": date(2026, 3, 1), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 25,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    {
        "id": "W02",
        "metric_ids": ["player.utility_flash_impact"],
        "dimensions": ["player", "team", "map"],
        "grain": "player_round",
        "time_window": {"start": date(2026, 1, 24), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 100,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    {
        "id": "W03",
        "metric_ids": ["player.trade_success_rate"],
        "dimensions": ["player", "team"],
        "grain": "player_round",
        "time_window": {"start": date(2026, 3, 1), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 25,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    {
        "id": "W04",
        "metric_ids": ["team.economy_buy_conversion_rate"],
        "dimensions": ["team", "buy_type", "map"],
        "grain": "team_round",
        "time_window": {"start": date(2026, 1, 24), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 100,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    {
        "id": "W05",
        "metric_ids": ["team.objective_conversion_rate"],
        "dimensions": ["team", "map", "side"],
        "grain": "team_round",
        "time_window": {"start": date(2026, 1, 24), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 100,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    {
        "id": "W06",
        "metric_ids": ["player.sniper_opening_pick_rate"],
        "dimensions": ["player", "team", "weapon_class"],
        "grain": "player_match",
        "time_window": {"start": date(2026, 1, 24), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 100,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    {
        "id": "W07",
        "metric_ids": ["team.combat_round_win_rate"],
        "dimensions": ["team", "map", "side", "date"],
        "grain": "team_round",
        "time_window": {"start": date(2026, 1, 24), "end": date(2026, 3, 16)},
        "filters": [],
        "limit": 1000,
        "sort": [{"field": "metric_value", "direction": "desc"}],
    },
    *(spec for _metadata, spec in _PLAYER_ROUND_COMBAT_WORKLOADS),
)

RESOURCE_PROFILES: dict[str, dict[str, Any]] = {
    "4gb": {
        "memory_limit_bytes": 4 * 1024**3,
        "disk_limit_bytes": 40 * 1000**3,
        "memory_label": "4 GiB",
        "disk_label": "40 GB",
        "description": "Candidate 4 GB / 40 GB colocated DuckDB profile.",
    },
    "8gb": {
        "memory_limit_bytes": 8 * 1024**3,
        "disk_limit_bytes": 80 * 1000**3,
        "memory_label": "8 GiB",
        "disk_label": "80 GB",
        "description": "MVP 8 GB / 80 GB colocated server-engine baseline profile.",
    },
}


@dataclass
class Probe:
    name: str
    status: str
    detail: str
    evidence: dict[str, Any]


REQUIRED_PROBES_BY_CANDIDATE: dict[str, tuple[str, ...]] = {
    "duckdb_embedded": (
        "gold_storage_surface",
        "duckdb",
        "duckdb_smoke",
        "duckdb_extensions",
    ),
    "trino_single_node": (
        "gold_storage_surface",
        "trino",
        "trino_http",
    ),
    "clickhouse_native_ingest": (
        "gold_storage_surface",
        "clickhouse_connect",
        "clickhouse_http",
    ),
    "clickhouse_delta_access": (
        "gold_delta_root",
        "clickhouse_connect",
        "clickhouse_http",
        "clickhouse_delta_compatibility",
    ),
}

CANDIDATE_FOLLOW_UPS: dict[str, list[str]] = {
    "duckdb_embedded": [
        "Run DuckDB against the approved gold Delta root or materialized gold fallback.",
        (
            "Validate direct Delta access, S3/local access, view compatibility, and "
            "materialized fallback."
        ),
    ],
    "trino_single_node": [
        "Run baseline W01-W08 through governed metric SQL and capture result hashes.",
    ],
    "clickhouse_native_ingest": [
        "Define native gold table mapping or ingestion step.",
        "Measure ingestion time, disk footprint, view compatibility, and semantic parity.",
    ],
    "clickhouse_delta_access": [
        "Validate Delta table-function/table-engine compatibility against the gold folders.",
        "Keep results separate from native-ingest profile.",
    ],
}


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def package_probe(module: str) -> Probe:
    spec = importlib.util.find_spec(module)
    if spec is None:
        return Probe(module, "missing", f"Python module {module!r} is not importable", {})
    version = None
    try:
        imported = __import__(module)
        version = getattr(imported, "__version__", None)
    except Exception as exc:  # pragma: no cover - diagnostic only
        return Probe(
            module,
            "error",
            f"Python module {module!r} found but import failed: {exc}",
            {},
        )
    if version is not None and not isinstance(version, str | int | float | bool):
        nested_version = None
        for attribute in ("version", "__version__"):
            candidate = getattr(version, attribute, None)
            if isinstance(candidate, str | int | float | bool):
                nested_version = candidate
                break
        version = nested_version if nested_version is not None else str(version)
    return Probe(
        module,
        "available",
        f"Python module {module!r} is importable",
        {"version": version},
    )


def http_probe(name: str, url: str, timeout_seconds: float = 2.0) -> Probe:
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout_seconds) as response:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            body = response.read(128).decode("utf-8", errors="replace")
            return Probe(
                name,
                "available",
                f"HTTP probe succeeded for {url}",
                {
                    "status_code": response.status,
                    "elapsed_ms": elapsed_ms,
                    "body_prefix": body,
                },
            )
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Probe(name, "missing", f"HTTP probe failed for {url}: {exc}", {})


def duckdb_smoke_probe() -> Probe:
    if importlib.util.find_spec("duckdb") is None:
        return Probe("duckdb_smoke", "missing", "duckdb Python package is not importable", {})
    try:
        import duckdb

        con = duckdb.connect(":memory:")
        result = con.execute("select 1 as ok").fetchone()
        version = getattr(duckdb, "__version__", None)
        con.close()
        return Probe(
            "duckdb_smoke",
            "available",
            "DuckDB in-memory smoke query succeeded",
            {"version": version, "result": result},
        )
    except Exception as exc:  # pragma: no cover - diagnostic only
        return Probe("duckdb_smoke", "error", f"DuckDB smoke query failed: {exc}", {})


def duckdb_extension_probe() -> Probe:
    if importlib.util.find_spec("duckdb") is None:
        return Probe("duckdb_extensions", "missing", "duckdb Python package is not importable", {})
    try:
        import duckdb

        con = duckdb.connect(":memory:")
        loaded: list[str] = []
        failures: dict[str, str] = {}
        for extension in ("delta", "httpfs"):
            try:
                con.execute(f"LOAD {extension}")
                loaded.append(extension)
            except Exception as exc:  # pragma: no cover - diagnostic only
                failures[extension] = str(exc)
        con.close()
        if failures:
            return Probe(
                "duckdb_extensions",
                "error",
                "DuckDB extension load probe did not load all required extensions",
                {"loaded": loaded, "failures": failures},
            )
        return Probe(
            "duckdb_extensions",
            "available",
            "DuckDB delta and httpfs extensions loaded in memory",
            {"loaded": loaded},
        )
    except Exception as exc:  # pragma: no cover - diagnostic only
        return Probe("duckdb_extensions", "error", f"DuckDB extension probe failed: {exc}", {})


def duckdb_parquet_root_probe(data_root: Path | None) -> Probe:
    if data_root is None:
        return Probe(
            "duckdb_parquet_root_smoke",
            "missing",
            "No --data-root was supplied for DuckDB parquet smoke loading.",
            {},
        )
    if importlib.util.find_spec("duckdb") is None:
        return Probe(
            "duckdb_parquet_root_smoke",
            "missing",
            "duckdb Python package is not importable",
            {},
        )
    if not data_root.exists():
        return Probe(
            "duckdb_parquet_root_smoke",
            "missing",
            f"Data root does not exist: {data_root}",
            {"path": str(data_root)},
        )

    table_results: dict[str, dict[str, Any]] = {}
    total_rows = 0
    started = time.perf_counter()
    try:
        import duckdb

        con = duckdb.connect(":memory:")
        for child in sorted(path for path in data_root.iterdir() if path.is_dir()):
            parquet_files = sorted(str(path) for path in child.rglob("*.parquet"))
            if not parquet_files:
                continue
            table_started = time.perf_counter()
            row = con.execute(
                "select count(*) from read_parquet(?)",
                [parquet_files],
            ).fetchone()
            if row is None:
                raise RuntimeError(f"DuckDB returned no row count for {child}")
            row_count = int(row[0])
            elapsed_ms = round((time.perf_counter() - table_started) * 1000, 2)
            table_results[child.name] = {
                "parquet_files": len(parquet_files),
                "rows": row_count,
                "elapsed_ms": elapsed_ms,
            }
            total_rows += int(row_count)
        con.close()
    except Exception as exc:  # pragma: no cover - diagnostic only
        return Probe(
            "duckdb_parquet_root_smoke",
            "error",
            f"DuckDB parquet root smoke load failed: {exc}",
            {"path": str(data_root), "tables": table_results},
        )

    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    if not table_results:
        return Probe(
            "duckdb_parquet_root_smoke",
            "missing",
            "No table directories with parquet files were found for DuckDB smoke loading.",
            {"path": str(data_root)},
        )
    return Probe(
        "duckdb_parquet_root_smoke",
        "available",
        "DuckDB read_parquet smoke loaded the cached parquet data root.",
        {
            "path": str(data_root),
            "tables": table_results,
            "total_rows": total_rows,
            "elapsed_ms": elapsed_ms,
        },
    )


def scan_data_root(data_root: Path | None) -> Probe:
    if data_root is None:
        return Probe("gold_data_root", "missing", "No --data-root was supplied", {})
    if not data_root.exists():
        return Probe(
            "gold_data_root",
            "missing",
            f"Data root does not exist: {data_root}",
            {"path": str(data_root)},
        )

    parquet_count = 0
    delta_log_count = 0
    total_bytes = 0
    top_level: dict[str, int] = {}
    for path in data_root.rglob("*"):
        if path.is_dir() and path.name == "_delta_log":
            delta_log_count += 1
            continue
        if not path.is_file():
            continue
        try:
            size = path.stat().st_size
        except OSError:
            continue
        total_bytes += size
        if path.suffix.lower() == ".parquet":
            parquet_count += 1
        relative = path.relative_to(data_root)
        bucket = relative.parts[0] if relative.parts else path.name
        top_level[bucket] = top_level.get(bucket, 0) + size

    status = "available" if parquet_count or delta_log_count else "missing"
    root_kind = "missing"
    if delta_log_count:
        root_kind = "delta"
    elif parquet_count:
        root_kind = "parquet_cached_or_export"
    detail = f"Found {parquet_count} parquet files and {delta_log_count} Delta log directories"
    return Probe(
        "gold_data_root",
        status,
        detail,
        {
            "path": str(data_root),
            "root_kind": root_kind,
            "parquet_files": parquet_count,
            "delta_log_directories": delta_log_count,
            "total_bytes": total_bytes,
            "top_level_bytes": dict(sorted(top_level.items())),
        },
    )


def gold_delta_root_probe(data_root_probe: Probe) -> Probe:
    delta_log_count = int(data_root_probe.evidence.get("delta_log_directories", 0))
    parquet_count = int(data_root_probe.evidence.get("parquet_files", 0))
    if data_root_probe.status != "available":
        return Probe(
            "gold_delta_root",
            data_root_probe.status,
            "No available data root was found for Delta validation.",
            data_root_probe.evidence,
        )
    if delta_log_count:
        return Probe(
            "gold_delta_root",
            "available",
            f"Found {delta_log_count} Delta log directories under the data root.",
            data_root_probe.evidence,
        )
    if parquet_count:
        return Probe(
            "gold_delta_root",
            "missing",
            (
                "Data root is a parquet cached/export root, not a Delta gold root; "
                "no _delta_log directories were found."
            ),
            data_root_probe.evidence,
        )
    return Probe(
        "gold_delta_root",
        "missing",
        "Data root contained no parquet files or Delta log directories.",
        data_root_probe.evidence,
    )


def approved_materialized_gold_fallback_probe(
    manifest_path: Path | None,
    data_root: Path | None,
) -> Probe:
    if manifest_path is None:
        return Probe(
            "approved_materialized_gold_fallback",
            "not_run",
            (
                "No --materialized-gold-manifest was supplied. Provide an approved "
                "fallback manifest when no true Delta gold root is available."
            ),
            {},
        )
    if not manifest_path.exists():
        return Probe(
            "approved_materialized_gold_fallback",
            "missing",
            f"Materialized gold fallback manifest does not exist: {manifest_path}",
            {"manifest_path": str(manifest_path)},
        )
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    except json.JSONDecodeError as exc:
        return Probe(
            "approved_materialized_gold_fallback",
            "error",
            f"Materialized gold fallback manifest is not valid JSON: {exc}",
            {"manifest_path": str(manifest_path)},
        )

    approval = payload.get("approval", {})
    surface = payload.get("surface", {})
    semantics = payload.get("semantics", {})
    workload_ids = set(semantics.get("workload_ids", []))
    # The materialized-gold fallback is the substitute gold Delta surface for the
    # W01-W08 query-engine candidate benchmark ONLY. The composed
    # ``player_round_combat`` parity workloads (W09-W22) do NOT use this fallback
    # path -- they are validated structurally + through the live bootstrap-replay
    # DuckDB<->Trino parity gate -- so they are not required in the fallback
    # manifest's coverage declaration.
    expected_workload_ids = {
        workload["id"] for workload in WORKLOADS if workload["family"] != "player_round_combat"
    }
    root = _resolve_manifest_root(manifest_path, surface.get("root"), data_root)

    blockers: list[str] = []
    if approval.get("status") != "approved":
        blockers.append("approval.status must be 'approved'")
    if surface.get("kind") != "materialized_gold_fallback":
        blockers.append("surface.kind must be 'materialized_gold_fallback'")
    if semantics.get("governed_metric_semantics_changed") is not False:
        blockers.append("semantics.governed_metric_semantics_changed must be false")
    if not expected_workload_ids.issubset(workload_ids):
        blockers.append("semantics.workload_ids must include W01-W08")
    if root is None:
        blockers.append("surface.root or --data-root must identify the fallback root")
    elif not root.exists():
        blockers.append(f"fallback root does not exist: {root}")

    evidence = {
        "manifest_path": str(manifest_path),
        "approval": _copy_json_mapping(approval),
        "surface": _copy_json_mapping(surface),
        "semantics": _copy_json_mapping(semantics),
        "resolved_root": str(root) if root is not None else None,
        "blockers": blockers,
    }
    if blockers:
        return Probe(
            "approved_materialized_gold_fallback",
            "missing",
            "Materialized gold fallback manifest is present but not approved/available.",
            evidence,
        )
    return Probe(
        "approved_materialized_gold_fallback",
        "available",
        "Approved materialized gold fallback is available for benchmark prerequisites.",
        evidence,
    )


def gold_storage_surface_probe(delta_probe: Probe, fallback_probe: Probe) -> Probe:
    if delta_probe.status == "available":
        return Probe(
            "gold_storage_surface",
            "available",
            "Approved gold Delta root is available.",
            {"mode": "delta_root", "selected_probe": asdict(delta_probe)},
        )
    if fallback_probe.status == "available":
        return Probe(
            "gold_storage_surface",
            "available",
            "Approved materialized gold fallback is available.",
            {"mode": "materialized_gold_fallback", "selected_probe": asdict(fallback_probe)},
        )
    return Probe(
        "gold_storage_surface",
        "missing",
        "No true gold Delta root or approved materialized gold fallback is available.",
        {
            "delta_root": asdict(delta_probe),
            "materialized_gold_fallback": asdict(fallback_probe),
        },
    )


def _resolve_manifest_root(
    manifest_path: Path,
    root_value: object,
    data_root: Path | None,
) -> Path | None:
    if isinstance(root_value, str) and root_value:
        root = Path(root_value)
        return root if root.is_absolute() else (manifest_path.parent / root).resolve()
    return data_root


def _copy_json_mapping(value: object) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def resource_headroom_probe(profile: str, output_dir: Path) -> Probe:
    target = RESOURCE_PROFILES[profile]
    disk_path = output_dir.resolve().anchor or str(output_dir.resolve())
    disk = shutil.disk_usage(disk_path)
    host_memory = _host_memory_status()
    evidence: dict[str, Any] = {
        "profile": profile,
        "target": target,
        "resource_limits_enforced": False,
        "disk_path": disk_path,
        "disk_total_bytes": disk.total,
        "disk_free_bytes": disk.free,
        "disk_used_bytes": disk.used,
    }
    if host_memory:
        evidence["host_memory"] = host_memory
    return Probe(
        "resource_headroom",
        "not_enforced",
        (
            "Local host resource limits were observed but not enforced with a VM, "
            "container cgroup, or disk quota."
        ),
        evidence,
    )


def _host_memory_status() -> dict[str, int] | None:
    # sys.platform (not platform.system()) so mypy recognises the platform
    # guard and skips the Windows-only ctypes.windll body on Linux runners.
    if sys.platform != "win32":
        return None
    try:
        import ctypes

        class MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = MemoryStatusEx()
        status.dwLength = ctypes.sizeof(MemoryStatusEx)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return None
        return {
            "memory_load_percent": int(status.dwMemoryLoad),
            "total_physical_bytes": int(status.ullTotalPhys),
            "available_physical_bytes": int(status.ullAvailPhys),
            "total_page_file_bytes": int(status.ullTotalPageFile),
            "available_page_file_bytes": int(status.ullAvailPageFile),
        }
    except Exception:  # pragma: no cover - best-effort diagnostic only
        return None


def build_workload_manifest() -> list[dict[str, str]]:
    manifest = []
    for workload in WORKLOADS:
        hash_input = "|".join(
            [
                workload["id"],
                workload["family"],
                workload["intent"],
                workload["required_shape"],
                workload["baseline_surface"],
            ]
        )
        entry = dict(workload)
        entry["manifest_hash"] = sha256_text(hash_input)
        manifest.append(entry)
    return manifest


def build_compiled_workload_manifest() -> list[dict[str, Any]]:
    """Compile W01-W08 through the governed registry/compiler path for each dialect."""

    from cs2_metric_compiler.compiler import compile_metric_query
    from cs2_metric_contracts.contracts import (
        Dimension,
        FilterOperator,
        MetricFilter,
        MetricQuery,
        QueryDialect,
        SafetyClassification,
        SortDirection,
        SortSpec,
        TimeWindow,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    workload_by_id = {workload["id"]: workload for workload in build_workload_manifest()}
    compiled_manifest: list[dict[str, Any]] = []
    for spec in METRIC_WORKLOAD_SPECS:
        query = MetricQuery(
            metric_ids=list(spec["metric_ids"]),
            metric_versions={metric_id: "1" for metric_id in spec["metric_ids"]},
            dimensions=[Dimension(name=name) for name in spec["dimensions"]],
            filters=[
                MetricFilter(
                    field=item["field"],
                    operator=FilterOperator(item["operator"]),
                    value=item["value"],
                )
                for item in spec["filters"]
            ],
            time_window=TimeWindow(**spec["time_window"]),
            grain=spec["grain"],
            limit=spec["limit"],
            sort=[
                SortSpec(
                    field=item["field"],
                    direction=SortDirection(item["direction"]),
                )
                for item in spec["sort"]
            ],
            registry_checksum=registry.checksum,
            # Benchmark manifest workloads are governed queries; classify
            # SAFE explicitly now that the contract default is fail-closed.
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        dialect_renderings: dict[str, dict[str, Any]] = {}
        source_views: list[str] = []
        template_ids: list[str] = []
        include_staged = bool(spec.get("include_staged", False))
        for dialect in QueryDialect:
            compiled = compile_metric_query(
                query, dialect=dialect, include_staged_metrics=include_staged
            )
            sql = compiled.compiled_query.internal_sql.get_secret_value()
            source_views = compiled.metric_provenance.source_views
            template_ids = compiled.metric_provenance.template_ids
            dialect_renderings[dialect.value] = {
                "sql_hash": compiled.compiled_query.sql_hash,
                "bind_parameters": compiled.compiled_query.bind_parameters,
                "bounded_result_shape": compiled.compiled_query.bounded_result_shape,
                "internal_sql": sql,
                "dialect_gap_notes": _dialect_gap_notes(
                    dialect.value,
                    sql,
                    source_views=compiled.metric_provenance.source_views,
                    template_ids=compiled.metric_provenance.template_ids,
                ),
            }
        compiled_manifest.append(
            {
                **workload_by_id[spec["id"]],
                "metric_ids": spec["metric_ids"],
                "metric_versions": {metric_id: "1" for metric_id in spec["metric_ids"]},
                "dimensions": spec["dimensions"],
                "filters": [
                    {
                        "field": item["field"],
                        "operator": item["operator"],
                        "value": item["value"],
                    }
                    for item in spec["filters"]
                ],
                "time_window": {
                    key: value.isoformat()
                    for key, value in spec["time_window"].items()
                    if value is not None
                },
                "grain": spec["grain"],
                "limit": spec["limit"],
                "sort": spec["sort"],
                "source_views": source_views,
                "template_ids": template_ids,
                "registry_checksum": registry.checksum,
                "dialect_renderings": dialect_renderings,
            }
        )

    semantic_contract_surface = "main.gold_powerbi.v_semantic_contract_validation_summary"
    semantic_sql = f"SELECT * FROM {semantic_contract_surface}"
    compiled_manifest.append(
        {
            **workload_by_id["W08"],
            "metric_ids": [],
            "metric_versions": {},
            "dimensions": [],
            "filters": [],
            "time_window": {},
            "grain": "semantic_contract",
            "limit": 1000,
            "sort": [],
            "source_views": [semantic_contract_surface],
            "template_ids": ["semantic_contract_validation_summary"],
            "registry_checksum": registry.checksum,
            "dialect_renderings": {
                dialect.value: {
                    "sql_hash": sha256_text(semantic_sql),
                    "bind_parameters": {},
                    "bounded_result_shape": {
                        "dimensions": [],
                        "metrics": [],
                        "limit": 1000,
                    },
                    "internal_sql": semantic_sql,
                    "dialect_gap_notes": (
                        [
                            "ClickHouse requires an accepted Delta access or native mapping "
                            "before this Trino catalog surface can execute."
                        ]
                        if dialect is QueryDialect.CLICKHOUSE
                        else []
                    ),
                }
                for dialect in QueryDialect
            },
        }
    )
    return compiled_manifest


def _dialect_gap_notes(
    dialect: str,
    sql: str,
    *,
    source_views: Collection[str],
    template_ids: Collection[str],
) -> list[str]:
    notes: list[str] = []
    normalized = sql.lower()
    if dialect == "clickhouse":
        if any(source_view.startswith("main.") for source_view in source_views):
            notes.append(
                "ClickHouse requires accepted database/table mapping for the governed "
                "Trino catalog source views before this workload can execute."
            )
        if "cross join unnest" in normalized:
            notes.append(
                "Compiler preserved Trino UNNEST semantics; ClickHouse needs an explicit "
                "arrayJoin or native mapped view before execution can pass."
            )
        if "cast(null as varchar)" in normalized:
            notes.append(
                "Compiler preserved Trino varchar casts; ClickHouse needs dialect-specific "
                "nullable string handling before execution can pass."
            )
        if any(template_id == "team_objective_conversion_rate" for template_id in template_ids):
            notes.append(
                "Objective workload uses governed union/mapping semantics that need "
                "ClickHouse-specific validation before execution can pass."
            )
    if dialect == "duckdb" and "cross join unnest" in normalized:
        notes.append(
            "DuckDB rendering preserves the governed template but still needs runtime "
            "validation for UNNEST-compatible role/objective workloads."
        )
    return notes


def build_candidate_readiness(probes: list[Probe]) -> dict[str, dict[str, Any]]:
    probes_by_name = {probe.name: probe for probe in probes}
    return {
        candidate: _candidate_readiness(candidate, probes_by_name)
        for candidate in REQUIRED_PROBES_BY_CANDIDATE
    }


def readiness_blockers(
    candidate_readiness: Mapping[str, dict[str, Any]],
    gated_candidates: Collection[str] | None = None,
) -> list[str]:
    candidate_names = set(candidate_readiness)
    if gated_candidates is None:
        selected_candidates = candidate_names
    else:
        selected_candidates = set(gated_candidates)
        unknown_candidates = sorted(selected_candidates - candidate_names)
        if unknown_candidates:
            unknown = ", ".join(unknown_candidates)
            raise ValueError(f"Unknown gated candidate(s): {unknown}")

    blockers: set[str] = set()
    for candidate, readiness in candidate_readiness.items():
        if candidate not in selected_candidates:
            continue
        for probe_name in readiness.get("blockers", []):
            blockers.add(f"{candidate}:{probe_name}")
    return sorted(blockers)


def _candidate_readiness(
    candidate: str,
    probes_by_name: Mapping[str, Probe],
) -> dict[str, Any]:
    required_probe_names = REQUIRED_PROBES_BY_CANDIDATE[candidate]
    required_probes: dict[str, dict[str, Any]] = {}
    blockers: list[str] = []

    for probe_name in required_probe_names:
        probe = probes_by_name.get(probe_name)
        if probe is None:
            required_probes[probe_name] = {
                "status": "not_run",
                "detail": "Required readiness probe was not collected.",
                "evidence": {},
            }
            blockers.append(probe_name)
            continue
        required_probes[probe_name] = {
            "status": probe.status,
            "detail": probe.detail,
            "evidence": probe.evidence,
        }
        if probe.status != "available":
            blockers.append(probe_name)

    if not blockers:
        status = "ready_for_manual_run"
    elif candidate == "duckdb_embedded" and _only_pending_optional_probe(blockers, required_probes):
        status = "partially_ready"
    else:
        status = "blocked"

    return {
        "status": status,
        "required_probes": required_probes,
        "blockers": blockers,
        "required_follow_up": CANDIDATE_FOLLOW_UPS[candidate],
    }


def _only_pending_optional_probe(
    blockers: list[str],
    required_probes: Mapping[str, dict[str, Any]],
) -> bool:
    return blockers == ["duckdb_extensions"] and required_probes["duckdb_extensions"][
        "status"
    ] == "not_run"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create a dry-run manifest for the VPS query-engine benchmark.",
    )
    parser.add_argument(
        "--profile",
        default="4gb",
        choices=sorted(RESOURCE_PROFILES),
        help="Resource profile to describe.",
    )
    parser.add_argument(
        "--output-dir",
        default="artifacts/benchmarks/4gb",
        help="Directory for raw dry-run artifacts.",
    )
    parser.add_argument("--data-root", help="Optional local gold data root to inspect.")
    parser.add_argument(
        "--materialized-gold-manifest",
        help=(
            "Optional JSON manifest approving a materialized gold fallback. The manifest "
            "must point at an available fallback root and explicitly state that governed "
            "metric semantics did not change."
        ),
    )
    parser.add_argument(
        "--trino-url",
        default=os.getenv("TRINO_URL", "http://127.0.0.1:8088/v1/info"),
    )
    parser.add_argument(
        "--clickhouse-url",
        default=os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123/ping"),
    )
    parser.add_argument(
        "--probe-duckdb-delta",
        action="store_true",
        help="Attempt LOAD delta and LOAD httpfs in DuckDB without installing extensions.",
    )
    parser.add_argument(
        "--probe-duckdb-parquet-root",
        action="store_true",
        help=(
            "Attempt a DuckDB read_parquet row-count smoke load for each top-level "
            "table directory under --data-root. This is cached-parquet evidence only, "
            "not semantic parity."
        ),
    )
    parser.add_argument(
        "--fail-on-blockers",
        action="store_true",
        help="Exit 2 when required engines/data are missing.",
    )
    parser.add_argument(
        "--gate-candidate",
        action="append",
        choices=sorted(REQUIRED_PROBES_BY_CANDIDATE),
        dest="gate_candidates",
        help=(
            "Candidate to enforce for --fail-on-blockers. Repeat to gate multiple "
            "candidates. Without this option, fail-on-blockers remains all-candidate."
        ),
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output_dir = Path(args.output_dir)
    data_root = Path(args.data_root).resolve() if args.data_root else None
    fallback_manifest = (
        Path(args.materialized_gold_manifest).resolve()
        if args.materialized_gold_manifest
        else None
    )
    data_root_probe = scan_data_root(data_root)
    delta_root_probe = gold_delta_root_probe(data_root_probe)
    fallback_probe = approved_materialized_gold_fallback_probe(fallback_manifest, data_root)
    storage_surface_probe = gold_storage_surface_probe(delta_root_probe, fallback_probe)
    resource_probe = resource_headroom_probe(args.profile, output_dir)

    environment = {
        "profile": args.profile,
        "target_resource_profile": RESOURCE_PROFILES[args.profile],
        "generated_at_epoch": int(time.time()),
        "platform": platform.platform(),
        "python": sys.version,
        "machine": platform.machine(),
        "processor": platform.processor(),
    }

    probes = [
        data_root_probe,
        delta_root_probe,
        fallback_probe,
        storage_surface_probe,
        package_probe("duckdb"),
        duckdb_smoke_probe(),
        duckdb_extension_probe() if args.probe_duckdb_delta else Probe(
            "duckdb_extensions",
            "not_run",
            "Pass --probe-duckdb-delta to attempt LOAD delta and LOAD httpfs.",
            {},
        ),
        duckdb_parquet_root_probe(data_root) if args.probe_duckdb_parquet_root else Probe(
            "duckdb_parquet_root_smoke",
            "not_run",
            "Pass --probe-duckdb-parquet-root to read cached parquet tables with DuckDB.",
            {},
        ),
        package_probe("trino"),
        http_probe("trino_http", args.trino_url),
        package_probe("clickhouse_connect"),
        http_probe("clickhouse_http", args.clickhouse_url),
        Probe(
            "clickhouse_delta_compatibility",
            "not_run",
            "No explicit ClickHouse Delta compatibility validation was run.",
            {},
        ),
        resource_probe,
    ]

    candidate_readiness = build_candidate_readiness(probes)
    all_blockers = readiness_blockers(candidate_readiness)
    gated_candidates = args.gate_candidates
    gated_blockers = readiness_blockers(candidate_readiness, gated_candidates)
    workload_manifest = build_workload_manifest()
    compiled_workload_manifest = build_compiled_workload_manifest()
    probe_payload = [asdict(probe) for probe in probes]
    summary = {
        "profile": args.profile,
        "target_resource_profile": RESOURCE_PROFILES[args.profile],
        "full_benchmark_executed": False,
        "semantic_parity_executed": False,
        "resource_limits_enforced": False,
        "cached_parquet_load_smoke_executed": args.probe_duckdb_parquet_root,
        "compiled_governed_workload_rendered": True,
        "compiled_governed_workload_count": len(compiled_workload_manifest),
        "recommendation_allowed": False,
        "blocking_reason": (
            "This helper only produced dry-run manifests and local readiness probes; "
            "it did not execute Trino, DuckDB, or ClickHouse benchmark workloads under "
            "4 GiB RAM / 40 GB disk limits."
        ),
        "probes": probe_payload,
        "candidate_readiness": candidate_readiness,
        "readiness_blockers": all_blockers,
        "fail_gate_candidates": gated_candidates or "all",
        "fail_gate_blockers": gated_blockers,
        "approved_gold_storage_surface": asdict(storage_surface_probe),
        "resource_headroom": asdict(resource_probe),
    }

    write_json(output_dir / "environment.json", environment)
    write_json(output_dir / "workload_manifest.json", workload_manifest)
    write_json(output_dir / "compiled_workload_manifest.json", compiled_workload_manifest)
    write_json(output_dir / "candidate_readiness.json", candidate_readiness)
    write_json(output_dir / "dry_run_summary.json", summary)

    print(json.dumps(summary, indent=2, sort_keys=True))
    return 2 if args.fail_on_blockers and gated_blockers else 0


if __name__ == "__main__":
    raise SystemExit(main())
