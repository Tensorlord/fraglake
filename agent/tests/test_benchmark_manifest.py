from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest


def _load_manifest_module() -> Any:
    module_path = (
        Path(__file__).resolve().parents[1]
        / "scripts"
        / "benchmarks"
        / "query_engine_benchmark_manifest.py"
    )
    spec = importlib.util.spec_from_file_location("query_engine_benchmark_manifest", module_path)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_compiled_workload_manifest_binds_required_governed_metrics() -> None:
    manifest_module = _load_manifest_module()

    manifest = manifest_module.build_compiled_workload_manifest()
    by_id = {entry["id"]: entry for entry in manifest}

    # W01-W07 (accepted) + W08 (semantic contract) + W09-W22 (composed
    # player_round_combat parity workloads), plus W23 (avg_flash_duration).
    assert set(by_id) == {f"W{index:02d}" for index in range(1, 24)}
    assert by_id["W01"]["metric_ids"] == ["player.opening_success_rate"]
    assert by_id["W02"]["metric_ids"] == ["player.utility_flash_impact"]
    assert by_id["W03"]["metric_ids"] == ["player.trade_success_rate"]
    assert by_id["W04"]["metric_ids"] == ["team.economy_buy_conversion_rate"]
    assert by_id["W05"]["metric_ids"] == ["team.objective_conversion_rate"]
    assert by_id["W06"]["metric_ids"] == ["player.sniper_opening_pick_rate"]
    assert by_id["W07"]["metric_ids"] == ["team.combat_round_win_rate"]
    assert by_id["W08"]["source_views"] == [
        "main.gold_powerbi.v_semantic_contract_validation_summary"
    ]
    # Composed player_round_combat workloads bind their staged metric and
    # the min_rounds-guarded W22 carries its HAVING filter.
    assert by_id["W09"]["metric_ids"] == ["player.kd_ratio"]
    assert by_id["W10"]["metric_ids"] == ["player.kda_ratio"]
    assert by_id["W20"]["metric_ids"] == ["player.kd_diff"]
    assert by_id["W22"]["metric_ids"] == ["player.kast"]
    assert by_id["W22"]["filters"] == [
        {"field": "min_rounds", "operator": "gte", "value": 20}
    ]
    # W23 binds the staged avg_flash_duration metric (float-unsafe numerator).
    assert by_id["W23"]["metric_ids"] == ["player.avg_flash_duration"]

    # Every metric workload (all except the W08 semantic-contract passthrough)
    # renders all three dialects with binds + the SELECT shape and its limit.
    for workload_id in sorted(set(by_id) - {"W08"}):
        renderings = by_id[workload_id]["dialect_renderings"]
        assert set(renderings) == {"trino", "duckdb", "clickhouse"}
        for rendering in renderings.values():
            assert rendering["sql_hash"]
            assert rendering["bind_parameters"]
            assert rendering["bounded_result_shape"]["limit"] == by_id[workload_id]["limit"]
            assert rendering["internal_sql"].lstrip().upper().startswith("SELECT")


def test_composed_player_round_workloads_dialect_parity_modulo_main_prefix() -> None:
    """[M2 / AC2b]: STRUCTURAL DuckDB<->Trino parity for the new composed
    ``player_round_combat`` workloads (W09-W22).

    Phase-1a adds NO new source_sql body, so each composed metric's compiled Trino
    SQL is byte-identical to its DuckDB SQL once the documented ``main`` catalog
    prefix is stripped -- i.e. the value_expression (SUM / COUNT(*) / DOUBLE
    division / NULLIF / derived +/-) and the whole SELECT are identical by
    construction. This is the machine-safe proof that parity is preserved without a
    live engine, standing in for the deferred Stage-2 DuckDB==Trino value parity."""
    manifest_module = _load_manifest_module()

    manifest = manifest_module.build_compiled_workload_manifest()
    composed = [e for e in manifest if e["family"] == "player_round_combat"]
    # All 13 shipped composed metrics + the min_rounds-guarded variant (W09-W22),
    # plus W23 (avg_flash_duration). W23's numerator is a fractional-DOUBLE
    # SUM, but Phase-1b adds no new source body, so its Trino SQL is still
    # byte-identical to DuckDB modulo the `main.` prefix -- structural parity holds.
    assert {e["id"] for e in composed} == {f"W{index:02d}" for index in range(9, 24)}

    for entry in composed:
        trino_sql = entry["dialect_renderings"]["trino"]["internal_sql"]
        duckdb_sql = entry["dialect_renderings"]["duckdb"]["internal_sql"]
        # The ONLY governed dialect difference is the 3-part ``"main".`` catalog
        # prefix that Trino keeps and DuckDB drops. Strip it and the SQL is equal.
        assert trino_sql.replace('"main".', "") == duckdb_sql, (
            f"{entry['id']} ({entry['metric_ids']}): Trino/DuckDB SQL differ beyond "
            "the documented main-catalog prefix"
        )
        # DuckDB drops the catalog entirely; Trino keeps it -> a real difference
        # existed to strip (guards against a vacuous equality on identical strings).
        assert '"main".' in trino_sql
        assert '"main".' not in duckdb_sql


def test_compiled_workload_manifest_duckdb_renderings_drop_main_and_have_no_gap_notes() -> None:
    """After the compiler DuckDB dialect fix, every W01-W07 DuckDB
    rendering drops the `main` catalog and no longer contains the Trino-only
    `ARRAY[`/`CROSS JOIN UNNEST` construct. W06 (sniper_opening_pick_rate)
    and W05 (objective_conversion_rate) previously carried a DuckDB
    dialect_gap_note flagging "UNNEST-compatible role/objective workloads"
    for runtime validation (see `_dialect_gap_notes` in
    query_engine_benchmark_manifest.py) — that note is now gone because the
    DuckDB source_sql bodies use the native separate-SELECT-list UNNEST idiom
    instead of Trino's multi-arg CROSS JOIN UNNEST."""
    manifest_module = _load_manifest_module()

    manifest = manifest_module.build_compiled_workload_manifest()
    by_id = {entry["id"]: entry for entry in manifest}

    for workload_id in (f"W{index:02d}" for index in range(1, 8)):
        duckdb_rendering = by_id[workload_id]["dialect_renderings"]["duckdb"]
        sql = duckdb_rendering["internal_sql"]
        assert "main" not in sql.lower(), f"{workload_id}: unexpected `main` catalog in DuckDB SQL"
        assert "ARRAY[" not in sql, f"{workload_id}: unexpected Trino ARRAY[ in DuckDB SQL"
        assert "CROSS JOIN UNNEST" not in sql, f"{workload_id}: unexpected CROSS JOIN UNNEST"
        assert duckdb_rendering["dialect_gap_notes"] == []


def test_compiled_workload_manifest_records_clickhouse_mapping_gaps() -> None:
    manifest_module = _load_manifest_module()

    manifest = manifest_module.build_compiled_workload_manifest()
    by_id = {entry["id"]: entry for entry in manifest}

    clickhouse_opening = by_id["W01"]["dialect_renderings"]["clickhouse"]
    clickhouse_objective = by_id["W05"]["dialect_renderings"]["clickhouse"]
    clickhouse_contract = by_id["W08"]["dialect_renderings"]["clickhouse"]

    assert any(
        "accepted database/table mapping" in note
        for note in clickhouse_opening["dialect_gap_notes"]
    )
    assert any("ClickHouse requires" in note for note in clickhouse_objective["dialect_gap_notes"])
    assert clickhouse_contract["dialect_gap_notes"] == [
        "ClickHouse requires an accepted Delta access or native mapping before this Trino "
        "catalog surface can execute."
    ]


def test_dry_run_summary_marks_governed_workload_as_rendered(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_module = _load_manifest_module()

    monkeypatch.setattr(
        manifest_module,
        "package_probe",
        lambda module: manifest_module.Probe(
            module,
            "missing",
            f"Python module {module!r} probe skipped in unit test",
            {},
        ),
    )
    monkeypatch.setattr(
        manifest_module,
        "http_probe",
        lambda name, url: manifest_module.Probe(
            name,
            "missing",
            f"HTTP probe skipped for {url} in unit test",
            {},
        ),
    )
    monkeypatch.setattr(
        manifest_module,
        "duckdb_smoke_probe",
        lambda: manifest_module.Probe("duckdb_smoke", "missing", "skipped", {}),
    )
    monkeypatch.setattr(
        manifest_module,
        "resource_headroom_probe",
        lambda profile, output_dir: manifest_module.Probe(
            "resource_headroom",
            "not_enforced",
            "resource probe skipped in unit test",
            {"profile": profile, "resource_limits_enforced": False},
        ),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "query_engine_benchmark_manifest.py",
            "--profile",
            "4gb",
            "--output-dir",
            str(tmp_path),
        ],
    )

    assert manifest_module.main() == 0

    summary = json.loads((tmp_path / "dry_run_summary.json").read_text(encoding="utf-8"))
    assert summary["compiled_governed_workload_rendered"] is True
    assert "compiled_governed_workload_executed" not in summary
    assert summary["full_benchmark_executed"] is False
    assert summary["semantic_parity_executed"] is False
