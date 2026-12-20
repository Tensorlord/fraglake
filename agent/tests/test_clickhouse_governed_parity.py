from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from scripts.benchmarks import clickhouse_governed_parity as parity
from scripts.benchmarks.query_engine_benchmark_manifest import Probe


def test_profiles_block_without_approved_mapping() -> None:
    delta_probe = Probe("gold_delta_root", "missing", "no delta root", {})
    fallback_probe = Probe("approved_materialized_gold_fallback", "not_run", "no fallback", {})
    delta_compatibility = Probe(
        "clickhouse_delta_compatibility",
        "not_run",
        "no delta evidence",
        {},
    )

    native_checks = parity.build_source_surface_checks(
        profile="clickhouse_native_ingest",
        data_root=None,
        materialized_manifest=None,
        delta_probe=delta_probe,
        fallback_probe=fallback_probe,
        delta_compatibility=delta_compatibility,
    )
    delta_checks = parity.build_source_surface_checks(
        profile="clickhouse_delta_access",
        data_root=None,
        materialized_manifest=None,
        delta_probe=delta_probe,
        fallback_probe=fallback_probe,
        delta_compatibility=delta_compatibility,
    )

    assert {check["workload_id"] for check in native_checks} == {
        f"W{index:02d}" for index in range(1, 9)
    }
    assert all(check["status"] == "blocked" for check in native_checks)
    assert all(check["status"] == "blocked" for check in delta_checks)
    assert any(
        "native-ingest requires an approved source mapping or true Delta root"
        in check["blockers"]
        for check in native_checks
    )
    assert any(
        "Delta-access requires approved ClickHouse Delta compatibility evidence"
        in check["blockers"]
        for check in delta_checks
    )


def test_w05_requires_objective_events_and_round_team_context_surfaces() -> None:
    assert parity.REQUIRED_SURFACES_BY_WORKLOAD["W05"] == (
        "main.gold_powerbi.v_objective_events",
        "main.gold_powerbi.v_team_round_stats",
    )
    assert parity.REQUIRED_COLUMNS_BY_WORKLOAD["W05"] == {
        "main.gold_powerbi.v_objective_events": (
            "match_date",
            "match_id",
            "map_partition",
            "round_num",
            "map_name",
            "bomb_site",
            "plant_attempts",
            "successful_plants",
            "defuse_attempts",
            "successful_defuses",
        ),
        "main.gold_powerbi.v_team_round_stats": (
            "match_id",
            "map_partition",
            "round_num",
            "team_side",
            "team_name",
        ),
    }


def test_native_manifest_mapping_does_not_satisfy_delta_access(tmp_path: Path) -> None:
    root = tmp_path / "gold"
    source_dir = root / "evidence_views" / "v_player_opening_metrics"
    source_dir.mkdir(parents=True)
    (source_dir / "part-000.parquet").write_bytes(b"not read by this unit test")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "approval": {"status": "approved"},
                "surface": {"kind": "materialized_gold_fallback"},
                "semantics": {
                    "governed_metric_semantics_changed": False,
                    "workload_ids": [f"W{index:02d}" for index in range(1, 9)],
                    "source_surface_mappings": {
                        "main.evidence_views.v_player_opening_metrics": {
                            "path": "evidence_views/v_player_opening_metrics",
                            "format": "parquet",
                            "columns": list(
                                parity.REQUIRED_COLUMNS_BY_WORKLOAD["W01"][
                                    "main.evidence_views.v_player_opening_metrics"
                                ]
                            ),
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    delta_probe = Probe("gold_delta_root", "missing", "no delta root", {})
    fallback_probe = Probe(
        "approved_materialized_gold_fallback",
        "available",
        "approved fallback",
        {},
    )
    delta_compatibility = Probe(
        "clickhouse_delta_compatibility",
        "not_run",
        "no delta evidence",
        {},
    )

    native_checks = parity.build_source_surface_checks(
        profile="clickhouse_native_ingest",
        data_root=root,
        materialized_manifest=manifest,
        delta_probe=delta_probe,
        fallback_probe=fallback_probe,
        delta_compatibility=delta_compatibility,
    )
    delta_checks = parity.build_source_surface_checks(
        profile="clickhouse_delta_access",
        data_root=root,
        materialized_manifest=manifest,
        delta_probe=delta_probe,
        fallback_probe=fallback_probe,
        delta_compatibility=delta_compatibility,
    )

    native_opening = next(check for check in native_checks if check["workload_id"] == "W01")
    delta_opening = next(check for check in delta_checks if check["workload_id"] == "W01")

    assert native_opening["status"] == "available"
    assert native_opening["source_database_table_mapping"]["clickhouse_database"] == (
        "bench_evidence_views"
    )
    assert delta_opening["status"] == "blocked"
    assert (
        "Delta-access requires a true Delta root with _delta_log"
        in delta_opening["blockers"]
    )


def test_matching_parquet_directories_without_manifest_remain_blocked(tmp_path: Path) -> None:
    root = tmp_path / "cached_parquet"
    source_dir = root / "evidence_views" / "v_player_opening_metrics"
    source_dir.mkdir(parents=True)
    (source_dir / "part-000.parquet").write_bytes(b"not approved by directory presence")
    delta_probe = Probe("gold_delta_root", "missing", "no delta root", {})
    fallback_probe = Probe("approved_materialized_gold_fallback", "not_run", "no fallback", {})
    delta_compatibility = Probe(
        "clickhouse_delta_compatibility",
        "not_run",
        "no delta evidence",
        {},
    )

    checks = parity.build_source_surface_checks(
        profile="clickhouse_native_ingest",
        data_root=root,
        materialized_manifest=None,
        delta_probe=delta_probe,
        fallback_probe=fallback_probe,
        delta_compatibility=delta_compatibility,
    )
    opening = next(check for check in checks if check["workload_id"] == "W01")

    assert opening["status"] == "blocked"
    assert opening["mapping"]["mode"] == "unapproved_discovered_parquet"
    assert opening["blockers"] == [
        "missing approved Delta root/materialized fallback mapping; "
        "matching parquet directories do not approve a governed source surface"
    ]


def test_clickhouse_catalog_reference_rewrite_is_limited_to_native_profile() -> None:
    sql = (
        'SELECT "player_name" FROM "main"."evidence_views"."v_player_opening_metrics" '
        'JOIN "main"."gold_powerbi"."v_objective_events" USING ("match_date")'
    )

    native_sql, notes = parity.rewrite_clickhouse_catalog_references(
        sql,
        profile="clickhouse_native_ingest",
    )
    delta_sql, delta_notes = parity.rewrite_clickhouse_catalog_references(
        sql,
        profile="clickhouse_delta_access",
    )

    assert '"main"."evidence_views"."v_player_opening_metrics"' not in native_sql
    assert '"bench_evidence_views"."v_player_opening_metrics"' in native_sql
    assert '"bench_gold_powerbi"."v_objective_events"' in native_sql
    assert notes[0]["reason"].startswith("ClickHouse native-ingest tables are mapped")
    assert delta_sql == sql
    assert delta_notes == []


def test_dialect_gap_checks_record_parameter_binding_and_w08_gate() -> None:
    compiled = [
        {
            "id": "W08",
            "metric_ids": [],
            "source_views": ["main.gold_powerbi.v_semantic_contract_validation_summary"],
            "dialect_renderings": {
                "clickhouse": {
                    "sql_hash": "abc123",
                    "bind_parameters": {"p001": "2026-03-01"},
                    "internal_sql": "SELECT * WHERE x = :p001",
                    "dialect_gap_notes": [],
                }
            },
        }
    ]
    parameter_probe = Probe("clickhouse_parameter_binding", "not_run", "missing runtime", {})

    gaps = parity.build_dialect_gap_checks(compiled, parameter_probe)

    assert gaps == [
        {
            "workload_id": "W08",
            "metric_ids": [],
            "source_views": ["main.gold_powerbi.v_semantic_contract_validation_summary"],
            "clickhouse_sql_hash": "abc123",
            "bind_parameter_names": ["p001"],
            "parameter_binding_probe": {
                "name": "clickhouse_parameter_binding",
                "status": "not_run",
                "detail": "missing runtime",
                "evidence": {},
            },
            "status": "blocked",
            "notes": [
                ":p001-style parameter binding must be accepted by clickhouse-connect "
                "before runtime parity can pass.",
                "W08 semantic contract must pass before any ClickHouse profile can be "
                "recommended as a deployment target.",
            ],
        }
    ]


def test_main_writes_blocker_artifacts_without_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output_dir = tmp_path / "parity"
    report_path = tmp_path / "clickhouse_report.md"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "clickhouse_governed_parity.py",
            "--output-dir",
            str(output_dir),
            "--trino-baseline-summary",
            str(tmp_path / "missing_baseline.json"),
            "--report-output",
            str(report_path),
        ],
    )

    assert parity.main() == 0

    summary = json.loads((output_dir / "summary.json").read_text(encoding="utf-8"))
    assert summary["task_id"] == "clickhouse-governed-parity"
    assert summary["status"] == "blocked"
    assert summary["accepted_profiles"] == []
    assert set(summary["profiles"]) == {
        "clickhouse_native_ingest",
        "clickhouse_delta_access",
    }
    assert summary["profiles"]["clickhouse_native_ingest"]["accepted"] is False
    assert summary["profiles"]["clickhouse_delta_access"]["accepted"] is False
    assert summary["parameter_binding_probe"]["status"] in {"not_run", "error"}
    assert (output_dir / "source_surface_mapping.json").exists()
    assert (output_dir / "dialect_gap_checks.json").exists()
    assert (output_dir / "parity_clickhouse_vs_trino.json").exists()
    assert report_path.exists()
