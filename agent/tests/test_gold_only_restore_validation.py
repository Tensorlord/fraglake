from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest


def _load_restore_module() -> Any:
    module_path = (
        Path(__file__).resolve().parents[1]
        / "scripts"
        / "migration"
        / "gold_only_restore_validation.py"
    )
    spec = importlib.util.spec_from_file_location("gold_only_restore_validation", module_path)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_manifest_records_approved_w01_w08_surfaces(tmp_path: Path) -> None:
    module = _load_restore_module()

    manifest = module.build_manifest(tmp_path, "file:///data/cs2-gold/")
    surfaces = manifest["required_w01_w08_surfaces"]
    by_workload: dict[str, list[str]] = {}
    for entry in surfaces:
        by_workload.setdefault(entry["workload_id"], []).append(entry["surface"])

    assert manifest["engine"] == "trino"
    assert manifest["approved_logical_surface"] == [
        "main.gold",
        "main.evidence_views",
        "main.gold_powerbi",
    ]
    assert by_workload["W01"] == ["main.evidence_views.v_player_opening_metrics"]
    assert by_workload["W02"] == ["main.evidence_views.v_player_utility_metrics"]
    assert by_workload["W03"] == ["main.evidence_views.v_player_trading_metrics"]
    assert by_workload["W04/W07"] == ["main.evidence_views.v_team_round_combat"]
    assert by_workload["W05"] == [
        "main.gold_powerbi.v_objective_events",
        "main.gold_powerbi.v_team_round_stats",
    ]
    assert by_workload["W06"] == ["main.evidence_views.v_player_sniping_metrics"]
    assert by_workload["W08"] == ["main.gold_powerbi.v_semantic_contract_validation_summary"]
    assert manifest["objective_restore_contract"]["derived_output_fields"] == [
        "objective_type",
        "side",
        "opponent",
        "team",
        "site",
        "map",
        "match",
        "date",
    ]
    assert manifest["objective_restore_contract"]["derived_domains"] == {
        "objective_type": ["plant", "defuse", "retake"],
        "side": ["T", "CT"],
    }
    assert "VPS sizing simulation gate" in manifest["storage_footprint_policy"]


def test_scan_gold_root_flags_bronze_and_silver_paths(tmp_path: Path) -> None:
    module = _load_restore_module()
    approved = tmp_path / "main" / "evidence_views" / "v_player_opening_metrics"
    forbidden = tmp_path / "main" / "bronze" / "raw_events"
    approved.mkdir(parents=True)
    forbidden.mkdir(parents=True)
    (approved / "part-000.parquet").write_bytes(b"approved")
    (forbidden / "part-000.parquet").write_bytes(b"forbidden")

    inventory = module.scan_gold_root(tmp_path)

    assert inventory["status"] == "blocked"
    assert inventory["parquet_files"] == 2
    assert any("bronze" in path for path in inventory["forbidden_paths"])
    assert "candidate root contains bronze/silver path parts" in inventory["blockers"]


def test_scan_gold_root_marks_missing_path_as_blocker(tmp_path: Path) -> None:
    module = _load_restore_module()
    missing_root = tmp_path / "missing-gold-root"

    inventory = module.scan_gold_root(missing_root)

    assert inventory["status"] == "missing"
    assert inventory["path"] == str(missing_root)
    assert inventory["blockers"] == ["candidate root does not exist"]


def test_validation_sql_contains_row_count_date_contract_and_dependency_checks() -> None:
    module = _load_restore_module()

    sql = module.build_validation_sql("file:///data/cs2-gold")

    assert "main.information_schema.tables" in sql
    assert "required_objective_columns" in sql
    assert "main.information_schema.columns" in sql
    assert "v_team_round_stats" in sql
    assert "objective_type IN ('plant', 'defuse', 'retake')" in sql
    assert "COUNT(*) AS row_count" in sql
    assert "MIN(match_date) AS min_match_date" in sql
    assert "v_semantic_contract_validation_summary" in sql
    assert "semantic_contract_failed_rows" in sql
    assert "regexp_like(lower(view_definition)" in sql
    assert "bronze|silver" in sql


def test_main_writes_manifest_and_validation_sql(tmp_path: Path, monkeypatch: Any) -> None:
    module = _load_restore_module()
    output_dir = tmp_path / "out"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "gold_only_restore_validation.py",
            "--output-dir",
            str(output_dir),
        ],
    )

    assert module.main() == 0

    manifest = json.loads(
        (output_dir / "gold_only_restore_manifest.json").read_text(encoding="utf-8")
    )
    sql = (output_dir / "restore_validation.sql").read_text(encoding="utf-8")
    assert manifest["filesystem_inventory"]["status"] == "not_run"
    assert "W01" in sql


def test_main_exits_two_when_missing_gold_root_is_gated(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    module = _load_restore_module()
    output_dir = tmp_path / "out"
    missing_root = tmp_path / "missing-gold-root"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "gold_only_restore_validation.py",
            "--gold-root",
            str(missing_root),
            "--output-dir",
            str(output_dir),
            "--fail-on-blockers",
        ],
    )

    assert module.main() == 2

    manifest = json.loads(
        (output_dir / "gold_only_restore_manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["filesystem_inventory"]["status"] == "missing"
    assert manifest["filesystem_inventory"]["blockers"] == ["candidate root does not exist"]


@pytest.mark.parametrize(
    ("case", "expected_blockers"),
    [
        (
            "missing_round_team_surface",
            ["main.gold_powerbi.v_team_round_stats: missing required objective restore surface"],
        ),
        (
            "missing_objective_round_num",
            ["main.gold_powerbi.v_objective_events: missing required columns round_num"],
        ),
    ],
)
def test_objective_restore_contract_reports_incomplete_manifest_inputs(
    case: str,
    expected_blockers: list[str],
) -> None:
    module = _load_restore_module()
    surfaces = {
        surface: tuple(columns)
        for surface, columns in module.OBJECTIVE_REQUIRED_SURFACES.items()
    }

    if case == "missing_round_team_surface":
        surfaces.pop("main.gold_powerbi.v_team_round_stats")
    elif case == "missing_objective_round_num":
        surfaces["main.gold_powerbi.v_objective_events"] = tuple(
            column
            for column in surfaces["main.gold_powerbi.v_objective_events"]
            if column != "round_num"
        )
    else:
        raise AssertionError(f"Unhandled test case: {case}")

    assert module.validate_objective_restore_contract(surfaces) == expected_blockers
