from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm


def test_v2_active_pool_gate_flags_legacy_map_leakage() -> None:
    df = pd.DataFrame(
        {
            "candidate_map": ["ancient", "train", "nuke"],
        }
    )

    violations, metrics = tmm.evaluate_v2_active_pool_gate(
        df,
        target_name="leftover_v2",
        thresholds=tmm.DEFAULT_DATA_QUALITY_THRESHOLDS,
    )

    assert violations
    assert metrics["legacy_row_count"] == 1
    assert metrics["unexpected_candidate_maps"] == ["train"]


def test_starter_coverage_gate_reports_missing_groups_and_fails_below_threshold() -> None:
    source_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2"],
            "team_role": ["team_x", "team_y", "team_x", "team_y"],
            "candidate_map": ["ancient", "ancient", "nuke", "nuke"],
        }
    )
    target_df = pd.DataFrame(
        {
            "match_key": ["m1"],
            "team_role": ["team_x"],
            "candidate_map": ["ancient"],
            "starting_team_hltv_id": [10],
            "starting_team_side": ["team_x"],
        }
    )

    thresholds = {
        **tmm.DEFAULT_DATA_QUALITY_THRESHOLDS,
        "starter_coverage": {
            "min_group_coverage_rate": 0.8,
            "min_starting_team_hltv_id_coverage_rate": 0.8,
            "min_starting_team_side_coverage_rate": 0.8,
        },
    }
    violations, metrics = tmm.evaluate_starter_coverage_gate(source_df, target_df, thresholds=thresholds)

    assert violations
    assert metrics["source_group_count"] == 4
    assert metrics["covered_group_count"] == 1
    assert metrics["missing_group_count"] == 3


def test_leftover_completeness_gate_surfaces_incomplete_matches() -> None:
    source_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2"],
            "candidate_map": ["ancient", "nuke", "ancient", "nuke"],
        }
    )
    target_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2"],
            "candidate_map": ["ancient", "nuke", "ancient"],
            "is_leftover_label": [1, 0, 1],
        }
    )

    thresholds = {
        **tmm.DEFAULT_DATA_QUALITY_THRESHOLDS,
        "leftover_completeness": {
            "expected_rows_per_match": 2,
            "min_match_coverage_rate": 1.0,
            "max_incomplete_match_rate": 0.0,
        },
        "v2_active_pool": {
            "active_maps": ["ancient", "nuke"],
            "max_unexpected_row_rate": 0.0,
            "max_legacy_row_rate": 0.0,
        },
    }
    violations, metrics = tmm.evaluate_leftover_completeness_gate(
        source_df,
        target_df,
        label_col="is_leftover_label",
        thresholds=thresholds,
    )

    assert violations
    assert metrics["covered_match_count"] == 2
    assert metrics["incomplete_match_count"] == 1


def test_veto_format_eligibility_gate_reports_per_best_of_counts_and_diagnostics() -> None:
    audit_df = pd.DataFrame(
        {
            "match_key": ["bo1_ok", "bo1_bad", "bo3_ok", "bo5_bad"],
            "best_of": [1, 1, 3, 5],
            "veto_step_count": [7, 6, 7, 7],
            "ban_step_count": [6, 5, 4, 2],
            "pick_step_count": [0, 0, 2, 3],
            "leftover_step_count": [1, 1, 1, 1],
            "observed_action_template": [
                "ban,ban,ban,ban,ban,ban,leftover",
                "ban,ban,ban,ban,ban,leftover",
                "ban,ban,pick,pick,ban,ban,leftover",
                "ban,ban,pick,pick,pick,ban,leftover",
            ],
            "expected_action_template": [
                "ban,ban,ban,ban,ban,ban,leftover",
                "ban,ban,ban,ban,ban,ban,leftover",
                "ban,ban,pick,pick,ban,ban,leftover",
                "ban,ban,pick,pick,pick,pick,leftover",
            ],
            "exclusion_reason": ["eligible", "invalid_step_count", "eligible", "template_mismatch"],
            "is_trainable_veto_match": [1, 0, 1, 0],
        }
    )

    violations, metrics = tmm.evaluate_veto_format_eligibility_gate(
        audit_df,
        thresholds=tmm.DEFAULT_DATA_QUALITY_THRESHOLDS,
    )

    assert not violations
    assert metrics["trainable_match_count"] == 2
    assert metrics["malformed_match_count"] == 2
    assert metrics["best_of"]["1"]["trainable_match_count"] == 1
    assert metrics["best_of"]["1"]["malformed_match_count"] == 1
    assert metrics["best_of"]["3"]["trainable_match_count"] == 1
    assert metrics["best_of"]["5"]["malformed_match_count"] == 1
    assert metrics["excluded_reason_counts"] == {
        "invalid_step_count": 1,
        "template_mismatch": 1,
    }


def test_veto_format_eligibility_gate_rejects_missing_audit_columns() -> None:
    audit_df = pd.DataFrame(
        {
            "match_key": ["m1"],
            "best_of": [3],
        }
    )

    violations, metrics = tmm.evaluate_veto_format_eligibility_gate(
        audit_df,
        thresholds=tmm.DEFAULT_DATA_QUALITY_THRESHOLDS,
    )

    assert violations
    assert metrics["expected_veto_steps"] == 7


def test_resolve_target_slice_dimensions_adds_ordered_and_leftover_dimensions() -> None:
    ordered_rows = pd.DataFrame(
        {
            "team_role": ["team_x", "team_y"],
            "starting_team_side": ["team_x", "team_x"],
            "y_true": [1, 0],
        }
    )
    leftover_rows = pd.DataFrame(
        {
            "y_true": [1, 0],
        }
    )

    ordered_dimensions = tmm.resolve_target_slice_dimensions("team_pick_ordered_v2", ordered_rows)
    leftover_dimensions = tmm.resolve_target_slice_dimensions("leftover_v2", leftover_rows)

    assert ordered_dimensions == {
        "team_role": "team_role",
        "starting_team_side": "starting_team_side",
        "starter_alignment": "starter_alignment",
    }
    assert ordered_rows["starter_alignment"].tolist() == ["starter_team", "other_team"]
    assert leftover_dimensions == {"leftover_outcome": "leftover_outcome"}
    assert leftover_rows["leftover_outcome"].tolist() == ["leftover_yes", "leftover_no"]
