from __future__ import annotations

from dataclasses import dataclass
import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm


def test_target_specs_include_ordered_matrix_slot_grouping() -> None:
    spec = tmm.TARGET_SPECS["ordered_matrix"]
    assert spec.label_col == "is_order_slot_label"
    assert spec.mode == "group_multiclass"
    assert spec.primary_metric == "multiclass_logloss"
    assert spec.group_cols == ("match_key", "order_slot")


def test_resolve_runtime_defaults_for_ordered_target() -> None:
    view, function_name = tmm.resolve_runtime_train_view_and_scoring_function(
        requested_targets=["ordered_matrix"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
    )
    assert view == tmm.DEFAULT_ORDERED_VIEW
    assert function_name == tmm.ORDERED_SCORING_FUNCTION_NAME


def test_resolve_runtime_defaults_for_ordered_v2_target() -> None:
    view, function_name, scoring_sql_path = tmm.resolve_runtime_training_artifacts(
        requested_targets=[tmm.ORDERED_V2_TARGET],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
        scoring_sql_path=tmm.DEFAULT_SCORING_SQL_PATH,
    )
    assert view == tmm.DEFAULT_ORDERED_V2_VIEW
    assert function_name == tmm.ORDERED_V2_SCORING_FUNCTION_NAME
    assert Path(scoring_sql_path).name == "03_upcoming_match_scoring_function.sql"


def test_normalize_group_probabilities_normalizes_each_slot_group() -> None:
    df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m1", "m1"],
            "order_slot": [1, 1, 2, 2],
            "candidate_map": ["Ancient", "Nuke", "Ancient", "Nuke"],
        }
    )
    raw = np.array([2.0, 1.0, 1.0, 3.0], dtype=float)

    normalized = tmm.normalize_group_probabilities(df, raw, group_cols=("match_key", "order_slot"))

    out = df.copy()
    out["p"] = normalized
    sums = out.groupby(["match_key", "order_slot"])["p"].sum().tolist()
    assert sums == pytest.approx([1.0, 1.0], abs=1e-12)
    assert normalized.tolist() == pytest.approx([2.0 / 3.0, 1.0 / 3.0, 0.25, 0.75], abs=1e-12)


def test_evaluate_group_multiclass_uses_slot_level_groups() -> None:
    df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m1", "m1"],
            "order_slot": [1, 1, 2, 2],
            "candidate_map": ["Ancient", "Nuke", "Ancient", "Nuke"],
            "is_order_slot_label": [1, 0, 0, 1],
        }
    )
    probs = np.array([0.8, 0.2, 0.3, 0.7], dtype=float)

    metrics = tmm.evaluate_group_multiclass(
        df=df,
        label_col="is_order_slot_label",
        normalized_prob=probs,
        group_cols=("match_key", "order_slot"),
    )

    expected_logloss = (-math.log(0.8) - math.log(0.7)) / 2.0
    assert metrics["valid_groups"] == 2.0
    assert metrics["valid_matches"] == 2.0
    assert metrics["skipped_matches"] == 0.0
    assert metrics["multiclass_logloss"] == pytest.approx(expected_logloss, abs=1e-12)
    assert metrics["top1_accuracy"] == 1.0


def test_missing_train_view_error_for_ordered_view_includes_ordered_remediation() -> None:
    message = tmm.build_missing_train_view_error(tmm.DEFAULT_ORDERED_VIEW)
    assert tmm.DEFAULT_ORDERED_VIEW in message
    assert "04_map_targets_training_features.sql" in message
    assert "ordered_matrix requires ordered artifacts" in message


def test_missing_train_view_error_for_default_view_includes_execution_order() -> None:
    message = tmm.build_missing_train_view_error(tmm.DEFAULT_VIEW)
    assert tmm.DEFAULT_VIEW in message
    assert "00_source_data_profile.sql" in message
    assert "05_map_prediction_scoring_function_alias.sql" in message


def test_group_label_integrity_gate_flags_zero_and_multi_positive_groups() -> None:
    df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2", "m3", "m3"],
            "order_slot": [1, 1, 1, 1, 1, 1],
            "candidate_map": ["ancient", "nuke", "ancient", "nuke", "ancient", "nuke"],
            "is_order_slot_label": [1, 0, 0, 0, 1, 1],
        }
    )
    violations, metrics = tmm.evaluate_group_label_integrity_gate(
        df,
        label_col="is_order_slot_label",
        group_cols=("match_key", "order_slot"),
        thresholds={"group_label_integrity": {"max_invalid_group_rate": 0.2}},
    )

    assert metrics["total_groups"] == 3
    assert metrics["zero_positive_groups"] == 1
    assert metrics["multi_positive_groups"] == 1
    assert metrics["invalid_groups"] == 2
    assert violations


def test_apply_ordered_active_map_filter_uses_recent_positive_map_pool() -> None:
    split = tmm.SplitData(
        train_df=pd.DataFrame(
            {
                "match_key": ["m1", "m1", "m2", "m2"],
                "order_slot": [1, 1, 1, 1],
                "candidate_map": ["ancient", "nuke", "inferno", "nuke"],
                "is_order_slot_label": [1, 0, 1, 0],
                "match_datetime": pd.to_datetime(
                    ["2026-03-10 10:00:00", "2026-03-10 10:00:00", "2025-01-01 10:00:00", "2025-01-01 10:00:00"]
                ),
            }
        ),
        test_df=pd.DataFrame(
            {
                "match_key": ["m3", "m3"],
                "order_slot": [1, 1],
                "candidate_map": ["ancient", "nuke"],
                "is_order_slot_label": [1, 0],
                "match_datetime": pd.to_datetime(["2026-03-12 10:00:00", "2026-03-12 10:00:00"]),
            }
        ),
    )

    filtered, metrics = tmm.apply_ordered_active_map_filter(
        split,
        target_spec=tmm.TARGET_SPECS["ordered_matrix"],
        lookback_days=30,
    )

    assert metrics["pool"]["active_maps"] == ["ancient"]
    assert set(filtered.train_df["candidate_map"].tolist()) == {"ancient"}
    assert set(filtered.test_df["candidate_map"].tolist()) == {"ancient"}


def test_ordered_slot_frequency_baseline_prefers_frequent_slot_map() -> None:
    target_spec = tmm.TARGET_SPECS["ordered_matrix"]
    train_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2", "m3", "m3"],
            "order_slot": [1, 1, 1, 1, 1, 1],
            "candidate_map": ["ancient", "nuke", "ancient", "nuke", "ancient", "nuke"],
            "is_order_slot_label": [1, 0, 1, 0, 0, 1],
        }
    )
    score_df = pd.DataFrame(
        {
            "match_key": ["m4", "m4"],
            "order_slot": [1, 1],
            "candidate_map": ["ancient", "nuke"],
            "is_order_slot_label": [0, 1],
        }
    )

    prob = tmm.build_ordered_slot_frequency_baseline_probabilities(
        train_df,
        score_df,
        target_spec=target_spec,
        laplace_alpha=1.0,
    )
    assert prob.sum() == pytest.approx(1.0, abs=1e-12)
    assert prob[0] > prob[1]


def test_ordered_v2_target_spec_uses_step_grouping() -> None:
    spec = tmm.TARGET_SPECS[tmm.ORDERED_V2_TARGET]
    assert spec.label_col == "is_step_target_map"
    assert spec.mode == "group_multiclass"
    assert spec.primary_metric == "multiclass_logloss"
    assert spec.group_cols == ("match_key", "veto_step_index")


def test_normalize_group_probabilities_zeroes_unavailable_rows() -> None:
    df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m1"],
            "veto_step_index": [3, 3, 3],
            "candidate_map": ["ancient", "nuke", "inferno"],
            "is_candidate_available": [1, 0, 1],
        }
    )
    raw = np.array([0.1, 0.9, 0.2], dtype=float)

    normalized = tmm.normalize_group_probabilities(
        df,
        raw,
        group_cols=("match_key", "veto_step_index"),
        availability_mask_col="is_candidate_available",
    )

    assert normalized.tolist() == pytest.approx([1.0 / 3.0, 0.0, 2.0 / 3.0], abs=1e-12)


def test_ordered_v2_step_frequency_baseline_respects_remaining_map_mask() -> None:
    target_spec = tmm.TARGET_SPECS[tmm.ORDERED_V2_TARGET]
    train_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m1", "m2", "m2", "m2"],
            "veto_step_index": [3, 3, 3, 3, 3, 3],
            "next_action": ["pick"] * 6,
            "next_actor_role": ["team_x"] * 6,
            "candidate_map": ["ancient", "nuke", "inferno", "ancient", "nuke", "inferno"],
            "is_candidate_available": [1, 0, 1, 1, 0, 1],
            "is_step_target_map": [1, 0, 0, 1, 0, 0],
        }
    )
    score_df = pd.DataFrame(
        {
            "match_key": ["m3", "m3", "m3"],
            "veto_step_index": [3, 3, 3],
            "next_action": ["pick", "pick", "pick"],
            "next_actor_role": ["team_x", "team_x", "team_x"],
            "candidate_map": ["ancient", "nuke", "inferno"],
            "is_candidate_available": [1, 0, 1],
            "is_step_target_map": [0, 0, 1],
        }
    )

    prob = tmm.build_ordered_v2_step_frequency_baseline_probabilities(
        train_df,
        score_df,
        target_spec=target_spec,
        laplace_alpha=1.0,
    )
    assert prob.sum() == pytest.approx(1.0, abs=1e-12)
    assert prob[1] == pytest.approx(0.0, abs=1e-12)
    assert prob[0] > prob[2]
MAP_UNIVERSE = (
    "ancient",
    "anubis",
    "dust2",
    "inferno",
    "mirage",
    "nuke",
    "vertigo",
)

REMOVAL_ACTIONS = {"ban", "pick", "leftover"}


@dataclass(frozen=True)
class VetoEvent:
    step_index: int
    actor_role: str
    action: str
    map_name: str


def _normalize_action(action: str) -> str | None:
    action_l = action.strip().lower()
    if action_l in {"ban", "banned", "remove", "removed"}:
        return "ban"
    if action_l in {"pick", "picked"}:
        return "pick"
    if action_l in {"leftover", "left_over", "decider", "remain", "remaining"}:
        return "leftover"
    return None


def _sorted_events(events: list[VetoEvent]) -> list[VetoEvent]:
    return sorted(events, key=lambda event: event.step_index)


def _prefix_state(events: list[VetoEvent], step_index: int) -> str:
    prefix_events = [event for event in _sorted_events(events) if event.step_index < step_index]
    return " | ".join(
        f"{event.step_index}:{event.actor_role}:{_normalize_action(event.action) or ''}:{event.map_name.lower()}"
        for event in prefix_events
    )


def _remaining_maps(events: list[VetoEvent], step_index: int) -> list[str]:
    used = {
        event.map_name.lower()
        for event in _sorted_events(events)
        if event.step_index < step_index and (_normalize_action(event.action) in REMOVAL_ACTIONS)
    }
    return [map_name for map_name in MAP_UNIVERSE if map_name not in used]


def _remaining_map_mask(remaining_maps: list[str]) -> str:
    available = set(remaining_maps)
    return ",".join(f"{map_name}:{1 if map_name in available else 0}" for map_name in MAP_UNIVERSE)


def _reconstruct_prefix_rows(events: list[VetoEvent]) -> list[dict]:
    rows: list[dict] = []
    for event in _sorted_events(events):
        remaining = _remaining_maps(events, event.step_index)
        rows.append(
            {
                "step_index": event.step_index,
                "action_map": event.map_name.lower(),
                "normalized_action": _normalize_action(event.action),
                "prefix_state": _prefix_state(events, event.step_index),
                "remaining_maps_before_step": remaining,
                "remaining_map_count_before_step": len(remaining),
                "remaining_map_mask_before_step": _remaining_map_mask(remaining),
            }
        )
    return rows


def _bo_sequences() -> dict[int, list[VetoEvent]]:
    return {
        1: [
            VetoEvent(1, "team_x", "ban", "nuke"),
            VetoEvent(2, "team_y", "removed", "ancient"),
            VetoEvent(3, "team_x", "banned", "anubis"),
            VetoEvent(4, "team_y", "ban", "mirage"),
            VetoEvent(5, "team_x", "remove", "dust2"),
            VetoEvent(6, "team_y", "ban", "vertigo"),
            VetoEvent(7, "team_x", "decider", "inferno"),
        ],
        3: [
            VetoEvent(1, "team_x", "ban", "nuke"),
            VetoEvent(2, "team_y", "ban", "anubis"),
            VetoEvent(3, "team_x", "pick", "inferno"),
            VetoEvent(4, "team_y", "picked", "mirage"),
            VetoEvent(5, "team_x", "ban", "vertigo"),
            VetoEvent(6, "team_y", "left_over", "ancient"),
        ],
        5: [
            VetoEvent(1, "team_x", "ban", "nuke"),
            VetoEvent(2, "team_y", "ban", "anubis"),
            VetoEvent(3, "team_x", "pick", "inferno"),
            VetoEvent(4, "team_y", "pick", "mirage"),
            VetoEvent(5, "team_x", "picked", "ancient"),
            VetoEvent(6, "team_y", "pick", "dust2"),
            VetoEvent(7, "team_x", "remain", "vertigo"),
        ],
    }


def _mask_to_remaining_map_names(mask: str) -> list[str]:
    parts = [part for part in mask.split(",") if part]
    out: list[str] = []
    for part in parts:
        map_name, value = part.split(":", 1)
        if value == "1":
            out.append(map_name)
    return out


def test_reconstruction_is_deterministic_for_bo1_bo3_bo5() -> None:
    for best_of, events in _bo_sequences().items():
        rows = _reconstruct_prefix_rows(events)
        assert rows, f"no rows reconstructed for bo{best_of}"

        for row in rows:
            assert row["action_map"] in row["remaining_maps_before_step"], (
                f"bo{best_of} step {row['step_index']} picked map outside available pool"
            )
            decoded_remaining = _mask_to_remaining_map_names(row["remaining_map_mask_before_step"])
            assert decoded_remaining == row["remaining_maps_before_step"]
            assert row["remaining_map_count_before_step"] == len(row["remaining_maps_before_step"])


def test_partial_prefix_matches_historical_reconstruction() -> None:
    events = _bo_sequences()[3]
    rows = _reconstruct_prefix_rows(events)

    for row in rows:
        partial_prefix_events = [event for event in events if event.step_index < row["step_index"]]
        partial_prefix_last_step = max((event.step_index for event in partial_prefix_events), default=0)
        partial_remaining = _remaining_maps(partial_prefix_events, partial_prefix_last_step + 1)
        partial_mask = _remaining_map_mask(partial_remaining)
        partial_state = _prefix_state(partial_prefix_events, partial_prefix_last_step + 1)

        assert partial_remaining == row["remaining_maps_before_step"]
        assert partial_mask == row["remaining_map_mask_before_step"]
        assert partial_state == row["prefix_state"]


def test_malformed_or_unknown_actions_do_not_break_pool_invariants() -> None:
    events = [
        VetoEvent(1, "team_x", "BAN", "nuke"),
        VetoEvent(2, "team_y", "weird_action", "ancient"),
        VetoEvent(3, "team_x", "pick", "inferno"),
    ]
    rows = _reconstruct_prefix_rows(events)

    row_at_step_3 = next(row for row in rows if row["step_index"] == 3)
    assert "ancient" in row_at_step_3["remaining_maps_before_step"]
    assert row_at_step_3["remaining_map_count_before_step"] == len(MAP_UNIVERSE) - 1
