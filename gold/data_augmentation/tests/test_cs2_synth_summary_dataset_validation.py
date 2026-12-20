from __future__ import annotations

from copy import deepcopy
import tempfile
import unittest
from pathlib import Path

from data_augmentation.cs2_synth.config import SyntheticConfig
from data_augmentation.cs2_synth.dataset_validation import (
    validate_dataset_records,
    validate_output_path,
)
from data_augmentation.cs2_synth.detail_tables import generate_detail_round_facts
from data_augmentation.cs2_synth.event_tables import generate_event_tables
from data_augmentation.cs2_synth.generation import generate_match_skeletons
from data_augmentation.cs2_synth.round_facts import generate_core_round_facts
from data_augmentation.cs2_synth.summary_tables import generate_summary_tables
from data_augmentation.cs2_synth.writers import write_table_records


def _records(matches: int = 1, seed: int = 42) -> dict[str, list[dict]]:
    config = SyntheticConfig(matches=matches, seed=seed)
    skeletons = generate_match_skeletons(config)
    core_facts = generate_core_round_facts(skeletons, config=config)
    event_facts = generate_event_tables(skeletons, core_facts, config=config)
    detail_facts = generate_detail_round_facts(core_facts, config=config)
    summary_facts = generate_summary_tables(
        core_facts,
        event_facts=event_facts,
        detail_facts=detail_facts,
    )
    records = {}
    for facts in (core_facts, event_facts, detail_facts, summary_facts):
        records.update(facts.to_table_records())
    return records


class Cs2SynthSummaryDatasetValidationTests(unittest.TestCase):
    def test_player_summary_aggregates_player_round_and_utility_rows(self) -> None:
        records = _records()
        summary = records["gold_match_player_summary"][0]
        player_rows = [
            row
            for row in records["gold_player_round_stats"]
            if row["match_map_id"] == summary["match_map_id"]
            and row["player_id"] == summary["player_id"]
        ]
        utility_rows = [
            row
            for row in records["gold_utility_impact"]
            if row["match_map_id"] == summary["match_map_id"]
            and row["player_id"] == summary["player_id"]
        ]

        self.assertEqual(summary["rounds_played"], len(player_rows))
        self.assertEqual(summary["rounds_won"], sum(row["round_won"] for row in player_rows))
        self.assertEqual(summary["kills"], sum(row["kills"] for row in player_rows))
        self.assertEqual(summary["deaths"], sum(row["deaths"] for row in player_rows))
        self.assertEqual(summary["assists"], sum(row["assists"] for row in player_rows))
        self.assertEqual(
            summary["damage_dealt"],
            sum(row["damage_dealt"] for row in player_rows),
        )
        self.assertEqual(
            summary["total_utility_actions"],
            sum(row["total_utility_actions"] for row in utility_rows),
        )
        self.assertEqual(
            summary["adr"],
            round(summary["damage_dealt"] / summary["rounds_played"], 6),
        )
        self.assertEqual(
            summary["kast_rate"],
            round(summary["kast_rounds"] / summary["rounds_played"], 6),
        )
        self.assertEqual(
            summary["kdr_ratio"],
            round(summary["kills"] / max(summary["deaths"], 1), 6),
        )

    def test_team_summary_aggregates_side_stints_and_buy_objective_trade_rows(self) -> None:
        records = _records(seed=43)
        summary = records["gold_match_team_summary"][0]
        team_rows = [
            row
            for row in records["gold_team_round_stats"]
            if row["match_map_id"] == summary["match_map_id"]
            and row["team_id"] == summary["team_id"]
            and row["side_id"] == summary["side_id"]
            and summary["first_round_num"] <= row["round_num"] <= summary["last_round_num"]
        ]
        economy_rows = [
            row
            for row in records["gold_economy_round"]
            if row["match_map_id"] == summary["match_map_id"]
            and row["team_id"] == summary["team_id"]
            and summary["first_round_num"] <= row["round_num"] <= summary["last_round_num"]
        ]

        self.assertEqual(summary["rounds_played"], len(team_rows))
        self.assertEqual(summary["rounds_won"], sum(row["round_won"] for row in team_rows))
        self.assertEqual(summary["rounds_lost"], summary["rounds_played"] - summary["rounds_won"])
        self.assertEqual(summary["kills"], sum(row["kills"] for row in team_rows))
        self.assertEqual(summary["deaths"], sum(row["deaths"] for row in team_rows))
        self.assertEqual(
            summary["eco_rounds"],
            sum(1 for row in economy_rows if row["buy_type"] == "eco"),
        )
        self.assertGreaterEqual(summary["win_rate"], 0.0)
        self.assertLessEqual(summary["win_rate"], 1.0)
        for rate_field in (
            "defuse_success_rate",
            "opening_conversion_rate",
            "eco_win_rate",
            "force_win_rate",
            "full_win_rate",
        ):
            self.assertGreaterEqual(summary[rate_field], 0.0)
            self.assertLessEqual(summary[rate_field], 1.0)

    def test_dataset_validation_passes_generated_records(self) -> None:
        report = validate_dataset_records(_records(matches=2, seed=44))

        self.assertTrue(report.passed)
        self.assertEqual(report.hard_failures, ())
        self.assertEqual(report.soft_warnings, ())
        self.assertIn("hard_rule_failures", report.to_dict())
        self.assertIn("soft_rule_drift_warnings", report.to_dict())

    def test_validation_fails_closed_on_summary_drift(self) -> None:
        records = _records(seed=45)
        bad_records = deepcopy(records)
        bad_records["gold_match_player_summary"][0]["kills"] += 1

        report = validate_dataset_records(bad_records)

        self.assertFalse(report.passed)
        self.assertTrue(
            any(finding.rule == "summary.aggregate_consistency" for finding in report.hard_failures)
        )

    def test_validation_fails_closed_on_score_winner_drift(self) -> None:
        records = _records(seed=46)
        bad_records = deepcopy(records)
        for row in bad_records["gold_team_round_stats"]:
            if row["round_num"] == 1:
                row["ct_score"] += 1

        report = validate_dataset_records(bad_records)

        self.assertFalse(report.passed)
        self.assertTrue(any(finding.rule.startswith("scores.") for finding in report.hard_failures))

    def test_validation_fails_closed_on_missing_required_column(self) -> None:
        records = _records(seed=47)
        bad_records = deepcopy(records)
        for row in bad_records["gold_player_round_stats"]:
            row.pop("kills")

        report = validate_dataset_records(bad_records)

        self.assertFalse(report.passed)
        self.assertTrue(
            any(finding.rule == "schema.required_column" for finding in report.hard_failures)
        )

    def test_output_path_validation_fails_on_missing_column_in_empty_table(self) -> None:
        records = _records(matches=2, seed=42)
        self.assertEqual(records["gold_clutch_events"], [])
        with tempfile.TemporaryDirectory() as tmp:
            output_path = Path(tmp)
            write_table_records(output_path, records)

            import pandas as pd

            clutch_path = output_path / "gold_clutch_events.parquet"
            frame = pd.read_parquet(clutch_path)
            self.assertTrue(frame.empty)
            self.assertIn("clutch_state_label", frame.columns)
            frame.drop(columns=["clutch_state_label"]).to_parquet(clutch_path, index=False)

            report = validate_output_path(output_path)

        self.assertFalse(report.passed)
        self.assertTrue(
            any(
                finding.rule == "schema.required_column"
                and finding.table == "gold_clutch_events"
                and finding.column == "clutch_state_label"
                for finding in report.hard_failures
            )
        )


if __name__ == "__main__":
    unittest.main()
