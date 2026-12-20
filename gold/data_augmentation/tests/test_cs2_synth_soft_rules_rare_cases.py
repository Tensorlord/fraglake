from __future__ import annotations

import unittest

from data_augmentation.cs2_synth.config import RareCaseConfig, SoftRuleConfig, SyntheticConfig
from data_augmentation.cs2_synth.dataset_validation import validate_dataset_records
from data_augmentation.cs2_synth.detail_tables import generate_detail_round_facts
from data_augmentation.cs2_synth.event_tables import generate_event_tables
from data_augmentation.cs2_synth.generation import generate_match_skeletons
from data_augmentation.cs2_synth.round_facts import generate_core_round_facts
from data_augmentation.cs2_synth.soft_rules import build_soft_rule_report
from data_augmentation.cs2_synth.summary_tables import generate_summary_tables


def _profile(rounds: int = 16) -> dict:
    return {
        "round_count_distribution": [{"rounds": rounds, "weight": 1}],
        "tables": {
            "gold_player_round_stats": {
                "columns": {
                    "map_name": {"categorical_values": [{"value": "mirage", "count": 1}]},
                    "kills": {"distribution": {"avg": 0.7}},
                    "deaths": {"distribution": {"avg": 0.7}},
                    "damage_dealt": {"distribution": {"avg": 75.0}},
                    "kast": {"distribution": {"avg": 0.72}},
                    "opening_duel_attempt": {"distribution": {"avg": 0.16}},
                }
            },
            "gold_economy_round": {
                "columns": {
                    "buy_type": {
                        "categorical_values": [
                            {"value": "full", "count": 7},
                            {"value": "force", "count": 2},
                            {"value": "eco", "count": 1},
                        ]
                    }
                }
            },
            "gold_objective_events": {
                "columns": {
                    "objective_outcome": {
                        "categorical_values": [
                            {"value": "planted_no_defuse", "count": 6},
                            {"value": "no_objective", "count": 3},
                            {"value": "defused", "count": 1},
                        ]
                    }
                }
            },
            "gold_round_timeline_summary": {
                "columns": {
                    "round_timeline_profile": {
                        "categorical_values": [
                            {"value": "post_plant", "count": 6},
                            {"value": "combat_no_plant", "count": 4},
                        ]
                    }
                }
            },
            "gold_trades": {
                "columns": {
                    "trade_speed_bucket": {
                        "categorical_values": [
                            {"value": "instant", "count": 4},
                            {"value": "fast", "count": 3},
                            {"value": "late", "count": 1},
                        ]
                    },
                    "time_to_trade_seconds": {"distribution": {"avg": 6.5}},
                }
            },
            "gold_weapon_usage": {
                "columns": {
                    "weapon_class_name": {
                        "categorical_values": [
                            {"value": "rifle", "count": 7},
                            {"value": "pistol", "count": 2},
                            {"value": "sniper", "count": 1},
                        ]
                    },
                    "headshot_rate": {"distribution": {"avg": 0.42}},
                }
            },
            "gold_utility_impact": {
                "columns": {
                    "grenades_thrown": {"distribution": {"avg": 2.7}},
                    "flash_assists": {"distribution": {"avg": 0.15}},
                }
            },
        },
    }


def _records(config: SyntheticConfig, profile: dict | None = None) -> dict[str, list[dict]]:
    skeletons = generate_match_skeletons(config, profile=profile)
    core_facts = generate_core_round_facts(skeletons, config=config, profile=profile)
    event_facts = generate_event_tables(skeletons, core_facts, config=config, profile=profile)
    detail_facts = generate_detail_round_facts(core_facts, config=config, profile=profile)
    summary_facts = generate_summary_tables(
        core_facts,
        event_facts=event_facts,
        detail_facts=detail_facts,
    )
    records = {}
    for facts in (core_facts, event_facts, detail_facts, summary_facts):
        records.update(facts.to_table_records())
    return records


class Cs2SynthSoftRuleRareCaseTests(unittest.TestCase):
    def test_config_parses_soft_rule_and_rare_case_knobs(self) -> None:
        config = SyntheticConfig.from_mapping(
            {
                "matches": 3,
                "soft_rules": {
                    "default_tolerance": 0.05,
                    "fail_on_drift": True,
                    "tolerance_overrides": {"gold_player_round_stats.map_distribution": 0.0},
                },
                "rare_cases": {
                    "clutch_multiplier": 8,
                    "eco_win_multiplier": 3,
                    "defuse_multiplier": 2,
                    "opening_duel_multiplier": 1.5,
                    "multikill_multiplier": 4,
                    "late_trade_multiplier": 5,
                    "overtime_multiplier": 2,
                },
            }
        )

        self.assertEqual(config.matches, 3)
        self.assertTrue(config.soft_rules.fail_on_drift)
        self.assertEqual(config.soft_rules.tolerance_for("gold_player_round_stats", "map_distribution"), 0.0)
        self.assertEqual(config.rare_cases.clutch_multiplier, 8)
        self.assertFalse(config.preserve_real_ids)

    def test_soft_rule_report_flags_strict_map_drift_without_hard_failure(self) -> None:
        config = SyntheticConfig(
            matches=2,
            seed=51,
            soft_rules=SoftRuleConfig(default_tolerance=0.0),
        )
        records = _records(config, profile=None)
        impossible_profile = _profile()
        impossible_profile["tables"]["gold_player_round_stats"]["columns"]["map_name"] = {
            "categorical_values": [{"value": "definitely_not_generated", "count": 1}]
        }

        report = validate_dataset_records(
            records,
            profile=impossible_profile,
            config=config,
        )

        self.assertTrue(report.passed)
        self.assertEqual(report.hard_failures, ())
        self.assertTrue(
            any(
                warning.rule == "soft_rule.distribution_drift"
                and warning.context["metric"] == "map_distribution"
                for warning in report.soft_warnings
            )
        )

    def test_rare_clutch_boost_is_deterministic_and_hard_rule_safe(self) -> None:
        profile = _profile(rounds=16)
        boosted = SyntheticConfig(
            matches=8,
            seed=77,
            rare_cases=RareCaseConfig(
                clutch_multiplier=10,
                multikill_multiplier=6,
                late_trade_multiplier=4,
            ),
        )

        first = _records(boosted, profile=profile)
        second = _records(boosted, profile=profile)

        self.assertEqual(first, second)
        self.assertGreater(len(first["gold_clutch_events"]), 0)
        hard_report = validate_dataset_records(first, profile=profile, config=boosted)
        self.assertTrue(hard_report.passed)
        self.assertEqual(hard_report.hard_failures, ())

    def test_rare_config_increases_targeted_clutch_frequency(self) -> None:
        profile = _profile(rounds=16)
        baseline_config = SyntheticConfig(matches=12, seed=91)
        boosted_config = SyntheticConfig(
            matches=12,
            seed=91,
            rare_cases=RareCaseConfig(clutch_multiplier=12),
        )
        baseline = _records(baseline_config, profile=profile)
        boosted = _records(boosted_config, profile=profile)

        self.assertGreater(
            len(boosted["gold_clutch_events"]),
            len(baseline["gold_clutch_events"]),
        )
        self.assertTrue(validate_dataset_records(boosted, profile=profile, config=boosted_config).passed)

    def test_soft_rule_report_contains_required_metric_surface_and_config(self) -> None:
        config = SyntheticConfig(
            matches=2,
            seed=61,
            rare_cases=RareCaseConfig(defuse_multiplier=3, overtime_multiplier=2),
        )
        records = _records(config, profile=_profile())

        report = build_soft_rule_report(records, profile=_profile(), config=config)
        metric_names = {metric["metric"] for metric in report["metrics"]}

        for required in (
            "map_distribution",
            "event_name_distribution",
            "match_date_distribution",
            "round_count_distribution",
            "side_balance",
            "buy_type_distribution",
            "objective_outcome_distribution",
            "timeline_profile_distribution",
            "clutch_label_distribution",
            "trade_bucket_distribution",
            "weapon_class_distribution",
            "headshot_rate",
            "avg_damage",
            "avg_grenades_thrown",
            "flash_assist_rate",
            "player_economy_null_rate",
            "identity_status_resolved_rate",
            "skill_conditioned_kills_avg",
            "team_skill_conditioned_win_rate",
        ):
            self.assertIn(required, metric_names)
        self.assertEqual(report["rare_case_config"]["defuse_multiplier"], 3)


if __name__ == "__main__":
    unittest.main()
