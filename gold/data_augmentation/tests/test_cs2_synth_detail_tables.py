from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
import unittest

from data_augmentation.cs2_synth.config import SyntheticConfig
from data_augmentation.cs2_synth.detail_tables import (
    DEFAULT_POSITION_SAMPLE_OFFSETS_SECONDS,
    DetailRoundFacts,
    generate_detail_round_facts,
)
from data_augmentation.cs2_synth.detail_validation import (
    DetailTableValidationError,
    validate_detail_round_facts,
)
from data_augmentation.cs2_synth.generation import generate_match_skeletons
from data_augmentation.cs2_synth.round_facts import generate_core_round_facts


def _profile(rounds: int = 16) -> dict:
    return {
        "identity_priors": {
            "teams": [
                {
                    "team_id": 101,
                    "team_name": "Observed Alpha",
                    "weight": 3,
                    "skill": 0.62,
                    "players": [
                        {
                            "player_id": 1001 + index,
                            "player_name": f"Alpha {index}",
                            "skill": 0.45 + index * 0.08,
                        }
                        for index in range(5)
                    ],
                },
                {
                    "team_id": 202,
                    "team_name": "Observed Bravo",
                    "weight": 2,
                    "skill": 0.48,
                    "players": [
                        {
                            "player_id": 2001 + index,
                            "player_name": f"Bravo {index}",
                            "skill": 0.40 + index * 0.07,
                        }
                        for index in range(5)
                    ],
                },
            ]
        },
        "round_count_distribution": [{"rounds": rounds, "weight": 1}],
        "tables": {
            "gold_round_timeline_summary": {
                "columns": {
                    "map_name": {
                        "categorical_values": [
                            {"value": "ancient", "count": 10},
                            {"value": "nuke", "count": 1},
                        ]
                    },
                    "match_date": {"min": "2026-03-01", "max": "2026-03-05"},
                    "event_name": {
                        "categorical_values": [
                            {"value": "Observed Cup", "count": 1}
                        ]
                    },
                    "event_key": {
                        "categorical_values": [
                            {"value": "observed-cup", "count": 1}
                        ]
                    },
                    "event_id": {"min": 9000, "max": 9000},
                }
            },
            "gold_player_round_stats": {
                "columns": {
                    "kills": {"distribution": {"avg": 0.72, "p50": 0.0}},
                    "deaths": {"distribution": {"avg": 0.72, "p50": 1.0}},
                    "assists": {"distribution": {"avg": 0.36, "p50": 0.0}},
                    "damage_dealt": {"distribution": {"avg": 80.0, "p50": 74.0}},
                    "kast": {"distribution": {"avg": 0.73, "p50": 1.0}},
                    "opening_kill": {"distribution": {"avg": 0.82, "p50": 1.0}},
                }
            },
            "gold_weapon_usage": {
                "columns": {
                    "weapon": {
                        "categorical_values": [
                            {"value": "ak47", "count": 12},
                            {"value": "m4a1_silencer", "count": 8},
                            {"value": "awp", "count": 3},
                        ]
                    },
                    "weapon_class_name": {
                        "categorical_values": [
                            {"value": "rifle", "count": 20},
                            {"value": "sniper", "count": 3},
                        ]
                    },
                    "headshot_rate": {"distribution": {"avg": 0.46}},
                    "shots_fired": {"distribution": {"avg": 6.0}},
                }
            },
            "gold_damage_sources": {
                "columns": {
                    "weapon_class_name": {
                        "categorical_values": [
                            {"value": "rifle", "count": 20},
                            {"value": "sniper", "count": 3},
                        ]
                    },
                    "total_damage": {"distribution": {"avg": 42.0}},
                }
            },
            "gold_utility_impact": {
                "columns": {
                    "grenades_thrown": {"distribution": {"avg": 2.8}},
                    "flash_grenades_thrown": {"distribution": {"avg": 0.9}},
                    "smokes_thrown": {"distribution": {"avg": 0.7}},
                    "he_grenades_thrown": {"distribution": {"avg": 0.4}},
                    "molotovs_thrown": {"distribution": {"avg": 0.3}},
                    "incendiary_grenades_thrown": {"distribution": {"avg": 0.2}},
                    "decoys_thrown": {"distribution": {"avg": 0.05}},
                    "flash_assists": {"distribution": {"avg": 0.15}},
                    "grenade_damage": {"distribution": {"avg": 9.0}},
                    "enemy_flash_duration_raw_avg_seconds": {
                        "distribution": {"avg": 1.1}
                    },
                }
            },
            "gold_player_position_samples": {
                "columns": {
                    "sample_selection_method": {
                        "categorical_values": [
                            {"value": "nearest_at_or_after", "count": 100}
                        ]
                    },
                    "sample_time_delta_seconds": {"distribution": {"avg": 0.25}},
                    "player_last_place_name": {
                        "categorical_values": [
                            {"value": "A Main", "count": 4},
                            {"value": "B Lane", "count": 4},
                            {"value": "Mid", "count": 2},
                        ]
                    },
                }
            },
        },
    }


def _facts(seed: int = 53):
    config = SyntheticConfig(matches=1, seed=seed, identity_mode="conditioned")
    profile = _profile(rounds=16)
    skeletons = generate_match_skeletons(config, profile=profile)
    core_facts = generate_core_round_facts(skeletons, config=config, profile=profile)
    detail_facts = generate_detail_round_facts(
        core_facts,
        config=config,
        profile=profile,
    )
    return config, profile, core_facts, detail_facts


class Cs2SynthDetailTableTests(unittest.TestCase):
    def test_detail_generation_is_coherent_and_profile_bounded(self) -> None:
        _, profile, core_facts, detail_facts = _facts()

        validate_detail_round_facts(detail_facts, core_facts)
        table_records = detail_facts.to_table_records()
        self.assertEqual(
            set(table_records),
            {
                "gold_weapon_usage",
                "gold_damage_sources",
                "gold_utility_impact",
                "gold_player_position_samples",
            },
        )
        self.assertEqual(
            len(detail_facts.gold_utility_impact),
            len(core_facts.gold_player_round_stats),
        )
        self.assertEqual(
            len(detail_facts.gold_player_position_samples),
            len(core_facts.gold_player_round_stats)
            * len(DEFAULT_POSITION_SAMPLE_OFFSETS_SECONDS),
        )
        self.assertTrue(
            {
                row.weapon
                for row in detail_facts.gold_weapon_usage
            }.issubset({"ak47", "m4a1_silencer", "awp"})
        )
        self.assertTrue(
            {
                row.weapon_class_name
                for row in detail_facts.gold_weapon_usage
            }.issubset({"rifle", "sniper"})
        )
        self.assertTrue(
            all(
                row.shots_fired > 0 or row.kills > 0
                for row in detail_facts.gold_weapon_usage
            )
        )
        self.assertTrue(
            all(
                row.headshot_kills <= row.kills
                for row in detail_facts.gold_weapon_usage
            )
        )

        damage_by_player = defaultdict(int)
        for row in detail_facts.gold_damage_sources:
            damage_by_player[
                (row.match_id, row.match_map_id, row.round_num, row.player_id)
            ] += row.total_damage
        players = {
            (row.match_id, row.match_map_id, row.round_num, row.player_id): row
            for row in core_facts.gold_player_round_stats
        }
        for player_key, total_damage in damage_by_player.items():
            self.assertLessEqual(total_damage, players[player_key].damage_dealt)

        report = detail_facts.distribution_report(profile=profile)
        self.assertEqual(
            report["artifact_type"],
            "cs2_synth.detail_distribution_report",
        )
        self.assertIn("weapon_class_usage", report["generated"])
        self.assertIn("observed_reference", report)

    def test_detail_generation_is_deterministic(self) -> None:
        config = SyntheticConfig(matches=1, seed=59, identity_mode="conditioned")
        profile = _profile(rounds=16)
        skeletons = generate_match_skeletons(config, profile=profile)
        core_facts = generate_core_round_facts(skeletons, config=config, profile=profile)

        first = generate_detail_round_facts(core_facts, config=config, profile=profile)
        second = generate_detail_round_facts(core_facts, config=config, profile=profile)

        self.assertEqual(first, second)

    def test_profiled_only_weapon_and_class_values_are_preserved(self) -> None:
        config = SyntheticConfig(matches=1, seed=109, identity_mode="fictitious")
        profile = {
            "round_count_distribution": [{"rounds": 16, "weight": 1}],
            "tables": {
                "gold_weapon_usage": {
                    "columns": {
                        "weapon": {
                            "categorical_values": [
                                {"value": "xm1014", "count": 10}
                            ]
                        },
                        "weapon_class_name": {
                            "categorical_values": [
                                {"value": "shotgun", "count": 10}
                            ]
                        },
                    }
                }
            },
        }
        skeletons = generate_match_skeletons(config, profile=profile)
        core_facts = generate_core_round_facts(skeletons, config=config, profile=profile)

        detail_facts = generate_detail_round_facts(
            core_facts,
            config=config,
            profile=profile,
        )

        self.assertEqual({row.weapon for row in detail_facts.gold_weapon_usage}, {"xm1014"})
        self.assertEqual(
            {row.weapon_class_name for row in detail_facts.gold_weapon_usage},
            {"shotgun"},
        )
        validate_detail_round_facts(detail_facts, core_facts)

    def test_validator_rejects_zero_activity_weapon_rows(self) -> None:
        _, _, core_facts, detail_facts = _facts()
        bad_weapon_rows = list(detail_facts.gold_weapon_usage)
        bad_weapon_rows[0] = replace(
            bad_weapon_rows[0],
            shots_fired=0,
            kills=0,
            headshot_kills=0,
            kills_per_shot=0.0,
            headshot_rate=0.0,
        )
        bad_facts = DetailRoundFacts(
            gold_weapon_usage=tuple(bad_weapon_rows),
            gold_damage_sources=detail_facts.gold_damage_sources,
            gold_utility_impact=detail_facts.gold_utility_impact,
            gold_player_position_samples=detail_facts.gold_player_position_samples,
        )

        with self.assertRaisesRegex(DetailTableValidationError, "require shots or kills"):
            validate_detail_round_facts(bad_facts, core_facts)

    def test_validator_rejects_invalid_weapon_ratios_and_negative_counts(self) -> None:
        _, _, core_facts, detail_facts = _facts()
        bad_ratio_rows = list(detail_facts.gold_weapon_usage)
        bad_ratio_rows[0] = replace(bad_ratio_rows[0], kills_per_shot=99.0)
        bad_ratio_facts = DetailRoundFacts(
            gold_weapon_usage=tuple(bad_ratio_rows),
            gold_damage_sources=detail_facts.gold_damage_sources,
            gold_utility_impact=detail_facts.gold_utility_impact,
            gold_player_position_samples=detail_facts.gold_player_position_samples,
        )
        with self.assertRaisesRegex(DetailTableValidationError, "kills_per_shot"):
            validate_detail_round_facts(bad_ratio_facts, core_facts)

        bad_count_rows = list(detail_facts.gold_utility_impact)
        bad_count_rows[0] = replace(bad_count_rows[0], enemy_flashes=-1)
        bad_count_facts = DetailRoundFacts(
            gold_weapon_usage=detail_facts.gold_weapon_usage,
            gold_damage_sources=detail_facts.gold_damage_sources,
            gold_utility_impact=tuple(bad_count_rows),
            gold_player_position_samples=detail_facts.gold_player_position_samples,
        )
        with self.assertRaisesRegex(DetailTableValidationError, "nonnegative"):
            validate_detail_round_facts(bad_count_facts, core_facts)

    def test_validator_rejects_damage_over_allocation(self) -> None:
        _, _, core_facts, detail_facts = _facts()
        bad_damage_rows = list(detail_facts.gold_damage_sources)
        first_damage = bad_damage_rows[0]
        source_player = next(
            row
            for row in core_facts.gold_player_round_stats
            if (
                row.match_id,
                row.match_map_id,
                row.round_num,
                row.player_id,
            )
            == (
                first_damage.match_id,
                first_damage.match_map_id,
                first_damage.round_num,
                first_damage.player_id,
            )
        )
        bad_damage_rows[0] = replace(
            first_damage,
            total_damage=source_player.damage_dealt + 1,
        )
        bad_facts = DetailRoundFacts(
            gold_weapon_usage=detail_facts.gold_weapon_usage,
            gold_damage_sources=tuple(bad_damage_rows),
            gold_utility_impact=detail_facts.gold_utility_impact,
            gold_player_position_samples=detail_facts.gold_player_position_samples,
        )

        with self.assertRaisesRegex(DetailTableValidationError, "exceed"):
            validate_detail_round_facts(bad_facts, core_facts)

    def test_validator_rejects_utility_component_sum_mismatch(self) -> None:
        _, _, core_facts, detail_facts = _facts()
        bad_utility_rows = list(detail_facts.gold_utility_impact)
        bad_utility_rows[0] = replace(
            bad_utility_rows[0],
            smokes_thrown=bad_utility_rows[0].smokes_thrown + 1,
        )
        bad_facts = DetailRoundFacts(
            gold_weapon_usage=detail_facts.gold_weapon_usage,
            gold_damage_sources=detail_facts.gold_damage_sources,
            gold_utility_impact=tuple(bad_utility_rows),
            gold_player_position_samples=detail_facts.gold_player_position_samples,
        )

        with self.assertRaisesRegex(DetailTableValidationError, "component counts"):
            validate_detail_round_facts(bad_facts, core_facts)

    def test_validator_rejects_position_sample_outside_tolerance(self) -> None:
        _, _, core_facts, detail_facts = _facts()
        bad_position_rows = list(detail_facts.gold_player_position_samples)
        bad_position_rows[0] = replace(
            bad_position_rows[0],
            sample_time_delta_seconds=3.0,
            sampled_round_time_from_freeze_end=(
                bad_position_rows[0].target_round_time_from_freeze_end + 3.0
            ),
        )
        bad_facts = DetailRoundFacts(
            gold_weapon_usage=detail_facts.gold_weapon_usage,
            gold_damage_sources=detail_facts.gold_damage_sources,
            gold_utility_impact=detail_facts.gold_utility_impact,
            gold_player_position_samples=tuple(bad_position_rows),
        )

        with self.assertRaisesRegex(DetailTableValidationError, "outside tolerance"):
            validate_detail_round_facts(bad_facts, core_facts)

    def test_validator_rejects_identity_mismatch(self) -> None:
        _, _, core_facts, detail_facts = _facts()
        bad_position_rows = list(detail_facts.gold_player_position_samples)
        bad_position_rows[0] = replace(
            bad_position_rows[0],
            side_name="CT" if bad_position_rows[0].side_name == "T" else "T",
        )
        bad_facts = DetailRoundFacts(
            gold_weapon_usage=detail_facts.gold_weapon_usage,
            gold_damage_sources=detail_facts.gold_damage_sources,
            gold_utility_impact=detail_facts.gold_utility_impact,
            gold_player_position_samples=tuple(bad_position_rows),
        )

        with self.assertRaisesRegex(DetailTableValidationError, "side_name"):
            validate_detail_round_facts(bad_facts, core_facts)


if __name__ == "__main__":
    unittest.main()
