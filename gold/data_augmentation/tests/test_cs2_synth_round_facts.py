from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
import unittest

from data_augmentation.cs2_synth.config import SyntheticConfig
from data_augmentation.cs2_synth.generation import generate_match_skeletons
from data_augmentation.cs2_synth.round_facts import CoreRoundFacts, generate_core_round_facts
from data_augmentation.cs2_synth.validation import (
    RoundFactValidationError,
    validate_core_round_facts,
)


def _profile(rounds: int = 30) -> dict:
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
                    "assists": {"distribution": {"avg": 0.28, "p50": 0.0}},
                    "damage_dealt": {"distribution": {"avg": 78.0, "p50": 72.0}},
                    "kast": {"distribution": {"avg": 0.73, "p50": 1.0}},
                    "opening_kill": {"distribution": {"avg": 0.82, "p50": 1.0}},
                }
            },
            "gold_economy_round": {
                "columns": {
                    "buy_type": {
                        "categorical_values": [
                            {"value": "full", "count": 8},
                            {"value": "force", "count": 3},
                            {"value": "eco", "count": 2},
                        ]
                    }
                }
            },
        },
    }


class Cs2SynthRoundFactsTests(unittest.TestCase):
    def test_core_round_facts_cover_tiny_two_match_regulation_and_overtime(self) -> None:
        config = SyntheticConfig(matches=2, seed=31, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=30))

        facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=30))

        validate_core_round_facts(facts, skeletons)
        round_count = sum(len(skeleton.rounds) for skeleton in skeletons)
        self.assertEqual(len(facts.gold_player_round_stats), round_count * 10)
        self.assertEqual(len(facts.gold_team_round_stats), round_count * 2)
        self.assertEqual(len(facts.gold_economy_round), round_count * 2)
        self.assertTrue(any(row.round_num > 24 for row in facts.gold_team_round_stats))
        self.assertTrue(all(row.start_money is None for row in facts.gold_player_round_stats))
        self.assertTrue(
            all(row.start_equipment_value is None for row in facts.gold_player_round_stats)
        )

    def test_player_team_opening_and_economy_fields_are_coherent(self) -> None:
        config = SyntheticConfig(matches=1, seed=23, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=30))
        facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=30))

        players_by_round = defaultdict(list)
        for row in facts.gold_player_round_stats:
            players_by_round[(row.match_id, row.match_map_id, row.round_num)].append(row)

        for round_key, player_rows in players_by_round.items():
            opening_killers = [row for row in player_rows if row.opening_kill]
            opening_victims = [row for row in player_rows if row.opening_death]
            self.assertLessEqual(len(opening_killers), 1)
            self.assertEqual(len(opening_killers), len(opening_victims), round_key)
            if opening_killers:
                self.assertNotEqual(opening_killers[0].team_id, opening_victims[0].team_id)
                self.assertEqual(
                    opening_killers[0].opening_kill_team_id,
                    opening_killers[0].team_id,
                )
            for row in player_rows:
                self.assertIn(row.deaths, {0, 1})
                self.assertEqual(row.survived, row.deaths == 0)
                self.assertEqual(row.multikill_class, f"{min(row.kills, 5)}k")
                self.assertEqual(
                    row.kast,
                    row.kills > 0 or row.assists > 0 or row.survived or row.got_traded,
                )

        economy_by_type = defaultdict(list)
        for row in facts.gold_economy_round:
            self.assertIn(row.buy_type, {"eco", "force", "full"})
            self.assertGreaterEqual(row.money, 0)
            self.assertLessEqual(row.money, 16000)
            self.assertGreaterEqual(row.equipment_value, 0)
            self.assertGreaterEqual(row.purchase_events, 0)
            economy_by_type[row.buy_type].append(row.equipment_value)

        for buy_type in ("eco", "force", "full"):
            self.assertTrue(economy_by_type[buy_type], f"missing {buy_type} rows")
        self.assertLess(max(economy_by_type["eco"]), min(economy_by_type["force"]))
        self.assertLess(max(economy_by_type["force"]), min(economy_by_type["full"]))

    def test_validation_fails_on_player_team_aggregate_mismatch(self) -> None:
        config = SyntheticConfig(matches=1, seed=29, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=16))
        facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))
        bad_team_rows = list(facts.gold_team_round_stats)
        bad_team_rows[0] = replace(bad_team_rows[0], kills=bad_team_rows[0].kills + 1)
        bad_facts = CoreRoundFacts(
            gold_player_round_stats=facts.gold_player_round_stats,
            gold_team_round_stats=tuple(bad_team_rows),
            gold_economy_round=facts.gold_economy_round,
        )

        with self.assertRaisesRegex(RoundFactValidationError, "Team aggregate drift"):
            validate_core_round_facts(bad_facts, skeletons)

    def test_core_round_fact_generation_is_deterministic(self) -> None:
        config = SyntheticConfig(matches=1, seed=41, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=16))

        first = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))
        second = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))

        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
