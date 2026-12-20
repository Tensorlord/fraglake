from __future__ import annotations

from dataclasses import asdict
import unittest

from data_augmentation.cs2_synth.config import SyntheticConfig
from data_augmentation.cs2_synth.generation import CT_SIDE_ID, T_SIDE_ID, generate_match_skeletons
from data_augmentation.cs2_synth.identity import (
    SYNTHETIC_ID_MIN,
    SYNTHETIC_PLAYER_NAME_PREFIX,
    SYNTHETIC_TEAM_NAME_PREFIX,
    IdentityCollisionError,
)


def _profile(rounds: int = 30) -> dict:
    return {
        "identity_priors": {
            "teams": [
                {
                    "team_id": 101,
                    "team_name": "Observed Alpha",
                    "weight": 3,
                    "players": [
                        {"player_id": 1001 + index, "player_name": f"Alpha {index}"}
                        for index in range(5)
                    ],
                },
                {
                    "team_id": 202,
                    "team_name": "Observed Bravo",
                    "weight": 2,
                    "players": [
                        {"player_id": 2001 + index, "player_name": f"Bravo {index}"}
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
            }
        },
    }


class Cs2SynthIdentitySkeletonTests(unittest.TestCase):
    def test_fictitious_identity_uses_reserved_namespace_and_fixed_rosters(self) -> None:
        config = SyntheticConfig(matches=1, seed=7, identity_mode="fictitious")

        skeleton = generate_match_skeletons(config, profile=_profile(rounds=16))[0]

        self.assertEqual(len(skeleton.identity.teams), 2)
        players = skeleton.identity.all_players
        self.assertEqual(len(players), 10)
        self.assertEqual(len({player.player_id for player in players}), 10)
        self.assertEqual(len({roster.team.team_id for roster in skeleton.identity.teams}), 2)
        self.assertTrue(
            all(roster.team.team_id >= SYNTHETIC_ID_MIN for roster in skeleton.identity.teams)
        )
        self.assertTrue(
            all(
                roster.team.team_name.startswith(SYNTHETIC_TEAM_NAME_PREFIX)
                for roster in skeleton.identity.teams
            )
        )
        self.assertTrue(
            all(player.player_name.startswith(SYNTHETIC_PLAYER_NAME_PREFIX) for player in players)
        )
        self.assertEqual(
            {player.team_id for player in skeleton.identity.teams[0].players}
            & {player.team_id for player in skeleton.identity.teams[1].players},
            set(),
        )

    def test_conditioned_identity_samples_real_priors_but_remaps_by_default(self) -> None:
        config = SyntheticConfig(matches=1, seed=9, identity_mode="conditioned")

        skeleton = generate_match_skeletons(config, profile=_profile(rounds=16))[0]

        source_team_ids = {roster.team.source_team_id for roster in skeleton.identity.teams}
        self.assertEqual(source_team_ids, {101, 202})
        self.assertTrue(
            all(roster.team.team_id not in source_team_ids for roster in skeleton.identity.teams)
        )
        self.assertTrue(
            all(
                roster.team.team_name.startswith(SYNTHETIC_TEAM_NAME_PREFIX)
                for roster in skeleton.identity.teams
            )
        )
        for player in skeleton.identity.all_players:
            self.assertIsNotNone(player.source_player_id)
            self.assertNotEqual(player.player_id, player.source_player_id)
            self.assertNotEqual(player.player_name, player.source_player_name)

    def test_reserved_namespace_collision_is_rejected_from_profile(self) -> None:
        profile = _profile(rounds=16)
        profile["identity_priors"]["teams"][0]["players"][0]["player_id"] = SYNTHETIC_ID_MIN
        config = SyntheticConfig(matches=1, seed=11, identity_mode="conditioned")

        with self.assertRaisesRegex(IdentityCollisionError, "reserved synthetic namespace"):
            generate_match_skeletons(config, profile=profile)

    def test_reserved_namespace_collision_is_rejected_from_profile_metrics(self) -> None:
        profile = _profile(rounds=16)
        profile["tables"]["gold_round_timeline_summary"]["columns"]["team_id"] = {
            "min": 1,
            "max": SYNTHETIC_ID_MIN,
        }
        config = SyntheticConfig(matches=1, seed=11, identity_mode="fictitious")

        with self.assertRaisesRegex(IdentityCollisionError, "reserved synthetic namespace"):
            generate_match_skeletons(config, profile=profile)

    def test_skeleton_generation_is_deterministic_for_seed_and_profile(self) -> None:
        config = SyntheticConfig(matches=2, seed=42, identity_mode="conditioned")

        first = generate_match_skeletons(config, profile=_profile(rounds=24))
        second = generate_match_skeletons(config, profile=_profile(rounds=24))

        self.assertEqual(asdict(first[0]), asdict(second[0]))
        self.assertEqual(asdict(first[1]), asdict(second[1]))

    def test_round_side_mapping_side_swaps_overtime_and_score_progression(self) -> None:
        config = SyntheticConfig(matches=1, seed=15, identity_mode="fictitious")

        skeleton = generate_match_skeletons(config, profile=_profile(rounds=30))[0]

        self.assertEqual(len(skeleton.rounds), 30)
        round_1_t = skeleton.rounds[0].t_team_id
        round_13_t = skeleton.rounds[12].t_team_id
        round_25_t = skeleton.rounds[24].t_team_id
        round_28_t = skeleton.rounds[27].t_team_id
        self.assertNotEqual(round_1_t, round_13_t)
        self.assertEqual(round_1_t, round_25_t)
        self.assertNotEqual(round_25_t, round_28_t)
        self.assertEqual(skeleton.rounds[24].phase, "overtime")
        self.assertEqual(skeleton.rounds[24].overtime_period, 1)

        previous_ct = 0
        previous_t = 0
        for round_skeleton in skeleton.rounds:
            side_ids = {assignment.side_id for assignment in round_skeleton.side_assignments}
            self.assertEqual(side_ids, {T_SIDE_ID, CT_SIDE_ID})
            self.assertNotEqual(round_skeleton.t_team_id, round_skeleton.ct_team_id)
            self.assertIn(
                round_skeleton.winner_team_id,
                {round_skeleton.t_team_id, round_skeleton.ct_team_id},
            )
            self.assertEqual(round_skeleton.score.ct_score_before, previous_ct)
            self.assertEqual(round_skeleton.score.t_score_before, previous_t)
            score_delta = (
                round_skeleton.score.ct_score_after
                + round_skeleton.score.t_score_after
                - previous_ct
                - previous_t
            )
            self.assertEqual(score_delta, 1)
            self.assertEqual(
                round_skeleton.common_columns["winner_team_id"],
                round_skeleton.winner_team_id,
            )
            previous_ct = round_skeleton.score.ct_score_after
            previous_t = round_skeleton.score.t_score_after


if __name__ == "__main__":
    unittest.main()
