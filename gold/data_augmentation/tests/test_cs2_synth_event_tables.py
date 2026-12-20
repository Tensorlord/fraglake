from __future__ import annotations

from dataclasses import replace
import unittest

from data_augmentation.cs2_synth.config import SyntheticConfig
from data_augmentation.cs2_synth.event_tables import (
    EventTableFacts,
    generate_event_tables,
    trade_speed_bucket,
)
from data_augmentation.cs2_synth.event_validation import (
    EventTableValidationError,
    validate_event_tables,
)
from data_augmentation.cs2_synth.generation import MatchMapSkeleton, generate_match_skeletons
from data_augmentation.cs2_synth.round_facts import CoreRoundFacts, generate_core_round_facts


def _profile(rounds: int = 24) -> dict:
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
                    "map_name": {"categorical_values": [{"value": "ancient", "count": 1}]},
                    "match_date": {"min": "2026-03-01", "max": "2026-03-05"},
                    "event_name": {"categorical_values": [{"value": "Observed Cup", "count": 1}]},
                    "event_key": {"categorical_values": [{"value": "observed-cup", "count": 1}]},
                    "event_id": {"min": 9000, "max": 9000},
                    "first_damage": {"distribution": {"avg": 8.0}},
                    "first_kill_after_damage": {"distribution": {"avg": 2.0}},
                    "bomb_plant": {"distribution": {"avg": 42.0}},
                    "post_plant_to_end": {"distribution": {"avg": 38.0}},
                    "combat_end": {"distribution": {"avg": 75.0}},
                }
            },
            "gold_objective_events": {
                "columns": {
                    "bomb_site": {
                        "categorical_values": [
                            {"value": "A", "count": 3},
                            {"value": "B", "count": 2},
                        ]
                    },
                    "plant_attempt_only_rate": {"distribution": {"avg": 0.2}},
                }
            },
            "gold_trades": {
                "columns": {
                    "trade_speed_bucket": {
                        "categorical_values": [
                            {"value": "instant", "count": 1},
                            {"value": "fast", "count": 1},
                            {"value": "late", "count": 1},
                        ]
                    }
                }
            },
            "gold_player_round_stats": {
                "columns": {
                    "kills": {"distribution": {"avg": 0.72}},
                    "deaths": {"distribution": {"avg": 0.72}},
                    "assists": {"distribution": {"avg": 0.28}},
                    "damage_dealt": {"distribution": {"avg": 78.0}},
                    "kast": {"distribution": {"avg": 0.73}},
                    "opening_kill": {"distribution": {"avg": 0.82}},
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


class Cs2SynthEventTablesTests(unittest.TestCase):
    def test_event_tables_cover_round_grain_and_validate(self) -> None:
        config = SyntheticConfig(matches=2, seed=61, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=24))
        core_facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=24))

        event_facts = generate_event_tables(
            skeletons,
            core_facts,
            config=config,
            profile=_profile(rounds=24),
        )

        validate_event_tables(event_facts, core_facts, skeletons)
        round_count = sum(len(skeleton.rounds) for skeleton in skeletons)
        self.assertEqual(len(event_facts.gold_round_timeline_summary), round_count)
        self.assertEqual(len(event_facts.gold_objective_events), round_count)
        self.assertLessEqual(len(event_facts.gold_opening_duels), round_count)
        self.assertIn("objective_outcome_mix", event_facts.soft_rule_summary)
        self.assertIn("trade_bucket_mix", event_facts.soft_rule_summary)
        for objective, timeline in zip(
            event_facts.gold_objective_events,
            event_facts.gold_round_timeline_summary,
        ):
            self.assertEqual(objective.round_num, timeline.round_num)
            if objective.round_end_reason_name == "TargetBombed":
                self.assertEqual(objective.objective_outcome, "planted_no_defuse")
                self.assertEqual(objective.successful_plants, 1)
                self.assertEqual(objective.successful_defuses, 0)
                self.assertIsNotNone(timeline.bomb_plant_tick)
            if objective.round_end_reason_name == "TargetSaved":
                self.assertEqual(objective.successful_plants, 0)
                self.assertIsNone(timeline.bomb_plant_tick)

    def test_forced_objective_outcomes_hold_hard_rules(self) -> None:
        config = SyntheticConfig(matches=1, seed=67, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=16))
        skeletons = (_with_forced_reasons(skeletons[0]),)
        core_facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))

        event_facts = generate_event_tables(
            skeletons,
            core_facts,
            config=config,
            profile=_profile(rounds=16),
        )

        validate_event_tables(event_facts, core_facts, skeletons)
        by_round = {row.round_num: row for row in event_facts.gold_objective_events}
        self.assertEqual(by_round[1].round_end_reason_name, "TargetBombed")
        self.assertEqual(by_round[1].successful_plants, 1)
        self.assertEqual(by_round[1].successful_defuses, 0)
        self.assertEqual(by_round[1].planting_side, "T")
        self.assertEqual(by_round[2].round_end_reason_name, "BombDefused")
        self.assertEqual(by_round[2].successful_plants, 1)
        self.assertEqual(by_round[2].successful_defuses, 1)
        self.assertEqual(by_round[2].defusing_side, "CT")
        self.assertEqual(by_round[3].round_end_reason_name, "TargetSaved")
        self.assertEqual(by_round[3].successful_plants, 0)
        self.assertIsNone(by_round[3].bomb_site)

    def test_trade_bucket_thresholds_match_epic_contract(self) -> None:
        self.assertEqual(trade_speed_bucket(0.0), "instant")
        self.assertEqual(trade_speed_bucket(4.999), "instant")
        self.assertEqual(trade_speed_bucket(5.0), "fast")
        self.assertEqual(trade_speed_bucket(9.999), "fast")
        self.assertEqual(trade_speed_bucket(10.0), "late")
        self.assertEqual(trade_speed_bucket(15.0), "late")
        with self.assertRaises(ValueError):
            trade_speed_bucket(15.001)

    def test_validation_rejects_bad_trade_bucket_and_missing_plant(self) -> None:
        config = SyntheticConfig(matches=1, seed=71, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=16))
        core_facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))
        event_facts = generate_event_tables(skeletons, core_facts, config=config, profile=_profile(rounds=16))

        target_bombed_index = next(
            index
            for index, row in enumerate(event_facts.gold_objective_events)
            if row.round_end_reason_name == "TargetBombed"
        )
        bad_objectives = list(event_facts.gold_objective_events)
        bad_objectives[target_bombed_index] = replace(
            bad_objectives[target_bombed_index],
            successful_plants=0,
            plant_end_tick=None,
            objective_outcome="no_objective",
        )
        with self.assertRaisesRegex(EventTableValidationError, "TargetBombed requires plant"):
            validate_event_tables(
                replace(event_facts, gold_objective_events=tuple(bad_objectives)),
                core_facts,
                skeletons,
            )

        if event_facts.gold_trades:
            bad_trades = list(event_facts.gold_trades)
            bad_trades[0] = replace(bad_trades[0], trade_speed_bucket="instant")
            if trade_speed_bucket(bad_trades[0].time_to_trade_seconds) == "instant":
                bad_trades[0] = replace(bad_trades[0], trade_speed_bucket="late")
            with self.assertRaisesRegex(EventTableValidationError, "trade_speed_bucket"):
                validate_event_tables(
                    replace(event_facts, gold_trades=tuple(bad_trades)),
                    core_facts,
                    skeletons,
                )

    def test_validation_rejects_wrong_objective_participant_team_ids(self) -> None:
        config = SyntheticConfig(matches=1, seed=103, identity_mode="fictitious")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=16))
        skeletons = (_with_forced_reasons(skeletons[0]),)
        core_facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))
        event_facts = generate_event_tables(skeletons, core_facts, config=config, profile=_profile(rounds=16))

        target_bombed = event_facts.gold_objective_events[0]
        bad_plant = replace(
            target_bombed,
            planting_team_id=target_bombed.ct_team_id,
            planting_side="T",
        )
        with self.assertRaisesRegex(EventTableValidationError, "Planting team"):
            validate_event_tables(
                replace(
                    event_facts,
                    gold_objective_events=(bad_plant,) + event_facts.gold_objective_events[1:],
                ),
                core_facts,
                skeletons,
            )

        bomb_defused_index = next(
            index
            for index, row in enumerate(event_facts.gold_objective_events)
            if row.round_end_reason_name == "BombDefused"
        )
        bad_objectives = list(event_facts.gold_objective_events)
        bad_defuse = replace(
            bad_objectives[bomb_defused_index],
            defusing_team_id=bad_objectives[bomb_defused_index].t_team_id,
            defusing_side="CT",
        )
        bad_objectives[bomb_defused_index] = bad_defuse
        with self.assertRaisesRegex(EventTableValidationError, "Defusing team"):
            validate_event_tables(
                replace(event_facts, gold_objective_events=tuple(bad_objectives)),
                core_facts,
                skeletons,
            )

    def test_forced_clutch_labels_cover_1v1_and_1v5(self) -> None:
        config = SyntheticConfig(matches=1, seed=79, identity_mode="conditioned")
        skeletons = generate_match_skeletons(config, profile=_profile(rounds=16))
        core_facts = generate_core_round_facts(skeletons, config=config, profile=_profile(rounds=16))

        one_v_five_core = _force_first_round_clutch(core_facts, opponent_deaths=0)
        one_v_five = generate_event_tables(
            skeletons,
            one_v_five_core,
            config=config,
            profile=_profile(rounds=16),
        )
        validate_event_tables(one_v_five, one_v_five_core, skeletons)
        self.assertIn("1v5", {row.clutch_state_label for row in one_v_five.gold_clutch_events})

        one_v_one_core = _force_first_round_clutch(core_facts, opponent_deaths=4)
        one_v_one = generate_event_tables(
            skeletons,
            one_v_one_core,
            config=config,
            profile=_profile(rounds=16),
        )
        validate_event_tables(one_v_one, one_v_one_core, skeletons)
        self.assertIn("1v1", {row.clutch_state_label for row in one_v_one.gold_clutch_events})
        for row in one_v_one.gold_clutch_events:
            if row.round_num == 1:
                self.assertEqual(row.clutch_win, row.player_team_id == row.winner_team_id)


def _with_forced_reasons(skeleton: MatchMapSkeleton) -> MatchMapSkeleton:
    reasons = {1: "TargetBombed", 2: "BombDefused", 3: "TargetSaved"}
    rounds = []
    for round_skeleton in skeleton.rounds:
        reason = reasons.get(round_skeleton.round_num)
        if reason is None:
            rounds.append(round_skeleton)
            continue
        common_columns = dict(round_skeleton.common_columns)
        common_columns["round_end_reason_name"] = reason
        rounds.append(
            replace(
                round_skeleton,
                round_end_reason_name=reason,
                common_columns=common_columns,
            )
        )
    return replace(skeleton, rounds=tuple(rounds))


def _force_first_round_clutch(
    core_facts: CoreRoundFacts,
    *,
    opponent_deaths: int,
) -> CoreRoundFacts:
    first_key = (
        core_facts.gold_player_round_stats[0].match_id,
        core_facts.gold_player_round_stats[0].match_map_id,
        core_facts.gold_player_round_stats[0].round_num,
    )
    first_round = [
        row
        for row in core_facts.gold_player_round_stats
        if (row.match_id, row.match_map_id, row.round_num) == first_key
    ]
    teams = sorted({row.team_id for row in first_round})
    clutch_team_id = teams[0]
    opponent_team_id = teams[1]
    clutch_rows = sorted(
        [row for row in first_round if row.team_id == clutch_team_id],
        key=lambda row: row.player_id,
    )
    opponent_rows = sorted(
        [row for row in first_round if row.team_id == opponent_team_id],
        key=lambda row: row.player_id,
    )
    opening_killer_id = opponent_rows[0].player_id
    opening_victim_id = clutch_rows[0].player_id

    replaced_rows = []
    for row in core_facts.gold_player_round_stats:
        row_key = (row.match_id, row.match_map_id, row.round_num)
        if row_key != first_key:
            replaced_rows.append(row)
            continue
        if row.team_id == clutch_team_id:
            rank = clutch_rows.index(row)
            deaths = 0 if rank == 4 else 1
            kills = 0
        else:
            rank = opponent_rows.index(row)
            deaths = 1 if rank < opponent_deaths else 0
            kills = 1 if row.player_id == opening_killer_id else 0
        replaced_rows.append(
            replace(
                row,
                deaths=deaths,
                survived=deaths == 0,
                kills=kills,
                got_traded=False,
                opening_kill=row.player_id == opening_killer_id,
                opening_death=row.player_id == opening_victim_id,
                opening_kill_team_id=opponent_team_id,
                opening_kill_for_team=row.team_id == opponent_team_id,
                opening_kill_player_id=opening_killer_id,
                opening_death_player_id=opening_victim_id,
                multikill_class=f"{kills}k",
            )
        )
    replaced_team_rows = []
    first_round_replacements = [
        row
        for row in replaced_rows
        if (row.match_id, row.match_map_id, row.round_num) == first_key
    ]
    for row in core_facts.gold_team_round_stats:
        row_key = (row.match_id, row.match_map_id, row.round_num)
        if row_key != first_key:
            replaced_team_rows.append(row)
            continue
        team_players = [player for player in first_round_replacements if player.team_id == row.team_id]
        replaced_team_rows.append(
            replace(
                row,
                kills=sum(player.kills for player in team_players),
                deaths=sum(player.deaths for player in team_players),
                players_survived=sum(1 for player in team_players if player.survived),
                players_got_traded=sum(1 for player in team_players if player.got_traded),
                opening_kills=sum(1 for player in team_players if player.opening_kill),
                opening_deaths=sum(1 for player in team_players if player.opening_death),
                opening_kill_team_id=opponent_team_id,
                opening_kill_for_team=row.team_id == opponent_team_id,
                opening_kill_player_id=opening_killer_id,
                opening_death_player_id=opening_victim_id,
            )
        )
    return replace(
        core_facts,
        gold_player_round_stats=tuple(replaced_rows),
        gold_team_round_stats=tuple(replaced_team_rows),
    )


if __name__ == "__main__":
    unittest.main()
