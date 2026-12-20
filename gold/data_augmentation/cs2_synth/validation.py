from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from .generation import MatchMapSkeleton
from .round_facts import BUY_TYPES, CoreRoundFacts, EconomyRoundRow, PlayerRoundStatsRow
from .schema import EXPECTED_GOLD_TABLES, validate_expected_tables


class RoundFactValidationError(ValueError):
    """Raised when generated round facts violate hard-rule consistency."""


def validate_gold_table_coverage(table_names: Iterable[str]) -> None:
    validate_expected_tables(table_names, EXPECTED_GOLD_TABLES)


def validate_core_round_facts(
    facts: CoreRoundFacts,
    skeletons: Iterable[MatchMapSkeleton],
) -> None:
    skeleton_by_round = {
        _round_key(round_skeleton): round_skeleton
        for skeleton in skeletons
        for round_skeleton in skeleton.rounds
    }
    players_by_round = _group_by_round(facts.gold_player_round_stats)
    teams_by_round = _group_by_round(facts.gold_team_round_stats)
    economy_by_round = _group_by_round(facts.gold_economy_round)

    for round_key, round_skeleton in skeleton_by_round.items():
        player_rows = players_by_round.get(round_key, [])
        team_rows = teams_by_round.get(round_key, [])
        economy_rows = economy_by_round.get(round_key, [])
        _validate_round_cardinality(round_key, player_rows, team_rows, economy_rows)
        _validate_player_rows(round_skeleton, player_rows)
        _validate_team_rows(round_skeleton, player_rows, team_rows)
        _validate_economy_rows(round_skeleton, economy_rows)

    if (
        set(players_by_round) - set(skeleton_by_round)
        or set(teams_by_round) - set(skeleton_by_round)
        or set(economy_by_round) - set(skeleton_by_round)
    ):
        raise RoundFactValidationError("Round facts include rows not present in skeletons.")


def _validate_round_cardinality(
    round_key: tuple[int, int, int],
    player_rows: list[PlayerRoundStatsRow],
    team_rows: list,
    economy_rows: list[EconomyRoundRow],
) -> None:
    if len(player_rows) != 10:
        raise RoundFactValidationError(
            f"{round_key} has {len(player_rows)} player rows; expected 10."
        )
    if len(team_rows) != 2:
        raise RoundFactValidationError(
            f"{round_key} has {len(team_rows)} team rows; expected 2."
        )
    if len(economy_rows) > 2:
        raise RoundFactValidationError(
            f"{round_key} has {len(economy_rows)} economy rows; expected at most 2."
        )
    if len({row.player_id for row in player_rows}) != 10:
        raise RoundFactValidationError(f"{round_key} has duplicate player rows.")
    if len({row.team_id for row in team_rows}) != 2:
        raise RoundFactValidationError(f"{round_key} has duplicate team rows.")
    if len({(row.team_id, row.side_id) for row in economy_rows}) != len(economy_rows):
        raise RoundFactValidationError(f"{round_key} has duplicate economy side rows.")


def _validate_player_rows(round_skeleton, player_rows: list[PlayerRoundStatsRow]) -> None:
    valid_teams = {round_skeleton.t_team_id, round_skeleton.ct_team_id}
    opening_killers = [row for row in player_rows if row.opening_kill]
    opening_victims = [row for row in player_rows if row.opening_death]
    if len(opening_killers) != len(opening_victims):
        raise RoundFactValidationError("Opening kill/death flags are not paired.")
    if len(opening_killers) > 1:
        raise RoundFactValidationError("More than one opening kill in a round.")
    expected_opening_team_id = opening_killers[0].team_id if opening_killers else None

    for row in player_rows:
        _validate_skeleton_fields(round_skeleton, row)
        if row.team_id not in valid_teams:
            raise RoundFactValidationError("Player row team_id is not in the skeleton.")
        if row.deaths not in {0, 1}:
            raise RoundFactValidationError("Player deaths must be 0 or 1 per round.")
        if row.kills < 0 or row.assists < 0 or row.damage_dealt < 0:
            raise RoundFactValidationError("Player combat counts must be nonnegative.")
        if row.survived != (row.deaths == 0):
            raise RoundFactValidationError("Player survived flag does not match deaths.")
        expected_kast = row.kills > 0 or row.assists > 0 or row.survived or row.got_traded
        if row.kast != expected_kast:
            raise RoundFactValidationError("Player KAST flag does not match K/A/S/T.")
        if row.multikill_class != f"{min(row.kills, 5)}k":
            raise RoundFactValidationError("Player multikill_class does not match kills.")
        if row.opening_kill_team_id != expected_opening_team_id:
            raise RoundFactValidationError("opening_kill_team_id is inconsistent.")
        if row.opening_kill_for_team != (row.team_id == expected_opening_team_id):
            raise RoundFactValidationError("opening_kill_for_team is inconsistent.")
        if row.round_won != (row.team_id == round_skeleton.winner_team_id):
            raise RoundFactValidationError("Player round_won does not match winner.")


def _validate_team_rows(round_skeleton, player_rows: list[PlayerRoundStatsRow], team_rows) -> None:
    players_by_team: dict[int, list[PlayerRoundStatsRow]] = defaultdict(list)
    for row in player_rows:
        players_by_team[row.team_id].append(row)

    for row in team_rows:
        _validate_skeleton_fields(round_skeleton, row)
        players = players_by_team.get(row.team_id, [])
        if len(players) != 5:
            raise RoundFactValidationError("Team row does not have five player rows.")
        aggregates = {
            "kills": sum(player.kills for player in players),
            "deaths": sum(player.deaths for player in players),
            "assists": sum(player.assists for player in players),
            "damage_dealt": sum(player.damage_dealt for player in players),
            "kast_players": sum(1 for player in players if player.kast),
            "players_survived": sum(1 for player in players if player.survived),
            "players_got_traded": sum(1 for player in players if player.got_traded),
            "opening_kills": sum(1 for player in players if player.opening_kill),
            "opening_deaths": sum(1 for player in players if player.opening_death),
        }
        for field_name, expected in aggregates.items():
            actual = getattr(row, field_name)
            if actual != expected:
                raise RoundFactValidationError(
                    f"Team aggregate drift for {field_name}: "
                    f"expected {expected}, got {actual}."
                )
        if row.round_won != (row.team_id == round_skeleton.winner_team_id):
            raise RoundFactValidationError("Team round_won does not match winner.")


def _validate_economy_rows(round_skeleton, economy_rows: list[EconomyRoundRow]) -> None:
    for row in economy_rows:
        _validate_skeleton_fields(round_skeleton, row)
        if row.buy_type not in BUY_TYPES:
            raise RoundFactValidationError(f"Invalid buy_type: {row.buy_type}")
        if not 0 <= row.money <= 16000:
            raise RoundFactValidationError("Economy money must be in 0..16000.")
        if row.equipment_value < 0 or row.purchase_events < 0:
            raise RoundFactValidationError("Economy counts must be nonnegative.")
        if row.buy_type == "eco" and row.equipment_value > 9_000:
            raise RoundFactValidationError("Eco equipment_value exceeds eco range.")
        if row.buy_type == "force" and not 9_000 <= row.equipment_value <= 19_000:
            raise RoundFactValidationError("Force equipment_value is outside force range.")
        if row.buy_type == "full" and row.equipment_value < 18_000:
            raise RoundFactValidationError("Full equipment_value is below full range.")
        if row.round_won != (row.team_id == round_skeleton.winner_team_id):
            raise RoundFactValidationError("Economy round_won does not match winner.")


def _validate_skeleton_fields(round_skeleton, row) -> None:
    expected = {
        "match_id": round_skeleton.match_id,
        "match_map_id": round_skeleton.match_map_id,
        "map_number": round_skeleton.map_number,
        "map_name": round_skeleton.map_name,
        "match_date": round_skeleton.match_date,
        "event_id": round_skeleton.event.event_id,
        "event_name": round_skeleton.event.event_name,
        "event_key": round_skeleton.event.event_key,
        "round_num": round_skeleton.round_num,
        "t_team_id": round_skeleton.t_team_id,
        "ct_team_id": round_skeleton.ct_team_id,
        "winner_team_id": round_skeleton.winner_team_id,
        "winner_side": round_skeleton.winner_side,
        "round_end_reason_name": round_skeleton.round_end_reason_name,
        "objective": round_skeleton.round_end_reason_name,
        "ct_score": round_skeleton.score.ct_score_after,
        "t_score": round_skeleton.score.t_score_after,
    }
    for field_name, expected_value in expected.items():
        actual = getattr(row, field_name)
        if actual != expected_value:
            raise RoundFactValidationError(
                f"{field_name} does not match round skeleton: "
                f"expected {expected_value!r}, got {actual!r}."
            )


def _group_by_round(rows: Iterable) -> dict[tuple[int, int, int], list]:
    grouped: dict[tuple[int, int, int], list] = defaultdict(list)
    for row in rows:
        grouped[_row_key(row)].append(row)
    return dict(grouped)


def _round_key(round_skeleton) -> tuple[int, int, int]:
    return (
        round_skeleton.match_id,
        round_skeleton.match_map_id,
        round_skeleton.round_num,
    )


def _row_key(row) -> tuple[int, int, int]:
    return row.match_id, row.match_map_id, row.round_num
