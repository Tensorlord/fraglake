from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from .event_tables import (
    EventTableFacts,
    VALID_CLUTCH_LABELS,
    VALID_OBJECTIVE_OUTCOMES,
    VALID_TRADE_BUCKETS,
    trade_speed_bucket,
)
from .generation import MatchMapSkeleton
from .round_facts import CoreRoundFacts, PlayerRoundStatsRow


class EventTableValidationError(ValueError):
    """Raised when generated event-like rows violate hard-rule consistency."""


def validate_event_tables(
    event_facts: EventTableFacts,
    core_facts: CoreRoundFacts,
    skeletons: Iterable[MatchMapSkeleton],
) -> None:
    skeleton_by_round = {
        _round_key(round_skeleton): round_skeleton
        for skeleton in skeletons
        for round_skeleton in skeleton.rounds
    }
    players_by_round = _group_by_round(core_facts.gold_player_round_stats)
    teams_by_round = _group_by_round(core_facts.gold_team_round_stats)
    objectives_by_round = _group_by_round(event_facts.gold_objective_events)
    timelines_by_round = _group_by_round(event_facts.gold_round_timeline_summary)
    openings_by_round = _group_by_round(event_facts.gold_opening_duels)
    trades_by_round = _group_by_round(event_facts.gold_trades)
    clutches_by_round = _group_by_round(event_facts.gold_clutch_events)

    for round_key, round_skeleton in skeleton_by_round.items():
        objectives = objectives_by_round.get(round_key, [])
        timelines = timelines_by_round.get(round_key, [])
        if len(objectives) != 1:
            raise EventTableValidationError(
                f"{round_key} has {len(objectives)} objective rows; expected 1."
            )
        if len(timelines) != 1:
            raise EventTableValidationError(
                f"{round_key} has {len(timelines)} timeline rows; expected 1."
            )
        player_rows = players_by_round.get(round_key, [])
        team_rows = teams_by_round.get(round_key, [])
        _validate_objective(round_skeleton, objectives[0], timelines[0])
        _validate_round_identity(round_skeleton, timelines[0])
        _validate_timeline(timelines[0])
        _validate_opening_duel(player_rows, team_rows, openings_by_round.get(round_key, []))
        _validate_trades(player_rows, trades_by_round.get(round_key, []), timelines[0])
        _validate_clutches(player_rows, clutches_by_round.get(round_key, []), timelines[0])

    _validate_no_unknown_rounds(
        skeleton_by_round,
        objectives_by_round,
        timelines_by_round,
        openings_by_round,
        trades_by_round,
        clutches_by_round,
    )


def _validate_objective(round_skeleton, objective, timeline) -> None:
    _validate_round_identity(round_skeleton, objective)
    if objective.objective_outcome not in VALID_OBJECTIVE_OUTCOMES:
        raise EventTableValidationError("Invalid objective_outcome.")
    if objective.successful_plants not in {0, 1}:
        raise EventTableValidationError("A round may have at most one successful plant.")
    if objective.plant_attempts < objective.successful_plants:
        raise EventTableValidationError("Plant attempts cannot be below successful plants.")
    if objective.successful_defuses not in {0, 1}:
        raise EventTableValidationError("A round may have at most one successful defuse.")
    if objective.successful_defuses > objective.defuse_attempts:
        raise EventTableValidationError("Defuse attempts cannot be below successful defuses.")
    if objective.planting_side not in {None, "T"}:
        raise EventTableValidationError("Plant rows must belong to T side.")
    if objective.defusing_side not in {None, "CT"}:
        raise EventTableValidationError("Defuse rows must belong to CT side.")
    has_plant_context = (
        objective.plant_attempts > 0
        or objective.successful_plants > 0
        or objective.planting_team_id is not None
        or objective.planting_side is not None
        or objective.plant_start_tick is not None
        or objective.plant_end_tick is not None
    )
    if has_plant_context and objective.planting_team_id != round_skeleton.t_team_id:
        raise EventTableValidationError("Planting team must match round T team.")
    has_defuse_context = (
        objective.defuse_attempts > 0
        or objective.successful_defuses > 0
        or objective.defusing_team_id is not None
        or objective.defusing_side is not None
        or objective.defuse_start_tick is not None
        or objective.defuse_end_tick is not None
    )
    if has_defuse_context and objective.defusing_team_id != round_skeleton.ct_team_id:
        raise EventTableValidationError("Defusing team must match round CT team.")
    if objective.bomb_site is not None and objective.bomb_site not in {"A", "B", "UNKNOWN"}:
        raise EventTableValidationError("Invalid bomb_site.")

    if objective.round_end_reason_name == "BombDefused":
        if objective.successful_plants != 1 or objective.successful_defuses != 1:
            raise EventTableValidationError("BombDefused requires plant and defuse.")
        if objective.objective_outcome != "defused":
            raise EventTableValidationError("BombDefused objective outcome must be defused.")
    if objective.round_end_reason_name == "TargetBombed":
        if objective.successful_plants != 1 or objective.successful_defuses != 0:
            raise EventTableValidationError("TargetBombed requires plant and no defuse.")
        if objective.objective_outcome != "planted_no_defuse":
            raise EventTableValidationError("TargetBombed objective outcome must be planted_no_defuse.")
    if objective.round_end_reason_name == "TargetSaved":
        if objective.successful_plants != 0:
            raise EventTableValidationError("TargetSaved requires no successful plant.")
        if objective.bomb_site is not None:
            raise EventTableValidationError("Rounds without successful plant must not set bomb_site.")

    if objective.successful_plants:
        if (
            objective.plant_start_tick is None
            or objective.plant_end_tick is None
            or timeline.bomb_plant_tick is None
        ):
            raise EventTableValidationError("Successful plant requires plant ticks.")
        if objective.plant_start_tick >= objective.plant_end_tick:
            raise EventTableValidationError("Plant start must be before plant end.")
        if objective.plant_end_tick != timeline.bomb_plant_tick:
            raise EventTableValidationError("Objective plant tick differs from timeline plant tick.")
    else:
        if timeline.bomb_plant_tick is not None:
            raise EventTableValidationError("Timeline plant tick exists without successful plant.")
        if objective.plant_start_tick is not None and objective.plant_start_tick >= timeline.round_end_tick:
            raise EventTableValidationError("Plant attempt must occur before round end.")

    if objective.successful_defuses:
        if (
            objective.defuse_start_tick is None
            or objective.defuse_end_tick is None
            or objective.plant_end_tick is None
        ):
            raise EventTableValidationError("Successful defuse requires plant and defuse ticks.")
        if not objective.plant_end_tick < objective.defuse_start_tick < objective.defuse_end_tick:
            raise EventTableValidationError("Defuse ticks must occur after plant.")
        if objective.defuse_end_tick > timeline.round_end_tick:
            raise EventTableValidationError("Defuse cannot end after round end.")


def _validate_timeline(row) -> None:
    if row.freeze_end_tick < row.round_start_tick:
        raise EventTableValidationError("freeze_end_tick must be after round_start_tick.")
    if row.round_end_tick <= row.freeze_end_tick:
        raise EventTableValidationError("round_end_tick must be after freeze_end_tick.")
    if row.first_damage_tick is not None:
        if not row.freeze_end_tick <= row.first_damage_tick <= row.round_end_tick:
            raise EventTableValidationError("first_damage_tick is outside the round.")
        if row.ticks_from_freeze_end_to_first_damage != row.first_damage_tick - row.freeze_end_tick:
            raise EventTableValidationError("first damage tick difference is incorrect.")
    if row.first_kill_tick is not None:
        if not row.freeze_end_tick <= row.first_kill_tick <= row.round_end_tick:
            raise EventTableValidationError("first_kill_tick is outside the round.")
        if row.ticks_from_freeze_end_to_first_kill != row.first_kill_tick - row.freeze_end_tick:
            raise EventTableValidationError("first kill tick difference is incorrect.")
    if row.first_damage_tick is not None and row.first_kill_tick is not None:
        if row.first_damage_tick > row.first_kill_tick:
            raise EventTableValidationError("first damage must not be after first kill.")
    if row.bomb_plant_tick is not None:
        if not row.freeze_end_tick <= row.bomb_plant_tick < row.round_end_tick:
            raise EventTableValidationError("bomb_plant_tick is outside the round.")
        if row.ticks_from_plant_to_end != row.round_end_tick - row.bomb_plant_tick:
            raise EventTableValidationError("plant-to-end tick difference is incorrect.")


def _validate_opening_duel(
    player_rows: list[PlayerRoundStatsRow],
    team_rows: list,
    opening_rows: list,
) -> None:
    opening_killers = [row for row in player_rows if row.opening_kill]
    opening_victims = [row for row in player_rows if row.opening_death]
    team_opening_kills = sum(row.opening_kills for row in team_rows)
    team_opening_deaths = sum(row.opening_deaths for row in team_rows)
    if team_opening_kills != len(opening_killers) or team_opening_deaths != len(opening_victims):
        raise EventTableValidationError("Team opening aggregates do not match player flags.")
    if len(opening_rows) > 1:
        raise EventTableValidationError("More than one opening duel row in a round.")
    if len(opening_killers) == 1 and len(opening_victims) == 1:
        if len(opening_rows) != 1:
            raise EventTableValidationError("Opening flags require one opening duel row.")
        opening = opening_rows[0]
        killer = opening_killers[0]
        victim = opening_victims[0]
        if opening.opening_killer_steam_id != killer.player_id:
            raise EventTableValidationError("Opening killer does not match player facts.")
        if (
            opening.opening_killer_team_id != killer.team_id
            or opening.opening_killer_side != killer.side_name
        ):
            raise EventTableValidationError("Opening killer team or side does not match player facts.")
        if opening.opening_victim_steam_id != victim.player_id:
            raise EventTableValidationError("Opening victim does not match player facts.")
        if (
            opening.opening_victim_team_id != victim.team_id
            or opening.opening_victim_side != victim.side_name
        ):
            raise EventTableValidationError("Opening victim team or side does not match player facts.")
        if opening.opening_killer_team_id == opening.opening_victim_team_id:
            raise EventTableValidationError("Opening duel participants must be opponents.")
    elif opening_rows:
        raise EventTableValidationError("Opening duel row exists without paired opening flags.")


def _validate_trades(
    player_rows: list[PlayerRoundStatsRow],
    trade_rows: list,
    timeline,
) -> None:
    by_player = {row.player_id: row for row in player_rows}
    for row in trade_rows:
        traded = by_player.get(row.traded_player_steam_id)
        original_killer = by_player.get(row.original_killer_steam_id)
        trade_killer = by_player.get(row.trade_killer_steam_id)
        if traded is None or original_killer is None or trade_killer is None:
            raise EventTableValidationError("Trade participant is not in player facts.")
        if traded.deaths != 1:
            raise EventTableValidationError("Trade requires an original death.")
        if not traded.got_traded:
            raise EventTableValidationError("Trade row must agree with got_traded player fact.")
        if (
            row.traded_player_team_id != traded.team_id
            or row.traded_player_side != traded.side_name
        ):
            raise EventTableValidationError("Traded player team or side does not match player facts.")
        if (
            row.original_killer_team_id != original_killer.team_id
            or row.original_killer_side != original_killer.side_name
        ):
            raise EventTableValidationError("Original killer team or side does not match player facts.")
        if (
            row.trade_killer_team_id != trade_killer.team_id
            or row.trade_killer_side != trade_killer.side_name
        ):
            raise EventTableValidationError("Trade killer team or side does not match player facts.")
        if original_killer.team_id == traded.team_id:
            raise EventTableValidationError("Original killer must be on opposing team.")
        if trade_killer.team_id != traded.team_id:
            raise EventTableValidationError("Trade killer must be on traded player's team.")
        if trade_killer.kills <= 0:
            raise EventTableValidationError("Trade killer must have a kill in player facts.")
        if not timeline.freeze_end_tick <= row.death_tick < row.trade_kill_tick <= timeline.round_end_tick:
            raise EventTableValidationError("Trade ticks must occur inside round and after death.")
        expected_seconds = round(row.trade_kill_round_time_from_freeze_end - row.death_round_time_from_freeze_end, 3)
        if round(row.time_to_trade_seconds, 3) != expected_seconds:
            raise EventTableValidationError("time_to_trade_seconds does not match trade timing.")
        if row.trade_speed_bucket not in VALID_TRADE_BUCKETS:
            raise EventTableValidationError("Invalid trade_speed_bucket.")
        if row.trade_speed_bucket != trade_speed_bucket(row.time_to_trade_seconds):
            raise EventTableValidationError("trade_speed_bucket does not match thresholds.")


def _validate_clutches(
    player_rows: list[PlayerRoundStatsRow],
    clutch_rows: list,
    timeline,
) -> None:
    by_player = {row.player_id: row for row in player_rows}
    players_by_team: dict[int, list[PlayerRoundStatsRow]] = defaultdict(list)
    for row in player_rows:
        players_by_team[row.team_id].append(row)

    for row in clutch_rows:
        clutcher = by_player.get(row.player_steam_id)
        if clutcher is None:
            raise EventTableValidationError("Clutcher is not in player facts.")
        if row.clutch_state_label not in VALID_CLUTCH_LABELS:
            raise EventTableValidationError("Invalid clutch_state_label.")
        if row.clutch_state_label != f"1v{row.opponents_alive}":
            raise EventTableValidationError("opponents_alive does not match clutch label.")
        if row.player_team_id != clutcher.team_id or row.player_side != clutcher.side_name:
            raise EventTableValidationError("Clutcher team or side does not match player facts.")
        if row.clutch_team_side != clutcher.side_name:
            raise EventTableValidationError("Clutch team side does not match clutcher side.")
        if row.opponent_team_id != clutcher.opponent_team_id:
            raise EventTableValidationError("Opponent team does not match player facts.")
        expected_opponent_side = "CT" if clutcher.side_name == "T" else "T"
        if row.opponent_side != expected_opponent_side:
            raise EventTableValidationError("Opponent side does not match player facts.")
        if row.clutch_win != (clutcher.team_id == row.winner_team_id):
            raise EventTableValidationError("clutch_win does not match round winner.")
        if not timeline.freeze_end_tick <= row.clutch_start_tick <= timeline.round_end_tick:
            raise EventTableValidationError("Clutch tick is outside the round.")
        team_alive = [player for player in players_by_team[row.player_team_id] if player.deaths == 0]
        if len(team_alive) != 1 or team_alive[0].player_id != row.player_steam_id:
            raise EventTableValidationError("Clutcher must be the last alive player on team.")
        opponents_alive = sum(
            1 for player in players_by_team[row.opponent_team_id] if player.deaths == 0
        )
        if opponents_alive != row.opponents_alive:
            raise EventTableValidationError("Clutch opponents_alive does not match player deaths.")


def _validate_round_identity(round_skeleton, row) -> None:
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
            raise EventTableValidationError(
                f"{field_name} does not match round skeleton: "
                f"expected {expected_value!r}, got {actual!r}."
            )


def _validate_no_unknown_rounds(
    skeleton_by_round: dict[tuple[int, int, int], object],
    *grouped_tables: dict[tuple[int, int, int], list],
) -> None:
    skeleton_keys = set(skeleton_by_round)
    for grouped in grouped_tables:
        if set(grouped) - skeleton_keys:
            raise EventTableValidationError("Event table includes rows not present in skeletons.")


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
