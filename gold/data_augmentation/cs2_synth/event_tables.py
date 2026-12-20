from __future__ import annotations

from dataclasses import asdict, dataclass
import random
from typing import Any, Callable, Mapping, Sequence, TypeVar

from .config import SyntheticConfig
from .generation import CT_SIDE_ID, T_SIDE_ID, MatchMapSkeleton, RoundSkeleton
from .round_facts import CoreRoundFacts, PlayerRoundStatsRow, TeamRoundStatsRow
from .seed import SeedManager


TICK_RATE = 128
VALID_TRADE_BUCKETS = ("instant", "fast", "late")
VALID_OBJECTIVE_OUTCOMES = (
    "defused",
    "planted_no_defuse",
    "plant_attempt_only",
    "no_objective",
)
VALID_CLUTCH_LABELS = ("1v1", "1v2", "1v3", "1v4", "1v5")

T = TypeVar("T")


@dataclass(frozen=True)
class RoundTimelineSummaryRow:
    match_id: int
    match_map_id: int
    map_partition: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    round_start_tick: int
    round_end_tick: int
    round_duration_seconds: float
    freeze_end_tick: int
    first_damage_tick: int | None
    first_damage_round_time_from_freeze_end: float | None
    first_kill_tick: int | None
    first_kill_round_time_from_freeze_end: float | None
    bomb_plant_tick: int | None
    bomb_plant_round_time_from_freeze_end: float | None
    bomb_site: str | None
    ticks_from_plant_to_end: int | None
    ticks_from_freeze_end_to_first_damage: int | None
    ticks_from_freeze_end_to_first_kill: int | None
    round_timeline_profile: str


@dataclass(frozen=True)
class ObjectiveEventRow:
    match_id: int
    match_map_id: int
    map_partition: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    plant_attempts: int
    successful_plants: int
    bomb_site: str | None
    planting_team_id: int | None
    planting_side: str | None
    planting_clan_name: str | None
    plant_start_tick: int | None
    plant_end_tick: int | None
    successful_plant_round_time_from_freeze_end: float | None
    defuse_attempts: int
    successful_defuses: int
    defusing_team_id: int | None
    defusing_side: str | None
    defusing_clan_name: str | None
    defuse_start_tick: int | None
    defuse_end_tick: int | None
    successful_defuse_round_time_from_freeze_end: float | None
    seconds_from_plant_to_successful_defuse: float | None
    objective_outcome: str


@dataclass(frozen=True)
class OpeningDuelRow:
    match_id: int
    match_map_id: int
    map_partition: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    kill_event_key: str
    opening_kill_tick: int
    opening_kill_round_time_from_freeze_end: float
    opening_killer_steam_id: int
    opening_killer_name: str
    opening_killer_team_id: int
    opening_killer_side: str
    opening_killer_clan_name: str
    opening_killer_last_place_name: str
    opening_victim_steam_id: int
    opening_victim_name: str
    opening_victim_team_id: int
    opening_victim_side: str
    opening_victim_clan_name: str
    opening_victim_last_place_name: str
    opening_weapon: str
    opening_weapon_class: str
    opening_is_headshot: bool


@dataclass(frozen=True)
class TradeRow:
    match_id: int
    match_map_id: int
    map_partition: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    trade_event_key: str
    death_event_key: str
    death_tick: int
    death_round_time_from_freeze_end: float
    traded_player_steam_id: int
    traded_player_name: str
    traded_player_team_id: int
    traded_player_side: str
    traded_player_clan_name: str
    original_killer_steam_id: int
    original_killer_name: str
    original_killer_team_id: int
    original_killer_side: str
    original_killer_clan_name: str
    trade_kill_tick: int
    trade_kill_round_time_from_freeze_end: float
    trade_killer_steam_id: int
    trade_killer_name: str
    trade_killer_team_id: int
    trade_killer_side: str
    trade_killer_clan_name: str
    time_to_trade_seconds: float
    trade_speed_bucket: str


@dataclass(frozen=True)
class ClutchEventRow:
    match_id: int
    match_map_id: int
    map_partition: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    player_steam_id: int
    player_name: str
    player_team_id: int
    player_side: str
    clutch_team_side: str
    clan_name: str
    player_clan_name: str
    clutch_stage_number: int
    clutch_start_tick: int
    clutch_start_round_time_from_freeze_end: float
    opponents_alive: int
    clutch_state_label: str
    opponent_team_id: int
    opponent_side: str
    clutch_win: bool
    clutcher_player_resolved: bool


@dataclass(frozen=True)
class EventTableFacts:
    gold_objective_events: tuple[ObjectiveEventRow, ...]
    gold_round_timeline_summary: tuple[RoundTimelineSummaryRow, ...]
    gold_opening_duels: tuple[OpeningDuelRow, ...]
    gold_trades: tuple[TradeRow, ...]
    gold_clutch_events: tuple[ClutchEventRow, ...]
    soft_rule_summary: Mapping[str, Any]

    def to_table_records(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "gold_objective_events": [
                asdict(row) for row in self.gold_objective_events
            ],
            "gold_round_timeline_summary": [
                asdict(row) for row in self.gold_round_timeline_summary
            ],
            "gold_opening_duels": [asdict(row) for row in self.gold_opening_duels],
            "gold_trades": [asdict(row) for row in self.gold_trades],
            "gold_clutch_events": [asdict(row) for row in self.gold_clutch_events],
        }


@dataclass(frozen=True)
class _RoundEvents:
    objective: ObjectiveEventRow
    timeline: RoundTimelineSummaryRow
    opening_duel: OpeningDuelRow | None
    trades: tuple[TradeRow, ...]
    clutches: tuple[ClutchEventRow, ...]


def generate_event_tables(
    skeletons: Sequence[MatchMapSkeleton],
    core_facts: CoreRoundFacts,
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None = None,
) -> EventTableFacts:
    config = config.validated()
    seed_manager = SeedManager(config.seed)
    players_by_round = _group_by_round(core_facts.gold_player_round_stats)
    teams_by_round = _group_by_round(core_facts.gold_team_round_stats)

    objectives: list[ObjectiveEventRow] = []
    timelines: list[RoundTimelineSummaryRow] = []
    opening_duels: list[OpeningDuelRow] = []
    trades: list[TradeRow] = []
    clutches: list[ClutchEventRow] = []

    for match_index, skeleton in enumerate(skeletons):
        for round_skeleton in skeleton.rounds:
            round_key = _round_key(round_skeleton)
            rng = seed_manager.rng(
                "event-tables:"
                f"{match_index}:{round_skeleton.match_map_id}:{round_skeleton.round_num}"
            )
            round_events = _build_round_events(
                round_skeleton=round_skeleton,
                player_rows=players_by_round.get(round_key, ()),
                team_rows=teams_by_round.get(round_key, ()),
                config=config,
                profile=profile,
                rng=rng,
            )
            objectives.append(round_events.objective)
            timelines.append(round_events.timeline)
            if round_events.opening_duel is not None:
                opening_duels.append(round_events.opening_duel)
            trades.extend(round_events.trades)
            clutches.extend(round_events.clutches)

    return EventTableFacts(
        gold_objective_events=tuple(objectives),
        gold_round_timeline_summary=tuple(timelines),
        gold_opening_duels=tuple(opening_duels),
        gold_trades=tuple(trades),
        gold_clutch_events=tuple(clutches),
        soft_rule_summary=_soft_rule_summary(
            objectives=objectives,
            timelines=timelines,
            opening_duels=opening_duels,
            trades=trades,
            clutches=clutches,
        ),
    )


def trade_speed_bucket(time_to_trade_seconds: float) -> str:
    if time_to_trade_seconds < 0 or time_to_trade_seconds > 15:
        raise ValueError("time_to_trade_seconds must be in the inclusive 0..15 window.")
    if time_to_trade_seconds < 5:
        return "instant"
    if time_to_trade_seconds < 10:
        return "fast"
    return "late"


def _build_round_events(
    *,
    round_skeleton: RoundSkeleton,
    player_rows: Sequence[PlayerRoundStatsRow],
    team_rows: Sequence[TeamRoundStatsRow],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> _RoundEvents:
    objective_plan = _objective_plan(
        round_skeleton=round_skeleton,
        team_rows=team_rows,
        profile=profile,
        rng=rng,
    )
    timeline = _build_timeline_row(
        round_skeleton=round_skeleton,
        objective_plan=objective_plan,
        player_rows=player_rows,
        profile=profile,
        rng=rng,
    )
    objective = _build_objective_row(
        round_skeleton=round_skeleton,
        objective_plan=objective_plan,
        timeline=timeline,
        team_rows=team_rows,
    )
    opening = _build_opening_duel_row(
        round_skeleton=round_skeleton,
        timeline=timeline,
        player_rows=player_rows,
        rng=rng,
    )
    trade_rows = _build_trade_rows(
        round_skeleton=round_skeleton,
        timeline=timeline,
        player_rows=player_rows,
        config=config,
        profile=profile,
        rng=rng,
    )
    clutch_rows = _build_clutch_rows(
        round_skeleton=round_skeleton,
        timeline=timeline,
        player_rows=player_rows,
    )
    return _RoundEvents(
        objective=objective,
        timeline=timeline,
        opening_duel=opening,
        trades=trade_rows,
        clutches=clutch_rows,
    )


def _objective_plan(
    *,
    round_skeleton: RoundSkeleton,
    team_rows: Sequence[TeamRoundStatsRow],
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> dict[str, Any]:
    reason = round_skeleton.round_end_reason_name
    successful_plant = reason in {"TargetBombed", "BombDefused"}
    successful_defuse = reason == "BombDefused"
    plant_attempt_only = False
    if reason == "TargetSaved":
        plant_attempt_only = rng.random() < _plant_attempt_only_prior(profile)

    bomb_site = _sample_bomb_site(profile=profile, rng=rng) if successful_plant else None
    plant_attempts = 1 if successful_plant or plant_attempt_only else 0
    objective_outcome = "no_objective"
    if successful_defuse:
        objective_outcome = "defused"
    elif successful_plant:
        objective_outcome = "planted_no_defuse"
    elif plant_attempt_only:
        objective_outcome = "plant_attempt_only"

    t_team = _team_by_side(team_rows, "T")
    ct_team = _team_by_side(team_rows, "CT")
    return {
        "successful_plant": successful_plant,
        "successful_defuse": successful_defuse,
        "plant_attempt_only": plant_attempt_only,
        "plant_attempts": plant_attempts,
        "successful_plants": 1 if successful_plant else 0,
        "defuse_attempts": 1 if successful_defuse else 0,
        "successful_defuses": 1 if successful_defuse else 0,
        "bomb_site": bomb_site,
        "objective_outcome": objective_outcome,
        "planting_team_id": round_skeleton.t_team_id if plant_attempts else None,
        "planting_side": "T" if plant_attempts else None,
        "planting_clan_name": t_team.team_name if t_team and plant_attempts else None,
        "defusing_team_id": round_skeleton.ct_team_id if successful_defuse else None,
        "defusing_side": "CT" if successful_defuse else None,
        "defusing_clan_name": ct_team.team_name if ct_team and successful_defuse else None,
    }


def _build_timeline_row(
    *,
    round_skeleton: RoundSkeleton,
    objective_plan: Mapping[str, Any],
    player_rows: Sequence[PlayerRoundStatsRow],
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> RoundTimelineSummaryRow:
    round_start_tick = _round_start_tick(round_skeleton)
    freeze_end_tick = round_start_tick + TICK_RATE * 15
    successful_plant = bool(objective_plan["successful_plant"])
    successful_defuse = bool(objective_plan["successful_defuse"])

    first_damage_offset = _sample_seconds(profile, "first_damage", 2.0, 18.0, rng)
    first_kill_offset = first_damage_offset + _sample_seconds(
        profile, "first_kill_after_damage", 0.2, 7.0, rng
    )
    first_damage_tick = freeze_end_tick + _seconds_to_ticks(first_damage_offset)
    first_kill_tick = freeze_end_tick + _seconds_to_ticks(first_kill_offset)

    plant_start_tick = None
    plant_end_tick = None
    defuse_start_tick = None
    defuse_end_tick = None
    bomb_plant_time = None

    if successful_plant:
        plant_time = max(
            first_kill_offset + 8.0,
            _sample_seconds(profile, "bomb_plant", 32.0, 58.0, rng),
        )
        plant_time = min(plant_time, 72.0)
        plant_start_tick = freeze_end_tick + _seconds_to_ticks(plant_time)
        plant_end_tick = plant_start_tick + _seconds_to_ticks(4.0)
        bomb_plant_time = _ticks_to_seconds(plant_end_tick - freeze_end_tick)
        if successful_defuse:
            defuse_start_tick = plant_end_tick + _seconds_to_ticks(
                _sample_seconds(profile, "defuse_after_plant", 7.0, 28.0, rng)
            )
            defuse_end_tick = defuse_start_tick + _seconds_to_ticks(5.0)
            round_end_tick = defuse_end_tick + _seconds_to_ticks(1.0)
        else:
            round_end_tick = plant_end_tick + _seconds_to_ticks(
                _sample_seconds(profile, "post_plant_to_end", 32.0, 42.0, rng)
            )
    else:
        if objective_plan["plant_attempt_only"]:
            plant_start_tick = freeze_end_tick + _seconds_to_ticks(
                max(first_kill_offset + 6.0, _sample_seconds(profile, "plant_attempt", 34.0, 70.0, rng))
            )
        round_end_tick = freeze_end_tick + _seconds_to_ticks(
            max(first_kill_offset + 12.0, _sample_seconds(profile, "combat_end", 45.0, 105.0, rng))
        )

    round_end_tick = max(round_end_tick, first_kill_tick + TICK_RATE)
    round_duration_seconds = _ticks_to_seconds(round_end_tick - round_start_tick)
    round_timeline_profile = "post_plant" if successful_plant else "combat_no_plant"

    return RoundTimelineSummaryRow(
        **_round_common(round_skeleton),
        round_start_tick=round_start_tick,
        round_end_tick=round_end_tick,
        round_duration_seconds=round_duration_seconds,
        freeze_end_tick=freeze_end_tick,
        first_damage_tick=first_damage_tick,
        first_damage_round_time_from_freeze_end=_ticks_to_seconds(
            first_damage_tick - freeze_end_tick
        ),
        first_kill_tick=first_kill_tick if _has_opening_pair(player_rows) else None,
        first_kill_round_time_from_freeze_end=(
            _ticks_to_seconds(first_kill_tick - freeze_end_tick)
            if _has_opening_pair(player_rows)
            else None
        ),
        bomb_plant_tick=plant_end_tick if successful_plant else None,
        bomb_plant_round_time_from_freeze_end=bomb_plant_time,
        bomb_site=objective_plan["bomb_site"],
        ticks_from_plant_to_end=(
            round_end_tick - plant_end_tick if plant_end_tick is not None and successful_plant else None
        ),
        ticks_from_freeze_end_to_first_damage=first_damage_tick - freeze_end_tick,
        ticks_from_freeze_end_to_first_kill=(
            first_kill_tick - freeze_end_tick if _has_opening_pair(player_rows) else None
        ),
        round_timeline_profile=round_timeline_profile,
    )


def _build_objective_row(
    *,
    round_skeleton: RoundSkeleton,
    objective_plan: Mapping[str, Any],
    timeline: RoundTimelineSummaryRow,
    team_rows: Sequence[TeamRoundStatsRow],
) -> ObjectiveEventRow:
    successful_plant = bool(objective_plan["successful_plant"])
    successful_defuse = bool(objective_plan["successful_defuse"])
    plant_start_tick = (
        timeline.bomb_plant_tick - _seconds_to_ticks(4.0)
        if successful_plant and timeline.bomb_plant_tick is not None
        else None
    )
    if objective_plan["plant_attempt_only"]:
        plant_start_tick = min(
            timeline.freeze_end_tick + _seconds_to_ticks(45.0),
            timeline.round_end_tick - _seconds_to_ticks(2.0),
        )
    plant_end_tick = timeline.bomb_plant_tick if successful_plant else None
    defuse_start_tick = None
    defuse_end_tick = None
    if successful_defuse and plant_end_tick is not None:
        defuse_end_tick = timeline.round_end_tick - _seconds_to_ticks(1.0)
        defuse_start_tick = defuse_end_tick - _seconds_to_ticks(5.0)

    successful_plant_time = (
        _ticks_to_seconds(plant_end_tick - timeline.freeze_end_tick)
        if plant_end_tick is not None
        else None
    )
    successful_defuse_time = (
        _ticks_to_seconds(defuse_end_tick - timeline.freeze_end_tick)
        if defuse_end_tick is not None
        else None
    )
    return ObjectiveEventRow(
        **_round_common(round_skeleton),
        plant_attempts=int(objective_plan["plant_attempts"]),
        successful_plants=int(objective_plan["successful_plants"]),
        bomb_site=objective_plan["bomb_site"],
        planting_team_id=objective_plan["planting_team_id"],
        planting_side=objective_plan["planting_side"],
        planting_clan_name=objective_plan["planting_clan_name"],
        plant_start_tick=plant_start_tick,
        plant_end_tick=plant_end_tick,
        successful_plant_round_time_from_freeze_end=successful_plant_time,
        defuse_attempts=int(objective_plan["defuse_attempts"]),
        successful_defuses=int(objective_plan["successful_defuses"]),
        defusing_team_id=objective_plan["defusing_team_id"],
        defusing_side=objective_plan["defusing_side"],
        defusing_clan_name=objective_plan["defusing_clan_name"],
        defuse_start_tick=defuse_start_tick,
        defuse_end_tick=defuse_end_tick,
        successful_defuse_round_time_from_freeze_end=successful_defuse_time,
        seconds_from_plant_to_successful_defuse=(
            successful_defuse_time - successful_plant_time
            if successful_plant_time is not None and successful_defuse_time is not None
            else None
        ),
        objective_outcome=str(objective_plan["objective_outcome"]),
    )


def _build_opening_duel_row(
    *,
    round_skeleton: RoundSkeleton,
    timeline: RoundTimelineSummaryRow,
    player_rows: Sequence[PlayerRoundStatsRow],
    rng: random.Random,
) -> OpeningDuelRow | None:
    killers = [row for row in player_rows if row.opening_kill]
    victims = [row for row in player_rows if row.opening_death]
    if len(killers) != 1 or len(victims) != 1 or timeline.first_kill_tick is None:
        return None
    killer = killers[0]
    victim = victims[0]
    return OpeningDuelRow(
        **_round_common(round_skeleton),
        kill_event_key=_event_key(round_skeleton, "opening", killer.player_id, victim.player_id),
        opening_kill_tick=timeline.first_kill_tick,
        opening_kill_round_time_from_freeze_end=timeline.first_kill_round_time_from_freeze_end or 0.0,
        opening_killer_steam_id=killer.player_id,
        opening_killer_name=killer.player_name,
        opening_killer_team_id=killer.team_id,
        opening_killer_side=killer.side_name,
        opening_killer_clan_name=killer.team_name,
        opening_killer_last_place_name=_last_place(round_skeleton.map_name, killer.side_name, rng),
        opening_victim_steam_id=victim.player_id,
        opening_victim_name=victim.player_name,
        opening_victim_team_id=victim.team_id,
        opening_victim_side=victim.side_name,
        opening_victim_clan_name=victim.team_name,
        opening_victim_last_place_name=_last_place(round_skeleton.map_name, victim.side_name, rng),
        opening_weapon="rifle",
        opening_weapon_class="rifle",
        opening_is_headshot=rng.random() < 0.42,
    )


def _build_trade_rows(
    *,
    round_skeleton: RoundSkeleton,
    timeline: RoundTimelineSummaryRow,
    player_rows: Sequence[PlayerRoundStatsRow],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> tuple[TradeRow, ...]:
    rows: list[TradeRow] = []
    by_team = _players_by_team(player_rows)
    base_death_time = timeline.first_kill_round_time_from_freeze_end or 8.0
    index = 0
    for traded in sorted(
        (row for row in player_rows if row.deaths == 1 and row.got_traded),
        key=lambda row: (row.round_num, row.team_id, row.player_id),
    ):
        teammate_killers = [
            row for row in by_team.get(traded.team_id, ()) if row.kills > 0 and row.player_id != traded.player_id
        ]
        original_killers = [
            row for row in by_team.get(traded.opponent_team_id, ()) if row.kills > 0
        ]
        if not teammate_killers or not original_killers:
            continue
        original_killer = original_killers[index % len(original_killers)]
        trade_killer = teammate_killers[index % len(teammate_killers)]
        bucket = _sample_trade_bucket(profile=profile, config=config, rng=rng)
        lag = _sample_trade_lag(bucket=bucket, rng=rng)
        death_time = min(base_death_time + index * 3.0, 82.0)
        trade_time = death_time + lag
        death_tick = timeline.freeze_end_tick + _seconds_to_ticks(death_time)
        trade_tick = timeline.freeze_end_tick + _seconds_to_ticks(trade_time)
        if trade_tick >= timeline.round_end_tick:
            continue
        death_round_time = _ticks_to_seconds(death_tick - timeline.freeze_end_tick)
        trade_round_time = _ticks_to_seconds(trade_tick - timeline.freeze_end_tick)
        time_to_trade = round(trade_round_time - death_round_time, 3)
        rows.append(
            TradeRow(
                **_round_common(round_skeleton),
                trade_event_key=_event_key(round_skeleton, "trade", trade_killer.player_id, traded.player_id),
                death_event_key=_event_key(round_skeleton, "death", traded.player_id, original_killer.player_id),
                death_tick=death_tick,
                death_round_time_from_freeze_end=death_round_time,
                traded_player_steam_id=traded.player_id,
                traded_player_name=traded.player_name,
                traded_player_team_id=traded.team_id,
                traded_player_side=traded.side_name,
                traded_player_clan_name=traded.team_name,
                original_killer_steam_id=original_killer.player_id,
                original_killer_name=original_killer.player_name,
                original_killer_team_id=original_killer.team_id,
                original_killer_side=original_killer.side_name,
                original_killer_clan_name=original_killer.team_name,
                trade_kill_tick=trade_tick,
                trade_kill_round_time_from_freeze_end=trade_round_time,
                trade_killer_steam_id=trade_killer.player_id,
                trade_killer_name=trade_killer.player_name,
                trade_killer_team_id=trade_killer.team_id,
                trade_killer_side=trade_killer.side_name,
                trade_killer_clan_name=trade_killer.team_name,
                time_to_trade_seconds=time_to_trade,
                trade_speed_bucket=trade_speed_bucket(time_to_trade),
            )
        )
        index += 1
    return tuple(rows)


def _build_clutch_rows(
    *,
    round_skeleton: RoundSkeleton,
    timeline: RoundTimelineSummaryRow,
    player_rows: Sequence[PlayerRoundStatsRow],
) -> tuple[ClutchEventRow, ...]:
    rows: list[ClutchEventRow] = []
    by_team = _players_by_team(player_rows)
    stage = 1
    for team_id, team_players in sorted(by_team.items()):
        alive = [row for row in team_players if row.deaths == 0]
        if len(alive) != 1:
            continue
        clutcher = alive[0]
        opponent_players = by_team.get(clutcher.opponent_team_id, ())
        opponents_alive = sum(1 for row in opponent_players if row.deaths == 0)
        if not 1 <= opponents_alive <= 5:
            continue
        start_time = min(
            (timeline.first_kill_round_time_from_freeze_end or 5.0) + 8.0 + stage * 2.0,
            max(1.0, _ticks_to_seconds(timeline.round_end_tick - timeline.freeze_end_tick) - 1.0),
        )
        start_tick = timeline.freeze_end_tick + _seconds_to_ticks(start_time)
        rows.append(
            ClutchEventRow(
                **_round_common(round_skeleton),
                player_steam_id=clutcher.player_id,
                player_name=clutcher.player_name,
                player_team_id=clutcher.team_id,
                player_side=clutcher.side_name,
                clutch_team_side=clutcher.side_name,
                clan_name=clutcher.team_name,
                player_clan_name=clutcher.team_name,
                clutch_stage_number=stage,
                clutch_start_tick=start_tick,
                clutch_start_round_time_from_freeze_end=_ticks_to_seconds(
                    start_tick - timeline.freeze_end_tick
                ),
                opponents_alive=opponents_alive,
                clutch_state_label=f"1v{opponents_alive}",
                opponent_team_id=clutcher.opponent_team_id,
                opponent_side=clutcher.opponent_team_name
                and ("CT" if clutcher.side_name == "T" else "T"),
                clutch_win=clutcher.team_id == round_skeleton.winner_team_id,
                clutcher_player_resolved=True,
            )
        )
        stage += 1
    return tuple(rows)


def _round_common(round_skeleton: RoundSkeleton) -> dict[str, Any]:
    payload = dict(round_skeleton.common_columns)
    payload["match_map_id"] = round_skeleton.match_map_id
    payload["map_partition"] = round_skeleton.map_number
    payload["map_number"] = round_skeleton.map_number
    payload["objective"] = round_skeleton.round_end_reason_name
    return payload


def _soft_rule_summary(
    *,
    objectives: Sequence[ObjectiveEventRow],
    timelines: Sequence[RoundTimelineSummaryRow],
    opening_duels: Sequence[OpeningDuelRow],
    trades: Sequence[TradeRow],
    clutches: Sequence[ClutchEventRow],
) -> dict[str, Any]:
    round_count = len(objectives)
    return {
        "round_count": round_count,
        "objective_outcome_mix": _frequency(row.objective_outcome for row in objectives),
        "timeline_profile_mix": _frequency(row.round_timeline_profile for row in timelines),
        "opening_duel_rate": (len(opening_duels) / round_count) if round_count else 0.0,
        "trade_bucket_mix": _frequency(row.trade_speed_bucket for row in trades),
        "clutch_win_by_label": {
            label: {
                "events": len(rows),
                "win_rate": (
                    sum(1 for row in rows if row.clutch_win) / len(rows) if rows else None
                ),
            }
            for label in VALID_CLUTCH_LABELS
            for rows in [[row for row in clutches if row.clutch_state_label == label]]
        },
    }


def _frequency(values: Sequence[str] | Any) -> dict[str, float]:
    items = list(values)
    total = len(items)
    if total == 0:
        return {}
    return {value: items.count(value) / total for value in sorted(set(items))}


def _group_by_round(rows: Sequence[Any]) -> dict[tuple[int, int, int], list[Any]]:
    grouped: dict[tuple[int, int, int], list[Any]] = {}
    for row in rows:
        grouped.setdefault((row.match_id, row.match_map_id, row.round_num), []).append(row)
    return grouped


def _round_key(round_skeleton: RoundSkeleton) -> tuple[int, int, int]:
    return (
        round_skeleton.match_id,
        round_skeleton.match_map_id,
        round_skeleton.round_num,
    )


def _team_by_side(
    rows: Sequence[TeamRoundStatsRow],
    side_name: str,
) -> TeamRoundStatsRow | None:
    return next((row for row in rows if row.side_name == side_name), None)


def _players_by_team(
    rows: Sequence[PlayerRoundStatsRow],
) -> dict[int, tuple[PlayerRoundStatsRow, ...]]:
    teams: dict[int, list[PlayerRoundStatsRow]] = {}
    for row in rows:
        teams.setdefault(row.team_id, []).append(row)
    return {team_id: tuple(team_rows) for team_id, team_rows in teams.items()}


def _has_opening_pair(rows: Sequence[PlayerRoundStatsRow]) -> bool:
    return (
        sum(1 for row in rows if row.opening_kill) == 1
        and sum(1 for row in rows if row.opening_death) == 1
    )


def _sample_trade_bucket(
    *,
    profile: Mapping[str, Any] | None,
    config: SyntheticConfig,
    rng: random.Random,
) -> str:
    profiled = _categorical_values(profile, "trade_speed_bucket", table_name="gold_trades")
    valid = [item for item in profiled if str(item.get("value")) in VALID_TRADE_BUCKETS]
    if valid:
        adjusted = [
            {
                **item,
                "weight": _item_weight(item)
                * (
                    config.rare_cases.late_trade_multiplier
                    if str(item.get("value")) == "late"
                    else 1.0
                ),
            }
            for item in valid
        ]
        return _weighted_choice(
            adjusted,
            rng=rng,
            weight=_item_weight,
            value=lambda item: str(item["value"]),
        )
    return _weighted_choice(
        (
            {"value": "instant", "weight": 0.45},
            {"value": "fast", "weight": 0.35},
            {"value": "late", "weight": 0.20 * config.rare_cases.late_trade_multiplier},
        ),
        rng=rng,
        weight=lambda item: float(item["weight"]),
        value=lambda item: str(item["value"]),
    )


def _sample_trade_lag(*, bucket: str, rng: random.Random) -> float:
    if bucket == "instant":
        return rng.uniform(0.1, 4.9)
    if bucket == "fast":
        return rng.uniform(5.0, 9.9)
    return rng.uniform(10.0, 15.0)


def _sample_bomb_site(*, profile: Mapping[str, Any] | None, rng: random.Random) -> str:
    values = _categorical_values(profile, "bomb_site", table_name="gold_objective_events")
    valid = [item for item in values if str(item.get("value")) in {"A", "B", "UNKNOWN"}]
    if valid:
        return _weighted_choice(
            valid,
            rng=rng,
            weight=_item_weight,
            value=lambda item: str(item["value"]),
        )
    return "A" if rng.random() < 0.52 else "B"


def _plant_attempt_only_prior(profile: Mapping[str, Any] | None) -> float:
    return _clamp_float(_numeric_prior(profile, "plant_attempt_only_rate", default=0.08), 0.0, 0.35)


def _sample_seconds(
    profile: Mapping[str, Any] | None,
    column_name: str,
    minimum: float,
    maximum: float,
    rng: random.Random,
) -> float:
    profiled = _numeric_prior(profile, column_name, default=(minimum + maximum) / 2.0)
    center = _clamp_float(profiled, minimum, maximum)
    span = max(0.1, (maximum - minimum) / 4.0)
    return _clamp_float(rng.uniform(center - span, center + span), minimum, maximum)


def _numeric_prior(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    default: float,
) -> float:
    column = _profile_column(profile, column_name)
    if not isinstance(column, Mapping):
        return default
    distribution = column.get("distribution")
    if isinstance(distribution, Mapping):
        for metric in ("avg", "p50", "p75"):
            if distribution.get(metric) is None:
                continue
            try:
                return float(distribution[metric])
            except (TypeError, ValueError):
                continue
    for metric in ("avg", "p50", "max"):
        if column.get(metric) is None:
            continue
        try:
            return float(column[metric])
        except (TypeError, ValueError):
            continue
    return default


def _categorical_values(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str | None = None,
) -> Sequence[Mapping[str, Any]]:
    column = _profile_column(profile, column_name, table_name=table_name)
    if not isinstance(column, Mapping):
        return ()
    values = column.get("categorical_values", ())
    if isinstance(values, Sequence) and not isinstance(values, (str, bytes)):
        return [
            item
            for item in values
            if isinstance(item, Mapping) and item.get("value") is not None
        ]
    return ()


def _profile_column(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str | None = None,
) -> Mapping[str, Any] | None:
    if not isinstance(profile, Mapping):
        return None
    tables = profile.get("tables", {})
    if not isinstance(tables, Mapping):
        return None
    table_items = (
        [(table_name, tables.get(table_name))]
        if table_name is not None
        else list(tables.items())
    )
    for _, table in table_items:
        if not isinstance(table, Mapping):
            continue
        columns = table.get("columns", {})
        if not isinstance(columns, Mapping):
            continue
        column = columns.get(column_name)
        if isinstance(column, Mapping):
            return column
    return None


def _weighted_choice(
    items: Sequence[T],
    *,
    rng: random.Random,
    weight: Callable[[T], float],
    value: Callable[[T], Any] | None = None,
) -> Any:
    if not items:
        raise ValueError("Cannot choose from an empty sequence.")
    total = sum(max(weight(item), 0.0) for item in items)
    if total <= 0:
        selected = items[rng.randrange(len(items))]
        return selected if value is None else value(selected)
    threshold = rng.random() * total
    cumulative = 0.0
    for item in items:
        cumulative += max(weight(item), 0.0)
        if cumulative >= threshold:
            return item if value is None else value(item)
    selected = items[-1]
    return selected if value is None else value(selected)


def _item_weight(item: Mapping[str, Any]) -> float:
    try:
        weight = float(item.get("count", item.get("weight", 1.0)))
    except (TypeError, ValueError):
        return 1.0
    return weight if weight > 0 else 1.0


def _round_start_tick(round_skeleton: RoundSkeleton) -> int:
    return (round_skeleton.round_num - 1) * TICK_RATE * 130


def _seconds_to_ticks(seconds: float) -> int:
    return int(round(seconds * TICK_RATE))


def _ticks_to_seconds(ticks: int) -> float:
    return round(ticks / TICK_RATE, 3)


def _event_key(round_skeleton: RoundSkeleton, kind: str, *ids: int) -> str:
    parts = [
        kind,
        str(round_skeleton.match_id),
        str(round_skeleton.match_map_id),
        str(round_skeleton.round_num),
        *(str(item) for item in ids),
    ]
    return ":".join(parts)


def _last_place(map_name: str, side_name: str, rng: random.Random) -> str:
    places = {
        "T": ("entry", "ramp", "mid", "lobby"),
        "CT": ("site", "connector", "heaven", "spawn"),
    }
    return f"{map_name}_{rng.choice(places.get(side_name, ('unknown',)))}"


def _clamp_float(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))
