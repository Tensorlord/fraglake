from __future__ import annotations

from dataclasses import asdict, dataclass
import random
from typing import Any, Callable, Mapping, Sequence, TypeVar

from .config import SyntheticConfig
from .generation import CT_SIDE_ID, T_SIDE_ID, MatchMapSkeleton, RoundSkeleton
from .identity import PlayerIdentity, TeamRoster
from .seed import SeedManager


BUY_TYPES = ("eco", "force", "full")

T = TypeVar("T")


@dataclass(frozen=True)
class PlayerRoundStatsRow:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    team_id: int
    team_name: str
    player_id: int
    player_name: str
    side_id: int
    side_name: str
    opponent_team_id: int
    opponent_team_name: str
    round_won: bool
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    kills: int
    deaths: int
    assists: int
    damage_dealt: int
    kast: bool
    opening_kill: bool
    opening_death: bool
    opening_kill_team_id: int | None
    opening_kill_for_team: bool
    opening_kill_player_id: int | None
    opening_death_player_id: int | None
    survived: bool
    got_traded: bool
    multikill_class: str
    start_money: None = None
    start_equipment_value: None = None
    end_money: None = None
    end_equipment_value: None = None


@dataclass(frozen=True)
class TeamRoundStatsRow:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    team_id: int
    team_name: str
    side_id: int
    side_name: str
    opponent_team_id: int
    opponent_team_name: str
    round_won: bool
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    kills: int
    deaths: int
    assists: int
    damage_dealt: int
    kast_players: int
    players_survived: int
    players_got_traded: int
    opening_kills: int
    opening_deaths: int
    opening_kill_team_id: int | None
    opening_kill_for_team: bool
    opening_kill_player_id: int | None
    opening_death_player_id: int | None


@dataclass(frozen=True)
class EconomyRoundRow:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    round_num: int
    t_team_id: int
    ct_team_id: int
    team_id: int
    team_name: str
    side_id: int
    side_name: str
    opponent_team_id: int
    opponent_team_name: str
    round_won: bool
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    objective: str
    ct_score: int
    t_score: int
    buy_type: str
    money: int
    equipment_value: int
    purchase_events: int


@dataclass(frozen=True)
class CoreRoundFacts:
    gold_player_round_stats: tuple[PlayerRoundStatsRow, ...]
    gold_team_round_stats: tuple[TeamRoundStatsRow, ...]
    gold_economy_round: tuple[EconomyRoundRow, ...]

    def to_table_records(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "gold_player_round_stats": [
                asdict(row) for row in self.gold_player_round_stats
            ],
            "gold_team_round_stats": [
                asdict(row) for row in self.gold_team_round_stats
            ],
            "gold_economy_round": [asdict(row) for row in self.gold_economy_round],
        }


@dataclass(frozen=True)
class _TeamContext:
    roster: TeamRoster
    side_id: int
    side_name: str
    opponent: TeamRoster
    opponent_side_id: int
    opponent_side_name: str
    round_won: bool


@dataclass(frozen=True)
class _PlayerCombat:
    kills: int
    deaths: int
    assists: int
    damage_dealt: int
    survived: bool
    got_traded: bool
    opening_kill: bool
    opening_death: bool

    @property
    def kast(self) -> bool:
        return self.kills > 0 or self.assists > 0 or self.survived or self.got_traded

    @property
    def multikill_class(self) -> str:
        return f"{min(self.kills, 5)}k"


def generate_core_round_facts(
    skeletons: Sequence[MatchMapSkeleton],
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None = None,
) -> CoreRoundFacts:
    config = config.validated()
    seed_manager = SeedManager(config.seed)
    player_rows: list[PlayerRoundStatsRow] = []
    team_rows: list[TeamRoundStatsRow] = []
    economy_rows: list[EconomyRoundRow] = []

    for match_index, skeleton in enumerate(skeletons):
        roster_by_team_id = {
            roster.team.team_id: roster for roster in skeleton.identity.teams
        }
        for round_skeleton in skeleton.rounds:
            rng = seed_manager.rng(
                "core-round-facts:"
                f"{match_index}:{skeleton.match_map_id}:{round_skeleton.round_num}"
            )
            contexts = _round_team_contexts(
                round_skeleton=round_skeleton,
                roster_by_team_id=roster_by_team_id,
            )
            combat = _sample_round_combat(
                round_skeleton=round_skeleton,
                contexts=contexts,
                config=config,
                profile=profile,
                rng=rng,
            )
            player_rows.extend(
                _build_player_rows(
                    round_skeleton=round_skeleton,
                    contexts=contexts,
                    combat=combat,
                )
            )
            team_rows.extend(
                _build_team_rows(
                    round_skeleton=round_skeleton,
                    contexts=contexts,
                    combat=combat,
                )
            )
            economy_rows.extend(
                _build_economy_rows(
                    round_skeleton=round_skeleton,
                    contexts=contexts,
                    config=config,
                    profile=profile,
                    rng=rng,
                )
            )

    return CoreRoundFacts(
        gold_player_round_stats=tuple(player_rows),
        gold_team_round_stats=tuple(team_rows),
        gold_economy_round=tuple(economy_rows),
    )


def _round_team_contexts(
    *,
    round_skeleton: RoundSkeleton,
    roster_by_team_id: Mapping[int, TeamRoster],
) -> tuple[_TeamContext, _TeamContext]:
    t_roster = roster_by_team_id[round_skeleton.t_team_id]
    ct_roster = roster_by_team_id[round_skeleton.ct_team_id]
    return (
        _TeamContext(
            roster=t_roster,
            side_id=T_SIDE_ID,
            side_name="T",
            opponent=ct_roster,
            opponent_side_id=CT_SIDE_ID,
            opponent_side_name="CT",
            round_won=round_skeleton.winner_team_id == t_roster.team.team_id,
        ),
        _TeamContext(
            roster=ct_roster,
            side_id=CT_SIDE_ID,
            side_name="CT",
            opponent=t_roster,
            opponent_side_id=T_SIDE_ID,
            opponent_side_name="T",
            round_won=round_skeleton.winner_team_id == ct_roster.team.team_id,
        ),
    )


def _sample_round_combat(
    *,
    round_skeleton: RoundSkeleton,
    contexts: tuple[_TeamContext, _TeamContext],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> dict[int, _PlayerCombat]:
    death_counts = _sample_death_counts(
        round_skeleton=round_skeleton,
        contexts=contexts,
        config=config,
        profile=profile,
        rng=rng,
    )
    dead_players: dict[int, set[int]] = {}
    for context in contexts:
        count = death_counts[context.roster.team.team_id]
        dead_players[context.roster.team.team_id] = {
            player.player_id
            for player in _weighted_sample_players(
                context.roster.players,
                count=count,
                profile=profile,
                rng=rng,
                inverse=True,
            )
        }

    kills_by_player: dict[int, int] = {
        player.player_id: 0 for context in contexts for player in context.roster.players
    }
    for context in contexts:
        kill_count = len(dead_players[context.opponent.team.team_id])
        if (
            kill_count >= 4
            and rng.random()
            < _boost_probability(config.rare_cases.multikill_multiplier, base=0.08, maximum=0.75)
        ):
            carry = _weighted_choice(
                context.roster.players,
                rng=rng,
                weight=lambda player: _player_skill(player, profile) + 1.0,
            )
            kills_by_player[carry.player_id] += kill_count
        else:
            killers = _weighted_repeated_players(
                context.roster.players,
                count=kill_count,
                profile=profile,
                rng=rng,
            )
            for killer in killers:
                kills_by_player[killer.player_id] += 1

    opening_killer_id, opening_victim_id, opening_team_id = _sample_opening(
        contexts=contexts,
        dead_players=dead_players,
        kills_by_player=kills_by_player,
        config=config,
        profile=profile,
        rng=rng,
    )
    assists_by_player = _sample_assists(
        contexts=contexts,
        dead_players=dead_players,
        kills_by_player=kills_by_player,
        opening_victim_id=opening_victim_id,
        profile=profile,
        rng=rng,
    )
    got_traded_by_player = _sample_got_traded(
        contexts=contexts,
        dead_players=dead_players,
        kills_by_player=kills_by_player,
        opening_victim_id=opening_victim_id,
        config=config,
        rng=rng,
    )

    combat: dict[int, _PlayerCombat] = {}
    for context in contexts:
        for player in context.roster.players:
            deaths = 1 if player.player_id in dead_players[context.roster.team.team_id] else 0
            kills = kills_by_player[player.player_id]
            assists = assists_by_player.get(player.player_id, 0)
            survived = deaths == 0
            combat[player.player_id] = _PlayerCombat(
                kills=kills,
                deaths=deaths,
                assists=assists,
                damage_dealt=_sample_damage(
                    player=player,
                    context=context,
                    kills=kills,
                    assists=assists,
                    survived=survived,
                    profile=profile,
                    rng=rng,
                ),
                survived=survived,
                got_traded=got_traded_by_player.get(player.player_id, False),
                opening_kill=player.player_id == opening_killer_id,
                opening_death=player.player_id == opening_victim_id,
            )

    return combat


def _sample_death_counts(
    *,
    round_skeleton: RoundSkeleton,
    contexts: tuple[_TeamContext, _TeamContext],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> dict[int, int]:
    death_prior = _numeric_prior(profile, "deaths", default=0.7)
    winner_survival_bonus = 0.4 if round_skeleton.round_end_reason_name == "TargetSaved" else 0.2
    counts: dict[int, int] = {}
    for context in contexts:
        base = death_prior + (1.1 if not context.round_won else -winner_survival_bonus)
        side_adjustment = -0.15 if context.side_name == "CT" and context.round_won else 0.0
        skill_adjustment = -0.4 * _team_skill(context.roster, profile)
        expected = _clamp_float(base + side_adjustment + skill_adjustment, 0.2, 4.8)
        count = _sample_bounded_count(expected=expected, maximum=5, rng=rng)
        if not context.round_won:
            count = max(1, count)
        counts[context.roster.team.team_id] = min(count, 5)

    if sum(counts.values()) == 0:
        loser = next(context for context in contexts if not context.round_won)
        counts[loser.roster.team.team_id] = 1
    if rng.random() < _boost_probability(
        config.rare_cases.clutch_multiplier,
        base=0.06,
        maximum=0.70,
    ):
        clutch_context = _weighted_choice(
            contexts,
            rng=rng,
            weight=lambda context: 1.15 if not context.round_won else 1.0,
        )
        counts[clutch_context.roster.team.team_id] = 4
        counts[clutch_context.opponent.team.team_id] = min(
            4,
            max(0, counts.get(clutch_context.opponent.team.team_id, 0)),
        )
    return counts


def _sample_opening(
    *,
    contexts: tuple[_TeamContext, _TeamContext],
    dead_players: Mapping[int, set[int]],
    kills_by_player: Mapping[int, int],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> tuple[int | None, int | None, int | None]:
    candidate_contexts = [
        context
        for context in contexts
        if sum(kills_by_player[player.player_id] for player in context.roster.players) > 0
        and dead_players[context.opponent.team.team_id]
    ]
    if not candidate_contexts:
        return None, None, None

    opening_attempt_prior = _clamp_float(
        _opening_attempt_prior(profile) * config.rare_cases.opening_duel_multiplier,
        0.0,
        1.0,
    )
    if rng.random() > opening_attempt_prior:
        return None, None, None
    killer_context = _weighted_choice(
        candidate_contexts,
        rng=rng,
        weight=lambda context: 1.0
        + _team_skill(context.roster, profile)
        + (0.2 if context.round_won else 0.0),
    )

    killer_pool = [
        player
        for player in killer_context.roster.players
        if kills_by_player[player.player_id] > 0
    ]
    victim_pool = [
        player
        for player in killer_context.opponent.players
        if player.player_id in dead_players[killer_context.opponent.team.team_id]
    ]
    killer = _weighted_choice(
        killer_pool,
        rng=rng,
        weight=lambda player: _player_skill(player, profile)
        + kills_by_player[player.player_id]
        + 1.0,
    )
    victim = _weighted_choice(
        victim_pool,
        rng=rng,
        weight=lambda player: 2.0 - _player_skill(player, profile),
    )
    return killer.player_id, victim.player_id, killer_context.roster.team.team_id


def _sample_assists(
    *,
    contexts: tuple[_TeamContext, _TeamContext],
    dead_players: Mapping[int, set[int]],
    kills_by_player: Mapping[int, int],
    opening_victim_id: int | None,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> dict[int, int]:
    assists: dict[int, int] = {}
    assist_prior = _clamp_float(_numeric_prior(profile, "assists", default=0.35), 0.0, 2.0)
    kast_target = _kast_prior(profile)
    for context in contexts:
        opposing_deaths = len(dead_players[context.opponent.team.team_id])
        for _ in range(opposing_deaths):
            if rng.random() > min(0.75, assist_prior / 2.0 + 0.15):
                continue
            candidates = [
                player
                for player in context.roster.players
                if kills_by_player[player.player_id] == 0 or rng.random() < 0.35
            ]
            if not candidates:
                candidates = list(context.roster.players)
            assister = _weighted_choice(
                candidates,
                rng=rng,
                weight=lambda player: _player_skill(player, profile) + 1.0,
            )
            assists[assister.player_id] = assists.get(assister.player_id, 0) + 1

        for player in context.roster.players:
            if (
                player.player_id == opening_victim_id
                or kills_by_player[player.player_id] > 0
                or player.player_id in assists
            ):
                continue
            if rng.random() < max(0.0, kast_target - 0.72) * 0.35:
                assists[player.player_id] = assists.get(player.player_id, 0) + 1
    return assists


def _sample_got_traded(
    *,
    contexts: tuple[_TeamContext, _TeamContext],
    dead_players: Mapping[int, set[int]],
    kills_by_player: Mapping[int, int],
    opening_victim_id: int | None,
    config: SyntheticConfig,
    rng: random.Random,
) -> dict[int, bool]:
    got_traded: dict[int, bool] = {}
    for context in contexts:
        team_kills = sum(kills_by_player[player.player_id] for player in context.roster.players)
        if team_kills <= 0:
            continue
        for player_id in dead_players[context.roster.team.team_id]:
            probability = 0.45 if player_id == opening_victim_id else 0.28
            probability *= 1.0 + max(config.rare_cases.late_trade_multiplier - 1.0, 0.0) * 0.20
            if rng.random() < probability:
                got_traded[player_id] = True
    return got_traded


def _sample_damage(
    *,
    player: PlayerIdentity,
    context: _TeamContext,
    kills: int,
    assists: int,
    survived: bool,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> int:
    adr_prior = _adr_prior(profile)
    skill_multiplier = 0.78 + _player_skill(player, profile) * 0.36
    side_multiplier = 1.03 if context.side_name == "T" else 0.98
    survival_bonus = 10 if survived else -5
    base = adr_prior * skill_multiplier * side_multiplier
    event_damage = kills * rng.randint(55, 105) + assists * rng.randint(18, 45)
    noise = rng.randint(-22, 24)
    return max(0, min(550, int(round(base * 0.45 + event_damage + survival_bonus + noise))))


def _build_player_rows(
    *,
    round_skeleton: RoundSkeleton,
    contexts: tuple[_TeamContext, _TeamContext],
    combat: Mapping[int, _PlayerCombat],
) -> tuple[PlayerRoundStatsRow, ...]:
    opening_kill_team_id = _opening_kill_team_id(contexts, combat)
    opening_killer_id = _opening_player_id(combat, flag="kill")
    opening_victim_id = _opening_player_id(combat, flag="death")
    rows: list[PlayerRoundStatsRow] = []
    for context in contexts:
        for player in context.roster.players:
            player_combat = combat[player.player_id]
            rows.append(
                PlayerRoundStatsRow(
                    **round_skeleton.common_columns,
                    team_id=context.roster.team.team_id,
                    team_name=context.roster.team.team_name,
                    player_id=player.player_id,
                    player_name=player.player_name,
                    side_id=context.side_id,
                    side_name=context.side_name,
                    opponent_team_id=context.opponent.team.team_id,
                    opponent_team_name=context.opponent.team.team_name,
                    round_won=context.round_won,
                    objective=_objective(round_skeleton),
                    kills=player_combat.kills,
                    deaths=player_combat.deaths,
                    assists=player_combat.assists,
                    damage_dealt=player_combat.damage_dealt,
                    kast=player_combat.kast,
                    opening_kill=player_combat.opening_kill,
                    opening_death=player_combat.opening_death,
                    opening_kill_team_id=opening_kill_team_id,
                    opening_kill_for_team=(
                        opening_kill_team_id == context.roster.team.team_id
                    ),
                    opening_kill_player_id=opening_killer_id,
                    opening_death_player_id=opening_victim_id,
                    survived=player_combat.survived,
                    got_traded=player_combat.got_traded,
                    multikill_class=player_combat.multikill_class,
                )
            )
    return tuple(rows)


def _build_team_rows(
    *,
    round_skeleton: RoundSkeleton,
    contexts: tuple[_TeamContext, _TeamContext],
    combat: Mapping[int, _PlayerCombat],
) -> tuple[TeamRoundStatsRow, ...]:
    opening_kill_team_id = _opening_kill_team_id(contexts, combat)
    opening_killer_id = _opening_player_id(combat, flag="kill")
    opening_victim_id = _opening_player_id(combat, flag="death")
    rows: list[TeamRoundStatsRow] = []
    for context in contexts:
        player_combats = [combat[player.player_id] for player in context.roster.players]
        rows.append(
            TeamRoundStatsRow(
                **round_skeleton.common_columns,
                team_id=context.roster.team.team_id,
                team_name=context.roster.team.team_name,
                side_id=context.side_id,
                side_name=context.side_name,
                opponent_team_id=context.opponent.team.team_id,
                opponent_team_name=context.opponent.team.team_name,
                round_won=context.round_won,
                objective=_objective(round_skeleton),
                kills=sum(row.kills for row in player_combats),
                deaths=sum(row.deaths for row in player_combats),
                assists=sum(row.assists for row in player_combats),
                damage_dealt=sum(row.damage_dealt for row in player_combats),
                kast_players=sum(1 for row in player_combats if row.kast),
                players_survived=sum(1 for row in player_combats if row.survived),
                players_got_traded=sum(1 for row in player_combats if row.got_traded),
                opening_kills=sum(1 for row in player_combats if row.opening_kill),
                opening_deaths=sum(1 for row in player_combats if row.opening_death),
                opening_kill_team_id=opening_kill_team_id,
                opening_kill_for_team=(
                    opening_kill_team_id == context.roster.team.team_id
                ),
                opening_kill_player_id=opening_killer_id,
                opening_death_player_id=opening_victim_id,
            )
        )
    return tuple(rows)


def _build_economy_rows(
    *,
    round_skeleton: RoundSkeleton,
    contexts: tuple[_TeamContext, _TeamContext],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> tuple[EconomyRoundRow, ...]:
    rows: list[EconomyRoundRow] = []
    for context in contexts:
        buy_type = _sample_buy_type(
            profile=profile,
            context=context,
            config=config,
            rng=rng,
        )
        money, equipment_value, purchase_events = _sample_economy_values(
            buy_type=buy_type,
            context=context,
            rng=rng,
        )
        rows.append(
            EconomyRoundRow(
                **round_skeleton.common_columns,
                team_id=context.roster.team.team_id,
                team_name=context.roster.team.team_name,
                side_id=context.side_id,
                side_name=context.side_name,
                opponent_team_id=context.opponent.team.team_id,
                opponent_team_name=context.opponent.team.team_name,
                round_won=context.round_won,
                objective=_objective(round_skeleton),
                buy_type=buy_type,
                money=money,
                equipment_value=equipment_value,
                purchase_events=purchase_events,
            )
        )
    return tuple(rows)


def _sample_buy_type(
    *,
    profile: Mapping[str, Any] | None,
    context: _TeamContext,
    config: SyntheticConfig,
    rng: random.Random,
) -> str:
    profiled = _categorical_values(profile, "buy_type", table_name="gold_economy_round")
    valid_profiled = [
        item for item in profiled if str(item.get("value")) in BUY_TYPES
    ]
    if valid_profiled:
        adjusted = [
            {
                **item,
                "weight": _item_weight(item)
                * (
                    config.rare_cases.eco_win_multiplier
                    if context.round_won and str(item.get("value")) == "eco"
                    else 1.0
                ),
            }
            for item in valid_profiled
        ]
        return _weighted_choice(
            adjusted,
            rng=rng,
            weight=_item_weight,
            value=lambda item: str(item["value"]),
        )
    weights = {"eco": 0.18, "force": 0.22, "full": 0.60}
    if context.round_won:
        weights["full"] += 0.10
        weights["eco"] -= 0.06
        weights["eco"] *= config.rare_cases.eco_win_multiplier
    if context.side_name == "CT":
        weights["force"] += 0.03
        weights["full"] -= 0.03
    return _weighted_choice(
        [{"value": value, "weight": weight} for value, weight in weights.items()],
        rng=rng,
        weight=lambda item: float(item["weight"]),
        value=lambda item: str(item["value"]),
    )


def _sample_economy_values(
    *,
    buy_type: str,
    context: _TeamContext,
    rng: random.Random,
) -> tuple[int, int, int]:
    if buy_type == "eco":
        money = rng.randint(0, 16000)
        equipment = rng.randint(300, 8_500)
        purchases = rng.randint(0, 8)
    elif buy_type == "force":
        money = rng.randint(0, 12_000)
        equipment = rng.randint(9_000, 17_500)
        purchases = rng.randint(4, 17)
    else:
        money = rng.randint(0, 16_000)
        equipment = rng.randint(18_000, 30_000)
        purchases = rng.randint(10, 30)

    if context.side_name == "CT":
        equipment += rng.randint(200, 1_200)
    if context.round_won and buy_type != "eco":
        equipment += rng.randint(100, 700)
    if buy_type == "eco":
        equipment = min(equipment, 9_000)
    elif buy_type == "force":
        equipment = min(equipment, 19_000)
    return money, equipment, purchases


def _weighted_sample_players(
    players: Sequence[PlayerIdentity],
    *,
    count: int,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
    inverse: bool = False,
) -> tuple[PlayerIdentity, ...]:
    if count <= 0:
        return ()
    pool = list(players)
    chosen: list[PlayerIdentity] = []
    for _ in range(min(count, len(pool))):
        player = _weighted_choice(
            pool,
            rng=rng,
            weight=lambda item: (2.0 - _player_skill(item, profile))
            if inverse
            else (_player_skill(item, profile) + 1.0),
        )
        chosen.append(player)
        pool.remove(player)
    return tuple(chosen)


def _weighted_repeated_players(
    players: Sequence[PlayerIdentity],
    *,
    count: int,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> tuple[PlayerIdentity, ...]:
    return tuple(
        _weighted_choice(
            players,
            rng=rng,
            weight=lambda player: _player_skill(player, profile) + 1.0,
        )
        for _ in range(count)
    )


def _opening_kill_team_id(
    contexts: tuple[_TeamContext, _TeamContext],
    combat: Mapping[int, _PlayerCombat],
) -> int | None:
    killer_id = _opening_player_id(combat, flag="kill")
    if killer_id is None:
        return None
    for context in contexts:
        if any(player.player_id == killer_id for player in context.roster.players):
            return context.roster.team.team_id
    return None


def _opening_player_id(
    combat: Mapping[int, _PlayerCombat],
    *,
    flag: str,
) -> int | None:
    for player_id, player_combat in combat.items():
        if flag == "kill" and player_combat.opening_kill:
            return player_id
        if flag == "death" and player_combat.opening_death:
            return player_id
    return None


def _sample_bounded_count(*, expected: float, maximum: int, rng: random.Random) -> int:
    whole = int(expected)
    fractional = expected - whole
    count = whole + (1 if rng.random() < fractional else 0)
    if rng.random() < 0.18:
        count += rng.choice((-1, 1))
    return max(0, min(maximum, count))


def _team_skill(roster: TeamRoster, profile: Mapping[str, Any] | None) -> float:
    if not isinstance(profile, Mapping):
        return 0.5
    source_id = roster.team.source_team_id or roster.team.team_id
    for raw_team in _identity_prior_teams(profile):
        try:
            team_id = int(raw_team.get("team_id"))
        except (TypeError, ValueError):
            continue
        if team_id != source_id:
            continue
        return _skill_value(raw_team, default=0.5)
    return 0.5


def _player_skill(player: PlayerIdentity, profile: Mapping[str, Any] | None) -> float:
    if not isinstance(profile, Mapping):
        return 0.5
    source_id = player.source_player_id or player.player_id
    for raw_team in _identity_prior_teams(profile):
        raw_players = raw_team.get("players", ())
        if not isinstance(raw_players, Sequence) or isinstance(raw_players, (str, bytes)):
            continue
        for raw_player in raw_players:
            if not isinstance(raw_player, Mapping):
                continue
            try:
                player_id = int(raw_player.get("player_id"))
            except (TypeError, ValueError):
                continue
            if player_id == source_id:
                return _skill_value(raw_player, default=_team_skill_from_raw(raw_team))
    return 0.5


def _team_skill_from_raw(raw_team: Mapping[str, Any]) -> float:
    return _skill_value(raw_team, default=0.5)


def _identity_prior_teams(profile: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
    raw = profile.get("identity_priors")
    if isinstance(raw, Mapping):
        teams = raw.get("teams", ())
    else:
        teams = profile.get("teams", ())
    if isinstance(teams, Sequence) and not isinstance(teams, (str, bytes)):
        return [team for team in teams if isinstance(team, Mapping)]
    return ()


def _skill_value(row: Mapping[str, Any], *, default: float) -> float:
    for key in ("skill", "skill_prior", "rating", "hltv_rating"):
        if key not in row:
            continue
        try:
            value = float(row[key])
        except (TypeError, ValueError):
            continue
        if value > 2.0:
            value = value / 100.0
        return _clamp_float(value, 0.0, 1.5)
    weight = row.get("weight")
    try:
        return _clamp_float(float(weight) / 5.0, 0.1, 1.5)
    except (TypeError, ValueError):
        return default


def _adr_prior(profile: Mapping[str, Any] | None) -> float:
    return _clamp_float(
        _numeric_prior(profile, "adr", default=_numeric_prior(profile, "damage_dealt", default=74.0)),
        25.0,
        140.0,
    )


def _kast_prior(profile: Mapping[str, Any] | None) -> float:
    return _clamp_float(
        _numeric_prior(profile, "kast", default=_numeric_prior(profile, "kast_round", default=0.72)),
        0.35,
        0.95,
    )


def _opening_attempt_prior(profile: Mapping[str, Any] | None) -> float:
    return _clamp_float(
        _numeric_prior(
            profile,
            "opening_duel_attempt",
            default=_numeric_prior(profile, "opening_kill", default=0.82),
        ),
        0.1,
        1.0,
    )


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


def _objective(round_skeleton: RoundSkeleton) -> str:
    return round_skeleton.round_end_reason_name


def _clamp_float(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))


def _boost_probability(multiplier: float, *, base: float, maximum: float) -> float:
    if multiplier <= 1.0:
        return 0.0
    return _clamp_float(base * multiplier, base, maximum)
