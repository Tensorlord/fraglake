from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, timedelta
import random
from typing import Any, Callable, Mapping, Sequence, TypeVar

from .config import SyntheticConfig
from .identity import MatchIdentity, TeamRoster, build_match_identity
from .seed import SeedManager


T_SIDE_ID = 2
CT_SIDE_ID = 3
DEFAULT_MAPS = ("mirage", "nuke", "ancient", "inferno", "anubis", "overpass", "dust2", "train")
DEFAULT_ROUND_COUNTS = (16, 20, 24, 25, 26, 27, 28, 29, 30, 31, 34)

T = TypeVar("T")


@dataclass(frozen=True)
class EventMetadata:
    event_id: int
    event_name: str
    event_key: str


@dataclass(frozen=True)
class TeamSideAssignment:
    team_id: int
    team_name: str
    side_id: int
    side_name: str


@dataclass(frozen=True)
class RoundScore:
    ct_score_before: int
    t_score_before: int
    ct_score_after: int
    t_score_after: int
    team_scores_before: dict[int, int]
    team_scores_after: dict[int, int]


@dataclass(frozen=True)
class RoundSkeleton:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: date
    event: EventMetadata
    round_num: int
    phase: str
    half_number: int
    overtime_period: int | None
    side_assignments: tuple[TeamSideAssignment, TeamSideAssignment]
    t_team_id: int
    ct_team_id: int
    winner_team_id: int
    winner_side: str
    round_end_reason_name: str
    score: RoundScore
    common_columns: dict[str, Any]


@dataclass(frozen=True)
class MatchMapSkeleton:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: date
    event: EventMetadata
    identity: MatchIdentity
    rounds: tuple[RoundSkeleton, ...]
    common_columns: dict[str, Any]

    def to_records(self) -> dict[str, Any]:
        return asdict(self)


def generate_match_skeletons(
    config: SyntheticConfig,
    *,
    profile: Mapping[str, Any] | None = None,
) -> tuple[MatchMapSkeleton, ...]:
    config = config.validated()
    seed_manager = SeedManager(config.seed)
    metadata_rng = seed_manager.rng("match-map-metadata")

    skeletons = []
    for match_index in range(config.matches):
        identity_rng = seed_manager.rng(f"identity:{match_index}")
        round_rng = seed_manager.rng(f"rounds:{match_index}")
        identity = build_match_identity(
            config=config,
            profile=profile,
            rng=identity_rng,
            match_index=match_index,
        )
        skeletons.append(
            _build_match_map_skeleton(
                config=config,
                profile=profile,
                metadata_rng=metadata_rng,
                round_rng=round_rng,
                identity=identity,
                match_index=match_index,
            )
        )

    return tuple(skeletons)


def generation_not_implemented_message(config: SyntheticConfig) -> str:
    return (
        "Synthetic row generation is available as match skeletons only; "
        f"foundation config is valid for {config.matches} matches."
    )


def generate_core_round_facts(
    skeletons: Sequence[MatchMapSkeleton],
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None = None,
):
    from .round_facts import generate_core_round_facts as _generate_core_round_facts

    return _generate_core_round_facts(skeletons, config=config, profile=profile)


def generate_event_tables(
    skeletons: Sequence[MatchMapSkeleton],
    core_facts,
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None = None,
):
    from .event_tables import generate_event_tables as _generate_event_tables

    return _generate_event_tables(
        skeletons,
        core_facts,
        config=config,
        profile=profile,
    )


def generate_detail_round_facts(
    core_facts,
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None = None,
):
    from .detail_tables import generate_detail_round_facts as _generate_detail_round_facts

    return _generate_detail_round_facts(core_facts, config=config, profile=profile)


def generate_summary_tables(
    core_facts,
    *,
    event_facts=None,
    detail_facts=None,
):
    from .summary_tables import generate_summary_tables as _generate_summary_tables

    return _generate_summary_tables(
        core_facts,
        event_facts=event_facts,
        detail_facts=detail_facts,
    )


def _build_match_map_skeleton(
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    metadata_rng: random.Random,
    round_rng: random.Random,
    identity: MatchIdentity,
    match_index: int,
) -> MatchMapSkeleton:
    match_id = 800_000_000_000 + config.seed * 10_000 + match_index + 1
    match_map_id = match_id * 10 + 1
    map_number = 1
    map_name = _sample_map_name(profile, metadata_rng)
    match_date = _sample_match_date(profile, metadata_rng)
    event = _sample_event(profile, metadata_rng, match_index)
    total_rounds = _sample_round_count(profile, metadata_rng, config=config)
    initial_t_slot = metadata_rng.randrange(2)

    common_columns = {
        "match_id": match_id,
        "match_map_id": match_map_id,
        "map_number": map_number,
        "map_name": map_name,
        "match_date": match_date,
        "event_id": event.event_id,
        "event_name": event.event_name,
        "event_key": event.event_key,
    }

    rounds = _build_rounds(
        match_id=match_id,
        match_map_id=match_map_id,
        map_number=map_number,
        map_name=map_name,
        match_date=match_date,
        event=event,
        identity=identity,
        total_rounds=total_rounds,
        initial_t_slot=initial_t_slot,
        rng=round_rng,
        common_columns=common_columns,
        config=config,
        profile=profile,
    )

    return MatchMapSkeleton(
        match_id=match_id,
        match_map_id=match_map_id,
        map_number=map_number,
        map_name=map_name,
        match_date=match_date,
        event=event,
        identity=identity,
        rounds=rounds,
        common_columns=common_columns,
    )


def _build_rounds(
    *,
    match_id: int,
    match_map_id: int,
    map_number: int,
    map_name: str,
    match_date: date,
    event: EventMetadata,
    identity: MatchIdentity,
    total_rounds: int,
    initial_t_slot: int,
    rng: random.Random,
    common_columns: Mapping[str, Any],
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
) -> tuple[RoundSkeleton, ...]:
    ct_score = 0
    t_score = 0
    team_scores = {roster.team.team_id: 0 for roster in identity.teams}
    rounds = []

    for round_num in range(1, total_rounds + 1):
        t_roster, ct_roster = _side_rosters(
            identity.teams,
            round_num=round_num,
            initial_t_slot=initial_t_slot,
        )
        side_assignments = (
            _assignment(t_roster, T_SIDE_ID, "T"),
            _assignment(ct_roster, CT_SIDE_ID, "CT"),
        )

        winner_roster, winner_side = _sample_round_winner(
            t_roster=t_roster,
            ct_roster=ct_roster,
            map_name=map_name,
            profile=profile,
            config=config,
            rng=rng,
        )
        round_end_reason = _round_end_reason(
            winner_side,
            config=config,
            profile=profile,
            rng=rng,
        )
        before_team_scores = dict(team_scores)
        before_ct_score = ct_score
        before_t_score = t_score
        team_scores[winner_roster.team.team_id] += 1
        if winner_side == "CT":
            ct_score += 1
        else:
            t_score += 1

        round_common = dict(common_columns)
        round_common.update(
            {
                "round_num": round_num,
                "t_team_id": t_roster.team.team_id,
                "ct_team_id": ct_roster.team.team_id,
                "winner_team_id": winner_roster.team.team_id,
                "winner_side": winner_side,
                "round_end_reason_name": round_end_reason,
                "ct_score": ct_score,
                "t_score": t_score,
            }
        )
        rounds.append(
            RoundSkeleton(
                match_id=match_id,
                match_map_id=match_map_id,
                map_number=map_number,
                map_name=map_name,
                match_date=match_date,
                event=event,
                round_num=round_num,
                phase="regulation" if round_num <= 24 else "overtime",
                half_number=_half_number(round_num),
                overtime_period=_overtime_period(round_num),
                side_assignments=side_assignments,
                t_team_id=t_roster.team.team_id,
                ct_team_id=ct_roster.team.team_id,
                winner_team_id=winner_roster.team.team_id,
                winner_side=winner_side,
                round_end_reason_name=round_end_reason,
                score=RoundScore(
                    ct_score_before=before_ct_score,
                    t_score_before=before_t_score,
                    ct_score_after=ct_score,
                    t_score_after=t_score,
                    team_scores_before=before_team_scores,
                    team_scores_after=dict(team_scores),
                ),
                common_columns=round_common,
            )
        )

    return tuple(rounds)


def _side_rosters(
    teams: tuple[TeamRoster, TeamRoster],
    *,
    round_num: int,
    initial_t_slot: int,
) -> tuple[TeamRoster, TeamRoster]:
    if round_num <= 12:
        t_slot = initial_t_slot
    elif round_num <= 24:
        t_slot = 1 - initial_t_slot
    else:
        overtime_stint = (round_num - 25) // 3
        t_slot = initial_t_slot if overtime_stint % 2 == 0 else 1 - initial_t_slot
    return teams[t_slot], teams[1 - t_slot]


def _assignment(roster: TeamRoster, side_id: int, side_name: str) -> TeamSideAssignment:
    return TeamSideAssignment(
        team_id=roster.team.team_id,
        team_name=roster.team.team_name,
        side_id=side_id,
        side_name=side_name,
    )


def _sample_round_winner(
    *,
    t_roster: TeamRoster,
    ct_roster: TeamRoster,
    map_name: str,
    profile: Mapping[str, Any] | None,
    config: SyntheticConfig,
    rng: random.Random,
) -> tuple[TeamRoster, str]:
    ct_probability = _round_win_probability(
        t_roster=t_roster,
        ct_roster=ct_roster,
        map_name=map_name,
        profile=profile,
        rng=rng,
    )
    ct_probability = _clamp_float(ct_probability, 0.05, 0.95)
    if rng.random() < ct_probability:
        return ct_roster, "CT"
    return t_roster, "T"


def _sample_map_name(profile: Mapping[str, Any] | None, rng: random.Random) -> str:
    values = _categorical_values(profile, "map_name")
    if values:
        return _weighted_choice(values, rng=rng, value=lambda item: str(item["value"]))
    return rng.choice(DEFAULT_MAPS)


def _sample_match_date(profile: Mapping[str, Any] | None, rng: random.Random) -> date:
    min_date = _profile_column_value(profile, "match_date", "min")
    max_date = _profile_column_value(profile, "match_date", "max")
    parsed_min = _parse_date(min_date)
    parsed_max = _parse_date(max_date)
    if parsed_min is not None and parsed_max is not None and parsed_min <= parsed_max:
        delta_days = (parsed_max - parsed_min).days
        return parsed_min + timedelta(days=rng.randrange(delta_days + 1))
    return date(2026, 1, 1) + timedelta(days=rng.randrange(90))


def _sample_event(
    profile: Mapping[str, Any] | None,
    rng: random.Random,
    match_index: int,
) -> EventMetadata:
    event_names = _categorical_values(profile, "event_name")
    if event_names:
        event_name = _weighted_choice(
            event_names,
            rng=rng,
            value=lambda item: str(item["value"]),
        )
    else:
        event_name = f"Synthetic Event {match_index + 1:04d}"

    event_keys = _categorical_values(profile, "event_key")
    if event_keys:
        event_key = _weighted_choice(
            event_keys,
            rng=rng,
            value=lambda item: str(item["value"]),
        )
    else:
        event_key = event_name.lower().replace(" ", "_")

    min_event_id = _profile_column_value(profile, "event_id", "min")
    try:
        event_id = 700_000_000_000 + int(min_event_id or 0) + match_index + 1
    except (TypeError, ValueError):
        event_id = 700_000_000_000 + match_index + 1

    return EventMetadata(event_id=event_id, event_name=event_name, event_key=event_key)


def _sample_round_count(
    profile: Mapping[str, Any] | None,
    rng: random.Random,
    *,
    config: SyntheticConfig,
) -> int:
    distribution = _round_count_distribution(profile)
    if distribution:
        adjusted = [
            {
                **item,
                "weight": _item_weight(item)
                * (
                    config.rare_cases.overtime_multiplier
                    if int(item.get("rounds", 0)) > 24
                    else 1.0
                ),
            }
            for item in distribution
        ]
        return _weighted_choice(adjusted, rng=rng, value=lambda item: int(item["rounds"]))
    weights = [
        {
            "rounds": rounds,
            "weight": config.rare_cases.overtime_multiplier if rounds > 24 else 1.0,
        }
        for rounds in DEFAULT_ROUND_COUNTS
    ]
    return _weighted_choice(weights, rng=rng, value=lambda item: int(item["rounds"]))


def _round_count_distribution(profile: Mapping[str, Any] | None) -> Sequence[Mapping[str, Any]]:
    if not isinstance(profile, Mapping):
        return ()
    raw = profile.get("round_count_distribution")
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        return [item for item in raw if isinstance(item, Mapping)]
    raw = profile.get("match_rounds")
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        return [item for item in raw if isinstance(item, Mapping)]
    return ()


def _categorical_values(
    profile: Mapping[str, Any] | None,
    column_name: str,
) -> Sequence[Mapping[str, Any]]:
    column = _profile_column(profile, column_name)
    if not isinstance(column, Mapping):
        return ()
    values = column.get("categorical_values", ())
    if isinstance(values, Sequence) and not isinstance(values, (str, bytes)):
        return [item for item in values if isinstance(item, Mapping) and item.get("value") is not None]
    return ()


def _profile_column(
    profile: Mapping[str, Any] | None,
    column_name: str,
) -> Mapping[str, Any] | None:
    if not isinstance(profile, Mapping):
        return None
    tables = profile.get("tables", {})
    if not isinstance(tables, Mapping):
        return None
    for table in tables.values():
        if not isinstance(table, Mapping):
            continue
        columns = table.get("columns", {})
        if not isinstance(columns, Mapping):
            continue
        column = columns.get(column_name)
        if isinstance(column, Mapping):
            return column
    return None


def _profile_column_value(
    profile: Mapping[str, Any] | None,
    column_name: str,
    metric: str,
) -> Any:
    column = _profile_column(profile, column_name)
    return None if column is None else column.get(metric)


def _weighted_choice(
    items: Sequence[Mapping[str, Any]],
    *,
    rng: random.Random,
    value: Callable[[Mapping[str, Any]], T],
) -> T:
    total = sum(_item_weight(item) for item in items)
    if total <= 0:
        return value(items[rng.randrange(len(items))])
    threshold = rng.random() * total
    cumulative = 0.0
    for item in items:
        cumulative += _item_weight(item)
        if cumulative >= threshold:
            return value(item)
    return value(items[-1])


def _item_weight(item: Mapping[str, Any]) -> float:
    try:
        weight = float(item.get("count", item.get("weight", 1.0)))
    except (TypeError, ValueError):
        return 1.0
    return weight if weight > 0 else 1.0


def _parse_date(value: Any) -> date | None:
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def _half_number(round_num: int) -> int:
    if round_num <= 12:
        return 1
    if round_num <= 24:
        return 2
    return 3 + (round_num - 25) // 6


def _overtime_period(round_num: int) -> int | None:
    if round_num <= 24:
        return None
    return 1 + (round_num - 25) // 6


def _round_end_reason(
    winner_side: str,
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> str:
    if winner_side == "T":
        return "TargetBombed"
    defuse_prior = _objective_outcome_rate(profile, "defused", default=0.16)
    probability = _clamp_float(
        defuse_prior * config.rare_cases.defuse_multiplier,
        0.0,
        0.85,
    )
    return "BombDefused" if rng.random() < probability else "TargetSaved"


def _round_win_probability(
    *,
    t_roster: TeamRoster,
    ct_roster: TeamRoster,
    map_name: str,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> float:
    base = _map_side_win_prior(profile, map_name=map_name, side_name="CT", default=0.52)
    skill_delta = _team_skill(ct_roster, profile) - _team_skill(t_roster, profile)
    probability = base + skill_delta * 0.12

    conditioning = profile.get("round_win_conditioning", {}) if isinstance(profile, Mapping) else {}
    if isinstance(conditioning, Mapping):
        buy_type = _weighted_condition_value(
            conditioning.get("buy_type"),
            rng=rng,
            fallback=("eco", "force", "full"),
        )
        opening_side = _weighted_condition_value(
            conditioning.get("opening_kill_side"),
            rng=rng,
            fallback=("T", "CT", "none"),
        )
        objective = _weighted_condition_value(
            conditioning.get("objective_outcome"),
            rng=rng,
            fallback=("no_objective", "planted_no_defuse", "defused"),
        )
        probability += {"eco": -0.08, "force": -0.03, "full": 0.04}.get(buy_type, 0.0)
        probability += {"CT": 0.09, "T": -0.09}.get(opening_side, 0.0)
        probability += {"defused": 0.12, "planted_no_defuse": -0.10}.get(objective, 0.0)
    return probability


def _team_skill(roster: TeamRoster, profile: Mapping[str, Any] | None) -> float:
    if not isinstance(profile, Mapping):
        return 0.5
    source_id = roster.team.source_team_id or roster.team.team_id
    raw = profile.get("identity_priors", profile)
    teams = raw.get("teams", ()) if isinstance(raw, Mapping) else ()
    if not isinstance(teams, Sequence) or isinstance(teams, (str, bytes)):
        return 0.5
    for team in teams:
        if not isinstance(team, Mapping):
            continue
        try:
            if int(team.get("team_id")) != source_id:
                continue
        except (TypeError, ValueError):
            continue
        for key in ("skill", "skill_prior", "rating", "hltv_rating"):
            if key in team:
                try:
                    value = float(team[key])
                except (TypeError, ValueError):
                    continue
                return _clamp_float(value / 100.0 if value > 2.0 else value, 0.0, 1.5)
        try:
            return _clamp_float(float(team.get("weight", 1.0)) / 5.0, 0.1, 1.5)
        except (TypeError, ValueError):
            return 0.5
    return 0.5


def _map_side_win_prior(
    profile: Mapping[str, Any] | None,
    *,
    map_name: str,
    side_name: str,
    default: float,
) -> float:
    if not isinstance(profile, Mapping):
        return default
    priors = profile.get("map_side_win_rates", ())
    if not isinstance(priors, Sequence) or isinstance(priors, (str, bytes)):
        return default
    for row in priors:
        if not isinstance(row, Mapping):
            continue
        if str(row.get("map_name")) != map_name or str(row.get("side_name")) != side_name:
            continue
        try:
            return float(row.get("win_rate"))
        except (TypeError, ValueError):
            return default
    return default


def _weighted_condition_value(
    raw: Any,
    *,
    rng: random.Random,
    fallback: Sequence[str],
) -> str:
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        items = [item for item in raw if isinstance(item, Mapping) and item.get("value") is not None]
        if items:
            return _weighted_choice(items, rng=rng, value=lambda item: str(item["value"]))
    return fallback[rng.randrange(len(fallback))]


def _objective_outcome_rate(
    profile: Mapping[str, Any] | None,
    outcome: str,
    *,
    default: float,
) -> float:
    column = _profile_column(profile, "objective_outcome")
    values = column.get("categorical_values", ()) if isinstance(column, Mapping) else ()
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        return default
    total = sum(_item_weight(item) for item in values if isinstance(item, Mapping))
    if total <= 0:
        return default
    target = sum(
        _item_weight(item)
        for item in values
        if isinstance(item, Mapping) and str(item.get("value")) == outcome
    )
    return target / total


def _clamp_float(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))
