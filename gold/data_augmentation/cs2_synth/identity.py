from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import random
from typing import Any, Callable, Mapping, Sequence, TypeVar

from .config import SyntheticConfig


T = TypeVar("T")


class IdentityMode(str, Enum):
    FICTITIOUS = "fictitious"
    CONDITIONED = "conditioned"


SYNTHETIC_ID_MIN = 900_000_000_000
SYNTHETIC_TEAM_ID_BASE = SYNTHETIC_ID_MIN
SYNTHETIC_PLAYER_ID_BASE = SYNTHETIC_ID_MIN + 100_000_000
SYNTHETIC_TEAM_NAME_PREFIX = "cs2_synth_team_"
SYNTHETIC_PLAYER_NAME_PREFIX = "cs2_synth_player_"


class IdentityError(ValueError):
    """Raised when synthetic identity inputs cannot satisfy hard rules."""


class IdentityCollisionError(IdentityError):
    """Raised when observed identities overlap the reserved synthetic namespace."""


@dataclass(frozen=True)
class ObservedPlayerPrior:
    player_id: int
    player_name: str
    team_id: int
    weight: float = 1.0


@dataclass(frozen=True)
class ObservedTeamPrior:
    team_id: int
    team_name: str
    players: tuple[ObservedPlayerPrior, ...]
    weight: float = 1.0


@dataclass(frozen=True)
class TeamIdentity:
    team_id: int
    team_name: str
    source_team_id: int | None = None
    source_team_name: str | None = None


@dataclass(frozen=True)
class PlayerIdentity:
    player_id: int
    player_name: str
    team_id: int
    source_player_id: int | None = None
    source_player_name: str | None = None
    source_team_id: int | None = None


@dataclass(frozen=True)
class TeamRoster:
    team: TeamIdentity
    players: tuple[PlayerIdentity, ...]


@dataclass(frozen=True)
class MatchIdentity:
    teams: tuple[TeamRoster, TeamRoster]
    identity_mode: str
    preserve_real_ids: bool = False

    @property
    def all_players(self) -> tuple[PlayerIdentity, ...]:
        return self.teams[0].players + self.teams[1].players


def build_match_identity(
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
    match_index: int,
) -> MatchIdentity:
    config = config.validated()
    priors = extract_identity_priors(profile)
    validate_profile_reserved_namespace(profile)
    validate_reserved_namespace(priors)

    if config.identity_mode == IdentityMode.FICTITIOUS.value:
        return _build_fictitious_identity(match_index=match_index)

    if config.identity_mode == IdentityMode.CONDITIONED.value:
        return _build_conditioned_identity(
            config=config,
            priors=priors,
            rng=rng,
            match_index=match_index,
        )

    raise IdentityError(f"Unsupported identity mode: {config.identity_mode}")


def extract_identity_priors(
    profile: Mapping[str, Any] | None,
) -> tuple[ObservedTeamPrior, ...]:
    if profile is None:
        return ()

    raw_teams = _first_sequence(profile, ("identity_priors", "teams"))
    if raw_teams is None:
        raw_teams = _first_sequence(profile, ("teams",))
    if raw_teams is None:
        return ()

    teams: list[ObservedTeamPrior] = []
    seen_team_ids: set[int] = set()
    for raw_team in raw_teams:
        if not isinstance(raw_team, Mapping):
            continue
        team_id = _required_int(raw_team, "team_id")
        team_name = _required_str(raw_team, "team_name", fallback=f"team_{team_id}")
        raw_players = raw_team.get("players", ())
        if not isinstance(raw_players, Sequence) or isinstance(raw_players, (str, bytes)):
            raw_players = ()

        players: list[ObservedPlayerPrior] = []
        seen_player_ids: set[int] = set()
        for raw_player in raw_players:
            if not isinstance(raw_player, Mapping):
                continue
            player_id = _required_int(raw_player, "player_id")
            if player_id in seen_player_ids:
                continue
            seen_player_ids.add(player_id)
            players.append(
                ObservedPlayerPrior(
                    player_id=player_id,
                    player_name=_required_str(
                        raw_player,
                        "player_name",
                        fallback=f"player_{player_id}",
                    ),
                    team_id=team_id,
                    weight=_positive_weight(raw_player.get("weight", 1.0)),
                )
            )

        if team_id in seen_team_ids:
            continue
        seen_team_ids.add(team_id)
        teams.append(
            ObservedTeamPrior(
                team_id=team_id,
                team_name=team_name,
                players=tuple(players),
                weight=_positive_weight(raw_team.get("weight", 1.0)),
            )
        )

    return tuple(teams)


def validate_reserved_namespace(priors: Sequence[ObservedTeamPrior]) -> None:
    for team in priors:
        if team.team_id >= SYNTHETIC_ID_MIN:
            raise IdentityCollisionError(
                f"Observed team_id {team.team_id} overlaps reserved synthetic namespace."
            )
        if team.team_name.startswith(SYNTHETIC_TEAM_NAME_PREFIX):
            raise IdentityCollisionError(
                f"Observed team_name {team.team_name!r} overlaps reserved synthetic namespace."
            )
        for player in team.players:
            if player.player_id >= SYNTHETIC_ID_MIN:
                raise IdentityCollisionError(
                    "Observed player_id "
                    f"{player.player_id} overlaps reserved synthetic namespace."
                )
            if player.player_name.startswith(SYNTHETIC_PLAYER_NAME_PREFIX):
                raise IdentityCollisionError(
                    "Observed player_name "
                    f"{player.player_name!r} overlaps reserved synthetic namespace."
                )


def validate_profile_reserved_namespace(profile: Mapping[str, Any] | None) -> None:
    if not isinstance(profile, Mapping):
        return
    tables = profile.get("tables", {})
    if not isinstance(tables, Mapping):
        return
    for table in tables.values():
        if not isinstance(table, Mapping):
            continue
        columns = table.get("columns", {})
        if not isinstance(columns, Mapping):
            continue
        for column_name, metrics in columns.items():
            if not isinstance(metrics, Mapping):
                continue
            normalized_name = str(column_name).lower()
            if normalized_name in {"team_id", "player_id"}:
                _validate_id_metric(column_name=str(column_name), metrics=metrics)
            if normalized_name in {"team_name", "player_name", "player_nickname"}:
                _validate_name_metric(column_name=str(column_name), metrics=metrics)


def _build_fictitious_identity(*, match_index: int) -> MatchIdentity:
    rosters = []
    for slot in range(2):
        team_id = _synthetic_team_id(match_index, slot)
        team = TeamIdentity(
            team_id=team_id,
            team_name=f"{SYNTHETIC_TEAM_NAME_PREFIX}{match_index + 1:06d}_{slot + 1}",
        )
        players = tuple(
            PlayerIdentity(
                player_id=_synthetic_player_id(match_index, slot, player_slot),
                player_name=(
                    f"{SYNTHETIC_PLAYER_NAME_PREFIX}"
                    f"{match_index + 1:06d}_{slot + 1}_{player_slot + 1}"
                ),
                team_id=team_id,
            )
            for player_slot in range(5)
        )
        rosters.append(TeamRoster(team=team, players=players))
    return MatchIdentity(teams=(rosters[0], rosters[1]), identity_mode="fictitious")


def _build_conditioned_identity(
    *,
    config: SyntheticConfig,
    priors: Sequence[ObservedTeamPrior],
    rng: random.Random,
    match_index: int,
) -> MatchIdentity:
    eligible_teams = [team for team in priors if len(team.players) >= 5]
    if len(eligible_teams) < 2:
        raise IdentityError("conditioned identity mode requires at least two teams with five players.")

    chosen_teams = _weighted_sample_without_replacement(
        eligible_teams,
        count=2,
        rng=rng,
        weight=lambda team: team.weight,
    )

    rosters: list[TeamRoster] = []
    for slot, team_prior in enumerate(chosen_teams):
        chosen_players = _weighted_sample_without_replacement(
            list(team_prior.players),
            count=5,
            rng=rng,
            weight=lambda player: player.weight,
        )
        team_id = (
            team_prior.team_id
            if config.preserve_real_ids
            else _synthetic_team_id(match_index, slot)
        )
        team_name = (
            team_prior.team_name
            if config.preserve_real_ids
            else f"{SYNTHETIC_TEAM_NAME_PREFIX}{match_index + 1:06d}_{slot + 1}"
        )
        team = TeamIdentity(
            team_id=team_id,
            team_name=team_name,
            source_team_id=team_prior.team_id,
            source_team_name=team_prior.team_name,
        )
        players = tuple(
            PlayerIdentity(
                player_id=(
                    player_prior.player_id
                    if config.preserve_real_ids
                    else _synthetic_player_id(match_index, slot, player_slot)
                ),
                player_name=(
                    player_prior.player_name
                    if config.preserve_real_ids
                    else (
                        f"{SYNTHETIC_PLAYER_NAME_PREFIX}"
                        f"{match_index + 1:06d}_{slot + 1}_{player_slot + 1}"
                    )
                ),
                team_id=team_id,
                source_player_id=player_prior.player_id,
                source_player_name=player_prior.player_name,
                source_team_id=team_prior.team_id,
            )
            for player_slot, player_prior in enumerate(chosen_players)
        )
        rosters.append(TeamRoster(team=team, players=players))

    return MatchIdentity(
        teams=(rosters[0], rosters[1]),
        identity_mode="conditioned",
        preserve_real_ids=config.preserve_real_ids,
    )


def _weighted_sample_without_replacement(
    items: list[T],
    *,
    count: int,
    rng: random.Random,
    weight: Callable[[T], float],
) -> list[T]:
    if len(items) < count:
        raise IdentityError(f"Cannot sample {count} unique items from {len(items)} candidates.")

    pool = list(items)
    chosen: list[T] = []
    for _ in range(count):
        total = sum(max(float(weight(item)), 0.0) for item in pool)
        if total <= 0:
            index = rng.randrange(len(pool))
        else:
            threshold = rng.random() * total
            cumulative = 0.0
            index = len(pool) - 1
            for candidate_index, item in enumerate(pool):
                cumulative += max(float(weight(item)), 0.0)
                if cumulative >= threshold:
                    index = candidate_index
                    break
        chosen.append(pool.pop(index))
    return chosen


def _synthetic_team_id(match_index: int, slot: int) -> int:
    return SYNTHETIC_TEAM_ID_BASE + match_index * 10 + slot + 1


def _synthetic_player_id(match_index: int, team_slot: int, player_slot: int) -> int:
    return SYNTHETIC_PLAYER_ID_BASE + match_index * 100 + team_slot * 10 + player_slot + 1


def _validate_id_metric(*, column_name: str, metrics: Mapping[str, Any]) -> None:
    values = [metrics.get("min"), metrics.get("max")]
    categorical_values = metrics.get("categorical_values", ())
    if isinstance(categorical_values, Sequence) and not isinstance(categorical_values, (str, bytes)):
        values.extend(
            item.get("value")
            for item in categorical_values
            if isinstance(item, Mapping)
        )
    for value in values:
        if value is None:
            continue
        try:
            observed_id = int(value)
        except (TypeError, ValueError):
            continue
        if observed_id >= SYNTHETIC_ID_MIN:
            raise IdentityCollisionError(
                f"Observed {column_name} {observed_id} overlaps reserved synthetic namespace."
            )


def _validate_name_metric(*, column_name: str, metrics: Mapping[str, Any]) -> None:
    values: list[Any] = []
    categorical_values = metrics.get("categorical_values", ())
    if isinstance(categorical_values, Sequence) and not isinstance(categorical_values, (str, bytes)):
        values.extend(
            item.get("value")
            for item in categorical_values
            if isinstance(item, Mapping)
        )
    for value in values:
        if value is None:
            continue
        observed_name = str(value)
        if observed_name.startswith((SYNTHETIC_TEAM_NAME_PREFIX, SYNTHETIC_PLAYER_NAME_PREFIX)):
            raise IdentityCollisionError(
                f"Observed {column_name} {observed_name!r} overlaps reserved synthetic namespace."
            )


def _first_sequence(profile: Mapping[str, Any], path: tuple[str, ...]) -> Sequence[Any] | None:
    value: Any = profile
    for part in path:
        if not isinstance(value, Mapping) or part not in value:
            return None
        value = value[part]
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return value
    return None


def _required_int(row: Mapping[str, Any], key: str) -> int:
    try:
        return int(row[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise IdentityError(f"Identity prior is missing integer field {key!r}.") from exc


def _required_str(row: Mapping[str, Any], key: str, *, fallback: str) -> str:
    raw = row.get(key, fallback)
    if raw is None:
        return fallback
    value = str(raw).strip()
    return value or fallback


def _positive_weight(value: Any) -> float:
    try:
        weight = float(value)
    except (TypeError, ValueError):
        return 1.0
    return weight if weight > 0 else 1.0
