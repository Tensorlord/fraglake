from __future__ import annotations

from collections import defaultdict
import math
from typing import Iterable, Sequence

from .detail_tables import (
    DEFAULT_MAX_POSITION_SAMPLE_DELTA_SECONDS,
    DEFAULT_POSITION_SAMPLE_METHOD,
    DEFAULT_POSITION_SAMPLE_OFFSETS_SECONDS,
    DamageSourceRow,
    DetailRoundFacts,
    PlayerPositionSampleRow,
    UtilityImpactRow,
    WeaponUsageRow,
)
from .round_facts import CoreRoundFacts, PlayerRoundStatsRow


class DetailTableValidationError(ValueError):
    """Raised when generated detail tables violate hard-rule consistency."""


def validate_detail_round_facts(
    facts: DetailRoundFacts,
    core_facts: CoreRoundFacts,
    *,
    sample_offsets_seconds: Sequence[int] = DEFAULT_POSITION_SAMPLE_OFFSETS_SECONDS,
    max_position_delta_seconds: float = DEFAULT_MAX_POSITION_SAMPLE_DELTA_SECONDS,
) -> None:
    players = {
        _player_key(row): row
        for row in core_facts.gold_player_round_stats
    }
    if len(players) != len(core_facts.gold_player_round_stats):
        raise DetailTableValidationError("Core player-round facts contain duplicate rows.")

    _validate_weapon_usage(facts.gold_weapon_usage, players)
    _validate_damage_sources(facts.gold_damage_sources, players)
    _validate_utility_impact(facts.gold_utility_impact, players)
    _validate_position_samples(
        facts.gold_player_position_samples,
        players,
        sample_offsets_seconds=sample_offsets_seconds,
        max_position_delta_seconds=max_position_delta_seconds,
    )


def _validate_weapon_usage(
    rows: Iterable[WeaponUsageRow],
    players: dict[tuple[int, int, int, int], PlayerRoundStatsRow],
) -> None:
    rows_by_player: dict[tuple[int, int, int, int], list[WeaponUsageRow]] = defaultdict(list)
    seen_keys = set()
    for row in rows:
        player = _require_player(row, players)
        _validate_common_player_fields(row, player)
        unique_key = (*_player_key(row), row.weapon, row.weapon_class_name)
        if unique_key in seen_keys:
            raise DetailTableValidationError("Duplicate weapon usage player-round-weapon key.")
        seen_keys.add(unique_key)
        if not row.weapon or not row.weapon_class_name:
            raise DetailTableValidationError("Weapon usage weapon fields must be non-empty.")
        if row.shots_fired < 0 or row.kills < 0 or row.headshot_kills < 0:
            raise DetailTableValidationError("Weapon usage counts must be nonnegative.")
        if row.shots_fired == 0 and row.kills == 0:
            raise DetailTableValidationError("Weapon usage rows require shots or kills.")
        if row.headshot_kills > row.kills:
            raise DetailTableValidationError("headshot_kills cannot exceed kills.")
        if not _float_equal(row.kills_per_shot, _safe_rate(row.kills, row.shots_fired)):
            raise DetailTableValidationError("kills_per_shot calculation is invalid.")
        if not _float_equal(row.headshot_rate, _safe_rate(row.headshot_kills, row.kills)):
            raise DetailTableValidationError("headshot_rate calculation is invalid.")
        if row.kills > player.kills:
            raise DetailTableValidationError("Weapon kills exceed player-round kills.")
        rows_by_player[_player_key(row)].append(row)

    for player_key, player in players.items():
        weapon_kills = sum(row.kills for row in rows_by_player.get(player_key, ()))
        if weapon_kills != player.kills:
            raise DetailTableValidationError(
                "Weapon usage kills do not match player-round kills."
            )


def _validate_damage_sources(
    rows: Iterable[DamageSourceRow],
    players: dict[tuple[int, int, int, int], PlayerRoundStatsRow],
) -> None:
    grouped: dict[tuple[int, int, int, int], list[DamageSourceRow]] = defaultdict(list)
    seen_keys = set()
    for row in rows:
        player = _require_player(row, players)
        _validate_common_player_fields(row, player)
        unique_key = (*_player_key(row), row.weapon, row.weapon_class_name)
        if unique_key in seen_keys:
            raise DetailTableValidationError("Duplicate damage source player-round-weapon key.")
        seen_keys.add(unique_key)
        if not row.weapon or not row.weapon_class_name:
            raise DetailTableValidationError("Damage source weapon fields must be non-empty.")
        if row.total_damage < 0 or row.damage_event_count < 0 or row.damage_rank < 0:
            raise DetailTableValidationError("Damage source counts must be nonnegative.")
        if row.total_damage == 0:
            raise DetailTableValidationError("Damage source rows require positive damage.")
        if row.damage_event_count == 0:
            raise DetailTableValidationError("Damage event count must be positive.")
        grouped[_player_key(row)].append(row)

    for player_key, player_rows in grouped.items():
        player = players[player_key]
        total_damage = sum(row.total_damage for row in player_rows)
        if total_damage > player.damage_dealt:
            raise DetailTableValidationError(
                "Damage source totals exceed player-round damage_dealt."
            )
        expected_ranking = sorted(
            player_rows,
            key=lambda row: (
                -row.total_damage,
                -row.damage_event_count,
                row.weapon,
                row.weapon_class_name,
            ),
        )
        for expected_rank, row in enumerate(expected_ranking, start=1):
            if row.damage_rank != expected_rank:
                raise DetailTableValidationError("Damage ranks are not deterministic.")


def _validate_utility_impact(
    rows: Iterable[UtilityImpactRow],
    players: dict[tuple[int, int, int, int], PlayerRoundStatsRow],
) -> None:
    seen_keys = set()
    for row in rows:
        player = _require_player(row, players)
        _validate_common_player_fields(row, player)
        player_key = _player_key(row)
        if player_key in seen_keys:
            raise DetailTableValidationError("Duplicate utility impact player-round key.")
        seen_keys.add(player_key)
        counts = (
            row.flashes_thrown,
            row.enemy_flashes,
            row.flash_assists,
            row.grenades_thrown,
            row.flash_grenades_thrown,
            row.decoys_thrown,
            row.he_grenades_thrown,
            row.molotovs_thrown,
            row.incendiary_grenades_thrown,
            row.smokes_thrown,
            row.grenade_damage,
            row.total_utility_actions,
        )
        if any(value < 0 for value in counts):
            raise DetailTableValidationError("Utility impact counts must be nonnegative.")
        if row.enemy_flash_duration_seconds < 0 or row.enemy_flash_duration_raw_avg_seconds < 0:
            raise DetailTableValidationError("Enemy flash metrics must be nonnegative.")
        grenade_component_total = (
            row.flash_grenades_thrown
            + row.decoys_thrown
            + row.he_grenades_thrown
            + row.molotovs_thrown
            + row.incendiary_grenades_thrown
            + row.smokes_thrown
        )
        if grenade_component_total != row.grenades_thrown:
            raise DetailTableValidationError(
                "Utility grenade component counts must sum to grenades_thrown."
            )
        if row.flashes_thrown != row.flash_grenades_thrown:
            raise DetailTableValidationError(
                "flashes_thrown must match flash_grenades_thrown."
            )
        if row.total_utility_actions != row.grenades_thrown:
            raise DetailTableValidationError(
                "total_utility_actions must equal thrown utility total."
            )
        if row.flash_assists > player.assists:
            raise DetailTableValidationError("flash_assists cannot exceed assists.")
        if row.grenade_damage > player.damage_dealt:
            raise DetailTableValidationError("grenade_damage cannot exceed damage_dealt.")

    missing_players = set(players) - seen_keys
    if missing_players:
        raise DetailTableValidationError(
            "Utility impact must emit one row for every player-round."
        )


def _validate_position_samples(
    rows: Iterable[PlayerPositionSampleRow],
    players: dict[tuple[int, int, int, int], PlayerRoundStatsRow],
    *,
    sample_offsets_seconds: Sequence[int],
    max_position_delta_seconds: float,
) -> None:
    rows_by_player: dict[
        tuple[int, int, int, int], list[PlayerPositionSampleRow]
    ] = defaultdict(list)
    expected_offsets = set(sample_offsets_seconds)
    seen_keys = set()
    for row in rows:
        player = _require_player(row, players)
        _validate_position_player_fields(row, player)
        unique_key = (*_player_key(row), row.sample_offset_seconds)
        if unique_key in seen_keys:
            raise DetailTableValidationError("Duplicate position sample offset key.")
        seen_keys.add(unique_key)
        if row.sample_offset_seconds not in expected_offsets:
            raise DetailTableValidationError("Unexpected position sample offset.")
        if row.target_round_time_from_freeze_end != float(row.sample_offset_seconds):
            raise DetailTableValidationError("Position target time does not match offset.")
        if row.sample_selection_method != DEFAULT_POSITION_SAMPLE_METHOD:
            raise DetailTableValidationError("Unexpected position sample method.")
        if abs(row.sample_time_delta_seconds) > max_position_delta_seconds:
            raise DetailTableValidationError("Position sample delta is outside tolerance.")
        expected_sampled_time = (
            row.target_round_time_from_freeze_end + row.sample_time_delta_seconds
        )
        if not _float_equal(row.sampled_round_time_from_freeze_end, expected_sampled_time):
            raise DetailTableValidationError(
                "Sampled round time does not equal target plus delta."
            )
        if row.sampled_tick < 0 or row.sampled_round_time_from_freeze_end < 0:
            raise DetailTableValidationError("Position sample timing must be nonnegative.")
        if not row.player_last_place_name.strip():
            raise DetailTableValidationError("Position sample last place must be nonblank.")
        rows_by_player[_player_key(row)].append(row)

    for player_key in players:
        offsets = {row.sample_offset_seconds for row in rows_by_player.get(player_key, ())}
        if offsets != expected_offsets:
            raise DetailTableValidationError(
                "Position samples must emit the configured offsets for every player-round."
            )


def _validate_common_player_fields(row, player: PlayerRoundStatsRow) -> None:
    expected = {
        "match_id": player.match_id,
        "match_map_id": player.match_map_id,
        "map_number": player.map_number,
        "map_name": player.map_name,
        "match_date": player.match_date,
        "event_id": player.event_id,
        "event_name": player.event_name,
        "event_key": player.event_key,
        "round_num": player.round_num,
        "t_team_id": player.t_team_id,
        "ct_team_id": player.ct_team_id,
        "team_id": player.team_id,
        "team_name": player.team_name,
        "player_id": player.player_id,
        "player_name": player.player_name,
        "side_id": player.side_id,
        "side_name": player.side_name,
        "opponent_team_id": player.opponent_team_id,
        "opponent_team_name": player.opponent_team_name,
    }
    _validate_expected_fields(row, expected)


def _validate_position_player_fields(row, player: PlayerRoundStatsRow) -> None:
    expected = {
        "match_id": player.match_id,
        "match_map_id": player.match_map_id,
        "map_number": player.map_number,
        "map_name": player.map_name,
        "match_date": player.match_date,
        "event_id": player.event_id,
        "event_name": player.event_name,
        "event_key": player.event_key,
        "round_num": player.round_num,
        "t_team_id": player.t_team_id,
        "ct_team_id": player.ct_team_id,
        "team_id": player.team_id,
        "team_name": player.team_name,
        "player_id": player.player_id,
        "player_name": player.player_name,
        "side_id": player.side_id,
        "side_name": player.side_name,
    }
    _validate_expected_fields(row, expected)


def _validate_expected_fields(row, expected: dict[str, object]) -> None:
    for field_name, expected_value in expected.items():
        if getattr(row, field_name) != expected_value:
            raise DetailTableValidationError(
                f"{field_name} does not match player-round source of truth."
            )


def _require_player(
    row,
    players: dict[tuple[int, int, int, int], PlayerRoundStatsRow],
) -> PlayerRoundStatsRow:
    player_key = _player_key(row)
    if player_key not in players:
        raise DetailTableValidationError("Detail row has no matching player-round fact.")
    return players[player_key]


def _player_key(row) -> tuple[int, int, int, int]:
    return row.match_id, row.match_map_id, row.round_num, row.player_id


def _safe_rate(numerator: int | float, denominator: int | float) -> float:
    return float(numerator) / float(denominator) if denominator else 0.0


def _float_equal(left: float, right: float) -> bool:
    return math.isclose(left, right, rel_tol=1e-9, abs_tol=1e-9)
