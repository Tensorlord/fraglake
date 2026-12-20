from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
import math
import random
from typing import Any, Callable, Mapping, Sequence, TypeVar

from .config import SyntheticConfig
from .round_facts import CoreRoundFacts, PlayerRoundStatsRow
from .seed import SeedManager


DEFAULT_POSITION_SAMPLE_OFFSETS_SECONDS = (10, 25, 40)
DEFAULT_POSITION_SAMPLE_METHOD = "nearest_at_or_after"
DEFAULT_MAX_POSITION_SAMPLE_DELTA_SECONDS = 2.0

T = TypeVar("T")


@dataclass(frozen=True)
class WeaponUsageRow:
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
    weapon: str
    weapon_class_name: str
    shots_fired: int
    kills: int
    headshot_kills: int
    kills_per_shot: float
    headshot_rate: float


@dataclass(frozen=True)
class DamageSourceRow:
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
    weapon: str
    weapon_class_name: str
    total_damage: int
    damage_event_count: int
    damage_rank: int


@dataclass(frozen=True)
class UtilityImpactRow:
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
    flashes_thrown: int
    enemy_flashes: int
    enemy_flash_duration_seconds: float
    enemy_flash_duration_raw_avg_seconds: float
    flash_assists: int
    grenades_thrown: int
    flash_grenades_thrown: int
    decoys_thrown: int
    he_grenades_thrown: int
    molotovs_thrown: int
    incendiary_grenades_thrown: int
    smokes_thrown: int
    grenade_damage: int
    total_utility_actions: int


@dataclass(frozen=True)
class PlayerPositionSampleRow:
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
    sample_offset_seconds: int
    target_round_time_from_freeze_end: float
    sampled_tick: int
    sampled_game_time: float
    sampled_round_time_from_freeze_end: float
    sample_time_delta_seconds: float
    sample_selection_method: str
    player_last_place_name: str


@dataclass(frozen=True)
class DetailRoundFacts:
    gold_weapon_usage: tuple[WeaponUsageRow, ...]
    gold_damage_sources: tuple[DamageSourceRow, ...]
    gold_utility_impact: tuple[UtilityImpactRow, ...]
    gold_player_position_samples: tuple[PlayerPositionSampleRow, ...]

    def to_table_records(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "gold_weapon_usage": [asdict(row) for row in self.gold_weapon_usage],
            "gold_damage_sources": [asdict(row) for row in self.gold_damage_sources],
            "gold_utility_impact": [asdict(row) for row in self.gold_utility_impact],
            "gold_player_position_samples": [
                asdict(row) for row in self.gold_player_position_samples
            ],
        }

    def distribution_report(
        self,
        *,
        profile: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return build_detail_distribution_report(self, profile=profile)


@dataclass(frozen=True)
class _WeaponProfile:
    weapon: str
    weapon_class_name: str
    weight: float
    headshot_rate: float
    shots_per_kill: float


DEFAULT_WEAPON_PROFILES: tuple[_WeaponProfile, ...] = (
    _WeaponProfile("ak47", "rifle", 10.0, 0.52, 4.0),
    _WeaponProfile("m4a1_silencer", "rifle", 8.0, 0.45, 4.5),
    _WeaponProfile("m4a1", "rifle", 5.0, 0.42, 4.8),
    _WeaponProfile("galilar", "rifle", 3.0, 0.38, 5.0),
    _WeaponProfile("famas", "rifle", 3.0, 0.34, 5.4),
    _WeaponProfile("awp", "sniper", 5.0, 0.08, 1.4),
    _WeaponProfile("ssg08", "sniper", 1.0, 0.16, 2.2),
    _WeaponProfile("deagle", "pistol", 3.0, 0.58, 3.3),
    _WeaponProfile("usp_silencer", "pistol", 3.0, 0.44, 5.2),
    _WeaponProfile("glock", "pistol", 3.0, 0.36, 5.8),
    _WeaponProfile("mp9", "smg", 2.0, 0.25, 6.5),
    _WeaponProfile("mac10", "smg", 2.0, 0.23, 6.8),
    _WeaponProfile("hegrenade", "grenade", 1.0, 0.0, 1.0),
    _WeaponProfile("inferno", "grenade", 1.0, 0.0, 1.0),
)

DEFAULT_POSITION_PLACES: Mapping[str, tuple[str, ...]] = {
    "ancient": ("A Main", "B Lane", "Mid", "Cave", "Donut", "CT Spawn"),
    "anubis": ("A Main", "B Main", "Bridge", "Canal", "Connector", "T Spawn"),
    "dust2": ("Long A", "Catwalk", "Mid Doors", "B Tunnels", "Pit", "CT Spawn"),
    "inferno": ("Banana", "A Short", "Apartments", "Pit", "Arch", "CT Spawn"),
    "mirage": ("A Ramp", "Palace", "Mid", "Connector", "B Apps", "Market"),
    "nuke": ("Outside", "Lobby", "Ramp", "A Site", "B Site", "Heaven"),
    "overpass": ("Fountain", "Connector", "Long", "A Site", "Monster", "B Site"),
    "train": ("Ivy", "Popdog", "A Main", "B Halls", "Old Bomb", "Connector"),
}


def generate_detail_round_facts(
    core_facts: CoreRoundFacts,
    *,
    config: SyntheticConfig,
    profile: Mapping[str, Any] | None = None,
    sample_offsets_seconds: Sequence[int] = DEFAULT_POSITION_SAMPLE_OFFSETS_SECONDS,
    max_position_delta_seconds: float = DEFAULT_MAX_POSITION_SAMPLE_DELTA_SECONDS,
) -> DetailRoundFacts:
    config = config.validated()
    seed_manager = SeedManager(config.seed)
    weapon_profiles = _weapon_profiles(profile)
    weapon_rows: list[WeaponUsageRow] = []
    damage_rows: list[DamageSourceRow] = []
    utility_rows: list[UtilityImpactRow] = []
    position_rows: list[PlayerPositionSampleRow] = []

    for player_row in core_facts.gold_player_round_stats:
        rng = seed_manager.rng(
            "detail-round-facts:"
            f"{player_row.match_id}:{player_row.match_map_id}:"
            f"{player_row.round_num}:{player_row.player_id}"
        )
        player_weapon_rows = _build_weapon_rows(
            player_row=player_row,
            weapon_profiles=weapon_profiles,
            profile=profile,
            rng=rng,
        )
        weapon_rows.extend(player_weapon_rows)
        damage_rows.extend(
            _build_damage_rows(
                player_row=player_row,
                weapon_rows=player_weapon_rows,
                weapon_profiles=weapon_profiles,
            )
        )
        utility_rows.append(
            _build_utility_row(
                player_row=player_row,
                profile=profile,
                rng=rng,
            )
        )
        position_rows.extend(
            _build_position_rows(
                player_row=player_row,
                profile=profile,
                rng=rng,
                sample_offsets_seconds=sample_offsets_seconds,
                max_delta_seconds=max_position_delta_seconds,
            )
        )

    return DetailRoundFacts(
        gold_weapon_usage=tuple(weapon_rows),
        gold_damage_sources=tuple(damage_rows),
        gold_utility_impact=tuple(utility_rows),
        gold_player_position_samples=tuple(position_rows),
    )


def build_detail_distribution_report(
    facts: DetailRoundFacts,
    *,
    profile: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    weapon_classes = Counter(row.weapon_class_name for row in facts.gold_weapon_usage)
    damage_classes = Counter(row.weapon_class_name for row in facts.gold_damage_sources)
    position_methods = Counter(
        row.sample_selection_method for row in facts.gold_player_position_samples
    )
    utility_rows = facts.gold_utility_impact
    position_rows = facts.gold_player_position_samples
    weapon_rows = facts.gold_weapon_usage
    return {
        "artifact_type": "cs2_synth.detail_distribution_report",
        "version": 1,
        "generated": {
            "row_counts": {
                "gold_weapon_usage": len(facts.gold_weapon_usage),
                "gold_damage_sources": len(facts.gold_damage_sources),
                "gold_utility_impact": len(facts.gold_utility_impact),
                "gold_player_position_samples": len(
                    facts.gold_player_position_samples
                ),
            },
            "weapon_class_usage": _counter_rates(weapon_classes),
            "headshot_rate": _safe_rate(
                sum(row.headshot_kills for row in weapon_rows),
                sum(row.kills for row in weapon_rows),
            ),
            "kills_per_shot": _safe_rate(
                sum(row.kills for row in weapon_rows),
                sum(row.shots_fired for row in weapon_rows),
            ),
            "damage_source_mix": _counter_rates(damage_classes),
            "flash_assist_rate": _safe_rate(
                sum(row.flash_assists for row in utility_rows),
                len(utility_rows),
            ),
            "avg_grenade_damage": _average(
                row.grenade_damage for row in utility_rows
            ),
            "avg_grenades_thrown": _average(
                row.grenades_thrown for row in utility_rows
            ),
            "utility_zero_rate": _safe_rate(
                sum(1 for row in utility_rows if row.total_utility_actions == 0),
                len(utility_rows),
            ),
            "position_method_usage": _counter_rates(position_methods),
            "avg_abs_position_delta_seconds": _average(
                abs(row.sample_time_delta_seconds) for row in position_rows
            ),
        },
        "observed_reference": _observed_reference(profile),
    }


def _build_weapon_rows(
    *,
    player_row: PlayerRoundStatsRow,
    weapon_profiles: Sequence[_WeaponProfile],
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> tuple[WeaponUsageRow, ...]:
    weapon_count = _weapon_count(player_row, rng)
    if weapon_count == 0:
        return ()
    weapon_profiles = _conditioned_weapon_profiles(weapon_profiles, player_row)
    selected = _sample_distinct_weapons(
        weapon_profiles,
        count=weapon_count,
        rng=rng,
    )
    kill_allocations = _allocate_int(
        player_row.kills,
        len(selected),
        weights=[profile_row.weight for profile_row in selected],
    )
    rows: list[WeaponUsageRow] = []
    for weapon_profile, kills in zip(selected, kill_allocations, strict=True):
        shots = _sample_shots(
            kills=kills,
            player_row=player_row,
            weapon_profile=weapon_profile,
            profile=profile,
            rng=rng,
        )
        if shots == 0 and kills == 0:
            continue
        headshot_kills = _sample_headshots(kills, weapon_profile.headshot_rate, rng)
        rows.append(
            WeaponUsageRow(
                **_common_player_fields(player_row),
                weapon=weapon_profile.weapon,
                weapon_class_name=weapon_profile.weapon_class_name,
                shots_fired=shots,
                kills=kills,
                headshot_kills=headshot_kills,
                kills_per_shot=_safe_rate(kills, shots),
                headshot_rate=_safe_rate(headshot_kills, kills),
            )
        )
    return tuple(rows)


def _build_damage_rows(
    *,
    player_row: PlayerRoundStatsRow,
    weapon_rows: Sequence[WeaponUsageRow],
    weapon_profiles: Sequence[_WeaponProfile],
) -> tuple[DamageSourceRow, ...]:
    if player_row.damage_dealt <= 0:
        return ()
    source_weapons = list(weapon_rows)
    if not source_weapons:
        weapon_profile = weapon_profiles[0]
        source_weapons = [
            WeaponUsageRow(
                **_common_player_fields(player_row),
                weapon=weapon_profile.weapon,
                weapon_class_name=weapon_profile.weapon_class_name,
                shots_fired=1,
                kills=0,
                headshot_kills=0,
                kills_per_shot=0.0,
                headshot_rate=0.0,
            )
        ]
    weights = [max(row.kills * 70 + row.shots_fired * 12, 1) for row in source_weapons]
    allocations = _allocate_int(player_row.damage_dealt, len(source_weapons), weights=weights)
    unranked = [
        DamageSourceRow(
            **_common_player_fields(player_row),
            weapon=weapon_row.weapon,
            weapon_class_name=weapon_row.weapon_class_name,
            total_damage=damage,
            damage_event_count=max(1, math.ceil(damage / 45)),
            damage_rank=0,
        )
        for weapon_row, damage in zip(source_weapons, allocations, strict=True)
        if damage > 0
    ]
    ranked = sorted(
        unranked,
        key=lambda row: (
            -row.total_damage,
            -row.damage_event_count,
            row.weapon,
            row.weapon_class_name,
        ),
    )
    return tuple(
        DamageSourceRow(
            **{
                **asdict(row),
                "damage_rank": index,
            }
        )
        for index, row in enumerate(ranked, start=1)
    )


def _build_utility_row(
    *,
    player_row: PlayerRoundStatsRow,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> UtilityImpactRow:
    expected_utility = _clamp_float(
        _numeric_prior(profile, "grenades_thrown", table_name="gold_utility_impact", default=2.7),
        0.0,
        6.0,
    )
    if player_row.side_name == "CT":
        expected_utility += 0.25
    if player_row.survived:
        expected_utility += 0.2
    expected_utility += _player_strength_proxy(player_row) * 0.35
    grenades_thrown = _sample_bounded_count(
        expected=expected_utility,
        maximum=7,
        rng=rng,
    )
    components = _allocate_grenade_components(grenades_thrown, profile=profile, rng=rng)
    flash_grenades = components["flash_grenades_thrown"]
    enemy_flashes = (
        min(flash_grenades * 5, flash_grenades + rng.randrange(flash_grenades + 1))
        if flash_grenades
        else 0
    )
    avg_flash_duration = _clamp_float(
        _numeric_prior(
            profile,
            "enemy_flash_duration_raw_avg_seconds",
            table_name="gold_utility_impact",
            default=1.2,
        ),
        0.0,
        5.0,
    )
    enemy_flash_duration_seconds = round(enemy_flashes * avg_flash_duration, 3)
    flash_assists = min(
        player_row.assists,
        flash_grenades,
        _sample_bounded_count(
            expected=_numeric_prior(
                profile,
                "flash_assists",
                table_name="gold_utility_impact",
                default=0.18,
            ),
            maximum=max(player_row.assists, 0),
            rng=rng,
        ),
    )
    damage_utility_count = (
        components["he_grenades_thrown"]
        + components["molotovs_thrown"]
        + components["incendiary_grenades_thrown"]
    )
    grenade_damage_prior = _numeric_prior(
        profile,
        "grenade_damage",
        table_name="gold_utility_impact",
        default=10.0,
    )
    expected_grenade_damage = damage_utility_count * max(grenade_damage_prior, 0.0)
    grenade_damage = min(
        player_row.damage_dealt,
        _sample_bounded_count(
            expected=expected_grenade_damage,
            maximum=max(player_row.damage_dealt, 0),
            rng=rng,
        ),
    )
    return UtilityImpactRow(
        **_common_player_fields(player_row),
        flashes_thrown=flash_grenades,
        enemy_flashes=enemy_flashes,
        enemy_flash_duration_seconds=enemy_flash_duration_seconds,
        enemy_flash_duration_raw_avg_seconds=(
            round(enemy_flash_duration_seconds / enemy_flashes, 3)
            if enemy_flashes
            else 0.0
        ),
        flash_assists=flash_assists,
        grenades_thrown=grenades_thrown,
        flash_grenades_thrown=flash_grenades,
        decoys_thrown=components["decoys_thrown"],
        he_grenades_thrown=components["he_grenades_thrown"],
        molotovs_thrown=components["molotovs_thrown"],
        incendiary_grenades_thrown=components["incendiary_grenades_thrown"],
        smokes_thrown=components["smokes_thrown"],
        grenade_damage=grenade_damage,
        total_utility_actions=grenades_thrown,
    )


def _build_position_rows(
    *,
    player_row: PlayerRoundStatsRow,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
    sample_offsets_seconds: Sequence[int],
    max_delta_seconds: float,
) -> tuple[PlayerPositionSampleRow, ...]:
    places = _position_places(player_row.map_name, profile)
    rows = []
    for offset in sample_offsets_seconds:
        delta = _sample_position_delta(
            profile=profile,
            rng=rng,
            max_delta_seconds=max_delta_seconds,
        )
        sampled_time = round(float(offset) + delta, 3)
        rows.append(
            PlayerPositionSampleRow(
                **_common_position_fields(player_row),
                sample_offset_seconds=int(offset),
                target_round_time_from_freeze_end=float(offset),
                sampled_tick=int(round((player_row.round_num * 100_000) + sampled_time * 128)),
                sampled_game_time=round(sampled_time + 5.0, 3),
                sampled_round_time_from_freeze_end=sampled_time,
                sample_time_delta_seconds=round(delta, 3),
                sample_selection_method=DEFAULT_POSITION_SAMPLE_METHOD,
                player_last_place_name=_weighted_choice(
                    places,
                    rng=rng,
                    weight=lambda _: 1.0,
                ),
            )
        )
    return tuple(rows)


def _weapon_count(player_row: PlayerRoundStatsRow, rng: random.Random) -> int:
    if player_row.kills >= 4:
        return 2
    if player_row.kills >= 2:
        return 2 if rng.random() < 0.35 else 1
    if player_row.kills > 0:
        return 1
    if player_row.damage_dealt > 0:
        return 1 if rng.random() < 0.85 else 2
    if rng.random() < 0.45:
        return 1
    return 0


def _sample_distinct_weapons(
    weapon_profiles: Sequence[_WeaponProfile],
    *,
    count: int,
    rng: random.Random,
) -> tuple[_WeaponProfile, ...]:
    selected: list[_WeaponProfile] = []
    available = list(weapon_profiles)
    for _ in range(min(count, len(available))):
        chosen = _weighted_choice(
            available,
            rng=rng,
            weight=lambda item: item.weight,
        )
        selected.append(chosen)
        available = [
            item
            for item in available
            if (item.weapon, item.weapon_class_name)
            != (chosen.weapon, chosen.weapon_class_name)
        ]
    return tuple(selected)


def _conditioned_weapon_profiles(
    weapon_profiles: Sequence[_WeaponProfile],
    player_row: PlayerRoundStatsRow,
) -> tuple[_WeaponProfile, ...]:
    strength = _player_strength_proxy(player_row)
    adjusted: list[_WeaponProfile] = []
    for profile in weapon_profiles:
        weight = profile.weight
        if profile.weapon_class_name in {"rifle", "sniper"}:
            weight *= 1.0 + strength * 0.35
        elif profile.weapon_class_name in {"pistol", "smg"} and not player_row.round_won:
            weight *= 1.0 + (0.25 - strength * 0.10)
        adjusted.append(
            _WeaponProfile(
                weapon=profile.weapon,
                weapon_class_name=profile.weapon_class_name,
                weight=max(weight, 0.01),
                headshot_rate=_clamp_float(
                    profile.headshot_rate + strength * 0.04,
                    0.0,
                    0.95,
                ),
                shots_per_kill=profile.shots_per_kill,
            )
        )
    return tuple(sorted(adjusted, key=lambda item: item.weight, reverse=True))


def _player_strength_proxy(player_row: PlayerRoundStatsRow) -> float:
    damage_component = min(player_row.damage_dealt / 160.0, 1.0)
    kill_component = min(player_row.kills / 3.0, 1.0)
    win_component = 0.15 if player_row.round_won else 0.0
    return _clamp_float((damage_component + kill_component) / 2.0 + win_component, 0.0, 1.0)


def _sample_shots(
    *,
    kills: int,
    player_row: PlayerRoundStatsRow,
    weapon_profile: _WeaponProfile,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> int:
    shots_prior = _numeric_prior(
        profile,
        "shots_fired",
        table_name="gold_weapon_usage",
        default=0.0,
    )
    if kills > 0:
        expected = max(kills, kills * weapon_profile.shots_per_kill)
        jitter = rng.uniform(-0.25, 0.45) * expected
        return max(kills, int(round(expected + jitter)))
    if player_row.damage_dealt > 0:
        expected = max(1.0, min(14.0, player_row.damage_dealt / 18.0))
        return max(1, _sample_bounded_count(expected=expected, maximum=18, rng=rng))
    expected = shots_prior if shots_prior > 0 else rng.uniform(1.0, 8.0)
    return _sample_bounded_count(expected=expected, maximum=18, rng=rng)


def _sample_headshots(kills: int, headshot_rate: float, rng: random.Random) -> int:
    return sum(1 for _ in range(kills) if rng.random() < headshot_rate)


def _allocate_grenade_components(
    grenades_thrown: int,
    *,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
) -> dict[str, int]:
    component_names = (
        "flash_grenades_thrown",
        "decoys_thrown",
        "he_grenades_thrown",
        "molotovs_thrown",
        "incendiary_grenades_thrown",
        "smokes_thrown",
    )
    if grenades_thrown <= 0:
        return {name: 0 for name in component_names}
    defaults = {
        "flash_grenades_thrown": 0.35,
        "decoys_thrown": 0.03,
        "he_grenades_thrown": 0.16,
        "molotovs_thrown": 0.16,
        "incendiary_grenades_thrown": 0.08,
        "smokes_thrown": 0.22,
    }
    weights = [
        max(
            _numeric_prior(
                profile,
                name,
                table_name="gold_utility_impact",
                default=defaults[name],
            ),
            0.01,
        )
        for name in component_names
    ]
    counts = {name: 0 for name in component_names}
    for _ in range(grenades_thrown):
        component = _weighted_choice(
            component_names,
            rng=rng,
            weight=lambda name: weights[component_names.index(name)],
        )
        counts[component] += 1
    return counts


def _weapon_profiles(profile: Mapping[str, Any] | None) -> tuple[_WeaponProfile, ...]:
    class_weights = _categorical_weights(
        profile,
        "weapon_class_name",
        table_name="gold_weapon_usage",
    )
    weapon_weights = _categorical_weights(
        profile,
        "weapon",
        table_name="gold_weapon_usage",
    )
    headshot_prior = _numeric_prior(
        profile,
        "headshot_rate",
        table_name="gold_weapon_usage",
        default=None,
    )
    shots_prior = _numeric_prior(
        profile,
        "shots_fired",
        table_name="gold_weapon_usage",
        default=None,
    )
    profiles = []
    for default_profile in DEFAULT_WEAPON_PROFILES:
        if class_weights and default_profile.weapon_class_name not in class_weights:
            continue
        if weapon_weights and default_profile.weapon not in weapon_weights:
            continue
        weight = default_profile.weight
        if class_weights:
            weight *= class_weights[default_profile.weapon_class_name]
        if weapon_weights:
            weight *= weapon_weights[default_profile.weapon]
        profiles.append(
            _WeaponProfile(
                weapon=default_profile.weapon,
                weapon_class_name=default_profile.weapon_class_name,
                weight=max(weight, 0.01),
                headshot_rate=(
                    _blend(default_profile.headshot_rate, headshot_prior, 0.35)
                    if headshot_prior is not None
                    else default_profile.headshot_rate
                ),
                shots_per_kill=(
                    _blend(default_profile.shots_per_kill, max(shots_prior, 1.0), 0.2)
                    if shots_prior is not None
                    else default_profile.shots_per_kill
                ),
            )
        )
    existing_weapons = {item.weapon for item in profiles}
    for weapon, weapon_weight in weapon_weights.items():
        if weapon in existing_weapons:
            continue
        weapon_class_name = _profiled_or_inferred_weapon_class(
            weapon,
            class_weights=class_weights,
        )
        default_profile = _default_weapon_profile(weapon)
        profiles.append(
            _WeaponProfile(
                weapon=weapon,
                weapon_class_name=weapon_class_name,
                weight=max(
                    weapon_weight * class_weights.get(weapon_class_name, 1.0),
                    0.01,
                ),
                headshot_rate=(
                    _blend(
                        default_profile.headshot_rate
                        if default_profile is not None
                        else _default_headshot_rate_for_class(weapon_class_name),
                        headshot_prior,
                        0.35,
                    )
                    if headshot_prior is not None
                    else (
                        default_profile.headshot_rate
                        if default_profile is not None
                        else _default_headshot_rate_for_class(weapon_class_name)
                    )
                ),
                shots_per_kill=(
                    _blend(
                        default_profile.shots_per_kill
                        if default_profile is not None
                        else _default_shots_per_kill_for_class(weapon_class_name),
                        max(shots_prior, 1.0),
                        0.2,
                    )
                    if shots_prior is not None
                    else (
                        default_profile.shots_per_kill
                        if default_profile is not None
                        else _default_shots_per_kill_for_class(weapon_class_name)
                    )
                ),
            )
        )
    existing_classes = {item.weapon_class_name for item in profiles}
    if class_weights and not weapon_weights:
        for weapon_class_name, class_weight in class_weights.items():
            if weapon_class_name in existing_classes:
                continue
            weapon = _default_weapon_for_class(weapon_class_name)
            profiles.append(
                _WeaponProfile(
                    weapon=weapon,
                    weapon_class_name=weapon_class_name,
                    weight=max(class_weight, 0.01),
                    headshot_rate=_default_headshot_rate_for_class(weapon_class_name),
                    shots_per_kill=_default_shots_per_kill_for_class(weapon_class_name),
                )
            )
    if not profiles:
        return DEFAULT_WEAPON_PROFILES
    return tuple(sorted(profiles, key=lambda item: item.weight, reverse=True))


def _profiled_or_inferred_weapon_class(
    weapon: str,
    *,
    class_weights: Mapping[str, float],
) -> str:
    inferred = _infer_weapon_class(weapon)
    if not class_weights:
        return inferred
    if inferred in class_weights:
        return inferred
    return max(class_weights.items(), key=lambda item: item[1])[0]


def _default_weapon_profile(weapon: str) -> _WeaponProfile | None:
    for profile in DEFAULT_WEAPON_PROFILES:
        if profile.weapon == weapon:
            return profile
    return None


def _infer_weapon_class(weapon: str) -> str:
    normalized = weapon.lower()
    if normalized in {"xm1014", "nova", "mag7", "sawedoff"}:
        return "shotgun"
    if normalized in {"awp", "ssg08", "scar20", "g3sg1"}:
        return "sniper"
    if normalized in {"mac10", "mp9", "mp7", "mp5sd", "ump45", "p90", "bizon"}:
        return "smg"
    if normalized in {
        "deagle",
        "usp_silencer",
        "glock",
        "p250",
        "fiveseven",
        "tec9",
        "cz75a",
        "elite",
        "hkp2000",
    }:
        return "pistol"
    if normalized in {
        "hegrenade",
        "inferno",
        "molotov",
        "incgrenade",
        "smokegrenade",
        "flashbang",
        "decoy",
    }:
        return "grenade"
    return "rifle"


def _default_weapon_for_class(weapon_class_name: str) -> str:
    defaults = {
        "grenade": "hegrenade",
        "pistol": "deagle",
        "rifle": "ak47",
        "shotgun": "xm1014",
        "smg": "mp9",
        "sniper": "awp",
    }
    return defaults.get(weapon_class_name, weapon_class_name)


def _default_headshot_rate_for_class(weapon_class_name: str) -> float:
    defaults = {
        "grenade": 0.0,
        "pistol": 0.45,
        "rifle": 0.42,
        "shotgun": 0.22,
        "smg": 0.25,
        "sniper": 0.08,
    }
    return defaults.get(weapon_class_name, 0.3)


def _default_shots_per_kill_for_class(weapon_class_name: str) -> float:
    defaults = {
        "grenade": 1.0,
        "pistol": 4.5,
        "rifle": 4.7,
        "shotgun": 2.8,
        "smg": 6.5,
        "sniper": 1.5,
    }
    return defaults.get(weapon_class_name, 4.0)


def _position_places(
    map_name: str,
    profile: Mapping[str, Any] | None,
) -> tuple[str, ...]:
    profiled = _categorical_values(
        profile,
        "player_last_place_name",
        table_name="gold_player_position_samples",
    )
    if profiled:
        return tuple(str(item["value"]) for item in profiled if str(item["value"]).strip())
    return DEFAULT_POSITION_PLACES.get(map_name, ("A Site", "B Site", "Mid", "Spawn"))


def _sample_position_delta(
    *,
    profile: Mapping[str, Any] | None,
    rng: random.Random,
    max_delta_seconds: float,
) -> float:
    prior = _numeric_prior(
        profile,
        "sample_time_delta_seconds",
        table_name="gold_player_position_samples",
        default=0.25,
    )
    delta = abs(rng.gauss(prior, 0.25))
    return round(_clamp_float(delta, 0.0, max_delta_seconds), 3)


def _common_player_fields(player_row: PlayerRoundStatsRow) -> dict[str, Any]:
    return {
        "match_id": player_row.match_id,
        "match_map_id": player_row.match_map_id,
        "map_number": player_row.map_number,
        "map_name": player_row.map_name,
        "match_date": player_row.match_date,
        "event_id": player_row.event_id,
        "event_name": player_row.event_name,
        "event_key": player_row.event_key,
        "round_num": player_row.round_num,
        "t_team_id": player_row.t_team_id,
        "ct_team_id": player_row.ct_team_id,
        "team_id": player_row.team_id,
        "team_name": player_row.team_name,
        "player_id": player_row.player_id,
        "player_name": player_row.player_name,
        "side_id": player_row.side_id,
        "side_name": player_row.side_name,
        "opponent_team_id": player_row.opponent_team_id,
        "opponent_team_name": player_row.opponent_team_name,
    }


def _common_position_fields(player_row: PlayerRoundStatsRow) -> dict[str, Any]:
    return {
        "match_id": player_row.match_id,
        "match_map_id": player_row.match_map_id,
        "map_number": player_row.map_number,
        "map_name": player_row.map_name,
        "match_date": player_row.match_date,
        "event_id": player_row.event_id,
        "event_name": player_row.event_name,
        "event_key": player_row.event_key,
        "round_num": player_row.round_num,
        "t_team_id": player_row.t_team_id,
        "ct_team_id": player_row.ct_team_id,
        "team_id": player_row.team_id,
        "team_name": player_row.team_name,
        "player_id": player_row.player_id,
        "player_name": player_row.player_name,
        "side_id": player_row.side_id,
        "side_name": player_row.side_name,
    }


def _allocate_int(
    total: int,
    buckets: int,
    *,
    weights: Sequence[float],
) -> list[int]:
    if buckets <= 0:
        return []
    if total <= 0:
        return [0] * buckets
    weight_total = sum(max(weight, 0.0) for weight in weights)
    if weight_total <= 0:
        weights = [1.0] * buckets
        weight_total = float(buckets)
    raw_allocations = [total * max(weight, 0.0) / weight_total for weight in weights]
    allocations = [int(math.floor(value)) for value in raw_allocations]
    remainder = total - sum(allocations)
    order = sorted(
        range(buckets),
        key=lambda index: raw_allocations[index] - allocations[index],
        reverse=True,
    )
    for index in order[:remainder]:
        allocations[index] += 1
    return allocations


def _sample_bounded_count(*, expected: float, maximum: int, rng: random.Random) -> int:
    whole = int(expected)
    fractional = expected - whole
    count = whole + (1 if rng.random() < fractional else 0)
    if rng.random() < 0.18:
        count += rng.choice((-1, 1))
    return max(0, min(maximum, count))


def _numeric_prior(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str | None = None,
    default: float | None,
) -> float | None:
    column = _profile_column(profile, column_name, table_name=table_name)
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


def _categorical_weights(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str,
) -> dict[str, float]:
    values = _categorical_values(profile, column_name, table_name=table_name)
    weights: dict[str, float] = {}
    for item in values:
        value = str(item["value"])
        try:
            weight = float(item.get("count", item.get("weight", 1.0)))
        except (TypeError, ValueError):
            weight = 1.0
        if weight > 0:
            weights[value] = weight
    return weights


def _categorical_values(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str,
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
    table_name: str | None,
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
) -> T:
    if not items:
        raise ValueError("Cannot choose from an empty sequence.")
    total = sum(max(weight(item), 0.0) for item in items)
    if total <= 0:
        return items[rng.randrange(len(items))]
    threshold = rng.random() * total
    cumulative = 0.0
    for item in items:
        cumulative += max(weight(item), 0.0)
        if cumulative >= threshold:
            return item
    return items[-1]


def _observed_reference(profile: Mapping[str, Any] | None) -> dict[str, Any]:
    return {
        "weapon_class_usage": _categorical_weights(
            profile,
            "weapon_class_name",
            table_name="gold_weapon_usage",
        ),
        "headshot_rate": _numeric_prior(
            profile,
            "headshot_rate",
            table_name="gold_weapon_usage",
            default=None,
        ),
        "grenade_damage": _numeric_prior(
            profile,
            "grenade_damage",
            table_name="gold_utility_impact",
            default=None,
        ),
        "position_sample_method": _categorical_weights(
            profile,
            "sample_selection_method",
            table_name="gold_player_position_samples",
        ),
    }


def _counter_rates(counter: Counter[str]) -> dict[str, float]:
    total = sum(counter.values())
    return {
        key: _safe_rate(value, total)
        for key, value in sorted(counter.items(), key=lambda item: item[0])
    }


def _average(values: Sequence[float] | Any) -> float:
    items = list(values)
    if not items:
        return 0.0
    return sum(items) / len(items)


def _safe_rate(numerator: int | float, denominator: int | float) -> float:
    return float(numerator) / float(denominator) if denominator else 0.0


def _blend(default: float, observed: float | None, observed_weight: float) -> float:
    if observed is None:
        return default
    return default * (1.0 - observed_weight) + observed * observed_weight


def _clamp_float(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))
