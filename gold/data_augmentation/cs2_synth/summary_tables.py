from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict, dataclass
from typing import Any, Iterable, Mapping, Sequence

from .detail_tables import DetailRoundFacts
from .event_tables import EventTableFacts
from .round_facts import CoreRoundFacts, PlayerRoundStatsRow, TeamRoundStatsRow


RATE_FIELDS = {
    "adr",
    "kast_rate",
    "survival_rate",
    "traded_round_rate",
    "multikill_round_rate",
    "opening_duel_success_rate",
    "win_rate",
    "trade_kill_rate",
    "plant_rate",
    "defuse_success_rate",
    "opening_conversion_rate",
    "eco_win_rate",
    "force_win_rate",
    "full_win_rate",
}


@dataclass(frozen=True)
class MatchPlayerSummaryRow:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    team_id: int
    team_name: str
    player_id: int
    player_name: str
    rounds_played: int
    rounds_won: int
    kills: int
    deaths: int
    assists: int
    damage_dealt: int
    grenades_thrown: int
    flash_assists: int
    grenade_damage: int
    total_utility_actions: int
    opening_kills: int
    opening_deaths: int
    opening_duel_attempts: int
    kast_rounds: int
    survived_rounds: int
    traded_rounds: int
    multikill_rounds: int
    adr: float
    kast_rate: float
    kdr_ratio: float
    survival_rate: float
    traded_round_rate: float
    opening_duel_success_rate: float
    multikill_round_rate: float


@dataclass(frozen=True)
class MatchTeamSummaryRow:
    match_id: int
    match_map_id: int
    map_number: int
    map_name: str
    match_date: Any
    event_id: int
    event_name: str
    event_key: str
    team_id: int
    team_name: str
    side_id: int
    side_name: str
    side_stint_number: int
    first_round_num: int
    last_round_num: int
    rounds_played: int
    rounds_won: int
    rounds_lost: int
    kills: int
    deaths: int
    assists: int
    damage_dealt: int
    trade_kills: int
    plants: int
    defuse_attempts: int
    successful_defuses: int
    opening_kills: int
    opening_deaths: int
    opening_kill_round_wins: int
    eco_rounds: int
    eco_wins: int
    force_rounds: int
    force_wins: int
    full_rounds: int
    full_wins: int
    win_rate: float
    trade_kill_rate: float
    plant_rate: float
    defuse_success_rate: float
    opening_conversion_rate: float
    eco_win_rate: float
    force_win_rate: float
    full_win_rate: float


@dataclass(frozen=True)
class SummaryTableFacts:
    gold_match_player_summary: tuple[MatchPlayerSummaryRow, ...]
    gold_match_team_summary: tuple[MatchTeamSummaryRow, ...]

    def to_table_records(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "gold_match_player_summary": [
                asdict(row) for row in self.gold_match_player_summary
            ],
            "gold_match_team_summary": [
                asdict(row) for row in self.gold_match_team_summary
            ],
        }


def generate_summary_tables(
    core_facts: CoreRoundFacts,
    *,
    event_facts: EventTableFacts | None = None,
    detail_facts: DetailRoundFacts | None = None,
) -> SummaryTableFacts:
    player_records = [asdict(row) for row in core_facts.gold_player_round_stats]
    team_records = [asdict(row) for row in core_facts.gold_team_round_stats]
    utility_records = (
        [asdict(row) for row in detail_facts.gold_utility_impact]
        if detail_facts is not None
        else []
    )
    trade_records = (
        [asdict(row) for row in event_facts.gold_trades] if event_facts is not None else []
    )
    objective_records = (
        [asdict(row) for row in event_facts.gold_objective_events]
        if event_facts is not None
        else []
    )
    economy_records = [asdict(row) for row in core_facts.gold_economy_round]

    return SummaryTableFacts(
        gold_match_player_summary=tuple(
            MatchPlayerSummaryRow(**row)
            for row in build_match_player_summary_records(
                player_records,
                utility_records=utility_records,
            )
        ),
        gold_match_team_summary=tuple(
            MatchTeamSummaryRow(**row)
            for row in build_match_team_summary_records(
                team_records,
                economy_records=economy_records,
                objective_records=objective_records,
                trade_records=trade_records,
            )
        ),
    )


def build_match_player_summary_records(
    player_rows: Iterable[Mapping[str, Any]],
    *,
    utility_records: Iterable[Mapping[str, Any]] = (),
) -> list[dict[str, Any]]:
    utility_by_player = _sum_by(
        utility_records,
        key_fields=("match_id", "match_map_id", "player_id"),
        sum_fields=(
            "grenades_thrown",
            "flash_assists",
            "grenade_damage",
            "total_utility_actions",
        ),
    )
    grouped: dict[tuple[Any, ...], list[Mapping[str, Any]]] = defaultdict(list)
    for row in player_rows:
        grouped[
            (
                row["match_id"],
                row["match_map_id"],
                row["player_id"],
            )
        ].append(row)

    summaries = []
    for key in sorted(grouped):
        rows = sorted(grouped[key], key=lambda row: int(row["round_num"]))
        first = rows[0]
        utility = utility_by_player.get(key, {})
        rounds_played = len(rows)
        rounds_won = _sum_bool(rows, "round_won")
        kills = _sum_int(rows, "kills")
        deaths = _sum_int(rows, "deaths")
        assists = _sum_int(rows, "assists")
        damage_dealt = _sum_int(rows, "damage_dealt")
        opening_kills = _sum_bool(rows, "opening_kill")
        opening_deaths = _sum_bool(rows, "opening_death")
        opening_duel_attempts = opening_kills + opening_deaths
        kast_rounds = _sum_bool(rows, "kast")
        survived_rounds = _sum_bool(rows, "survived")
        traded_rounds = _sum_bool(rows, "got_traded")
        multikill_rounds = sum(1 for row in rows if _as_int(row.get("kills")) >= 2)
        summaries.append(
            {
                "match_id": first["match_id"],
                "match_map_id": first["match_map_id"],
                "map_number": first["map_number"],
                "map_name": first["map_name"],
                "match_date": first["match_date"],
                "event_id": first["event_id"],
                "event_name": first["event_name"],
                "event_key": first["event_key"],
                "team_id": first["team_id"],
                "team_name": first["team_name"],
                "player_id": first["player_id"],
                "player_name": first["player_name"],
                "rounds_played": rounds_played,
                "rounds_won": rounds_won,
                "kills": kills,
                "deaths": deaths,
                "assists": assists,
                "damage_dealt": damage_dealt,
                "grenades_thrown": int(utility.get("grenades_thrown", 0)),
                "flash_assists": int(utility.get("flash_assists", 0)),
                "grenade_damage": int(utility.get("grenade_damage", 0)),
                "total_utility_actions": int(utility.get("total_utility_actions", 0)),
                "opening_kills": opening_kills,
                "opening_deaths": opening_deaths,
                "opening_duel_attempts": opening_duel_attempts,
                "kast_rounds": kast_rounds,
                "survived_rounds": survived_rounds,
                "traded_rounds": traded_rounds,
                "multikill_rounds": multikill_rounds,
                "adr": _ratio(damage_dealt, rounds_played, clamp=False),
                "kast_rate": _ratio(kast_rounds, rounds_played),
                "kdr_ratio": round(kills / max(deaths, 1), 6),
                "survival_rate": _ratio(survived_rounds, rounds_played),
                "traded_round_rate": _ratio(traded_rounds, rounds_played),
                "opening_duel_success_rate": _ratio(opening_kills, opening_duel_attempts),
                "multikill_round_rate": _ratio(multikill_rounds, rounds_played),
            }
        )
    return summaries


def build_match_team_summary_records(
    team_rows: Iterable[Mapping[str, Any]],
    *,
    economy_records: Iterable[Mapping[str, Any]] = (),
    objective_records: Iterable[Mapping[str, Any]] = (),
    trade_records: Iterable[Mapping[str, Any]] = (),
) -> list[dict[str, Any]]:
    team_rows_sorted = sorted(
        team_rows,
        key=lambda row: (
            row["match_id"],
            row["match_map_id"],
            row["team_id"],
            int(row["round_num"]),
        ),
    )
    stint_by_round = _team_side_stints(team_rows_sorted)

    economy_by_team_stint = _buy_type_stats(economy_records, stint_by_round)
    objective_by_team_stint = _objective_stats(objective_records, stint_by_round)
    trade_by_team_stint = _trade_stats(trade_records, stint_by_round)

    grouped: dict[tuple[Any, ...], list[Mapping[str, Any]]] = defaultdict(list)
    for row in team_rows_sorted:
        key = (
            row["match_id"],
            row["match_map_id"],
            row["team_id"],
            row["side_id"],
            stint_by_round[_team_round_key(row)],
        )
        grouped[key].append(row)

    summaries = []
    for key in sorted(grouped):
        rows = sorted(grouped[key], key=lambda row: int(row["round_num"]))
        first = rows[0]
        rounds_played = len(rows)
        rounds_won = _sum_bool(rows, "round_won")
        opening_kills = _sum_int(rows, "opening_kills")
        opening_kill_round_wins = sum(
            1
            for row in rows
            if _as_int(row.get("opening_kills")) > 0 and bool(row.get("round_won"))
        )
        economy = economy_by_team_stint.get(key, {})
        objective = objective_by_team_stint.get(key, {})
        trades = trade_by_team_stint.get(key, {})
        defuse_attempts = int(objective.get("defuse_attempts", 0))
        summaries.append(
            {
                "match_id": first["match_id"],
                "match_map_id": first["match_map_id"],
                "map_number": first["map_number"],
                "map_name": first["map_name"],
                "match_date": first["match_date"],
                "event_id": first["event_id"],
                "event_name": first["event_name"],
                "event_key": first["event_key"],
                "team_id": first["team_id"],
                "team_name": first["team_name"],
                "side_id": first["side_id"],
                "side_name": first["side_name"],
                "side_stint_number": key[-1],
                "first_round_num": int(rows[0]["round_num"]),
                "last_round_num": int(rows[-1]["round_num"]),
                "rounds_played": rounds_played,
                "rounds_won": rounds_won,
                "rounds_lost": rounds_played - rounds_won,
                "kills": _sum_int(rows, "kills"),
                "deaths": _sum_int(rows, "deaths"),
                "assists": _sum_int(rows, "assists"),
                "damage_dealt": _sum_int(rows, "damage_dealt"),
                "trade_kills": int(trades.get("trade_kills", 0)),
                "plants": int(objective.get("plants", 0)),
                "defuse_attempts": defuse_attempts,
                "successful_defuses": int(objective.get("successful_defuses", 0)),
                "opening_kills": opening_kills,
                "opening_deaths": _sum_int(rows, "opening_deaths"),
                "opening_kill_round_wins": opening_kill_round_wins,
                "eco_rounds": int(economy.get("eco_rounds", 0)),
                "eco_wins": int(economy.get("eco_wins", 0)),
                "force_rounds": int(economy.get("force_rounds", 0)),
                "force_wins": int(economy.get("force_wins", 0)),
                "full_rounds": int(economy.get("full_rounds", 0)),
                "full_wins": int(economy.get("full_wins", 0)),
                "win_rate": _ratio(rounds_won, rounds_played),
                "trade_kill_rate": _ratio(int(trades.get("trade_kills", 0)), rounds_played),
                "plant_rate": _ratio(int(objective.get("plants", 0)), rounds_played),
                "defuse_success_rate": _ratio(
                    int(objective.get("successful_defuses", 0)),
                    defuse_attempts,
                ),
                "opening_conversion_rate": _ratio(
                    opening_kill_round_wins,
                    opening_kills,
                ),
                "eco_win_rate": _ratio(
                    int(economy.get("eco_wins", 0)),
                    int(economy.get("eco_rounds", 0)),
                ),
                "force_win_rate": _ratio(
                    int(economy.get("force_wins", 0)),
                    int(economy.get("force_rounds", 0)),
                ),
                "full_win_rate": _ratio(
                    int(economy.get("full_wins", 0)),
                    int(economy.get("full_rounds", 0)),
                ),
            }
        )
    return summaries


def _team_side_stints(rows: Sequence[Mapping[str, Any]]) -> dict[tuple[Any, ...], int]:
    by_team: dict[tuple[Any, ...], list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        by_team[(row["match_id"], row["match_map_id"], row["team_id"])].append(row)

    stint_by_round = {}
    for team_key, team_rows in by_team.items():
        current_side = None
        stint_number = 0
        for row in sorted(team_rows, key=lambda item: int(item["round_num"])):
            side = row["side_id"]
            if side != current_side:
                stint_number += 1
                current_side = side
            stint_by_round[(*team_key, int(row["round_num"]))] = stint_number
    return stint_by_round


def _buy_type_stats(
    economy_records: Iterable[Mapping[str, Any]],
    stint_by_round: Mapping[tuple[Any, ...], int],
) -> dict[tuple[Any, ...], dict[str, int]]:
    stats: dict[tuple[Any, ...], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in economy_records:
        round_key = _team_round_key(row)
        if round_key not in stint_by_round:
            continue
        key = (
            row["match_id"],
            row["match_map_id"],
            row["team_id"],
            row["side_id"],
            stint_by_round[round_key],
        )
        buy_type = str(row.get("buy_type"))
        if buy_type in {"eco", "force", "full"}:
            stats[key][f"{buy_type}_rounds"] += 1
            if bool(row.get("round_won")):
                stats[key][f"{buy_type}_wins"] += 1
    return {key: dict(value) for key, value in stats.items()}


def _objective_stats(
    objective_records: Iterable[Mapping[str, Any]],
    stint_by_round: Mapping[tuple[Any, ...], int],
) -> dict[tuple[Any, ...], dict[str, int]]:
    stats: dict[tuple[Any, ...], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in objective_records:
        round_num = int(row["round_num"])
        if _as_int(row.get("successful_plants")) > 0:
            team_id = row.get("planting_team_id")
            if team_id is not None:
                round_key = (row["match_id"], row["match_map_id"], team_id, round_num)
                stint = stint_by_round.get(round_key)
                if stint is not None:
                    key = (row["match_id"], row["match_map_id"], team_id, 2, stint)
                    stats[key]["plants"] += _as_int(row.get("successful_plants"))
        if _as_int(row.get("defuse_attempts")) > 0 or _as_int(row.get("successful_defuses")) > 0:
            team_id = row.get("defusing_team_id")
            if team_id is not None:
                round_key = (row["match_id"], row["match_map_id"], team_id, round_num)
                stint = stint_by_round.get(round_key)
                if stint is not None:
                    key = (row["match_id"], row["match_map_id"], team_id, 3, stint)
                    stats[key]["defuse_attempts"] += _as_int(row.get("defuse_attempts"))
                    stats[key]["successful_defuses"] += _as_int(
                        row.get("successful_defuses")
                    )
    return {key: dict(value) for key, value in stats.items()}


def _trade_stats(
    trade_records: Iterable[Mapping[str, Any]],
    stint_by_round: Mapping[tuple[Any, ...], int],
) -> dict[tuple[Any, ...], dict[str, int]]:
    stats: dict[tuple[Any, ...], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in trade_records:
        team_id = row.get("trade_killer_team_id")
        if team_id is None:
            continue
        round_key = (row["match_id"], row["match_map_id"], team_id, int(row["round_num"]))
        stint = stint_by_round.get(round_key)
        if stint is None:
            continue
        side_id = 2 if row.get("trade_killer_side") == "T" else 3
        key = (row["match_id"], row["match_map_id"], team_id, side_id, stint)
        stats[key]["trade_kills"] += 1
    return {key: dict(value) for key, value in stats.items()}


def _sum_by(
    rows: Iterable[Mapping[str, Any]],
    *,
    key_fields: Sequence[str],
    sum_fields: Sequence[str],
) -> dict[tuple[Any, ...], dict[str, int]]:
    totals: dict[tuple[Any, ...], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in rows:
        key = tuple(row[field] for field in key_fields)
        for field in sum_fields:
            totals[key][field] += _as_int(row.get(field))
    return {key: dict(value) for key, value in totals.items()}


def _team_round_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return row["match_id"], row["match_map_id"], row["team_id"], int(row["round_num"])


def _sum_int(rows: Iterable[Mapping[str, Any]], field_name: str) -> int:
    return sum(_as_int(row.get(field_name)) for row in rows)


def _sum_bool(rows: Iterable[Mapping[str, Any]], field_name: str) -> int:
    return sum(1 for row in rows if bool(row.get(field_name)))


def _as_int(value: Any) -> int:
    if value is None:
        return 0
    return int(value)


def _ratio(numerator: int | float, denominator: int | float, *, clamp: bool = True) -> float:
    denominator = float(denominator)
    if denominator <= 0:
        return 0.0
    value = round(float(numerator) / denominator, 6)
    if not clamp:
        return value
    return max(0.0, min(1.0, value))
