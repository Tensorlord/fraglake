"""Team names for the maps whose demo carries none.

A demo recorded on a server without team names has a blank clan name on every row, silver rejects the map
(``blank_clan_identity``) and gold leaves it out, although the match metadata knows both teams and their lineups.
A date-window run fills the blank clan cells of the bronze tables it reads (``window_sources``). The lake is not
changed, and the raw rows, which the map kill signatures are computed from, stay readable.

A candidate map has a decided round (won by T or CT) with a blank team name; a named map with blank warmup rows is
not one. For each candidate:

1. its players are split into two groups by who shares a side within a round, which holds across side swaps;
2. each player is resolved to an HLTV team by the identity repository, which stores nothing about the map;
3. the map is filled only when there are two groups of at least five players (a non-player of the map, as
   ``non_player_detection`` defines it, such as a coach, is named with his group but not counted), each player is on
   his group's side in at least 90 % of his rounds, each group has at least three identified players who all belong to
   one team, and the two teams differ;
4. a group takes the name the demo itself has for it, where the map has one (names that stop mid-map are carried
   forward), else the match's team name; identity resolution must map that name to the group's team;
5. the side of each group is known in every round instance that has a blank cell filled by side (below).

A map that fails any of these stays blank, so it stays rejected. A blank cell of a player takes the name of the
player's group. A team cell, and a player cell whose steam id is none of the map's players (a rounded id), takes
the name of the group that holds its side in its round instance. A round number can be started more than once, with
the sides swapped (a restart, a restored round, warmup and knife rounds), so an instance is one start of a round
(round number and start tick). The player states of an instance are those of its round number from its start tick
to the next start of that number. A start without player states takes its sides from the rows that carry its
start tick.
"""

from __future__ import annotations

import contextlib
import functools
import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Set, Tuple, Union

import duckdb
import pyarrow as pa

from . import identity_resolution, non_player_detection, window_sources
from .config_loader import PipelineConfig
from .duckdb_partition_normalization import normalized_map_partition_projection_sql
from .team_stamping import SIDE_CT, SIDE_T

logger = logging.getLogger(__name__)

# The gate a map passes before it is filled.
MIN_PLAYERS_PER_GROUP = 5
MIN_SIDE_AGREEMENT = 0.9
MIN_IDENTIFIED_PLAYERS_PER_GROUP = 3

# Why a candidate map stays blank.
REFUSED_NO_PLAYER_STATES = "no_player_states"
REFUSED_NOT_TWO_GROUPS = "not_two_groups"
REFUSED_TOO_FEW_PLAYERS = "too_few_players"
REFUSED_PLAYER_CHANGES_SIDE = "player_changes_side"
REFUSED_IDENTITY_UNAVAILABLE = "identity_unavailable"
REFUSED_MATCH_TEAMS_UNKNOWN = "match_teams_unknown"
REFUSED_PLAYER_OF_OTHER_TEAM = "player_of_other_team"
REFUSED_TOO_FEW_IDENTIFIED = "too_few_identified_players"
REFUSED_BOTH_GROUPS_ONE_TEAM = "both_groups_one_team"
REFUSED_NAME_NOT_OF_TEAM = "name_not_of_team"
REFUSED_ROUND_SIDES_UNKNOWN = "round_sides_unknown"


@dataclass(frozen=True)
class _ClanCell:
    """A clan column of a bronze table: whose side it names and, on a player row, which player."""

    clan: str
    # The column that holds the side of the cell, or the side itself.
    side: Union[str, int]
    steam_id: Optional[str] = None


def _player_cell(role: str) -> _ClanCell:
    return _ClanCell(f"{role}_clan_name", f"{role}_team", f"{role}_steam_id")


_PLAYER_STATE_CELL = _ClanCell("clan_name", "team", "steam_id_64")
_TEAM_STATE_CELL = _ClanCell("clan_name", "team")

# The player state tables hold no start tick: a row belongs to the last start of its round at or before its tick.
_STATE_ENTITIES = ("player_states", "player_event_states")


def _side_tick(entity_name: str) -> str:
    """The column of a row that the tick of its side name is compared with."""
    if entity_name in _STATE_ENTITIES:
        return "tick"
    return "start_tick" if entity_name == "round_events" else "round_start_tick"


# Every clan column of the bronze tables that silver reads, by the entity that names the table.
BRONZE_CLAN_CELLS: Dict[str, Tuple[_ClanCell, ...]] = {
    "bomb_events": (_player_cell("player"),),
    "damage_events": (_player_cell("attacker"), _player_cell("victim")),
    "economy_events": (_player_cell("player"),),
    "flash_events": (_player_cell("flasher"), _player_cell("flashed")),
    "grenade_events": (_player_cell("thrower"),),
    "kill_events": (_player_cell("killer"), _player_cell("victim")),
    "weapon_fire_events": (_player_cell("shooter"),),
    "player_states": (_PLAYER_STATE_CELL,),
    "player_event_states": (_PLAYER_STATE_CELL,),
    "team_states": (_TEAM_STATE_CELL,),
    "team_event_states": (_TEAM_STATE_CELL,),
    "round_events": (_ClanCell("ct_clan_name", SIDE_CT), _ClanCell("t_clan_name", SIDE_T)),
}

_ROUND_COLUMNS = frozenset({"match_id", "map_partition", "winner_team", "ct_clan_name", "t_clan_name"})
_PLAYER_COLUMNS = frozenset(
    {"match_id", "map_partition", "round_num", "tick", "steam_id_64", "team", "player_name", "clan_name"}
)
_STATE_COLUMNS = frozenset({"match_id", "map_partition", "round_num", "tick", "team", "steam_id_64", "clan_name"})
_CANDIDATES_TABLE = "_demo_team_name_candidates"
_INSTANCES_TABLE = "_demo_team_name_instances"

MapKey = Tuple[int, int]
# One start of a round: (round number, start tick).
Instance = Tuple[int, int]


@dataclass
class _Player:
    # round -> rows per side
    rows: Dict[int, Counter] = field(default_factory=dict)
    # round instance -> rows per side
    instance_rows: Dict[Instance, Counter] = field(default_factory=dict)
    aliases: Set[str] = field(default_factory=set)
    # the demo's own clan names on the player's rows
    clan_names: Counter = field(default_factory=Counter)

    def sides(self) -> Dict[int, int]:
        """The side of each round the player is in: the one most of his rows of that round name."""
        return {round_num: _most_common(sides) for round_num, sides in self.rows.items()}


@dataclass
class _StartRows:
    """What the rows that carry a round instance's start tick hold."""

    # the steam ids of the blank cells to fill that the rejection counts, None for a team cell
    blank_ids: Set[Optional[int]] = field(default_factory=set)
    # (steam id, side) of the player rows
    sides: Set[Tuple[int, int]] = field(default_factory=set)


@dataclass(frozen=True)
class _SideGroups:
    players: Tuple[Tuple[int, ...], Tuple[int, ...]]
    # player -> share of his rounds in which he is on his group's side
    agreement: Mapping[int, float]


@dataclass(frozen=True)
class _NamedMap:
    groups: _SideGroups
    names: Tuple[str, str]
    # round instance -> the side of the first group, None where the instance does not tell it
    first_side: Mapping[Instance, Optional[int]]


def _most_common(counts: Counter) -> Any:
    """The key with the highest count, the lowest key among equals."""
    return max(sorted(counts), key=counts.__getitem__)


def _other_side(side: int) -> int:
    return SIDE_T + SIDE_CT - side


def _split_by_side(players: Mapping[int, _Player]) -> _SideGroups:
    """Two groups of players who share a side within a round; no schedule of side swaps is needed."""
    sides = {steam_id: player.sides() for steam_id, player in players.items()}
    group_of: Dict[int, int] = {}
    # The players of the most rounds first: each next one joins the group he agrees with over all placed players.
    for steam_id in sorted(sides, key=lambda s: (-len(sides[s]), s)):
        score = 0
        for other, other_group in group_of.items():
            direction = 1 if other_group == 0 else -1
            for round_num, side in sides[steam_id].items():
                other_side = sides[other].get(round_num)
                if other_side is not None:
                    score += direction if side == other_side else -direction
        group_of[steam_id] = 0 if score >= 0 else 1

    votes: Dict[int, Counter] = {}
    for steam_id, rounds in sides.items():
        for round_num, side in rounds.items():
            votes.setdefault(round_num, Counter())[side if group_of[steam_id] == 0 else _other_side(side)] += 1
    first_side = {round_num: _most_common(vote) for round_num, vote in votes.items()}

    agreement = {
        steam_id: sum(
            side == (first_side[round_num] if group_of[steam_id] == 0 else _other_side(first_side[round_num]))
            for round_num, side in rounds.items()
        )
        / len(rounds)
        for steam_id, rounds in sides.items()
    }
    first, second = (tuple(sorted(s for s, g in group_of.items() if g == group)) for group in (0, 1))
    return _SideGroups((first, second), agreement)


def _instance_sides(
    players: Mapping[int, _Player], groups: _SideGroups, instances: Mapping[Instance, _StartRows]
) -> Optional[Dict[Instance, Optional[int]]]:
    """The side of the first group in each round instance; None when an instance that must tell it does not.

    An instance tells it when at least ``MIN_SIDE_AGREEMENT`` of its players agree, read from its player states,
    or, when it has none, from the rows that carry its start tick (a start before the first round, say). It must
    when it has a blank cell that only its side can fill and that the rejection counts: a team cell, or a player
    cell with a steam id that is none of the map's players.
    """
    group_of = {steam_id: group for group, members in enumerate(groups.players) for steam_id in members}
    votes: Dict[Instance, Counter] = {instance: Counter() for instance in instances}
    for steam_id, group in group_of.items():
        for instance, sides in players[steam_id].instance_rows.items():
            side = _most_common(sides)
            votes[instance][side if group == 0 else _other_side(side)] += 1
    first_side: Dict[Instance, Optional[int]] = {}
    for instance, vote in votes.items():
        rows = instances[instance]
        if not vote:
            vote.update(
                side if group_of[steam_id] == 0 else _other_side(side)
                for steam_id, side in rows.sides
                if steam_id in group_of
            )
        if vote and max(vote.values()) / sum(vote.values()) >= MIN_SIDE_AGREEMENT:
            first_side[instance] = _most_common(vote)
        elif any(steam_id not in group_of for steam_id in rows.blank_ids):
            return None
        else:
            first_side[instance] = None
    return first_side


def _group_refusal(groups: _SideGroups, non_players: Set[int]) -> Optional[str]:
    if not all(groups.players):
        return REFUSED_NOT_TWO_GROUPS
    if min(len(set(group) - non_players) for group in groups.players) < MIN_PLAYERS_PER_GROUP:
        return REFUSED_TOO_FEW_PLAYERS
    if min(groups.agreement.values()) < MIN_SIDE_AGREEMENT:
        return REFUSED_PLAYER_CHANGES_SIDE
    return None


def _team_refusal(groups: _SideGroups, context: Any, result: Any) -> Tuple[Optional[str], Tuple[int, ...]]:
    """Why the players' teams do not name the two groups, or ``(None, (team of group 0, team of group 1))``."""
    expected = {team.hltv_team_id for team in context.expected_teams}
    if len(expected) != 2:
        return REFUSED_MATCH_TEAMS_UNKNOWN, ()
    team_of = {
        int(player.steam_id_64): player.hltv_team_id
        for player in result.player_resolutions
        if player.hltv_team_id in expected
    }
    identified = [[team_of[s] for s in group if s in team_of] for group in groups.players]
    if any(len(set(teams)) > 1 for teams in identified):
        return REFUSED_PLAYER_OF_OTHER_TEAM, ()
    if min(len(teams) for teams in identified) < MIN_IDENTIFIED_PLAYERS_PER_GROUP:
        return REFUSED_TOO_FEW_IDENTIFIED, ()
    teams = (identified[0][0], identified[1][0])
    if teams[0] == teams[1]:
        return REFUSED_BOTH_GROUPS_ONE_TEAM, ()
    return None, teams


def _demo_name(players: Mapping[int, _Player], group: Sequence[int]) -> Optional[str]:
    names: Counter = Counter()
    for steam_id in group:
        names.update(players[steam_id].clan_names)
    return _most_common(names) if names else None


def _observed(api: Any, players: Mapping[int, _Player], clan_of: Mapping[int, str]) -> Tuple[Any, ...]:
    return tuple(
        api.ObservedPlayer(
            steam_id_64=str(steam_id),
            aliases=tuple(sorted(player.aliases)),
            clan_names=(clan_of[steam_id],) if steam_id in clan_of else (),
        )
        for steam_id, player in sorted(players.items())
    )


def _name_maps(
    api: Any,
    repository: Any,
    maps: Mapping[MapKey, Tuple[Mapping[int, _Player], _SideGroups]],
    map_names: Mapping[MapKey, str],
) -> Tuple[Dict[MapKey, Tuple[str, str]], Dict[MapKey, str]]:
    """The team names of the maps that pass the identity part of the gate, and why the others do not."""
    keys = sorted(maps)
    contexts = repository.load_match_contexts(keys, map_names=dict(map_names))
    results = repository.resolve_many(
        {key: (contexts[key], _observed(api, maps[key][0], {}), ()) for key in keys}
    )

    refused: Dict[MapKey, str] = {}
    proposed: Dict[MapKey, Tuple[Tuple[str, str], Tuple[int, ...]]] = {}
    requests = {}
    for key in keys:
        players, groups = maps[key]
        reason, teams = _team_refusal(groups, contexts[key], results[key])
        if reason is not None:
            refused[key] = reason
            continue
        team_names = {team.hltv_team_id: team.canonical_name for team in contexts[key].expected_teams}
        first, second = (
            _demo_name(players, group) or team_names[team] for group, team in zip(groups.players, teams)
        )
        proposed[key] = ((first, second), teams)
        clan_of = {s: name for group, name in zip(groups.players, (first, second)) for s in group}
        requests[key] = (
            contexts[key],
            _observed(api, players, clan_of),
            tuple(api.ObservedTeam(raw_name=name) for name in dict.fromkeys((first, second))),
        )

    # What identity resolution will make of the filled rows: each name must come out as its group's team.
    checks = repository.resolve_many(requests) if requests else {}
    named: Dict[MapKey, Tuple[str, str]] = {}
    for key, (names, teams) in proposed.items():
        resolved = {team.raw_name: team.hltv_team_id for team in checks[key].team_resolutions}
        if all(resolved.get(name) == team for name, team in zip(names, teams)):
            named[key] = names
        else:
            refused[key] = REFUSED_NAME_NOT_OF_TEAM
    return named, refused


def _candidate_maps(con: duckdb.DuckDBPyConnection, rounds: str) -> List[MapKey]:
    """The maps with a decided round that lacks a team name."""
    rows = con.execute(
        f"""
        SELECT DISTINCT CAST(match_id AS BIGINT), {normalized_map_partition_projection_sql()}
        FROM {rounds}
        WHERE match_id IS NOT NULL
          AND map_partition IS NOT NULL
          AND TRY_CAST(winner_team AS BIGINT) IN ({SIDE_T}, {SIDE_CT})
          AND (COALESCE(trim(ct_clan_name), '') = '' OR COALESCE(trim(t_clan_name), '') = '')
        ORDER BY 1, 2
        """
    ).fetchall()
    return [(int(match_id), int(map_partition)) for match_id, map_partition in rows]


@contextlib.contextmanager
def _candidates(con: duckdb.DuckDBPyConnection, keys: Sequence[MapKey]) -> Iterator[str]:
    """A relation of the maps ``keys`` (``match_id``, ``map_partition``)."""
    con.register(
        _CANDIDATES_TABLE,
        pa.table(
            {
                "match_id": pa.array([match_id for match_id, _ in keys], pa.int64()),
                "map_partition": pa.array([map_partition for _, map_partition in keys], pa.int64()),
            }
        ),
    )
    try:
        yield _CANDIDATES_TABLE
    finally:
        con.unregister(_CANDIDATES_TABLE)


def _of_candidates_sql(relation: str, candidates: str, columns: str) -> str:
    """``columns`` of the rows of the candidate maps in a bronze relation, ``map_partition`` normalised."""
    return (
        f"(SELECT CAST(match_id AS BIGINT) AS match_id, {normalized_map_partition_projection_sql()}, {columns} "
        f"FROM {relation} WHERE match_id IN (SELECT match_id FROM {candidates})) AS of_matches "
        f"SEMI JOIN {candidates} USING (match_id, map_partition)"
    )


def _entry_with(
    sources: window_sources.WindowSources, config: PipelineConfig, entity_name: str, columns: Set[str]
) -> Optional[str]:
    """The raw relation of a bronze table of the run that has ``columns``, else None."""
    path = _bronze_path(config, entity_name)
    entry = sources.entry(path)
    if entry is None or not columns <= set(entry.columns):
        return None
    return sources.relation(path, raw=True)


def _read_instances(
    con: duckdb.DuckDBPyConnection,
    sources: window_sources.WindowSources,
    config: PipelineConfig,
    candidates: str,
) -> Dict[MapKey, Dict[Instance, _StartRows]]:
    """Every round instance a row to fill by its side can belong to, from all the tables that hold such rows."""
    selects = []
    for entity_name, cells in BRONZE_CLAN_CELLS.items():
        if entity_name in _STATE_ENTITIES:
            continue
        start = _side_tick(entity_name)
        relation = _entry_with(sources, config, entity_name, {"match_id", "map_partition", "round_num", start})
        if relation is None:
            continue
        present = set(sources.entry(_bronze_path(config, entity_name)).columns)
        for cell in cells:
            blank, side, steam_id, counted = "FALSE", "NULL", "NULL", "TRUE"
            if cell.clan in present and (not isinstance(cell.side, str) or cell.side in present):
                blank = f"COALESCE(trim({cell.clan}), '') = ''"
                side = f"TRY_CAST({cell.side} AS BIGINT)"
                if cell.steam_id in present:
                    steam_id = f"TRY_CAST({cell.steam_id} AS BIGINT)"
                    counted = "steam_id IS NOT NULL"  # the rejection passes over a row of no player
            rows = _of_candidates_sql(
                relation,
                candidates,
                f"CAST(round_num AS BIGINT) AS round_num, CAST({start} AS BIGINT) AS start_tick, "
                f"{blank} AS blank, {side} AS side, {steam_id} AS steam_id",
            )
            selects.append(
                "SELECT match_id, map_partition, round_num, start_tick, to_fill, "
                "CASE WHEN to_fill THEN steam_id END AS blank_id, steam_id AS player, side FROM ("
                f"SELECT *, blank AND COALESCE(side IN ({SIDE_T}, {SIDE_CT}), FALSE) AND {counted} AS to_fill "
                f"FROM {rows}) "
                "AS cells WHERE round_num >= 1 AND start_tick IS NOT NULL"
            )
    instances: Dict[MapKey, Dict[Instance, _StartRows]] = {}
    for match_id, map_partition, round_num, start_tick, to_fill, blank_id, player, side in con.execute(
        " UNION ".join(selects) + " ORDER BY ALL"
    ).fetchall():
        of_map = instances.setdefault((match_id, map_partition), {})
        rows = of_map.setdefault((round_num, start_tick), _StartRows())
        if to_fill:
            rows.blank_ids.add(blank_id)
        if player is not None and side in (SIDE_T, SIDE_CT):
            rows.sides.add((player, side))
    return instances


def _non_players(
    con: duckdb.DuckDBPyConnection,
    sources: window_sources.WindowSources,
    config: PipelineConfig,
    candidates: str,
) -> Set[Tuple[int, int, int]]:
    """``(match, map, steam id)`` of the non-players of the candidate maps, as ``non_player_detection`` defines
    them; none when the run lacks a table the definition reads."""
    boundary = _entry_with(
        sources, config, "player_event_states", set(non_player_detection.BOUNDARY_ROW_COLUMNS)
    )
    kills = _entry_with(sources, config, "kill_events", set(non_player_detection.KILL_ROW_COLUMNS))
    if boundary is None or kills is None:
        return set()
    events = ", ".join(f"'{event}'" for event in non_player_detection.BOUNDARY_EVENT_TYPES)
    boundary_rows = _of_candidates_sql(boundary, candidates, "round_num, event_type, tick, steam_id_64, team, position")
    kill_rows = _of_candidates_sql(kills, candidates, "killer_steam_id, weapon_type")
    sql = non_player_detection.non_player_ids_sql(
        f"(SELECT * FROM {boundary_rows} WHERE event_type IN ({events}))", f"(SELECT * FROM {kill_rows})"
    )
    return {(match_id, map_partition, steam_id) for match_id, map_partition, steam_id in con.execute(sql).fetchall()}


def _read_players(
    con: duckdb.DuckDBPyConnection,
    states: str,
    candidates: str,
    instances: Mapping[MapKey, Mapping[Instance, _StartRows]],
) -> Dict[MapKey, Dict[int, _Player]]:
    """The players of the candidate maps with their rows per round, round instance and side."""
    starts = [(key, instance) for key, of_map in instances.items() for instance in of_map]
    con.register(
        _INSTANCES_TABLE,
        pa.table(
            {
                name: pa.array(values, pa.int64())
                for name, values in (
                    ("match_id", [key[0] for key, _ in starts]),
                    ("map_partition", [key[1] for key, _ in starts]),
                    ("round_num", [instance[0] for _, instance in starts]),
                    ("start_tick", [instance[1] for _, instance in starts]),
                )
            }
        ),
    )
    rows = con.execute(
        f"""
        WITH states AS (
            SELECT match_id, map_partition, steam_id, round_num, tick, side, player_name, clan_name
            FROM {_of_candidates_sql(
                states,
                candidates,
                "CAST(steam_id_64 AS BIGINT) AS steam_id, CAST(round_num AS BIGINT) AS round_num, "
                "CAST(tick AS BIGINT) AS tick, CAST(team AS BIGINT) AS side, player_name, "
                "trim(clan_name) AS clan_name",
            )}
            WHERE side IN ({SIDE_T}, {SIDE_CT}) AND round_num >= 1 AND steam_id > 0
        )
        SELECT s.match_id, s.map_partition, s.steam_id, s.round_num, i.start_tick, s.side, s.player_name,
               s.clan_name, COUNT(*)
        FROM states AS s
        ASOF LEFT JOIN {_INSTANCES_TABLE} AS i
          ON s.match_id = i.match_id AND s.map_partition = i.map_partition AND s.round_num = i.round_num
         AND s.tick >= i.start_tick
        GROUP BY ALL
        ORDER BY ALL
        """
    ).fetchall()
    con.unregister(_INSTANCES_TABLE)

    maps: Dict[MapKey, Dict[int, _Player]] = {}
    for match_id, map_partition, steam_id, round_num, start_tick, side, player_name, clan_name, count in rows:
        player = maps.setdefault((match_id, map_partition), {}).setdefault(steam_id, _Player())
        player.rows.setdefault(round_num, Counter())[side] += count
        if start_tick is not None:
            player.instance_rows.setdefault((round_num, start_tick), Counter())[side] += count
        if player_name:
            player.aliases.add(player_name)
        if clan_name:
            player.clan_names[clan_name] += count
    return maps


def _filled_select_sql(
    cells: Sequence[_ClanCell],
    side_tick: str,
    player_names: str,
    side_names: str,
    relation: str,
    columns: Sequence[str],
) -> Optional[str]:
    """SELECT of ``relation`` with the blank clan cells of the named maps filled; None when it has none to fill."""
    present = set(columns)
    if not {"match_id", "map_partition"} <= present:
        return None
    by_instance = {"round_num", side_tick} <= present

    def same_map(alias: str) -> str:
        return (
            f"{alias}.match_id = src.match_id AND {alias}.map_partition = "
            "CASE WHEN src.map_partition = 0 THEN 1 ELSE src.map_partition END"
        )

    replaces: List[str] = []
    joins: List[str] = []
    for index, cell in enumerate(cells):
        if cell.clan not in present or (isinstance(cell.side, str) and cell.side not in present):
            continue
        side = f"TRY_CAST(src.{cell.side} AS BIGINT)" if isinstance(cell.side, str) else str(cell.side)
        names: List[str] = []
        if cell.steam_id in present:
            joins.append(
                f"LEFT JOIN {player_names} AS p{index} ON {same_map(f'p{index}')} "
                f"AND p{index}.steam_id = TRY_CAST(src.{cell.steam_id} AS BIGINT)"
            )
            names.append(f"p{index}.name")
        if by_instance:
            # The side in the row's round instance decides a team cell, and a player cell without a matching id.
            joins.append(
                f"LEFT JOIN {side_names} AS s{index} ON {same_map(f's{index}')} "
                f"AND s{index}.round_num = src.round_num AND s{index}.tick = src.{side_tick} "
                f"AND s{index}.side = {side}"
            )
            names.append(f"s{index}.name")
        if names:
            replaces.append(
                f"CASE WHEN COALESCE(trim(src.{cell.clan}), '') = '' "
                f"THEN COALESCE({', '.join(names)}, src.{cell.clan}) ELSE src.{cell.clan} END AS {cell.clan}"
            )
    if not replaces:
        return None
    return f"SELECT src.* REPLACE ({', '.join(replaces)}) FROM {relation} AS src {' '.join(joins)}"


def _bronze_path(config: PipelineConfig, entity_name: str) -> str:
    return config.get_bronze_table_path(entity_name).replace("s3a://", "s3://")


def _name_table(
    sources: window_sources.WindowSources, name: str, rows: Sequence[Tuple[Any, ...]], *number_columns: str
) -> str:
    """A table of the run holding ``rows``: the numbers of ``number_columns`` and a team name."""
    fields = [(column, pa.int64()) for column in number_columns] + [("name", pa.string())]
    return sources.create_table(
        name,
        pa.table(
            [pa.array([row[i] for row in rows], type=kind) for i, (_, kind) in enumerate(fields)],
            schema=pa.schema(fields),
        ),
    )


def _state_side_rows(
    con: duckdb.DuckDBPyConnection,
    sources: window_sources.WindowSources,
    config: PipelineConfig,
    player_names: str,
    side_names: str,
) -> List[Tuple[Any, ...]]:
    """``(match, map, round, tick, side, name)`` for the player state rows to fill whose steam id is none of their
    map's players."""
    selects = []
    for entity_name in _STATE_ENTITIES:
        relation = _entry_with(sources, config, entity_name, set(_STATE_COLUMNS))
        if relation is None:
            continue
        rows = _of_candidates_sql(
            relation,
            player_names,
            "CAST(round_num AS BIGINT) AS round_num, CAST(tick AS BIGINT) AS tick, TRY_CAST(team AS BIGINT) AS side, "
            "TRY_CAST(steam_id_64 AS BIGINT) AS steam_id, COALESCE(trim(clan_name), '') = '' AS blank",
        )
        selects.append(
            f"SELECT match_id, map_partition, round_num, tick, side FROM (SELECT * FROM {rows}) AS states "
            f"ANTI JOIN {player_names} USING (match_id, map_partition, steam_id) "
            f"WHERE blank AND side IN ({SIDE_T}, {SIDE_CT}) AND round_num >= 1"
        )
    if not selects:
        return []
    return con.execute(
        f"SELECT b.match_id, b.map_partition, b.round_num, b.tick, b.side, s.name "
        f"FROM ({' UNION '.join(selects)}) AS b ASOF JOIN {side_names} AS s "
        "ON s.match_id = b.match_id AND s.map_partition = b.map_partition AND s.round_num = b.round_num "
        "AND s.side = b.side AND b.tick >= s.tick"
    ).fetchall()


def _fill(
    con: duckdb.DuckDBPyConnection,
    sources: window_sources.WindowSources,
    config: PipelineConfig,
    named: Mapping[MapKey, _NamedMap],
) -> None:
    """Serve the bronze tables of the run with the names of the maps ``named``."""
    player_rows = [
        (match_id, map_partition, steam_id, name)
        for (match_id, map_partition), named_map in named.items()
        for group, name in zip(named_map.groups.players, named_map.names)
        for steam_id in group
    ]
    # Every instance, so that no row is placed into an earlier one; no name where the sides are unknown.
    side_rows = [
        (match_id, map_partition, round_num, start_tick, side,
         None if first_side is None else named_map.names[0 if side == first_side else 1])
        for (match_id, map_partition), named_map in named.items()
        for (round_num, start_tick), first_side in named_map.first_side.items()
        for side in (SIDE_T, SIDE_CT)
    ]
    side_columns = ("match_id", "map_partition", "round_num", "tick", "side")
    player_names = _name_table(
        sources, "demo_team_player_names", player_rows, "match_id", "map_partition", "steam_id"
    )
    side_names = _name_table(sources, "demo_team_side_names", side_rows, *side_columns)
    state_side_names = _name_table(
        sources,
        "demo_team_state_side_names",
        _state_side_rows(con, sources, config, player_names, side_names),
        *side_columns,
    )
    for entity_name, cells in BRONZE_CLAN_CELLS.items():
        sources.overlay(
            _bronze_path(config, entity_name),
            functools.partial(
                _filled_select_sql,
                cells,
                _side_tick(entity_name),
                player_names,
                state_side_names if entity_name in _STATE_ENTITIES else side_names,
            ),
        )


def fill_demo_team_names(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    *,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
) -> Dict[str, Any]:
    """Fill the team names of the window's maps whose demo has none; returns what was filled and refused.

    Called in a window run before the first reader of the window sources. A window without a candidate map costs
    one scan of its round rows. A failure of the identity repository fails the run when identity resolution has to
    succeed (``identity_must_succeed``), else it leaves the maps blank.
    """
    sources = window_sources.active_sources(con, match_date_start, match_date_end)
    if sources is None:
        return {"skipped": True, "reason": "no_window_sources"}
    rounds = _entry_with(sources, config, "round_events", set(_ROUND_COLUMNS))
    if rounds is None:
        return {"skipped": True, "reason": "round_events_unavailable"}
    keys = _candidate_maps(con, rounds)
    if not keys:
        return {"candidate_maps": 0, "filled": [], "refused": []}

    players: Dict[MapKey, Dict[int, _Player]] = {}
    instances: Dict[MapKey, Dict[Instance, _StartRows]] = {}
    non_players: Dict[MapKey, Set[int]] = {}
    states = _entry_with(sources, config, "player_states", set(_PLAYER_COLUMNS))
    if states is not None:
        with _candidates(con, keys) as candidates:
            instances = _read_instances(con, sources, config, candidates)
            players = _read_players(con, states, candidates, instances)
            for match_id, map_partition, steam_id in _non_players(con, sources, config, candidates):
                non_players.setdefault((match_id, map_partition), set()).add(steam_id)

    refused: Dict[MapKey, str] = {}
    grouped: Dict[MapKey, Tuple[Mapping[int, _Player], _SideGroups]] = {}
    first_sides: Dict[MapKey, Mapping[Instance, Optional[int]]] = {}
    for key in keys:
        if not players.get(key):
            refused[key] = REFUSED_NO_PLAYER_STATES
            continue
        groups = _split_by_side(players[key])
        reason = _group_refusal(groups, non_players.get(key, set()))
        first_side = None if reason else _instance_sides(players[key], groups, instances.get(key, {}))
        if reason is None and first_side is None:
            reason = REFUSED_ROUND_SIDES_UNKNOWN
        if reason is not None:
            refused[key] = reason
        else:
            grouped[key] = (players[key], groups)
            first_sides[key] = first_side

    named: Dict[MapKey, _NamedMap] = {}
    if grouped:
        try:
            # Built as the identity step builds it: this step runs first, so on a new identity database it is the
            # one that needs the schema. Only the reading methods are called.
            repository, repository_stats = identity_resolution.build_identity_repository(config)
            if repository is None:
                logger.warning(
                    "Demo team names: no identity repository (%s)", repository_stats.get("reason", "unavailable")
                )
                refused.update(dict.fromkeys(grouped, REFUSED_IDENTITY_UNAVAILABLE))
            else:
                map_names = identity_resolution.collect_map_names(
                    con,
                    {
                        "round_events": "(SELECT match_id, "
                        f"{normalized_map_partition_projection_sql()}, map_name FROM {rounds}) AS named_rounds"
                    },
                    sorted(grouped),
                )
                names, refused_by_identity = _name_maps(
                    identity_resolution.import_shared_identity_api(config), repository, grouped, map_names
                )
                refused.update(refused_by_identity)
                named = {key: _NamedMap(grouped[key][1], names[key], first_sides[key]) for key in names}
        except Exception as exc:
            if identity_resolution.identity_must_succeed(config.identity_resolution):
                raise RuntimeError(f"demo_team_names_failed:{exc}") from exc
            logger.warning("Demo team names: identity resolution failed: %s", exc)
            refused.update(dict.fromkeys(grouped, REFUSED_IDENTITY_UNAVAILABLE))

    if named:
        _fill(con, sources, config, named)

    logger.info(
        "Demo team names: %d map(s) without team names, %d filled, %d refused",
        len(keys),
        len(named),
        len(refused),
    )
    for (match_id, map_partition), reason in sorted(refused.items()):
        logger.warning("Demo team names: match %s map %s stays blank: %s", match_id, map_partition, reason)
    return {
        "candidate_maps": len(keys),
        "filled": [
            {"match_id": match_id, "map_partition": map_partition, "team_names": list(named_map.names)}
            for (match_id, map_partition), named_map in sorted(named.items())
        ],
        "refused": [
            {"match_id": match_id, "map_partition": map_partition, "reason": reason}
            for (match_id, map_partition), reason in sorted(refused.items())
        ],
    }
