"""Expected-roster selection for one map of a match.

Pure functions, no database access. The context loader fetches the HLTV map
scoreboards of a match (every map), the HLTV scoreboard of the whole match and,
only for the teams that still lack players, the bridge roster as of the match
date; this module decides which rows describe the demo map and builds the
expected players.

Selection order for a team on a map:

1. players that HLTV lists for the demo map, found by map name (the order is
   only a tie-breaker, so a match with a missing map does not shift rosters);
2. players the same team fielded on the other maps of the match (the rows of
   the other maps), when the map roster has fewer than five of them;
3. players the same team fielded in the match according to the HLTV scoreboard
   of the whole match (player match performances), when the team still has
   fewer than five players; HLTV publishes per-map scoreboards only for matches
   from 2026-02-21, an earlier match has this scoreboard and nothing else;
4. the bridge roster as of the match date (benched players excluded), when the
   team still has fewer than five players.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from ..models import ExpectedPlayer, ExpectedTeam
from ._common import (
    MAP_PERFORMANCE_COMPLETE_PLAYER_COUNT,
    MAP_PERFORMANCE_COMPLETE_TEAM_COUNT,
    ROSTER_SOURCE_BRIDGE,
    ROSTER_SOURCE_COMPLETED,
    ROSTER_SOURCE_MAP_PERFORMANCE,
    ROSTER_SOURCE_MATCH_PERFORMANCE,
    ROSTER_SOURCE_MATCH_SCOREBOARD,
    ROSTER_SOURCE_NONE,
    _coerce_optional_int,
)

PLAYERS_PER_TEAM = 5

MATCHED_BY_NAME = "name"
MATCHED_BY_NAME_AND_ORDER = "name_and_order"
MATCHED_BY_ORDER = "order"
MATCHED_BY_NONE = "none"

REASON_MISSING_MATCH_KEY = "missing_match_key"
REASON_MISSING_MAP_PARTITION = "missing_map_partition"
REASON_MISSING_MAP_ROSTER = "missing_map_performance_roster"
REASON_MAP_NAME_NOT_IN_MATCH = "map_name_not_in_match_performances"
REASON_INCOMPLETE_MAP_ROSTER = "incomplete_map_performance_roster"

_MAP_NAME_PREFIXES = ("de_", "cs_", "ar_")


def normalize_map_name(value: Any) -> str | None:
    """Return a comparable map name ('de_Dust2' and 'Dust 2' both give 'dust2')."""

    if value is None:
        return None
    text = str(value).strip().lower()
    for prefix in _MAP_NAME_PREFIXES:
        if text.startswith(prefix):
            text = text[len(prefix) :]
            break
    text = re.sub(r"[^a-z0-9]", "", text)
    return text or None


@dataclass(frozen=True)
class MapRosterSelection:
    """The player-performance rows that describe the demo map."""

    rows: tuple[dict[str, Any], ...]
    requested_map_order: int | None
    requested_map_name: str | None
    selected_map_order: int | None
    selected_map_name: str | None
    matched_by: str
    reason: str | None

    @property
    def distinct_players(self) -> int:
        return len(_distinct_ids(self.rows, "player_hltv_id"))

    @property
    def distinct_teams(self) -> int:
        return len(_distinct_ids(self.rows, "team_hltv_id"))

    @property
    def is_complete(self) -> bool:
        return (
            self.distinct_players == MAP_PERFORMANCE_COMPLETE_PLAYER_COUNT
            and self.distinct_teams == MAP_PERFORMANCE_COMPLETE_TEAM_COUNT
        )

    def evidence(self) -> dict[str, Any]:
        return {
            "source": ROSTER_SOURCE_MAP_PERFORMANCE,
            "map_order": self.selected_map_order,
            "requested_map_order": self.requested_map_order,
            "requested_map_name": self.requested_map_name,
            "selected_map_name": self.selected_map_name,
            "matched_by": self.matched_by,
            "rows": len(self.rows),
            "distinct_players": self.distinct_players,
            "distinct_teams": self.distinct_teams,
            "is_complete": self.is_complete,
        }


@dataclass(frozen=True)
class RosterAssembly:
    players: tuple[ExpectedPlayer, ...]
    source: str
    completion: Mapping[int, Mapping[str, int]]


def select_map_roster(
    match_rows: Sequence[Mapping[str, Any]],
    map_order: int | None,
    map_name: Any = None,
) -> MapRosterSelection:
    """Pick the rows of the demo map out of every map row of the match.

    The map name decides. When the demo name is unknown the map order is used,
    as before. A name that no HLTV map of the match carries selects nothing
    rather than whatever map happens to sit at the same position.
    """

    wanted_name = normalize_map_name(map_name)
    rows_by_order: dict[int, list[dict[str, Any]]] = {}
    for row in match_rows:
        order = _coerce_optional_int(row.get("map_order"))
        if order is None:
            continue
        rows_by_order.setdefault(order, []).append(dict(row))
    names_by_order = {
        order: next(
            (
                name
                for name in (normalize_map_name(r.get("map_name")) for r in rows)
                if name
            ),
            None,
        )
        for order, rows in rows_by_order.items()
    }

    def selection(order: int | None, matched_by: str, reason: str | None):
        rows = tuple(rows_by_order.get(order, ())) if order is not None else ()
        return MapRosterSelection(
            rows=rows,
            requested_map_order=map_order,
            requested_map_name=wanted_name,
            selected_map_order=order if rows else None,
            selected_map_name=names_by_order.get(order) if rows else None,
            matched_by=matched_by if rows else MATCHED_BY_NONE,
            reason=None if rows else reason,
        )

    if wanted_name is None:
        if map_order in rows_by_order:
            return selection(map_order, MATCHED_BY_ORDER, None)
        return selection(None, MATCHED_BY_NONE, REASON_MISSING_MAP_ROSTER)

    named = sorted(o for o, name in names_by_order.items() if name == wanted_name)
    if len(named) == 1:
        order = named[0]
        by = MATCHED_BY_NAME_AND_ORDER if order == map_order else MATCHED_BY_NAME
        return selection(order, by, None)
    if len(named) > 1:
        if map_order in named:
            return selection(map_order, MATCHED_BY_NAME_AND_ORDER, None)
        anchor = map_order if map_order is not None else named[0]
        return selection(
            min(named, key=lambda o: (abs(o - anchor), o)),
            MATCHED_BY_NAME,
            None,
        )
    # No HLTV map of this match has the demo's name. A map at the requested
    # position without any name is accepted, a differently named one is not.
    if map_order in rows_by_order and names_by_order.get(map_order) is None:
        return selection(map_order, MATCHED_BY_ORDER, None)
    reason = REASON_MAP_NAME_NOT_IN_MATCH if rows_by_order else REASON_MISSING_MAP_ROSTER
    return selection(None, MATCHED_BY_NONE, reason)


def teams_needing_bridge(
    expected_teams: Sequence[ExpectedTeam],
    selection: MapRosterSelection | None,
    match_rows: Sequence[Mapping[str, Any]],
    scoreboard_rows: Sequence[Mapping[str, Any]] = (),
) -> list[int]:
    """Teams whose HLTV rows (map, other maps, match scoreboard) give fewer than five players."""

    if selection is not None and selection.is_complete:
        return []
    assembly = assemble_roster(
        expected_teams, selection, match_rows, [], scoreboard_rows
    )
    counts: dict[int, int] = {}
    for player in assembly.players:
        counts[player.hltv_team_id] = counts.get(player.hltv_team_id, 0) + 1
    return [
        int(team.hltv_team_id)
        for team in expected_teams
        if counts.get(int(team.hltv_team_id), 0) < PLAYERS_PER_TEAM
    ]


def assemble_roster(
    expected_teams: Sequence[ExpectedTeam],
    selection: MapRosterSelection | None,
    match_rows: Sequence[Mapping[str, Any]],
    bridge_rows: Sequence[Mapping[str, Any]],
    scoreboard_rows: Sequence[Mapping[str, Any]] = (),
) -> RosterAssembly:
    """Build expected players from the map roster, completed where it falls short.

    ``match_rows`` are the map-scoreboard rows of every map of the match,
    ``scoreboard_rows`` the rows of the HLTV scoreboard of the whole match.
    """

    players: dict[int, ExpectedPlayer] = {}
    completion: dict[int, dict[str, int]] = {}

    if selection is not None and selection.is_complete:
        for player in _players_from_rows(
            selection.rows, ROSTER_SOURCE_MAP_PERFORMANCE, keep_stats_id=True
        ):
            players.setdefault(player.hltv_player_id, player)
        return _assembly(players, completion)

    team_ids = [int(team.hltv_team_id) for team in expected_teams]
    map_players = _map_players_by_team(selection)
    for team_id in team_ids:
        for player in map_players.get(team_id, {}).values():
            players.setdefault(player.hltv_player_id, player)
        completion[team_id] = {
            ROSTER_SOURCE_MAP_PERFORMANCE: len(map_players.get(team_id, {})),
            ROSTER_SOURCE_MATCH_PERFORMANCE: 0,
            ROSTER_SOURCE_MATCH_SCOREBOARD: 0,
            ROSTER_SOURCE_BRIDGE: 0,
        }

    for team_id in team_ids:
        have = {p.hltv_player_id for p in players.values() if p.hltv_team_id == team_id}
        for rows, source in (
            (match_rows, ROSTER_SOURCE_MATCH_PERFORMANCE),
            (scoreboard_rows, ROSTER_SOURCE_MATCH_SCOREBOARD),
        ):
            if len(have) >= PLAYERS_PER_TEAM:
                break
            team_rows = [
                row
                for row in rows
                if _coerce_optional_int(row.get("team_hltv_id")) == team_id
            ]
            for player in _players_from_rows(team_rows, source, keep_stats_id=False):
                if player.hltv_player_id not in players:
                    players[player.hltv_player_id] = player
                    have.add(player.hltv_player_id)
                    completion[team_id][source] += 1
        if len(have) >= PLAYERS_PER_TEAM:
            continue
        for player in _bridge_players(bridge_rows, team_id):
            if player.hltv_player_id not in players:
                players[player.hltv_player_id] = player
                completion[team_id][ROSTER_SOURCE_BRIDGE] += 1
    return _assembly(players, completion)


def fallback_reason(
    selection: MapRosterSelection | None,
    match_key: int | None,
    map_partition: Any,
) -> str | None:
    """Why the expected roster is not the complete HLTV roster of the map."""

    if selection is None:
        if match_key is None:
            return REASON_MISSING_MATCH_KEY
        if map_partition is None:
            return REASON_MISSING_MAP_PARTITION
        return None
    if selection.is_complete:
        return None
    if selection.reason:
        return selection.reason
    return REASON_INCOMPLETE_MAP_ROSTER


def selected_roster_evidence(
    assembly: RosterAssembly,
    *,
    match_key: int | None,
    match_date: Any,
    selection: MapRosterSelection | None,
    reason: str | None,
) -> dict[str, Any]:
    team_ids = {p.hltv_team_id for p in assembly.players}
    evidence: dict[str, Any] = {
        "selected_source": assembly.source,
        "match_key": match_key,
        "expected_players": len(assembly.players),
        "expected_teams": len(team_ids),
    }
    if selection is not None:
        evidence["map_performance"] = selection.evidence()
    if match_date is not None:
        evidence["roster_as_of"] = str(match_date)
    if assembly.completion and any(
        counts[ROSTER_SOURCE_MATCH_PERFORMANCE]
        or counts[ROSTER_SOURCE_MATCH_SCOREBOARD]
        or counts[ROSTER_SOURCE_BRIDGE]
        for counts in assembly.completion.values()
    ):
        evidence["completed_from"] = {
            str(team_id): dict(counts) for team_id, counts in assembly.completion.items()
        }
    if reason:
        evidence["fallback_reason"] = reason
    return evidence


def _assembly(
    players: dict[int, ExpectedPlayer],
    completion: dict[int, dict[str, int]],
) -> RosterAssembly:
    ordered = tuple(
        sorted(players.values(), key=lambda p: (p.hltv_team_id, p.hltv_player_id))
    )
    sources = {p.roster_source for p in ordered}
    if not ordered:
        source = ROSTER_SOURCE_NONE
    elif len(sources) == 1:
        source = next(iter(sources))
    else:
        source = ROSTER_SOURCE_COMPLETED
    return RosterAssembly(players=ordered, source=source, completion=completion)


def _distinct_ids(rows: Sequence[Mapping[str, Any]], column: str) -> set[int]:
    return {int(row[column]) for row in rows if row.get(column) is not None}


def _map_players_by_team(
    selection: MapRosterSelection | None,
) -> dict[int, dict[int, ExpectedPlayer]]:
    by_team: dict[int, dict[int, ExpectedPlayer]] = {}
    if selection is None:
        return by_team
    seen: set[int] = set()
    for player in _players_from_rows(
        selection.rows, ROSTER_SOURCE_MAP_PERFORMANCE, keep_stats_id=True
    ):
        if player.hltv_player_id in seen:
            continue
        seen.add(player.hltv_player_id)
        by_team.setdefault(player.hltv_team_id, {})[player.hltv_player_id] = player
    return by_team


def _players_from_rows(
    rows: Sequence[Mapping[str, Any]],
    roster_source: str,
    *,
    keep_stats_id: bool,
) -> list[ExpectedPlayer]:
    players: list[ExpectedPlayer] = []
    for row in sorted(
        rows,
        key=lambda r: (
            _coerce_optional_int(r.get("team_hltv_id")) or 0,
            _coerce_optional_int(r.get("player_hltv_id")) or 0,
            _coerce_optional_int(r.get("map_order")) or 0,
        ),
    ):
        if row.get("player_hltv_id") is None or row.get("team_hltv_id") is None:
            continue
        team_name = row.get("team_name")
        team_name = str(team_name).strip() if team_name is not None else ""
        players.append(
            ExpectedPlayer(
                hltv_player_id=int(row["player_hltv_id"]),
                canonical_nickname=str(
                    row.get("canonical_nickname") or row["player_hltv_id"]
                ),
                hltv_team_id=int(row["team_hltv_id"]),
                roster_source=roster_source,
                map_stats_id=(
                    _coerce_optional_int(row.get("map_stats_id")) if keep_stats_id else None
                ),
                source_team_name=team_name or None,
            )
        )
    return players


def _bridge_players(
    rows: Sequence[Mapping[str, Any]],
    team_id: int,
) -> list[ExpectedPlayer]:
    return [
        ExpectedPlayer(
            hltv_player_id=int(row["hltv_player_id"]),
            canonical_nickname=str(row.get("canonical_nickname") or row["hltv_player_id"]),
            hltv_team_id=team_id,
            roster_source=ROSTER_SOURCE_BRIDGE,
        )
        for row in rows
        if row.get("hltv_player_id") is not None
        and _coerce_optional_int(row.get("hltv_team_id")) == team_id
    ]
