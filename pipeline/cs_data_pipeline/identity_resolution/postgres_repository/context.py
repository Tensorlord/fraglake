"""Match-context and manual-override loading collaborator.

Owns the read side of the repository: resolves expected teams/players and
known Steam mappings for a match/map (single and batched), and loads manual
overrides applying map > match > global precedence.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Mapping, Sequence

from ..constants import STATUS_AUTO_CONFIDENT, STATUS_CONFIRMED
from ..models import (
    ExpectedTeam,
    ManualPlayerOverride,
    ManualTeamOverride,
    MatchIdentityContext,
    ObservedPlayer,
    ObservedTeam,
)
from ..normalization import normalize_team_alias
from ._common import (
    CursorProtocol,
    _CollaboratorBase,
    _close_if_needed,
    _coerce_optional_int,
    _cursor,
)
from ._sql import (
    KNOWN_STEAM_MAPPINGS_BATCH_SQL,
    MAP_PERFORMANCE_ROSTER_BATCH_SQL,
    MATCH_ROSTER_BATCH_SQL,
    MATCH_SCOREBOARD_ROSTER_BATCH_SQL,
    MATCH_TEAMS_BATCH_SQL,
    PLAYER_OVERRIDES_BATCH_SQL,
    PLAYER_OVERRIDES_SQL,
    TEAM_OVERRIDES_BATCH_SQL,
    TEAM_OVERRIDES_SQL,
)
from .roster import (
    MapRosterSelection,
    assemble_roster,
    fallback_reason,
    select_map_roster,
    selected_roster_evidence,
    teams_needing_bridge,
)


class ContextLoader(_CollaboratorBase):
    """Load match identity contexts and manual overrides from Postgres."""

    def load_match_context(
        self,
        match_id: int | str,
        map_partition: int | str | None = None,
        map_name: str | None = None,
    ) -> MatchIdentityContext:
        """Load the context of one map; see ``load_match_contexts``."""

        key = (match_id, map_partition)
        map_names = {key: map_name} if map_name else None
        return self.load_match_contexts([key], map_names=map_names)[key]

    def load_match_contexts(
        self,
        match_map_keys: Sequence[tuple[int | str, int | str | None]],
        map_names: Mapping[tuple[int | str, int | str | None], str | None] | None = None,
    ) -> dict[tuple[int | str, int | str | None], MatchIdentityContext]:
        """Batch-load match contexts for silver runs.

        The expected roster of a map comes from the HLTV map scoreboard of
        that map, found by map name (``map_names`` maps a (match, map
        partition) key to the demo's map name; the map order only breaks
        ties). A map roster with fewer than five players for a team is
        completed from that team's other maps of the match, then from the HLTV
        scoreboard of the whole match (the only HLTV roster of a match before
        2026-02-21) and then from the bridge roster as of the match date.
        Benched players are not used.
        """

        keys = list(dict.fromkeys(match_map_keys))
        if not keys:
            return {}
        map_names = map_names or {}

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                match_ids = sorted({key[0] for key in keys}, key=str)
                cur.execute(MATCH_TEAMS_BATCH_SQL, (match_ids,))
                match_rows_by_id = _group_rows_by_key(
                    _fetchall_dicts(cur),
                    "hltv_match_id",
                )

                prelim: dict[
                    tuple[int | str, int | str | None],
                    tuple[tuple[ExpectedTeam, ...], int | None, Any, int | None],
                ] = {}
                for match_id, map_partition in keys:
                    match_rows = match_rows_by_id.get(str(match_id), [])
                    prelim[(match_id, map_partition)] = (
                        _expected_teams_from_match_rows(match_rows),
                        _match_key_from_match_rows(match_rows),
                        match_rows[0].get("match_date") if match_rows else None,
                        (
                            _coerce_optional_int(map_partition)
                            if map_partition is not None
                            else None
                        ),
                    )

                performance_match_keys = sorted(
                    {
                        match_key
                        for _teams, match_key, _date, map_order in prelim.values()
                        if match_key is not None and map_order is not None
                    }
                )
                performance_rows_by_match: dict[int, list[dict[str, Any]]] = {}
                if performance_match_keys:
                    cur.execute(
                        MAP_PERFORMANCE_ROSTER_BATCH_SQL,
                        (performance_match_keys,),
                    )
                    for row in _fetchall_dicts(cur):
                        row_match_key = _coerce_optional_int(row.get("match_key"))
                        if row_match_key is not None:
                            performance_rows_by_match.setdefault(
                                row_match_key, []
                            ).append(row)

                scoreboard_match_keys = sorted(
                    {
                        match_key
                        for _teams, match_key, _date, _order in prelim.values()
                        if match_key is not None
                    }
                )
                scoreboard_rows_by_match: dict[int, list[dict[str, Any]]] = {}
                if scoreboard_match_keys:
                    cur.execute(
                        MATCH_SCOREBOARD_ROSTER_BATCH_SQL,
                        (scoreboard_match_keys,),
                    )
                    for row in _fetchall_dicts(cur):
                        row_match_key = _coerce_optional_int(row.get("match_key"))
                        if row_match_key is not None:
                            scoreboard_rows_by_match.setdefault(
                                row_match_key, []
                            ).append(row)

                selections: dict[
                    tuple[int | str, int | str | None], MapRosterSelection | None
                ] = {}
                bridge_requests: dict[tuple[int, str | None], Any] = {}
                for key, (teams, match_key, match_date, map_order) in prelim.items():
                    performance_rows = (
                        performance_rows_by_match.get(match_key, [])
                        if match_key is not None
                        else []
                    )
                    selection = (
                        select_map_roster(performance_rows, map_order, map_names.get(key))
                        if match_key is not None and map_order is not None
                        else None
                    )
                    selections[key] = selection
                    scoreboard_rows = (
                        scoreboard_rows_by_match.get(match_key, [])
                        if match_key is not None
                        else []
                    )
                    for team_id in teams_needing_bridge(
                        teams, selection, performance_rows, scoreboard_rows
                    ):
                        bridge_requests[(team_id, _date_key(match_date))] = match_date

                bridge_rows_by_request: dict[
                    tuple[int, str | None], list[dict[str, Any]]
                ] = {}
                if bridge_requests:
                    ordered = sorted(
                        bridge_requests.items(),
                        key=lambda item: (item[0][0], item[0][1] or ""),
                    )
                    cur.execute(
                        MATCH_ROSTER_BATCH_SQL,
                        (
                            [request[0] for request, _date in ordered],
                            [date for _request, date in ordered],
                        ),
                    )
                    for row in _fetchall_dicts(cur):
                        team_id = _coerce_optional_int(row.get("hltv_team_id"))
                        if team_id is not None:
                            bridge_rows_by_request.setdefault(
                                (team_id, _date_key(row.get("match_date"))), []
                            ).append(row)

                contexts: dict[
                    tuple[int | str, int | str | None],
                    MatchIdentityContext,
                ] = {}
                all_player_ids: set[int] = set()
                player_ids_by_key: dict[
                    tuple[int | str, int | str | None],
                    set[int],
                ] = {}
                for key, (teams, match_key, match_date, _map_order) in prelim.items():
                    context = _build_context_from_loaded_rows(
                        match_id=key[0],
                        map_partition=key[1],
                        expected_teams=teams,
                        match_key=match_key,
                        match_date=match_date,
                        selection=selections[key],
                        performance_rows=(
                            performance_rows_by_match.get(match_key, [])
                            if match_key is not None
                            else []
                        ),
                        scoreboard_rows=(
                            scoreboard_rows_by_match.get(match_key, [])
                            if match_key is not None
                            else []
                        ),
                        bridge_rows_by_team={
                            team.hltv_team_id: bridge_rows_by_request.get(
                                (team.hltv_team_id, _date_key(match_date)), []
                            )
                            for team in teams
                        },
                    )
                    contexts[key] = context
                    player_ids = {
                        player.hltv_player_id for player in context.expected_players
                    }
                    player_ids_by_key[key] = player_ids
                    all_player_ids.update(player_ids)

                known_rows: list[dict[str, Any]] = []
                if all_player_ids:
                    cur.execute(
                        KNOWN_STEAM_MAPPINGS_BATCH_SQL,
                        (
                            STATUS_CONFIRMED,
                            STATUS_AUTO_CONFIDENT,
                            sorted(all_player_ids),
                        ),
                    )
                    known_rows = _fetchall_dicts(cur)

            known_by_player_id: dict[int, dict[str, int]] = {}
            for row in known_rows:
                if row.get("steam_id_64") is None or row.get("hltv_player_id") is None:
                    continue
                hltv_player_id = int(row["hltv_player_id"])
                known_by_player_id.setdefault(hltv_player_id, {})[
                    str(row["steam_id_64"])
                ] = hltv_player_id

            return {
                key: replace(
                    context,
                    known_steam_mappings={
                        steam_id: hltv_player_id
                        for player_id in player_ids_by_key.get(key, set())
                        for steam_id, hltv_player_id in known_by_player_id.get(
                            player_id,
                            {},
                        ).items()
                    },
                )
                for key, context in contexts.items()
            }
        finally:
            _close_if_needed(conn, should_close)

    def load_manual_overrides(
        self,
        context: MatchIdentityContext,
        observed_players: Sequence[ObservedPlayer],
        observed_teams: Sequence[ObservedTeam],
    ) -> tuple[dict[str, ManualPlayerOverride], dict[str, ManualTeamOverride]]:
        steam_ids = sorted(
            {
                str(player.steam_id_64)
                for player in observed_players
                if player.steam_id_64
            }
        )
        team_aliases = sorted(
            {
                normalize_team_alias(team.raw_name)
                for team in observed_teams
                if normalize_team_alias(team.raw_name)
            }
        )
        if not steam_ids and not team_aliases:
            return {}, {}

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                player_overrides: dict[str, ManualPlayerOverride] = {}
                if steam_ids:
                    cur.execute(
                        PLAYER_OVERRIDES_SQL,
                        (steam_ids, context.match_id, context.map_partition),
                    )
                    player_overrides = _player_overrides_from_rows(
                        _fetchall_dicts(cur),
                        context.expected_players,
                    )

                team_overrides: dict[str, ManualTeamOverride] = {}
                if team_aliases:
                    cur.execute(
                        TEAM_OVERRIDES_SQL,
                        (team_aliases, context.match_id, context.map_partition),
                    )
                    team_overrides = _team_overrides_from_rows(
                        _fetchall_dicts(cur),
                        context.expected_teams,
                    )

            return player_overrides, team_overrides
        finally:
            _close_if_needed(conn, should_close)

    def load_manual_overrides_many(
        self,
        requests: Mapping[
            tuple[int | str, int | str | None],
            tuple[MatchIdentityContext, Sequence[ObservedPlayer], Sequence[ObservedTeam]],
        ],
    ) -> dict[
        tuple[int | str, int | str | None],
        tuple[dict[str, ManualPlayerOverride], dict[str, ManualTeamOverride]],
    ]:
        """Batch-load manual overrides and apply map > match > global precedence."""

        if not requests:
            return {}

        steam_ids = sorted(
            {
                str(player.steam_id_64)
                for _context, observed_players, _observed_teams in requests.values()
                for player in observed_players
                if player.steam_id_64
            }
        )
        team_aliases = sorted(
            {
                normalize_team_alias(team.raw_name)
                for _context, _observed_players, observed_teams in requests.values()
                for team in observed_teams
                if normalize_team_alias(team.raw_name)
            }
        )
        match_ids = sorted(
            {
                _coerce_optional_int(context.match_id)
                for context, _observed_players, _observed_teams in requests.values()
                if _coerce_optional_int(context.match_id) is not None
            }
        )
        map_partitions = sorted(
            {
                _coerce_optional_int(context.map_partition)
                for context, _observed_players, _observed_teams in requests.values()
                if _coerce_optional_int(context.map_partition) is not None
            }
        )
        if not steam_ids and not team_aliases:
            return {key: ({}, {}) for key in requests}

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                player_rows: list[dict[str, Any]] = []
                if steam_ids:
                    cur.execute(
                        PLAYER_OVERRIDES_BATCH_SQL,
                        (steam_ids, match_ids, map_partitions),
                    )
                    player_rows = _fetchall_dicts(cur)

                team_rows: list[dict[str, Any]] = []
                if team_aliases:
                    cur.execute(
                        TEAM_OVERRIDES_BATCH_SQL,
                        (team_aliases, match_ids, map_partitions),
                    )
                    team_rows = _fetchall_dicts(cur)
        finally:
            _close_if_needed(conn, should_close)

        overrides_by_key: dict[
            tuple[int | str, int | str | None],
            tuple[dict[str, ManualPlayerOverride], dict[str, ManualTeamOverride]],
        ] = {}
        for key, (context, observed_players, observed_teams) in requests.items():
            wanted_steam_ids = {
                str(player.steam_id_64)
                for player in observed_players
                if player.steam_id_64
            }
            wanted_aliases = {
                normalize_team_alias(team.raw_name)
                for team in observed_teams
                if normalize_team_alias(team.raw_name)
            }
            selected_player_rows = _select_applicable_override_rows(
                player_rows,
                context,
                "steam_id_64",
                wanted_steam_ids,
            )
            selected_team_rows = _select_applicable_override_rows(
                team_rows,
                context,
                "raw_name_normalized",
                wanted_aliases,
            )
            overrides_by_key[key] = (
                _player_overrides_from_rows(
                    selected_player_rows,
                    context.expected_players,
                ),
                _team_overrides_from_rows(
                    selected_team_rows,
                    context.expected_teams,
                ),
            )
        return overrides_by_key


def _match_key_from_match_rows(rows: Sequence[dict[str, Any]]) -> int | None:
    if not rows:
        return None
    return _coerce_optional_int(rows[0].get("match_key"))


def _group_rows_by_key(
    rows: Sequence[dict[str, Any]],
    column_name: str,
) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        value = row.get(column_name)
        if value is None:
            continue
        grouped.setdefault(str(value), []).append(row)
    return grouped


def _date_key(value: Any) -> str | None:
    return None if value is None else str(value)


def _build_context_from_loaded_rows(
    *,
    match_id: int | str,
    map_partition: int | str | None,
    expected_teams: Sequence[ExpectedTeam],
    match_key: int | None,
    match_date: Any,
    selection: MapRosterSelection | None,
    performance_rows: Sequence[dict[str, Any]],
    scoreboard_rows: Sequence[dict[str, Any]],
    bridge_rows_by_team: Mapping[int, Sequence[dict[str, Any]]],
) -> MatchIdentityContext:
    assembly = assemble_roster(
        expected_teams,
        selection,
        performance_rows,
        [row for rows in bridge_rows_by_team.values() for row in rows],
        scoreboard_rows,
    )
    return MatchIdentityContext(
        match_id=match_id,
        map_partition=map_partition,
        expected_teams=tuple(expected_teams),
        expected_players=assembly.players,
        match_key=match_key,
        roster_source=assembly.source,
        roster_evidence=selected_roster_evidence(
            assembly,
            match_key=match_key,
            match_date=match_date,
            selection=selection,
            reason=fallback_reason(selection, match_key, map_partition),
        ),
    )


def _expected_teams_from_match_rows(rows: Sequence[dict[str, Any]]) -> tuple[ExpectedTeam, ...]:
    if not rows:
        return ()
    row = rows[0]
    teams: list[ExpectedTeam] = []
    if row.get("team1_hltv_id") is not None:
        teams.append(
            ExpectedTeam(
                hltv_team_id=int(row["team1_hltv_id"]),
                canonical_name=str(row.get("team1_name") or row["team1_hltv_id"]),
                side="team1",
                team_slot="team1",
            )
        )
    if row.get("team2_hltv_id") is not None:
        teams.append(
            ExpectedTeam(
                hltv_team_id=int(row["team2_hltv_id"]),
                canonical_name=str(row.get("team2_name") or row["team2_hltv_id"]),
                side="team2",
                team_slot="team2",
            )
        )
    return tuple(teams)


def _player_overrides_from_rows(
    rows: Sequence[dict[str, Any]],
    expected_players: Sequence[ExpectedPlayer],
) -> dict[str, ManualPlayerOverride]:
    expected_by_id = {
        int(player.hltv_player_id): player for player in expected_players
    }
    overrides: dict[str, ManualPlayerOverride] = {}
    for row in rows:
        if row.get("steam_id_64") is None or row.get("hltv_player_id") is None:
            continue
        hltv_player_id = int(row["hltv_player_id"])
        expected_player = expected_by_id.get(hltv_player_id)
        overrides[str(row["steam_id_64"])] = ManualPlayerOverride(
            steam_id_64=str(row["steam_id_64"]),
            hltv_player_id=hltv_player_id,
            canonical_nickname=(
                expected_player.canonical_nickname
                if expected_player is not None
                else _optional_text(row.get("canonical_nickname"))
            ),
            hltv_team_id=(
                expected_player.hltv_team_id
                if expected_player is not None
                else None
            ),
            reason=_optional_text(row.get("reason")),
            author=_optional_text(row.get("author")),
            match_id=row.get("match_id"),
            map_partition=row.get("map_partition"),
            override_id=_optional_int(row.get("override_id")),
        )
    return overrides


def _select_applicable_override_rows(
    rows: Sequence[dict[str, Any]],
    context: MatchIdentityContext,
    identity_column: str,
    wanted_values: set[str],
) -> list[dict[str, Any]]:
    selected: dict[str, dict[str, Any]] = {}
    selected_rank: dict[str, tuple[int, str, int]] = {}
    for row in rows:
        value = row.get(identity_column)
        if value is None or str(value) not in wanted_values:
            continue
        scope_rank = _override_scope_rank(row, context)
        if scope_rank is None:
            continue
        rank = (
            scope_rank,
            str(row.get("updated_at") or ""),
            _optional_int(row.get("override_id")) or 0,
        )
        current_rank = selected_rank.get(str(value))
        if current_rank is None or rank > current_rank:
            selected[str(value)] = row
            selected_rank[str(value)] = rank
    return list(selected.values())


def _override_scope_rank(
    row: Mapping[str, Any],
    context: MatchIdentityContext,
) -> int | None:
    context_match_id = _coerce_optional_int(context.match_id)
    context_map_partition = _coerce_optional_int(context.map_partition)
    row_match_id = _coerce_optional_int(row.get("match_id"))
    row_map_partition = _coerce_optional_int(row.get("map_partition"))

    if row_match_id is None and row_map_partition is None:
        return 0
    if row_match_id != context_match_id:
        return None
    if row_map_partition is None:
        return 1
    if (
        context_map_partition is not None
        and row_map_partition == context_map_partition
    ):
        return 2
    return None


def _team_overrides_from_rows(
    rows: Sequence[dict[str, Any]],
    expected_teams: Sequence[ExpectedTeam],
) -> dict[str, ManualTeamOverride]:
    expected_by_id = {int(team.hltv_team_id): team for team in expected_teams}
    overrides: dict[str, ManualTeamOverride] = {}
    for row in rows:
        if row.get("raw_name_normalized") is None or row.get("hltv_team_id") is None:
            continue
        hltv_team_id = int(row["hltv_team_id"])
        expected_team = expected_by_id.get(hltv_team_id)
        raw_name_normalized = str(row["raw_name_normalized"])
        overrides[raw_name_normalized] = ManualTeamOverride(
            raw_name_normalized=raw_name_normalized,
            hltv_team_id=hltv_team_id,
            canonical_team_name=(
                expected_team.canonical_name
                if expected_team is not None
                else _optional_text(row.get("canonical_team_name"))
            ),
            reason=_optional_text(row.get("reason")),
            author=_optional_text(row.get("author")),
            match_id=row.get("match_id"),
            map_partition=row.get("map_partition"),
            override_id=_optional_int(row.get("override_id")),
        )
    return overrides


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _optional_int(value: Any) -> int | None:
    if value is None:
        return None
    return int(value)


def _fetchall_dicts(cur: CursorProtocol) -> list[dict[str, Any]]:
    return _rows_to_dicts(cur, cur.fetchall())


def _rows_to_dicts(cur: CursorProtocol, rows: Sequence[Any]) -> list[dict[str, Any]]:
    if not rows:
        return []
    first = rows[0]
    if isinstance(first, dict):
        return [dict(row) for row in rows]
    if cur.description is None:
        raise ValueError("Cursor description is required for tuple rows")
    names = [str(column[0]) for column in cur.description]
    return [dict(zip(names, row)) for row in rows]
