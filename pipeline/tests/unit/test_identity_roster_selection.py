"""Expected-roster inputs for identity resolution.

Expected values follow the spec rules, not the code: the map roster is matched
by map name (order breaks ties), a team with fewer than five players on the map
is completed from its other maps of the match and then from the bridge roster
as of the match date, benched players are never used.
"""

from datetime import date

import pytest

from cs_data_pipeline.identity_resolution import (
    ROSTER_SOURCE_BRIDGE,
    ROSTER_SOURCE_COMPLETED,
    ROSTER_SOURCE_MAP_PERFORMANCE,
    ROSTER_SOURCE_MATCH_PERFORMANCE,
    ROSTER_SOURCE_MATCH_SCOREBOARD,
    ExpectedTeam,
    PostgresIdentityRepository,
)
from cs_data_pipeline.identity_resolution.postgres_repository._sql import (
    MATCH_ROSTER_SQL,
    MATCH_SCOREBOARD_ROSTER_SQL,
)
from cs_data_pipeline.identity_resolution.postgres_repository.roster import (
    assemble_roster,
    normalize_map_name,
    select_map_roster,
    teams_needing_bridge,
)

TEAM_A = 100
TEAM_B = 200
TEAMS = (
    ExpectedTeam(TEAM_A, "Alpha", "team1", "team1"),
    ExpectedTeam(TEAM_B, "Beta", "team2", "team2"),
)


def _rows(map_order, map_name, team_a_players, team_b_players):
    rows = []
    for team_id, players in ((TEAM_A, team_a_players), (TEAM_B, team_b_players)):
        for player_id in players:
            rows.append(
                {
                    "match_key": 1,
                    "map_order": map_order,
                    "map_name": map_name,
                    "team_hltv_id": team_id,
                    "team_name": f"team{team_id}",
                    "player_hltv_id": player_id,
                    "canonical_nickname": f"p{player_id}",
                    "map_stats_id": 9000 + map_order,
                }
            )
    return rows


A = [1, 2, 3, 4, 5]
B = [11, 12, 13, 14, 15]


def _scoreboard(team_a_players, team_b_players, extra_team=None):
    """Rows of the HLTV scoreboard of the whole match (no map columns)."""

    groups = [(TEAM_A, team_a_players), (TEAM_B, team_b_players)]
    if extra_team is not None:
        groups.append(extra_team)
    return [
        {
            "match_key": 1,
            "team_hltv_id": team_id,
            "team_name": f"team{team_id}",
            "player_hltv_id": player_id,
            "canonical_nickname": f"p{player_id}",
        }
        for team_id, players in groups
        for player_id in players
    ]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("de_Dust2", "dust2"), ("Dust 2", "dust2"), ("Mirage", "mirage"), (None, None), (" ", None)],
)
def test_normalize_map_name(raw, expected):
    assert normalize_map_name(raw) == expected


def test_map_roster_is_matched_by_name_when_a_hltv_map_is_missing():
    # 2390262 shape: HLTV lists maps 1 and 3 only, the demo of the third map
    # carries partition 2 (the missing map did not shift the file numbers)
    match_rows = _rows(1, "Mirage", A, B) + _rows(3, "Nuke", [1, 2, 3, 4, 6], B)

    selection = select_map_roster(match_rows, map_order=2, map_name="nuke")

    assert selection.selected_map_order == 3
    assert selection.matched_by == "name"
    assert {r["player_hltv_id"] for r in selection.rows if r["team_hltv_id"] == TEAM_A} == {
        1,
        2,
        3,
        4,
        6,
    }
    assert selection.is_complete


def test_map_roster_is_not_taken_from_a_differently_named_map_at_the_same_order():
    match_rows = _rows(1, "Mirage", A, B) + _rows(2, "Nuke", A, B)

    selection = select_map_roster(match_rows, map_order=2, map_name="inferno")

    assert selection.rows == ()
    assert selection.reason == "map_name_not_in_match_performances"


def test_swapped_maps_follow_the_name():
    # HLTV order Mirage, Nuke; the demo files are numbered the other way round
    match_rows = _rows(1, "Mirage", A, B) + _rows(2, "Nuke", [1, 2, 3, 4, 6], B)

    first = select_map_roster(match_rows, map_order=1, map_name="nuke")
    second = select_map_roster(match_rows, map_order=2, map_name="mirage")

    assert first.selected_map_order == 2
    assert second.selected_map_order == 1


def test_same_map_name_twice_uses_the_order_as_tie_break():
    match_rows = _rows(1, "Mirage", A, B) + _rows(3, "Mirage", [1, 2, 3, 4, 6], B)

    assert select_map_roster(match_rows, 3, "mirage").selected_map_order == 3
    assert select_map_roster(match_rows, 1, "mirage").selected_map_order == 1
    # no map at partition 2: the nearest one wins, the earlier on a tie
    assert select_map_roster(match_rows, 2, "mirage").selected_map_order == 1


def test_unknown_demo_map_name_uses_the_order():
    match_rows = _rows(1, "Mirage", A, B) + _rows(2, "Nuke", A, B)

    selection = select_map_roster(match_rows, map_order=2, map_name=None)

    assert selection.selected_map_order == 2
    assert selection.matched_by == "order"


def test_incomplete_map_roster_is_completed_from_the_teams_other_maps():
    # 9300001 map 3 shape: team B shows four players on the map, its fifth
    # played the earlier maps
    match_rows = (
        _rows(1, "Mirage", A, B)
        + _rows(2, "Nuke", A, B)
        + _rows(3, "Inferno", A, [11, 12, 13, 14])
    )
    selection = select_map_roster(match_rows, map_order=3, map_name="inferno")

    assert not selection.is_complete
    assert teams_needing_bridge(TEAMS, selection, match_rows) == []

    assembly = assemble_roster(TEAMS, selection, match_rows, bridge_rows=[])

    assert assembly.source == ROSTER_SOURCE_COMPLETED
    ids_b = {p.hltv_player_id for p in assembly.players if p.hltv_team_id == TEAM_B}
    assert ids_b == set(B)
    by_id = {p.hltv_player_id: p for p in assembly.players}
    assert by_id[11].roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert by_id[15].roster_source == ROSTER_SOURCE_MATCH_PERFORMANCE
    assert by_id[15].map_stats_id is None
    assert len(assembly.players) == 10


def test_stand_in_missing_everywhere_in_the_match_comes_from_the_bridge():
    match_rows = _rows(1, "Mirage", A, [11, 12, 13, 14])
    selection = select_map_roster(match_rows, map_order=1, map_name="mirage")
    bridge_rows = [
        {"hltv_team_id": TEAM_B, "hltv_player_id": pid, "canonical_nickname": f"b{pid}"}
        for pid in (11, 15, 16)
    ]

    assert teams_needing_bridge(TEAMS, selection, match_rows) == [TEAM_B]
    assembly = assemble_roster(TEAMS, selection, match_rows, bridge_rows)

    ids_b = {p.hltv_player_id for p in assembly.players if p.hltv_team_id == TEAM_B}
    assert ids_b == {11, 12, 13, 14, 15, 16}
    assert {p.hltv_player_id: p.roster_source for p in assembly.players}[16] == (
        ROSTER_SOURCE_BRIDGE
    )


def test_a_player_on_the_other_teams_map_roster_is_not_added_again():
    match_rows = _rows(1, "Mirage", A, [11, 12, 13, 14]) + _rows(2, "Nuke", A, B)
    # player 15 is listed for team A on map 1, the pool of team B must not take him
    match_rows.append({**_rows(1, "Mirage", [15], [])[0]})

    selection = select_map_roster(match_rows, map_order=1, map_name="mirage")
    assembly = assemble_roster(TEAMS, selection, match_rows, bridge_rows=[])

    owners = [p.hltv_team_id for p in assembly.players if p.hltv_player_id == 15]
    assert owners == [TEAM_A]


def test_no_expected_teams_and_incomplete_map_roster_gives_no_players():
    match_rows = _rows(1, "Mirage", A, [11, 12, 13, 14])
    selection = select_map_roster(match_rows, map_order=1, map_name="mirage")

    assembly = assemble_roster((), selection, match_rows, bridge_rows=[])

    assert assembly.players == ()


def test_match_without_map_scoreboards_takes_the_roster_from_the_match_scoreboard():
    # matches before 2026-02-21 have no per-map scoreboard, only this one
    scoreboard = _scoreboard(A, B)
    selection = select_map_roster([], map_order=1, map_name="mirage")

    assert teams_needing_bridge(TEAMS, selection, [], scoreboard) == []
    assembly = assemble_roster(TEAMS, selection, [], [], scoreboard)

    assert assembly.source == ROSTER_SOURCE_MATCH_SCOREBOARD
    assert {p.hltv_player_id for p in assembly.players if p.hltv_team_id == TEAM_A} == set(A)
    assert {p.hltv_player_id for p in assembly.players if p.hltv_team_id == TEAM_B} == set(B)
    assert {p.roster_source for p in assembly.players} == {ROSTER_SOURCE_MATCH_SCOREBOARD}
    assert all(p.map_stats_id is None for p in assembly.players)
    assert len(assembly.players) == 10


def test_match_scoreboard_is_used_when_there_is_no_map_selection_at_all():
    # a demo without a map partition has no selection; the scoreboard of the
    # match still says who played
    assembly = assemble_roster(TEAMS, None, [], [], _scoreboard(A, B))

    assert assembly.source == ROSTER_SOURCE_MATCH_SCOREBOARD
    assert len(assembly.players) == 10


def test_team_short_on_the_match_scoreboard_is_completed_from_the_bridge():
    scoreboard = _scoreboard(A, B[:3])
    bridge_rows = [
        {"hltv_team_id": TEAM_B, "hltv_player_id": pid, "canonical_nickname": f"b{pid}"}
        for pid in (14, 15)
    ]

    assert teams_needing_bridge(TEAMS, None, [], scoreboard) == [TEAM_B]
    assembly = assemble_roster(TEAMS, None, [], bridge_rows, scoreboard)

    sources = {p.hltv_player_id: p.roster_source for p in assembly.players}
    assert {p.hltv_player_id for p in assembly.players if p.hltv_team_id == TEAM_B} == set(B)
    assert sources[11] == ROSTER_SOURCE_MATCH_SCOREBOARD
    assert sources[15] == ROSTER_SOURCE_BRIDGE
    assert assembly.source == ROSTER_SOURCE_COMPLETED
    assert assembly.completion[TEAM_B][ROSTER_SOURCE_MATCH_SCOREBOARD] == 3
    assert assembly.completion[TEAM_B][ROSTER_SOURCE_BRIDGE] == 2


def test_other_maps_of_the_match_come_before_the_match_scoreboard():
    # team B has four players on the map; the fifth is on another map and the
    # match scoreboard lists a sixth who never played a map: only the other-map
    # player is added
    match_rows = _rows(1, "Mirage", A, B) + _rows(2, "Nuke", A, [11, 12, 13, 14])
    selection = select_map_roster(match_rows, map_order=2, map_name="nuke")

    assembly = assemble_roster(TEAMS, selection, match_rows, [], _scoreboard(A, B + [16]))

    ids_b = {p.hltv_player_id for p in assembly.players if p.hltv_team_id == TEAM_B}
    assert ids_b == set(B)
    assert {p.hltv_player_id: p.roster_source for p in assembly.players}[15] == (
        ROSTER_SOURCE_MATCH_PERFORMANCE
    )


def test_complete_map_roster_ignores_the_match_scoreboard():
    match_rows = _rows(1, "Mirage", A, B)
    selection = select_map_roster(match_rows, map_order=1, map_name="mirage")

    assembly = assemble_roster(TEAMS, selection, match_rows, [], _scoreboard(A + [6], B))

    assert {p.hltv_player_id for p in assembly.players} == set(A) | set(B)
    assert assembly.source == ROSTER_SOURCE_MAP_PERFORMANCE


def test_match_scoreboard_players_of_a_team_outside_the_match_are_ignored():
    scoreboard = _scoreboard(A, B, extra_team=(999, [77]))

    assembly = assemble_roster(TEAMS, None, [], [], scoreboard)

    assert 77 not in {p.hltv_player_id for p in assembly.players}


def test_no_hltv_rows_at_all_leaves_both_teams_to_the_bridge():
    assert teams_needing_bridge(TEAMS, None, [], []) == [TEAM_A, TEAM_B]
    assert assemble_roster(TEAMS, None, [], [], []).players == ()


def test_match_scoreboard_sql_reads_the_match_scoreboard_by_match_key():
    sql = " ".join(MATCH_SCOREBOARD_ROSTER_SQL.split())

    assert "hltv_metadata_bronze.player_match_performances" in sql
    assert "pm.match_key = ANY(%s)" in sql
    assert "pm.player_hltv_id IS NOT NULL" in sql
    assert "pm.team_hltv_id IS NOT NULL" in sql
    # not the standing roster: no bridge table in this query
    assert "bridge_team_players" not in sql


def test_bridge_sql_excludes_benched_and_bounds_the_membership_by_the_match_date():
    sql = " ".join(MATCH_ROSTER_SQL.split())

    assert "COALESCE(btp.is_benched, false) = false" in sql
    # both ends inclusive: joined on the match day counts, left on it counts
    assert "btp.start_date <= q.match_date" in sql
    assert "btp.end_date >= q.match_date" in sql
    # a loan row is the destination team's row: loaned players are kept
    assert "is_on_loan" not in sql


class _Cursor:
    description = None

    def __init__(self, responses, scoreboard_rows=None):
        self.responses = list(responses)
        self.scoreboard_rows = list(scoreboard_rows or [])
        self.executed = []
        self.scoreboard_executed = []
        self.current = []

    def execute(self, sql, params=None):
        if "player_match_performances" in sql:
            self.scoreboard_executed.append((sql, params))
            self.current = self.scoreboard_rows
            return
        self.executed.append((sql, params))
        self.current = self.responses.pop(0) if self.responses else []

    def fetchall(self):
        return self.current

    def fetchone(self):
        return self.current[0] if self.current else None

    def close(self):
        pass


class _Connection:
    def __init__(self, responses, scoreboard_rows=None):
        self.cursor_obj = _Cursor(responses, scoreboard_rows)

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def test_repository_resolves_the_named_map_by_name_and_completes_by_match_date():
    match_row = {
        "hltv_match_id": 9300001,
        "match_key": 1,
        "match_date": date(2026, 1, 15),
        "team1_hltv_id": TEAM_A,
        "team1_name": "Alpha",
        "team2_hltv_id": TEAM_B,
        "team2_name": "Beta",
    }
    performance = (
        _rows(1, "Mirage", A, B[:4])  # team B's fifth never played a map
        + _rows(2, "Nuke", A, B[:4])
        + _rows(3, "Inferno", A, B[:4])
    )
    bridge = [
        {
            "hltv_team_id": TEAM_B,
            "match_date": date(2026, 1, 15),
            "hltv_player_id": 15,
            "canonical_nickname": "p15",
        }
    ]
    conn = _Connection([[match_row], performance, bridge, []])
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_contexts(
        [(9300001, 3)], map_names={(9300001, 3): "inferno"}
    )[(9300001, 3)]

    assert context.roster_source == ROSTER_SOURCE_COMPLETED
    assert {p.hltv_player_id for p in context.expected_players} == set(A) | set(B)
    assert context.roster_evidence["map_performance"]["matched_by"] == "name_and_order"
    assert context.roster_evidence["roster_as_of"] == "2026-01-15"
    bridge_call = [params for sql, params in conn.cursor_obj.executed if "bridge" in sql]
    assert bridge_call == [([TEAM_B], [date(2026, 1, 15)])]


def _scoreboard_match_row():
    return {
        "hltv_match_id": 2390262,
        "match_key": 1,
        "match_date": date(2026, 1, 25),
        "team1_hltv_id": TEAM_A,
        "team1_name": "Alpha",
        "team2_hltv_id": TEAM_B,
        "team2_name": "Beta",
    }


def test_repository_takes_a_match_without_map_scoreboards_from_the_match_scoreboard():
    # 2026-01-25 shape: HLTV has no per-map scoreboard, the match scoreboard
    # lists the ten players; the bridge (roster as of the match date) is not asked
    known = [{"steam_id_64": "76561198000000011", "hltv_player_id": 11}]
    conn = _Connection(
        [[_scoreboard_match_row()], [], known], scoreboard_rows=_scoreboard(A, B)
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_contexts(
        [(2390262, 1)], map_names={(2390262, 1): "mirage"}
    )[(2390262, 1)]

    assert context.roster_source == ROSTER_SOURCE_MATCH_SCOREBOARD
    assert {p.hltv_player_id for p in context.expected_players} == set(A) | set(B)
    assert context.roster_evidence["selected_source"] == ROSTER_SOURCE_MATCH_SCOREBOARD
    assert context.roster_evidence["fallback_reason"] == "missing_map_performance_roster"
    # the steam identity of a scoreboard player is offered to the resolver
    assert context.known_steam_mappings == {"76561198000000011": 11}
    assert conn.cursor_obj.scoreboard_executed[0][1] == ([1],)
    assert not [sql for sql, _p in conn.cursor_obj.executed if "bridge" in sql]


def test_repository_completes_a_short_match_scoreboard_from_the_bridge_as_of_the_date():
    bridge = [
        {
            "hltv_team_id": TEAM_B,
            "match_date": date(2026, 1, 25),
            "hltv_player_id": 15,
            "canonical_nickname": "p15",
        }
    ]
    conn = _Connection(
        [[_scoreboard_match_row()], [], bridge, []],
        scoreboard_rows=_scoreboard(A, B[:4]),
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_contexts([(2390262, 1)])[(2390262, 1)]

    assert context.roster_source == ROSTER_SOURCE_COMPLETED
    assert {p.hltv_player_id for p in context.expected_players} == set(A) | set(B)
    assert context.roster_evidence["completed_from"][str(TEAM_B)][
        "player_match_performances"
    ] == 4
    bridge_call = [params for sql, params in conn.cursor_obj.executed if "bridge" in sql]
    assert bridge_call == [([TEAM_B], [date(2026, 1, 25)])]


# Interaction with the global player override guard: the guard
# judges "complete roster" from the expected players, so a map roster completed
# from the teams' other maps makes a global override whose target plays for
# neither team ignorable, while a target that is in the completed roster stays.
_MATCH_B_FOUR_ON_MAP_2 = _rows(1, "Mirage", A, B) + _rows(2, "Inferno", A, [11, 12, 13, 14])


def _resolve_with_global_override(override_player_id, match_rows):
    from cs_data_pipeline.identity_resolution import (
        IdentityResolver,
        ManualPlayerOverride,
        MatchIdentityContext,
        ObservedPlayer,
    )

    selection = select_map_roster(match_rows, map_order=2, map_name="inferno")
    assembly = assemble_roster(TEAMS, selection, match_rows, bridge_rows=[])
    steam = "76561198000000001"
    context = MatchIdentityContext(
        match_id="m",
        map_partition="2",
        expected_teams=list(TEAMS),
        expected_players=list(assembly.players),
        player_overrides={
            steam: ManualPlayerOverride(
                steam_id_64=steam,
                hltv_player_id=override_player_id,
                canonical_nickname="override-target",
                override_id=5,
            )
        },
    )
    result = IdentityResolver().resolve(
        context,
        observed_players=[ObservedPlayer(steam_id_64=steam, aliases=["p1"])],
        observed_teams=[],
    )
    return assembly, result.player_resolutions[0]


def test_global_override_for_a_foreign_player_is_ignored_once_the_roster_is_completed():
    assembly, resolution = _resolve_with_global_override(9001, _MATCH_B_FOUR_ON_MAP_2)

    assert assembly.source == ROSTER_SOURCE_COMPLETED
    assert len(assembly.players) == 10
    assert resolution.method != "manual_override"
    assert resolution.evidence["override_out_of_context"]["override_id"] == 5


def test_global_override_for_the_completing_player_still_applies():
    # player 15 is only on the earlier map; the completed roster contains him
    _, resolution = _resolve_with_global_override(15, _MATCH_B_FOUR_ON_MAP_2)

    assert resolution.method == "manual_override"
    assert resolution.hltv_player_id == 15
    assert resolution.hltv_team_id == TEAM_B


def test_global_override_for_a_foreign_player_applies_while_the_roster_stays_incomplete():
    # team B has only four players anywhere in the match: nothing to check against
    match_rows = _rows(2, "Inferno", A, [11, 12, 13, 14])

    assembly, resolution = _resolve_with_global_override(9001, match_rows)

    assert len([p for p in assembly.players if p.hltv_team_id == TEAM_B]) == 4
    assert resolution.method == "manual_override"
    assert resolution.hltv_player_id == 9001
