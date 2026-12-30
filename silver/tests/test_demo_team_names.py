"""Team names for a map whose demo carries none (``demo_team_names``).

Expected values come from the rule, not from the code under test: a map with a decided round that lacks a team name
is filled only when its players fall into two groups of at least five who share a side within a round, each player
keeps to his group in at least 90 % of his rounds, at least three players of each group are identified as players of
one HLTV team, none of another, and the two teams differ. A group takes the demo's own name where the map has one,
else the match's team name. Only blank cells change, raw rows and map kill signatures do not.

The builder writes one map by hand: the lineup says which team each steam id plays for, and each round instance says
which side Alpha is on. Each player is in two damage rows a round, because identity resolution reads a team's name
from the event tables only, from players with at least 20 rows after round 1. The identity repository is the production resolver over that lineup, without a database.
"""

from __future__ import annotations

import contextlib
import importlib
import sys
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Mapping, Optional, Sequence

import duckdb
import pyarrow as pa
import pytest
import yaml

from duckdb_golden_helpers import (
    PIPELINE_DIR,
    build_damage_events_bronze_table,
    build_kill_events_bronze_table,
    build_player_states_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    read_back_sorted_rows,
    write_bronze_table,
)
from fake_lake_settings import fake_lake_settings
from silver.pipeline import duckdb_runner as runner
from silver.pipeline import identity_resolution
from silver.pipeline.demo_team_names import fill_demo_team_names
from silver.pipeline.window_sources import open_window_sources, source_relation

MATCH = 100
DAY = date(2026, 4, 11)
WINDOW = DAY.isoformat()
T, CT = 2, 3

ALPHA, BRAVO = "Alpha Wolves", "Bravo Hawks"
TEAM_IDS = {ALPHA: 501, BRAVO: 502}
ALPHA_IDS = tuple(76561198000000001 + i for i in range(5))
BRAVO_IDS = tuple(76561198000000011 + i for i in range(5))
# HLTV player ids of the rosters; each roster has a sixth player who is not in the demo.
ROSTERS = {
    ALPHA: {1: "falcon", 2: "otter", 3: "badger", 4: "lynx", 5: "heron", 6: "marten"},
    BRAVO: {11: "cobalt", 12: "quartz", 13: "basalt", 14: "garnet", 15: "pumice", 16: "obsidian"},
}
EVERY_PLAYER = {**dict(zip(ALPHA_IDS, range(1, 6))), **dict(zip(BRAVO_IDS, range(11, 16)))}
# An id of no player of the map, as a steam id rounded by a float column is.
ROUNDED_ID = 76561198000000999


@pytest.fixture(autouse=True)
def _shared_identity_package(monkeypatch):
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(PIPELINE_DIR.parents[1] / "pipeline"))


# ---------------------------------------------------------------------------
# The map
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Instance:
    """One start of a round: the side Alpha is on, its ticks and whether it was played to an end."""

    round_num: int
    alpha_side: int
    ticks: int = 2
    decided: bool = True


def played(rounds: int = 6, first_half: int = 3) -> List[Instance]:
    """Alpha starts on T; the sides swap after ``first_half`` rounds."""
    return [Instance(r, T if r <= first_half else CT) for r in range(1, rounds + 1)]


def _other(side: int) -> int:
    return T + CT - side


def team_on(side: int, alpha_side: int) -> str:
    return ALPHA if side == alpha_side else BRAVO


def _schema_rows(template: pa.Table, rows: Sequence[Mapping[str, Any]], extra: Sequence[pa.Field] = ()) -> pa.Table:
    """``rows`` over the first row of ``template``, in its schema plus ``extra``."""
    base = template.to_pylist()[0]
    schema = template.schema
    for field in extra:
        schema = schema.append(field)
    return pa.Table.from_pylist([{**base, **row} for row in rows], schema=schema)


def bronze_map(
    instances: Sequence[Instance],
    *,
    alpha: Sequence[int] = ALPHA_IDS,
    bravo: Sequence[int] = BRAVO_IDS,
    demo_name=lambda team, round_num: "",
    strays: Sequence[tuple] = (),
    extra_kills: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, pa.Table]:
    """The bronze tables of one map. ``demo_name`` is the clan name the demo has for a team in a round (blank by
    default); ``strays`` are ``(steam_id, round_num)`` where a player is on the other team's side.
    """
    states, teams, rounds, kills, hits = [], [], [], [], []
    metadata = {
        "match_id": MATCH,
        "map_partition": 0,  # bronze numbers a single-map demo 0
        "match_date": DAY,
        "match_datetime": datetime(2026, 4, 11, 10),
        "map_name": "de_inferno",
        "team1_name": ALPHA,
        "team2_name": BRAVO,
        "team1_hltv_id": TEAM_IDS[ALPHA],
        "team2_hltv_id": TEAM_IDS[BRAVO],
    }
    score = {ALPHA: 0, BRAVO: 0}
    for ordinal, instance in enumerate(instances, start=1):
        r, start = instance.round_num, ordinal * 10_000
        clan = {side: demo_name(team_on(side, instance.alpha_side), r) for side in (T, CT)}
        for tick in (start + 1000 + 500 * i for i in range(instance.ticks)):
            for team, lineup in ((ALPHA, alpha), (BRAVO, bravo)):
                for steam_id in lineup:
                    side = instance.alpha_side if team == ALPHA else _other(instance.alpha_side)
                    if (steam_id, r) in strays:
                        side = _other(side)
                    states.append(
                        {
                            **metadata, "round_num": r, "tick": tick, "game_time": tick / 64.0,
                            "steam_id_64": steam_id, "player_name": f"zz-{steam_id % 100}",
                            "clan_name": demo_name(team, r), "team": side,
                        }
                    )
            for side in (T, CT):
                teams.append(
                    {
                        **metadata, "round_num": r, "round_start_tick": start, "tick": tick,
                        "game_time": tick / 64.0, "team": side, "clan_name": clan[side], "money": 4000, "equipment_value": 3000, "alive_players": 5,
                    }
                )
        # Alpha takes the odd rounds, Bravo the even ones.
        winner = 0
        if instance.decided and r > 0:
            winner_team = ALPHA if r % 2 else BRAVO
            score[winner_team] += 1
            winner = instance.alpha_side if winner_team == ALPHA else _other(instance.alpha_side)
        rounds.append(
            {
                **metadata, "round_num": r, "round_start_count": ordinal, "start_tick": start,
                "end_tick": start + 5000, "winner_team": winner, "round_winner": "",
                "round_end_reason": {T: 9, CT: 8, 0: 0}[winner],
                "ct_score": score[team_on(CT, instance.alpha_side)],
                "t_score": score[team_on(T, instance.alpha_side)],
                "ct_clan_name": clan[CT], "t_clan_name": clan[T], "objective": "",
            }
        )
        alpha_side = instance.alpha_side
        # Players of the same place in the two lineups hit each other once.
        for i, pair in enumerate(zip(alpha, bravo)):
            duel = list(zip(pair, (ALPHA, BRAVO), (alpha_side, _other(alpha_side))))
            for attacker, victim in (duel, duel[::-1]):
                hit = {**metadata, "round_num": r, "round_start_count": ordinal, "round_start_tick": start,
                       "tick": start + 1100 + i}
                for role, (steam_id, team, side) in (("attacker", attacker), ("victim", victim)):
                    hit[f"{role}_steam_id"] = steam_id
                    hit[f"{role}_name"] = f"zz-{steam_id % 100}"
                    hit[f"{role}_team"] = side
                    hit[f"{role}_clan_name"] = demo_name(team, r)
                hits.append(hit)
        kills.append(
            {
                **metadata, "round_num": r, "round_start_count": ordinal, "round_start_tick": start,
                "tick": start + 1500,
                "killer_steam_id": alpha[0], "killer_name": f"zz-{alpha[0] % 100}", "killer_team": alpha_side,
                "killer_clan_name": demo_name(ALPHA, r),
                "victim_steam_id": bravo[0], "victim_name": f"zz-{bravo[0] % 100}",
                "victim_team": _other(alpha_side), "victim_clan_name": demo_name(BRAVO, r),
                "victim_pos": {"x": 100.0 * ordinal, "y": 200.0, "z": 0.0},
            }
        )
    kills += [{**kills[0], **kill} for kill in extra_kills]

    int_columns = ("round_start_count", "start_tick", "end_tick", "winner_team", "round_end_reason", "ct_score",
                   "t_score")
    round_fields = [pa.field(name, pa.int64()) for name in int_columns] + [
        pa.field(name, pa.string()) for name in ("round_winner", "ct_clan_name", "t_clan_name", "objective")
    ]
    team_schema_fields = [
        ("match_id", pa.int64()), ("map_partition", pa.int64()), ("match_date", pa.date32()),
        ("round_num", pa.int64()), ("round_start_tick", pa.int64()), ("tick", pa.int64()),
        ("game_time", pa.float64()), ("team", pa.int64()),
        ("clan_name", pa.string()), ("money", pa.int64()), ("equipment_value", pa.int64()),
        ("alive_players", pa.int64()), ("map_name", pa.string()),
    ]
    position = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
    return {
        "player_states": _schema_rows(build_player_states_bronze_table(), states),
        "team_states": pa.Table.from_pylist(teams, schema=pa.schema(team_schema_fields)),
        "round_events": _schema_rows(build_round_events_bronze_table(), rounds, round_fields),
        "kill_events": _schema_rows(
            build_kill_events_bronze_table(), kills, [pa.field("victim_pos", position)]
        ),
        "damage_events": _schema_rows(build_damage_events_bronze_table(), hits),
    }


def _land(bronze_root: Path, tables: Mapping[str, pa.Table]) -> Path:
    for name, table in tables.items():
        write_bronze_table(bronze_root, name, table)
    return bronze_root


# ---------------------------------------------------------------------------
# The identity repository
# ---------------------------------------------------------------------------


class LineupRepository:
    """The production resolver over the two rosters; ``known`` maps a steam id to its HLTV player id.

    It offers only the reads the step may make, so a write would fail.
    """

    def __init__(self, known: Mapping[int, int]):
        self.known = {str(steam_id): player_id for steam_id, player_id in known.items()}
        self.api = identity_resolution.import_shared_identity_api()

    def load_match_contexts(self, keys, map_names=None):
        api = self.api
        teams = tuple(api.ExpectedTeam(TEAM_IDS[name], name) for name in (ALPHA, BRAVO))
        players = tuple(
            api.ExpectedPlayer(player_id, nickname, TEAM_IDS[team])
            for team, roster in ROSTERS.items()
            for player_id, nickname in roster.items()
        )
        return {
            key: api.MatchIdentityContext(key[0], key[1], teams, players, known_steam_mappings=self.known)
            for key in keys
        }

    def resolve_many(self, requests):
        resolver = self.api.IdentityResolver()
        return {key: resolver.resolve(*request) for key, request in requests.items()}


class _Filled:
    def __init__(self, con, config, report, built):
        self.report = report
        # One entry per identity repository the step built.
        self.built = built
        self._con = con
        self._config = config

    def rows(self, table: str, raw: bool = False) -> List[dict]:
        path = self._config.get_bronze_table_path(table)
        relation = source_relation(self._con, path, WINDOW, WINDOW, raw=raw)
        return self._con.execute(f"SELECT * FROM {relation}").fetch_arrow_table().to_pylist()

    def clan_cells(self, raw: bool = False) -> List[str]:
        cells = []
        for table, columns in (
            ("player_states", ("clan_name",)),
            ("team_states", ("clan_name",)),
            ("kill_events", ("killer_clan_name", "victim_clan_name")),
            ("damage_events", ("attacker_clan_name", "victim_clan_name")),
            ("round_events", ("ct_clan_name", "t_clan_name")),
        ):
            cells += [row[column] for row in self.rows(table, raw=raw) for column in columns]
        return cells


@contextlib.contextmanager
def filled(tmp_path, monkeypatch, tables, known: Optional[Mapping[int, int]] = None):
    config = make_local_config(_land(tmp_path / "bronze", tables))
    repository = LineupRepository(EVERY_PLAYER if known is None else known)
    built = []

    def build(_config, **options):
        built.append(options)
        return repository, {}

    monkeypatch.setattr(identity_resolution, "build_identity_repository", build)
    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start=WINDOW, match_date_end=WINDOW):
        report = fill_demo_team_names(con, config, match_date_start=WINDOW, match_date_end=WINDOW)
        yield _Filled(con, config, report, built)


def _alpha_side_by_start(instances: Sequence[Instance]) -> Dict[int, int]:
    """The side of Alpha in each round instance, by the instance's start tick (as ``bronze_map`` sets it)."""
    return {ordinal * 10_000: instance.alpha_side for ordinal, instance in enumerate(instances, start=1)}


def _team_of(steam_id: int) -> str:
    return ALPHA if steam_id in ALPHA_IDS else BRAVO


def _assert_named(result: _Filled, instances: Sequence[Instance], name=lambda team, round_num: team) -> None:
    """Every player cell carries his team's name, every team cell that of the team on the side in the round
    instance of its row."""
    sides = _alpha_side_by_start(instances)
    for row in result.rows("player_states"):
        assert row["clan_name"] == name(_team_of(row["steam_id_64"]), row["round_num"]), row
    for row in result.rows("team_states"):
        team = team_on(row["team"], sides[row["round_start_tick"]])
        assert row["clan_name"] == name(team, row["round_num"]), row
    for row in result.rows("kill_events"):
        assert (row["killer_clan_name"], row["victim_clan_name"]) == (
            name(ALPHA, row["round_num"]),
            name(BRAVO, row["round_num"]),
        ), row
    for row in result.rows("damage_events"):
        for role in ("attacker", "victim"):
            team = _team_of(row[f"{role}_steam_id"])
            assert row[f"{role}_clan_name"] == name(team, row["round_num"]), row
    for row in result.rows("round_events"):
        alpha_side = sides[row["start_tick"]]
        assert (row["ct_clan_name"], row["t_clan_name"]) == (
            name(team_on(CT, alpha_side), row["round_num"]),
            name(team_on(T, alpha_side), row["round_num"]),
        ), row


# ---------------------------------------------------------------------------
# Filled maps
# ---------------------------------------------------------------------------


def test_a_half_time_side_swap_keeps_each_team_its_name(tmp_path, monkeypatch):
    instances = played(rounds=6, first_half=3)

    with filled(tmp_path, monkeypatch, bronze_map(instances)) as result:
        _assert_named(result, instances)
        assert [(m["match_id"], m["map_partition"]) for m in result.report["filled"]] == [(MATCH, 1)]
        assert sorted(result.report["filled"][0]["team_names"]) == [ALPHA, BRAVO]
        assert result.report["refused"] == []
        # The rows as bronze holds them are still there.
        assert {row["clan_name"] for row in result.rows("player_states", raw=True)} == {""}
        assert {row["killer_clan_name"] for row in result.rows("kill_events", raw=True)} == {""}


def test_a_row_without_a_matching_steam_id_takes_the_name_of_its_side(tmp_path, monkeypatch):
    # Round 5, after the swap: Alpha is on CT.
    rounded = {"round_num": 5, "round_start_count": 5, "round_start_tick": 50_000, "tick": 51_600,
               "killer_steam_id": ROUNDED_ID, "killer_team": CT, "victim_team": T}
    tables = bronze_map(played(), extra_kills=[rounded])

    with filled(tmp_path, monkeypatch, tables) as result:
        (row,) = [row for row in result.rows("kill_events") if row["killer_steam_id"] == ROUNDED_ID]
        assert (row["killer_clan_name"], row["victim_clan_name"]) == (ALPHA, BRAVO)


def restarted(abandoned_ticks: int, replay_ticks: int, rounds: int = 6, first_half: int = 3) -> List[Instance]:
    """Round 2 starts with the sides swapped, is restarted and played again."""
    regular = played(rounds, first_half)
    abandoned = Instance(2, _other(regular[1].alpha_side), ticks=abandoned_ticks, decided=False)
    replay = Instance(2, regular[1].alpha_side, ticks=replay_ticks)
    return [regular[0], abandoned, replay, *regular[2:]]


RESTARTS = [
    pytest.param(1, 3, id="the-replay-is-longer"),
    pytest.param(3, 1, id="the-abandoned-start-is-longer"),
]


@pytest.mark.parametrize("abandoned_ticks, replay_ticks", RESTARTS)
def test_each_start_of_a_restarted_round_takes_the_names_of_its_own_sides(
    tmp_path, monkeypatch, abandoned_ticks, replay_ticks
):
    instances = restarted(abandoned_ticks, replay_ticks)

    with filled(tmp_path, monkeypatch, bronze_map(instances)) as result:
        assert result.report["refused"] == []
        _assert_named(result, instances)


@pytest.mark.parametrize("abandoned_ticks, replay_ticks", RESTARTS)
def test_a_player_state_without_a_matching_steam_id_takes_the_side_of_its_start(
    tmp_path, monkeypatch, abandoned_ticks, replay_ticks
):
    instances = restarted(abandoned_ticks, replay_ticks)
    tables = bronze_map(instances)
    states = tables["player_states"]
    # A player with no steam id, on Alpha's side in every start.
    rows = states.to_pylist()
    rows += [{**row, "steam_id_64": 0, "player_name": "no-id"} for row in rows if row["steam_id_64"] == ALPHA_IDS[0]]
    tables["player_states"] = pa.Table.from_pylist(rows, schema=states.schema)

    with filled(tmp_path, monkeypatch, tables) as result:
        assert result.report["refused"] == []
        names = [row["clan_name"] for row in result.rows("player_states") if row["steam_id_64"] == 0]
        assert names == [ALPHA] * sum(instance.ticks for instance in instances)


def test_a_start_that_holds_only_rows_of_no_player_needs_no_side(tmp_path, monkeypatch):
    # A start of round 1 before the first one with player states, with no team rows and one row that names no one.
    nobody = {"round_num": 1, "round_start_tick": 9_000, "tick": 9_100, "killer_steam_id": None,
              "victim_steam_id": None}

    with filled(tmp_path, monkeypatch, bronze_map(played(), extra_kills=[nobody])) as result:
        assert result.report["refused"] == []
        (row,) = [r for r in result.rows("kill_events") if r["round_start_tick"] == 9_000]
        assert (row["killer_clan_name"], row["victim_clan_name"]) == ("", "")


def test_a_start_without_player_states_takes_its_sides_from_the_rows_that_carry_its_start_tick(
    tmp_path, monkeypatch
):
    # A start of round 1 before the first one with player states, with the sides swapped.
    before = {"round_num": 1, "round_start_tick": 9_000, "tick": 9_100, "killer_team": CT, "victim_team": T}
    tables = bronze_map(played(), extra_kills=[before])
    teams = tables["team_states"]
    rows = teams.to_pylist()
    rows += [{**row, "round_start_tick": 9_000, "tick": 9_100} for row in rows if row["round_start_tick"] == 10_000]
    tables["team_states"] = pa.Table.from_pylist(rows, schema=teams.schema)

    with filled(tmp_path, monkeypatch, tables) as result:
        assert result.report["refused"] == []
        names = {(r["team"], r["clan_name"]) for r in result.rows("team_states") if r["round_start_tick"] == 9_000}
        assert names == {(CT, ALPHA), (T, BRAVO)}


def test_names_that_stop_mid_map_are_carried_forward(tmp_path, monkeypatch):
    # The demo spells both names without the space, and only in rounds 1 and 2.
    spelled = {ALPHA: "AlphaWolves", BRAVO: "BravoHawks"}
    instances = played()
    tables = bronze_map(instances, demo_name=lambda team, r: spelled[team] if r <= 2 else "")

    with filled(tmp_path, monkeypatch, tables) as result:
        _assert_named(result, instances, name=lambda team, r: spelled[team])
        assert sorted(result.report["filled"][0]["team_names"]) == ["AlphaWolves", "BravoHawks"]


def test_a_name_the_demo_has_is_not_overwritten(tmp_path, monkeypatch):
    # Rounds 1 to 3 spell the names without the space, round 4 as the match does, rounds 5 and 6 have none.
    spelled = {ALPHA: "AlphaWolves", BRAVO: "BravoHawks"}

    def demo_name(team, round_num):
        return spelled[team] if round_num <= 3 else team if round_num == 4 else ""

    instances = played()

    with filled(tmp_path, monkeypatch, bronze_map(instances, demo_name=demo_name)) as result:
        assert result.report["refused"] == []
        _assert_named(result, instances, name=lambda team, r: team if r == 4 else spelled[team])


# ---------------------------------------------------------------------------
# Maps that stay blank
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "build, known, reason",
    [
        pytest.param(
            {},
            {**EVERY_PLAYER, ALPHA_IDS[4]: 16},
            "player_of_other_team",
            id="one-player-of-the-other-team",
        ),
        pytest.param(
            {"alpha": ALPHA_IDS[:4], "bravo": BRAVO_IDS[:4]},
            EVERY_PLAYER,
            "too_few_players",
            id="four-a-side",
        ),
        pytest.param(
            {},
            {s: p for s, p in EVERY_PLAYER.items() if s not in ALPHA_IDS[2:]},
            "too_few_identified_players",
            id="two-identified-in-a-group",
        ),
        pytest.param({}, {}, "too_few_identified_players", id="nobody-identified"),
        pytest.param(
            {},
            # Three of each group, all of them players of Alpha's roster of six.
            {**dict(zip(ALPHA_IDS[:3], (1, 2, 3))), **dict(zip(BRAVO_IDS[:3], (4, 5, 6)))},
            "both_groups_one_team",
            id="both-groups-one-team",
        ),
        pytest.param(
            # Both teams are called the same in round 1, so the name belongs to neither.
            {"demo_name": lambda team, r: "mix" if r == 1 else ""},
            EVERY_PLAYER,
            "name_not_of_team",
            id="a-name-of-neither-team",
        ),
        pytest.param(
            # A start of round 6 that has no player states and whose one row names no player of the map.
            {
                "extra_kills": [
                    {
                        "round_num": 6, "round_start_tick": 65_000, "tick": 65_100,
                        "killer_steam_id": ROUNDED_ID, "victim_steam_id": ROUNDED_ID + 1,
                    }
                ]
            },
            EVERY_PLAYER,
            "round_sides_unknown",
            id="a-start-without-player-states",
        ),
        pytest.param(
            {"strays": [(ALPHA_IDS[4], 5), (ALPHA_IDS[4], 6)]},
            EVERY_PLAYER,
            "player_changes_side",
            id="a-player-on-both-sides",
        ),
    ],
)
def test_a_map_that_fails_the_gate_stays_blank(tmp_path, monkeypatch, build, known, reason):
    with filled(tmp_path, monkeypatch, bronze_map(played(), **build), known=known) as result:
        assert result.report["filled"] == []
        assert result.report["refused"] == [{"match_id": MATCH, "map_partition": 1, "reason": reason}]
        assert set(result.clan_cells()) == set(result.clan_cells(raw=True))


def test_a_start_whose_players_disagree_about_its_sides_refuses_the_map(tmp_path, monkeypatch):
    # Two Alpha players are on the other side in round 5 of 14: each keeps to his group in 13 rounds (93 %, enough
    # for a player), but only 8 of the 10 players of that start agree on its sides.
    strays = [(ALPHA_IDS[3], 5), (ALPHA_IDS[4], 5)]

    with filled(tmp_path, monkeypatch, bronze_map(played(rounds=14, first_half=12), strays=strays)) as result:
        assert result.report["filled"] == []
        assert result.report["refused"] == [{"match_id": MATCH, "map_partition": 1, "reason": "round_sides_unknown"}]
        assert set(result.clan_cells()) == {""}


def _event_states(instances: Sequence[Instance], lineup: Sequence[int], standing_still: int) -> pa.Table:
    """Player states at the end of the freeze time and of the round; everyone but ``standing_still`` moves."""
    rows = []
    for ordinal, instance in enumerate(instances, start=1):
        for event_type, offset in (("freeze_time_end", 100), ("round_end", 4000)):
            for steam_id in lineup:
                side = instance.alpha_side if steam_id not in BRAVO_IDS else _other(instance.alpha_side)
                x = 0.0 if steam_id == standing_still else float(offset)
                rows.append(
                    {
                        "match_id": MATCH, "map_partition": 0, "match_date": DAY, "round_num": instance.round_num,
                        "tick": ordinal * 10_000 + offset, "event_type": event_type, "steam_id_64": steam_id,
                        "team": side, "player_name": f"zz-{steam_id % 100}", "clan_name": "",
                        "position": {"x": x, "y": 0.0, "z": 0.0},
                    }
                )
    position = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
    numbers = ("match_id", "map_partition", "round_num", "tick", "steam_id_64", "team")
    fields = [(name, pa.int64()) for name in numbers] + [
        ("match_date", pa.date32()), ("event_type", pa.string()), ("player_name", pa.string()),
        ("clan_name", pa.string()), ("position", position),
    ]
    return pa.Table.from_pylist(rows, schema=pa.schema(fields))


def test_a_coach_is_not_one_of_the_five_players_of_a_team(tmp_path, monkeypatch):
    # A fifth id on Alpha that is in no lineup, has no kill and never moves.
    coach = 76561198000000500
    alpha = (*ALPHA_IDS[:4], coach)
    instances = played()
    tables = bronze_map(instances, alpha=alpha)
    tables["player_event_states"] = _event_states(instances, (*alpha, *BRAVO_IDS), standing_still=coach)

    with filled(tmp_path, monkeypatch, tables) as result:
        assert result.report["refused"] == [{"match_id": MATCH, "map_partition": 1, "reason": "too_few_players"}]


def test_a_coach_beside_five_players_takes_the_name_of_his_team(tmp_path, monkeypatch):
    coach = 76561198000000500
    instances = played()
    tables = bronze_map(instances, alpha=(*ALPHA_IDS, coach))
    tables["player_event_states"] = _event_states(instances, (*ALPHA_IDS, coach, *BRAVO_IDS), standing_still=coach)

    with filled(tmp_path, monkeypatch, tables) as result:
        assert result.report["refused"] == []
        names = {row["clan_name"] for row in result.rows("player_states") if row["steam_id_64"] == coach}
        assert names == {ALPHA}


def test_a_named_map_with_blank_warmup_rows_is_left_alone(tmp_path, monkeypatch):
    instances = [Instance(0, T, decided=False), *played()]
    tables = bronze_map(instances, demo_name=lambda team, r: team if r >= 1 else "")

    with filled(tmp_path, monkeypatch, tables) as result:
        assert result.report == {"candidate_maps": 0, "filled": [], "refused": []}
        assert result.built == []
        assert {row["clan_name"] for row in result.rows("player_states") if row["round_num"] == 0} == {""}


# ---------------------------------------------------------------------------
# A new identity database
# ---------------------------------------------------------------------------


def test_a_map_is_filled_on_an_identity_database_that_has_no_schema_yet(tmp_path, monkeypatch):
    """The step runs before the identity step of a run, so no one has applied the schema on a new deployment."""
    schema = []

    class DatabaseRepository(LineupRepository):
        """Stands for the Postgres repository: its tables exist once ``ensure_schema`` has run."""

        def __init__(self, connect):
            super().__init__(EVERY_PLAYER)
            self._connect = connect

        def ensure_schema(self):
            self._connect()
            schema.append("applied")

        def load_match_contexts(self, keys, map_names=None):
            if not schema:
                raise RuntimeError("relation does not exist")
            return super().load_match_contexts(keys, map_names)

    identity_resolution.import_shared_identity_api()  # puts the shared package on the path
    shared = importlib.import_module("cs_data_pipeline.identity_resolution")
    monkeypatch.setattr(shared, "PostgresIdentityRepository", DatabaseRepository)
    connection = SimpleNamespace(set_session=lambda **_options: None)
    monkeypatch.setitem(sys.modules, "psycopg2", SimpleNamespace(connect=lambda _dsn: connection))
    monkeypatch.setenv("IDENTITY_RESOLUTION_POSTGRES_DSN", "postgresql://identity.invalid/identity")
    config = make_local_config(_land(tmp_path / "bronze", bronze_map(played())))

    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start=WINDOW, match_date_end=WINDOW):
        report = fill_demo_team_names(con, config, match_date_start=WINDOW, match_date_end=WINDOW)

    assert [(m["match_id"], m["map_partition"]) for m in report["filled"]] == [(MATCH, 1)]
    assert report["refused"] == []


# ---------------------------------------------------------------------------
# A window run
# ---------------------------------------------------------------------------


class _StoringRepository(LineupRepository):
    """Also answers the identity step of a run, storing nothing."""

    def run_and_persist_many(self, requests, source_layer, resolver_version):
        return self.resolve_many(requests)


class _Run:
    """The silver run over the bronze map ``tables``, with output under ``root``."""

    def __init__(self, root: Path, monkeypatch, tables: Mapping[str, pa.Table]):
        _land(root / "bronze", tables)
        self.silver = root / "silver"
        config = yaml.safe_load((PIPELINE_DIR / "config_local.yaml").read_text(encoding="utf-8"))
        config["bronze"]["base_path"] = (root / "bronze").as_posix()
        config["delta"]["silver_base_path"] = self.silver.as_posix()
        # The fixture has no economy, flash or other event tables; identity resolution uses those it has.
        config["identity_resolution"].update(strict=False, defer_unresolved_matches=False)
        config["map_name_repair"]["enabled"] = False
        self.config_path = root / "config.yaml"
        self.config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
        repository = _StoringRepository(EVERY_PLAYER)
        monkeypatch.setattr(
            identity_resolution, "build_identity_repository", lambda _config, **_: (repository, {})
        )
        monkeypatch.setattr(runner, "create_duckdb_connection", lambda *a, **k: duckdb.connect(":memory:"))
        # The bronze of these maps lacks tables the run's registries read.
        monkeypatch.setattr(runner, "_require_run_registries", lambda **kwargs: None)

    def __call__(self, window: Optional[str] = WINDOW) -> Dict[str, dict]:
        results = runner.run_pipeline_duckdb(
            config_path=str(self.config_path),
            settings=fake_lake_settings(),
            entity_names=["round_events", "team_states", "kill_events", "dq_rejected_maps"],
            write_output=True,
            output_path=self.silver.as_posix(),
            match_date_from=window,
            match_date_to=window,
        )
        assert {result["status"] for result in results.values()} == {"success"}
        return results

    def rows(self, table: str, sort_columns: Sequence[str] = ()) -> List[dict]:
        return read_back_sorted_rows(self.silver / table, sort_columns)

    def rejections(self) -> List[str]:
        return [row["rejection_reason"] for row in self.rows("dq_rejected_maps")]


def test_a_window_run_publishes_the_map_with_team_ids_and_keeps_its_kill_signatures(tmp_path, monkeypatch):
    # The regular schedule: the sides swap before round 13.
    instances = played(rounds=14, first_half=12)
    run = _Run(tmp_path, monkeypatch, bronze_map(instances))

    def signatures():
        return run.rows("map_kill_signatures", ["match_id", "map_partition"])

    run()  # builds the signature table from the lake
    from_the_lake = signatures()
    results = run()  # computes the window's signatures from the run's copy of bronze

    report = results["dq_rejected_maps"]["stats"]["demo_team_names"]
    assert [(m["match_id"], m["map_partition"]) for m in report["filled"]] == [(MATCH, 1)]
    assert "blank_clan_identity" not in run.rejections()

    sides = _alpha_side_by_start(instances)
    team_rows = run.rows("team_states")
    assert len(team_rows) == 14 * 2 * 2
    for row in team_rows:
        assert row["team_hltv_id"] == TEAM_IDS[team_on(row["team_id"], sides[row["round_start_tick"]])], row

    # The signatures describe bronze: the demo names no team.
    assert [row["clan_names"] for row in signatures()] == [[""]]
    assert signatures() == from_the_lake


@pytest.mark.parametrize("abandoned_ticks, replay_ticks", RESTARTS)
def test_a_restarted_map_gets_the_round_winners_of_the_same_map_with_names(
    tmp_path, monkeypatch, abandoned_ticks, replay_ticks
):
    instances = restarted(abandoned_ticks, replay_ticks, rounds=14, first_half=12)

    def winners(root: Path, **options):
        run = _Run(root, monkeypatch, bronze_map(instances, **options))
        run()
        return [
            (row["round_num"], row["winner_team_id"], row["winner_clan_name"])
            for row in run.rows("round_events", ["round_num"])
        ]

    named = winners(tmp_path / "named", demo_name=lambda team, r: team)

    assert [round_num for round_num, _, _ in named] == list(range(1, 15))
    assert winners(tmp_path / "nameless") == named


def test_a_run_without_a_date_window_fills_nothing(tmp_path, monkeypatch):
    run = _Run(tmp_path, monkeypatch, bronze_map(played()))

    results = run(window=None)

    stats = results["dq_rejected_maps"]["stats"]["demo_team_names"]
    assert stats == {"skipped": True, "reason": "no_date_window"}
    assert run.rejections() == ["blank_clan_identity"]
    assert {row["clan_name"] for row in run.rows("team_states")} == {""}
