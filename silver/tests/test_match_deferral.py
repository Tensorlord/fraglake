"""A match with a player who has no identity is held until he is mapped: marked, with its rows kept.

Expected outcomes are written down from the rules: an observed ID without an HLTV player id blocks when the map
shows that it played; a non-player and a do-not-map id never do; an id without any event state on a map that
has them blocks too, unless it is a sixth or later member of a team. One blocking id defers every map of its
match. A deferred map gets an ``unresolved_player`` row and keeps its rows in the silver tables; only a reason
that makes its rows unusable removes them. The lake tests drive the real ``DuckDBRejectedMapsPipeline`` on tiny
local Delta tables; the identity results are registered as the identity step registers them.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, List, Optional, Tuple

import deltalake
import duckdb
import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import (
    _with_metadata_columns,
    arrow_table,
    build_bomb_events_bronze_table,
    build_damage_events_bronze_table,
    build_economy_events_bronze_table,
    build_kill_events_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)
from silver.pipeline import delta_snapshots
from silver.pipeline.config_loader import load_config
from silver.pipeline.held_match_marking import mark_held_matches
from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY, DuckDBRejectedMapsPipeline
from silver.pipeline.identity_resolution import (
    build_identity_repository,
    collect_observed_players,
    import_shared_identity_api,
    initialize_duckdb_identity_resolution,
    register_identity_map_tables,
    register_identity_observations,
    resolve_and_register_identity_maps,
)
from silver.pipeline.match_deferral import (
    DEFERRED_MATCH_MAPS_SCHEMA,
    MapObservation,
    MapPlayer,
    apply_history,
    held_matches,
    judge_map,
    judge_stored_maps,
    record_history,
)
from silver.pipeline.run_outputs import open_run_outputs
from test_round_instance_filtering import player_event_states_table

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"

D1, D2, D_OTHER = date(2026, 6, 1), date(2026, 6, 2), date(2026, 6, 10)

TEAM_A = (101, 102, 103, 104, 105)
TEAM_B = (201, 202, 203, 204, 205)
UNKNOWN_ID = 999
EXTRA_ID = 777

# State of an id in player_event_states: the three values of is_non_player, or no row at all.
PLAYER, NON_PLAYER, NULL_FLAG, ABSENT = "player", "non_player", "null_flag", "absent"
FLAG_OF_STATE = {PLAYER: False, NON_PLAYER: True, NULL_FLAG: None}


@pytest.fixture(autouse=True)
def _shared_identity_package(monkeypatch):
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(PIPELINE_DIR.parents[1] / "pipeline"))


# ---------------------------------------------------------------------------
# The blocking rule
# ---------------------------------------------------------------------------


def _player(steam_id, clan="Alpha", state=PLAYER, kills=False) -> MapPlayer:
    return MapPlayer(
        steam_id_64=steam_id,
        aliases=(f"nick{steam_id}",),
        clan_names=(clan,) if clan else (),
        has_event_state=state != ABSENT,
        is_non_player=FLAG_OF_STATE.get(state),
        in_kill_events=kills,
    )


def _lineups(team_a: int = 5, team_b: int = 5) -> List[MapPlayer]:
    return [_player(i, "Alpha") for i in TEAM_A[:team_a]] + [_player(i, "Bravo") for i in TEAM_B[:team_b]]


def _judge(players, unresolved, do_not_map=frozenset(), has_event_states=True):
    observation = MapObservation(1, 1, "de_dust2", has_event_states, tuple(players))
    return judge_map(observation, unresolved, do_not_map, str.lower)


@pytest.mark.parametrize(
    "state, kills, has_event_states, blocks",
    [
        pytest.param(PLAYER, False, True, True, id="flagged-as-player"),
        pytest.param(NON_PLAYER, False, True, False, id="non-player"),
        pytest.param(NON_PLAYER, True, True, False, id="non-player-with-kill"),
        pytest.param(NULL_FLAG, True, True, True, id="flag-unknown-with-kill-or-death"),
        pytest.param(NULL_FLAG, False, True, False, id="flag-unknown-without-kill-or-death"),
        pytest.param(ABSENT, True, False, True, id="no-event-states-on-the-map-with-kill"),
        pytest.param(ABSENT, False, False, False, id="no-event-states-on-the-map-without-kill"),
        pytest.param(ABSENT, False, True, True, id="no-state-row-on-a-map-that-has-them"),
        pytest.param(ABSENT, True, True, True, id="no-state-row-with-kill"),
    ],
)
def test_blocking_rule_of_one_unresolved_id(state, kills, has_event_states, blocks):
    # Alpha has four other players, so nothing is surplus.
    players = _lineups(team_a=4) + [_player(UNKNOWN_ID, "Alpha", state, kills)]

    verdict = _judge(players, {UNKNOWN_ID: "unresolved"}, has_event_states=has_event_states)

    assert [p.steam_id_64 for p, _ in verdict.blocking] == ([UNKNOWN_ID] if blocks else [])
    assert verdict.surplus_let_through == ()


def test_loser_of_a_conflict_blocks_and_the_resolved_winner_does_not():
    verdict = _judge(_lineups() + [_player(UNKNOWN_ID)], {UNKNOWN_ID: "conflict"})

    assert [(p.steam_id_64, reason) for p, reason in verdict.blocking] == [(UNKNOWN_ID, "conflict")]


def test_do_not_map_id_does_not_block():
    verdict = _judge(_lineups() + [_player(UNKNOWN_ID)], {UNKNOWN_ID: "unresolved"}, do_not_map={UNKNOWN_ID})

    assert verdict.blocking == ()


@pytest.mark.parametrize(
    "players, clan, surplus",
    [
        pytest.param(_lineups(), "Alpha", True, id="team-already-has-five"),
        pytest.param(_lineups(team_a=4), "Alpha", False, id="team-has-four"),
        pytest.param(_lineups(), None, True, id="team-unknown-both-have-five"),
        pytest.param(_lineups(team_b=4), None, False, id="team-unknown-one-has-four"),
    ],
)
def test_a_sixth_member_without_states_kills_or_deaths_is_let_through(players, clan, surplus):
    verdict = _judge(players + [_player(EXTRA_ID, clan, ABSENT)], {EXTRA_ID: "unresolved"})

    assert verdict.surplus_let_through == ((EXTRA_ID,) if surplus else ())
    assert [p.steam_id_64 for p, _ in verdict.blocking] == ([] if surplus else [EXTRA_ID])


def test_non_players_and_do_not_map_ids_do_not_count_as_players_of_a_team():
    players = _lineups(team_a=3) + [
        _player(301, "Alpha", NON_PLAYER),
        _player(302, "Alpha", PLAYER),  # declared do-not-map: a coach who walks
        _player(303, "Alpha", PLAYER),
        _player(EXTRA_ID, "Alpha", ABSENT),
    ]

    verdict = _judge(players, {EXTRA_ID: "unresolved"}, do_not_map={302})

    assert [p.steam_id_64 for p, _ in verdict.blocking] == [EXTRA_ID]


@pytest.mark.parametrize("state, kills", [(PLAYER, False), (ABSENT, True)])
def test_the_surplus_exception_does_not_cover_an_id_with_a_state_row_or_a_kill(state, kills):
    verdict = _judge(_lineups() + [_player(UNKNOWN_ID, "Alpha", state, kills)], {UNKNOWN_ID: "unresolved"})

    assert [p.steam_id_64 for p, _ in verdict.blocking] == [UNKNOWN_ID]
    assert verdict.surplus_let_through == ()


# ---------------------------------------------------------------------------
# The history of held matches
# ---------------------------------------------------------------------------

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 7, 2, tzinfo=timezone.utc)
T2 = datetime(2026, 7, 3, tzinfo=timezone.utc)
BLOCKING = [{"steam_id_64": UNKNOWN_ID, "names": ["x"], "reason": "unresolved"}]


def _held(day=D1, reasons=("unresolved_player",), maps=(1,), blocking=BLOCKING) -> dict:
    return {
        "match_date": day,
        "rejection_reasons": list(reasons),
        "map_partitions": list(maps),
        "blocking_players": list(blocking),
    }


def test_history_keeps_one_record_per_match_and_holding_period():
    opened = apply_history([], {10: _held()}, D1, D1, T0)
    still_held = apply_history(opened, {10: _held()}, D1, D1, T1)
    released = apply_history(still_held, {}, D1, D1, T1)
    held_again = apply_history(released, {10: _held()}, D1, D1, T2)

    assert [(r["held_since"], r["released_at"]) for r in opened] == [(T0, None)]
    assert still_held == opened
    assert [(r["held_since"], r["released_at"]) for r in released] == [(T0, T1)]
    assert [(r["held_since"], r["released_at"]) for r in held_again] == [(T0, T1), (T2, None)]


def test_a_waiting_record_takes_the_current_reasons_maps_and_blocking_ids():
    opened = apply_history([], {10: _held(maps=(1, 2, 3))}, D1, D1, T0)

    (record,) = apply_history(opened, {10: _held(reasons=("foreign_demo",), maps=(2,), blocking=())}, D1, D1, T1)

    assert (record["held_since"], record["released_at"]) == (T0, None)
    assert record["rejection_reasons"] == ["foreign_demo"]
    assert record["map_partitions"] == [2]
    assert record["blocking_players"] == []


def test_a_run_of_another_window_releases_nothing():
    opened = apply_history([], {10: _held()}, D1, D1, T0)

    assert apply_history(opened, {}, D2, D_OTHER, T1) == opened


def test_the_history_created_by_another_run_meanwhile_keeps_that_runs_records(tmp_path, monkeypatch):
    """Runs of other windows write the same history table; one may create it between check and write."""
    path = str(tmp_path / "deferred_match_history")
    now = datetime(2026, 6, 20, tzinfo=timezone.utc)
    real_write = deltalake.write_deltalake
    other_runs_write = []

    def write_after_the_other_run(table_or_uri, data, **kwargs):
        if not other_runs_write:
            other_runs_write.append(True)
            record_history(path, {20: _held(D_OTHER)}, D_OTHER, D_OTHER, now)
        return real_write(table_or_uri, data, **kwargs)

    monkeypatch.setattr(deltalake, "write_deltalake", write_after_the_other_run)

    record_history(path, {10: _held(D1)}, D1, D1, now)

    records = DeltaTable(path).to_pyarrow_table().to_pylist()
    assert sorted((r["match_id"], r["match_date"], r["released_at"]) for r in records) == [
        (10, D1, None),
        (20, D_OTHER, None),
    ]


def test_every_match_with_a_rejected_map_is_held_with_its_reasons_and_maps():
    def row(match_id, partition, reason):
        return {"match_id": match_id, "map_partition": partition, "match_date": D1, "rejection_reason": reason}

    rows = [
        row(10, 2, "unresolved_player"),
        row(10, 1, "unresolved_player"),
        row(10, 1, "blank_clan_identity"),
        row(20, 3, "mislabelled_map_name"),
    ]

    assert held_matches(rows, {10: BLOCKING}) == {
        10: _held(reasons=("blank_clan_identity", "unresolved_player"), maps=(1, 2)),
        20: _held(reasons=("mislabelled_map_name",), maps=(3,), blocking=()),
    }


# ---------------------------------------------------------------------------
# The silver run
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Seat:
    """One observed id of a map: what silver holds about it and whether identity resolution mapped it."""

    steam_id: int
    clan: str = "Alpha"
    state: str = PLAYER
    kills: bool = False
    mapped: bool = True


def _seats(*extra: Seat, team_a: int = 5) -> Tuple[Seat, ...]:
    lineups = [Seat(i, "Alpha", kills=True) for i in TEAM_A[:team_a]] + [Seat(i, "Bravo", kills=True) for i in TEAM_B]
    return (*lineups, *extra)


BLOCKER = Seat(UNKNOWN_ID, mapped=False)

Maps = Dict[Tuple[int, int], Tuple[date, Tuple[Seat, ...]]]


def _three_map_match_and_a_clean_match() -> Maps:
    return {
        (10, 1): (D1, _seats()),
        (10, 2): (D1, _seats(BLOCKER)),
        (10, 3): (D1, _seats()),
        (20, 1): (D1, _seats()),
    }


KEY_FIELDS = [("match_id", pa.int64()), ("map_partition", pa.int64()), ("match_date", pa.date32())]
SILVER_SCHEMAS = {
    "match_metadata": pa.schema(KEY_FIELDS),
    "round_events": pa.schema(
        KEY_FIELDS
        + [
            ("round_num", pa.int64()),
            ("ct_clan_name", pa.string()),
            ("t_clan_name", pa.string()),
            ("winner_clan_name", pa.string()),
            ("winner_team_id", pa.int64()),
            ("round_end_reason_name", pa.string()),
        ]
    ),
    "kill_events": pa.schema(
        KEY_FIELDS
        + [
            ("killer_clan_name", pa.string()),
            ("victim_clan_name", pa.string()),
            ("killer_steam_id", pa.int64()),
            ("victim_steam_id", pa.int64()),
            ("killer_team_id", pa.int64()),
            ("victim_team_id", pa.int64()),
            ("is_suicide", pa.bool_()),
            ("is_team_kill", pa.bool_()),
            ("weapon", pa.string()),
        ]
    ),
    "player_event_states": pa.schema(KEY_FIELDS + [("steam_id_64", pa.int64()), ("is_non_player", pa.bool_())]),
    # A purged table that neither the detection nor the deferral reads.
    "team_states": pa.schema(KEY_FIELDS + [("payload", pa.string())]),
}


def _silver_rows(maps: Maps, blank_clan_maps) -> Dict[str, List[dict]]:
    rows: Dict[str, List[dict]] = {name: [] for name in SILVER_SCHEMAS}
    for (match_id, partition), (day, seats) in maps.items():
        key = {"match_id": match_id, "map_partition": partition, "match_date": day}
        rows["match_metadata"].append(key)
        rows["team_states"].append({**key, "payload": "x"})
        rows["round_events"].append(
            {
                **key,
                "round_num": 1,
                "ct_clan_name": "" if (match_id, partition) in blank_clan_maps else "Alpha",
                "t_clan_name": "Bravo",
                "winner_clan_name": "Bravo",
                "winner_team_id": 2,
                "round_end_reason_name": "TWin",
            }
        )
        for seat in seats:
            if seat.state != ABSENT:
                rows["player_event_states"].append(
                    {**key, "steam_id_64": seat.steam_id, "is_non_player": FLAG_OF_STATE[seat.state]}
                )
            if seat.kills:
                rows["kill_events"].append(
                    {
                        **key,
                        "killer_clan_name": "Alpha",
                        "victim_clan_name": "Bravo",
                        "killer_steam_id": seat.steam_id,
                        "victim_steam_id": TEAM_B[0] if seat.steam_id != TEAM_B[0] else TEAM_A[0],
                        "killer_team_id": 2,
                        "victim_team_id": 3,
                        "is_suicide": False,
                        "is_team_kill": False,
                        "weapon": "ak47",
                    }
                )
    return rows


class FakeRepository:
    def __init__(self, do_not_map=()):
        self.do_not_map = set(do_not_map)

    def load_do_not_map_entries(self, steam_ids):
        return {steam_id: object() for steam_id in steam_ids if int(steam_id) in self.do_not_map}


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.set_switch(True)

    def set_switch(self, on: bool) -> None:
        config = make_local_config(self.bronze_root, self.silver_root)
        self.config = replace(
            config, identity_resolution=replace(config.identity_resolution, defer_unresolved_matches=on)
        )

    def build(self, maps: Maps, root: Optional[Path] = None, blank_clan_maps=()) -> None:
        """Rebuild the silver tables of the window from scratch, as a run does before the rejected maps."""
        root = root or self.silver_root
        for name, rows in _silver_rows(maps, blank_clan_maps).items():
            write_deltalake(
                str(root / name),
                pa.Table.from_pylist(rows, schema=SILVER_SCHEMAS[name]),
                mode="overwrite",
                partition_by=["match_date"],
            )

    def run(self, maps: Maps, start=D1, end=D1, repository=None, output_path=None, identity=True):
        con = duckdb.connect(":memory:")
        if identity:
            _register_identity(con, maps)
        pipeline = DuckDBRejectedMapsPipeline(
            con,
            self.config,
            identity_repository=repository or FakeRepository(),
            match_date_start=start.isoformat(),
            match_date_end=end.isoformat(),
        )
        pipeline.run(write_output=True, output_path=str(output_path) if output_path else None)
        return pipeline

    def run_holding(self, maps: Maps, start=D1, end=D1, window_copy_directory=None) -> DuckDBRejectedMapsPipeline:
        """A window run as the runner makes it: the silver rows are held by the run and committed after the
        verdicts."""
        con = duckdb.connect(":memory:")
        _register_identity(con, maps)
        with open_run_outputs(
            match_date_start=start.isoformat(),
            match_date_end=end.isoformat(),
            window_copy_directory=window_copy_directory,
        ) as outputs:
            for name, rows in _silver_rows(maps, ()).items():
                path = self.config.get_silver_table_path(name)
                outputs.table(path, owner=name, partition_by=["match_date"]).append(
                    pa.Table.from_pylist(rows, schema=SILVER_SCHEMAS[name])
                )
            pipeline = DuckDBRejectedMapsPipeline(
                con,
                self.config,
                identity_repository=FakeRepository(),
                match_date_start=start.isoformat(),
                match_date_end=end.isoformat(),
                run_outputs=outputs,
            )
            pipeline.run(write_output=True)
            outputs.commit().raise_first()
        return pipeline

    def rows(self, table: str, root: Optional[Path] = None) -> Optional[List[dict]]:
        path = str((root or self.silver_root) / table)
        if not DeltaTable.is_deltatable(path):
            return None
        return DeltaTable(path).to_pyarrow_table().to_pylist()

    def maps_in(self, table: str, root: Optional[Path] = None) -> set:
        return {(r["match_id"], r["map_partition"]) for r in self.rows(table, root)}

    def verdicts(self, root: Optional[Path] = None) -> set:
        return {
            (r["match_id"], r["map_partition"], r["rejection_reason"]) for r in self.rows("dq_rejected_maps", root)
        }


def _register_identity(con, maps: Maps) -> None:
    api = import_shared_identity_api()
    player_rows, observed, names = [], {}, {}
    for key, (_day, seats) in maps.items():
        names[key] = "de_dust2"
        for seat in seats:
            observed.setdefault(key, []).append(
                api.ObservedPlayer(
                    steam_id_64=str(seat.steam_id),
                    aliases=(f"nick{seat.steam_id}",),
                    clan_names=(seat.clan,) if seat.clan else (),
                )
            )
            player_rows.append(
                {
                    "match_id": key[0],
                    "map_partition": key[1],
                    "steam_id_64": seat.steam_id,
                    "hltv_player_id": seat.steam_id if seat.mapped else None,
                    "hltv_team_id": None,
                    "canonical_nickname": None,
                    "status": "confirmed" if seat.mapped else "unresolved",
                    "method": "known_steam_id" if seat.mapped else "unresolved",
                    "score": 1.0 if seat.mapped else 0.0,
                }
            )
    register_identity_map_tables(con, player_rows, [])
    register_identity_observations(con, observed, names)


@pytest.fixture()
def lake(tmp_path: Path) -> _Lake:
    return _Lake(tmp_path)


MATCH_10 = {(10, 1), (10, 2), (10, 3)}
DEFERRED_VERDICTS = {(10, partition, "unresolved_player") for partition in (1, 2, 3)}


def test_one_blocking_id_marks_every_map_of_the_match_and_keeps_its_rows(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)

    pipeline = lake.run(maps)

    assert lake.verdicts() == DEFERRED_VERDICTS
    for table in SILVER_SCHEMAS:
        assert lake.maps_in(table) == MATCH_10 | {(20, 1)}, table
    assert len(lake.rows("player_event_states")) == 41  # ten per map and the blocking id
    assert pipeline.stats["purged_maps"] == 0
    (row,) = lake.rows("deferred_match_maps")
    assert (row["match_id"], row["map_partition"], row["match_date"], row["map_name"]) == (10, 2, D1, "de_dust2")
    assert row["blocking_players"] == [{"steam_id_64": UNKNOWN_ID, "names": ["nick999"], "reason": "unresolved"}]
    assert len(row["observed_players"]) == 11
    (record,) = lake.rows("deferred_match_history")
    assert (record["match_id"], record["released_at"]) == (10, None)
    assert pipeline.stats["deferral"] == {
        "deferred_matches": 1,
        "blocking_steam_ids": 1,
        "surplus_ids_let_through": 0,
    }


def test_the_deferral_tables_are_created_with_the_silver_table_properties(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)

    lake.run(maps)

    manifest = yaml.safe_load((PIPELINE_DIR / "delta_table_properties.yaml").read_text(encoding="utf-8"))
    for table in ("deferred_match_maps", "deferred_match_history"):
        configuration = DeltaTable(str(lake.silver_root / table)).metadata().configuration
        assert configuration == manifest["properties"], table


def test_a_date_with_only_deferred_matches_keeps_its_rows(lake):
    maps = {key: value for key, value in _three_map_match_and_a_clean_match().items() if key[0] == 10}
    lake.build(maps)

    lake.run(maps)

    for table in SILVER_SCHEMAS:
        assert lake.maps_in(table) == MATCH_10, table
    assert lake.verdicts() == DEFERRED_VERDICTS


def test_rerun_after_the_blocking_id_resolves_leaves_no_deferral_row(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)
    lake.run(maps)
    (held,) = lake.rows("deferred_match_history")

    maps[(10, 2)] = (D1, _seats(replace(BLOCKER, mapped=True)))
    lake.build(maps)
    lake.run(maps)

    assert lake.rows("deferred_match_maps") == []
    assert lake.verdicts() == set()
    assert lake.maps_in("round_events") == MATCH_10 | {(20, 1)}
    (record,) = lake.rows("deferred_match_history")
    assert record["held_since"] == held["held_since"]
    assert record["released_at"] is not None


def test_a_deferral_row_of_a_map_without_non_players_holds_an_empty_list(lake):
    maps = _three_map_match_and_a_clean_match()
    for _run in ("creates the table", "replaces its rows"):
        lake.build(maps)
        lake.run(maps)

        (row,) = lake.rows("deferred_match_maps")
        assert row["non_player_steam_ids"] == []


def test_a_do_not_map_entry_publishes_the_match(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)

    lake.run(maps, repository=FakeRepository(do_not_map={UNKNOWN_ID}))

    assert lake.verdicts() == set()
    assert lake.maps_in("team_states") == MATCH_10 | {(20, 1)}
    assert lake.rows("deferred_match_history") is None


def test_a_surplus_id_is_let_through_and_counted(lake):
    maps = {(20, 1): (D1, _seats(Seat(EXTRA_ID, state=ABSENT, mapped=False)))}
    lake.build(maps)

    pipeline = lake.run(maps)

    assert lake.verdicts() == set()
    assert pipeline.stats["deferral"]["surplus_ids_let_through"] == 1


def test_a_map_rejected_with_its_rows_removed_is_not_judged(lake):
    maps = {(10, 1): (D1, _seats()), (10, 80): (D1, _seats(BLOCKER))}
    lake.build(maps)

    lake.run(maps)

    assert lake.verdicts() == {(10, 80, "partition_out_of_range")}
    assert lake.maps_in("team_states") == {(10, 1)}


def test_a_map_rejected_with_its_rows_kept_is_judged_and_carries_both_reasons(lake):
    maps = {(10, 1): (D1, _seats(BLOCKER))}
    lake.build(maps, blank_clan_maps={(10, 1)})

    lake.run(maps)

    assert lake.verdicts() == {(10, 1, "blank_clan_identity"), (10, 1, "unresolved_player")}
    assert lake.maps_in("round_events") == {(10, 1)}


@pytest.mark.parametrize("window_run", [False, True], ids=["purged-after-the-commits", "left-out-of-the-commit"])
def test_a_held_map_with_a_reason_that_purges_is_still_purged(lake, window_run):
    maps = {(10, 1): (D1, _seats(BLOCKER)), (10, 80): (D1, _seats())}

    if window_run:
        lake.run_holding(maps)
    else:
        lake.build(maps)
        lake.run(maps)

    assert lake.verdicts() == {
        (10, 1, "unresolved_player"),
        (10, 80, "unresolved_player"),
        (10, 80, "partition_out_of_range"),
    }
    for table in SILVER_SCHEMAS:
        assert lake.maps_in(table) == {(10, 1)}, table


def test_a_second_judgement_of_the_kept_rows_gives_the_same_verdicts(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)
    lake.run(maps)

    lake.run(maps)  # nothing is rebuilt: the run reads the rows the first one kept

    assert lake.verdicts() == DEFERRED_VERDICTS
    for table in SILVER_SCHEMAS:
        assert lake.maps_in(table) == MATCH_10 | {(20, 1)}, table
    assert len(lake.rows("deferred_match_maps")) == 1
    assert len(lake.rows("deferred_match_history")) == 1


def test_switch_on_without_an_identity_map_fails_before_any_write(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)

    with pytest.raises(RuntimeError, match="no identity map"):
        lake.run(maps, identity=False)

    assert lake.rows("dq_rejected_maps") is None
    assert lake.rows("deferred_match_maps") is None
    assert lake.maps_in("round_events") == MATCH_10 | {(20, 1)}


def test_a_run_that_dies_after_the_deferral_rows_is_completed_by_the_rerun(lake, monkeypatch):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)
    real_write = delta_snapshots.write_deltalake

    def die_on_rejected_maps(path, data, **kwargs):
        if str(path).rstrip("/").endswith("dq_rejected_maps"):
            raise ValueError("died")
        return real_write(path, data, **kwargs)

    monkeypatch.setattr(delta_snapshots, "write_deltalake", die_on_rejected_maps)
    with pytest.raises(ValueError, match="died"):
        lake.run(maps)

    # deferred_match_maps is committed on its own; nothing is purged and no history is recorded yet.
    assert len(lake.rows("deferred_match_maps")) == 1
    assert lake.maps_in("round_events") == MATCH_10 | {(20, 1)}
    assert lake.rows("deferred_match_history") is None

    monkeypatch.setattr(delta_snapshots, "write_deltalake", real_write)
    lake.build(maps)
    lake.run(maps)

    assert lake.verdicts() == DEFERRED_VERDICTS
    assert lake.maps_in("round_events") == MATCH_10 | {(20, 1)}
    assert len(lake.rows("deferred_match_maps")) == 1
    assert len(lake.rows("deferred_match_history")) == 1


def test_a_run_with_an_output_path_leaves_the_configured_prefix_unchanged(lake, tmp_path):
    maps = _three_map_match_and_a_clean_match()
    scratch = tmp_path / "scratch"
    lake.build(maps)
    lake.build(maps, root=scratch)
    versions = {name: DeltaTable(str(lake.silver_root / name)).version() for name in SILVER_SCHEMAS}

    lake.run(maps, output_path=scratch)

    assert {name: DeltaTable(str(lake.silver_root / name)).version() for name in SILVER_SCHEMAS} == versions
    for table in ("dq_rejected_maps", "deferred_match_maps", "deferred_match_history"):
        assert lake.rows(table) is None, table
        assert lake.rows(table, scratch), table


def test_switch_off_creates_no_deferral_table(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)
    lake.set_switch(False)

    lake.run(maps, identity=False)

    assert lake.verdicts() == set()
    assert lake.rows("deferred_match_maps") is None
    assert lake.rows("deferred_match_history") is None


def test_switch_off_after_a_deferral_empties_the_window_and_releases_the_match(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)
    lake.run(maps)
    lake.set_switch(False)
    lake.build(maps)

    lake.run(maps)

    assert lake.rows("deferred_match_maps") == []
    assert lake.maps_in("round_events") == MATCH_10 | {(20, 1)}
    (record,) = lake.rows("deferred_match_history")
    assert record["released_at"] is not None


# ---------------------------------------------------------------------------
# The history of matches held for any reason
# ---------------------------------------------------------------------------


def _reject_as_foreign_demo(lake: _Lake, *keys: Tuple[int, int]) -> None:
    """List maps as rejected by hand, a reason that is not about a player. No key: an empty list."""
    lake.config.get_entity_config("dq_rejected_maps").data_quality["manually_rejected_maps"] = [
        {
            "match_id": match_id,
            "map_partition": partition,
            "match_date": D1.isoformat(),
            "rejection_reason": "foreign_demo",
            "reason": "demo of another match",
        }
        for match_id, partition in keys
    ]


def _record_state(record: dict) -> tuple:
    return (
        record["match_id"],
        record["rejection_reasons"],
        record["map_partitions"],
        [player["steam_id_64"] for player in record["blocking_players"]],
    )


@pytest.mark.parametrize("switch_on", [True, False])
def test_a_map_rejected_for_another_reason_opens_one_record_that_a_rerun_keeps(lake, switch_on):
    maps = {(10, 1): (D1, _seats()), (10, 2): (D1, _seats()), (20, 1): (D1, _seats())}
    lake.set_switch(switch_on)
    _reject_as_foreign_demo(lake, (10, 2))
    lake.build(maps)

    lake.run(maps, identity=switch_on)

    (record,) = lake.rows("deferred_match_history")
    assert _record_state(record) == (10, ["foreign_demo"], [2], [])
    assert record["released_at"] is None
    version = DeltaTable(str(lake.silver_root / "deferred_match_history")).version()

    lake.build(maps)
    lake.run(maps, identity=switch_on)

    assert lake.rows("deferred_match_history") == [record]
    assert DeltaTable(str(lake.silver_root / "deferred_match_history")).version() == version


def test_a_match_stays_held_until_no_map_of_it_is_rejected_or_deferred(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.build(maps)
    lake.run(maps)
    (opened,) = lake.rows("deferred_match_history")
    assert _record_state(opened) == (10, ["unresolved_player"], [1, 2, 3], [UNKNOWN_ID])

    # The blocking map is rejected for another reason: it is not judged any more, but it still holds the match.
    _reject_as_foreign_demo(lake, (10, 2))
    lake.build(maps)
    lake.run(maps)

    (record,) = lake.rows("deferred_match_history")
    assert _record_state(record) == (10, ["foreign_demo"], [2], [])
    assert (record["held_since"], record["released_at"]) == (opened["held_since"], None)
    assert lake.rows("deferred_match_maps") == []

    _reject_as_foreign_demo(lake)
    maps[(10, 2)] = (D1, _seats(replace(BLOCKER, mapped=True)))
    lake.build(maps)
    lake.run(maps)

    (released,) = lake.rows("deferred_match_history")
    assert _record_state(released) == _record_state(record)
    assert released["held_since"] == opened["held_since"]
    assert released["released_at"] is not None


def test_the_history_of_a_rejected_map_follows_the_output_path(lake, tmp_path):
    maps = {(10, 1): (D1, _seats())}
    scratch = tmp_path / "scratch"
    lake.set_switch(False)
    _reject_as_foreign_demo(lake, (10, 1))
    lake.build(maps, root=scratch)

    lake.run(maps, identity=False, output_path=scratch)

    assert lake.rows("deferred_match_history") is None
    (record,) = lake.rows("deferred_match_history", scratch)
    assert _record_state(record) == (10, ["foreign_demo"], [1], [])


# ---------------------------------------------------------------------------
# Judging a stored map again
# ---------------------------------------------------------------------------


class ResolvingRepository(FakeRepository):
    """Answers ``resolve_many`` with no HLTV player id for ``unmapped``."""

    def __init__(self, unmapped):
        super().__init__()
        self.unmapped = set(unmapped)

    def load_match_contexts(self, keys, map_names=None):
        self.map_names = map_names
        return {key: f"context {key}" for key in keys}

    def resolve_many(self, requests):
        self.requests = requests
        return {
            key: SimpleNamespace(
                player_resolutions=tuple(
                    SimpleNamespace(
                        steam_id_64=player.steam_id_64,
                        hltv_player_id=None if int(player.steam_id_64) in self.unmapped else 1,
                        method="unresolved",
                    )
                    for player in players
                )
            )
            for key, (_context, players, _teams) in requests.items()
        }


def test_a_stored_map_gets_the_verdict_of_the_silver_run(lake):
    surplus = Seat(EXTRA_ID, state=ABSENT, mapped=False)
    maps = {(10, 1): (D1, _seats(BLOCKER, surplus))}
    lake.build(maps)
    lake.run(maps)
    rows = lake.rows("deferred_match_maps")

    repository = ResolvingRepository(unmapped={UNKNOWN_ID, EXTRA_ID})
    verdict = judge_stored_maps(rows, repository)[(10, 1)]

    assert [p.steam_id_64 for p, _ in verdict.blocking] == [UNKNOWN_ID]
    assert verdict.surplus_let_through == (EXTRA_ID,)
    assert repository.map_names == {(10, 1): "de_dust2"}
    _context, players, teams = repository.requests[(10, 1)]
    assert {int(p.steam_id_64) for p in players} == {*TEAM_A, *TEAM_B, UNKNOWN_ID, EXTRA_ID}
    assert sorted(team.raw_name for team in teams) == ["Alpha", "Bravo"]
    assert judge_stored_maps(rows, ResolvingRepository(unmapped={EXTRA_ID}))[(10, 1)].blocking == ()


# ---------------------------------------------------------------------------
# The identity step and the switch
# ---------------------------------------------------------------------------


def test_identity_step_registers_what_the_resolver_was_given():
    api = import_shared_identity_api()
    con = duckdb.connect(":memory:")
    con.execute(
        """
CREATE TEMP TABLE kill_source AS
SELECT 1::BIGINT AS match_id, 1::BIGINT AS map_partition, 'de_nuke' AS map_name, 2::BIGINT AS round_num,
       111::BIGINT AS killer_steam_id, 'first' AS killer_name, 'Alpha' AS killer_clan_name,
       222::BIGINT AS victim_steam_id, 'second' AS victim_name, 'Bravo' AS victim_clan_name
FROM range(30)
"""
    )

    class Repository:
        def load_match_context(self, match_id, map_partition, map_name=None):
            return api.MatchIdentityContext(match_id, map_partition, expected_teams=(), expected_players=())

        def run_and_persist(self, context, players, teams, source_layer, resolver_version):
            return api.IdentityResolver().resolve(context, players, teams)

    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))

    resolve_and_register_identity_maps(con, config, Repository(), {"kill_events": "kill_source"})

    assert con.execute("SELECT * FROM _identity_observations ORDER BY steam_id_64").fetchall() == [
        (1, 1, 111, ["first"], ["Alpha"], "de_nuke"),
        (1, 1, 222, ["second"], ["Bravo"], "de_nuke"),
    ]


def test_with_deferral_on_a_non_strict_run_without_identity_still_fails(monkeypatch):
    monkeypatch.delenv("IDENTITY_RESOLUTION_POSTGRES_DSN", raising=False)
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config = replace(config, identity_resolution=replace(config.identity_resolution, strict=False))

    with pytest.raises(RuntimeError, match="missing_dsn"):
        initialize_duckdb_identity_resolution(duckdb.connect(":memory:"), config)


@pytest.mark.parametrize("name", ["config.yaml", "config_local.yaml"])
def test_the_checked_in_configs_defer_unresolved_matches(name):
    assert load_config(str(PIPELINE_DIR / name)).identity_resolution.defer_unresolved_matches is True


def test_the_switch_is_required_while_identity_resolution_is_enabled(tmp_path):
    raw = yaml.safe_load((PIPELINE_DIR / "config_local.yaml").read_text(encoding="utf-8"))
    del raw["identity_resolution"]["defer_unresolved_matches"]
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")

    with pytest.raises(ValueError, match="defer_unresolved_matches"):
        load_config(str(path))

    raw["identity_resolution"]["enabled"] = False
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    assert load_config(str(path)).identity_resolution.defer_unresolved_matches is None


# ---------------------------------------------------------------------------
# A window run: purged maps are never written, held maps are
# ---------------------------------------------------------------------------


def _sorted_rows(lake: _Lake, table: str, without: Tuple[str, ...] = (), root: Optional[Path] = None) -> List[str]:
    return sorted(repr(sorted((k, v) for k, v in row.items() if k not in without)) for row in lake.rows(table, root))


def _with_a_rejected_map() -> Maps:
    """The deferred match, a clean match, and a map number that is out of range."""
    return {**_three_map_match_and_a_clean_match(), (30, 80): (D1, _seats())}


def test_a_window_run_writes_held_maps_and_leaves_purged_maps_out_of_its_one_commit(lake, tmp_path):
    maps = _with_a_rejected_map()
    (tmp_path / "purged").mkdir()
    purged = _Lake(tmp_path / "purged")
    purged.build(maps)
    purged.run(maps)
    copies = tmp_path / "copies"

    lake.run_holding(maps, window_copy_directory=str(copies))

    assert lake.verdicts() == DEFERRED_VERDICTS | {(30, 80, "partition_out_of_range")}
    assert lake.verdicts() == purged.verdicts()
    assert lake.maps_in("deferred_match_maps") == {(10, 2)}
    for table in SILVER_SCHEMAS:
        assert lake.maps_in(table) == MATCH_10 | {(20, 1)}, table
        assert DeltaTable(str(lake.silver_root / table)).version() == 0, table
        assert _sorted_rows(lake, table) == _sorted_rows(purged, table), table
    # The local copy of the window, which gold reads, holds what the lake holds (every row here is of the window).
    for table in (*SILVER_SCHEMAS, "dq_rejected_maps", "deferred_match_maps"):
        assert _sorted_rows(lake, table, root=copies) == _sorted_rows(lake, table), table
    for table, run_time in (("deferred_match_maps", "written_at"), ("deferred_match_history", "held_since")):
        assert _sorted_rows(lake, table, (run_time,)) == _sorted_rows(purged, table, (run_time,)), table


def test_the_run_that_releases_a_match_writes_its_rows(lake):
    maps = _three_map_match_and_a_clean_match()
    lake.run_holding(maps)

    maps[(10, 2)] = (D1, _seats(replace(BLOCKER, mapped=True)))
    lake.run_holding(maps)

    assert lake.verdicts() == set()
    for table in SILVER_SCHEMAS:
        assert lake.maps_in(table) == MATCH_10 | {(20, 1)}, table
        assert DeltaTable(str(lake.silver_root / table)).version() == 1, table
    (record,) = lake.rows("deferred_match_history")
    assert record["released_at"] is not None


# ---------------------------------------------------------------------------
# Marking already built silver: held matches are marked without a rebuild
# ---------------------------------------------------------------------------

SECOND_UNKNOWN_ID = 888
# Noon, so that the day of the build is 06-02 in the time zone of any DuckDB session.
BUILT = datetime(2026, 6, 2, 12, 0, tzinfo=timezone.utc)
# Rounds in which every id appears in the economy rows: more rows than a dominant clan needs.
EVIDENCE_ROUNDS = range(2, 27)


class OverrideRepository:
    """Identity data without any HLTV roster: an id has a player only through an override."""

    def __init__(self, *mapped: int):
        self.overrides = {}
        self.do_not_map = set()
        for steam_id in mapped:
            self.map_player(steam_id)

    def map_player(self, steam_id: int) -> None:
        api = import_shared_identity_api()
        self.overrides[str(steam_id)] = api.ManualPlayerOverride(str(steam_id), hltv_player_id=steam_id)

    def load_match_contexts(self, keys, map_names=None):
        api = import_shared_identity_api()
        return {key: api.MatchIdentityContext(key[0], key[1], (), ()) for key in keys}

    def resolve_many(self, requests):
        api = import_shared_identity_api()
        return {
            key: api.IdentityResolver().resolve(replace(context, player_overrides=self.overrides), players, teams)
            for key, (context, players, teams) in requests.items()
        }

    def declare_not_a_player(self, steam_id: int) -> None:
        self.do_not_map.add(str(steam_id))

    def load_do_not_map_entries(self, steam_ids):
        return {steam_id: object() for steam_id in steam_ids if steam_id in self.do_not_map}


def _with_columns(name: str, *columns) -> pa.Schema:
    return pa.schema(list(SILVER_SCHEMAS[name]) + list(columns))


BUILT_SCHEMAS = {
    "match_metadata": _with_columns(
        "match_metadata", ("map_name", pa.string()), ("transformation_timestamp", pa.timestamp("us", tz="UTC"))
    ),
    "player_event_states": _with_columns("player_event_states", ("player_hltv_id", pa.int32())),
    "kill_events": _with_columns(
        "kill_events",
        ("round_num", pa.int64()),
        ("killer_name", pa.string()),
        ("victim_name", pa.string()),
        ("killer_hltv_id", pa.int32()),
        ("victim_hltv_id", pa.int32()),
    ),
    "economy_events": pa.schema(
        KEY_FIELDS
        + [
            ("round_num", pa.int64()),
            ("player_steam_id", pa.int64()),
            ("player_name", pa.string()),
            ("player_clan_name", pa.string()),
            ("player_hltv_id", pa.int32()),
        ]
    ),
    "team_states": SILVER_SCHEMAS["team_states"],
}


def build_silver_history(lake: _Lake, maps: Maps, built: Optional[datetime] = BUILT) -> None:
    """Silver as a build that held nothing left it: every map, with the names identity evidence is read from and
    the player id of every seat that was mapped then."""
    rows = _silver_rows(maps, ())
    hltv = {
        (key, seat.steam_id): seat.steam_id if seat.mapped else None
        for key, (_day, seats) in maps.items()
        for seat in seats
    }

    def key_of(row):
        return row["match_id"], row["map_partition"]

    rows["match_metadata"] = [
        {**row, "map_name": "de_dust2", "transformation_timestamp": built} for row in rows["match_metadata"]
    ]
    rows["player_event_states"] = [
        {**row, "player_hltv_id": hltv[(key_of(row), row["steam_id_64"])]} for row in rows["player_event_states"]
    ]
    rows["kill_events"] = [
        {
            **row,
            "round_num": 2,
            "killer_name": f"nick{row['killer_steam_id']}",
            "victim_name": f"nick{row['victim_steam_id']}",
            "killer_hltv_id": hltv[(key_of(row), row["killer_steam_id"])],
            "victim_hltv_id": hltv[(key_of(row), row["victim_steam_id"])],
        }
        for row in rows["kill_events"]
    ]
    rows["economy_events"] = [
        {
            "match_id": match_id,
            "map_partition": partition,
            "match_date": day,
            "round_num": round_num,
            "player_steam_id": seat.steam_id,
            "player_name": f"nick{seat.steam_id}",
            "player_clan_name": seat.clan,
            "player_hltv_id": hltv[((match_id, partition), seat.steam_id)],
        }
        for (match_id, partition), (day, seats) in maps.items()
        for seat in seats
        for round_num in EVIDENCE_ROUNDS
    ]
    for name, schema in BUILT_SCHEMAS.items():
        write_deltalake(
            str(lake.silver_root / name),
            pa.Table.from_pylist(rows[name], schema=schema),
            mode="overwrite",
            partition_by=["match_date"],
        )


def _history_maps() -> Maps:
    """Matches 10 (three maps) and 30 wait for one id, match 40 for another. Match 20 is clean; it has an id
    without a player in silver that the repository of ``_history_repository`` resolves. Match 50 lies after the
    marked range."""
    maps = _three_map_match_and_a_clean_match()
    maps[(20, 1)] = (D1, _seats(Seat(EXTRA_ID, mapped=False)))
    maps[(30, 1)] = (D2, _seats(BLOCKER))
    maps[(40, 1)] = (D2, _seats(Seat(SECOND_UNKNOWN_ID, mapped=False)))
    maps[(50, 1)] = (D_OTHER, _seats(BLOCKER))
    return maps


def _history_repository() -> OverrideRepository:
    return OverrideRepository(*TEAM_A, *TEAM_B, EXTRA_ID)


def _mark(lake: _Lake, repository, apply: bool = False) -> dict:
    con = duckdb.connect(":memory:")
    return mark_held_matches(con, repository, lake.config, str(lake.silver_root), D1, D2, apply=apply)


MARKED_TABLES = ("dq_rejected_maps", "deferred_match_maps", "deferred_match_history")


def _versions(lake: _Lake) -> Dict[str, Optional[int]]:
    """The Delta version of every silver table; None for one that does not exist."""
    return {
        name: DeltaTable(str(lake.silver_root / name)).version()
        if DeltaTable.is_deltatable(str(lake.silver_root / name))
        else None
        for name in (*BUILT_SCHEMAS, *MARKED_TABLES)
    }


def _write_rejected(lake: _Lake, *rows: Tuple[int, int, date, str]) -> None:
    schema = pa.schema(KEY_FIELDS + [("rejection_reason", pa.string())])
    names = schema.names
    write_deltalake(
        str(lake.silver_root / "dq_rejected_maps"),
        pa.Table.from_pylist([dict(zip(names, row)) for row in rows], schema=schema),
        partition_by=["match_date"],
    )


def _unresolved_verdicts(lake: _Lake) -> set:
    return {(match_id, partition) for match_id, partition, reason in lake.verdicts() if reason == "unresolved_player"}


HELD_HISTORY_MAPS = {(10, 1), (10, 2), (10, 3), (30, 1), (40, 1)}


def test_a_dry_run_reports_the_held_matches_and_writes_nothing(lake):
    build_silver_history(lake, _history_maps())
    before = _versions(lake)

    report = _mark(lake, _history_repository())

    assert _versions(lake) == before
    assert report["applied"] is False
    assert report["held_matches"] == [
        {"match_id": 10, "match_date": "2026-06-01", "map_partitions": [1, 2, 3], "blocking_steam_ids": [999]},
        {"match_id": 30, "match_date": "2026-06-02", "map_partitions": [1], "blocking_steam_ids": [999]},
        {"match_id": 40, "match_date": "2026-06-02", "map_partitions": [1], "blocking_steam_ids": [888]},
    ]
    assert (report["held_match_count"], report["held_map_count"]) == (3, 5)
    assert report["held_dates"] == ["2026-06-01", "2026-06-02"]
    assert report["blocking_ids"] == [
        {"steam_id_64": 999, "names": ["nick999"], "reasons": ["unresolved"], "waiting_matches": 2},
        {"steam_id_64": 888, "names": ["nick888"], "reasons": ["unresolved"], "waiting_matches": 1},
    ]
    assert report["unfilled_maps"] == [
        {"match_id": 20, "map_partition": 1, "match_date": "2026-06-01", "steam_ids": [EXTRA_ID]}
    ]
    assert report["new_rows"] == {"deferred_match_maps": 3, "dq_rejected_maps": 5}


def test_apply_adds_to_the_three_tables_only_and_keeps_the_rows_of_other_reasons(lake):
    build_silver_history(lake, _history_maps())
    # Map (10, 4) was rejected with its rows removed: silver holds it only in this table.
    others = (
        (10, 3, D1, "blank_clan_identity"),
        (10, 4, D1, "foreign_demo"),
        (20, 1, D1, "mislabelled_map_name"),
    )
    _write_rejected(lake, *others)
    history = str(lake.silver_root / "deferred_match_history")
    earlier = {
        "match_date": D1,
        "rejection_reasons": ["foreign_demo"],
        "map_partitions": [4],
        "blocking_players": [],
    }
    # Match 60 waits for a map this marking does not know: it must stay waiting.
    record_history(history, {10: earlier, 60: earlier}, D1, D2, BUILT)
    opened = {record["match_id"]: record for record in lake.rows("deferred_match_history")}
    before = _versions(lake)

    report = _mark(lake, _history_repository(), apply=True)

    assert report["applied"] is True
    assert lake.verdicts() == {(match_id, partition, reason) for match_id, partition, _day, reason in others} | {
        (match_id, partition, "unresolved_player") for match_id, partition in HELD_HISTORY_MAPS | {(10, 4)}
    }
    deferred = {(row["match_id"], row["map_partition"]): row for row in lake.rows("deferred_match_maps")}
    assert set(deferred) == {(10, 2), (30, 1), (40, 1)}
    # Dated to the last build of the date, not to the day of marking.
    assert {row["written_at"] for row in deferred.values()} == {BUILT}
    assert [player["steam_id_64"] for player in deferred[(10, 2)]["blocking_players"]] == [UNKNOWN_ID]
    records = {record["match_id"]: record for record in lake.rows("deferred_match_history")}
    assert set(records) == {10, 30, 40, 60}
    assert records[60] == opened[60]
    assert _record_state(records[10]) == (
        10,
        ["blank_clan_identity", "foreign_demo", "unresolved_player"],
        [1, 2, 3, 4],
        [UNKNOWN_ID],
    )
    assert records[10]["held_since"] == opened[10]["held_since"]
    assert _record_state(records[30]) == (30, ["unresolved_player"], [1], [UNKNOWN_ID])
    assert records[30]["released_at"] is None
    after = _versions(lake)
    assert {name for name in after if after[name] != before[name]} == set(MARKED_TABLES)


def test_a_second_apply_adds_nothing(lake):
    build_silver_history(lake, _history_maps())
    repository = _history_repository()
    _mark(lake, repository, apply=True)
    before = _versions(lake)

    report = _mark(lake, repository, apply=True)

    assert _versions(lake) == before
    assert report["new_rows"] == {"deferred_match_maps": 0, "dq_rejected_maps": 0}
    assert report["held_match_count"] == 3


def test_apply_judges_again_and_leaves_a_match_released_since_the_dry_run(lake):
    build_silver_history(lake, _history_maps())
    repository = _history_repository()
    assert _mark(lake, repository)["held_match_count"] == 3

    repository.map_player(UNKNOWN_ID)
    report = _mark(lake, repository, apply=True)

    assert report["held_match_count"] == 1
    assert _unresolved_verdicts(lake) == {(40, 1)}


@pytest.mark.parametrize("table", ["dq_rejected_maps", "deferred_match_history"])
def test_a_marking_that_dies_between_its_writes_is_completed_by_the_next_apply(lake, monkeypatch, table):
    build_silver_history(lake, _history_maps())
    repository = _history_repository()
    real_write = deltalake.write_deltalake

    def die(target, data, **kwargs):
        if str(target).rstrip("/").endswith(table):
            raise ValueError("died")
        return real_write(target, data, **kwargs)

    monkeypatch.setattr(deltalake, "write_deltalake", die)
    with pytest.raises(ValueError, match="died"):
        _mark(lake, repository, apply=True)
    assert len(lake.rows("deferred_match_maps")) == 3
    assert lake.rows("deferred_match_history") is None

    monkeypatch.setattr(deltalake, "write_deltalake", real_write)
    _mark(lake, repository, apply=True)

    assert _unresolved_verdicts(lake) == HELD_HISTORY_MAPS
    assert len(lake.rows("dq_rejected_maps")) == len(HELD_HISTORY_MAPS)
    assert len(lake.rows("deferred_match_maps")) == 3
    assert {record["match_id"] for record in lake.rows("deferred_match_history")} == {10, 30, 40}


@pytest.mark.parametrize("failing", ["load_match_contexts", "resolve_many", "load_do_not_map_entries"])
def test_an_unreachable_identity_database_writes_nothing(lake, failing):
    build_silver_history(lake, _history_maps())
    before = _versions(lake)
    repository = _history_repository()

    def unreachable(*_args, **_kwargs):
        raise ConnectionError("identity database unreachable")

    setattr(repository, failing, unreachable)

    with pytest.raises(ConnectionError):
        _mark(lake, repository, apply=True)

    assert _versions(lake) == before


def test_marking_needs_the_silver_maps_and_their_build_time(lake):
    with pytest.raises(RuntimeError, match="no silver match_metadata"):
        _mark(lake, _history_repository(), apply=True)

    build_silver_history(lake, _history_maps(), built=None)
    before = _versions(lake)

    with pytest.raises(RuntimeError, match="transformation_timestamp"):
        _mark(lake, _history_repository(), apply=True)

    assert _versions(lake) == before


@pytest.mark.parametrize("table", ["dq_rejected_maps", "deferred_match_maps"])
def test_a_retry_of_a_committed_marking_append_adds_nothing(lake, monkeypatch, table):
    build_silver_history(lake, _history_maps())
    real_write = deltalake.write_deltalake
    failed = []

    def commit_then_fail(target, data, **kwargs):
        real_write(target, data, **kwargs)
        if str(target).rstrip("/").endswith(table) and not failed:
            failed.append(target)
            raise OSError("connection lost after the commit")

    monkeypatch.setattr(deltalake, "write_deltalake", commit_then_fail)

    _mark(lake, _history_repository(), apply=True)

    assert failed
    assert len(lake.rows("dq_rejected_maps")) == len(HELD_HISTORY_MAPS)
    assert len(lake.rows("deferred_match_maps")) == 3


def test_a_grouped_evidence_relation_counts_the_silver_rows_it_stands_for():
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE economy (match_id BIGINT, map_partition BIGINT, round_num BIGINT, player_steam_id BIGINT, "
        "player_name VARCHAR, player_clan_name VARCHAR, identity_row_count BIGINT)"
    )
    # A dominant clan needs 20 rows: these two stand for 20.
    con.execute("INSERT INTO economy VALUES (1, 1, 2, 101, 'a', 'Alpha', 19), (1, 1, 3, 101, 'a', 'Alpha', 1)")

    (player,) = collect_observed_players(con, {"economy_events": "economy"})[(1, 1)]

    assert player.clan_names == ("Alpha",)
    assert player.evidence["dominant_clan"]["total_count"] == 20


# ---------------------------------------------------------------------------
# Marking silver as the silver writers write it: every table it reads, with the writers' own columns
# ---------------------------------------------------------------------------

WRITTEN_DAY = date(2026, 4, 11)
MAPPED_ID, KILLER_ID = 111, 222
# One id per table that nothing else holds: it is found only when that table is read.
PLANTER_ID, CARRIER_ID, DEFUSER_ID = 301, 302, 303
ATTACKER_ID, FLASHER_ID, THROWER_ID, SHOOTER_ID, BUYER_ID = 304, 305, 306, 307, 308
UNMAPPED_AT_BUILD = [
    KILLER_ID,
    PLANTER_ID,
    CARRIER_ID,
    DEFUSER_ID,
    ATTACKER_ID,
    FLASHER_ID,
    THROWER_ID,
    SHOOTER_ID,
    BUYER_ID,
]
# The names and clans of the two players of the kill_events fixture, then of the ids above.
PLAYERS = {
    MAPPED_ID: ("killerA", "ClanA"),
    KILLER_ID: ("killerB", "ClanB"),
    **{steam_id: (f"nick{steam_id}", "ClanA") for steam_id in UNMAPPED_AT_BUILD[1:]},
}
WRITTEN_TABLES = (
    "match_metadata",
    "player_event_states",
    "kill_events",
    "damage_events",
    "economy_events",
    "flash_events",
    "grenade_events",
    "weapon_fire_events",
    "bomb_pickup_drop_events",
    "bomb_plant_events",
    "bomb_defuses",
)


def _bronze_rows(template: pa.Table, *changes: dict) -> pa.Table:
    """One row per entry of ``changes``: the first row of ``template`` with those values, in round 2 (identity
    evidence does not count round 1)."""
    table = template.take(pa.array([0] * len(changes)))
    for name in ("round_num", *changes[0]):
        index = table.schema.get_field_index(name)
        field = table.schema.field(index)
        values = [2 if name == "round_num" else change[name] for change in changes]
        table = table.set_column(index, field, pa.array(values, type=field.type))
    return table


def _role(role: str, steam_id: int) -> dict:
    name, clan = PLAYERS[steam_id]
    return {f"{role}_steam_id": steam_id, f"{role}_name": name, f"{role}_clan_name": clan}


POSITION = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
ORIGIN, ELSEWHERE = {"x": 0.0, "y": 0.0, "z": 0.0}, {"x": 100.0, "y": 100.0, "z": 0.0}


def _event_table(columns: dict) -> pa.Table:
    """A one-row bronze event table of the columns every event has and ``columns`` (name: (type, value))."""
    every_event = {
        "tick": (pa.int64(), 100),
        "match_id": (pa.int64(), 1),
        "map_partition": (pa.int64(), 1),
        "match_date": (pa.date32(), WRITTEN_DAY),
        "round_num": (pa.int64(), 2),
        "round_start_count": (pa.int64(), 1),
        "game_time": (pa.float64(), 10.0),
        "round_start_tick": (pa.int64(), 0),
    }
    columns = {**every_event, **columns}
    rows = {name: [value] for name, (_type, value) in columns.items()}
    types = {name: column_type for name, (column_type, _value) in columns.items()}
    _with_metadata_columns(rows, types, 1)
    return arrow_table(rows, types)


def _player_columns(role: str, steam_id: int) -> dict:
    name, clan = PLAYERS[steam_id]
    return {
        f"{role}_steam_id": (pa.int64(), steam_id),
        f"{role}_name": (pa.string(), name),
        f"{role}_clan_name": (pa.string(), clan),
        f"{role}_team": (pa.int64(), 2),
    }


def _bronze_event_tables() -> Dict[str, pa.Table]:
    """Bronze of one map, with the columns the parser writes for each identity role."""
    bomb_events = (("plant", PLANTER_ID), ("pickup", CARRIER_ID), ("defuse", DEFUSER_ID))
    return {
        "kill_events": _bronze_rows(build_kill_events_bronze_table(), {}),
        "damage_events": _bronze_rows(
            build_damage_events_bronze_table(), {**_role("attacker", ATTACKER_ID), **_role("victim", MAPPED_ID)}
        ),
        "economy_events": _bronze_rows(
            build_economy_events_bronze_table(), {**_role("player", BUYER_ID), "item_type": 303}
        ),
        "bomb_events": _bronze_rows(
            build_bomb_events_bronze_table(),
            *({**_role("player", steam_id), "event_type": event_type} for event_type, steam_id in bomb_events),
        ),
        "flash_events": _event_table(
            {
                **_player_columns("flasher", FLASHER_ID),
                **_player_columns("flashed", MAPPED_ID),
                "flasher_pos": (POSITION, ORIGIN),
                "flashed_pos": (POSITION, ELSEWHERE),
                "flash_duration_raw": (pa.float64(), 2.5),
            }
        ),
        "grenade_events": _event_table(
            {
                **_player_columns("thrower", THROWER_ID),
                "projectile_id": (pa.int64(), 1),
                "grenade_type": (pa.int64(), 1),
                "throw_position": (POSITION, ORIGIN),
                "explode_position": (POSITION, ELSEWHERE),
            }
        ),
        "weapon_fire_events": _event_table(
            {
                **_player_columns("shooter", SHOOTER_ID),
                "shooter_view_x": (pa.float64(), 0.0),
                "shooter_view_y": (pa.float64(), 0.0),
                "weapon_type": (pa.int64(), 303),
                "weapon_class": (pa.int64(), 4),
                "ammo_in_clip": (pa.int64(), 30),
                "ammo_reserve": (pa.int64(), 90),
            }
        ),
        "player_event_states": player_event_states_table(),
    }


def build_written_silver(lake: _Lake, root: Path) -> None:
    """Silver of one map written by the silver entity pipelines, built when only ``MAPPED_ID`` had a player."""

    def write(entity: str, bronze_root: Path) -> None:
        config = make_local_config(bronze_root)
        config.data_quality.clan_name_cleaning["enabled"] = False
        con = duckdb.connect(":memory:")
        register_identity_map_tables(
            con,
            [
                {
                    "match_id": 1,
                    "map_partition": 1,
                    "steam_id_64": steam_id,
                    "hltv_player_id": steam_id if steam_id == MAPPED_ID else None,
                }
                for steam_id in PLAYERS
            ],
            [],
        )
        DUCKDB_PIPELINE_REGISTRY[entity](con, config).run(write_output=True, output_path=str(lake.silver_root))

    events = root / "event_bronze"
    tables = _bronze_event_tables()
    for name, table in tables.items():
        write_bronze_table(events, name, table)
    write_authoritative_player_states(
        events,
        [
            {
                "match_id": 1,
                "map_partition": 1,
                "match_date": WRITTEN_DAY,
                "player_name": name,
                "clan_name": clan,
                "steam_id_64": steam_id,
            }
            for steam_id, (name, clan) in PLAYERS.items()
        ],
    )
    for name in tables:
        write(name, events)
    # Apart from the events: with bronze round_events beside them the writers would renumber their rounds.
    rounds = root / "round_bronze"
    write_bronze_table(rounds, "round_events", build_round_events_bronze_table())
    write("match_metadata", rounds)


class _RecordingConnection:
    """A DuckDB connection that keeps the statements it was given."""

    def __init__(self, con):
        self.con = con
        self.statements: List[str] = []

    def execute(self, sql, *args):
        self.statements.append(sql)
        return self.con.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self.con, name)


def _mark_written(lake: _Lake, repository, apply: bool = False, con=None) -> dict:
    return mark_held_matches(
        con or duckdb.connect(":memory:"),
        repository,
        lake.config,
        str(lake.silver_root),
        WRITTEN_DAY,
        WRITTEN_DAY,
        apply=apply,
    )


def test_marking_finds_the_blocking_ids_of_every_table_the_silver_writers_write(lake, tmp_path):
    build_written_silver(lake, tmp_path)

    report = _mark_written(lake, OverrideRepository(MAPPED_ID))

    assert report["held_matches"] == [
        {
            "match_id": 1,
            "match_date": "2026-04-11",
            "map_partitions": [1],
            "blocking_steam_ids": UNMAPPED_AT_BUILD,
        }
    ]
    assert {entry["steam_id_64"]: entry["names"] for entry in report["blocking_ids"]} == {
        steam_id: [PLAYERS[steam_id][0]] for steam_id in UNMAPPED_AT_BUILD
    }


def test_marking_reports_the_null_ids_of_written_silver_that_resolve_today(lake, tmp_path):
    build_written_silver(lake, tmp_path)

    report = _mark_written(lake, OverrideRepository(*PLAYERS))

    assert report["held_matches"] == []
    assert report["unfilled_maps"] == [
        {"match_id": 1, "map_partition": 1, "match_date": "2026-04-11", "steam_ids": UNMAPPED_AT_BUILD}
    ]


@pytest.mark.parametrize("apply", [False, True])
def test_marking_reads_each_silver_table_from_the_lake_once(lake, tmp_path, apply):
    build_written_silver(lake, tmp_path)
    # Both tables that an apply appends to are there, with a row of another map.
    _write_rejected(lake, (2, 1, WRITTEN_DAY, "mislabelled_map_name"))
    other_map = {
        "match_id": 2,
        "map_partition": 1,
        "match_date": WRITTEN_DAY,
        "blocking_players": [],
        "non_player_steam_ids": [],
        "has_event_states": False,
        "observed_players": [],
        "written_at": BUILT,
    }
    write_deltalake(
        str(lake.silver_root / "deferred_match_maps"),
        pa.Table.from_pylist([other_map], schema=DEFERRED_MATCH_MAPS_SCHEMA),
        partition_by=["match_date"],
    )
    con = _RecordingConnection(duckdb.connect(":memory:"))

    _mark_written(lake, OverrideRepository(MAPPED_ID), apply=apply, con=con)

    # Schema calls aside.
    reads = [sql for sql in con.statements if "delta_scan(" in sql and not sql.startswith("DESCRIBE")]
    # A temp table holds the rows; a view would read the lake again at every query of it.
    assert all(sql.startswith("CREATE OR REPLACE TEMP TABLE") for sql in reads)
    tables = (*WRITTEN_TABLES, "dq_rejected_maps", "deferred_match_maps")
    assert {
        table: sum(sql.count(f"delta_scan('{lake.silver_root}/{table}')") for sql in reads) for table in tables
    } == {table: 1 for table in tables}
    assert len(lake.rows("dq_rejected_maps")) == (2 if apply else 1)
    assert len(lake.rows("deferred_match_maps")) == (2 if apply else 1)


def test_a_read_only_identity_repository_applies_no_schema_and_opens_read_only_sessions(monkeypatch):
    statements, sessions = [], []

    class Cursor:
        description = []

        def execute(self, sql, params=None):
            statements.append(sql)

        def fetchall(self):
            return []

    class Connection:
        def set_session(self, **options):
            sessions.append(options)

        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setitem(sys.modules, "psycopg2", SimpleNamespace(connect=lambda _dsn: Connection()))
    monkeypatch.setenv("IDENTITY_RESOLUTION_POSTGRES_DSN", "postgresql://identity.invalid/identity")
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))

    repository, _stats = build_identity_repository(config, read_only=True)
    repository.load_do_not_map_entries(["1"])

    assert sessions == [{"readonly": True}]
    (statement,) = statements
    assert statement.lstrip().upper().startswith("SELECT")
