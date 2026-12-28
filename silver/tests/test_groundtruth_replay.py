"""Tests of the read-only ground-truth replay on hand-built mini silver and HLTV data.

Every expected number comes from the scoreboard and map score written down in ``valid_case`` (the
ground truth, derived by hand from the kill list), never from the replay's own output. Each negative
case is the valid case with one change.
"""

from __future__ import annotations

import copy
import hashlib
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb
import pytest
import yaml
from cs_platform_common.lake_access import LAKE_SECRET_NAME, LakeConnectionError, LakeSettingsError
from cs_platform_common.redaction import Secret

from silver.groundtruth_replay import ConfigError, parse_config, run_replay
from silver.groundtruth_replay.report import UnsafeOutputLocation
from silver.groundtruth_replay.session import ReadOnlySession, WriteRefused, open_session
from silver.groundtruth_replay.sources import SourceSchemaError

MATCH = 5000
MAP_NAME = "mirage"
TEAM_A, TEAM_B = 100, 200

SCHEMAS: Dict[str, Dict[str, str]] = {
    "kill_events": {
        "match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "tick": "BIGINT",
        "event_id": "VARCHAR", "round_start_tick": "BIGINT", "killer_steam_id": "BIGINT",
        "victim_steam_id": "BIGINT", "killer_hltv_id": "INTEGER", "victim_hltv_id": "INTEGER",
        "weapon": "VARCHAR", "is_suicide": "BOOLEAN", "is_team_kill": "BOOLEAN",
    },
    "round_events": {
        "match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "start_tick": "BIGINT",
        "end_tick": "BIGINT", "ct_score": "INTEGER", "t_score": "INTEGER", "winner_team_id": "INTEGER",
        "round_end_reason_name": "VARCHAR", "event_id": "VARCHAR",
        "map_incomplete": "BOOLEAN", "map_incomplete_reason": "VARCHAR", "winner_source": "VARCHAR",
    },
    "match_metadata": {
        "match_id": "BIGINT", "map_partition": "BIGINT", "map_name": "VARCHAR",
        "team1_hltv_id": "INTEGER", "team2_hltv_id": "INTEGER", "tick_base_reset": "BOOLEAN",
    },
    "dq_rejected_maps": {"match_id": "BIGINT", "map_partition": "BIGINT", "rejection_reason": "VARCHAR"},
    "player_event_states": {
        "match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "steam_id_64": "BIGINT",
        "team_id": "INTEGER", "player_team_hltv_id": "INTEGER",
    },
    "weapon_fire_events": {
        "match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "tick": "BIGINT",
        "round_start_tick": "BIGINT",
    },
}
HLTV_SCHEMAS: Dict[str, Dict[str, str]] = {
    "player_map_performances": {
        "match_hltv_id": "BIGINT", "map_order": "BIGINT", "map_name": "VARCHAR",
        "player_hltv_id": "BIGINT", "kd": "VARCHAR",
    },
    "matches": {"hltv_match_id": "BIGINT", "best_of": "INTEGER", "team1_score": "INTEGER", "team2_score": "INTEGER"},
    "player_steam_identities": {"steam_id_64": "BIGINT", "hltv_player_id": "BIGINT"},
}

# Kill list of the valid map: (round, killer, victim). Players 1-5 are team A, 6-10 team B;
# steam id n has HLTV id n + 10. Team A wins rounds 1, 2 and 4 on CT, team B wins round 3.
KILLS = [
    (1, 1, 6), (1, 2, 7), (1, 8, 1), (1, 3, 9), (1, 4, 10),
    (2, 1, 6), (2, 2, 7), (2, 3, 8), (2, 9, 2), (2, 4, 9),
    (3, 6, 1), (3, 7, 2), (3, 8, 3), (3, 9, 4), (3, 10, 5),
    (4, 1, 6), (4, 2, 7), (4, 3, 8), (4, 4, 9), (4, 5, 10),
]
# HLTV scoreboard (K-D) of players 1..10, counted by hand from KILLS.
SCOREBOARD = ["3-2", "3-2", "3-1", "3-1", "1-1", "1-3", "1-3", "2-2", "2-3", "1-2"]
ROUND_SCORES = [(1, 0), (2, 0), (2, 1), (3, 1)]
ROUND_WINNERS = [(3, "CTWin"), (3, "CTWin"), (2, "TerroristsWin"), (3, "CTWin")]


def round_start(round_num: int) -> int:
    return 1000 * round_num


@dataclass
class Case:
    tables: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    hltv: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    tally_exceptions: Optional[List[Dict[str, Any]]] = None
    prelive_tables: List[str] = field(default_factory=lambda: ["kill_events"])

    def kill(self, round_num, killer, victim, tick, round_start_tick=None, map_partition=1, **overrides):
        row = {
            "match_id": MATCH, "map_partition": map_partition, "round_num": round_num, "tick": tick,
            "event_id": f"k{len(self.tables['kill_events'])}", "round_start_tick": round_start(round_num) if round_start_tick is None else round_start_tick,
            "killer_steam_id": killer, "victim_steam_id": victim,
            "killer_hltv_id": None if killer is None else killer + 10,
            "victim_hltv_id": None if victim is None else victim + 10,
            "weapon": "ak47", "is_suicide": False, "is_team_kill": False,
        }
        row.update(overrides)
        self.tables["kill_events"].append(row)


def valid_case() -> Case:
    case = Case()
    case.tables["kill_events"] = []
    for index, (round_num, killer, victim) in enumerate(KILLS):
        case.kill(round_num, killer, victim, round_start(round_num) + 100 + index)
    case.tables["round_events"] = [
        {
            "match_id": MATCH, "map_partition": 1, "round_num": number, "start_tick": round_start(number),
            "end_tick": round_start(number) + 900, "ct_score": ROUND_SCORES[number - 1][0],
            "t_score": ROUND_SCORES[number - 1][1], "winner_team_id": ROUND_WINNERS[number - 1][0],
            "round_end_reason_name": ROUND_WINNERS[number - 1][1], "event_id": f"r{number}",
            "map_incomplete": False, "map_incomplete_reason": None, "winner_source": "score_progression",
        }
        for number in range(1, 5)
    ]
    case.tables["match_metadata"] = [
        {"match_id": MATCH, "map_partition": 1, "map_name": MAP_NAME, "team1_hltv_id": TEAM_A, "team2_hltv_id": TEAM_B,
         "tick_base_reset": False}
    ]
    case.tables["dq_rejected_maps"] = [{"match_id": 1, "map_partition": 1, "rejection_reason": "blank_clan_identity"}]
    pes = []
    for number in range(1, 5):
        for player in range(1, 11):
            on_team_a = player <= 5
            pes.append(
                {
                    "match_id": MATCH, "map_partition": 1, "round_num": number, "steam_id_64": player,
                    "team_id": 3 if on_team_a else 2, "player_team_hltv_id": TEAM_A if on_team_a else TEAM_B,
                }
            )
    case.tables["player_event_states"] = pes
    case.tables["weapon_fire_events"] = [
        {"match_id": MATCH, "map_partition": 1, "round_num": 1, "tick": 1050, "round_start_tick": 1000}
    ]
    case.hltv["player_map_performances"] = [
        {
            "match_hltv_id": MATCH, "map_order": 1, "map_name": "Mirage", "player_hltv_id": player + 10,
            "kd": SCOREBOARD[player - 1],
        }
        for player in range(1, 11)
    ]
    case.hltv["matches"] = [{"hltv_match_id": MATCH, "best_of": 1, "team1_score": 3, "team2_score": 1}]
    case.hltv["player_steam_identities"] = [{"steam_id_64": 999, "hltv_player_id": 99}]
    return case


def _write_table(path: Path, schema: Dict[str, str], rows: List[Dict[str, Any]], fmt: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    columns = ", ".join(f"{name} {kind}" for name, kind in schema.items())
    connection.execute(f"CREATE TABLE t ({columns})")
    if rows:
        placeholders = ", ".join("?" for _ in schema)
        connection.executemany(f"INSERT INTO t VALUES ({placeholders})", [[row.get(name) for name in schema] for row in rows])
    target = str(path).replace("\\", "/")
    if fmt == "parquet":
        connection.execute(f"COPY t TO '{target}' (FORMAT parquet)")
    else:
        connection.execute(f"COPY t TO '{target}' (FORMAT csv, HEADER)")
    connection.close()


def materialize(case: Case, root: Path, *, shuffle_seed: Optional[int] = None, threads: int = 2):
    """Write the case as a scratch parquet silver plus HLTV csv files and return the typed config."""

    silver = root / "silver"
    for table, schema in SCHEMAS.items():
        rows = copy.deepcopy(case.tables.get(table, []))
        if shuffle_seed is not None:
            random.Random(shuffle_seed).shuffle(rows)
        _write_table(silver / table / "part.parquet", schema, rows, "parquet")
    hltv = root / "hltv"
    for name, schema in HLTV_SCHEMAS.items():
        rows = copy.deepcopy(case.hltv.get(name, []))
        if shuffle_seed is not None:
            random.Random(shuffle_seed).shuffle(rows)
        _write_table(hltv / f"{name}.csv", schema, rows, "csv")
    exceptions_path = None
    if case.tally_exceptions is not None:
        exceptions_path = root / "tally_exceptions.yaml"
        exceptions_path.write_text(yaml.safe_dump({"maps": case.tally_exceptions}), encoding="utf-8")
    raw = {
        "silver": {"base_uri": str(silver).replace("\\", "/"), "lake_prefix": None, "format": "parquet"},
        "hltv": {
            "player_map_performances": str(hltv / "player_map_performances.csv").replace("\\", "/"),
            "matches": str(hltv / "matches.csv").replace("\\", "/"),
            "steam_identities": str(hltv / "player_steam_identities.csv").replace("\\", "/"),
        },
        "tally_exceptions_file": None if exceptions_path is None else str(exceptions_path).replace("\\", "/"),
        "prelive_check_tables": case.prelive_tables,
        "thresholds": {
            "both_exact_pct_min": 98.09, "backup_restore_both_exact_pct_min": 96.0,
            "undocumented_tally_mismatch_maps_max": 0, "empty_round_maps_max": 0, "prelive_row_maps_max": 0,
            "partition_out_of_range_maps_max": 0, "team_id_outside_match_maps_max": 0,
            "team_id_on_both_sides_maps_max": 0, "multiple_team_ids_per_side_maps_max": 0,
        },
        "runtime": {"threads": threads, "memory_limit": "1GB", "temp_directory": str(root / "duckdb-tmp").replace("\\", "/")},
        "report": {"max_listed_maps": 5},
    }
    return parse_config(raw, env={})


def replay(case: Case, tmp_path: Path, **kwargs):
    return run_replay(materialize(case, tmp_path, **kwargs))


def gates(document) -> Dict[str, Dict[str, Any]]:
    return {gate["name"]: gate for gate in document["gates"]}


def rule(document, name):
    return next(item for item in document["population"]["rules"] if item["rule"] == name)


# ---------------------------------------------------------------- valid case

def test_valid_map_passes_every_gate_and_matches_the_scoreboard(tmp_path):
    document = replay(valid_case(), tmp_path)

    assert document["population"]["eligible_maps"] == 1
    assert document["population"]["eligible_player_maps"] == 10
    for name in ("rec", "rec_windowed", "as_is"):
        assert rule(document, name)["all_maps"] == {"player_maps": 10, "k_exact": 10, "d_exact": 10, "both_exact": 10}
    failed = [gate["name"] for gate in document["gates"] if not gate["passed"]]
    assert failed == []
    assert document["passed"] is True
    assert document["round_tally"]["bo1_maps_compared"] == 1
    assert document["empty_rounds"]["empty_round_maps"] == 0


def test_backup_restore_gate_is_not_applicable_without_restore_maps(tmp_path):
    document = replay(valid_case(), tmp_path)
    assert gates(document)["backup_restore_both_exact_pct"]["applicable"] is False


# ---------------------------------------------------------------- kills and deaths

def test_hltv_scoreboard_with_one_more_kill_fails_the_kills_deaths_gate(tmp_path):
    case = valid_case()
    case.hltv["player_map_performances"][0]["kd"] = "4-2"

    document = replay(case, tmp_path)

    assert rule(document, "rec")["all_maps"]["both_exact"] == 9
    assert rule(document, "rec")["all_maps"]["k_exact"] == 9
    assert rule(document, "rec")["all_maps"]["d_exact"] == 10
    assert gates(document)["kills_deaths_both_exact_pct"]["observed"] == 90.0
    assert gates(document)["kills_deaths_both_exact_pct"]["passed"] is False
    assert document["passed"] is False


def second_map_with_extra_scoreboard_kill(case: Case, *, incomplete: bool) -> None:
    """Map 2 of the match: the same four rounds, but HLTV lists one kill more for player 1 than silver has
    (the shape of a demo that stops before the final score)."""
    for round_num, killer, victim in KILLS:
        case.kill(round_num, killer, victim, round_start(round_num) + 100 + len(case.tables["kill_events"]), map_partition=2)
    for row in [dict(r) for r in case.tables["round_events"] if r["map_partition"] == 1]:
        row.update(map_partition=2, event_id="m2" + row["event_id"], map_incomplete=incomplete)
        case.tables["round_events"].append(row)
    case.tables["match_metadata"].append(dict(case.tables["match_metadata"][0], map_partition=2))
    for row in [dict(r) for r in case.tables["player_event_states"] if r["map_partition"] == 1]:
        row.update(map_partition=2)
        case.tables["player_event_states"].append(row)
    for number, player in enumerate(case.hltv["player_map_performances"][:10]):
        case.hltv["player_map_performances"].append(dict(player, map_order=2, kd="4-2" if number == 0 else player["kd"]))


def test_map_incomplete_map_is_left_out_of_the_kills_deaths_share_and_counted(tmp_path):
    case = valid_case()
    second_map_with_extra_scoreboard_kill(case, incomplete=True)

    document = replay(case, tmp_path)

    assert document["population"]["eligible_maps"] == 1
    assert document["population"]["map_incomplete_excluded_maps"] == 1
    assert gates(document)["kills_deaths_both_exact_pct"]["observed"] == 100.0
    assert gates(document)["kills_deaths_both_exact_pct"]["passed"] is True


def test_same_scoreboard_shortfall_on_a_complete_map_still_counts(tmp_path):
    case = valid_case()
    second_map_with_extra_scoreboard_kill(case, incomplete=False)

    document = replay(case, tmp_path)

    assert document["population"]["eligible_maps"] == 2
    assert document["population"]["map_incomplete_excluded_maps"] == 0
    assert gates(document)["kills_deaths_both_exact_pct"]["observed"] == 95.0
    assert gates(document)["kills_deaths_both_exact_pct"]["passed"] is False


def test_pre_live_instance_and_restore_burst_are_removed_by_the_rec_rule_only(tmp_path):
    case = valid_case()
    # Round 1 was first started and abandoned before the live start: kills in an earlier instance of round 1.
    case.kill(1, 5, 6, 520, round_start_tick=500)
    case.kill(1, 5, 7, 530, round_start_tick=500)
    # Round 3 had a backup restore: five suicides at one tick, then the live kills (already in the case).
    for victim in range(1, 6):
        case.kill(3, victim, victim, 3050, is_suicide=True, weapon="world")
    # A kill before the restore that HLTV does not count (player 9 has no later death in the round).
    case.kill(3, 2, 9, 3040)
    # The round-1 knife kill of the knife round is not counted by HLTV either.
    case.kill(1, 5, 8, 1090, weapon="knife")

    document = replay(case, tmp_path)

    assert rule(document, "rec")["all_maps"]["both_exact"] == 10
    assert rule(document, "as_is")["all_maps"]["both_exact"] < 10
    assert rule(document, "rec")["backup_restore_maps"] == {"player_maps": 10, "k_exact": 10, "d_exact": 10, "both_exact": 10}
    assert gates(document)["backup_restore_both_exact_pct"]["applicable"] is True
    assert gates(document)["backup_restore_both_exact_pct"]["passed"] is True


def test_repeated_death_of_a_victim_in_one_round_counts_once(tmp_path):
    case = valid_case()
    case.kill(1, 1, 6, 1110)  # the kill of player 1 on player 6 (tick 1100) recorded a second time

    document = replay(case, tmp_path)

    # One death per victim per round instance: player 1 keeps 3 kills, player 6 keeps 3 deaths.
    assert rule(document, "rec")["all_maps"]["both_exact"] == 10
    assert rule(document, "as_is")["all_maps"]["both_exact"] < 10


def test_last_death_of_a_victim_in_a_round_instance_is_the_counted_one(tmp_path):
    case = valid_case()
    case.kill(1, 8, 6, 1200)   # player 6 dies again later in round 1: the later row is the counted death
    case.hltv["player_map_performances"][0]["kd"] = "2-2"   # player 1 loses the kill on player 6
    case.hltv["player_map_performances"][7]["kd"] = "3-2"   # player 8 gains it

    document = replay(case, tmp_path)

    assert rule(document, "rec")["all_maps"]["both_exact"] == 10


def test_windowed_rule_stops_at_the_next_round_start_and_the_gate_rule_does_not(tmp_path):
    case = valid_case()
    case.kill(2, 5, 6, 3500)   # recorded in round 2 but after round 3 started (tick 3000)

    document = replay(case, tmp_path)

    # The windowed rule ignores the row (97.99 % variant); the gate rule keeps it as the
    # last death of player 6 in round 2 (98.09 % variant): player 1 loses a kill, player 5 gains one.
    assert rule(document, "rec_windowed")["all_maps"]["both_exact"] == 10
    assert rule(document, "rec")["all_maps"]["both_exact"] == 8


def test_aborted_mid_match_instance_is_counted_like_hltv_and_is_not_pre_live(tmp_path):
    case = valid_case()
    # Round 2 was started at tick 1400 (after the live start of round 1), abandoned, and restarted at 2000.
    case.kill(2, 1, 7, 1500, round_start_tick=1400)
    case.hltv["player_map_performances"][0]["kd"] = "4-2"   # player 1: one more kill
    case.hltv["player_map_performances"][6]["kd"] = "1-4"   # player 7: one more death

    document = replay(case, tmp_path)

    assert rule(document, "rec")["all_maps"]["both_exact"] == 10
    assert document["prelive_rows"]["prelive_row_maps"] == 0


def test_player_without_a_unique_silver_steam_id_makes_the_map_ineligible(tmp_path):
    case = valid_case()
    case.hltv["player_map_performances"][0]["player_hltv_id"] = 77  # HLTV lists a player silver never saw

    document = replay(case, tmp_path)

    assert document["population"]["eligible_maps"] == 0
    assert gates(document)["kills_deaths_both_exact_pct"]["passed"] is False


def test_global_steam_identity_fills_a_missing_silver_hltv_id(tmp_path):
    case = valid_case()
    for row in case.tables["kill_events"]:
        if row["killer_steam_id"] == 1:
            row["killer_hltv_id"] = None
        if row["victim_steam_id"] == 1:
            row["victim_hltv_id"] = None
    case.hltv["player_steam_identities"].append({"steam_id_64": 1, "hltv_player_id": 11})

    document = replay(case, tmp_path)

    assert document["population"]["eligible_maps"] == 1


def test_rejected_maps_are_left_out_of_every_check_except_empty_rounds(tmp_path):
    case = valid_case()
    case.tables["round_events"].append(
        {"match_id": 1, "map_partition": 1, "round_num": 1, "start_tick": 0, "end_tick": 0, "ct_score": 0,
         "t_score": 0, "winner_team_id": 0, "round_end_reason_name": "StillInProgress", "event_id": "x"}
    )

    document = replay(case, tmp_path)

    assert document["meta"]["input"]["rejected_maps_excluded"] == 1
    # Only the empty-round check looks at rejected maps; the round tally sees just the valid map.
    assert document["round_tally"]["maps_checked_for_server_score"] == 1


def test_empty_round_check_counts_a_rejected_map(tmp_path):
    # Epic acceptance: zero maps with empty round rows, rejected maps included. The empty row sits
    # on a map that is in dq_rejected_maps (the valid case has none of its own).
    case = valid_case()
    case.tables["round_events"].append(
        {"match_id": 1, "map_partition": 1, "round_num": 1, "start_tick": 0, "end_tick": 0, "ct_score": 0,
         "t_score": 0, "winner_team_id": 0, "round_end_reason_name": "StillInProgress", "event_id": "x"}
    )

    document = replay(case, tmp_path)

    empty = document["empty_rounds"]
    assert empty["empty_round_maps"] == 1
    assert empty["empty_round_maps_rejected"] == 1
    assert empty["empty_round_maps_usable"] == 0
    assert empty["rejected_maps"] == [[1, 1]]
    assert gates(document)["empty_round_maps"]["passed"] is False


def test_empty_round_check_splits_usable_and_rejected_maps(tmp_path):
    case = valid_case()
    for match_id in (1, MATCH):
        case.tables["round_events"].append(
            {"match_id": match_id, "map_partition": 1, "round_num": 9, "start_tick": 9000, "end_tick": 0,
             "ct_score": 0, "t_score": 0, "winner_team_id": 0, "round_end_reason_name": "StillInProgress",
             "event_id": f"e{match_id}"}
        )

    empty = replay(case, tmp_path)["empty_rounds"]

    assert empty["empty_round_maps"] == 2
    assert empty["empty_round_maps_usable"] == 1
    assert empty["empty_round_maps_rejected"] == 1
    assert empty["maps"] == [[1, 1], [MATCH, 1]]


# ---------------------------------------------------------------- round tally

def test_hltv_score_different_from_the_round_tally_is_an_undocumented_mismatch(tmp_path):
    case = valid_case()
    case.hltv["matches"][0]["team2_score"] = 2   # HLTV says 3-2, silver ends 3-1 with four rounds

    document = replay(case, tmp_path)

    tally = document["round_tally"]
    assert tally["undocumented_mismatch_maps"] == 1
    assert tally["hltv_mismatch_maps"] == 1
    assert tally["undocumented"][0]["match_id"] == MATCH
    assert tally["undocumented"][0]["server_score"] == [3, 1]
    assert tally["undocumented"][0]["hltv_score"] == [3, 2]
    assert gates(document)["undocumented_tally_mismatch_maps"]["passed"] is False


def test_documented_exception_makes_the_mismatch_acceptable(tmp_path):
    case = valid_case()
    case.hltv["matches"][0]["team2_score"] = 2
    case.tally_exceptions = [{"match_id": MATCH, "map_partition": 1, "reason": "HLTV omits the last round"}]

    document = replay(case, tmp_path)

    assert document["round_tally"]["mismatch_maps"] == 1
    assert document["round_tally"]["documented_mismatch_maps"] == 1
    assert gates(document)["undocumented_tally_mismatch_maps"]["passed"] is True


def test_documented_exception_that_now_matches_is_reported_as_stale(tmp_path):
    case = valid_case()
    case.tally_exceptions = [{"match_id": MATCH, "map_partition": 1, "reason": "old"}]

    document = replay(case, tmp_path)

    assert document["round_tally"]["documented_exceptions_now_matching"] == [[MATCH, 1]]


def test_server_score_is_compared_as_an_unordered_pair(tmp_path):
    case = valid_case()
    case.hltv["matches"][0].update(team1_score=1, team2_score=3)

    document = replay(case, tmp_path)

    assert document["round_tally"]["mismatch_maps"] == 0


def test_best_of_three_matches_are_not_compared(tmp_path):
    case = valid_case()
    case.hltv["matches"][0].update(best_of=3, team1_score=2, team2_score=0)

    document = replay(case, tmp_path)

    assert document["round_tally"]["bo1_maps_compared"] == 0


def test_missing_round_is_a_round_gap_in_the_server_score_progression(tmp_path):
    case = valid_case()
    case.tables["round_events"] = [row for row in case.tables["round_events"] if row["round_num"] != 3]

    document = replay(case, tmp_path)

    tally = document["round_tally"]
    assert tally["progression_round_gap_maps"] == 1
    assert tally["undocumented"][0]["round_gap"] is True
    assert gates(document)["undocumented_tally_mismatch_maps"]["passed"] is False


def test_point_that_does_not_follow_the_winner_is_a_score_break(tmp_path):
    case = valid_case()
    case.tables["round_events"][1]["winner_team_id"] = 2   # round 2 score says CT scored, winner says T

    document = replay(case, tmp_path)

    assert document["round_tally"]["progression_score_break_maps"] == 1


def test_side_swap_between_rounds_is_not_a_score_break(tmp_path):
    case = valid_case()
    # Sides swap after round 2: team A (2 points) is now T, team B (0) CT. Round 3: B wins as CT, round 4: A wins as T.
    case.tables["round_events"][2].update(ct_score=1, t_score=2, winner_team_id=3, round_end_reason_name="CTWin")
    case.tables["round_events"][3].update(ct_score=1, t_score=3, winner_team_id=2, round_end_reason_name="TerroristsWin")

    document = replay(case, tmp_path)

    assert document["round_tally"]["progression_break_maps"] == 0
    assert document["round_tally"]["mismatch_maps"] == 0


def reconstructed_undetermined_case(*, incomplete: bool = True, reason: Optional[str] = "winner_undetermined") -> Case:
    """The valid map where rounds 2 and 3 are missing from bronze and silver reconstructed them.

    Spec (round numbering): round 1 ends 1-0, round 4 ends 3-1 and the bronze winner column names CT.
    Between them CT won two rounds and T one, in an order the scores do not give: the winners of
    rounds 2 and 3 stay unknown and the map is flagged incomplete. A reconstructed round has no
    winner, end tick or score, and winner_source 'undetermined'. HLTV: 3-1, four rounds.
    """

    case = valid_case()
    rows = case.tables["round_events"]
    for number in (2, 3):
        rows[number - 1].update(
            end_tick=None, ct_score=None, t_score=None, winner_team_id=None, round_end_reason_name=None,
            event_id=None, winner_source="undetermined",
        )
    rows[3]["winner_source"] = "recorded_winner"
    for row in rows:
        row.update(map_incomplete=incomplete, map_incomplete_reason=reason if incomplete else None)
    return case


@pytest.mark.parametrize("reason", ["winner_undetermined", "last_score_not_final,winner_undetermined"])
def test_reconstructed_undetermined_rounds_on_a_map_flagged_for_it_are_allowed_and_counted_apart(tmp_path, reason):
    document = replay(reconstructed_undetermined_case(reason=reason), tmp_path)

    empty = document["empty_rounds"]
    assert empty["empty_round_rows"] == 0
    assert empty["empty_round_maps"] == 0
    assert empty["undetermined_missing_round_rows"] == 2
    assert empty["undetermined_missing_round_maps"] == [[MATCH, 1]]
    assert gates(document)["empty_round_maps"]["passed"] is True
    # Tally: 1 + 2 skipped + 1 = 4 rounds as HLTV (3-1); the score sum rises by 3 and nobody loses a point.
    tally = document["round_tally"]
    assert tally["progression_break_maps"] == 0
    assert tally["hltv_mismatch_maps"] == 0
    assert tally["undocumented_mismatch_maps"] == 0
    assert gates(document)["undocumented_tally_mismatch_maps"]["passed"] is True


def test_reconstructed_undetermined_rounds_on_a_map_not_flagged_incomplete_still_fail(tmp_path):
    document = replay(reconstructed_undetermined_case(incomplete=False), tmp_path)

    empty = document["empty_rounds"]
    assert empty["empty_round_rows"] == 2
    assert empty["maps"] == [[MATCH, 1]]
    assert empty["undetermined_missing_round_rows"] == 0
    assert gates(document)["empty_round_maps"]["passed"] is False
    assert document["round_tally"]["progression_round_gap_maps"] == 1


def test_reconstructed_undetermined_rounds_on_a_map_flagged_for_another_reason_still_fail(tmp_path):
    document = replay(reconstructed_undetermined_case(reason="last_score_not_final"), tmp_path)

    assert document["empty_rounds"]["empty_round_rows"] == 2
    assert document["empty_rounds"]["undetermined_missing_round_rows"] == 0
    assert gates(document)["empty_round_maps"]["passed"] is False


def test_truly_empty_round_row_on_a_map_flagged_incomplete_still_fails(tmp_path):
    case = reconstructed_undetermined_case()
    # A bronze-style empty row (winner 0, end tick 0, 0-0, no winner_source) is not a reconstructed round.
    case.tables["round_events"].append(
        {"match_id": MATCH, "map_partition": 1, "round_num": 5, "start_tick": 5000, "end_tick": 0, "ct_score": 0,
         "t_score": 0, "winner_team_id": 0, "round_end_reason_name": "StillInProgress", "event_id": "r5",
         "map_incomplete": True, "map_incomplete_reason": "winner_undetermined", "winner_source": None}
    )

    document = replay(case, tmp_path)

    assert document["empty_rounds"]["empty_round_rows"] == 1
    assert document["empty_rounds"]["undetermined_missing_round_rows"] == 2
    assert gates(document)["empty_round_maps"]["passed"] is False


def test_row_without_winner_and_scores_but_no_undetermined_source_still_fails(tmp_path):
    case = valid_case()
    case.tables["round_events"][2].update(
        end_tick=None, ct_score=None, t_score=None, winner_team_id=None, winner_source=None
    )

    document = replay(case, tmp_path)

    assert document["empty_rounds"]["empty_round_rows"] == 1
    assert document["empty_rounds"]["undetermined_missing_round_rows"] == 0
    assert gates(document)["empty_round_maps"]["passed"] is False


def test_skipped_round_does_not_excuse_a_score_sum_that_disagrees_with_the_round_number(tmp_path):
    case = reconstructed_undetermined_case()
    # Round 3 is the only reconstructed round now: round 1 ends 1-0, round 3 ends 2-0, so the score sum (2)
    # says two rounds were decided, not three: the round number and the scores disagree.
    case.tables["round_events"] = [row for row in case.tables["round_events"] if row["round_num"] != 4]
    case.tables["round_events"][2].update(
        end_tick=1900, ct_score=2, t_score=0, winner_team_id=3, winner_source="recorded_winner"
    )
    case.tables["round_events"][1].update(
        end_tick=None, ct_score=None, t_score=None, winner_team_id=None, winner_source="undetermined"
    )

    document = replay(case, tmp_path)

    assert document["empty_rounds"]["undetermined_missing_round_rows"] == 1
    assert document["round_tally"]["progression_score_break_maps"] == 1


def test_skipped_round_does_not_hide_a_missing_round_number(tmp_path):
    case = reconstructed_undetermined_case()
    # Round 3 disappears altogether: round 1 (1-0), round 2 unknown, then round 4 (3-1) follows a hole.
    case.tables["round_events"] = [row for row in case.tables["round_events"] if row["round_num"] != 3]

    document = replay(case, tmp_path)

    assert document["round_tally"]["progression_round_gap_maps"] == 1
    assert gates(document)["undocumented_tally_mismatch_maps"]["passed"] is False


def test_empty_round_row_is_counted_and_fails_its_gate(tmp_path):
    case = valid_case()
    case.tables["round_events"].append(
        {"match_id": MATCH, "map_partition": 1, "round_num": 5, "start_tick": 5000, "end_tick": 0, "ct_score": 0,
         "t_score": 0, "winner_team_id": 0, "round_end_reason_name": "StillInProgress", "event_id": "r5"}
    )

    document = replay(case, tmp_path)

    assert document["empty_rounds"]["empty_round_rows"] == 1
    assert document["empty_rounds"]["maps"] == [[MATCH, 1]]
    assert gates(document)["empty_round_maps"]["passed"] is False
    # The empty row is not a decided round: the tally still equals the HLTV score.
    assert document["round_tally"]["mismatch_maps"] == 0


# ---------------------------------------------------------------- rows before the live start

def test_warm_up_kill_without_a_round_is_a_pre_live_row(tmp_path):
    case = valid_case()
    case.kill(0, 1, 6, 200, round_start_tick=100)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["prelive_row_maps"] == 1
    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {"unscoped": 1}
    assert gates(document)["prelive_row_maps"]["passed"] is False


def test_earlier_instance_of_round_one_is_a_pre_live_row(tmp_path):
    case = valid_case()
    case.kill(1, 5, 6, 520, round_start_tick=500)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {"voided_instance": 1}
    assert document["prelive_rows"]["tables"]["kill_events"]["audit_definition"]["round_1"]["rows"] == 1


def test_split_demo_later_round_attempt_uses_own_category_and_counts_in_rec(tmp_path):
    case = valid_case()
    case.tables["match_metadata"][0]["tick_base_reset"] = True
    # This part-B attempt has a lower tick than the round-1 start in part A.
    case.kill(2, 1, 6, 600, round_start_tick=500)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {
        "split_demo_aborted_instance": 1,
    }
    assert rule(document, "rec")["duel_rows"] == len(KILLS) + 1
    # The runbook allows these attempts (ticks of two demo parts are not comparable): reported, not a failing map.
    assert document["prelive_rows"]["prelive_row_maps"] == 0
    assert gates(document)["prelive_row_maps"]["passed"] is True


def test_round_one_instance_that_starts_after_the_live_start_is_not_pre_live(tmp_path):
    case = valid_case()
    # Spec: rows earlier than the live start (tick 1000) are pre-live; this instance starts at 1500.
    case.kill(1, 5, 6, 1520, round_start_tick=1500)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {}
    assert document["prelive_rows"]["prelive_row_maps"] == 0
    assert gates(document)["prelive_row_maps"]["passed"] is True


def test_map_without_a_live_start_has_no_instance_before_it_and_is_listed(tmp_path):
    # Silver found no live start (the first rounds are missing from bronze; round 1 is reconstructed
    # with no start tick): an earlier instance of a later round precedes nothing. Warm-up rows and the
    # rows of a final instance still count.
    case = valid_case()
    round_one = case.tables["round_events"][0]
    round_one.update(start_tick=None, end_tick=None, winner_team_id=None, ct_score=None, t_score=None,
                     winner_source="undetermined")
    case.kill(2, 1, 6, 600, round_start_tick=500)
    case.kill(1, 5, 6, 1520, round_start_tick=1500)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {}
    assert document["prelive_rows"]["maps_without_live_start"] == [[MATCH, 1]]
    assert document["prelive_rows"]["prelive_row_maps"] == 0

    case.kill(0, 1, 6, 200, round_start_tick=100)
    document = replay(case, tmp_path)
    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {"unscoped": 1}
    assert gates(document)["prelive_row_maps"]["passed"] is False


def test_split_demo_round_one_instance_uses_own_category_and_is_allowed(tmp_path):
    case = valid_case()
    case.tables["match_metadata"][0]["tick_base_reset"] = True
    # Part B restarts the round numbering at 1 with ticks below the live start of part A.
    case.kill(1, 5, 6, 520, round_start_tick=500)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {
        "split_demo_aborted_instance": 1,
    }
    assert document["prelive_rows"]["prelive_row_maps"] == 0
    assert gates(document)["prelive_row_maps"]["passed"] is True


def test_split_demo_does_not_excuse_warm_up_rows_or_rows_before_the_round_start(tmp_path):
    case = valid_case()
    case.tables["match_metadata"][0]["tick_base_reset"] = True
    case.kill(0, 1, 6, 200, round_start_tick=100)                # no round: warm-up
    case.kill(2, 1, 6, 1990, round_start_tick=round_start(2))    # final instance, tick before its round start

    document = replay(case, tmp_path)

    categories = document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"]
    assert categories == {"unscoped": 1, "before_round_start": 1}
    assert gates(document)["prelive_row_maps"]["passed"] is False


def test_single_part_later_round_attempt_before_live_start_still_fails(tmp_path):
    case = valid_case()
    case.kill(2, 1, 6, 600, round_start_tick=500)

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {"voided_instance": 1}
    assert rule(document, "rec")["duel_rows"] == len(KILLS)


def test_rows_before_a_restore_burst_are_pre_live(tmp_path):
    case = valid_case()
    for victim in range(1, 6):
        case.kill(3, victim, victim, 3050, is_suicide=True, weapon="world")
    case.kill(3, 2, 9, 3040)

    document = replay(case, tmp_path)

    categories = document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"]
    assert categories == {"before_restore": 6}


def test_other_event_tables_are_checked_when_configured(tmp_path):
    case = valid_case()
    case.prelive_tables = ["kill_events", "weapon_fire_events"]
    case.tables["weapon_fire_events"].append(
        {"match_id": MATCH, "map_partition": 1, "round_num": 0, "tick": 10, "round_start_tick": 5}
    )

    document = replay(case, tmp_path)

    assert document["prelive_rows"]["tables"]["weapon_fire_events"]["rows_by_category"] == {"unscoped": 1}
    assert document["prelive_rows"]["tables"]["kill_events"]["rows_by_category"] == {}
    assert document["prelive_rows"]["prelive_row_maps"] == 1


# ---------------------------------------------------------------- partitions and identity

def test_partition_outside_one_to_five_is_reported(tmp_path):
    case = valid_case()
    case.tables["round_events"].append(
        {"match_id": 6000, "map_partition": 80, "round_num": 1, "start_tick": 10, "end_tick": 100, "ct_score": 1,
         "t_score": 0, "winner_team_id": 3, "round_end_reason_name": "CTWin", "event_id": "p80"}
    )

    document = replay(case, tmp_path)

    assert document["partitions"]["partition_out_of_range_maps"] == 1
    assert document["partitions"]["maps"] == [[6000, 80]]
    assert gates(document)["partition_out_of_range_maps"]["passed"] is False


def test_team_id_outside_the_match_teams_is_reported(tmp_path):
    case = valid_case()
    case.tables["player_event_states"][0]["player_team_hltv_id"] = 999

    document = replay(case, tmp_path)

    assert document["identity"]["team_id_outside_match_maps"] == 1
    assert gates(document)["team_id_outside_match_maps"]["passed"] is False


def test_same_team_id_on_both_sides_in_a_round_is_reported(tmp_path):
    case = valid_case()
    for row in case.tables["player_event_states"]:
        if row["round_num"] == 2 and row["steam_id_64"] == 6:
            row["player_team_hltv_id"] = TEAM_A   # a team B player stamped with team A, on the other side

    document = replay(case, tmp_path)

    assert document["identity"]["team_id_on_both_sides_maps"] == 1
    assert document["identity"]["multiple_team_ids_per_side_maps"] == 1


def test_valid_identity_stamps_report_nothing(tmp_path):
    document = replay(valid_case(), tmp_path)

    assert document["identity"]["team_id_outside_match_maps"] == 0
    assert document["identity"]["team_id_on_both_sides_maps"] == 0
    assert document["identity"]["multiple_team_ids_per_side_maps"] == 0


# ---------------------------------------------------------------- determinism

def test_repeated_runs_shuffled_input_and_thread_counts_give_identical_reports(tmp_path):
    case = valid_case()
    case.kill(1, 5, 6, 520, round_start_tick=500)
    case.kill(1, 1, 6, 1110)
    case.hltv["matches"][0]["team2_score"] = 2

    first = replay(case, tmp_path, shuffle_seed=None, threads=1)
    second = replay(case, tmp_path, shuffle_seed=7, threads=4)
    third = replay(case, tmp_path, shuffle_seed=11, threads=3)

    assert first["digest"] == second["digest"] == third["digest"]
    assert first == second == third


# ---------------------------------------------------------------- no write path

def test_run_leaves_every_source_file_untouched_and_writes_only_the_report(tmp_path):
    case = valid_case()
    config = materialize(case, tmp_path)

    def snapshot():
        return {
            str(path.relative_to(tmp_path)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(tmp_path.rglob("*"))
            if path.is_file() and "duckdb-tmp" not in path.parts and "report" not in path.parts
        }

    before = snapshot()
    run_replay(config, str(tmp_path / "report"))
    after = snapshot()

    assert after == before
    assert sorted(path.name for path in (tmp_path / "report").iterdir()) == [
        "groundtruth_replay.json",
        "groundtruth_replay.txt",
    ]


@pytest.mark.parametrize(
    "statement",
    [
        "COPY (SELECT 1) TO 'x.parquet'",
        "ATTACH 'x.db' AS other",
        "CREATE TABLE t AS SELECT 1; COPY t TO 'x.csv'",
        "INSERT INTO kill_events VALUES (1)",
        "DELETE FROM kill_events",
        "DROP VIEW kill_events",
        "ALTER TABLE kill_events ADD COLUMN x INTEGER",
        "EXPORT DATABASE 'dir'",
    ],
)
def test_session_refuses_statements_that_could_write(tmp_path, statement):
    config = materialize(valid_case(), tmp_path)
    session = ReadOnlySession(config.runtime)
    try:
        with pytest.raises(WriteRefused):
            session.execute(statement)
    finally:
        session.close()
    assert not (tmp_path / "x.parquet").exists()


def test_session_allows_reading_and_in_memory_views(tmp_path):
    config = materialize(valid_case(), tmp_path)
    session = ReadOnlySession(config.runtime)
    try:
        session.execute("CREATE TEMP TABLE scratch AS SELECT 1 AS n")
        assert session.scalar("SELECT n FROM scratch") == 1
    finally:
        session.close()


def test_report_location_inside_the_silver_source_is_refused(tmp_path):
    config = materialize(valid_case(), tmp_path)

    with pytest.raises(UnsafeOutputLocation):
        run_replay(config, str(tmp_path / "silver" / "kill_events"))
    with pytest.raises(UnsafeOutputLocation):
        run_replay(config, "s3://bucket/silver/report")


# ---------------------------------------------------------------- configuration and sources

def _raw_config(tmp_path) -> Dict[str, Any]:
    config = materialize(valid_case(), tmp_path)
    return {
        "silver": {"base_uri": config.silver.base_uri, "lake_prefix": None, "format": "parquet"},
        "hltv": {
            "player_map_performances": config.hltv.player_map_performances,
            "matches": config.hltv.matches,
            "steam_identities": None,
        },
        "tally_exceptions_file": None,
        "prelive_check_tables": ["kill_events"],
        "thresholds": {
            "both_exact_pct_min": 98.09, "backup_restore_both_exact_pct_min": 96.0,
            "undocumented_tally_mismatch_maps_max": 0, "empty_round_maps_max": 0, "prelive_row_maps_max": 0,
            "partition_out_of_range_maps_max": 0, "team_id_outside_match_maps_max": 0,
            "team_id_on_both_sides_maps_max": 0, "multiple_team_ids_per_side_maps_max": 0,
        },
        "runtime": {"threads": 1, "memory_limit": "1GB", "temp_directory": str(tmp_path / "t")},
        "report": {"max_listed_maps": 3},
    }


def test_configuration_without_a_threshold_is_refused(tmp_path):
    raw = _raw_config(tmp_path)
    del raw["thresholds"]["both_exact_pct_min"]

    with pytest.raises(ConfigError, match="both_exact_pct_min"):
        parse_config(raw, env={})


def test_environment_reference_without_a_value_is_refused(tmp_path):
    raw = _raw_config(tmp_path)
    raw["silver"]["base_uri"] = "${NO_SUCH_SILVER_ROOT}/silver"

    with pytest.raises(ConfigError, match="NO_SUCH_SILVER_ROOT"):
        parse_config(raw, env={})


def test_environment_reference_is_expanded(tmp_path):
    raw = _raw_config(tmp_path)
    raw["silver"]["base_uri"] = "${SILVER_ROOT}/silver"

    assert parse_config(raw, env={"SILVER_ROOT": "/data"}).silver.base_uri == "/data/silver"


def test_s3_section_is_refused(tmp_path):
    raw = _raw_config(tmp_path)
    raw["s3"] = {"endpoint_url_env": "OVH_S3_ENDPOINT_URL"}

    with pytest.raises(ConfigError, match="lake_access"):
        parse_config(raw, env={})


@pytest.mark.parametrize("location", ["s3://bucket/silver", "http://host/silver"])
def test_remote_silver_base_uri_is_refused(tmp_path, location):
    raw = _raw_config(tmp_path)
    raw["silver"]["base_uri"] = location

    with pytest.raises(ConfigError, match="lake_prefix"):
        parse_config(raw, env={})


def test_silver_needs_exactly_one_of_local_directory_and_lake_prefix(tmp_path):
    both = _raw_config(tmp_path)
    both["silver"]["lake_prefix"] = "silver"
    neither = _raw_config(tmp_path)
    neither["silver"]["base_uri"] = None

    for raw in (both, neither):
        with pytest.raises(ConfigError, match="exactly one"):
            parse_config(raw, env={})


def test_hltv_export_on_a_remote_location_is_refused(tmp_path):
    raw = _raw_config(tmp_path)
    raw["hltv"]["matches"] = "s3://bucket/matches.csv"

    with pytest.raises(ConfigError, match="hltv.matches"):
        parse_config(raw, env={})


def _lake_config(tmp_path):
    raw = _raw_config(tmp_path)
    raw["silver"].update({"base_uri": None, "lake_prefix": "silver"})
    return parse_config(raw, env={})


def _lake_environment(**overrides):
    environment = {
        "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
        "OVH_S3_ACCESS_KEY_ID": "AKIAEXAMPLEKEY",
        "OVH_S3_SECRET_ACCESS_KEY": "example-secret-value",
        "OVH_S3_BUCKET": "example-lake",
        "OVH_S3_REGION": "waw",
    }
    environment.update(overrides)
    return environment


def test_lake_session_uses_the_shared_secret_and_the_contract_bucket(tmp_path):
    session = open_session(_lake_config(tmp_path), _lake_environment())
    try:
        assert session.silver_base_uri == "s3://example-lake/silver"
        # A developer machine may hold persistent secrets of its own; only the one made here counts.
        secrets = session.rows(
            "SELECT type, secret_string FROM duckdb_secrets() WHERE name = ?", [LAKE_SECRET_NAME]
        )
        assert [kind for kind, _ in secrets] == ["s3"]
        assert "use_ssl=true" in secrets[0][1]
        assert "example-secret-value" not in " ".join(session.executed)
    finally:
        session.close()


def test_lake_session_has_the_lake_http_settings(tmp_path):
    session = open_session(_lake_config(tmp_path), _lake_environment())
    try:
        assert session.scalar("SELECT current_setting('http_timeout')") == 30
        # 30 is also DuckDB's own timeout; the retry count (its own is 3) is the lake's.
        assert session.scalar("SELECT current_setting('http_retries')") == 8
    finally:
        session.close()


@pytest.mark.parametrize(
    "overrides",
    [
        {"OVH_S3_ENDPOINT_URL": "http://s3.example.invalid"},
        {"OVH_S3_REGION": ""},
    ],
)
def test_lake_session_refuses_what_lake_access_refuses(tmp_path, overrides):
    with pytest.raises(LakeSettingsError):
        open_session(_lake_config(tmp_path), _lake_environment(**overrides))


def test_lake_session_names_the_missing_variables_without_values(tmp_path):
    environment = _lake_environment()
    del environment["OVH_S3_BUCKET"]

    with pytest.raises(LakeSettingsError, match="OVH_S3_BUCKET") as caught:
        open_session(_lake_config(tmp_path), environment)

    assert "example-secret-value" not in str(caught.value)


def test_lake_secret_failure_names_the_type_only(tmp_path, monkeypatch):
    session = open_session(_lake_config(tmp_path), _lake_environment())
    try:
        monkeypatch.setattr(
            "silver.groundtruth_replay.session.build_secret_ddl",
            lambda settings: Secret("CREATE SECRET broken (TYPE nonexistent, KEY_ID 'AKIAEXAMPLEKEY')"),
        )
        with pytest.raises(LakeConnectionError) as caught:
            session.create_lake_secret(None)
        assert "AKIAEXAMPLEKEY" not in str(caught.value)
    finally:
        session.close()


def test_shipped_configuration_has_no_s3_section():
    # The shipped configuration carries no s3 section and no endpoint/credential names.
    shipped = Path(__file__).resolve().parents[1] / "groundtruth_replay" / "config.yaml"
    raw = yaml.safe_load(shipped.read_text(encoding="utf-8"))

    assert "s3" not in raw
    assert set(raw["silver"]) == {"base_uri", "lake_prefix", "format"}


def test_source_missing_a_required_column_is_refused(tmp_path):
    case = valid_case()
    config = materialize(case, tmp_path)
    SCHEMAS_WITHOUT = {k: v for k, v in SCHEMAS["kill_events"].items() if k != "round_start_tick"}
    rows = [{k: v for k, v in row.items() if k != "round_start_tick"} for row in case.tables["kill_events"]]
    _write_table(tmp_path / "silver" / "kill_events" / "part.parquet", SCHEMAS_WITHOUT, rows, "parquet")

    with pytest.raises(SourceSchemaError, match="round_start_tick"):
        run_replay(config)


@pytest.mark.parametrize("column", ["winner_source", "map_incomplete_reason"])
def test_round_events_without_a_reconstruction_column_is_refused(tmp_path, column):
    case = valid_case()
    config = materialize(case, tmp_path)
    schema = {k: v for k, v in SCHEMAS["round_events"].items() if k != column}
    rows = [{k: v for k, v in row.items() if k != column} for row in case.tables["round_events"]]
    _write_table(tmp_path / "silver" / "round_events" / "part.parquet", schema, rows, "parquet")

    with pytest.raises(SourceSchemaError, match=column):
        run_replay(config)


def test_shipped_configuration_loads_with_the_spec_thresholds(tmp_path):
    from silver.groundtruth_replay import load_config

    shipped = Path(__file__).resolve().parents[1] / "groundtruth_replay" / "config.yaml"
    env = {"GROUNDTRUTH_HLTV_DIR": "/hltv", "GROUNDTRUTH_TEMP_DIR": str(tmp_path)}

    config = load_config(str(shipped), env=env)

    # Silver data integrity spec, seam 3: REC level, 98.09 % overall and 96 % on restore maps.
    assert config.thresholds.both_exact_pct_min == 98.09
    assert config.thresholds.backup_restore_both_exact_pct_min == 96.0
    assert config.silver.lake_prefix == "silver"
    assert config.silver.base_uri is None
    assert Path(config.tally_exceptions_file).is_file()
