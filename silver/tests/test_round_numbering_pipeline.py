"""Round numbering through the silver pipelines (seam 1).

Tiny local Delta bronze tables, the real round_events and freeze_events
pipelines, silver read back from the written Delta tables. The same
correction must show in every table of the map; a clean map stays as it is.
"""

from __future__ import annotations

from datetime import date
from typing import Dict, List, Sequence

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    _with_metadata_columns,
    arrow_table,
    build_authoritative_player_states_rows,
    build_kill_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)
from test_round_numbering import (
    MAP_13_8,
    SourceRound,
    empty_row,
    expected_codes,
    mixed,
    play,
    with_empty_round,
    with_phantom,
)

MATCH_DATE = date(2026, 4, 11)

PHANTOM_MATCH = 1  # empty row at old round 5, later rounds one too high
CLEAN_MATCH = 2
MISSING_ROUND_MATCH = 3  # round 8 played, row empty
TRUNCATED_MATCH = 4  # trailing empty row, 12-4

PHANTOM_AT = 5
MISSING_ROUND = 8
TRUNCATED_WINNERS = mixed(12, 4)


def _maps() -> Dict[int, List[SourceRound]]:
    return {
        PHANTOM_MATCH: with_phantom(MAP_13_8, PHANTOM_AT),
        CLEAN_MATCH: play(MAP_13_8),
        MISSING_ROUND_MATCH: with_empty_round(MAP_13_8, MISSING_ROUND),
        TRUNCATED_MATCH: play(TRUNCATED_WINNERS) + [empty_row(17)],
    }


def _bronze_round_events(maps: Dict[int, List[SourceRound]]) -> pa.Table:
    rows: Dict[str, list] = {
        k: []
        for k in (
            "match_id", "map_partition", "match_date", "round_num", "round_start_count", "start_tick",
            "end_tick", "winner_team", "ct_score", "t_score", "round_end_reason", "ct_clan_name",
            "t_clan_name", "objective", "event_id",
        )
    }
    for match_id, source in maps.items():
        for r in source:
            rows["match_id"].append(match_id)
            rows["map_partition"].append(1)
            rows["match_date"].append(MATCH_DATE)
            rows["round_num"].append(r.round_num)
            rows["round_start_count"].append(1)
            rows["start_tick"].append(r.start_tick)
            rows["end_tick"].append(r.end_tick)
            rows["winner_team"].append(r.winner_team)
            rows["ct_score"].append(r.ct_score)
            rows["t_score"].append(r.t_score)
            rows["round_end_reason"].append(8 if r.winner_team == 3 else 9)
            rows["ct_clan_name"].append(r.ct_clan_name)
            rows["t_clan_name"].append(r.t_clan_name)
            rows["objective"].append("bombsite")
            rows["event_id"].append(f"{match_id}-{r.round_num}")
    n = len(rows["match_id"])
    types = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(), "round_start_count": pa.int64(), "start_tick": pa.int64(),
        "end_tick": pa.int64(), "winner_team": pa.int64(), "ct_score": pa.int64(), "t_score": pa.int64(),
        "round_end_reason": pa.int64(), "ct_clan_name": pa.string(), "t_clan_name": pa.string(),
        "objective": pa.string(), "event_id": pa.string(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def _bronze_freeze_events(
    round_nums_by_match: Dict[int, Sequence[int]], maps: Dict[int, List[SourceRound]]
) -> pa.Table:
    # A freeze row carries the start tick of the round_events row with the same (old) number.
    start_ticks = {
        (match_id, r.round_num): r.start_tick for match_id, source in maps.items() for r in source
    }
    rows: Dict[str, list] = {
        k: []
        for k in (
            "tick", "match_id", "map_partition", "match_date", "round_num", "round_start_count",
            "round_start_tick", "old_is_freezetime", "new_is_freezetime", "round_time_from_freeze_end",
            "is_tactical_pause",
        )
    }
    for match_id, round_nums in round_nums_by_match.items():
        for number in round_nums:
            rows["tick"].append(start_ticks[(match_id, number)] + number)  # distinct per row
            rows["match_id"].append(match_id)
            rows["map_partition"].append(1)
            rows["match_date"].append(MATCH_DATE)
            rows["round_num"].append(number)
            rows["round_start_count"].append(1)
            rows["round_start_tick"].append(start_ticks[(match_id, number)])
            rows["old_is_freezetime"].append(False)
            rows["new_is_freezetime"].append(True)
            rows["round_time_from_freeze_end"].append(None)
            rows["is_tactical_pause"].append(False)
    n = len(rows["tick"])
    types = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(), "round_start_count": pa.int64(), "round_start_tick": pa.int64(),
        "old_is_freezetime": pa.bool_(), "new_is_freezetime": pa.bool_(),
        "round_time_from_freeze_end": pa.float64(), "is_tactical_pause": pa.bool_(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


@pytest.fixture()
def silver(tmp_path):
    """Run round_events and freeze_events over the fixture and return the written tables."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", _bronze_round_events(_maps()))
    # Freeze events carry the OLD round numbers: the phantom map's row for old round 5 is the
    # empty row's round, old rounds 6 and 22 are real rounds shifted by one (old 6 starts on the
    # tick of the empty row; the round-instance registry gives that tick to the lower number).
    write_bronze_table(
        bronze_root,
        "freeze_time_changed_events",
        _bronze_freeze_events(
            {
                PHANTOM_MATCH: [PHANTOM_AT, PHANTOM_AT + 1, 22],
                CLEAN_MATCH: [PHANTOM_AT + 1, 21],
                MISSING_ROUND_MATCH: [MISSING_ROUND, 21],
            },
            _maps(),
        ),
    )
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    output_root = tmp_path / "silver_out"
    tables = {}
    for entity in ("round_events", "freeze_events"):
        con = duckdb.connect(":memory:")
        pipeline = DUCKDB_PIPELINE_REGISTRY[entity](con, config)
        pipeline.run(write_output=True, output_path=str(output_root))
        tables[entity] = DeltaTable(str(output_root / entity)).to_pyarrow_table().to_pylist()
        assert pipeline.stats["round_numbering"]["enabled"] is True
    return tables


def _rounds(table, match_id):
    return sorted((r for r in table if r["match_id"] == match_id), key=lambda r: r["round_num"])


def test_phantom_row_is_removed_and_round_events_follow_the_score_progression(silver):
    rows = _rounds(silver["round_events"], PHANTOM_MATCH)
    assert [r["round_num"] for r in rows] == list(range(1, 22))
    assert [r["winner_team_id"] for r in rows] == [expected_codes(MAP_13_8)[n] for n in range(1, 22)]
    built = play(MAP_13_8)
    assert [(r["ct_score"], r["t_score"]) for r in rows] == [(b.ct_score, b.t_score) for b in built]
    assert not any(r["map_incomplete"] for r in rows)
    # the old number stays available for audits
    assert [r["source_round_num"] for r in rows] == [n if n < PHANTOM_AT else n + 1 for n in range(1, 22)]


def test_freeze_events_get_the_same_correction_as_round_events(silver):
    rows = _rounds(silver["freeze_events"], PHANTOM_MATCH)
    # old 5 (the empty row's round) and old 6 land on the same round; old 22 becomes the last round
    assert [r["round_num"] for r in rows] == [5, 5, 21]


def test_clean_map_is_untouched_in_every_table(silver):
    assert [r["round_num"] for r in _rounds(silver["round_events"], CLEAN_MATCH)] == list(range(1, 22))
    assert [r["round_num"] for r in _rounds(silver["freeze_events"], CLEAN_MATCH)] == [6, 21]
    assert not any(r["map_incomplete"] for r in silver["round_events"] if r["match_id"] == CLEAN_MATCH)


def test_round_without_a_usable_row_is_reconstructed_from_the_scores(silver):
    rows = _rounds(silver["round_events"], MISSING_ROUND_MATCH)
    assert [r["round_num"] for r in rows] == list(range(1, 22))
    missing = rows[MISSING_ROUND - 1]
    built = play(MAP_13_8)[MISSING_ROUND - 1]
    assert missing["winner_team_id"] == built.winner_team
    assert (missing["ct_score"], missing["t_score"]) == (built.ct_score, built.t_score)
    assert missing["winner_source"] == "neighbour_scores"
    assert missing["end_tick"] is None and missing["event_id"] is None
    assert missing["start_tick"] == 1000 * MISSING_ROUND  # from the empty row that stood in for it
    assert [r["round_num"] for r in _rounds(silver["freeze_events"], MISSING_ROUND_MATCH)] == [MISSING_ROUND, 21]


def test_truncated_recording_flags_every_round_of_the_map_and_infers_nothing(silver):
    rows = _rounds(silver["round_events"], TRUNCATED_MATCH)
    assert [r["round_num"] for r in rows] == list(range(1, 17))  # the unfinished round 17 is no round
    assert all(r["map_incomplete"] and r["map_incomplete_reason"] == "last_score_not_final" for r in rows)
    assert [r["winner_team_id"] for r in rows] == [expected_codes(TRUNCATED_WINNERS)[n] for n in range(1, 17)]


def test_round_instance_columns_survive_the_renumbering(silver):
    # Instance filter x renumbering: the instance filter runs first (bronze numbering), the
    # renumbering second; both tables keep the ordinal and aborted flag, a reconstructed
    # round has ordinal 1 and is not aborted.
    for match_id in (PHANTOM_MATCH, CLEAN_MATCH, MISSING_ROUND_MATCH):
        for row in _rounds(silver["round_events"], match_id):
            assert row["round_instance_ordinal"] == 1
            assert row["is_aborted_instance"] is False
    for row in silver["freeze_events"]:
        assert row["round_instance_ordinal"] == 1
        assert row["is_aborted_instance"] is False
        assert row["is_post_round"] is False
        assert row["round_start_tick"] is not None


# --- kill_events -------------------------------------------------
# kill_events has its own transform SQL. It once read the dedup relation instead of the one
# the numbering and the clan relabel were applied to, so its kills kept the bronze round
# number and their clan labels.

_KILL_ROUND_OLD = PHANTOM_AT + 6  # bronze number of real round 10 on the phantom map
# (tick, round_start_tick, bronze round label, killer clan). Round 10 starts at tick 10000.
_KILLS = [
    (10100, 10000, _KILL_ROUND_OLD, "ClanA"),
    (10200, 10000, _KILL_ROUND_OLD, "ClanA"),
    (10300, 10000, _KILL_ROUND_OLD, "ClanA"),
    (10400, 10000, _KILL_ROUND_OLD, "Intruder"),
    (3100, 3000, 3, "ClanA"),  # an ordinary round before the phantom row
]


def _bronze_kill_events() -> pa.Table:
    n = len(_KILLS)
    table = build_kill_events_bronze_table().take(pa.array([i % 2 for i in range(n)]))

    def set_column(name, values):
        nonlocal table
        index = table.column_names.index(name)
        table = table.set_column(index, name, pa.array(values, type=table.schema.field(name).type))

    set_column("match_id", [PHANTOM_MATCH] * n)
    set_column("tick", [k[0] for k in _KILLS])
    set_column("round_start_tick", [k[1] for k in _KILLS])
    set_column("round_num", [k[2] for k in _KILLS])
    set_column("killer_steam_id", [111] * n)
    set_column("killer_name", ["killerA"] * n)
    set_column("killer_clan_name", [k[3] for k in _KILLS])
    set_column("victim_steam_id", [222] * n)
    set_column("victim_name", ["killerB"] * n)
    set_column("victim_clan_name", ["ClanB"] * n)
    set_column("killer_team", [2] * n)
    set_column("victim_team", [3] * n)
    set_column("weapon_type", [303] * n)
    set_column("weapon_class", [4] * n)
    return table


@pytest.fixture()
def kill_silver(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", _bronze_round_events(_maps()))
    write_bronze_table(bronze_root, "kill_events", _bronze_kill_events())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)  # clan cleaning stays on, as in production
    output_root = tmp_path / "silver_out"
    con = duckdb.connect(":memory:")
    DUCKDB_PIPELINE_REGISTRY["kill_events"](con, config).run(write_output=True, output_path=str(output_root))
    rows = DeltaTable(str(output_root / "kill_events")).to_pyarrow_table().to_pylist()
    return sorted(rows, key=lambda r: r["tick"])


def test_kill_events_carry_the_repaired_round_number(kill_silver):
    # the phantom row shifted every later round up by one: bronze 11 is round 10
    assert [(r["tick"], r["round_num"]) for r in kill_silver] == [
        (3100, 3),
        (10100, 10),
        (10200, 10),
        (10300, 10),
        (10400, 10),
    ]


def test_kill_events_get_the_clan_relabel(kill_silver):
    # killer 111 plays for ClanA in three of four kills; the odd label is relabelled, not dropped
    assert [r["killer_clan_name"] for r in kill_silver] == ["ClanA"] * 5
