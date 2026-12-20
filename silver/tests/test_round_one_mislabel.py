"""Round 1 decided by a mislabelled or empty bronze row.

Bronze labels a later round (a second demo part restarts its label, a restore replays a
round) or an empty restart row as round 1 and has no row for the real round 1
(2393448 m1, 2394502 m1 single recordings; 2390113 m2 split demo). The rule: a non-empty
row labelled 1 whose score sum S is 2 or more is round S, an empty row never decides
round 1, and a map without a decided round 1 starts round 1 at the latest instance its
events label 1 before round 2 (when that start tick belongs to another round, round 1 has
no instance).

Fixtures are tiny local Delta tables; the maps start from ``play`` (rounds 1-6 won by
team A, round N starts at tick 1000 N) and each case changes one thing. Expected values
are written down from the rule above, not taken from the output.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from typing import Dict, List

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_kill_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)
from test_round_instance_filtering import _expand, _set
from test_round_numbering import SourceRound, empty_row, play
from test_round_numbering_pipeline import _bronze_round_events

LATER_ROUND_AS_ONE = 1  # round 4 labelled 1, no row for round 1
REPLAY_AS_ONE = 2  # a genuine round 4 row and a later replay of it labelled 1
EARLIER_COPY_AS_ONE = 5  # a copy of round 4 labelled 1 that starts before the genuine round 4 row
EMPTY_ROW_AS_ONE = 3  # an empty restart row labelled 1 after the last round
SPLIT_EMPTY_ROW = 4  # round 4 starts at tick 31 (second demo part), empty row labelled 1
SHIFTED_LABELS = 6  # every round labelled 3 too high, empty rows labelled 2 and 3 before round 1 (2390145 m3)

REAL_ROUND_ONE_START = 500  # events of the real round 1, labelled 1, before round 2 (tick 2000)


def _without_round_one(winners: str = "AAAAAA") -> List[SourceRound]:
    return [row for row in play(winners) if row.round_num != 1]


def _maps() -> Dict[int, List[SourceRound]]:
    rows = _without_round_one()
    round_four = next(row for row in rows if row.round_num == 4)
    later_round_as_one = [row for row in rows if row.round_num != 4] + [replace(round_four, round_num=1)]
    replay = rows + [replace(round_four, round_num=1, start_tick=4500, end_tick=4900)]
    earlier_copy = rows + [replace(round_four, round_num=1, start_tick=3950, end_tick=3990)]
    empty_after_end = rows + [replace(empty_row(1), start_tick=7000)]
    split = [
        replace(row, start_tick=31, end_tick=900) if row.round_num == 4 else row for row in rows
    ] + [replace(empty_row(1), start_tick=7000)]
    shifted = [replace(row, round_num=row.round_num + 3) for row in play("AAAAAA")] + [
        replace(empty_row(2), start_tick=35),
        replace(empty_row(3), start_tick=35),
        replace(empty_row(1), start_tick=1500),
    ]
    return {
        SHIFTED_LABELS: shifted,
        LATER_ROUND_AS_ONE: later_round_as_one,
        REPLAY_AS_ONE: replay,
        EMPTY_ROW_AS_ONE: empty_after_end,
        SPLIT_EMPTY_ROW: split,
        EARLIER_COPY_AS_ONE: earlier_copy,
    }


# (match_id, tick, round_start_tick, bronze label)
_KILLS = [
    (LATER_ROUND_AS_ONE, 600, REAL_ROUND_ONE_START, 1),
    (LATER_ROUND_AS_ONE, 2100, 2000, 2),
    (LATER_ROUND_AS_ONE, 4100, 4000, 1),  # the round that bronze labels 1 (round 4)
    (REPLAY_AS_ONE, 600, REAL_ROUND_ONE_START, 1),
    (REPLAY_AS_ONE, 4100, 4000, 4),  # the abandoned attempt, labelled 4
    (REPLAY_AS_ONE, 4600, 4500, 1),  # the replay of round 4 labelled 1; play continues after it
    (EARLIER_COPY_AS_ONE, 600, REAL_ROUND_ONE_START, 1),
    (EARLIER_COPY_AS_ONE, 3960, 3950, 1),  # an abandoned attempt of round 4 labelled 1
    (EARLIER_COPY_AS_ONE, 4100, 4000, 4),
    (EMPTY_ROW_AS_ONE, 350, 300, 1),  # a restart before the live round 1
    (EMPTY_ROW_AS_ONE, 600, REAL_ROUND_ONE_START, 1),
    (EMPTY_ROW_AS_ONE, 7100, 7000, 1),  # the restart after the last round
    (SPLIT_EMPTY_ROW, 7100, 7000, 1),
    (SHIFTED_LABELS, 60, 35, 2),  # restore burst of the restart before round 1
    (SHIFTED_LABELS, 1200, 35, 3),  # stale instance label on a kill during round 1
    (SHIFTED_LABELS, 1100, 1000, 4),  # round 1, labelled 4
    (SHIFTED_LABELS, 2100, 2000, 5),
]


def _kill_events() -> pa.Table:
    n = len(_KILLS)
    return _set(
        _expand(build_kill_events_bronze_table(), n),
        match_id=[k[0] for k in _KILLS],
        map_partition=[1] * n,
        tick=[k[1] for k in _KILLS],
        round_start_tick=[k[2] for k in _KILLS],
        round_num=[k[3] for k in _KILLS],
        killer_steam_id=[111 + i for i in range(n)],
        victim_steam_id=[222 + i for i in range(n)],
        killer_name=[f"killer{i}" for i in range(n)],
        victim_name=[f"victim{i}" for i in range(n)],
        weapon_type=[303] * n,
    )


@pytest.fixture()
def silver(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", _bronze_round_events(_maps()))
    write_bronze_table(bronze_root, "kill_events", _kill_events())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    output_root = tmp_path / "silver_out"
    tables = {}
    for entity in ("round_events", "kill_events", "match_metadata"):
        con = duckdb.connect(":memory:")
        pipeline = DUCKDB_PIPELINE_REGISTRY[entity](con, config)
        pipeline.run(write_output=True, output_path=str(output_root))
        tables[entity] = DeltaTable(str(output_root / entity)).to_pyarrow_table().to_pylist()
    return tables


def _rounds(silver, match_id):
    rows = [r for r in silver["round_events"] if r["match_id"] == match_id]
    return {r["round_num"]: r for r in rows}


def _kills(silver, match_id):
    rows = [r for r in silver["kill_events"] if r["match_id"] == match_id]
    return {r["tick"]: r for r in rows}


def _metadata(silver, match_id):
    (row,) = [r for r in silver["match_metadata"] if r["match_id"] == match_id]
    return row


def test_later_round_labelled_one_is_that_round_and_round_one_keeps_its_events(silver):
    rounds = _rounds(silver, LATER_ROUND_AS_ONE)
    assert sorted(rounds) == [1, 2, 3, 4, 5, 6]
    assert rounds[4]["start_tick"] == 4000 and rounds[4]["end_tick"] == 4900
    assert (rounds[4]["ct_score"], rounds[4]["t_score"]) == (4, 0)
    assert rounds[1]["start_tick"] == REAL_ROUND_ONE_START  # reconstructed, no row of its own
    assert rounds[1]["end_tick"] is None

    kills = _kills(silver, LATER_ROUND_AS_ONE)
    assert kills[600]["round_num"] == 1 and not kills[600]["is_aborted_instance"]
    assert kills[4100]["round_num"] == 4 and not kills[4100]["is_aborted_instance"]
    assert kills[2100]["round_num"] == 2

    metadata = _metadata(silver, LATER_ROUND_AS_ONE)
    assert metadata["live_start_tick"] == REAL_ROUND_ONE_START
    assert metadata["tick_base_reset"] is False


def test_later_start_decides_between_a_genuine_round_row_and_a_copy_labelled_one(silver):
    # Replay after a restore: the copy labelled 1 starts later and play continues after it
    # (HLTV counts its kills), so it is round 4; the earlier genuine row is an aborted instance.
    rounds = _rounds(silver, REPLAY_AS_ONE)
    assert sorted(rounds) == [1, 2, 3, 4, 5, 6]
    assert rounds[4]["start_tick"] == 4500 and rounds[4]["end_tick"] == 4900

    kills = _kills(silver, REPLAY_AS_ONE)
    assert (kills[600]["round_num"], kills[600]["round_instance_ordinal"]) == (1, 1)
    assert (kills[4100]["round_num"], kills[4100]["round_instance_ordinal"]) == (4, 1)
    assert kills[4100]["is_aborted_instance"]
    assert (kills[4600]["round_num"], kills[4600]["round_instance_ordinal"]) == (4, 2)
    assert not kills[4600]["is_aborted_instance"]

    metadata = _metadata(silver, REPLAY_AS_ONE)
    assert (metadata["live_start_tick"], metadata["tick_base_reset"]) == (REAL_ROUND_ONE_START, False)

    # The same copy starting before the genuine row is the abandoned attempt and loses to it.
    rounds = _rounds(silver, EARLIER_COPY_AS_ONE)
    assert sorted(rounds) == [1, 2, 3, 4, 5, 6]
    assert rounds[4]["start_tick"] == 4000
    kills = _kills(silver, EARLIER_COPY_AS_ONE)
    assert (kills[3960]["round_num"], kills[3960]["round_instance_ordinal"]) == (4, 1)
    assert kills[3960]["is_aborted_instance"]
    assert (kills[4100]["round_num"], kills[4100]["round_instance_ordinal"]) == (4, 2)
    assert not kills[4100]["is_aborted_instance"]


def test_empty_restart_row_labelled_one_does_not_decide_round_one(silver):
    metadata = _metadata(silver, EMPTY_ROW_AS_ONE)
    assert (metadata["live_start_tick"], metadata["tick_base_reset"]) == (REAL_ROUND_ONE_START, False)

    rounds = _rounds(silver, EMPTY_ROW_AS_ONE)
    assert sorted(rounds) == [1, 2, 3, 4, 5, 6]
    assert rounds[1]["start_tick"] == REAL_ROUND_ONE_START  # not the restart at tick 7000

    kills = _kills(silver, EMPTY_ROW_AS_ONE)
    assert kills[600]["round_num"] == 1 and not kills[600]["is_aborted_instance"]
    assert 350 not in kills  # the earlier restart of round 1 is pre-live: the latest start is live
    assert kills[7100]["is_aborted_instance"]


def test_round_one_without_an_instance_when_its_start_tick_belongs_to_another_round(silver):
    metadata = _metadata(silver, SPLIT_EMPTY_ROW)
    assert metadata["live_start_tick"] is None
    assert metadata["tick_base_reset"] is True  # round 4 starts below round 3 (second demo part)

    rounds = _rounds(silver, SPLIT_EMPTY_ROW)
    assert rounds[1]["start_tick"] is None  # reconstructed, not the restart at tick 7000
    assert _kills(silver, SPLIT_EMPTY_ROW)[7100]["is_aborted_instance"]


def test_only_a_non_empty_row_with_a_start_is_relabelled_to_its_score_sum_when_that_is_one_or_labelled_one():
    from silver.pipeline.round_numbering import corrected_round_num_sql

    con = duckdb.connect(":memory:")
    sql = corrected_round_num_sql()
    rows = con.execute(
        f"""
SELECT {sql} FROM (VALUES
    (1, 13, 4, 91183),
    (1, 0, 1, 31),
    (1, 0, 0, 7000),
    (1, 1, 0, NULL),
    (2, 1, 1, 6000),
    (17, 0, 0, 100),
    (4, 0, 1, 55),
    (4, 1, 0, NULL),
    (4, 0, 0, 35)
) AS t(round_num, ct_score, t_score, start_tick)
"""
    ).fetchall()
    assert [r[0] for r in rows] == [17, 1, 1, 1, 2, 17, 1, 4, 4]


def test_round_one_labelled_above_one_starts_the_live_round_and_earlier_instances_are_pre_live(silver):
    # Bronze labels the rounds 4, 5, ... with no row for rounds 1-3 but empty restart rows labelled
    # 2 and 3 at tick 35 and 1 at tick 1500. Round numbers follow the score (round 1 is the row of
    # score sum 1, start 1000), so the live start is 1000 and the restart at tick 35 is pre-live.
    rounds = _rounds(silver, SHIFTED_LABELS)
    assert sorted(rounds) == [1, 2, 3, 4, 5, 6]
    assert rounds[1]["start_tick"] == 1000

    metadata = _metadata(silver, SHIFTED_LABELS)
    assert (metadata["live_start_tick"], metadata["tick_base_reset"]) == (1000, False)

    kills = _kills(silver, SHIFTED_LABELS)
    assert sorted(kills) == [1100, 2100]  # the rows on the restart instance (tick 35) are removed
    assert kills[1100]["round_num"] == 1 and not kills[1100]["is_aborted_instance"]
    assert kills[2100]["round_num"] == 2
