"""Player side evidence for the team stamp, built from bronze player_states.

The evidence says, per round and side, how many players stand there whose clan on the map
(the pooled majority) is a given clan. Expected values are written down from the match
the fixture describes: players 1-5 play for Alpha and start CT, players 6-10 play for
Bravo; the sides swap before round 13.
"""

from datetime import date

import duckdb
import pyarrow as pa
import pytest

from silver.pipeline import team_side_evidence
from silver.pipeline.duckdb_base_pipeline import DuckDBBaseEntityPipeline
from silver.pipeline.duckdb_entity_pipelines import (
    PlayerStatesDuckDBPipeline,
    TeamEventStatesDuckDBPipeline,
    TeamStatesDuckDBPipeline,
)

from duckdb_golden_helpers import (
    _with_metadata_columns,
    arrow_table,
    build_player_states_bronze_table,
    make_local_config,
    write_bronze_table,
)

T, CT = 2, 3
ALPHA = [f"alpha{i}" for i in range(1, 6)]
BRAVO = [f"bravo{i}" for i in range(1, 6)]


def _alpha_side(round_num):
    return CT if round_num <= 12 else T


def _player_states(rounds, off_schedule=(), label_offset=0, match_id=1):
    """Two samples of every player per round, labelled ``round + label_offset`` (bronze
    numbering that drifted from the score)."""
    template = build_player_states_bronze_table().to_pylist()[0]
    rows = []
    for round_num in rounds:
        tick = 1000 * round_num + 10
        for name in ALPHA + BRAVO:
            is_alpha = name in ALPHA
            side = _alpha_side(round_num) if is_alpha else (T if _alpha_side(round_num) == CT else CT)
            if round_num in off_schedule:
                side = T if side == CT else CT
            for sample in range(2):
                tick += 1
                rows.append(
                    {
                        **template,
                        "match_id": match_id,
                        "round_num": round_num + label_offset,
                        "tick": tick,
                        "steam_id_64": 7000 + (ALPHA + BRAVO).index(name),
                        "player_name": name,
                        "clan_name": "Alpha" if is_alpha else "Bravo",
                        "team": side,
                    }
                )
    schema = build_player_states_bronze_table().schema
    return pa.Table.from_pylist(rows, schema=schema)


def _evidence(tmp_path, table, pipeline_class=TeamStatesDuckDBPipeline):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "player_states", table)
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["scope_columns"] = ["match_id", "map_partition"]
    con = duckdb.connect(":memory:")
    pipeline = pipeline_class(con, config)
    status = pipeline._ensure_team_side_evidence()
    return con, pipeline, status


def _rows(con):
    return {
        (round_num, team, clan): players
        for round_num, team, clan, players in con.execute(
            f"SELECT round_num, team, clan_norm, players FROM {team_side_evidence.EVIDENCE_TABLE}"
        ).fetchall()
    }


@pytest.mark.parametrize("pipeline_class", [TeamStatesDuckDBPipeline, TeamEventStatesDuckDBPipeline,
                                             PlayerStatesDuckDBPipeline])
def test_evidence_counts_the_players_of_a_clan_on_each_side(tmp_path, pipeline_class):
    con, _, status = _evidence(tmp_path, _player_states(range(1, 15), off_schedule={3}), pipeline_class)
    assert status.ready, status.reason
    rows = _rows(con)
    for round_num in range(1, 15):
        alpha_side = _alpha_side(round_num)
        if round_num == 3:
            alpha_side = T
        bravo_side = T if alpha_side == CT else CT
        assert rows[(round_num, alpha_side, "alpha")] == 5
        assert rows[(round_num, bravo_side, "bravo")] == 5
    assert len(rows) == 14 * 2


def test_evidence_is_built_once_per_run_and_reused(tmp_path):
    con, pipeline, status = _evidence(tmp_path, _player_states(range(1, 5)))
    assert status.reused is False
    config = pipeline.config
    second = TeamEventStatesDuckDBPipeline(con, config)._ensure_team_side_evidence()
    assert second.ready and second.reused is True


def test_evidence_is_unavailable_without_readable_player_states(tmp_path):
    con = duckdb.connect(":memory:")
    config = make_local_config(tmp_path / "empty_bronze")
    config.data_quality.clan_name_cleaning["scope_columns"] = ["match_id", "map_partition"]
    status = TeamStatesDuckDBPipeline(con, config)._ensure_team_side_evidence()
    assert status.ready is False
    assert status.reason == "player_clan_majority_unavailable"


def test_player_without_a_clan_majority_is_not_counted(tmp_path):
    """A stand-in whose clans are tied over the map has no majority clan and shows no side."""
    table = _player_states(range(1, 3))
    rows = table.to_pylist()
    standin = [
        {**row, "player_name": "standin", "steam_id_64": 7999,
         "clan_name": "Alpha" if row["tick"] % 2 else "Bravo", "tick": row["tick"] + 10_000}
        for row in rows
        if row["player_name"] == "alpha1"
    ]
    con, _, status = _evidence(tmp_path, pa.Table.from_pylist(rows + standin, schema=table.schema))
    assert status.ready, status.reason
    assert _rows(con)[(1, CT, "alpha")] == 5
    assert {clan for (_, _, clan) in _rows(con)} == {"alpha", "bravo"}
    assert sum(n for (r, _, _), n in _rows(con).items() if r == 1) == 10


def _round_events(count, label_offset):
    """Decided rounds 1..count won by CT (score sum = round), labelled ``round + label_offset``."""
    rows = {
        "match_id": [1] * count,
        "map_partition": [1] * count,
        "match_date": [date(2026, 4, 11)] * count,
        "round_num": [real + label_offset for real in range(1, count + 1)],
        "round_start_count": [1] * count,
        "start_tick": [1000 * real for real in range(1, count + 1)],
        "end_tick": [1000 * real + 900 for real in range(1, count + 1)],
        "winner_team": [CT] * count,
        "ct_score": list(range(1, count + 1)),
        "t_score": [0] * count,
        "round_end_reason": [1] * count,
        "t_clan_name": ["Bravo"] * count,
        "ct_clan_name": ["Alpha"] * count,
    }
    types = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(), "round_start_count": pa.int64(),
        "start_tick": pa.int64(), "end_tick": pa.int64(), "winner_team": pa.int64(),
        "ct_score": pa.int64(), "t_score": pa.int64(),
        "round_end_reason": pa.int64(), "t_clan_name": pa.string(), "ct_clan_name": pa.string(),
    }
    _with_metadata_columns(rows, types, count)
    return arrow_table(rows, types)


def test_rounds_of_the_evidence_follow_the_round_numbering_of_the_silver_rows(tmp_path):
    """Bronze labels every round one too high; the silver round number is the score sum, and
    the evidence must use it so that it meets the team rows of the same round."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", _round_events(14, label_offset=1))
    con, pipeline, status = _evidence(tmp_path, _player_states(range(1, 15), label_offset=1))
    assert status.ready, status.reason
    assert sorted({r for (r, _, _) in _rows(con)}) == list(range(1, 15))


# -- evidence built per group of matches ---------------------------------------


def _two_matches_with_a_conflicting_copy():
    """Matches 11, 12 and 13 with the same players; in match 12 one sample of alpha1 exists
    twice (same key) with the two copies on different sides."""
    tables = [
        _player_states(range(1, 15), match_id=match_id, off_schedule={3} if match_id == 12 else ())
        for match_id in (11, 12, 13)
    ]
    rows = [row for table in tables for row in table.to_pylist()]
    copy = next(row for row in rows if row["match_id"] == 12 and row["player_name"] == "alpha1")
    rows.append({**copy, "team": T if copy["team"] == CT else CT})
    return pa.Table.from_pylist(rows, schema=tables[0].schema)


def _evidence_rows(con):
    return sorted(
        con.execute(
            f"SELECT match_id, map_partition, round_num, round_instance_ordinal, team, clan_norm, players "
            f"FROM {team_side_evidence.EVIDENCE_TABLE}"
        ).fetchall()
    )


def test_evidence_built_per_group_of_matches_equals_the_evidence_of_one_statement(tmp_path, monkeypatch):
    table = _two_matches_with_a_conflicting_copy()
    monkeypatch.setattr(DuckDBBaseEntityPipeline, "TEAM_SIDE_CHUNK_ROWS", 10**9)
    whole_con, whole_pipeline, whole_status = _evidence(tmp_path / "whole", table)
    scope = ["match_id", "map_partition"]
    assert len(PlayerStatesDuckDBPipeline(whole_con, whole_pipeline.config)._team_side_rows_chunks_sql(scope)) == 1

    one_match_rows = len(table.to_pylist()) // 3
    monkeypatch.setattr(DuckDBBaseEntityPipeline, "TEAM_SIDE_CHUNK_ROWS", one_match_rows)
    chunk_con, chunk_pipeline, chunk_status = _evidence(tmp_path / "chunked", table)
    statements = PlayerStatesDuckDBPipeline(chunk_con, chunk_pipeline.config)._team_side_rows_chunks_sql(scope)

    assert whole_status.ready and chunk_status.ready
    assert len(statements) == 3
    assert _evidence_rows(chunk_con) == _evidence_rows(whole_con)
    assert (chunk_status.rows, chunk_status.maps) == (whole_status.rows, whole_status.maps)
    # Written down from the match the fixture describes: five players of a clan on each side,
    # every round of every match (match 12 round 3 is off the schedule).
    by_match = {}
    for match_id, _, round_num, _, team, clan, players in _evidence_rows(chunk_con):
        by_match.setdefault(match_id, set()).add((round_num, team, clan, players))
    assert set(by_match) == {11, 12, 13}
    for match_id in (11, 13):
        for round_num in range(1, 15):
            assert (round_num, _alpha_side(round_num), "alpha", 5) in by_match[match_id]


def test_a_failing_group_leaves_no_evidence_behind():
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TEMP TABLE _majority AS SELECT 'p' AS k_player, 1 AS k_scope_0, 1 AS k_scope_1, 'c' AS k_clan_norm"
    )
    good = (
        "SELECT 1 AS match_id, 1 AS map_partition, 1 AS round_num, "
        "CAST(1 AS SMALLINT) AS round_instance_ordinal, 2 AS team, 'p' AS vote_player"
    )
    with pytest.raises(duckdb.Error):
        team_side_evidence.ensure(
            con,
            player_rows_sql=[good, "SELECT * FROM a_table_that_does_not_exist"],
            majority_table="_majority",
            scope_columns=["match_id", "map_partition"],
            signature="s",
        )
    assert team_side_evidence.find(con, "s") is None
    assert not team_side_evidence._relation_exists(con, team_side_evidence.EVIDENCE_TABLE)


@pytest.mark.parametrize(
    "counts, max_rows, expected",
    [
        ([], 10, []),
        ([(5, 3)], 10, [(5, 5)]),
        ([(3, 4), (1, 4), (2, 4)], 10, [(1, 2), (3, 3)]),
        ([(1, 4), (2, 4), (3, 4)], 8, [(1, 2), (3, 3)]),
        ([(1, 20), (2, 1), (3, 1)], 10, [(1, 1), (2, 3)]),
        ([(1, 5), (None, 99), (2, 5)], 10, [(1, 2)]),
        ([(1, 3), (1, 3), (2, 3)], 6, [(1, 1), (2, 2)]),
        ([(1, 3), ("a", 3)], 10, []),
    ],
)
def test_match_chunks_cover_every_match_once_in_id_order(counts, max_rows, expected):
    assert team_side_evidence.plan_match_chunks(counts, max_rows) == expected
