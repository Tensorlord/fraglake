"""player_states round time from bronze team_states.

The parser's periodic player sampler never sets ``round_time_from_freeze_end``: bronze
holds 0.0 with an empty source, while the team snapshot of the same tick carries the
round clock. Rule under test (spec ``silver-data-integrity-spec.md``, "Position samples
(extended scope)"): a player row with an empty source takes the team value of the same
raw ``(map_partition, round_num, tick)``, only when all team rows of that tick agree on
value and a non-empty source; otherwise the row gets NULL, never 0.0. A value the parser
set (non-empty source) is never replaced.

Expected values are tick arithmetic at 64 ticks per second, written down here and not
taken from the code under test. Map 1, round 1 of the main scenario:

    round_start_tick 1000, freeze end at tick 2280
    tick 1600: (1600 - 1000) / 64 = 9.375 s since round start ('round_start')
    tick 2920: (2920 - 2280) / 64 = 10.0 s since freeze end ('freeze_end')
    tick 3000: (3000 - 2280) / 64 = 11.25 s since freeze end ('freeze_end')
"""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Optional, Sequence, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    build_player_states_bronze_table,
    make_local_config,
    write_bronze_table,
)
from test_round_instance_filtering import (
    _write_registry_sources,
    player_states_table as instance_scenario_player_states_table,
)

_MATCH_DATE = date(2026, 4, 11)
_CT, _T = 3, 2

# (map_partition, round_num, tick, steam_id, round_time, source) of the player rows.
PlayerRow = Tuple[int, int, int, int, float, str]
# (map_partition, round_num, tick, team, round_time, source) of the team rows.
TeamRow = Tuple[int, int, int, int, Optional[float], Optional[str]]


def _player_table(rows: Sequence[PlayerRow]) -> pa.Table:
    base = build_player_states_bronze_table()
    n = len(rows)
    table = base.take(pa.array([i % base.num_rows for i in range(n)]))

    def put(name: str, values: Sequence[Any], type_: Optional[pa.DataType] = None) -> None:
        nonlocal table
        type_ = type_ or table.schema.field(name).type
        table = table.set_column(table.column_names.index(name), name, pa.array(list(values), type=type_))

    put("map_partition", [r[0] for r in rows])
    put("round_num", [r[1] for r in rows])
    put("tick", [r[2] for r in rows])
    put("steam_id_64", [r[3] for r in rows])
    put("player_name", [f"player{r[3]}" for r in rows])
    put("clan_name", ["ClanA" if r[3] == 111 else "ClanB" for r in rows])
    return _with_round_time(table, [r[4] for r in rows], [r[5] for r in rows])


def _with_round_time(table: pa.Table, values: Sequence[float], sources: Sequence[str]) -> pa.Table:
    table = table.append_column("round_time_from_freeze_end", pa.array(list(values), type=pa.float64()))
    return table.append_column("round_time_from_freeze_end_source", pa.array(list(sources), type=pa.string()))


def _team_table(rows: Sequence[TeamRow]) -> pa.Table:
    return pa.table(
        {
            "match_id": pa.array([1] * len(rows), type=pa.int64()),
            "map_partition": pa.array([r[0] for r in rows], type=pa.int64()),
            "match_date": pa.array([_MATCH_DATE] * len(rows), type=pa.date32()),
            "round_num": pa.array([r[1] for r in rows], type=pa.int64()),
            "tick": pa.array([r[2] for r in rows], type=pa.int64()),
            "team": pa.array([r[3] for r in rows], type=pa.int64()),
            "round_time_from_freeze_end": pa.array([r[4] for r in rows], type=pa.float64()),
            "round_time_from_freeze_end_source": pa.array([r[5] for r in rows], type=pa.string()),
        }
    )


def _both_teams(map_partition: int, round_num: int, tick: int, value, source) -> List[TeamRow]:
    return [
        (map_partition, round_num, tick, _CT, value, source),
        (map_partition, round_num, tick, _T, value, source),
    ]


def _run(tmp_path, player: pa.Table, team: Optional[pa.Table]):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "player_states", player)
    if team is not None:
        write_bronze_table(bronze_root, "team_states", team)
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    config.monitoring.track_metrics = True
    output_root = tmp_path / "silver"
    con = duckdb.connect(":memory:")
    pipeline = DUCKDB_PIPELINE_REGISTRY["player_states"](con, config)
    pipeline.run(write_output=True, output_path=str(output_root))
    rows = DeltaTable(str(output_root / "player_states")).to_pyarrow_table().to_pylist()
    return sorted(rows, key=lambda r: (r["map_partition"], r["tick"], r["steam_id_64"])), pipeline


def _round_time(rows: Sequence[Dict[str, Any]]):
    return [
        (r["tick"], r["steam_id_64"], r["round_time_from_freeze_end"], r["round_time_from_freeze_end_source"])
        for r in rows
    ]


def _main_scenario_player_rows() -> List[PlayerRow]:
    placeholder = (0.0, "")
    ticks = (1600, 2920, 3000, 3500, 3600, 3700)
    return [(1, 1, tick, steam, *placeholder) for tick in ticks for steam in (111, 222)]


def test_empty_source_rows_take_the_agreed_team_round_time(tmp_path):
    player = _player_table(_main_scenario_player_rows())
    team = _team_table(
        _both_teams(1, 1, 1600, 9.375, "round_start")        # (1600 - 1000) / 64
        + _both_teams(1, 1, 2920, 10.0, "freeze_end")        # (2920 - 2280) / 64
    )
    rows, _ = _run(tmp_path, player, team)

    by_tick = {tick: [r for r in _round_time(rows) if r[0] == tick] for tick in (1600, 2920)}
    assert by_tick[1600] == [(1600, 111, 9.375, "round_start"), (1600, 222, 9.375, "round_start")]
    assert by_tick[2920] == [(2920, 111, 10.0, "freeze_end"), (2920, 222, 10.0, "freeze_end")]


def test_a_value_set_by_the_parser_is_never_replaced(tmp_path):
    parser_value = 11.25  # (3000 - 2280) / 64
    player = _player_table([(1, 1, 3000, steam, parser_value, "freeze_end") for steam in (111, 222)])
    team = _team_table(_both_teams(1, 1, 3000, 99.0, "round_start"))
    rows, _ = _run(tmp_path, player, team)

    assert _round_time(rows) == [(3000, 111, 11.25, "freeze_end"), (3000, 222, 11.25, "freeze_end")]


@pytest.mark.parametrize(
    "team_rows",
    [
        pytest.param([], id="no_team_snapshot_for_the_tick"),
        pytest.param(
            [(1, 1, 3500, _CT, 12.5, "freeze_end"), (1, 1, 3500, _T, 12.0, "freeze_end")],
            id="ct_and_t_disagree_on_the_value",
        ),
        pytest.param(
            [(1, 1, 3500, _CT, 12.5, "freeze_end"), (1, 1, 3500, _T, 12.5, "round_start")],
            id="ct_and_t_disagree_on_the_source",
        ),
        pytest.param(
            [(1, 1, 3500, _CT, 12.5, "freeze_end"), (1, 1, 3500, _T, None, None)],
            id="one_team_row_has_no_value",
        ),
        pytest.param(_both_teams(1, 1, 3500, 0.0, ""), id="team_value_has_an_empty_source"),
        pytest.param(_both_teams(1, 2, 3500, 12.5, "freeze_end"), id="team_snapshot_of_another_round"),
        pytest.param(_both_teams(1, 1, 3501, 12.5, "freeze_end"), id="team_snapshot_of_another_tick"),
        pytest.param(_both_teams(2, 1, 3500, 12.5, "freeze_end"), id="team_snapshot_of_another_map"),
    ],
)
def test_without_an_agreed_team_value_the_row_gets_null_not_zero(tmp_path, team_rows):
    player = _player_table([(1, 1, 3500, steam, 0.0, "") for steam in (111, 222)])
    # a second, valid snapshot elsewhere keeps the team table non-empty in the "no snapshot" case
    team = _team_table([*team_rows, *_both_teams(1, 1, 100, 1.0, "round_start")])
    rows, _ = _run(tmp_path, player, team)

    assert [(r["tick"], r["round_time_from_freeze_end"]) for r in rows] == [(3500, None), (3500, None)]


def test_duplicate_team_rows_of_one_tick_do_not_multiply_player_rows(tmp_path):
    player = _player_table([(1, 1, 1600, steam, 0.0, "") for steam in (111, 222)])
    team = _team_table(_both_teams(1, 1, 1600, 9.375, "round_start") * 3)
    rows, _ = _run(tmp_path, player, team)

    assert _round_time(rows) == [(1600, 111, 9.375, "round_start"), (1600, 222, 9.375, "round_start")]


def test_map_partition_zero_in_both_tables_joins_after_normalisation_to_one(tmp_path):
    player = _player_table([(0, 1, 1600, steam, 0.0, "") for steam in (111, 222)])
    team = _team_table(_both_teams(0, 1, 1600, 9.375, "round_start"))
    rows, _ = _run(tmp_path, player, team)

    assert [r["map_partition"] for r in rows] == [1, 1]
    assert _round_time(rows) == [(1600, 111, 9.375, "round_start"), (1600, 222, 9.375, "round_start")]


def test_without_bronze_team_states_empty_source_rows_get_null(tmp_path):
    player = _player_table([(1, 1, 1600, 111, 0.0, ""), (1, 1, 2920, 111, 10.0, "freeze_end")])
    rows, pipeline = _run(tmp_path, player, team=None)

    assert _round_time(rows) == [(1600, 111, None, ""), (2920, 111, 10.0, "freeze_end")]
    assert pipeline.stats["team_round_time"]["enabled"] is False


def test_bronze_without_round_time_columns_is_left_unchanged(tmp_path):
    player = build_player_states_bronze_table()
    rows, pipeline = _run(tmp_path, player, team=None)

    assert "round_time_from_freeze_end" not in rows[0]
    assert "team_round_time" not in pipeline.stats


def test_team_round_time_is_joined_on_raw_bronze_keys_before_round_renumbering(tmp_path):
    """Scenario of test_round_instance_filtering: the player row at tick 650 is labelled round 0
    in bronze and becomes round 1 (instance 500) in silver. Its team row is keyed by the raw label.
    """
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root, skip=("player_states",), authority=False)
    n_player = instance_scenario_player_states_table()
    player = _with_round_time(n_player, [0.0] * n_player.num_rows, [""] * n_player.num_rows)
    write_bronze_table(bronze_root, "player_states", player)
    team = _team_table(
        _both_teams(1, 0, 650, 2.34375, "round_start")        # (650 - 500) / 64, raw label 0
        + _both_teams(1, 1, 650, 99.0, "freeze_end")          # same tick, other raw round: never used
        + _both_teams(1, 1, 3100, 9.375, "freeze_end")        # (3100 - 2500) / 64
        + _both_teams(2, 4, 120, 1.359375, "round_start")     # (120 - 33) / 64
    )
    write_bronze_table(bronze_root, "team_states", team)
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    output_root = tmp_path / "silver"
    pipeline = DUCKDB_PIPELINE_REGISTRY["player_states"](duckdb.connect(":memory:"), config)
    pipeline.run(write_output=True, output_path=str(output_root))
    rows = DeltaTable(str(output_root / "player_states")).to_pyarrow_table().to_pylist()
    rows.sort(key=lambda r: (r["map_partition"], r["tick"]))

    assert [
        (r["map_partition"], r["tick"], r["round_num"], r["round_time_from_freeze_end"]) for r in rows
    ] == [
        (1, 650, 1, 2.34375),
        (1, 3100, 1, 9.375),
        (1, 3200, 1, None),     # no team row at this tick
        (1, 3250, 2, None),
        (1, 6150, 3, None),
        (2, 120, 4, 1.359375),
    ]
