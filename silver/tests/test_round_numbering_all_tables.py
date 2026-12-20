"""Round numbering and round instances across every silver table.

One synthetic map built from the scenario fixtures, run through the real entity
pipelines on local Delta tables. Bronze ``round_events`` of map 1 (match 1):

    old round  start  end    note
    1          500    3000
    2          3200   6000
    3          6100   0      empty row: a phantom round start (no end, 0-0)
    4          7000   9000   the real round 3 (score 3-0), numbered one too high
    5          9500   0      empty row after the last real round: an unfinished round

Round numbering drops old 3 (merged into the round that follows it) and old 5 (trailing),
so round 3 holds two instances (ticks 6100 and 7000) and, by the user decision on D4, the
rows of the unfinished round: they keep round 3 (no table holds a round number that
round_events lacks) and are flagged post-round. Expected values are written down from the
round-instance and round-numbering contract (``silver/pipeline/round_instances.py``).
"""

from __future__ import annotations

import inspect
from typing import Any, Dict, List, Sequence

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_damage_events_bronze_table,
    build_kill_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)
from test_round_instance_filtering import (
    ENTITY_TABLES,
    _expand,
    _set,
    event_index_table,
    freeze_events_table,
    kill_events_table,
    round_events_table,
)

PHANTOM_TICK = 6100
REAL_TICK = 7000
UNFINISHED_TICK = 9500


def _round_events_with_phantom_and_unfinished_round() -> pa.Table:
    table = round_events_table()
    rows = table.to_pylist()
    for row in rows:
        if row["map_partition"] == 1 and row["start_tick"] == REAL_TICK:
            row["round_num"] = 4  # the real round 3, one too high
    template = dict(next(r for r in rows if r["start_tick"] == REAL_TICK))
    for number, start in ((3, PHANTOM_TICK), (5, UNFINISHED_TICK)):
        rows.append(
            {**template, "round_num": number, "start_tick": start, "end_tick": 0,
             "winner_team": 0, "ct_score": 0, "t_score": 0}
        )
    return pa.Table.from_pylist(rows, schema=table.schema)


def _write_sources(bronze_root, *, skip: Sequence[str] = (), authority: bool = True) -> None:
    sources = {
        "round_events": _round_events_with_phantom_and_unfinished_round,
        "kill_events": kill_events_table,
        "event_index": event_index_table,
        "freeze_time_changed_events": freeze_events_table,
    }
    for name, builder in sources.items():
        if name not in skip:
            write_bronze_table(bronze_root, name, builder())
    if authority:
        write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())


def _build(entity: str, bronze_root, output_root) -> List[Dict[str, Any]]:
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    DUCKDB_PIPELINE_REGISTRY[entity](con, config).run(write_output=True, output_path=str(output_root))
    return DeltaTable(str(output_root / entity)).to_pyarrow_table().to_pylist()


def _map1(rows):
    return [r for r in rows if r["map_partition"] == 1]


# (round_num, ordinal, aborted) of the two instances of round 3.
_EXPECTED_BY_INSTANCE = {
    PHANTOM_TICK: (3, 1, True),   # merged phantom round start: aborted, first by start tick
    REAL_TICK: (3, 2, False),     # the real round 3, second by start tick
}


@pytest.mark.parametrize("entity", sorted(ENTITY_TABLES))
def test_every_table_gets_the_repaired_round_number_and_instance_columns(tmp_path, entity):
    """Every entity with round_num: bronze 4 becomes 3, the phantom instance is aborted."""
    bronze_name, builder = ENTITY_TABLES[entity]
    bronze_root = tmp_path / "bronze"
    _write_sources(bronze_root, skip=(bronze_name,), authority=entity != "player_states")
    write_bronze_table(bronze_root, bronze_name, builder())
    rows = _map1(_build(entity, bronze_root, tmp_path / "silver"))

    by_instance: Dict[int, set] = {}
    for row in rows:
        by_instance.setdefault(row["round_start_tick"], set()).add(
            (row["round_num"], row["round_instance_ordinal"], row["is_aborted_instance"])
        )
    assert by_instance[PHANTOM_TICK] == {_EXPECTED_BY_INSTANCE[PHANTOM_TICK]}
    if entity != "player_states":  # its fixture has no row after the start of the real instance
        assert by_instance[REAL_TICK] == {_EXPECTED_BY_INSTANCE[REAL_TICK]}
    # no table holds a bronze number of the dropped rows (4 and 5)
    assert {r["round_num"] for r in rows} <= {1, 2, 3}


def test_round_events_follow_the_merged_round(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_sources(bronze_root)
    rows = sorted(_map1(_build("round_events", bronze_root, tmp_path / "silver")), key=lambda r: r["round_num"])
    assert [r["round_num"] for r in rows] == [1, 2, 3]  # no round 4 or 5
    last = rows[-1]
    # round 3 is backed by the real instance, which now ranks second in the round
    assert (last["start_tick"], last["round_instance_ordinal"], last["is_aborted_instance"]) == (REAL_TICK, 2, False)
    assert [r["round_instance_ordinal"] for r in rows[:2]] == [1, 1]


def _kill_rows(ticks_rst_labels: Sequence[tuple]) -> pa.Table:
    n = len(ticks_rst_labels)
    table = _expand(build_kill_events_bronze_table(), n)
    return _set(
        table,
        tick=[t[0] for t in ticks_rst_labels],
        round_start_tick=[t[1] for t in ticks_rst_labels],
        round_num=[t[2] for t in ticks_rst_labels],
        killer_steam_id=[111] * n,
        victim_steam_id=[222] * n,
        killer_name=["killerA"] * n,
        victim_name=["killerB"] * n,
        killer_team=[2] * n,
        victim_team=[3] * n,
        weapon_type=[303] * n,
        weapon_class=[4] * n,
    )


def test_rows_of_an_unfinished_trailing_round_keep_the_last_round_number_and_are_post_round(tmp_path):
    """User decision D4: kept, post-round, numbered like the last real round, none deleted."""
    kills = [
        (550, 500, 1),
        (7100, REAL_TICK, 4),
        (9600, UNFINISHED_TICK, 5),   # rows of the unfinished round
        (9700, UNFINISHED_TICK, 5),
    ]
    bronze_root = tmp_path / "bronze"
    _write_sources(bronze_root, skip=("kill_events",))
    write_bronze_table(bronze_root, "kill_events", _kill_rows(kills))
    rows = sorted(_map1(_build("kill_events", bronze_root, tmp_path / "silver")), key=lambda r: r["tick"])

    assert [
        (r["tick"], r["round_num"], r["is_post_round"], r["round_instance_ordinal"], r["is_aborted_instance"])
        for r in rows
    ] == [
        (550, 1, False, 1, False),
        (7100, 3, False, 2, False),
        (9600, 3, True, 3, False),
        (9700, 3, True, 3, False),
    ]


def test_damage_health_cap_does_not_carry_health_across_a_merged_phantom_instance(tmp_path):
    """The victim has 40 HP at the end of the phantom instance but 100 at the start of the real one."""
    hits = [
        # tick, round_start_tick, bronze round, damage, health remaining
        (6200, PHANTOM_TICK, 3, 60, 40),
        (7100, REAL_TICK, 4, 50, 50),
        (7200, REAL_TICK, 4, 20, 30),
    ]
    n = len(hits)
    table = _set(
        _expand(build_damage_events_bronze_table(), n),
        tick=[h[0] for h in hits],
        round_start_tick=[h[1] for h in hits],
        round_num=[h[2] for h in hits],
        attacker_steam_id=[111] * n,
        victim_steam_id=[222] * n,
        health_damage=[h[3] for h in hits],
        health_remaining=[h[4] for h in hits],
    )
    bronze_root = tmp_path / "bronze"
    _write_sources(bronze_root)
    write_bronze_table(bronze_root, "damage_events", table)
    rows = sorted(_map1(_build("damage_events", bronze_root, tmp_path / "silver")), key=lambda r: r["tick"])

    assert [r["round_num"] for r in rows] == [3, 3, 3]
    # damage is capped by the health before the hit inside the same instance only
    assert [r["health_damage"] for r in rows] == [60, 50, 20]


def test_every_entity_transform_reads_the_relation_the_pre_transform_steps_produced():
    """Guards the class of defect behind D1: a transform that reads an earlier CTE skips the
    round numbering, the round-instance columns and the clan relabel."""
    pre_transform_ctes = (
        "_deduped", "_base", "_round_instance", "_round_renumbered", "_round_numbered", "_clan_cleaned",
    )
    own_source_entities = {"match_metadata", "dq_rejected_maps", "event_state_availability"}
    checked = 0
    for entity, cls in DUCKDB_PIPELINE_REGISTRY.items():
        if entity in own_source_entities:
            continue
        source = inspect.getsource(cls._build_transform_sql) + inspect.getsource(cls.run)
        for name in pre_transform_ctes:
            assert f"FROM {name}" not in source, (entity, name)
        checked += 1
    assert checked >= 10
