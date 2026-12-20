"""Rows whose round start tick the round-instance registry does not know.

Same synthetic map as ``test_round_numbering_all_tables``: bronze ``round_events`` of map 1
(match 1) has a phantom round start (old round 3, tick 6100), the real round 3 numbered 4
(tick 7000) and an unfinished trailing round 5 (tick 9500). After the renumbering round 3
holds the registry instances 6100 (aborted, ordinal 1), 7000 (ordinal 2) and 9500
(post-round, ordinal 3).

An "unplaced" row carries a ``round_start_tick`` that no registry instance has (T11 gives it
neutral flags: ordinal 1, not aborted, not post-round). In a renumbered round it must get
the consequences of the dropped round it belongs to, like the registry instances do (the
round-numbering contract of ``silver/pipeline/round_instances.py``):

* old round of a dropped trailing round -> ``is_post_round`` true;
* old round of a merged phantom round -> ``is_aborted_instance`` true;
* an ordinal after every registry instance of the final round, one per distinct start tick,
  so no (round, ordinal) pair names two start ticks.
"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple

import pyarrow as pa
import pytest

from duckdb_golden_helpers import write_bronze_table
from test_round_instance_filtering import ENTITY_TABLES
from test_round_numbering_all_tables import (
    PHANTOM_TICK,
    REAL_TICK,
    _build,
    _map1,
    _write_sources,
)

# Entities placed by their own round_start_tick column (PLACEMENT_BY_ENTITY == "key") that
# have a built-data fixture. kill_events and freeze_events are also sources of the registry,
# so a start tick added to their bronze table is a registry instance, not an unplaced row.
KEY_PLACED_ENTITIES = ("kill_events", "damage_events", "economy_events", "freeze_events")
UNPLACED_ENTITIES = ("damage_events", "economy_events")

UNPLACED_PHANTOM = 6150      # bronze round 3 (the merged phantom round), between 6100 and 7000
UNPLACED_REAL = 7050         # bronze round 4 (the real round 3)
UNPLACED_TRAILING = 9300     # bronze round 5 (the unfinished trailing round)
UNPLACED_ROUND_ONE = 520     # bronze round 1: a round no dropped row was attached to

# (tick, round_start_tick, bronze round) of the rows added to every fixture.
_EXTRA_ROWS = [
    (UNPLACED_PHANTOM + 7, UNPLACED_PHANTOM, 3),
    (UNPLACED_REAL + 7, UNPLACED_REAL, 4),
    (UNPLACED_TRAILING + 7, UNPLACED_TRAILING, 5),
    (UNPLACED_ROUND_ONE + 7, UNPLACED_ROUND_ONE, 1),
]


def _with_unplaced_rows(table: pa.Table, extra_rows: Sequence[Tuple[int, int, int]] = tuple(_EXTRA_ROWS)) -> pa.Table:
    rows = table.to_pylist()
    template = next(r for r in rows if r["map_partition"] == 1 and r["round_start_tick"] == REAL_TICK)
    for tick, start, bronze_round in extra_rows:
        rows.append({**template, "tick": tick, "round_start_tick": start, "round_num": bronze_round})
    return pa.Table.from_pylist(rows, schema=table.schema)


def _silver_rows(entity: str, tmp_path) -> List[Dict[str, Any]]:
    bronze_name, builder = ENTITY_TABLES[entity]
    bronze_root = tmp_path / "bronze"
    _write_sources(bronze_root, skip=(bronze_name,))
    write_bronze_table(bronze_root, bronze_name, _with_unplaced_rows(builder()))
    return _map1(_build(entity, bronze_root, tmp_path / "silver"))


def _flags_by_start(rows: Sequence[Dict[str, Any]]) -> Dict[int, set]:
    by_start: Dict[int, set] = {}
    for row in rows:
        by_start.setdefault(row["round_start_tick"], set()).add(
            (row["round_num"], row["round_instance_ordinal"], row["is_aborted_instance"], row["is_post_round"])
        )
    return by_start


@pytest.mark.parametrize("entity", UNPLACED_ENTITIES)
def test_unplaced_rows_of_renumbered_rounds_get_the_consequences_of_their_dropped_round(tmp_path, entity):
    by_start = _flags_by_start(_silver_rows(entity, tmp_path))

    # registry instances (unchanged by this task's round 3 fix)
    assert by_start[PHANTOM_TICK] == {(3, 1, True, False)}
    assert by_start[REAL_TICK] == {(3, 2, False, False)}
    # unplaced rows: after the registry instances (ordinal 3 is the post-round instance 9500),
    # one ordinal per start tick, in start-tick order
    assert by_start[UNPLACED_PHANTOM] == {(3, 4, True, False)}       # merged phantom: aborted
    assert by_start[UNPLACED_REAL] == {(3, 5, False, False)}         # the real round: neither flag
    assert by_start[UNPLACED_TRAILING] == {(3, 6, False, True)}      # dropped trailing round: post-round
    # a round that no dropped row was attached to keeps the neutral flags of an unplaced row
    assert by_start[UNPLACED_ROUND_ONE] == {(1, 1, False, False)}


def _ordinal_and_flag_violations(rows: Sequence[Dict[str, Any]]) -> Tuple[List[Any], List[Any]]:
    """Generic invariants over any silver table that has round_num and the instance columns.

    ``is_post_round`` is a row flag (rows after the end of a decided round are post-round rows
    of an otherwise normal instance), so only ordinal and aborted flag are held to one value
    per instance."""
    starts_by_ordinal: Dict[Tuple[Any, Any], set] = {}
    flags_by_start: Dict[Tuple[Any, Any], set] = {}
    for row in rows:
        starts_by_ordinal.setdefault((row["round_num"], row["round_instance_ordinal"]), set()).add(
            row["round_start_tick"]
        )
        flags_by_start.setdefault((row["round_num"], row["round_start_tick"]), set()).add(
            (row["round_instance_ordinal"], row["is_aborted_instance"])
        )
    duplicates = [key for key, starts in starts_by_ordinal.items() if len(starts) > 1]
    inconsistent = [key for key, flags in flags_by_start.items() if len(flags) > 1]
    return duplicates, inconsistent


@pytest.mark.parametrize("entity", sorted(ENTITY_TABLES))
def test_no_two_start_ticks_share_a_round_and_ordinal_and_every_instance_has_one_ordinal_and_aborted_flag(
    tmp_path, entity
):
    """No (match, map, round, ordinal) names two start ticks; one start tick has one ordinal and aborted flag.

    The control row of the untouched round 1 is left out: an unplaced row of a round that was
    never renumbered keeps the neutral flags of the round-instance registry.

    Entities placed by tick or event id (``player_states``, ``player_event_states``) have no
    unplaced rows in their fixtures; the invariant is still asserted on their output."""
    bronze_name, builder = ENTITY_TABLES[entity]
    table = (
        _with_unplaced_rows(builder(), [r for r in _EXTRA_ROWS if r[2] != 1])
        if entity in KEY_PLACED_ENTITIES
        else builder()
    )
    bronze_root = tmp_path / "bronze"
    _write_sources(bronze_root, skip=(bronze_name,), authority=entity != "player_states")
    write_bronze_table(bronze_root, bronze_name, table)
    rows = _map1(_build(entity, bronze_root, tmp_path / "silver"))
    duplicates, inconsistent = _ordinal_and_flag_violations(rows)
    assert not duplicates, f"{entity}: (round, ordinal) shared by several start ticks: {duplicates}"
    assert not inconsistent, f"{entity}: one start tick with several ordinals or aborted flags: {inconsistent}"


def test_unplaced_start_ticks_rank_by_start_tick_behind_the_registry_instances(tmp_path):
    """The registry holds three instances of round 3 (ordinals 1..3, the last is tick 9500)."""
    registry_instances_of_round_3 = 3
    rows = _silver_rows("damage_events", tmp_path)
    ordinals = {r["round_start_tick"]: r["round_instance_ordinal"] for r in rows if r["round_num"] == 3}
    assert ordinals[UNPLACED_PHANTOM] == registry_instances_of_round_3 + 1
    assert ordinals[UNPLACED_PHANTOM] < ordinals[UNPLACED_REAL] < ordinals[UNPLACED_TRAILING]
