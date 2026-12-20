"""``is_restored_start`` is on every table placed on a round instance.

Spec ``silver-boundary-rows-spec.md`` S2 puts the column on "the round-instance placed tables".
The 13 tables are the ones the round-instance contract (``silver/pipeline/round_instances.py``) lists under "Placement"
(``round_events`` is placed too but holds no rows of a round, so it has no instance flags).
Only four of them hold start-of-round rows (``test_round_instance_restored_start.py`` covers
those); on the other nine the flag is FALSE on every row and the voiding is unchanged: a
``round_start`` / ``freeze_time_start`` row between the start and the restore burst is still
removed.

Synthetic map (the one of ``test_round_instance_restored_start.py``): live instance at tick 500
with a restore burst at tick 1000, round 3 at tick 7000 without a burst. Rows of every table:

    tick  event   expected
    500   e01     voided (start row before the burst; restored only in the four start tables)
    700   e03     voided
    1000  e05     voided (start row at the burst tick; restored only in the four start tables)
    1200  e06     live, not restored
    7100  e14     live, not restored
"""

from __future__ import annotations

from typing import List

import duckdb
import pytest

from silver.pipeline import round_instances
from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import make_local_config

from test_round_instance_restored_start import _write_bronze

# The 13 placed tables, as listed in the round-instance contract ("Columns" and "Placement"); the three bomb tables
# are written by the one ``bomb_events`` entity.
PLACED_TABLES = [
    "kill_events", "damage_events", "flash_events", "grenade_events", "weapon_fire_events",
    "economy_events", "freeze_events", "bomb_events", "team_states", "team_event_states",
    "event_index", "player_event_states", "player_states",
]
START_TABLES = {"team_event_states", "player_event_states", "event_index", "freeze_events"}
# player_states is the one table placed by tick, so it has no round_start_tick of its own
_NO_INSTANCE_KEY = {"player_states"}

# (tick, event id of the bronze event_index, round_start_tick, event_type)
_ROWS = [
    (500, "e01", 500, "round_start"),
    (700, "e03", 500, "freeze_time_end"),
    (1000, "e05", 500, "freeze_time_start"),
    (1200, "e06", 500, "freeze_time_end"),
    (7100, "e14", 7000, "kill"),
]
_LIVE_TICKS = [1200, 7100]


def _filtered_rows(tmp_path, entity: str) -> tuple:
    bronze_root = tmp_path / "bronze"
    _write_bronze(bronze_root, round_2_start=3200, round_1_end=3000)
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    pipeline = DUCKDB_PIPELINE_REGISTRY[entity](duckdb.connect(":memory:"), config)
    assert pipeline._ensure_round_instance_registry().ready
    con = pipeline.con
    key = "" if entity in _NO_INSTANCE_KEY else "round_start_tick BIGINT, "
    con.execute(
        "CREATE TEMP TABLE src (match_id BIGINT, map_partition BIGINT, round_num BIGINT, "
        f"{key}tick BIGINT, event_id VARCHAR, event_type VARCHAR)"
    )
    for tick, event_id, rst, event_type in _ROWS:
        values = [1, 1, 1 if rst == 500 else 3] + ([] if key == "" else [rst])
        values += [tick, f"'{event_id}'", f"'{event_type}'"]
        con.execute(f"INSERT INTO src VALUES ({', '.join(str(v) for v in values)})")
    columns = {row[0]: row[1] for row in con.execute("DESCRIBE src").fetchall()}
    ctes, out, _, reason = round_instances.build_filter_ctes(entity, "src", columns)
    assert not reason
    cursor = con.execute(f"WITH {', '.join(ctes)} SELECT * FROM {out} ORDER BY tick")
    names = [d[0] for d in cursor.description]
    return names, [dict(zip(names, row)) for row in cursor.fetchall()]


@pytest.mark.parametrize("entity", PLACED_TABLES)
def test_every_placed_table_gets_is_restored_start(tmp_path, entity):
    names, rows = _filtered_rows(tmp_path, entity)
    assert names.count("is_restored_start") == 1
    assert all(isinstance(r["is_restored_start"], bool) for r in rows)


@pytest.mark.parametrize("entity", sorted(set(PLACED_TABLES) - START_TABLES))
def test_tables_without_start_rows_flag_nothing_and_void_the_start_rows_as_before(tmp_path, entity):
    _, rows = _filtered_rows(tmp_path, entity)
    assert [r["tick"] for r in rows] == _LIVE_TICKS
    assert not any(r["is_restored_start"] for r in rows)


@pytest.mark.parametrize("entity", PLACED_TABLES)
def test_output_columns_and_neutral_fallback_agree(entity):
    columns = {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "BIGINT",
               "round_start_tick": "BIGINT", "tick": "BIGINT"}
    assert "is_restored_start" in round_instances.output_columns(entity, columns)
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE src (match_id BIGINT, map_partition BIGINT, round_num BIGINT, "
                "round_start_tick BIGINT, tick BIGINT)")
    con.execute("INSERT INTO src VALUES (1, 1, 1, 500, 600)")
    cte = round_instances.build_unavailable_cte(entity, "src", columns)
    row = con.execute(f"WITH {cte} SELECT is_restored_start FROM _round_instance").fetchone()
    assert row == (False,)


def test_round_events_has_no_restored_flag():
    assert "is_restored_start" not in round_instances.output_columns("round_events", {})
