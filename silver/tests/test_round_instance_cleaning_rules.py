"""Unit tests for the config-only round-instance rule (Rule 1).

Rule 1: the DQ filter ``round_start_count > 0`` on all 9 event entities in
``config_local.yaml`` drops rsc=0 noise rows.

Rules 2 and 3 (keep only the last instance per round, drop the 407 self-kill
rows of a restart burst) were replaced by the tick-based round-instance model
(plan task T11); their successors are tested in ``test_round_instance_filtering.py``.

Fixtures are tiny synthetic Delta tables on the local filesystem
(``duckdb_golden_helpers`` pattern).
"""

from __future__ import annotations

from typing import Sequence

import duckdb
import pyarrow as pa

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_kill_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)

# The 9 event entities that carry the round_start_count noise filter.
RULE1_ENTITIES = (
    "kill_events",
    "damage_events",
    "bomb_events",
    "flash_events",
    "grenade_events",
    "weapon_fire_events",
    "economy_events",
    "round_events",
    "freeze_events",
)


def _with_rsc(table: pa.Table, rsc_values: Sequence[int]) -> pa.Table:
    """Return the table with round_start_count replaced by *rsc_values*."""
    return table.set_column(
        table.column_names.index("round_start_count"),
        "round_start_count",
        pa.array(list(rsc_values), type=pa.int64()),
    )


def _run_pipeline(entity_name: str, config):
    con = duckdb.connect(":memory:")
    pipeline = DUCKDB_PIPELINE_REGISTRY[entity_name](con, config)
    pipeline.run(write_output=False)
    return pipeline


def test_rule1_config_has_valid_round_start_count_filter_on_all_9_entities(tmp_path):
    config = make_local_config(tmp_path / "bronze")
    for entity_name in RULE1_ENTITIES:
        filters = config.get_entity_config(entity_name).data_quality.get("filters", [])
        assert any(
            f.get("name") == "valid_round_start_count" and f.get("condition") == "round_start_count > 0"
            for f in filters
        ), f"{entity_name} missing Rule 1 filter"


def test_rule1_drops_round_start_count_zero_rows(tmp_path):
    bronze_root = tmp_path / "bronze"
    # 3 rows: rsc=0 (noise), rsc=1, rsc=2. No bronze round_events fixture, so the
    # round-instance registry is unavailable and Rule 1 is isolated.
    base = build_kill_events_bronze_table()
    three_rows = _with_rsc(pa.concat_tables([base, base.slice(0, 1)]), [0, 1, 2])
    # Dedup keys (match, map, round, tick, killer, victim): distinct ticks keep
    # the three rows distinguishable after the negative-control run (no Rule 1).
    three_rows = three_rows.set_column(
        three_rows.column_names.index("tick"), "tick", pa.array([1000, 2000, 3000], type=pa.int64())
    )
    write_bronze_table(bronze_root, "kill_events", three_rows)
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())

    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False

    pipeline = _run_pipeline("kill_events", config)
    assert int(pipeline.stats["silver_record_count"]) == 2
    assert pipeline.stats["round_instances"]["enabled"] is False  # registry unavailable

    # Negative control: without the Rule 1 filter the rsc=0 row passes through.
    config_no_rule1 = make_local_config(bronze_root)
    config_no_rule1.data_quality.clan_name_cleaning["enabled"] = False
    entity_dq = config_no_rule1.get_entity_config("kill_events").data_quality
    entity_dq["filters"] = [
        f for f in entity_dq.get("filters", []) if f.get("name") != "valid_round_start_count"
    ]
    pipeline_no_rule1 = _run_pipeline("kill_events", config_no_rule1)
    assert int(pipeline_no_rule1.stats["silver_record_count"]) == 3
