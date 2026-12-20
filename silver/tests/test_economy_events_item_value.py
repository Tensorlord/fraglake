"""economy_events ``item_value`` takes its prices from ``cs_platform_common.weapon_prices``.

Expected values come from the verified price table of the research, kept as the CSV
fixture of the common package's tests (captured from Valve game data, not produced by the code under
test), and from the explicit old -> new list in ``CHANGED_FROM_PREVIOUS_SILVER`` below. Offline: a
synthetic local Delta bronze table and an in-memory DuckDB, no lake variables.
"""

from __future__ import annotations

import csv
from pathlib import Path

import duckdb
import pytest
from deltalake import DeltaTable

from silver.enum_mappings import WEAPON_TYPE_MAP
from silver.item_values import item_value_by_id
from silver.pipeline.duckdb_entity_pipelines import EconomyEventsDuckDBPipeline

from duckdb_golden_helpers import (
    ECONOMY_FIXTURE_UNMAPPED_ITEM_TYPE,
    build_economy_events_bronze_table,
    content_hash,
    make_local_config,
    write_bronze_table,
)

VERIFIED_PRICES_CSV = (
    Path(__file__).resolve().parents[2] / "common" / "tests" / "fixtures" / "verified_weapon_prices.csv"
)

# item_type -> (item_value before T17, item_value after T17). Every other item keeps its value.
# Dual Berettas, SCAR-20, Molotov and Incendiary were wrong in silver, M4A1 (= M4A1-S) was priced as
# the old M4A4, M4A4/FAMAS/MP7/MP5-SD/PP-Bizon were stale (Valve price changes), Health Shot has no
# buy price in game data (it never occurs in silver data; 0 here is the explicit unpriced rule).
CHANGED_FROM_PREVIOUS_SILVER = {
    6: (500, 300),      # Dual Berettas
    101: (1500, 1400),  # MP7
    103: (1400, 1300),  # PP-Bizon
    107: (1500, 1400),  # MP5-SD
    302: (2050, 1950),  # FAMAS
    304: (3100, 2900),  # M4A4
    305: (3100, 2900),  # M4A1 (= M4A1-S)
    310: (4750, 5000),  # SCAR-20
    412: (300, 0),      # Health Shot
    502: (850, 400),    # Molotov
    503: (850, 500),    # Incendiary Grenade
}

# Silver's item_value before T17 for the items that did not change (spot values of the old table).
UNCHANGED_SPOT_VALUES = {303: 2700, 309: 4750, 311: 5000, 402: 650, 406: 400, 501: 50, 505: 300}

# sha256 of every economy_events column except item_value for the fixture below, taken with the
# pre-T17 code and unchanged by T17: the change touches item_value and nothing else.
# (Like the other goldens it depends on the installed duckdb/pyarrow/deltalake versions.)
# The value includes the round-instance columns of the epic (round_instance_ordinal,
# is_aborted_instance, is_post_round, player_team_id): it was re-taken when the epic was merged (and for the all-FALSE
# is_restored_start column; the previous hash is the same rows without that column), and
# the epic head without T17 produces the same hash, so item_value is still the only T17 difference.
COLUMNS_OTHER_THAN_ITEM_VALUE_HASH = "6b867fced0976821768704d64a6c43b713c716f3aa24e3db9600e849680a0adf"


def _verified_expected_values() -> dict[str, int]:
    """Silver name -> item_value implied by the verified table (unpriced rows are 0 by the silver rule)."""
    with VERIFIED_PRICES_CSV.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    return {row["silver_name"]: int(row["price_usd"]) if row["price_usd"] else 0 for row in rows}


def test_item_value_by_id_equals_the_verified_table_for_every_silver_weapon():
    expected_by_name = _verified_expected_values()
    expected = {item_id: expected_by_name[name] for item_id, name in WEAPON_TYPE_MAP.items()}
    assert item_value_by_id() == expected


def test_item_value_by_id_changes_exactly_the_listed_items_against_previous_silver():
    after = item_value_by_id()
    for item_id, (_before, now) in CHANGED_FROM_PREVIOUS_SILVER.items():
        assert after[item_id] == now, WEAPON_TYPE_MAP[item_id]
    for item_id, value in UNCHANGED_SPOT_VALUES.items():
        assert after[item_id] == value, WEAPON_TYPE_MAP[item_id]


def test_item_value_by_id_rejects_a_weapon_name_missing_from_the_price_table():
    from cs_platform_common.weapon_prices import UnknownWeaponError

    with pytest.raises(UnknownWeaponError):
        item_value_by_id({999: "Plasma Rifle"})


def _run_economy_events(tmp_path: Path) -> list[dict]:
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "economy_events", build_economy_events_bronze_table())
    config = make_local_config(bronze_root)
    output_root = tmp_path / "silver_out"
    pipeline = EconomyEventsDuckDBPipeline(duckdb.connect(":memory:"), config)
    pipeline.run(write_output=True, output_path=str(output_root))
    table = DeltaTable(str(output_root / "economy_events")).to_pyarrow_table()
    return table.sort_by("item_type").to_pylist()


def test_economy_events_pipeline_item_value_follows_the_verified_table(tmp_path):
    rows = _run_economy_events(tmp_path)
    by_type = {row["item_type"]: row for row in rows}

    # 404 C4, 405 Knife, 407 World are removed by the valid_items filter; the rest reach silver.
    assert set(by_type) == (set(WEAPON_TYPE_MAP) - {404, 405, 407}) | {ECONOMY_FIXTURE_UNMAPPED_ITEM_TYPE}

    expected_by_name = _verified_expected_values()
    for item_id, row in by_type.items():
        if item_id == ECONOMY_FIXTURE_UNMAPPED_ITEM_TYPE:
            # An id outside WEAPON_TYPE_MAP is item 'Unknown' and gets 0 (item_value is an int column).
            assert (row["item_name"], row["item_value"]) == ("Unknown", 0)
        else:
            assert row["item_name"] == WEAPON_TYPE_MAP[item_id]
            assert row["item_value"] == expected_by_name[row["item_name"]], row["item_name"]

    for item_id, (_before, now) in CHANGED_FROM_PREVIOUS_SILVER.items():
        assert by_type[item_id]["item_value"] == now
    for item_id, value in UNCHANGED_SPOT_VALUES.items():
        assert by_type[item_id]["item_value"] == value


def test_economy_events_pipeline_changes_no_column_other_than_item_value(tmp_path):
    rows = _run_economy_events(tmp_path)
    without_value = [{k: v for k, v in row.items() if k != "item_value"} for row in rows]
    assert content_hash(without_value) == COLUMNS_OTHER_THAN_ITEM_VALUE_HASH
