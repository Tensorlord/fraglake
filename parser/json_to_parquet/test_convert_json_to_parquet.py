from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


MODULE_PATH = Path(__file__).resolve().parent / "convert_json_to_parquet.py"
SPEC = importlib.util.spec_from_file_location("convert_json_to_parquet", MODULE_PATH)
CONVERTER = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(CONVERTER)


def _write_json(path: Path, payload) -> None:
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_extract_map_name_from_dem_file_key() -> None:
    assert (
        CONVERTER.extract_map_name_from_dem_file_key(
            "2388080-cybershoke-vs-oramond-m1-nuke_102879.dem"
        )
        == "nuke"
    )
    assert CONVERTER.extract_map_name_from_dem_file_key("g2-vs-falcons-m2-mirage.dem") == "mirage"
    assert CONVERTER.extract_map_name_from_dem_file_key(None) == "unknown"


def test_coerce_inventory_snapshot_to_sparse_map() -> None:
    normalized = CONVERTER._coerce_inventory_snapshot(
        {"2": 1, "404": 0, "bad": "x", "5": "3", "6": -1}
    )
    assert normalized == {"2": 1, "5": 3}


def test_convert_player_states_renames_last_place_name(tmp_path: Path) -> None:
    source = tmp_path / "player_states.json"
    output = tmp_path / "player_states.parquet"
    _write_json(
        source,
        [
            {
                "tick": 1,
                "game_time": 1.5,
                "match_id": "m1",
                "round_num": 1,
                "steam_id_64": "76561198000000001",
                "player_name": "foo",
                "team": 3,
                "clan_name": "AAA",
                "last_place_name": "Mid",
                "health": 100,
                "armor": 50,
                "money": 800,
                "equipment_value": 2300,
                "is_alive": True,
            }
        ],
    )

    assert CONVERTER.convert_json_to_parquet(
        source,
        output,
        file_type="player_states",
        dem_file_key="2389331-team-vs-team-m1-dust2.dem",
    )

    table = pq.read_table(output)
    assert "player_last_place_name" in table.column_names
    assert "last_place_name" not in table.column_names
    assert table.column("player_last_place_name").to_pylist() == ["Mid"]
    assert table.column("map_name").to_pylist() == ["dust2"]


def test_convert_economy_events_inventory_schema_is_map(tmp_path: Path) -> None:
    source = tmp_path / "economy_events.json"
    output = tmp_path / "economy_events.parquet"
    _write_json(
        source,
        [
            {
                "tick": 12,
                "match_id": "m1",
                "round_num": 1,
                "game_time": 10.1,
                "round_start_tick": 0,
                "tick_rate": 64.0,
                "player_steam_id": "76561198000000002",
                "player_name": "bar",
                "player_team": 2,
                "player_clan_name": "BBB",
                "event_type": "equip",
                "item_type": 302,
                "item_class": 4,
                "inventory_snapshot": {"2": 1, "404": 0, "6": "2", "bad": "x"},
            }
        ],
    )

    assert CONVERTER.convert_json_to_parquet(
        source,
        output,
        file_type="economy_events",
        dem_file_key="2389331-team-vs-team-m1-inferno.dem",
    )

    table = pq.read_table(output)
    inv_field = table.schema.field("inventory_snapshot")
    assert inv_field.type == pa.map_(pa.string(), pa.int64())
    normalized_inventory = dict(table.column("inventory_snapshot").to_pylist()[0])
    assert normalized_inventory == {"2": 1, "6": 2}
    assert table.column("map_name").to_pylist() == ["inferno"]


def test_convert_kill_events_preserves_steam_id_precision(tmp_path: Path) -> None:
    source = tmp_path / "kill_events.json"
    output = tmp_path / "kill_events.parquet"
    expected_steam_id = 76561198012345678
    _write_json(
        source,
        [
            {
                "tick": 10,
                "match_id": "m2",
                "round_num": 1,
                "game_time": 2.5,
                "round_start_tick": 0,
                "tick_rate": 64.0,
                "is_bomb_planted": False,
                "killer_steam_id": str(expected_steam_id),
                "victim_steam_id": "76561198087654321",
                "distance": 123.4,
            }
        ],
    )

    assert CONVERTER.convert_json_to_parquet(
        source,
        output,
        file_type="kill_events",
        dem_file_key="2389331-team-vs-team-m1-mirage.dem",
    )

    table = pq.read_table(output)
    assert table.column("killer_steam_id").to_pylist() == [expected_steam_id]
    assert table.column("map_name").to_pylist() == ["mirage"]
