import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags" / "scripts"))

import convert_json_to_parquet as parquet_script


def test_convert_json_to_parquet_preserves_nullable_assister_steam_id_precision(tmp_path):
    json_path = tmp_path / "kill_events.json"
    parquet_path = tmp_path / "kill_events.parquet"
    expected_assister = 76561198012345679

    payload = [
        {
            "tick": 1,
            "match_id": "2389331",
            "round_num": 1,
            "game_time": 12.5,
            "round_start_tick": 0,
            "killer_steam_id": 76561198000000001,
            "killer_name": "killer",
            "killer_team": 2,
            "victim_steam_id": 76561198000000002,
            "victim_name": "victim",
            "victim_team": 3,
            "assister_steam_id": expected_assister,
            "assister_name": "assister",
        },
        {
            "tick": 2,
            "match_id": "2389331",
            "round_num": 1,
            "game_time": 13.5,
            "round_start_tick": 0,
            "killer_steam_id": 76561198000000003,
            "killer_name": "killer_2",
            "killer_team": 2,
            "victim_steam_id": 76561198000000004,
            "victim_name": "victim_2",
            "victim_team": 3,
            "assister_steam_id": None,
            "assister_name": None,
        },
    ]
    json_path.write_text(json.dumps(payload), encoding="utf-8")

    success = parquet_script.convert_json_to_parquet(
        json_file=json_path,
        parquet_file=parquet_path,
        file_type="kill_events",
        dem_file_key="2389331-team-vs-team-m1-dust2.dem",
    )

    assert success is True

    table = pq.read_table(parquet_path)
    field_index = table.schema.get_field_index("assister_steam_id")

    assert field_index >= 0
    assert table.schema.field(field_index).type == pa.int64()
    assert table.column("assister_steam_id").to_pylist() == [expected_assister, None]
