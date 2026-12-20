"""gold_player_position_samples samples only states on the freeze-end clock.

Spec:

  * a sample is the tick whose ``round_time_from_freeze_end`` is nearest at or after the
    target offset (10, 25, 40 s after freeze end), else the nearest tick before it, inside
    a +/-2 s band;
  * silver measures ``round_time_from_freeze_end`` from the ROUND START (freeze time
    included) for a state whose ``round_time_from_freeze_end_source`` is ``round_start``,
    so such a state is not comparable to the offset and never produces a sample;
    a ``freeze_end`` state still does.

The test runs the REAL ``gold_player_position_samples`` ``model(dbt, con)`` entry point on a
scratch in-memory DuckDB with ``write_gold_delta`` stubbed; the expected values are written
down by hand from the rules above.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import duckdb
import pytest

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = GOLD_ROOT / "models" / "marts" / "gold" / "gold_player_position_samples.py"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

MATCH_ID = 2395002
MAP_PARTITION = 2
ROUND_NUM = 20
PLAYER = 76561198990000001
MATCH_DATE = "2026-06-20"

# The model resolves its default Delta path from the OVH_S3_* contract even when the path
# override is set (``os.environ.get(name, gold_delta_path(...))`` is evaluated eagerly), and CI
# sets no OVH_S3_* variable: the test injects its own dummy values, nothing is read or written.
DUMMY_LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "test-access-key",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret-key",
    "OVH_S3_BUCKET": "test-lake-bucket",
    "OVH_S3_REGION": "waw",
}

ROUND_EVENTS_DDL = (
    "CREATE TABLE stg_silver_round_events "
    "(match_id BIGINT, map_partition BIGINT, round_num INTEGER, match_date DATE)"
)
PLAYER_STATES_DDL = (
    "CREATE TABLE stg_silver_player_states ("
    "match_id BIGINT, map_partition BIGINT, round_num INTEGER, match_date DATE, "
    "steam_id_64 BIGINT, team_id INTEGER, team VARCHAR, tick BIGINT, game_time DOUBLE, "
    "round_time_from_freeze_end DOUBLE, round_time_from_freeze_end_source VARCHAR, "
    "player_last_place_name VARCHAR)"
)


def _state(tick, round_time, source, place="Mid", *, player=PLAYER, round_num=ROUND_NUM):
    return (
        MATCH_ID, MAP_PARTITION, round_num, MATCH_DATE, player, 2, "T",
        tick, tick / 64.0, round_time, source, place,
    )


class _StubDbt:
    def __init__(self, con):
        self._con = con

    def config(self, **_kwargs) -> None:
        return None

    def ref(self, name: str):
        return self._con.table(name)


def _samples(states: list[tuple], monkeypatch) -> list[dict]:
    """Run the real model over silver player_states fixture rows (one map, rounds 20 and 21)."""
    for name, value in DUMMY_LAKE_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", "2026-06-17")
    monkeypatch.setenv("DBT_WINDOW_END_DATE", "2026-06-24")
    monkeypatch.setenv("GOLD_PLAYER_POSITION_SAMPLES_DELTA_PATH", "unused://scratch")
    spec = importlib.util.spec_from_file_location("_gold_player_position_samples_clock", MODEL_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kw: None)

    con = duckdb.connect(":memory:")
    try:
        con.execute(ROUND_EVENTS_DDL)
        for round_num in (ROUND_NUM, ROUND_NUM + 1):
            con.execute(
                "INSERT INTO stg_silver_round_events VALUES (?, ?, ?, ?)",
                [MATCH_ID, MAP_PARTITION, round_num, MATCH_DATE],
            )
        con.execute(PLAYER_STATES_DDL)
        con.executemany(f"INSERT INTO stg_silver_player_states VALUES ({', '.join('?' * 12)})", states)
        con.execute("CREATE TABLE gold_rejected_maps_keys (match_id BIGINT, map_partition BIGINT)")
        return module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()


def _sample_at(rows: list[dict], offset: int, round_num: int = ROUND_NUM) -> dict:
    found = [r for r in rows if r["sample_offset_seconds"] == offset and r["round_num"] == round_num]
    assert len(found) == 1, f"expected one sample at offset {offset}, got {found}"
    return found[0]


def test_round_start_clock_states_produce_no_sample(monkeypatch):
    # Only round_start values exist in the band of every offset: none is a candidate.
    states = [
        _state(1000, 10.0, "round_start"),
        _state(2000, 25.0, "round_start"),
        _state(3000, 40.5, "round_start"),
    ]
    assert _samples(states, monkeypatch) == []


def test_freeze_end_clock_states_still_produce_samples_at_every_offset(monkeypatch):
    states = [
        _state(1000, 10.5, "freeze_end", "A"),
        _state(2000, 25.5, "freeze_end", "B"),
        _state(3000, 40.5, "freeze_end", "C"),
    ]
    rows = _samples(states, monkeypatch)
    assert {(r["sample_offset_seconds"], r["sampled_tick"], r["player_last_place_name"]) for r in rows} == {
        (10, 1000, "A"),
        (25, 2000, "B"),
        (40, 3000, "C"),
    }


def test_round_start_state_nearer_to_the_target_does_not_win_over_a_freeze_end_state(monkeypatch):
    # The round_start value 10.0 is exactly on the target and the freeze_end value 11.5 is
    # 1.5 s after it; only the freeze_end state is a candidate. The same clock value from both
    # sources (the match 2395002 evidence, 10.10958336) must also pick the freeze_end tick.
    states = [
        _state(1000, 10.0, "round_start", "TSpawn"),
        _state(1100, 11.5, "freeze_end", "Ruins"),
        _state(174848, 25.25, "round_start", "TSpawn"),
        _state(176128, 25.25, "freeze_end", "Canal"),
    ]
    rows = _samples(states, monkeypatch)
    assert len(rows) == 2
    first = _sample_at(rows, 10)
    assert (first["sampled_tick"], first["player_last_place_name"]) == (1100, "Ruins")
    assert first["sampled_round_time_from_freeze_end"] == pytest.approx(11.5)
    second = _sample_at(rows, 25)
    assert (second["sampled_tick"], second["player_last_place_name"]) == (176128, "Canal")


def test_only_the_round_with_a_freeze_end_clock_is_sampled(monkeypatch):
    # Round 20 has a freeze_end state, round 21 only round_start ones: only round 20 has a sample.
    states = [
        _state(1000, 10.5, "freeze_end"),
        _state(5000, 10.5, "round_start", round_num=ROUND_NUM + 1),
    ]
    rows = _samples(states, monkeypatch)
    assert [(r["round_num"], r["sample_offset_seconds"], r["sampled_tick"]) for r in rows] == [
        (ROUND_NUM, 10, 1000)
    ]
