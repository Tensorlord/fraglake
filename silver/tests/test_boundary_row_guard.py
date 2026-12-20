"""Boundary-row guard of the silver DQ gate.

Spec (``docs/planning/silver-boundary-rows-spec.md``, story S3): the run counts boundary rows
(``round_start``, ``freeze_time_start``, ``freeze_time_end``, ``round_end``) that a DQ filter
or the restore voiding removes, per entity and map, and fails above a configured threshold.
Rows of rounds outside the live match (pre-live: warm-up, round 0-1 on servers with a high
maximum money, about 807 rows in the history) are known and do not count.

The expected values are written down from that definition. Map 1 is the synthetic map of
``test_round_instance_filtering`` (live instances rst 500 with a restore burst at tick 600,
3200 and 7000; pre-live instances rst 0 and 35). The valid case is every boundary event of
the live instances with money and alive count inside the DQ filters; each negative case
changes one row of it.

Accepted maps: ``data_quality.boundary_row_guard.accepted_maps`` names maps a person
has checked, each with its own limit (``max_removed_events``) and a reason. Such a map passes
up to its own limit and is reported in ``stats["boundary_rows"]["accepted_maps"]``; above it,
and for every other map, the threshold still stops the run.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, Dict, List, Sequence

import duckdb
import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable

from silver.pipeline.boundary_row_guard import BoundaryRowGuardError
from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    _with_metadata_columns,
    arrow_table,
    make_local_config,
    write_bronze_table,
)
from test_round_instance_filtering import _MATCH_DATE, _write_registry_sources

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"
CONFIG_FILES = ("config.yaml", "config_local.yaml")
THRESHOLD_KEY = "max_removed_events_per_map"
ACCEPTED_KEY = "accepted_maps"

# (event_type, tick, round_start_tick, round label) of the boundary events of map 1 that the
# live instances keep. The restore burst of instance 500 is at tick 600: its rows after the
# burst are live.
_LIVE_EVENTS = [
    ("round_start", 3200, 3200, 2),
    ("freeze_time_start", 3200, 3200, 2),
    ("freeze_time_end", 4000, 3200, 2),
    ("round_end", 6000, 3200, 2),
    ("round_start", 7000, 7000, 3),
    ("freeze_time_end", 7500, 7000, 3),
]
_ROUND_TWO_START = 0  # index in _LIVE_EVENTS


def _team_rows(events: Sequence[tuple], money: int = 4000, alive: int = 5) -> List[Dict[str, Any]]:
    """Two team rows (CT 3 and T 2) per boundary event; ``events`` are
    ``(event_id, event_type, tick, round_start_tick, round, map_partition)``."""
    rows = []
    for event_id, event_type, tick, rst, round_num, map_partition in events:
        for team in (2, 3):
            rows.append(
                {
                    "event_id": event_id,
                    "event_type": event_type,
                    "tick": tick,
                    "round_start_tick": rst,
                    "round_num": round_num,
                    "map_partition": map_partition,
                    "team": team,
                    "money": money,
                    "alive_players": alive,
                }
            )
    return rows


def _events(spec: Sequence[tuple] = tuple(_LIVE_EVENTS), map_partition: int = 1, prefix: str = "e"):
    return [
        (f"{prefix}{i}", event_type, tick, rst, round_num, map_partition)
        for i, (event_type, tick, rst, round_num) in enumerate(spec)
    ]


def _team_event_states_table(rows: List[Dict[str, Any]]) -> pa.Table:
    n = len(rows)
    columns: Dict[str, Any] = {
        "match_id": [1] * n,
        "map_partition": [r["map_partition"] for r in rows],
        "match_date": [_MATCH_DATE] * n,
        "event_id": [r["event_id"] for r in rows],
        "team": [r["team"] for r in rows],
        "round_num": [r["round_num"] for r in rows],
        "round_start_count": [1] * n,
        "round_start_tick": [r["round_start_tick"] for r in rows],
        "tick": [r["tick"] for r in rows],
        "game_time": [1.0] * n,
        "event_type": [r["event_type"] for r in rows],
        "event_subtype": [r["event_type"] for r in rows],
        "source_table": ["round_events"] * n,
        "money": [r["money"] for r in rows],
        "equipment_value": [1000] * n,
        "alive_players": [r["alive_players"] for r in rows],
        "clan_name": ["ClanA"] * n,
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "event_id": pa.string(), "team": pa.int64(), "round_num": pa.int64(),
        "round_start_count": pa.int64(), "round_start_tick": pa.int64(), "tick": pa.int64(),
        "game_time": pa.float64(), "event_type": pa.string(), "event_subtype": pa.string(),
        "source_table": pa.string(), "money": pa.int64(), "equipment_value": pa.int64(),
        "alive_players": pa.int64(), "clan_name": pa.string(),
    }
    _with_metadata_columns(columns, types, n)
    return arrow_table(columns, types)


def _config(bronze_root: Path, threshold: int, accepted: Sequence[Dict[str, Any]] = ()):
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    config.data_quality.boundary_row_guard[THRESHOLD_KEY] = threshold
    config.data_quality.boundary_row_guard[ACCEPTED_KEY] = list(accepted)
    config.monitoring.track_metrics = True
    return config


def _run_team_event_states(
    tmp_path, rows, threshold: int, *, registry: bool = True, accepted: Sequence[Dict[str, Any]] = ()
):
    bronze_root = tmp_path / "bronze"
    if registry:
        _write_registry_sources(bronze_root)
    else:
        bronze_root.mkdir(parents=True, exist_ok=True)
    write_bronze_table(bronze_root, "team_event_states", _team_event_states_table(rows))
    output_root = tmp_path / "silver"
    con = duckdb.connect(":memory:")
    pipeline = DUCKDB_PIPELINE_REGISTRY["team_event_states"](
        con, _config(bronze_root, threshold, accepted)
    )
    try:
        pipeline.run(write_output=True, output_path=str(output_root))
    finally:
        stats = pipeline.get_statistics()
    return stats, output_root


def _guard_failure(pattern: str):
    """The run fails: the chunk wrapper of the day-batch pipelines re-raises the guard error."""

    class _Failure:
        def __enter__(self):
            self._raises = pytest.raises(RuntimeError, match=pattern)
            self.info = self._raises.__enter__()
            return self.info

        def __exit__(self, *exc):
            result = self._raises.__exit__(*exc)
            if result:
                assert isinstance(self.info.value.__cause__, BoundaryRowGuardError)
            return result

    return _Failure()


def _valid_rows() -> List[Dict[str, Any]]:
    return _team_rows(_events())


def _with_change(rows: List[Dict[str, Any]], event_index: int, **changes: Any) -> List[Dict[str, Any]]:
    """The valid rows with one team row of one event changed."""
    rows = copy.deepcopy(rows)
    event_id = f"e{event_index}"
    target = next(r for r in rows if r["event_id"] == event_id)
    target.update(changes)
    return rows


# --- configuration ---------------------------------------------------------------------


@pytest.mark.parametrize("name", CONFIG_FILES)
def test_shipped_configs_carry_the_threshold(name):
    config = load_config(str(PIPELINE_DIR / name))
    value = config.data_quality.boundary_row_guard[THRESHOLD_KEY]
    assert isinstance(value, int) and not isinstance(value, bool) and value >= 0


# The map from investigation-0621: one player's bronze side label is
# the opponent's from round 10, so the start rows of rounds 11-17 show alive 6 and the
# alive-players filter removes 14 boundary events. Both configs a run can load must accept it.
_STALE_SIDE_LABEL_MAP = (2395342, 1)
_STALE_SIDE_LABEL_EVENTS = 14


def test_shipped_configs_carry_the_same_guard_settings():
    guards = [load_config(str(PIPELINE_DIR / name)).data_quality.boundary_row_guard for name in CONFIG_FILES]
    assert guards[0] == guards[1]


@pytest.mark.parametrize("name", CONFIG_FILES)
def test_shipped_configs_accept_the_map_with_a_stale_side_label(name):
    entries = load_config(str(PIPELINE_DIR / name)).data_quality.boundary_row_guard[ACCEPTED_KEY]
    match = [e for e in entries if (e["match_id"], e["map_partition"]) == _STALE_SIDE_LABEL_MAP]
    assert len(match) == 1
    assert match[0]["max_removed_events"] == _STALE_SIDE_LABEL_EVENTS
    assert match[0]["reason"].strip()


def _config_without(tmp_path, mutate) -> str:
    raw = yaml.safe_load((PIPELINE_DIR / "config_local.yaml").read_text())
    mutate(raw["data_quality"])
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(raw))
    return str(path)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda dq: dq.pop("boundary_row_guard"),
        lambda dq: dq["boundary_row_guard"].pop(THRESHOLD_KEY),
        lambda dq: dq["boundary_row_guard"].update({THRESHOLD_KEY: -1}),
        lambda dq: dq["boundary_row_guard"].update({THRESHOLD_KEY: "10"}),
        lambda dq: dq["boundary_row_guard"].update({THRESHOLD_KEY: True}),
        lambda dq: dq["boundary_row_guard"].update({"unknown_setting": 1}),
    ],
    ids=["section missing", "key missing", "negative", "string", "bool", "unknown key"],
)
def test_missing_or_invalid_threshold_fails_on_load(tmp_path, mutate):
    with pytest.raises(ValueError, match="boundary_row_guard"):
        load_config(_config_without(tmp_path, mutate))


def _accepted_entry(**changes: Any) -> Dict[str, Any]:
    """A valid accepted-map entry (limit above the shipped threshold of 10) with ``changes``."""
    entry = {"match_id": 1, "map_partition": 1, "max_removed_events": 12, "reason": "checked by hand"}
    entry.update(changes)
    return entry


def _with_accepted(*entries: Dict[str, Any]):
    return lambda dq: dq["boundary_row_guard"].update({ACCEPTED_KEY: list(entries)})


def test_a_valid_accepted_entry_loads(tmp_path):
    config = load_config(_config_without(tmp_path, _with_accepted(_accepted_entry())))
    assert config.data_quality.boundary_row_guard[ACCEPTED_KEY] == [_accepted_entry()]


def _without_key(key: str):
    entry = _accepted_entry()
    entry.pop(key)
    return _with_accepted(entry)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda dq: dq["boundary_row_guard"].pop(ACCEPTED_KEY),
        lambda dq: dq["boundary_row_guard"].update({ACCEPTED_KEY: None}),
        lambda dq: dq["boundary_row_guard"].update({ACCEPTED_KEY: {"match_id": 1}}),
        lambda dq: dq["boundary_row_guard"].update({ACCEPTED_KEY: ["2395342/1"]}),
        _without_key("reason"),
        _with_accepted(_accepted_entry(reason="  ")),
        _with_accepted(_accepted_entry(reason=7)),
        _without_key("match_id"),
        _without_key("map_partition"),
        _without_key("max_removed_events"),
        _with_accepted(_accepted_entry(match_id="1")),
        _with_accepted(_accepted_entry(match_id=True)),
        _with_accepted(_accepted_entry(match_id=0)),
        _with_accepted(_accepted_entry(map_partition=0)),
        _with_accepted(_accepted_entry(map_partition=1.0)),
        _with_accepted(_accepted_entry(max_removed_events="12")),
        _with_accepted(_accepted_entry(max_removed_events=10)),
        _with_accepted(_accepted_entry(), _accepted_entry(reason="again")),
        _with_accepted(_accepted_entry(match_date="2026-06-21")),
    ],
    ids=[
        "list missing", "null", "not a list", "entry not a mapping", "reason missing",
        "reason blank", "reason not text", "match_id missing", "map_partition missing",
        "limit missing", "match_id string", "match_id bool", "match_id zero",
        "map_partition zero", "map_partition float", "limit string",
        "limit not above the threshold", "duplicate map", "unknown key",
    ],
)
def test_missing_or_invalid_accepted_maps_fail_on_load(tmp_path, mutate):
    with pytest.raises(ValueError, match="boundary_row_guard.accepted_maps"):
        load_config(_config_without(tmp_path, mutate))


# --- the gate on a built map -----------------------------------------------------------


def test_clean_run_passes_and_counts_nothing(tmp_path):
    stats, output_root = _run_team_event_states(tmp_path, _valid_rows(), threshold=0)
    guard = stats["boundary_rows"]
    assert guard["maps_with_removals"] == 0
    assert guard["removed_by_filters"] == 0 and guard["removed_by_voiding"] == 0
    assert guard["maps_over_threshold"] == []
    assert DeltaTable(str(output_root / "team_event_states")).to_pyarrow_table().num_rows == 12


def test_a_filter_that_removes_a_boundary_row_stops_the_run_before_any_write(tmp_path):
    # negative control: the valid case with the round-2 start row of one team at alive 6
    rows = _with_change(_valid_rows(), _ROUND_TWO_START, alive_players=6)
    with _guard_failure(r"1/1: 1 \(filters 1, voiding 0\)"):
        _run_team_event_states(tmp_path, rows, threshold=0)
    assert not (tmp_path / "silver" / "team_event_states").exists()


def test_the_threshold_is_the_largest_loss_one_map_may_have(tmp_path):
    # three events lose a row (an event counts once however many of its rows are removed)
    rows = _valid_rows()
    for index in (0, 1, 2):
        rows = _with_change(rows, index, money=90000)
    rows = [dict(r, money=90000) if r["event_id"] == "e0" else r for r in rows]  # both rows of e0
    with _guard_failure("lost more than 2 boundary events"):
        _run_team_event_states(tmp_path / "over", rows, threshold=2)
    stats, _ = _run_team_event_states(tmp_path / "at", rows, threshold=3)
    assert stats["boundary_rows"]["removed_by_filters"] == 3
    assert stats["boundary_rows"]["maps_over_threshold"] == []


def _three_events_removed() -> List[Dict[str, Any]]:
    """The valid rows of map 1 with one team row of three events over the money cap."""
    rows = _valid_rows()
    for index in (0, 1, 2):
        rows = _with_change(rows, index, money=90000)
    return rows


_ACCEPT_MAP_ONE = {"match_id": 1, "map_partition": 1, "max_removed_events": 3, "reason": "checked by hand"}


def test_an_accepted_map_passes_up_to_its_own_limit_and_is_reported(tmp_path):
    rows = _three_events_removed()
    # negative control: the same map without the entry stops the run
    with _guard_failure(r"1/1: 3 \(filters 3, voiding 0\)"):
        _run_team_event_states(tmp_path / "plain", rows, threshold=0)
    stats, output_root = _run_team_event_states(
        tmp_path / "accepted", rows, threshold=0, accepted=[_ACCEPT_MAP_ONE]
    )
    guard = stats["boundary_rows"]
    assert guard["maps_over_threshold"] == []
    assert guard["removed_by_filters"] == 3
    assert guard["accepted_maps"] == [
        {
            "match_id": 1,
            "map_partition": 1,
            "removed_by_filters": 3,
            "removed_by_voiding": 0,
            "removed_events": 3,
            "max_removed_events": 3,
            "reason": "checked by hand",
        }
    ]
    # the filter still removes the rows: 12 valid rows minus 3
    assert DeltaTable(str(output_root / "team_event_states")).to_pyarrow_table().num_rows == 9


def test_an_accepted_map_above_its_own_limit_stops_the_run(tmp_path):
    rows = _with_change(_three_events_removed(), 3, money=90000)
    with _guard_failure(r"1/1: 4 \(filters 4, voiding 0\) above its accepted limit 3"):
        _run_team_event_states(tmp_path, rows, threshold=0, accepted=[_ACCEPT_MAP_ONE])
    assert not (tmp_path / "silver" / "team_event_states").exists()


def test_an_entry_accepts_only_its_own_map(tmp_path):
    # map 1 is accepted and loses 3 events; map 2 loses one event and still stops the run
    map2 = _team_rows(_events([("round_start", 150, 100, 1)], map_partition=2, prefix="m"))
    map2 = [dict(r, alive_players=6) if r["team"] == 3 else r for r in map2]
    with _guard_failure("1/2: 1") as failure:
        _run_team_event_states(
            tmp_path, _three_events_removed() + map2, threshold=0, accepted=[_ACCEPT_MAP_ONE]
        )
    assert "1/1:" not in str(failure.value)


def test_an_accepted_map_within_the_threshold_is_not_reported(tmp_path):
    stats, _ = _run_team_event_states(tmp_path, _three_events_removed(), threshold=3,
                                      accepted=[dict(_ACCEPT_MAP_ONE, max_removed_events=4)])
    assert stats["boundary_rows"]["accepted_maps"] == []
    assert stats["boundary_rows"]["maps_with_removals"] == 1


def test_a_row_that_voiding_removes_counts(tmp_path):
    # tick 550 of instance 500 is at or before its restore burst (tick 600): voided
    rows = _valid_rows() + _team_rows([("v0", "freeze_time_end", 550, 500, 1, 1)])
    with _guard_failure(r"filters 0, voiding 1"):
        _run_team_event_states(tmp_path / "over", rows, threshold=0)
    stats, _ = _run_team_event_states(tmp_path / "at", rows, threshold=1)
    assert stats["boundary_rows"]["removed_by_voiding"] == 1
    assert stats["boundary_rows"]["removed_by_filters"] == 0


def test_known_pre_live_round_zero_one_rows_do_not_count(tmp_path):
    # round 0 (rst 0) and the restart of round 1 before the live start (rst 35) on a server
    # with a high maximum money: 6 x 16,000 = 96,000 fails the money filter on every row.
    pre_live = _team_rows(
        [(f"p{i}", t, tick, rst, label, 1)
         for i, (t, tick, rst, label) in enumerate(
             [("round_start", 10, 0, 0), ("freeze_time_start", 10, 0, 0),
              ("freeze_time_end", 20, 0, 0), ("round_end", 30, 0, 0)] * 6
             + [("round_start", 100, 35, 1), ("freeze_time_start", 100, 35, 1)] * 6)],
        money=96000,
    )
    stats, _ = _run_team_event_states(tmp_path, _valid_rows() + pre_live, threshold=0)
    assert stats["boundary_rows"]["maps_with_removals"] == 0


def test_rows_of_other_event_types_do_not_count(tmp_path):
    kill = _team_rows([("k0", "kill", 3300, 3200, 2, 1)], alive=6)
    stats, _ = _run_team_event_states(tmp_path, _valid_rows() + kill, threshold=0)
    assert stats["boundary_rows"]["maps_with_removals"] == 0


def test_the_loss_is_counted_per_map(tmp_path):
    # map 2 loses one event, map 1 none: only map 2 is reported
    map2 = _team_rows(_events([("round_start", 150, 100, 1)], map_partition=2, prefix="m"))
    map2 = [dict(r, alive_players=6) if r["team"] == 3 else r for r in map2]
    with _guard_failure("1/2: 1") as failure:
        _run_team_event_states(tmp_path, _valid_rows() + map2, threshold=0)
    assert "1/2: 1" in str(failure.value) and "1/1:" not in str(failure.value)


def test_without_a_registry_rows_of_round_zero_are_not_counted(tmp_path):
    # no bronze round_events: rows keep the former round_num > 0 rule
    rows = _team_rows([("a", "round_start", 10, 0, 0, 1), ("b", "round_start", 3200, 3200, 2, 1)],
                      alive=6)
    with _guard_failure(r"1/1: 1 \(filters 1, voiding 0\)"):
        _run_team_event_states(tmp_path, rows, threshold=0, registry=False)


# --- restored start rows ---------------------------------------------------------------
#
# Map of ``test_round_instance_restored_start`` (two restore cuts: instance 500 at tick 1000,
# instance 3200 at tick 3500, both decided). Its start rows (round_start / freeze_time_start
# at the instance start and the freeze start at the cut tick: e01 e02 e05 e09 e10 e12) are
# kept by the restore step and flagged ``is_restored_start``, so nothing of them is lost. The
# only boundary events the restore removes are the two ``freeze_time_end`` rows between a
# start and its cut: e03 (tick 700) and e11 (tick 3400).

import test_round_instance_restored_start as restored_map  # noqa: E402


def _run_restored_map(tmp_path, threshold: int):
    bronze_root = tmp_path / "bronze"
    restored_map._write_bronze(bronze_root, round_2_start=3200, round_1_end=3000)
    output_root = tmp_path / "silver"
    pipeline = DUCKDB_PIPELINE_REGISTRY["team_event_states"](
        duckdb.connect(":memory:"), _config(bronze_root, threshold)
    )
    try:
        pipeline.run(write_output=True, output_path=str(output_root))
    finally:
        stats = pipeline.get_statistics()
    return stats, output_root


def test_restored_start_rows_of_several_cuts_do_not_count(tmp_path):
    # threshold 2 = the two rows the restore really removes; six kept start events add nothing
    stats, output_root = _run_restored_map(tmp_path, threshold=2)
    guard = stats["boundary_rows"]
    assert (guard["removed_by_filters"], guard["removed_by_voiding"]) == (0, 2)
    assert guard["maps_over_threshold"] == []
    kept = DeltaTable(str(output_root / "team_event_states")).to_pyarrow_table().to_pylist()
    assert {r["event_id"] for r in kept if r["is_restored_start"]} == {
        "e01", "e02", "e05", "e09", "e10", "e12"
    }


def test_a_boundary_row_the_restore_really_removes_still_counts(tmp_path):
    # one below the real loss: e03 and e11 are voided and stop the run
    with _guard_failure(r"1/1: 2 \(filters 0, voiding 2\)"):
        _run_restored_map(tmp_path, threshold=1)


def test_a_restored_start_row_that_fails_a_filter_still_counts(tmp_path, monkeypatch):
    # the valid case with one change: the start money of e01 (kept by the restore) is 90,000
    valid = restored_map._team_event_states_table

    def _with_bad_start_money():
        rows = valid().to_pylist()
        for row in rows:
            if row["event_id"] == "e01":
                row["money"] = 90000
        return pa.Table.from_pylist(rows, schema=valid().schema)

    monkeypatch.setattr(restored_map, "_team_event_states_table", _with_bad_start_money)
    with _guard_failure(r"1/1: 3 \(filters 1, voiding 2\)"):
        _run_restored_map(tmp_path, threshold=2)
