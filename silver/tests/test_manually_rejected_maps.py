"""Manually rejected maps: the configured list is validated and shipped.

Expected values come from two decisions. 2026-11-14 (user): the archived demo of 2391602/1 (2026-03-13) is
a different match, not HLTV match 2391602, so the map is rejected as ``foreign_demo``; a malformed list fails
loudly. 2026-12-03 (user decision 1 after wave 1 of the data-quality follow-ups): the 11 maps the HLTV per-map K-D
matching found mislabelled but the kill layout does not flag (swap partners 2392569/2, 2392719/4,
2393303/2, 2395783/1, 2397376/2; wrong name 2392341/2, 2393061/2, 2393589/2, 2393825/3, 2396723/1, 2397550/3)
are excluded from gold and keep their silver rows, through the same list with verdict ``mislabelled_map_name``.
2026-12-05 (user decision, evidence from a separate investigation): map 2395342/1 (2026-06-21) leaves gold
because bronze labels one player with the opposing team's side from round 10, so its per-team stats are wrong; neither
existing verdict fits, so it is listed with the new verdict ``mislabelled_player_side`` (rows kept, gold excludes it).
It stays accepted by the boundary-row guard, which runs before the rejected-maps entity, so the window still builds.
The detection and the purge of a listed map are driven through the real pipeline in ``test_rejected_maps_purge.py``.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml

from duckdb_golden_helpers import make_local_config
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.rejected_maps_dq import (
    FOREIGN_DEMO_REASON,
    MISLABELLED_MAP_NAME_REASON,
    MISLABELLED_PLAYER_SIDE_REASON,
    ManualRejection,
    build_dq_rejected_maps_select_sql,
    parse_manually_rejected_maps,
)
from silver.pipeline.rejected_maps_purge import PURGED_REASONS

PIPELINE_DIR = Path(__file__).resolve().parents[1] / "pipeline"
CHECKED_IN_CONFIGS = ["config.yaml", "config_local.yaml"]

# (match_id, map_partition) from the task; the dates are the maps' silver match_date (lake, 2026-12-03).
HLTV_KD_MISLABELLED_MAPS = [
    (2392569, 2, "2026-03-28"),
    (2392719, 4, "2026-03-29"),
    (2392341, 2, "2026-04-01"),
    (2393061, 2, "2026-04-05"),
    (2393303, 2, "2026-04-21"),
    (2393589, 2, "2026-04-29"),
    (2393825, 3, "2026-05-10"),
    (2395783, 1, "2026-07-17"),
    (2396723, 1, "2026-08-26"),
    (2397376, 2, "2026-08-30"),
    (2397550, 3, "2026-09-04"),
]
HLTV_KD_EVIDENCE = "HLTV per-map K-D matching"
# The map whose bronze labels a player with the opposing side, at its silver match_date.
MISLABELLED_PLAYER_SIDE_MAP = (2395342, 1, "2026-06-21")


def _entry(**changes):
    entry = {
        "match_id": 2391602,
        "map_partition": 1,
        "match_date": "2026-03-13",
        "rejection_reason": "foreign_demo",
        "reason": "other demo",
    }
    entry.update(changes)
    return entry


def _listed(name):
    raw = yaml.safe_load((PIPELINE_DIR / name).read_text(encoding="utf-8"))
    return parse_manually_rejected_maps(raw["entities"]["dq_rejected_maps"]["data_quality"]["manually_rejected_maps"])


@pytest.mark.parametrize("verdict", ["foreign_demo", "mislabelled_map_name", "mislabelled_player_side"])
def test_valid_entry_is_parsed_with_its_verdict(verdict):
    assert parse_manually_rejected_maps([_entry(rejection_reason=verdict)]) == (
        ManualRejection(2391602, 1, "2026-03-13", verdict, "other demo"),
    )


@pytest.mark.parametrize("raw", [None, []])
def test_no_list_means_no_manual_rejection(raw):
    assert parse_manually_rejected_maps(raw) == ()


@pytest.mark.parametrize(
    "raw",
    [
        "2391602/1",                                   # not a list
        ["2391602/1"],                                 # entry is not a mapping
        [{k: v for k, v in _entry().items() if k != "reason"}],   # missing key
        [{k: v for k, v in _entry().items() if k != "match_date"}],
        [_entry(match_id="abc")],                      # not an integer
        [_entry(map_partition=True)],
        [_entry(match_date="13.03.2026")],             # not YYYY-MM-DD
        [_entry(match_date=None)],
        [_entry(reason="  ")],                         # empty reason
        [_entry(reason=None)],
        [_entry(extra="x")],                           # unknown key
        [_entry(), _entry(reason="again")],            # duplicate key
        [{k: v for k, v in _entry().items() if k != "rejection_reason"}],  # verdict missing
        [_entry(rejection_reason="blank_clan_identity")],  # a verdict no person gives
        [_entry(rejection_reason="duplicate_recording")],
        [_entry(rejection_reason=None)],
    ],
)
def test_bad_entry_fails_loudly(raw):
    with pytest.raises(ValueError, match="manually_rejected_maps"):
        parse_manually_rejected_maps(raw)


def test_pipeline_with_a_bad_list_fails_at_construction(tmp_path):
    config = make_local_config(tmp_path / "bronze", tmp_path / "silver")
    config.get_entity_config("dq_rejected_maps").data_quality["manually_rejected_maps"] = [_entry(match_id="x")]
    with pytest.raises(ValueError, match="manually_rejected_maps"):
        DuckDBRejectedMapsPipeline(duckdb.connect(":memory:"), config)


@pytest.mark.parametrize("name", CHECKED_IN_CONFIGS)
def test_checked_in_configs_list_the_foreign_demo_2391602_map_1(name):
    entries = [e for e in _listed(name) if e.rejection_reason == FOREIGN_DEMO_REASON]
    assert [(e.match_id, e.map_partition, e.match_date) for e in entries] == [(2391602, 1, "2026-03-13")]
    assert "not HLTV match 2391602" in entries[0].reason


@pytest.mark.parametrize("name", CHECKED_IN_CONFIGS)
def test_checked_in_configs_list_the_11_hltv_kd_mislabelled_maps(name):
    entries = [e for e in _listed(name) if e.rejection_reason == MISLABELLED_MAP_NAME_REASON]
    assert sorted((e.match_id, e.map_partition, e.match_date) for e in entries) == sorted(HLTV_KD_MISLABELLED_MAPS)
    assert all(e.reason.startswith(HLTV_KD_EVIDENCE) for e in entries)


@pytest.mark.parametrize("name", CHECKED_IN_CONFIGS)
def test_checked_in_configs_list_2395342_map_1_as_mislabelled_player_side(name):
    entries = [e for e in _listed(name) if e.rejection_reason == MISLABELLED_PLAYER_SIDE_REASON]
    assert [(e.match_id, e.map_partition, e.match_date) for e in entries] == [MISLABELLED_PLAYER_SIDE_MAP]
    assert MISLABELLED_PLAYER_SIDE_REASON == "mislabelled_player_side"


@pytest.mark.parametrize("name", CHECKED_IN_CONFIGS)
def test_the_mislabelled_player_side_map_stays_accepted_by_the_boundary_row_guard(name):
    # The guard runs before dq_rejected_maps and does not read it: without the exemption the window stops.
    raw = yaml.safe_load((PIPELINE_DIR / name).read_text(encoding="utf-8"))
    accepted = raw["data_quality"]["boundary_row_guard"]["accepted_maps"]
    match_id, map_partition, _ = MISLABELLED_PLAYER_SIDE_MAP
    assert (match_id, map_partition) in [(e["match_id"], e["map_partition"]) for e in accepted]


def test_both_checked_in_configs_list_the_same_maps():
    assert _listed("config.yaml") == _listed("config_local.yaml")


def test_foreign_demo_is_a_purged_reason():
    assert FOREIGN_DEMO_REASON == "foreign_demo"
    assert FOREIGN_DEMO_REASON in PURGED_REASONS


def test_sql_has_no_foreign_demo_leg_without_a_list_or_without_round_events():
    views = {"round_events": "r", "kill_events": "k"}
    assert "foreign_demo" not in build_dq_rejected_maps_select_sql(source_views=views)
    listed = (ManualRejection(1, 1, "2026-03-13", FOREIGN_DEMO_REASON, "x"),)
    assert "foreign_demo" not in build_dq_rejected_maps_select_sql(source_views={"kill_events": "k"}, manual_rejections=listed)
    assert "foreign_demo" in build_dq_rejected_maps_select_sql(source_views=views, manual_rejections=listed)


def test_listed_verdicts_are_written_per_map_and_once_when_the_kill_layout_flags_the_map_too():
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE OR REPLACE TABLE round_events AS SELECT * FROM (VALUES "
        "(11, 1::BIGINT, DATE '2026-06-01', 'A', 'B', 'A', 3, 'CTWin'), "
        "(11, 2::BIGINT, DATE '2026-06-01', 'A', 'B', 'A', 3, 'CTWin'), "
        "(12, 1::BIGINT, DATE '2026-06-02', 'A', 'B', 'A', 3, 'CTWin'), "
        "(13, 1::BIGINT, DATE '2026-06-02', 'A', 'B', 'A', 3, 'CTWin')"
        ") AS t(match_id, map_partition, match_date, ct_clan_name, t_clan_name, winner_clan_name, "
        "winner_team_id, round_end_reason_name)"
    )
    con.execute("CREATE TABLE mislabelled_keys AS SELECT '12' AS match_id, 1::BIGINT AS map_partition")
    listed = (
        ManualRejection(11, 1, "2026-06-01", FOREIGN_DEMO_REASON, "other match"),
        ManualRejection(11, 2, "2026-06-01", MISLABELLED_MAP_NAME_REASON, "HLTV map 1"),
        ManualRejection(12, 1, "2026-06-02", MISLABELLED_MAP_NAME_REASON, "HLTV map 2"),  # the rule flags it too
        ManualRejection(13, 1, "2026-06-02", MISLABELLED_PLAYER_SIDE_REASON, "player on the wrong side"),
    )
    sql = build_dq_rejected_maps_select_sql(
        source_views={"round_events": "round_events"},
        manual_rejections=listed,
        mislabelled_keys_view="mislabelled_keys",
    )
    rows = sorted(
        (int(m), p, str(d), r) for m, p, d, r in con.execute(sql).fetchall()
    )
    assert rows == [
        (11, 1, "2026-06-01", "foreign_demo"),
        (11, 2, "2026-06-01", "mislabelled_map_name"),
        (12, 1, "2026-06-02", "mislabelled_map_name"),
        (13, 1, "2026-06-02", "mislabelled_player_side"),
    ]
