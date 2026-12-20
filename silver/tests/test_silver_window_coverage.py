"""Silver coverage: window selection from new bronze data, backfill, owned dates.

Expected outcomes come from the silver data integrity spec (section "Coverage
and runs"): a date with a late demo is selected, a date without new data is
not, backfill adds the dates silver lacks, a window run clears the dates it
owns that now yield nothing, and a map whose date moved leaves no copy under
the old date.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import List, Tuple

import duckdb
import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable, write_deltalake

from silver.pipeline.duckdb_runner import run_pipeline_duckdb
from silver.pipeline.window_selection import (
    MODE_BACKFILL,
    MODE_INCREMENTAL,
    BronzeDateState,
    SilverDateState,
    read_bronze_state,
    read_latest_silver_build,
    read_silver_state,
    select_dates,
    to_ranges,
)

from duckdb_golden_helpers import build_round_events_bronze_table, write_bronze_table
from fake_lake_settings import fake_lake_environment, fake_lake_settings

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def d(day: int, month: int = 7) -> date:
    return date(2026, month, day)


def bronze_date(ingested: date, *maps: Tuple[int, int]) -> BronzeDateState:
    return BronzeDateState(ingested, frozenset(maps))


def silver_date(built: date, *maps: Tuple[int, int]) -> SilverDateState:
    return SilverDateState(built, frozenset(maps))


# ---------------------------------------------------------------------------
# Selection rule (pure)
# ---------------------------------------------------------------------------

def test_date_with_late_demo_is_selected_and_date_without_new_data_is_not():
    # 07-10 was built on 07-11; a demo for it was ingested on 07-15.
    # 07-09 was built on 07-10 and bronze has nothing newer than 07-09.
    bronze = {
        d(10): bronze_date(d(15), (1, 1), (2, 1)),
        d(9): bronze_date(d(9), (3, 1)),
    }
    silver = {
        d(10): silver_date(d(11), (1, 1)),
        d(9): silver_date(d(10), (3, 1)),
    }
    assert select_dates(bronze, silver, MODE_INCREMENTAL) == [d(10)]


def test_date_ingested_before_its_last_build_is_not_selected():
    bronze = {d(10): bronze_date(d(10), (1, 1))}
    silver = {d(10): silver_date(d(12), (1, 1))}
    assert select_dates(bronze, silver, MODE_INCREMENTAL) == []


def test_incremental_does_not_rebuild_old_dates_silver_never_built():
    # Silver last built on 07-20; 07-03 and 07-04 were never built and their
    # demos were ingested long before. Only 07-18 (first demo, ingested after
    # the latest build) is new. Backfill takes all three.
    bronze = {
        d(3): bronze_date(d(5), (1, 1)),
        d(4): bronze_date(d(6), (2, 1)),
        d(18): bronze_date(d(21), (3, 1)),
        d(19): bronze_date(d(19), (4, 1)),
    }
    silver = {d(19): silver_date(d(20), (4, 1))}
    assert select_dates(bronze, silver, MODE_INCREMENTAL) == [d(18)]
    assert select_dates(bronze, silver, MODE_BACKFILL) == [d(3), d(4), d(18)]


def test_incremental_on_empty_silver_selects_nothing_and_backfill_everything():
    bronze = {d(3): bronze_date(d(5), (1, 1)), d(4): bronze_date(d(6), (2, 1))}
    assert select_dates(bronze, {}, MODE_INCREMENTAL) == []
    assert select_dates(bronze, {}, MODE_BACKFILL) == [d(3), d(4)]


def test_backfill_still_skips_dates_that_are_current():
    bronze = {d(3): bronze_date(d(5), (1, 1))}
    silver = {d(3): silver_date(d(6), (1, 1))}
    assert select_dates(bronze, silver, MODE_BACKFILL) == []


def test_date_that_lost_a_map_to_another_date_is_selected():
    # Map (1, 1) moved away from 07-10 (silver still has it there): 07-10 is
    # selected although nothing newer was ingested for it. 07-12 holds a map
    # that bronze no longer has under that date.
    bronze = {
        d(10): bronze_date(d(10), (2, 1)),
        d(12): bronze_date(d(14), (1, 1)),
    }
    silver = {
        d(10): silver_date(d(11), (1, 1), (2, 1)),
        d(12): silver_date(d(13), (5, 1)),  # map 5 is not in bronze for 07-12
    }
    assert select_dates(bronze, silver, MODE_INCREMENTAL) == [d(10), d(12)]


def test_date_whose_bronze_is_gone_is_selected_so_stale_silver_is_cleared():
    silver = {d(10): silver_date(d(11), (1, 1))}
    assert select_dates({}, silver, MODE_INCREMENTAL) == [d(10)]


def test_single_map_partition_zero_in_silver_matches_partition_one_in_bronze():
    # The reader raises partitions below 1 to 1 on both sides; the rule itself
    # only compares keys, so equal keys must not look stale.
    bronze = {d(10): bronze_date(d(10), (1, 1))}
    silver = {d(10): silver_date(d(11), (1, 1))}
    assert select_dates(bronze, silver, MODE_INCREMENTAL) == []


def test_date_limits_restrict_the_selection():
    bronze = {d(3): bronze_date(d(5), (1, 1)), d(4): bronze_date(d(6), (2, 1))}
    assert select_dates(bronze, {}, MODE_BACKFILL, date_from=d(4)) == [d(4)]
    assert select_dates(bronze, {}, MODE_BACKFILL, date_to=d(3)) == [d(3)]


def test_latest_build_of_the_whole_table_is_used_when_silver_holds_only_the_range():
    # Same inputs as test_incremental_does_not_rebuild_old_dates_silver_never_built, but silver is cut to
    # 07-17..07-18 (no build of 07-19 in view). The latest build anywhere (07-20) is what separates the new first
    # demo (07-18) from the old never-built dates.
    bronze = {d(18): bronze_date(d(21), (3, 1)), d(17): bronze_date(d(19), (5, 1))}
    cut_silver = {}
    assert select_dates(
        bronze, cut_silver, MODE_INCREMENTAL, d(17), d(18), latest_build_anywhere=lambda: d(20)
    ) == [d(18)]
    # Without the whole-table value the cut silver has no build at all, so nothing is new.
    assert select_dates(bronze, cut_silver, MODE_INCREMENTAL, d(17), d(18)) == []


def test_latest_build_of_the_whole_table_is_read_only_when_the_rule_needs_it():
    calls = []

    def latest():
        calls.append(1)
        return d(20)

    bronze = {d(10): bronze_date(d(15), (1, 1))}
    silver = {d(10): silver_date(d(11), (1, 1))}
    assert select_dates(bronze, silver, MODE_INCREMENTAL, d(10), d(10), latest_build_anywhere=latest) == [d(10)]
    assert select_dates(bronze, silver, MODE_BACKFILL, d(10), d(10), latest_build_anywhere=latest) == [d(10)]
    assert calls == []

    never_built = {d(10): bronze_date(d(25), (1, 1)), d(11): bronze_date(d(26), (2, 1))}
    assert select_dates(never_built, {}, MODE_INCREMENTAL, latest_build_anywhere=latest) == [d(10), d(11)]
    assert calls == [1]  # asked once for both dates


def test_unknown_mode_is_rejected():
    with pytest.raises(ValueError):
        select_dates({}, {}, "yesterday")


def test_ranges_group_only_consecutive_dates():
    days = [d(3), d(4), d(5), d(9), d(11), d(12)]
    assert to_ranges(days) == [(d(3), d(5)), (d(9), d(9)), (d(11), d(12))]


# ---------------------------------------------------------------------------
# Readers on built bronze and silver tables
# ---------------------------------------------------------------------------

def round_events_bronze(maps: List[Tuple[int, int, date, date]]) -> pa.Table:
    """Bronze round_events rows: one row per (match_id, map_partition, match_date, ingest_date)."""
    template = build_round_events_bronze_table()
    base = template.to_pylist()[0]
    rows = []
    for match_id, partition, match_date, ingest_date in maps:
        rows.append(
            {**base, "match_id": match_id, "map_partition": partition,
             "match_date": match_date, "ingest_date": ingest_date,
             "match_datetime": datetime(match_date.year, match_date.month, match_date.day, 10)}
        )
    return pa.Table.from_pylist(rows, schema=template.schema)


def test_readers_report_ingest_and_build_state_per_date(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(
        bronze_root,
        "round_events",
        round_events_bronze([
            (1, 1, d(10), d(11)),
            (2, 1, d(10), d(15)),
            (3, 0, d(11), d(12)),
        ]),
    )
    silver_path = tmp_path / "silver" / "match_metadata"
    silver_rows = pa.table({
        "match_id": pa.array([1], pa.int64()),
        "map_partition": pa.array([1], pa.int64()),
        "match_date": pa.array([d(10)], pa.date32()),
        "transformation_timestamp": pa.array([datetime(2026, 7, 12, 3, 0)], pa.timestamp("us")),
    })
    write_deltalake(str(silver_path), silver_rows, partition_by=["match_date"])

    con = duckdb.connect(":memory:")
    bronze = read_bronze_state(con, str(bronze_root / "round_events"))
    silver = read_silver_state(con, str(silver_path))

    assert bronze[d(10)] == BronzeDateState(d(15), frozenset({(1, 1), (2, 1)}))
    # partition 0 is read as 1
    assert bronze[d(11)] == BronzeDateState(d(12), frozenset({(3, 1)}))
    assert silver == {d(10): SilverDateState(d(12), frozenset({(1, 1)}))}
    # 07-10: ingested after its build; 07-11: never built, ingested on the day
    # of the latest build.
    assert select_dates(bronze, silver, MODE_INCREMENTAL) == [d(10), d(11)]


def test_readers_return_empty_for_missing_tables(tmp_path):
    con = duckdb.connect(":memory:")
    assert read_bronze_state(con, str(tmp_path / "none")) == {}
    assert read_silver_state(con, str(tmp_path / "none")) == {}
    assert read_latest_silver_build(con, str(tmp_path / "none")) is None


def land_range_tables(tmp_path):
    """Bronze over 07-07..07-13; silver built for 07-08..07-12 on different days."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(
        bronze_root,
        "round_events",
        round_events_bronze([
            (1, 1, d(8), d(9)),
            (2, 1, d(9), d(10)),
            (3, 1, d(10), d(15)),
            (4, 1, d(11), d(12)),
            (5, 1, d(12), d(13)),
            (6, 1, d(13), d(21)),  # never built, ingested after the latest build (07-20)
            (7, 1, d(7), d(8)),    # never built, ingested long before it
        ]),
    )
    silver_path = tmp_path / "silver" / "match_metadata"
    built = {1: d(10), 2: d(11), 3: d(12), 4: d(14), 5: d(20)}
    silver_rows = pa.table({
        "match_id": pa.array(list(built), pa.int64()),
        "map_partition": pa.array([1] * 5, pa.int64()),
        "match_date": pa.array([d(8), d(9), d(10), d(11), d(12)], pa.date32()),
        "transformation_timestamp": pa.array(
            [datetime(2026, 7, b.day, 3, 0) for b in built.values()], pa.timestamp("us")
        ),
    })
    write_deltalake(str(silver_path), silver_rows, partition_by=["match_date"])
    return bronze_root / "round_events", silver_path


def test_readers_return_only_the_requested_date_range(tmp_path):
    bronze_path, silver_path = land_range_tables(tmp_path)
    con = duckdb.connect(":memory:")

    assert sorted(read_bronze_state(con, str(bronze_path), date_from=d(9), date_to=d(11))) == [d(9), d(10), d(11)]
    assert sorted(read_silver_state(con, str(silver_path), date_from=d(9), date_to=d(11))) == [d(9), d(10), d(11)]
    assert sorted(read_bronze_state(con, str(bronze_path), date_from=d(11))) == [d(11), d(12), d(13)]
    assert sorted(read_silver_state(con, str(silver_path), date_to=d(8))) == [d(8)]
    # the range keeps the same per-date state a full read reports
    full = read_silver_state(con, str(silver_path))
    assert read_silver_state(con, str(silver_path), date_from=d(10), date_to=d(10)) == {d(10): full[d(10)]}
    assert read_latest_silver_build(con, str(silver_path)) == d(20)


@pytest.mark.parametrize("mode", [MODE_INCREMENTAL, MODE_BACKFILL])
@pytest.mark.parametrize(
    "date_from,date_to",
    [(d(10), d(10)), (d(9), d(11)), (d(11), None), (None, d(9)), (d(13), d(13)), (d(7), d(7)), (d(1), d(30)), (None, None)],
)
def test_selection_over_range_limited_reads_equals_selection_over_full_reads(tmp_path, mode, date_from, date_to):
    bronze_path, silver_path = land_range_tables(tmp_path)
    con = duckdb.connect(":memory:")

    expected = select_dates(
        read_bronze_state(con, str(bronze_path)), read_silver_state(con, str(silver_path)), mode, date_from, date_to
    )
    actual = select_dates(
        read_bronze_state(con, str(bronze_path), None, date_from, date_to),
        read_silver_state(con, str(silver_path), None, date_from, date_to),
        mode,
        date_from,
        date_to,
        latest_build_anywhere=lambda: read_latest_silver_build(con, str(silver_path)),
    )

    assert actual == expected


# ---------------------------------------------------------------------------
# Window runs own their dates (seam 1: real runner on tiny local Delta tables)
# ---------------------------------------------------------------------------

@pytest.fixture
def local_config(tmp_path) -> str:
    """config_local.yaml pointed at tmp bronze, with identity and name repair off."""
    cfg = yaml.safe_load((PIPELINE_DIR / "config_local.yaml").read_text(encoding="utf-8"))
    cfg["bronze"]["base_path"] = (tmp_path / "bronze").as_posix()
    cfg["delta"]["silver_base_path"] = (tmp_path / "silver").as_posix()
    cfg["identity_resolution"]["enabled"] = False
    cfg["identity_resolution"]["defer_unresolved_matches"] = False  # the selector then needs no identity database
    cfg["map_name_repair"]["enabled"] = False
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return str(path)


def run_window(config: str, tmp_path: Path, start: date, end: date) -> None:
    # The paths are local, so the fake settings only satisfy the runner's required argument.
    results = run_pipeline_duckdb(
        config_path=config,
        settings=fake_lake_settings(),
        entity_names=["match_metadata"],
        write_output=True,
        output_path=(tmp_path / "silver").as_posix(),
        match_date_from=start.isoformat(),
        match_date_to=end.isoformat(),
    )
    assert results["match_metadata"]["status"] == "success", results


def silver_maps(tmp_path: Path) -> List[Tuple[int, int, date]]:
    table = DeltaTable(str(tmp_path / "silver" / "match_metadata")).to_pyarrow_table()
    return sorted(
        (r["match_id"], r["map_partition"], r["match_date"]) for r in table.to_pylist()
    )


def land_bronze(tmp_path: Path, maps: List[Tuple[int, int, date, date]]) -> None:
    write_bronze_table(tmp_path / "bronze", "round_events", round_events_bronze(maps))


def test_zero_row_date_clears_stale_silver(tmp_path, local_config):
    land_bronze(tmp_path, [(1, 1, d(10), d(11)), (2, 1, d(11), d(12))])
    run_window(local_config, tmp_path, d(10), d(11))
    assert silver_maps(tmp_path) == [(1, 1, d(10)), (2, 1, d(11))]

    # Bronze no longer holds anything for 07-11.
    land_bronze(tmp_path, [(1, 1, d(10), d(11))])
    run_window(local_config, tmp_path, d(10), d(11))

    assert silver_maps(tmp_path) == [(1, 1, d(10))]


def test_map_whose_date_moved_leaves_no_copy_under_the_old_date(tmp_path, local_config):
    land_bronze(tmp_path, [(1, 1, d(10), d(11)), (2, 1, d(10), d(11))])
    run_window(local_config, tmp_path, d(10), d(12))
    assert silver_maps(tmp_path) == [(1, 1, d(10)), (2, 1, d(10))]

    # Map 1 is re-landed under 07-12; map 2 stays on 07-10.
    land_bronze(tmp_path, [(1, 1, d(12), d(13)), (2, 1, d(10), d(11))])
    run_window(local_config, tmp_path, d(10), d(12))

    assert silver_maps(tmp_path) == [(1, 1, d(12)), (2, 1, d(10))]


def test_only_map_of_a_date_moving_away_leaves_no_copy_under_the_old_date(tmp_path, local_config):
    land_bronze(tmp_path, [(1, 1, d(10), d(11))])
    run_window(local_config, tmp_path, d(10), d(12))

    land_bronze(tmp_path, [(1, 1, d(12), d(13))])
    run_window(local_config, tmp_path, d(10), d(12))

    assert silver_maps(tmp_path) == [(1, 1, d(12))]


def test_window_run_does_not_touch_dates_outside_its_window(tmp_path, local_config):
    land_bronze(tmp_path, [(1, 1, d(9), d(10)), (2, 1, d(10), d(11)), (3, 1, d(11), d(12))])
    run_window(local_config, tmp_path, d(9), d(11))

    # Bronze loses 07-09 and 07-11; the run only owns 07-10.
    land_bronze(tmp_path, [(2, 1, d(10), d(11))])
    run_window(local_config, tmp_path, d(10), d(10))

    assert silver_maps(tmp_path) == [(1, 1, d(9)), (2, 1, d(10)), (3, 1, d(11))]


def test_entity_that_writes_three_tables_declares_all_of_them(tmp_path):
    from silver.pipeline.duckdb_entity_pipelines import BombEventsDuckDBPipeline
    from duckdb_golden_helpers import make_local_config

    pipeline = BombEventsDuckDBPipeline(duckdb.connect(":memory:"), make_local_config(tmp_path))
    assert pipeline.output_table_names == (
        "bomb_pickup_drop_events", "bomb_plant_events", "bomb_defuses",
    )


def test_rerun_of_a_window_is_idempotent(tmp_path, local_config):
    land_bronze(tmp_path, [(1, 1, d(10), d(11)), (2, 1, d(11), d(12))])
    run_window(local_config, tmp_path, d(10), d(11))
    first = silver_maps(tmp_path)
    run_window(local_config, tmp_path, d(10), d(11))

    assert silver_maps(tmp_path) == first == [(1, 1, d(10)), (2, 1, d(11))]


def test_command_line_prints_selected_dates_and_ranges(tmp_path, local_config, capsys):
    import json
    from silver.pipeline.window_selection import SELECTION_OUTPUT_PREFIX, main

    land_bronze(tmp_path, [(1, 1, d(10), d(11)), (2, 1, d(11), d(12)), (3, 1, d(15), d(16))])
    run_window(local_config, tmp_path, d(10), d(10))  # silver holds 07-10 only

    exit_code = main([
        "--mode", "backfill",
        "--config", local_config,
        "--output", (tmp_path / "silver").as_posix(),
    ], environ=fake_lake_environment())

    assert exit_code == 0
    line = [l for l in capsys.readouterr().out.splitlines() if l.startswith(SELECTION_OUTPUT_PREFIX)][-1]
    payload = json.loads(line[len(SELECTION_OUTPUT_PREFIX):])
    assert payload["dates"] == ["2026-07-11", "2026-07-15"]
    assert payload["ranges"] == [["2026-07-11", "2026-07-11"], ["2026-07-15", "2026-07-15"]]


# ---------------------------------------------------------------------------
# Entrypoint as the silver image runs it (cwd = silver directory, package name `pipeline`)
# ---------------------------------------------------------------------------

def test_selection_entrypoint_runs_as_top_level_pipeline_package(tmp_path, local_config):
    """`python -m pipeline.window_selection` from the silver directory (the container layout) prints the selection.

    The runtime modules use `from ..enum_mappings`, which fails when `pipeline` is the top-level package; the
    entrypoint imports them through the package-qualified name instead.
    """
    import json
    import os
    import subprocess
    import sys

    land_bronze(tmp_path, [(1, 1, d(10), d(11)), (2, 1, d(11), d(12))])
    run_window(local_config, tmp_path, d(10), d(10))   # d(11) was never built; d(10) was built after its ingest day

    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH",)}
    env.update(fake_lake_environment())
    # The image has cs_platform_common installed; here the checkout's copy stands in for it. The silver
    # directory and ``pipeline`` stay off the path, which is what the test is about.
    env["PYTHONPATH"] = str(PIPELINE_DIR.parent.parent / "common" / "src")
    proc = subprocess.run(
        [sys.executable, "-m", "pipeline.window_selection", "--mode", "backfill", "--config", local_config,
         "--output", (tmp_path / "silver").as_posix()],
        cwd=PIPELINE_DIR.parent, env=env, capture_output=True, text=True, timeout=300,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    line = next(l for l in proc.stdout.splitlines() if l.startswith("SILVER_SELECTION_JSON="))
    payload = json.loads(line.split("=", 1)[1])
    assert payload["mode"] == "backfill"
    assert payload["dates"] == [d(11).isoformat()]
