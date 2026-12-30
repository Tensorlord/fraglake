"""Silver coverage: window selection from new bronze data, backfill, owned dates.

Expected outcomes come from the silver data integrity spec (section "Coverage
and runs"): a date with a late demo is selected, a date without new data is
not, backfill adds the dates silver lacks, a window run clears the dates it
owns that now yield nothing, and a map whose date moved leaves no copy under
the old date. The dates of a window run that did not finish (a process kill or
an error at any stage) are selected by the next incremental run, whether silver
had built them before or never, also when other windows succeeded since: the
run records them in a table of their own under its output prefix.
"""

from __future__ import annotations

import contextlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional, Tuple

import duckdb
import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable, write_deltalake

from silver.pipeline import delta_snapshots, window_selection
from silver.pipeline import duckdb_runner as runner
from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_runner import run_pipeline_duckdb
from silver.pipeline.unfinished_windows import UNFINISHED_DATES_TABLE, UnfinishedWindow
from silver.pipeline.window_selection import (
    MODE_BACKFILL,
    MODE_INCREMENTAL,
    NO_STATISTICS_DAY,
    SELECTION_OUTPUT_PREFIX,
    STATS_MARGIN,
    BronzeDateFiles,
    BronzeDateState,
    DeferredMap,
    SilverDateFiles,
    SilverDateState,
    candidate_dates,
    latest_build_dates,
    latest_build_from_files,
    latest_build_lower_bound,
    main,
    read_bronze_files,
    read_bronze_state,
    read_latest_silver_build,
    read_silver_files,
    read_silver_state,
    read_unfinished_dates,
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
# Candidate dates from the files of the Delta logs (pure)
# ---------------------------------------------------------------------------

def bronze_files(written: date, ingested: Optional[date]) -> BronzeDateFiles:
    return BronzeDateFiles(written, ingested)


def silver_files(built: Optional[date]) -> SilverDateFiles:
    """The silver log of a date whose statistics say the last build was on ``built`` (None: no statistics)."""
    return SilverDateFiles(None if built is None else built - STATS_MARGIN)


def test_date_silver_built_from_files_that_have_not_changed_is_not_a_candidate():
    bronze = {d(10): bronze_files(written=d(11), ingested=d(11))}
    silver = {d(10): silver_files(built=d(14))}
    assert candidate_dates(bronze, silver, MODE_INCREMENTAL) == []
    assert candidate_dates(bronze, silver, MODE_BACKFILL) == []


@pytest.mark.parametrize(
    "written,ingested",
    [
        (d(11), d(14)),  # a demo ingested on the build day
        (d(11), d(16)),  # a demo ingested after the build
        (d(14), d(11)),  # a file added on the build day, nothing newer ingested: a replaced file
        (d(20), d(11)),  # a file added after the build
        (d(11), None),  # a file without a statistic for ingest_date
    ],
)
def test_date_with_new_ingest_or_a_file_added_since_the_build_is_a_candidate(written, ingested):
    bronze = {d(10): bronze_files(written, ingested)}
    silver = {d(10): silver_files(built=d(14))}
    assert candidate_dates(bronze, silver, MODE_INCREMENTAL) == [d(10)]


def test_date_whose_silver_files_have_no_build_statistic_is_a_candidate():
    bronze = {d(10): bronze_files(d(11), d(11))}
    assert candidate_dates(bronze, {d(10): silver_files(None)}, MODE_INCREMENTAL) == [d(10)]


def test_silver_date_without_bronze_files_is_a_candidate_so_its_rows_are_cleared():
    assert candidate_dates({}, {d(10): silver_files(d(14))}, MODE_INCREMENTAL) == [d(10)]


def test_never_built_dates_follow_the_latest_build_in_incremental_and_all_count_in_backfill():
    # Silver built 07-19 on 07-20. 07-03 was ingested long before; 07-18 after the latest build.
    bronze = {
        d(3): bronze_files(d(5), d(5)),
        d(18): bronze_files(d(21), d(21)),
        d(19): bronze_files(d(19), d(19)),
        d(4): bronze_files(d(6), None),  # no statistic: the rule has to read it
    }
    silver = {d(19): silver_files(built=d(20))}
    latest = lambda: latest_build_lower_bound(silver, None)  # noqa: E731

    assert candidate_dates(bronze, silver, MODE_INCREMENTAL, latest_build=latest) == [d(4), d(18), d(19)]
    assert candidate_dates(bronze, silver, MODE_BACKFILL, latest_build=latest) == [d(3), d(4), d(18), d(19)]


def test_nothing_built_means_incremental_has_no_never_built_candidate():
    bronze = {d(3): bronze_files(d(5), d(5))}
    assert candidate_dates(bronze, {}, MODE_INCREMENTAL, latest_build=lambda: None) == []
    assert candidate_dates(bronze, {}, MODE_BACKFILL, latest_build=lambda: None) == [d(3)]


def test_unknown_latest_build_makes_every_never_built_date_a_candidate():
    bronze = {d(3): bronze_files(d(5), d(5))}
    silver = {d(19): silver_files(None)}
    assert latest_build_lower_bound(silver, d(20)) == NO_STATISTICS_DAY
    assert candidate_dates(
        bronze, silver, MODE_INCREMENTAL, latest_build=lambda: latest_build_lower_bound(silver, d(20))
    ) == [d(3), d(19)]


def test_latest_build_is_asked_once_and_only_for_a_never_built_date():
    calls = []

    def latest():
        calls.append(1)
        return d(20)

    built = {d(10): bronze_files(d(11), d(11))}
    candidate_dates(built, {d(10): silver_files(d(14))}, MODE_INCREMENTAL, latest_build=latest)
    assert calls == []

    never_built = {d(10): bronze_files(d(25), d(25)), d(11): bronze_files(d(26), d(26))}
    assert candidate_dates(never_built, {}, MODE_INCREMENTAL, latest_build=latest) == [d(10), d(11)]
    assert calls == [1]


def test_dates_of_deferred_maps_are_candidates_inside_the_date_limits_only():
    bronze = {d(10): bronze_files(d(11), d(11)), d(12): bronze_files(d(11), d(11))}
    silver = {d(10): silver_files(d(14)), d(12): silver_files(d(14))}
    assert candidate_dates(bronze, silver, MODE_INCREMENTAL, deferred_dates=[d(10), d(12)]) == [d(10), d(12)]
    assert candidate_dates(
        bronze, silver, MODE_INCREMENTAL, date_from=d(11), deferred_dates=[d(10), d(12)]
    ) == [d(12)]


def test_candidates_respect_the_date_limits():
    bronze = {d(3): bronze_files(d(5), d(5)), d(4): bronze_files(d(6), d(6))}
    assert candidate_dates(bronze, {}, MODE_BACKFILL, date_from=d(4)) == [d(4)]
    assert candidate_dates(bronze, {}, MODE_BACKFILL, date_to=d(3)) == [d(3)]


def test_candidates_reject_an_unknown_mode():
    with pytest.raises(ValueError):
        candidate_dates({}, {}, "yesterday")


def test_latest_build_from_the_files_is_a_lower_bound_and_the_dates_that_can_hold_it():
    silver = {d(1): silver_files(d(10)), d(2): silver_files(d(11)), d(3): silver_files(d(12)), d(4): silver_files(d(14))}
    assert latest_build_from_files({}) is None
    assert latest_build_from_files(silver) == d(14) - STATS_MARGIN
    # An exact day lies within STATS_MARGIN of a statistic on either side, so a date whose lower bound is more than
    # twice the margin below the newest one cannot hold the latest build.
    assert latest_build_dates(silver) == [d(3), d(4)]
    assert latest_build_dates({d(1): silver_files(None), d(2): silver_files(d(11))}) is None
    assert latest_build_lower_bound(silver, None) == d(14) - STATS_MARGIN
    assert latest_build_lower_bound(silver, d(20)) == d(20)
    assert latest_build_lower_bound({}, None) is None


# A lake in which every kind of date occurs. The latest build anywhere is on 07-20 (07-20 itself).
# date: (bronze ingest, bronze maps, bronze file written, silver built, silver maps)
WORLD = {
    d(2): (d(5), {(1, 1)}, d(5), None, set()),                  # never built, old
    d(3): (d(21), {(2, 1)}, d(21), None, set()),                # never built, first demo after the latest build
    d(4): (d(3), {(3, 1)}, d(3), d(7), {(3, 1)}),               # up to date
    d(5): (d(9), {(4, 1)}, d(9), d(8), {(4, 1)}),               # a late demo
    d(6): (d(6), {(6, 1)}, d(25), d(10), {(6, 1)}),             # file replaced, same maps
    d(7): (d(6), {(7, 1)}, d(25), d(10), {(7, 1), (8, 1)}),     # file replaced, a map gone
    d(8): (None, set(), None, d(10), {(9, 1)}),                 # bronze lost the date
    d(9): (None, {(10, 1)}, d(6), d(10), {(10, 1)}),            # no ingest statistic
    d(10): (d(6), {(11, 1)}, d(6), d(10), {(11, 1)}),           # current; its log may lack a build statistic
    d(11): (d(6), {(12, 1), (12, 2), (13, 1)}, d(6), d(12), {(13, 1)}),  # holds a released match
    d(20): (d(18), {(20, 1)}, d(18), d(20), {(20, 1)}),
}
RELEASED = [DeferredMap(12, 1, d(11), d(12), False), DeferredMap(12, 2, d(11), d(12), False)]


def world_states(unknown_build_day: Optional[date] = None):
    """The exact states of WORLD and its logs; the silver log of ``unknown_build_day`` has no build statistic."""
    bronze = {day: BronzeDateState(w[0], frozenset(w[1])) for day, w in WORLD.items() if w[1]}
    silver = {day: SilverDateState(w[3], frozenset(w[4])) for day, w in WORLD.items() if w[3]}
    bronze_log = {day: bronze_files(w[2], w[0]) for day, w in WORLD.items() if w[1]}
    silver_log = {
        day: silver_files(None if day == unknown_build_day else w[3]) for day, w in WORLD.items() if w[3]
    }
    return bronze, silver, bronze_log, silver_log


@pytest.mark.parametrize("unknown_build_day", [None, d(10)])
@pytest.mark.parametrize("mode", [MODE_INCREMENTAL, MODE_BACKFILL])
@pytest.mark.parametrize("limits", [(None, None), (d(5), d(8)), (d(3), None), (None, d(4)), (d(11), d(11))])
def test_selection_over_the_candidates_equals_selection_over_every_date(mode, limits, unknown_build_day):
    bronze, silver, bronze_log, silver_log = world_states(unknown_build_day)
    deferred = list(RELEASED)
    date_from, date_to = limits

    expected = select_dates(bronze, silver, mode, date_from, date_to, deferred=deferred)

    deferral_day = max(held.written_date for held in deferred)
    candidates = candidate_dates(
        bronze_log,
        silver_log,
        mode,
        date_from,
        date_to,
        latest_build=lambda: latest_build_lower_bound(silver_log, deferral_day),
        deferred_dates=[held.match_date for held in deferred],
    )
    latest_anywhere = max([s.last_built_date for s in silver.values()] + [deferral_day])
    actual = select_dates(
        {day: bronze[day] for day in candidates if day in bronze},
        {day: silver[day] for day in candidates if day in silver},
        mode,
        date_from,
        date_to,
        latest_build_anywhere=lambda: latest_anywhere,
        deferred=deferred,
    )

    assert actual == expected
    assert set(expected) <= set(candidates)


def test_the_lake_with_every_kind_of_date_selects_what_the_rule_says():
    bronze, silver, bronze_log, silver_log = world_states()
    # new first demo (07-03), late demo (07-05), replaced file with a lost map (07-07), vanished bronze (07-08),
    # released match (07-11); 07-02 waits for backfill; 07-04, 07-06, 07-09, 07-10 and 07-20 are current.
    assert select_dates(bronze, silver, MODE_INCREMENTAL, deferred=RELEASED) == [d(3), d(5), d(7), d(8), d(11)]
    assert select_dates(bronze, silver, MODE_BACKFILL, deferred=RELEASED) == [d(2), d(3), d(5), d(7), d(8), d(11)]


def test_dates_silver_built_from_unchanged_files_and_old_never_built_dates_are_not_candidates():
    _, _, bronze_log, silver_log = world_states()
    candidates = candidate_dates(
        bronze_log, silver_log, MODE_INCREMENTAL,
        latest_build=lambda: latest_build_lower_bound(silver_log, d(12)),
        deferred_dates=[d(11)],
    )
    # Left out: 07-04, 07-10 and 07-20 (nothing ingested near their build, no file written since) and 07-02
    # (ingested before the latest build anywhere). Kept: 07-03 (first demo after it), 07-05 (late demo),
    # 07-06 and 07-07 (files written after the build), 07-08 (bronze lost it), 07-09 (no ingest statistic) and
    # 07-11 (a released match).
    assert candidates == [d(3), d(5), d(6), d(7), d(8), d(9), d(11)]


# ---------------------------------------------------------------------------
# Files of the Delta logs, read from built tables
# ---------------------------------------------------------------------------

def utc_today() -> date:
    return datetime.now(timezone.utc).date()


def test_file_readers_report_written_ingest_and_build_days_per_date(tmp_path):
    bronze_path, silver_path = land_range_tables(tmp_path)

    before = utc_today()
    bronze = read_bronze_files(str(bronze_path))
    silver = read_silver_files(str(silver_path))
    after = utc_today()

    assert {day: files.last_ingest_date for day, files in bronze.items()} == {
        d(7): d(8), d(8): d(9), d(9): d(10), d(10): d(15), d(11): d(12), d(12): d(13), d(13): d(21),
    }
    assert all(before <= files.last_written <= after for files in bronze.values())
    # The build days of the fixture, each a margin earlier.
    assert silver == {
        d(8): silver_files(d(10)),
        d(9): silver_files(d(11)),
        d(10): silver_files(d(12)),
        d(11): silver_files(d(14)),
        d(12): silver_files(d(20)),
    }


def test_file_readers_take_the_latest_ingest_over_all_files_of_a_date_and_none_when_a_file_has_none(tmp_path):
    path = tmp_path / "bronze" / "round_events"
    write_deltalake(str(path), round_events_bronze([(1, 1, d(10), d(11))]), partition_by=["match_date"])
    write_deltalake(
        str(path),
        round_events_bronze([(2, 1, d(10), d(15)), (3, 1, d(11), d(12))]),
        mode="append",
        partition_by=["match_date"],
    )
    assert {day: f.last_ingest_date for day, f in read_bronze_files(str(path)).items()} == {d(10): d(15), d(11): d(12)}

    # A file written without the column has no statistic for it: the date's ingest day is unknown.
    without = round_events_bronze([(4, 1, d(10), d(11))]).drop_columns(["ingest_date"])
    write_deltalake(str(path), without, mode="append", schema_mode="merge", partition_by=["match_date"])
    ingested = {day: f.last_ingest_date for day, f in read_bronze_files(str(path)).items()}
    assert ingested == {d(10): None, d(11): d(12)}


def test_file_readers_return_none_for_a_table_not_partitioned_by_match_date_and_empty_for_a_missing_one(tmp_path):
    path = tmp_path / "bronze" / "round_events"
    write_deltalake(str(path), round_events_bronze([(1, 1, d(10), d(11))]))

    assert read_bronze_files(str(path)) is None
    assert read_silver_files(str(path)) is None
    assert read_bronze_files(str(tmp_path / "none")) == {}
    assert read_silver_files(str(tmp_path / "none")) == {}


# ---------------------------------------------------------------------------
# The selector from the metadata, on a fixture lake
# ---------------------------------------------------------------------------

# Silver built far after the bronze files were written (the clock of the machine): files written today are older than
# the build, so a date is a candidate only through what it holds.
BUILD_DAY = utc_today() + timedelta(days=10)
BUILT = datetime(BUILD_DAY.year, BUILD_DAY.month, BUILD_DAY.day, 3, 0)
INGESTED_LONG_BEFORE = BUILD_DAY - timedelta(days=3)
# Silver built three days ago, before the bronze files of the fixture were written.
BUILT_BEFORE_THE_FILES = datetime.combine(utc_today() - timedelta(days=3), datetime.min.time()) + timedelta(hours=3)
INGESTED_BEFORE_THE_BUILD = utc_today() - timedelta(days=10)


def land_silver(tmp_path: Path, rows: List[Tuple[int, int, date, datetime]]) -> None:
    """Silver match_metadata with one row per (match_id, map_partition, match_date, build time)."""
    table = pa.table({
        "match_id": pa.array([r[0] for r in rows], pa.int64()),
        "map_partition": pa.array([r[1] for r in rows], pa.int64()),
        "match_date": pa.array([r[2] for r in rows], pa.date32()),
        "transformation_timestamp": pa.array([r[3] for r in rows], pa.timestamp("us")),
    })
    write_deltalake(str(tmp_path / "silver" / "match_metadata"), table, mode="overwrite", partition_by=["match_date"])


def select(config: str, tmp_path: Path, capsys, mode: str, *extra: str) -> dict:
    arguments = ["--mode", mode, "--config", config, "--output", (tmp_path / "silver").as_posix(), *extra]
    assert main(arguments, environ=fake_lake_environment()) == 0
    (line,) = [text for text in capsys.readouterr().out.splitlines() if text.startswith(SELECTION_OUTPUT_PREFIX)]
    return json.loads(line[len(SELECTION_OUTPUT_PREFIX):])


@pytest.fixture
def state_reads(monkeypatch):
    """The ``dates`` each bronze state read of the selector was limited to (None: not limited)."""
    reads: List[Optional[List[date]]] = []
    real = window_selection.read_bronze_state

    def recording(*args, **kwargs):
        reads.append(kwargs.get("dates"))
        return real(*args, **kwargs)

    monkeypatch.setattr(window_selection, "read_bronze_state", recording)
    return reads


def iso(*days: date) -> List[str]:
    return [day.isoformat() for day in days]


# bronze maps, silver rows, selected dates (incremental, backfill), bronze dates read (incremental, backfill)
SCENARIOS = {
    "nothing to do": (
        [(1, 1, d(10), INGESTED_LONG_BEFORE), (2, 1, d(11), INGESTED_LONG_BEFORE)],
        [(1, 1, d(10), BUILT), (2, 1, d(11), BUILT)],
        ([], []),
        (set(), set()),
    ),
    "new date": (
        [(1, 1, d(10), INGESTED_LONG_BEFORE), (2, 1, d(11), BUILD_DAY)],
        [(1, 1, d(10), BUILT)],
        ([d(11)], [d(11)]),
        ({d(11)}, {d(11)}),
    ),
    "changed date": (
        [(1, 1, d(10), BUILD_DAY)],
        [(1, 1, d(10), BUILT)],
        ([d(10)], [d(10)]),
        ({d(10)}, {d(10)}),
    ),
    "old date left for backfill": (
        [(1, 1, d(10), INGESTED_LONG_BEFORE), (2, 1, d(5), INGESTED_LONG_BEFORE)],
        [(1, 1, d(10), BUILT)],
        ([], [d(5)]),
        (set(), {d(5)}),
    ),
    "date bronze lost": (
        [(1, 1, d(10), INGESTED_LONG_BEFORE)],
        [(1, 1, d(10), BUILT), (2, 1, d(11), BUILT)],
        ([d(11)], [d(11)]),
        ({d(11)}, {d(11)}),
    ),
    "bronze file replaced without a map": (
        # Both dates were rewritten after the silver build; 07-10 lost map 1, ingest dates are all older.
        [(2, 1, d(10), INGESTED_BEFORE_THE_BUILD), (3, 1, d(11), INGESTED_BEFORE_THE_BUILD)],
        [(1, 1, d(10), BUILT_BEFORE_THE_FILES), (2, 1, d(10), BUILT_BEFORE_THE_FILES),
         (3, 1, d(11), BUILT_BEFORE_THE_FILES)],
        ([d(10)], [d(10)]),
        ({d(10), d(11)}, {d(10), d(11)}),
    ),
}


@pytest.mark.parametrize("scenario", list(SCENARIOS))
@pytest.mark.parametrize("mode", [MODE_INCREMENTAL, MODE_BACKFILL])
def test_selection_from_metadata_equals_the_full_read_and_reads_only_candidates(
    tmp_path, local_config, capsys, state_reads, scenario, mode
):
    bronze_maps, silver_rows, selected, read = SCENARIOS[scenario]
    land_bronze(tmp_path, bronze_maps)
    land_silver(tmp_path, silver_rows)
    index = 0 if mode == MODE_INCREMENTAL else 1

    from_metadata = select(local_config, tmp_path, capsys, mode)
    dates_read = set().union(*[set(dates) for dates in state_reads if dates is not None])
    unlimited_reads = [dates for dates in state_reads if dates is None]
    state_reads.clear()
    full = select(local_config, tmp_path, capsys, mode, "--full-read")

    assert from_metadata["dates"] == iso(*selected[index])
    assert full == from_metadata
    assert unlimited_reads == []
    assert dates_read == read[index]
    assert state_reads == [None]  # the full read does not limit the dates


def test_a_date_whose_bronze_file_was_replaced_is_selected_by_the_map_set_not_by_the_ingest_day(
    tmp_path, local_config, capsys
):
    bronze_maps, silver_rows, selected, _ = SCENARIOS["bronze file replaced without a map"]
    land_bronze(tmp_path, bronze_maps)
    land_silver(tmp_path, silver_rows)

    assert all(ingested < BUILT_BEFORE_THE_FILES.date() for *_, ingested in bronze_maps)
    assert select(local_config, tmp_path, capsys, MODE_INCREMENTAL)["dates"] == iso(*selected[0])


def test_the_full_read_does_not_list_the_files_of_the_logs(tmp_path, local_config, capsys, monkeypatch):
    def refuse(*_args, **_kwargs):
        raise AssertionError("the full read must not use the add actions")

    monkeypatch.setattr(window_selection, "read_bronze_files", refuse)
    monkeypatch.setattr(window_selection, "read_silver_files", refuse)
    land_bronze(tmp_path, [(1, 1, d(10), BUILD_DAY)])
    land_silver(tmp_path, [(1, 1, d(10), BUILT)])

    assert select(local_config, tmp_path, capsys, MODE_INCREMENTAL, "--full-read")["dates"] == iso(d(10))


@pytest.mark.parametrize("mode", [MODE_INCREMENTAL, MODE_BACKFILL])
def test_a_bronze_table_not_partitioned_by_match_date_is_compared_by_a_full_read(
    tmp_path, local_config, capsys, state_reads, mode
):
    maps = [(1, 1, d(10), INGESTED_LONG_BEFORE), (2, 1, d(11), BUILD_DAY)]
    write_deltalake(str(tmp_path / "bronze" / "round_events"), round_events_bronze(maps))
    land_silver(tmp_path, [(1, 1, d(10), BUILT)])

    payload = select(local_config, tmp_path, capsys, mode)

    assert payload["dates"] == iso(d(11))
    assert state_reads == [None]


# ---------------------------------------------------------------------------
# Window runs own their dates (seam 1: real runner on tiny local Delta tables)
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _no_registry_preflight(monkeypatch):
    """The window runs here land round_events only, too little bronze for the run's registries."""
    monkeypatch.setattr(runner, "_require_run_registries", lambda **kwargs: None)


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


# ---------------------------------------------------------------------------
# A window run that did not finish
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("mode", [MODE_INCREMENTAL, MODE_BACKFILL])
def test_recorded_dates_are_selected_whatever_bronze_and_silver_hold(mode):
    # 07-10 was built after its last ingest, neither table holds 07-11, 07-20 is current and not recorded.
    bronze = {d(10): bronze_date(d(1), (1, 1)), d(20): bronze_date(d(19), (2, 1))}
    silver = {d(10): silver_date(d(25), (1, 1)), d(20): silver_date(d(25), (2, 1))}

    assert select_dates(bronze, silver, mode, unfinished=[d(11), d(10)]) == [d(10), d(11)]


def test_recorded_dates_outside_the_date_limits_are_not_selected():
    assert select_dates({}, {}, MODE_INCREMENTAL, d(10), d(11), unfinished=[d(9), d(10), d(12)]) == [d(10)]


FULL_BUILD = ["match_metadata", "kill_events"]
# Stops before the run commits anything.
STOPS_BEFORE_ANY_COMMIT = ["killed while connecting", "killed before the first entity", "killed during an entity"]
STOPS = [*STOPS_BEFORE_ANY_COMMIT, "an entity fails", "a commit fails", "a step after the commits fails"]


@pytest.fixture
def two_entity_config(local_config) -> str:
    """``local_config`` with ``FULL_BUILD`` as the only enabled entities."""
    path = Path(local_config)
    cfg = yaml.safe_load(path.read_text(encoding="utf-8"))
    for name, entity in cfg["entities"].items():
        entity["enabled"] = name in FULL_BUILD
    path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return local_config


class _Killed(BaseException):
    """Stands for a killed process: nothing in the run handles it."""


def _kill(*_args, **_kwargs):
    raise _Killed()


class _KillEvents:
    """A kill_events entity that writes no table and stops the run as ``how`` says (None: it succeeds)."""

    output_table_names = ()
    how: Optional[str] = None

    @staticmethod
    def bronze_source_entities(entity_name):
        return []

    def __init__(self, run_outputs=None, **kwargs):
        self.run_outputs = run_outputs

    def run(self, write_output, output_path):
        if self.how == "killed during an entity":
            raise _Killed()
        if self.how == "an entity fails":
            raise ValueError("entity failed")
        if self.how == "a step after the commits fails":

            def step() -> None:
                raise ValueError("step failed")

            self.run_outputs.after_commit("kill_events", step)
        return pa.table({"match_id": [1]})

    def get_statistics(self):
        return {}


def build_window(
    config: str,
    tmp_path: Path,
    monkeypatch,
    start: date,
    end: Optional[date],
    *,
    how: Optional[str] = None,
    entities: List[str] = FULL_BUILD,
    output: str = "silver",
) -> None:
    """A window run of ``entities``: it finishes when ``how`` is None, else it is stopped as ``how`` says."""
    with monkeypatch.context() as patch:
        kill_events = type("KillEvents", (_KillEvents,), {"how": how})
        patch.setattr(
            runner, "DUCKDB_PIPELINE_REGISTRY", {**runner.DUCKDB_PIPELINE_REGISTRY, "kill_events": kill_events}
        )
        if how == "killed while connecting":
            patch.setattr(runner, "create_duckdb_connection", _kill)
        elif how == "killed before the first entity":
            patch.setattr(runner, "initialize_duckdb_identity_resolution", _kill)
        elif how == "a commit fails":
            real_write = delta_snapshots.write_deltalake

            def fail_match_metadata(path, data, **kwargs):
                if str(path).rstrip("/").endswith("match_metadata"):
                    raise ValueError("commit failed")
                return real_write(path, data, **kwargs)

            patch.setattr(delta_snapshots, "write_deltalake", fail_match_metadata)

        statuses = None
        with contextlib.suppress(_Killed):
            results = run_pipeline_duckdb(
                config_path=config,
                settings=fake_lake_settings(),
                entity_names=list(entities),
                write_output=True,
                output_path=(tmp_path / output).as_posix(),
                match_date_from=start.isoformat(),
                match_date_to=end.isoformat() if end else None,
            )
            statuses = {result["status"] for result in results.values()}
    if how is None:
        assert statuses == {"success"}
    else:
        assert statuses is None or "failed" in statuses


def recorded(tmp_path: Path, output: str = "silver") -> List[date]:
    return read_unfinished_dates(duckdb.connect(":memory:"), str(tmp_path / output / UNFINISHED_DATES_TABLE))


@pytest.mark.parametrize("how", STOPS)
def test_a_date_silver_never_built_is_selected_after_an_unfinished_run_though_other_windows_succeeded(
    tmp_path, two_entity_config, capsys, monkeypatch, how
):
    ingested = INGESTED_BEFORE_THE_BUILD
    land_bronze(tmp_path, [(1, 1, d(10), ingested), (2, 1, d(20), ingested)])

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10), how=how)
    # The latest silver build is now later than the day bronze ingested 07-10.
    build_window(two_entity_config, tmp_path, monkeypatch, d(20), d(20))

    assert select(two_entity_config, tmp_path, capsys, MODE_INCREMENTAL)["dates"] == iso(d(10))
    assert select(two_entity_config, tmp_path, capsys, MODE_INCREMENTAL, "--full-read")["dates"] == iso(d(10))

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10))

    assert recorded(tmp_path) == []
    assert select(two_entity_config, tmp_path, capsys, MODE_INCREMENTAL)["dates"] == []


@pytest.mark.parametrize("how", STOPS)
def test_a_date_silver_built_before_is_selected_after_an_unfinished_rebuild(
    tmp_path, two_entity_config, capsys, monkeypatch, how
):
    # Bronze has nothing new: only the record of the unfinished run brings the date back.
    land_bronze(tmp_path, [(1, 1, d(10), INGESTED_BEFORE_THE_BUILD)])
    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10))
    assert select(two_entity_config, tmp_path, capsys, MODE_INCREMENTAL)["dates"] == []

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10), how=how)

    assert select(two_entity_config, tmp_path, capsys, MODE_INCREMENTAL)["dates"] == iso(d(10))


@pytest.mark.parametrize("how", [*STOPS_BEFORE_ANY_COMMIT, "a commit fails"])
def test_an_unfinished_run_puts_no_row_of_its_own_into_a_data_table(
    tmp_path, two_entity_config, monkeypatch, how
):
    land_bronze(tmp_path, [(1, 1, d(10), d(11))])

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10), how=how)

    assert not DeltaTable.is_deltatable(str(tmp_path / "silver" / "match_metadata"))
    assert recorded(tmp_path) == [d(10)]


def test_a_run_of_fewer_entities_keeps_what_a_full_build_left_unfinished(
    tmp_path, two_entity_config, monkeypatch
):
    land_bronze(tmp_path, [(1, 1, d(10), d(11)), (2, 1, d(11), d(12))])
    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10), how="an entity fails")

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(11), entities=["match_metadata"])

    # Its own record is gone, also of 07-11; the one of the full build stays.
    assert recorded(tmp_path) == [d(10)]

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(11))

    assert recorded(tmp_path) == []


def test_an_unfinished_run_of_fewer_entities_is_recorded(tmp_path, two_entity_config, monkeypatch):
    land_bronze(tmp_path, [(1, 1, d(10), d(11))])

    build_window(
        two_entity_config, tmp_path, monkeypatch, d(10), d(10), how="a commit fails", entities=["match_metadata"]
    )

    assert recorded(tmp_path) == [d(10)]


def test_the_record_holds_every_day_of_the_window(tmp_path, two_entity_config, monkeypatch):
    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(12), how="killed while connecting")

    assert recorded(tmp_path) == [d(10), d(11), d(12)]


def test_a_run_with_an_open_window_records_the_bronze_dates_within_its_bound(
    tmp_path, two_entity_config, monkeypatch
):
    land_bronze(tmp_path, [(1, 1, d(9), d(10)), (2, 1, d(10), d(11)), (3, 1, d(12), d(13))])

    build_window(two_entity_config, tmp_path, monkeypatch, d(10), None, how="killed while connecting")

    assert recorded(tmp_path) == [d(10), d(12)]


def test_a_scratch_run_keeps_its_own_record(tmp_path, two_entity_config, capsys, monkeypatch):
    land_bronze(tmp_path, [(1, 1, d(10), INGESTED_BEFORE_THE_BUILD)])
    build_window(two_entity_config, tmp_path, monkeypatch, d(10), d(10))

    build_window(
        two_entity_config, tmp_path, monkeypatch, d(10), d(10), how="killed during an entity", output="scratch"
    )

    assert recorded(tmp_path, "scratch") == [d(10)]
    assert recorded(tmp_path) == []
    assert select(two_entity_config, tmp_path, capsys, MODE_INCREMENTAL)["dates"] == []


def window_of(path: str, first: int, last: int) -> UnfinishedWindow:
    return UnfinishedWindow(path, match_date_start=d(first).isoformat(), match_date_end=d(last).isoformat())


def test_two_windows_that_create_and_empty_the_record_at_once_do_not_fail_each_other(tmp_path):
    path = str(tmp_path / UNFINISHED_DATES_TABLE)
    windows = [window_of(path, 1, 7), window_of(path, 8, 14)]
    start = threading.Barrier(len(windows))

    def run(window: UnfinishedWindow) -> None:
        start.wait()
        window.record(lambda: [])
        window.clear(every_run=True)

    with ThreadPoolExecutor(max_workers=len(windows)) as pool:
        list(pool.map(run, windows))

    assert read_unfinished_dates(duckdb.connect(":memory:"), path) == []


def test_the_removal_of_a_window_keeps_what_another_run_records_meanwhile(tmp_path, monkeypatch):
    path = str(tmp_path / UNFINISHED_DATES_TABLE)
    first, second = window_of(path, 1, 7), window_of(path, 8, 14)
    first.record(lambda: [])
    real_open = delta_snapshots.open_table

    def open_then_the_other_run_records(table_path, storage_options=None):
        table = real_open(table_path, storage_options)
        monkeypatch.setattr(delta_snapshots, "open_table", real_open)
        second.record(lambda: [])
        return table

    monkeypatch.setattr(delta_snapshots, "open_table", open_then_the_other_run_records)
    first.clear(every_run=True)

    assert read_unfinished_dates(duckdb.connect(":memory:"), path) == [d(day) for day in range(8, 15)]


def test_the_window_entrypoint_builds_every_enabled_entity():
    # Only a run of every enabled entity removes what an earlier run recorded of its dates.
    script = (PIPELINE_DIR.parent / "docker" / "run_silver_window.sh").read_text(encoding="utf-8")
    listed = script.split('\nENTITIES="', 1)[1].split('"', 1)[0].replace("\\", " ").split()
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))

    # The runner adds match_metadata itself.
    assert set(config.get_enabled_entities()) == set(listed) | {"match_metadata"}
