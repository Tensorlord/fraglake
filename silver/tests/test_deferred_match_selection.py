"""A date selection brings back the matches that no longer have a blocking player.

Expected outcomes are written down from the rules: the date of a deferred match is selected, in both modes, once
no deferred map of it has a blocking ID; a match that is still blocked selects nothing; a date with deferral rows
counts as built on the day they were written, so a date whose matches are all held is not selected again unless
bronze has newer data for it. A blocking ID stops blocking when it is mapped or has a do-not-map entry. The round
trip writes the deferral rows with the real silver rejected-maps pipeline and judges them with the real resolver.
Rows added by marking already built silver change nothing a selection picks: they count as built on the day
silver last built the date.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import build_round_events_bronze_table, write_bronze_table
from fake_lake_settings import fake_lake_environment
from silver.pipeline import held_match_marking, identity_resolution, window_selection
from silver.pipeline.window_selection import (
    MODE_BACKFILL,
    MODE_INCREMENTAL,
    SELECTION_OUTPUT_PREFIX,
    BronzeDateState,
    DeferredMap,
    SilverDateState,
    main,
    released_matches,
    select_dates,
)
from test_match_deferral import (
    BLOCKER,
    D1,
    PIPELINE_DIR,
    TEAM_A,
    TEAM_B,
    UNKNOWN_ID,
    OverrideRepository,
    _Lake,
    _three_map_match_and_a_clean_match,
    build_silver_history,
)

DSN_VARIABLE = "IDENTITY_RESOLUTION_POSTGRES_DSN"
BOTH_MODES = [MODE_INCREMENTAL, MODE_BACKFILL]


@pytest.fixture(autouse=True)
def _shared_identity_package(monkeypatch):
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(PIPELINE_DIR.parents[1] / "pipeline"))


def d(day: int) -> date:
    return date(2026, 7, day)


# ---------------------------------------------------------------------------
# The selection rule (pure)
# ---------------------------------------------------------------------------


def _held(match_id=1, partition=1, day=d(10), written=d(12), blocked=False) -> DeferredMap:
    return DeferredMap(match_id, partition, day, written, blocked)


def _bronze(ingested: date, *maps) -> BronzeDateState:
    return BronzeDateState(ingested, frozenset(maps))


# 07-10 holds a clean match 2 in silver (built 07-12) and the deferred match 1.
CLEAN_SILVER = {d(10): SilverDateState(d(12), frozenset({(2, 1)}))}
BRONZE = {d(10): _bronze(d(11), (1, 1), (1, 2), (2, 1))}


@pytest.mark.parametrize("mode", BOTH_MODES)
@pytest.mark.parametrize(
    "deferred, released",
    [
        pytest.param([_held(blocked=False)], [(1, d(10))], id="released"),
        pytest.param([_held(blocked=True)], [], id="still-blocked"),
        pytest.param([_held(), _held(partition=2, blocked=True)], [], id="one-of-two-maps-still-blocked"),
        pytest.param([_held(), _held(partition=2)], [(1, d(10))], id="both-maps-released"),
    ],
)
def test_the_date_of_a_match_is_selected_once_none_of_its_maps_is_blocked(mode, deferred, released):
    assert released_matches(BRONZE, deferred) == released
    assert select_dates(BRONZE, CLEAN_SILVER, mode, deferred=deferred) == [day for _, day in released]


@pytest.mark.parametrize("mode", BOTH_MODES)
@pytest.mark.parametrize("limits", [(d(11), None), (None, d(9))])
def test_a_released_match_outside_the_date_limits_is_not_selected(mode, limits):
    deferred = [_held()]

    assert released_matches(BRONZE, deferred, *limits) == []
    assert select_dates(BRONZE, CLEAN_SILVER, mode, *limits, deferred=deferred) == []


@pytest.mark.parametrize("mode", BOTH_MODES)
@pytest.mark.parametrize("blocked", [True, False])
def test_a_deferred_match_that_left_bronze_is_not_released_and_its_rows_are_cleared(mode, blocked):
    bronze = {d(10): _bronze(d(11), (2, 1))}
    deferred = [_held(blocked=blocked)]

    assert released_matches(bronze, deferred) == []
    assert select_dates(bronze, CLEAN_SILVER, mode, deferred=deferred) == [d(10)]


@pytest.mark.parametrize("mode", BOTH_MODES)
@pytest.mark.parametrize(
    "ingested, selected",
    [
        pytest.param(d(11), [], id="no-newer-bronze-data"),
        pytest.param(d(12), [d(10)], id="ingested-on-the-day-of-the-deferral"),
        pytest.param(d(15), [d(10)], id="newer-bronze-data"),
    ],
)
def test_a_date_with_only_deferred_matches_counts_as_built_on_the_day_they_were_held(mode, ingested, selected):
    bronze = {d(10): _bronze(ingested, (1, 1), (1, 2))}
    deferred = [_held(blocked=True)]

    assert select_dates(bronze, {}, mode, deferred=deferred) == selected


def test_the_day_of_a_deferral_counts_as_the_latest_build():
    # 07-11 was never built and its demo arrived before 07-12, when match 1 of 07-10 was held back.
    bronze = {d(10): _bronze(d(9), (1, 1)), d(11): _bronze(d(11), (3, 1))}
    older_build = {d(9): SilverDateState(d(10), frozenset())}

    assert select_dates(bronze, older_build, MODE_INCREMENTAL, deferred=[_held(blocked=True)]) == []


# ---------------------------------------------------------------------------
# Round trip: stored observations -> override or do-not-map entry added -> released
# ---------------------------------------------------------------------------


def _write_config(tmp_path: Path, defer: bool) -> str:
    """config_local.yaml on local bronze and silver, with identity resolution as checked in."""
    config = yaml.safe_load((PIPELINE_DIR / "config_local.yaml").read_text(encoding="utf-8"))
    config["bronze"]["base_path"] = (tmp_path / "selector_bronze").as_posix()
    config["delta"]["silver_base_path"] = (tmp_path / "silver").as_posix()
    config["identity_resolution"]["defer_unresolved_matches"] = defer
    config["map_name_repair"]["enabled"] = False
    path = tmp_path / "selection.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(path)


def _land_bronze(tmp_path: Path, keys, day: date, ingested: date | None = None) -> None:
    template = build_round_events_bronze_table()
    base = template.to_pylist()[0]
    rows = [
        {
            **base,
            "match_id": match_id,
            "map_partition": partition,
            "match_date": day,
            "ingest_date": ingested or day,
            "match_datetime": datetime(day.year, day.month, day.day, 10),
        }
        for match_id, partition in keys
    ]
    write_bronze_table(
        tmp_path / "selector_bronze", "round_events", pa.Table.from_pylist(rows, schema=template.schema)
    )


def _stamp_build_time(silver_root: Path, built: datetime) -> None:
    """Give silver match_metadata the build time the selector reads."""
    path = str(silver_root / "match_metadata")
    table = DeltaTable(path).to_pyarrow_table()
    stamps = pa.array([built] * table.num_rows, pa.timestamp("us"))
    write_deltalake(
        path,
        table.append_column("transformation_timestamp", stamps),
        mode="overwrite",
        schema_mode="overwrite",
        partition_by=["match_date"],
    )


def _select(config: str, tmp_path: Path, capsys, mode: str, *extra: str):
    arguments = ["--mode", mode, "--config", config, "--output", (tmp_path / "silver").as_posix(), *extra]
    assert main(arguments, environ=fake_lake_environment()) == 0
    printed = capsys.readouterr().out.splitlines()
    (line,) = [text for text in printed if text.startswith(SELECTION_OUTPUT_PREFIX)]
    return json.loads(line[len(SELECTION_OUTPUT_PREFIX):])


def _hold_back(tmp_path: Path, maps, built: datetime = datetime(2026, 6, 2, 3, 0)) -> None:
    """A silver run over 06-01 that defers the matches with a blocking id, with bronze holding every map."""
    lake = _Lake(tmp_path)
    lake.build(maps)
    _stamp_build_time(lake.silver_root, built)
    lake.run(maps)
    _land_bronze(tmp_path, maps, D1)


@pytest.mark.parametrize("mode", BOTH_MODES)
@pytest.mark.parametrize("limits", [(), ("--match-date-from", "2026-06-01", "--match-date-to", "2026-06-01")])
def test_an_override_releases_the_match_and_selects_its_date(tmp_path, monkeypatch, capsys, mode, limits):
    _hold_back(tmp_path, _three_map_match_and_a_clean_match())  # match 10 is held, match 20 published
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    monkeypatch.setattr(identity_resolution, "build_identity_repository", lambda _config: (repository, {}))

    held = _select(config, tmp_path, capsys, mode, *limits)
    repository.map_player(UNKNOWN_ID)
    released = _select(config, tmp_path, capsys, mode, *limits)

    assert (held["dates"], held["released_matches"]) == ([], [])
    assert (released["dates"], released["released_matches"]) == ([D1.isoformat()], [10])
    assert released["ranges"] == [[D1.isoformat(), D1.isoformat()]]


def test_a_released_match_is_selected_though_no_file_of_its_date_changed_since_the_build(
    tmp_path, monkeypatch, capsys
):
    # Silver is stamped as built ten days from now, so no bronze file of 06-01 was written after the build and
    # nothing was ingested near it: only the deferral rows put the date in front of the rule.
    _hold_back(tmp_path, _three_map_match_and_a_clean_match(), built=datetime.now() + timedelta(days=10))
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    monkeypatch.setattr(identity_resolution, "build_identity_repository", lambda _config: (repository, {}))
    reads = []
    read_bronze_state = window_selection.read_bronze_state

    def recording(*args, **kwargs):
        reads.append(kwargs.get("dates"))
        return read_bronze_state(*args, **kwargs)

    monkeypatch.setattr(window_selection, "read_bronze_state", recording)

    held = _select(config, tmp_path, capsys, MODE_INCREMENTAL)
    repository.map_player(UNKNOWN_ID)
    released = _select(config, tmp_path, capsys, MODE_INCREMENTAL)
    full = _select(config, tmp_path, capsys, MODE_INCREMENTAL, "--full-read")

    assert (held["dates"], held["released_matches"]) == ([], [])
    assert (released["dates"], released["released_matches"]) == ([D1.isoformat()], [10])
    assert full == released
    assert reads == [[D1], [D1], None]  # the date of the deferral rows is compared; the full read limits nothing


def test_a_do_not_map_entry_releases_the_match_and_selects_its_date(tmp_path, monkeypatch, capsys):
    _hold_back(tmp_path, _three_map_match_and_a_clean_match())  # match 10 is held, match 20 published
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    monkeypatch.setattr(identity_resolution, "build_identity_repository", lambda _config: (repository, {}))

    held = _select(config, tmp_path, capsys, MODE_INCREMENTAL)
    repository.declare_not_a_player(UNKNOWN_ID)  # the id stays without a player: no override is added
    released = _select(config, tmp_path, capsys, MODE_INCREMENTAL)

    assert (held["dates"], held["released_matches"]) == ([], [])
    assert (released["dates"], released["released_matches"]) == ([D1.isoformat()], [10])


def test_a_date_with_only_deferred_matches_is_not_selected_again(tmp_path, monkeypatch, capsys):
    day, seats = _three_map_match_and_a_clean_match()[(10, 1)]
    _hold_back(tmp_path, {(10, 1): (day, (*seats, BLOCKER))})
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    monkeypatch.setattr(identity_resolution, "build_identity_repository", lambda _config: (repository, {}))

    for mode in BOTH_MODES:
        payload = _select(config, tmp_path, capsys, mode)
        assert (payload["dates"], payload["released_matches"]) == ([], []), mode


def test_with_deferral_on_a_selection_without_the_identity_database_fails(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv(DSN_VARIABLE, raising=False)
    config = _write_config(tmp_path, defer=True)

    exit_code = main(
        ["--mode", "backfill", "--config", config, "--output", (tmp_path / "silver").as_posix()],
        environ=fake_lake_environment(),
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert DSN_VARIABLE in captured.err
    assert SELECTION_OUTPUT_PREFIX not in captured.out


def test_with_deferral_off_the_selection_needs_no_identity_database(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv(DSN_VARIABLE, raising=False)
    _land_bronze(tmp_path, [(1, 1)], D1)
    config = _write_config(tmp_path, defer=False)

    payload = _select(config, tmp_path, capsys, "backfill")

    assert (payload["dates"], payload["released_matches"]) == ([D1.isoformat()], [])


# ---------------------------------------------------------------------------
# Marking already built silver (command line), then selecting
# ---------------------------------------------------------------------------


def _marking_arguments(config: str, tmp_path: Path, *extra: str):
    window = ["--match-date-from", D1.isoformat(), "--match-date-to", D1.isoformat()]
    return [*window, "--config", config, "--output", (tmp_path / "silver").as_posix(), *extra]


def _run_marking(config: str, tmp_path: Path, capsys, *extra: str):
    arguments = _marking_arguments(config, tmp_path, *extra)
    assert held_match_marking.main(arguments, environ=fake_lake_environment()) == 0
    printed = capsys.readouterr().out.splitlines()
    prefix = held_match_marking.MARKING_OUTPUT_PREFIX
    (line,) = [text for text in printed if text.startswith(prefix)]
    return json.loads(line[len(prefix):])


@pytest.mark.parametrize("mode", BOTH_MODES)
@pytest.mark.parametrize(
    "ingested, selected",
    [
        # Silver was built on 06-02; the marking runs long after both days.
        pytest.param(date(2026, 6, 1), [], id="nothing-new-since-the-build"),
        pytest.param(date(2026, 6, 5), ["2026-06-01"], id="ingested-after-the-build"),
    ],
)
def test_marking_does_not_change_what_a_selection_picks(tmp_path, monkeypatch, capsys, mode, ingested, selected):
    maps = _three_map_match_and_a_clean_match()
    build_silver_history(_Lake(tmp_path), maps)
    _land_bronze(tmp_path, maps, D1, ingested=ingested)
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    monkeypatch.setattr(
        identity_resolution, "build_identity_repository", lambda _config, **_options: (repository, {})
    )
    before = _select(config, tmp_path, capsys, mode)

    report = _run_marking(config, tmp_path, capsys, "--apply")
    after = _select(config, tmp_path, capsys, mode)
    repository.map_player(UNKNOWN_ID)
    released = _select(config, tmp_path, capsys, mode)

    assert report["new_rows"] == {"deferred_match_maps": 1, "dq_rejected_maps": 3}
    assert (before["dates"], after["dates"], after["released_matches"]) == (selected, selected, [])
    assert (released["dates"], released["released_matches"]) == ([D1.isoformat()], [10])


def test_the_marking_command_is_a_dry_run_unless_apply_is_given(tmp_path, monkeypatch, capsys):
    build_silver_history(_Lake(tmp_path), _three_map_match_and_a_clean_match())
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    options = []

    def build(_config, **given):
        options.append(given)
        return repository, {}

    monkeypatch.setattr(identity_resolution, "build_identity_repository", build)

    report = _run_marking(config, tmp_path, capsys)

    assert (report["applied"], report["held_match_count"]) == (False, 1)
    assert options == [{"read_only": True}]
    for table in ("dq_rejected_maps", "deferred_match_maps", "deferred_match_history"):
        assert not DeltaTable.is_deltatable(str(tmp_path / "silver" / table)), table


def test_the_marking_command_reuses_object_store_connections(tmp_path, monkeypatch, capsys):
    build_silver_history(_Lake(tmp_path), _three_map_match_and_a_clean_match())
    config = _write_config(tmp_path, defer=True)
    repository = OverrideRepository(*TEAM_A, *TEAM_B)
    monkeypatch.setattr(
        identity_resolution, "build_identity_repository", lambda _config, **_options: (repository, {})
    )
    reuse = []
    mark = held_match_marking.mark_held_matches

    def recording(con, *args, **kwargs):
        reuse.append(con.execute("SELECT current_setting('httpfs_connection_caching')").fetchone()[0])
        return mark(con, *args, **kwargs)

    monkeypatch.setattr(held_match_marking, "mark_held_matches", recording)

    _run_marking(config, tmp_path, capsys)

    assert reuse == [True]


@pytest.mark.parametrize(
    "defer, message",
    [
        pytest.param(True, DSN_VARIABLE, id="no-identity-database"),
        pytest.param(False, "defer_unresolved_matches", id="deferral-off"),
    ],
)
def test_the_marking_command_refuses_to_run_without_deferral_and_the_identity_database(
    tmp_path, monkeypatch, capsys, defer, message
):
    monkeypatch.delenv(DSN_VARIABLE, raising=False)
    build_silver_history(_Lake(tmp_path), _three_map_match_and_a_clean_match())
    config = _write_config(tmp_path, defer=defer)

    exit_code = held_match_marking.main(
        _marking_arguments(config, tmp_path, "--apply"), environ=fake_lake_environment()
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert message in captured.err
    assert held_match_marking.MARKING_OUTPUT_PREFIX not in captured.out
    assert not DeltaTable.is_deltatable(str(tmp_path / "silver" / "dq_rejected_maps"))
