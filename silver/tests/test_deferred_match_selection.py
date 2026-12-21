"""A date selection brings back the matches that no longer have a blocking player.

Expected outcomes are written down from the rules: the date of a deferred match is selected, in both modes, once
no deferred map of it has a blocking ID; a match that is still blocked selects nothing; a date with deferral rows
counts as built on the day they were written, so a date whose matches are all held is not selected again unless
bronze has newer data for it. A blocking ID stops blocking when it is mapped or has a do-not-map entry. The round
trip writes the deferral rows with the real silver rejected-maps pipeline and judges them with the real resolver.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import build_round_events_bronze_table, write_bronze_table
from fake_lake_settings import fake_lake_environment
from silver.pipeline import identity_resolution, window_selection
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
    _Lake,
    _three_map_match_and_a_clean_match,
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


class OverrideRepository:
    """Identity data without any HLTV roster: an id has a player only through an override."""

    def __init__(self, *mapped: int):
        self.overrides = {}
        self.do_not_map = set()
        for steam_id in mapped:
            self.map_player(steam_id)

    def map_player(self, steam_id: int) -> None:
        api = identity_resolution.import_shared_identity_api()
        self.overrides[str(steam_id)] = api.ManualPlayerOverride(str(steam_id), hltv_player_id=steam_id)

    def load_match_contexts(self, keys, map_names=None):
        api = identity_resolution.import_shared_identity_api()
        return {key: api.MatchIdentityContext(key[0], key[1], (), ()) for key in keys}

    def resolve_many(self, requests):
        api = identity_resolution.import_shared_identity_api()
        return {
            key: api.IdentityResolver().resolve(replace(context, player_overrides=self.overrides), players, teams)
            for key, (context, players, teams) in requests.items()
        }

    def declare_not_a_player(self, steam_id: int) -> None:
        self.do_not_map.add(str(steam_id))

    def load_do_not_map_entries(self, steam_ids):
        return {steam_id: object() for steam_id in steam_ids if steam_id in self.do_not_map}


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


def _land_bronze(tmp_path: Path, keys, day: date) -> None:
    template = build_round_events_bronze_table()
    base = template.to_pylist()[0]
    rows = [
        {
            **base,
            "match_id": match_id,
            "map_partition": partition,
            "match_date": day,
            "ingest_date": day,
            "match_datetime": datetime(day.year, day.month, day.day, 10),
        }
        for match_id, partition in keys
    ]
    write_bronze_table(
        tmp_path / "selector_bronze", "round_events", pa.Table.from_pylist(rows, schema=template.schema)
    )


def _stamp_build_time(silver_root: Path, built: datetime) -> None:
    """Give silver match_metadata the build time the selector reads; the purge keeps the column."""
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
