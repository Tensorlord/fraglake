"""One silver run builds the SteamID authority table, then the entities that read it.

Expected outcomes come from the window-run contract: the authority source entity
(``economy_events``) is built from the bronze authority; every other entity of the same run
repairs steam ids from the silver ``economy_events`` table that this run wrote, never from an
older one; identity setup and ``match_metadata`` run once per run.

Runs of other date windows may run at the same time and write the same tables. A writer looks
whether its table exists before it computes what to write, so another run can create the table in
between: a window run replaces the dates of its own window only, and the rows of both runs are
there afterwards. Local Delta tables stand in for the lake.
"""

from __future__ import annotations

import contextlib
from datetime import date
from pathlib import Path

import deltalake
import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from fake_lake_settings import fake_lake_settings

from silver.pipeline import duckdb_runner as runner
from silver.pipeline import local_runner
from silver.pipeline.delta_snapshots import run_with_open_tables, table_exists, table_for_read
from silver.pipeline.delta_snapshots import write_deltalake as write_run_table
from silver.pipeline.duckdb_runner import _resolve_entity_run_order, run_pipeline_duckdb

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"
DAY = date(2026, 4, 11)
ENTITIES = ["economy_events", "kill_events", "damage_events", "dq_rejected_maps"]


class Recorder:
    """Stands in for the entity pipelines: records construction and run order, touches no lake."""

    def __init__(self):
        self.events = []
        self.layers = {}
        self.identity_inits = 0
        self.hooks = {}
        self.failing = set()

    def pipeline_class(self, name):
        recorder = self

        class RecordingPipeline:
            output_table_names = [name]

            @staticmethod
            def bronze_source_entities(entity_name):
                return []

            def __init__(self, **kwargs):
                recorder.layers[name] = kwargs["steam_id_authority_layer"]

            def _normalize_path(self, path):
                return path.rstrip("/")

            def _get_storage_options(self):
                return {}

            def run(self, write_output, output_path):
                recorder.events.append(name)
                if name in recorder.failing:
                    raise RuntimeError(f"{name} failed")
                hook = recorder.hooks.get(name)
                if hook:
                    hook(output_path)
                return pa.table({"x": [1]})

            def get_statistics(self):
                return {}

        return RecordingPipeline

    def install(self, monkeypatch):
        def initialize_identity(**kwargs):
            self.identity_inits += 1
            return {"skipped": True}

        monkeypatch.setattr(runner, "create_duckdb_connection", lambda *a, **k: duckdb.connect(":memory:"))
        monkeypatch.setattr(runner, "initialize_duckdb_identity_resolution", initialize_identity)
        monkeypatch.setattr(runner, "_require_run_registries", lambda **kwargs: None)
        monkeypatch.setattr(
            runner,
            "DUCKDB_PIPELINE_REGISTRY",
            {name: self.pipeline_class(name) for name in ["match_metadata", *ENTITIES]},
        )


@pytest.fixture
def recorder(monkeypatch):
    recorder = Recorder()
    recorder.install(monkeypatch)
    return recorder


def run_window(tmp_path, entities=None, **kwargs):
    return run_pipeline_duckdb(
        config_path=str(PIPELINE_DIR / "config_local.yaml"),
        settings=fake_lake_settings(),
        entity_names=list(entities or ENTITIES),
        write_output=True,
        output_path=(tmp_path / "silver").as_posix(),
        match_date_from=DAY.isoformat(),
        match_date_to=DAY.isoformat(),
        steam_id_authority_source="economy_events",
        steam_id_authority_layer="silver",
        steam_id_authority_layer_by_entity={"economy_events": "bronze"},
        **kwargs,
    )


def test_each_entity_gets_its_own_authority_layer(recorder, tmp_path):
    results = run_window(tmp_path)

    assert {r["status"] for r in results.values()} == {"success"}
    assert recorder.layers == {
        "match_metadata": "silver",
        "economy_events": "bronze",
        "kill_events": "silver",
        "damage_events": "silver",
        "dq_rejected_maps": "silver",
    }


def test_economy_events_is_built_before_the_entities_that_read_it(recorder, tmp_path):
    # The requested order puts the authority source after its readers.
    run_window(tmp_path, entities=["kill_events", "damage_events", "economy_events", "dq_rejected_maps"])

    assert recorder.events == [
        "match_metadata",
        "economy_events",
        "kill_events",
        "damage_events",
        "dq_rejected_maps",
    ]


def test_identity_setup_and_match_metadata_run_once(recorder, tmp_path):
    run_window(tmp_path)

    assert recorder.identity_inits == 1
    assert recorder.events.count("match_metadata") == 1


def test_without_a_layer_override_the_requested_order_stays(recorder, tmp_path):
    run_pipeline_duckdb(
        config_path=str(PIPELINE_DIR / "config_local.yaml"),
        settings=fake_lake_settings(),
        entity_names=["kill_events", "economy_events"],
        write_output=True,
        output_path=(tmp_path / "silver").as_posix(),
        match_date_from=DAY.isoformat(),
        match_date_to=DAY.isoformat(),
        steam_id_authority_source="economy_events",
        steam_id_authority_layer="silver",
    )

    assert recorder.events == ["match_metadata", "kill_events", "economy_events"]
    assert set(recorder.layers.values()) == {"silver"}


def test_a_failed_authority_build_stops_the_entities_that_read_it(recorder, tmp_path):
    recorder.failing = {"economy_events"}

    results = run_window(tmp_path)

    assert results["match_metadata"]["status"] == "success"
    assert results["economy_events"]["status"] == "failed"
    assert [results[name]["status"] for name in ("kill_events", "damage_events", "dq_rejected_maps")] == [
        "skipped"
    ] * 3
    assert recorder.events == ["match_metadata", "economy_events"]


def test_a_failure_elsewhere_does_not_stop_the_other_entities(recorder, tmp_path):
    recorder.failing = {"kill_events"}

    results = run_window(tmp_path)

    assert results["kill_events"]["status"] == "failed"
    assert results["damage_events"]["status"] == "success"
    assert results["dq_rejected_maps"]["status"] == "success"


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"economy_event": "bronze"}, "unknown entity"),
        ({"economy_events": "gold"}, "Unsupported"),
    ],
)
def test_an_unknown_entity_or_layer_is_rejected_before_anything_runs(recorder, tmp_path, overrides, message):
    with pytest.raises(ValueError, match=message):
        run_pipeline_duckdb(
            config_path=str(PIPELINE_DIR / "config_local.yaml"),
            settings=fake_lake_settings(),
            entity_names=ENTITIES,
            write_output=True,
            output_path=(tmp_path / "silver").as_posix(),
            match_date_from=DAY.isoformat(),
            match_date_to=DAY.isoformat(),
            steam_id_authority_source="economy_events",
            steam_id_authority_layer="silver",
            steam_id_authority_layer_by_entity=overrides,
        )

    assert recorder.events == []
    assert recorder.identity_inits == 0


def test_the_kill_table_is_opened_before_its_copy_only_for_a_run_of_the_rejected_maps(
    recorder, tmp_path, monkeypatch
):
    asked = []

    @contextlib.contextmanager
    def window_sources(connection, **options):
        asked.append(options)
        yield None

    monkeypatch.setattr(runner, "open_window_sources", window_sources)

    run_window(tmp_path)
    run_window(tmp_path, entities=["economy_events", "kill_events"])

    with_rejected_maps, without = (list(options["snapshot_paths"]) for options in asked)
    assert [path.rstrip("/").rsplit("/", 1)[-1] for path in with_rejected_maps] == ["kill_events"]
    assert set(with_rejected_maps) <= set(asked[0]["paths"])
    assert without == []


# ---------------------------------------------------------------------------
# The entities read the economy table written in this run, not an older one.
# ---------------------------------------------------------------------------


def economy_rows(marker):
    return pa.table({"match_date": [DAY], "marker": [marker]})


def write_economy(output_path):
    write_run_table(
        f"{output_path}/economy_events",
        economy_rows("this run"),
        mode="overwrite",
    )


def read_economy_markers(seen):
    def hook(output_path):
        seen.append(table_for_read(f"{output_path}/economy_events").to_pyarrow_table().column("marker").to_pylist())

    return hook


@pytest.mark.parametrize("table_exists_before_run", [True, False])
def test_entities_read_the_economy_table_written_by_the_same_run(recorder, tmp_path, table_exists_before_run):
    if table_exists_before_run:
        write_deltalake(
            (tmp_path / "silver" / "economy_events").as_posix(),
            economy_rows("older run"),
        )
    seen = []
    recorder.hooks = {"economy_events": write_economy, "kill_events": read_economy_markers(seen)}

    results = run_window(tmp_path)

    assert {r["status"] for r in results.values()} == {"success"}
    assert seen == [["this run"]]
    assert DeltaTable((tmp_path / "silver" / "economy_events").as_posix()).to_pyarrow_table().num_rows == 1


# ---------------------------------------------------------------------------
# The ordering contract on its own
# ---------------------------------------------------------------------------


def test_authority_producer_goes_right_behind_match_metadata():
    entities = ["match_metadata", "kill_events", "economy_events", "dq_rejected_maps"]

    resolved = _resolve_entity_run_order(entities, entities, write_output=True, authority_producer="economy_events")

    assert resolved == ["match_metadata", "economy_events", "kill_events", "dq_rejected_maps"]


def test_authority_producer_goes_first_when_match_metadata_is_not_requested():
    requested = ["kill_events", "economy_events"]

    resolved = _resolve_entity_run_order(
        requested, ["match_metadata", *requested], write_output=False, authority_producer="economy_events"
    )

    assert resolved == ["economy_events", "kill_events"]


def test_no_authority_producer_leaves_the_order_alone():
    entities = ["kill_events", "economy_events", "damage_events"]

    assert _resolve_entity_run_order(entities, entities, write_output=True) == entities


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def test_the_command_line_takes_one_authority_layer_per_entity():
    args = local_runner.build_argument_parser().parse_args(
        [
            "--steam-id-authority-layer",
            "silver",
            "--steam-id-authority-layer-for",
            "economy_events=bronze",
            "--steam-id-authority-layer-for",
            "kill_events=silver",
        ]
    )

    assert dict(args.steam_id_authority_layer_for) == {"economy_events": "bronze", "kill_events": "silver"}


def test_the_command_line_has_no_per_entity_layer_by_default():
    assert local_runner.build_argument_parser().parse_args([]).steam_id_authority_layer_for == []


@pytest.mark.parametrize("value", ["economy_events", "economy_events=gold", "=bronze", "economy_events="])
def test_the_command_line_rejects_a_malformed_entity_layer(value):
    with pytest.raises(SystemExit):
        local_runner.build_argument_parser().parse_args(["--steam-id-authority-layer-for", value])


def test_the_runner_receives_the_per_entity_layers(monkeypatch):
    captured = {}

    class DummyRunner:
        @staticmethod
        def run_pipeline_duckdb(**kwargs):
            captured.update(kwargs)
            return {"economy_events": {"status": "success"}}

    for name, value in {
        "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
        "OVH_S3_ACCESS_KEY_ID": "test-key",
        "OVH_S3_SECRET_ACCESS_KEY": "test-secret",
        "OVH_S3_BUCKET": "example-lake-bucket",
        "OVH_S3_REGION": "test",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(local_runner, "_import_duckdb_runner", lambda: DummyRunner)
    monkeypatch.setattr(
        "sys.argv",
        [
            "local_runner.py",
            "--no-write",
            "--steam-id-authority-layer",
            "silver",
            "--steam-id-authority-layer-for",
            "economy_events=bronze",
        ],
    )

    local_runner.main()

    assert captured["steam_id_authority_layer"] == "silver"
    assert captured["steam_id_authority_layer_by_entity"] == {"economy_events": "bronze"}


# ---------------------------------------------------------------------------
# writes of window runs that run at once
# ---------------------------------------------------------------------------
OTHER_DAY = date(2026, 4, 18)
OWN_WINDOW = (DAY.isoformat(), DAY.isoformat())


def _dated_rows(day: date, *values: int) -> pa.Table:
    return pa.table(
        {"match_date": pa.array([day] * len(values), pa.date32()), "v": pa.array(values, pa.int64())}
    )


def _dated_content(uri: str) -> list:
    table = DeltaTable(uri).to_pyarrow_table()
    return sorted(zip(table.column("match_date").to_pylist(), table.column("v").to_pylist()))


def _other_run_creates(uri: str) -> None:
    deltalake.write_deltalake(uri, _dated_rows(OTHER_DAY, 2), partition_by=["match_date"])


def _write_without_predicate(uri: str, data: pa.Table, **options) -> None:
    """The write of a writer that found no table."""
    write_run_table(uri, data, mode="overwrite", partition_by=["match_date"], **options)


@pytest.mark.parametrize(
    "window",
    [OWN_WINDOW, (DAY.isoformat(), None), (None, DAY.isoformat())],
    ids=["closed", "open-end", "open-start"],
)
def test_a_table_created_by_another_run_meanwhile_keeps_that_runs_dates(tmp_path, window):
    uri = str(tmp_path / "kill_events")
    # An open window reaches the other day on its open side: take a day on the closed side.
    other_day = OTHER_DAY if window[1] is not None else date(2026, 4, 4)
    with run_with_open_tables([uri], match_date_window=window):
        assert not table_exists(uri)
        deltalake.write_deltalake(uri, _dated_rows(other_day, 2), partition_by=["match_date"])
        _write_without_predicate(uri, _dated_rows(DAY, 1), schema_mode="merge")

    assert _dated_content(uri) == sorted([(other_day, 2), (DAY, 1)])


def test_a_window_run_creates_a_missing_table_and_replaces_its_own_dates_again(tmp_path):
    uri = str(tmp_path / "kill_events")
    with run_with_open_tables([uri], match_date_window=OWN_WINDOW):
        _write_without_predicate(uri, _dated_rows(DAY, 1))
        _write_without_predicate(uri, _dated_rows(DAY, 3))

    assert _dated_content(uri) == [(DAY, 3)]


def test_a_write_that_replaces_the_schema_replaces_the_whole_table(tmp_path):
    uri = str(tmp_path / "map_kill_signatures")
    _other_run_creates(uri)
    with run_with_open_tables([uri], match_date_window=OWN_WINDOW):
        _write_without_predicate(uri, _dated_rows(DAY, 1), schema_mode="overwrite")

    assert _dated_content(uri) == [(DAY, 1)]


def test_a_run_without_a_date_window_still_replaces_the_whole_table(tmp_path):
    uri = str(tmp_path / "kill_events")
    _other_run_creates(uri)
    with run_with_open_tables([uri]):
        _write_without_predicate(uri, _dated_rows(DAY, 1))

    assert _dated_content(uri) == [(DAY, 1)]


def test_the_runner_holds_the_writes_of_a_window_run_to_its_window(tmp_path, monkeypatch):
    output = (tmp_path / "silver").as_posix()
    uri = f"{output}/match_metadata"

    class LateWriter:
        """match_metadata that finds no table, and another run creating it before the write."""

        output_table_names = ["match_metadata"]

        @staticmethod
        def bronze_source_entities(entity_name):
            return []

        def __init__(self, **kwargs):
            pass

        def _normalize_path(self, path):
            return path.rstrip("/")

        def _get_storage_options(self):
            return {}

        def run(self, write_output, output_path):
            _other_run_creates(uri)
            _write_without_predicate(uri, _dated_rows(DAY, 1))
            return pa.table({"v": [1]})

        def get_statistics(self):
            return {}

    monkeypatch.setattr(runner, "create_duckdb_connection", lambda *a, **k: duckdb.connect(":memory:"))
    monkeypatch.setattr(runner, "initialize_duckdb_identity_resolution", lambda **kwargs: {"skipped": True})
    monkeypatch.setattr(runner, "DUCKDB_PIPELINE_REGISTRY", {"match_metadata": LateWriter})
    monkeypatch.setattr(runner, "_require_run_registries", lambda **kwargs: None)

    results = runner.run_pipeline_duckdb(
        config_path=str(PIPELINE_DIR / "config_local.yaml"),
        settings=fake_lake_settings(),
        entity_names=["match_metadata"],
        write_output=True,
        output_path=output,
        match_date_from=OWN_WINDOW[0],
        match_date_to=OWN_WINDOW[1],
    )

    assert results["match_metadata"]["status"] == "success"
    assert _dated_content(uri) == sorted([(OTHER_DAY, 2), (DAY, 1)])
