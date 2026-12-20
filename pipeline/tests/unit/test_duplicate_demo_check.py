"""The bronze landing check: a demo whose kill sequence another map key already holds is not landed, unless
its clans carry more of its HLTV team names than every map key holding it (then it lands over them).

Landed bronze and incoming demos are small real parquet files / local Delta tables. A "game" is a number that
fixes the ticks and victims of its kills, so two demos of one game have the same kill sequence. Every match of
the builder is "Alpha vs Bravo" in HLTV; the clans of a demo decide how many of the two names it carries.
"""

import importlib
import importlib.util
import sys
import types
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

PIPELINE_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PIPELINE_ROOT))
sys.path.insert(0, str(PIPELINE_ROOT.parent / "common" / "src"))

from cs_data_pipeline.utils.duplicate_demo_check import (  # noqa: E402
    open_landed_kills,
    refuse_duplicate_results,
)


@pytest.fixture
def deltalake():
    """The installed package, which ``conftest.py`` loads once for the whole run."""
    return importlib.import_module("deltalake")


def kill_rows(match_id, map_partition, game, *, clans=("Alpha", "Bravo"), kills=30, ingest_date="2026-03-01",
              killer_offset=0, match_date="2026-03-01"):
    """Bronze kill rows of one demo of the match "Alpha vs Bravo" filed under (match_id, map_partition)."""
    return [
        {
            "match_id": match_id,
            "map_partition": map_partition,
            "ingest_date": ingest_date,
            "match_date": match_date,
            "round_num": 1 + index // 7,
            "tick": 1000 * game + 64 * index,
            "victim_steam_id": 76561198000000000 + 100 * game + index % 10,
            "killer_steam_id": 76561198000000500 + index % 5 + killer_offset,
            "killer_clan_name": clans[index % 2],
            "victim_clan_name": clans[(index + 1) % 2],
            "team1_name": "Alpha",
            "team2_name": "Bravo",
        }
        for index in range(kills)
    ]


def landed_dataset(tmp_path, *demos):
    path = tmp_path / "landed.parquet"
    pq.write_table(pa.Table.from_pylist([row for demo in demos for row in demo]), path)
    return ds.dataset(path, format="parquet")


def processed(tmp_path, rows, name="demo"):
    """A successful per-demo processing result whose kill events are ``rows``."""
    directory = tmp_path / name
    directory.mkdir()
    path = directory / "kill_events.parquet"
    pq.write_table(pa.Table.from_pylist(rows), path)
    return {
        "success": True,
        "match_id": rows[0]["match_id"],
        "dem_file_key": f"{name}.dem",
        "local_parquet_dir": str(directory),
        "parquet_files": [str(path)],
        "error_message": None,
    }


def refused(results):
    return [result["dem_file_key"] for result in results if not result["success"]]


# Clans that carry 2, 1 or 0 of the builder's HLTV team names "Alpha" and "Bravo".
OWN_CLANS = ("Alpha", "Bravo")
ONE_TEAM_CLANS = ("Alpha", "Yankee")
FOREIGN_CLANS = ("Xray", "Yankee")


def test_demo_of_a_game_landed_under_another_map_key_is_refused(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 2, game=1))
    results = [
        processed(tmp_path, kill_rows(101, 2, game=1), "copy"),
        processed(tmp_path, kill_rows(101, 1, game=2), "other"),
    ]

    checked = refuse_duplicate_results(results, landed).results

    assert refused(checked) == ["copy.dem"]
    assert "match 101 map 2 has the same kill sequence as match 100 map 2" in checked[0]["error_message"]
    assert checked[1] == results[1]


def test_demo_of_a_game_landed_under_another_partition_of_the_match_is_refused(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1))

    checked = refuse_duplicate_results([processed(tmp_path, kill_rows(100, 3, game=1))], landed).results

    assert refused(checked) == ["demo.dem"]


@pytest.mark.parametrize(
    "incoming_partition, landed_partition",
    [pytest.param(2, 2, id="same_key"), pytest.param(0, 1, id="partition_0_is_map_1")],
)
def test_reprocessing_the_same_map_key_is_landed(tmp_path, incoming_partition, landed_partition):
    landed = landed_dataset(tmp_path, kill_rows(100, landed_partition, game=1, ingest_date="2026-02-01"))
    results = [processed(tmp_path, kill_rows(100, incoming_partition, game=1))]

    assert refuse_duplicate_results(results, landed).results == results


def test_reprocessing_a_map_key_is_landed_although_another_key_holds_the_game_too(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1), kill_rows(200, 1, game=1))
    results = [processed(tmp_path, kill_rows(200, 1, game=1))]

    assert refuse_duplicate_results(results, landed).results == results


def test_a_map_key_that_held_another_game_does_not_take_a_landed_one(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1), kill_rows(200, 1, game=2))

    checked = refuse_duplicate_results([processed(tmp_path, kill_rows(200, 1, game=1))], landed).results

    assert refused(checked) == ["demo.dem"]


def test_either_ingest_copy_of_a_landed_map_counts(tmp_path):
    landed = landed_dataset(
        tmp_path,
        kill_rows(100, 1, game=1, ingest_date="2026-02-01"),
        kill_rows(100, 1, game=2, ingest_date="2026-02-09"),
    )

    checked = refuse_duplicate_results([processed(tmp_path, kill_rows(300, 1, game=1))], landed).results

    assert refused(checked) == ["demo.dem"]


def test_rounded_killer_ids_do_not_hide_the_same_game(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1, killer_offset=16))

    checked = refuse_duplicate_results([processed(tmp_path, kill_rows(300, 1, game=1))], landed).results

    assert refused(checked) == ["demo.dem"]


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(lambda rows: rows[:-1], id="one_kill_less"),
        pytest.param(lambda rows: [{**rows[0], "tick": rows[0]["tick"] + 1}, *rows[1:]], id="first_tick_differs"),
        pytest.param(lambda rows: [*rows[:-1], {**rows[-1], "tick": rows[-1]["tick"] + 1}], id="last_tick_differs"),
        pytest.param(
            lambda rows: [*rows[:-1], {**rows[-1], "victim_steam_id": rows[-1]["victim_steam_id"] + 50}],
            id="one_victim_differs",
        ),
    ],
)
def test_a_different_kill_sequence_is_landed(tmp_path, change):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1))
    results = [processed(tmp_path, change(kill_rows(300, 1, game=1)))]

    assert refuse_duplicate_results(results, landed).results == results


@pytest.mark.parametrize("kills, is_refused", [(19, False), (20, True)])
def test_too_few_kills_identify_no_game(tmp_path, kills, is_refused):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1, kills=kills))

    results = [processed(tmp_path, kill_rows(300, 1, game=1, kills=kills))]

    checked = refuse_duplicate_results(results, landed).results

    assert refused(checked) == (["demo.dem"] if is_refused else [])


# --- Landing over a landed holder with fewer team names ----------------------


@pytest.mark.parametrize(
    "incoming_clans, holder_clans, lands",
    [
        pytest.param(OWN_CLANS, [FOREIGN_CLANS], True, id="2_vs_0_lands"),
        pytest.param(ONE_TEAM_CLANS, [FOREIGN_CLANS], True, id="1_vs_0_lands"),
        pytest.param(ONE_TEAM_CLANS, [ONE_TEAM_CLANS], False, id="1_vs_1_refused"),
        pytest.param(OWN_CLANS, [OWN_CLANS], False, id="2_vs_2_refused"),
        pytest.param(FOREIGN_CLANS, [OWN_CLANS], False, id="0_vs_2_refused"),
        pytest.param(OWN_CLANS, [FOREIGN_CLANS, OWN_CLANS], False, id="2_vs_0_and_2_refused"),
    ],
)
def test_a_demo_lands_over_holders_only_with_more_team_names_than_every_one(
    tmp_path, incoming_clans, holder_clans, lands
):
    landed = landed_dataset(
        tmp_path, *(kill_rows(100 + index, 2, game=1, clans=clans) for index, clans in enumerate(holder_clans))
    )
    results = [processed(tmp_path, kill_rows(300, 2, game=1, clans=incoming_clans))]

    check = refuse_duplicate_results(results, landed)

    assert refused(check.results) == ([] if lands else ["demo.dem"])
    assert len(check.landed_over) == (1 if lands else 0)


def test_the_landed_over_note_names_both_keys_both_counts_and_the_holders_match_date(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 2, game=1, clans=FOREIGN_CLANS, match_date="2026-02-20"))
    results = [processed(tmp_path, kill_rows(300, 1, game=1, match_date="2026-03-05"))]

    check = refuse_duplicate_results(results, landed)

    assert check.results == results
    [note] = check.landed_over.values()
    assert "match 300 map 1" in note and "2 of 2 team names" in note
    assert "match 100 map 2" in note and "0 of 2 team names" in note
    assert "match_date 2026-02-20" in note


def test_of_one_game_twice_in_a_batch_over_a_foreign_holder_only_the_demo_with_more_team_names_lands(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1, clans=FOREIGN_CLANS))
    results = [
        processed(tmp_path, kill_rows(300, 1, game=1, clans=ONE_TEAM_CLANS), "partial"),
        processed(tmp_path, kill_rows(400, 1, game=1, clans=OWN_CLANS), "own"),
    ]

    check = refuse_duplicate_results(results, landed)

    assert refused(check.results) == ["partial.dem"]
    assert "match 400 map 1 of the same batch" in check.results[0]["error_message"]
    [note] = check.landed_over.values()
    assert "match 400 map 1" in note and "match 100 map 1" in note


def test_a_refused_demo_and_a_clean_batch_land_over_nothing(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1))
    results = [
        processed(tmp_path, kill_rows(300, 1, game=1), "copy"),
        processed(tmp_path, kill_rows(300, 2, game=2), "other"),
        processed(tmp_path, kill_rows(100, 1, game=1), "reprocessed"),
    ]

    assert refuse_duplicate_results(results, landed).landed_over == {}


def test_of_one_game_twice_in_a_batch_the_demo_without_the_team_names_is_refused(tmp_path):
    results = [
        processed(tmp_path, kill_rows(300, 1, game=1, clans=("Alpha", "Bravo")), "own"),
        processed(
            tmp_path,
            [{**row, "team1_name": "Gamma", "team2_name": "Delta"} for row in kill_rows(200, 1, game=1)],
            "foreign",
        ),
    ]

    checked = refuse_duplicate_results(results, None).results

    assert refused(checked) == ["foreign.dem"]
    assert "match 300 map 1 of the same batch" in checked[1]["error_message"]


def test_one_game_twice_in_a_batch_with_equal_team_names_is_left_to_silver(tmp_path):
    results = [
        processed(tmp_path, kill_rows(100, 1, game=1), "first"),
        processed(tmp_path, kill_rows(100, 2, game=1), "second"),
    ]

    assert refuse_duplicate_results(results, None).results == results


def test_a_failed_result_passes_through_unchecked(tmp_path):
    landed = landed_dataset(tmp_path, kill_rows(100, 1, game=1))
    result = {**processed(tmp_path, kill_rows(300, 1, game=1)), "success": False, "error_message": "parse failed"}

    assert refuse_duplicate_results([result], landed).results == [result]


# --- The landed Delta table --------------------------------------------------


def test_a_table_nothing_was_landed_in_is_no_dataset(tmp_path, deltalake):
    assert open_landed_kills(str(tmp_path / "kill_events"), {}) is None


def test_the_landed_delta_table_is_searched(tmp_path, deltalake):
    uri = str(tmp_path / "kill_events")
    deltalake.write_deltalake(uri, pa.Table.from_pylist(kill_rows(100, 1, game=1)), partition_by=["match_date"])

    checked = refuse_duplicate_results(
        [processed(tmp_path, kill_rows(300, 1, game=1))], open_landed_kills(uri, {})
    ).results

    assert refused(checked) == ["demo.dem"]


class RecordedReads:
    """The landed dataset, noting for each read which matches the files it cannot skip hold."""

    def __init__(self, dataset):
        self.dataset = dataset
        self.matches_in_opened_files = []

    def to_table(self, *, columns, filter, **options):
        opened = [fragment.to_table(columns=["match_id"]) for fragment in self.dataset.get_fragments(filter=filter)]
        self.matches_in_opened_files.append({match for table in opened for match in table["match_id"].to_pylist()})
        return self.dataset.to_table(columns=columns, filter=filter, **options)


def test_candidate_matches_are_read_only_from_files_that_can_hold_them(tmp_path, deltalake):
    # Four files, each with the matches n and n + 50: its min/max rule out the ids of every other file.
    uri = str(tmp_path / "kill_events")
    for first in (100, 200, 300, 400):
        rows = kill_rows(first, 1, game=first) + kill_rows(first + 50, 1, game=first + 50)
        deltalake.write_deltalake(uri, pa.Table.from_pylist(rows), mode="append")
    landed = RecordedReads(open_landed_kills(uri, {}))
    results = [
        processed(tmp_path, kill_rows(901, 1, game=100), "copy_of_100"),
        processed(tmp_path, kill_rows(350, 1, game=350), "reprocessed_350"),
    ]

    checked = refuse_duplicate_results(results, landed).results

    assert refused(checked) == ["copy_of_100.dem"]
    # The second read fetches the candidates' rows (the first one searches every file for their first kills).
    assert landed.matches_in_opened_files[1] == {100, 150, 300, 350}


@pytest.mark.parametrize("matches", [1, 60])
def test_every_candidate_match_of_a_batch_is_compared(tmp_path, matches):
    # A reprocessing batch makes every one of its matches a candidate; the last demo is a copy of one of them.
    ids = range(100, 100 + matches)
    landed = landed_dataset(tmp_path, *(kill_rows(match, 1, game=match) for match in ids))
    results = [processed(tmp_path, kill_rows(match, 1, game=match), f"own_{match}") for match in ids]
    results.append(processed(tmp_path, kill_rows(901, 1, game=ids[-1]), "copy"))

    checked = refuse_duplicate_results(results, landed).results

    assert refused(checked) == ["copy.dem"]


# --- Split quarantine promotion (scripts/merge_split_quarantine_to_bronze.py) --


def _merge_script(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "merge_script_duplicate_check", PIPELINE_ROOT / "scripts" / "merge_split_quarantine_to_bronze.py"
    )
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    monkeypatch.setattr(
        module.MergeConfig, "delta_uri", lambda self, prefix, table: str(tmp_path / prefix / table)
    )
    return module


def _promote(tmp_path, monkeypatch, deltalake, quarantined, *, dry_run=False, landed=None):
    module = _merge_script(tmp_path, monkeypatch)
    landed = kill_rows(100, 1, game=1) if landed is None else landed
    for prefix, rows in (("bronze", landed), ("quarantine", quarantined)):
        deltalake.write_deltalake(
            str(tmp_path / prefix / "kill_events"), pa.Table.from_pylist(rows), partition_by=["match_date"]
        )
    config = module.MergeConfig(
        bucket="unused",
        bronze_prefix="bronze",
        quarantine_prefix="quarantine",
        slices=[(quarantined[0]["match_id"], quarantined[0]["map_partition"])],
        tables=["kill_events"],
        dry_run=dry_run,
        audit_table=None,
    )
    outcome = module.run_merge(config)
    production = deltalake.DeltaTable(str(tmp_path / "bronze" / "kill_events")).to_pyarrow_table()
    return outcome, sorted(set(production.column("match_id").to_pylist()))


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_quarantine_slice_of_a_landed_game_is_not_promoted(tmp_path, monkeypatch, deltalake, dry_run):
    outcome, landed_matches = _promote(
        tmp_path, monkeypatch, deltalake, kill_rows(300, 1, game=1), dry_run=dry_run
    )

    assert [entry["slice"] for entry in outcome["refused"]] == [[300, 1]]
    assert "same kill sequence as match 100 map 1" in outcome["refused"][0]["reason"]
    assert outcome["slices"] == []
    assert landed_matches == [100]


@pytest.mark.parametrize(
    "quarantined",
    [
        pytest.param(kill_rows(300, 1, game=2), id="another_game"),
        pytest.param(kill_rows(100, 1, game=1), id="same_map_key"),
    ],
)
def test_other_quarantine_slices_are_promoted(tmp_path, monkeypatch, deltalake, quarantined):
    outcome, landed_matches = _promote(tmp_path, monkeypatch, deltalake, quarantined)

    assert outcome["refused"] == []
    assert outcome["landed_over"] == []
    assert quarantined[0]["match_id"] in landed_matches


def test_a_quarantine_slice_of_a_game_landed_as_a_foreign_copy_is_promoted_over_it(tmp_path, monkeypatch, deltalake):
    foreign_copy = kill_rows(100, 1, game=1, clans=FOREIGN_CLANS)

    outcome, landed_matches = _promote(tmp_path, monkeypatch, deltalake, kill_rows(300, 1, game=1), landed=foreign_copy)

    assert outcome["refused"] == []
    [note] = outcome["landed_over"]
    assert "match 300 map 1" in note and "match 100 map 1" in note
    assert landed_matches == [100, 300]


# --- The DAG task shared by the two demo DAGs --------------------------------


def _upload_tasks_module(monkeypatch, landed, opened, slack=None):
    """``tasks.parquet_conversion_tasks`` without Airflow; the check opens ``landed`` and records the URI.

    Every Slack message the tasks send is appended to ``slack``.
    """
    airflow = types.ModuleType("airflow")
    decorators = types.ModuleType("airflow.decorators")
    decorators.task = lambda function=None, **_: function if function is not None else (lambda fn: fn)
    exceptions = types.ModuleType("airflow.exceptions")
    exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    models = types.ModuleType("airflow.models")
    variable = types.ModuleType("airflow.models.variable")
    variable.Variable = object
    for module in (airflow, decorators, exceptions, models, variable):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.syspath_prepend(str(PIPELINE_ROOT / "dags"))
    for name in ("tasks.parquet_conversion_tasks", "tasks.demo_batch_context"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    for name, value in {
        "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
        "OVH_S3_ACCESS_KEY_ID": "fake-access-key-id",
        "OVH_S3_SECRET_ACCESS_KEY": "fake-secret-access-key",
        "OVH_S3_BUCKET": "lake",
        "OVH_S3_REGION": "waw",
    }.items():
        monkeypatch.setenv(name, value)
    check = importlib.import_module("cs_data_pipeline.utils.duplicate_demo_check")

    def open_dataset(table_uri, storage_options):
        opened.append(table_uri)
        return landed

    monkeypatch.setattr(check, "open_landed_kills", open_dataset)
    slack_alerts = importlib.import_module("tasks.shared.slack_alerts")
    monkeypatch.setattr(slack_alerts, "send_slack_message", (slack if slack is not None else []).append)
    return importlib.import_module("tasks.parquet_conversion_tasks"), exceptions.AirflowFailException


def test_task_fails_a_refused_map_of_a_batch_and_keeps_the_others(tmp_path, monkeypatch):
    opened = []
    tasks, _ = _upload_tasks_module(monkeypatch, landed_dataset(tmp_path, kill_rows(100, 1, game=1)), opened)
    results = [
        processed(tmp_path, kill_rows(300, 1, game=1), "copy"),
        processed(tmp_path, kill_rows(300, 2, game=2), "other"),
    ]

    checked = tasks.refuse_duplicate_demos(results, output_bucket="bucket", bronze_prefix="bronze")

    assert refused(checked) == ["copy.dem"]
    assert len(checked) == 2
    assert opened == ["s3://bucket/bronze/kill_events"]


def test_task_can_fail_the_run_and_defaults_to_the_production_prefix(tmp_path, monkeypatch):
    opened = []
    tasks, task_failure = _upload_tasks_module(
        monkeypatch, landed_dataset(tmp_path, kill_rows(100, 1, game=1)), opened
    )
    monkeypatch.setenv("S3_BUCKET_BRONZE", "bucket")
    monkeypatch.setenv("S3_BRONZE_PREFIX", "bronze")

    with pytest.raises(task_failure, match="same kill sequence as match 100 map 1"):
        tasks.refuse_duplicate_demos(processed(tmp_path, kill_rows(300, 1, game=1)), fail_on_refusal=True)

    assert opened == ["s3://bucket/bronze/kill_events"]


def test_task_returns_one_result_for_one_result(tmp_path, monkeypatch):
    tasks, _ = _upload_tasks_module(monkeypatch, None, [])
    result = processed(tmp_path, kill_rows(300, 1, game=1))

    assert tasks.refuse_duplicate_demos(result, bronze_prefix="bronze", fail_on_refusal=True) == result


class _TaskInstance:
    """One task of a DAG run: what it pushes under its id, a later task of the run pulls."""

    def __init__(self, task_id, run_xcoms):
        self.task_id = task_id
        self.run_xcoms = run_xcoms

    def xcom_push(self, key, value):
        self.run_xcoms[(self.task_id, key)] = value

    def xcom_pull(self, task_ids=None, key="return_value", **_):
        return self.run_xcoms.get((task_ids, key))


def _upload(tasks, tmp_path, monkeypatch, run_xcoms, match_ids, *, writable=True):
    """Run the bronze upload of the run's merged kill events of ``match_ids``; Delta writes go nowhere.

    A merged table without ``map_name`` breaks the bronze schema contract, so the upload fails before writing.
    """
    delta = types.ModuleType("deltalake")
    delta.write_deltalake = lambda *args, **kwargs: None
    delta.PostCommitHookProperties = lambda **kwargs: None

    def first_write(*args, **kwargs):
        raise FileNotFoundError("_delta_log not found: no such file or directory")

    delta.DeltaTable = first_write
    monkeypatch.setitem(sys.modules, "deltalake", delta)
    directory = tmp_path / "merged"
    directory.mkdir()
    columns = {
        "event_id": [f"event-{match_id}" for match_id in match_ids],
        "match_date": ["2026-03-01"] * len(match_ids),
        "map_name": ["dust2"] * len(match_ids),
        "match_id": list(match_ids),
        "map_partition": [1] * len(match_ids),
    }
    if not writable:
        del columns["map_name"]
    pq.write_table(pa.table(columns), directory / "kill_events.parquet")
    result = tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(directory),
            "match_id": match_ids[0],
            "resolved_match_date": "2026-03-01",
            "run_match_ids": list(match_ids),
        },
        output_bucket="bucket",
        bronze_prefix="bronze",
        ti=_TaskInstance("upload_parquet_to_minio", run_xcoms),
    )
    return result if isinstance(result, list) else [result]


def _check(tasks, results, run_xcoms):
    """The landing check run as the DAGs run it, under the task id the upload pulls from."""
    from tasks.landing_check_contract import LANDING_CHECK_TASK_ID

    return tasks.refuse_duplicate_demos(
        results, output_bucket="bucket", bronze_prefix="bronze", ti=_TaskInstance(LANDING_CHECK_TASK_ID, run_xcoms)
    )


def _two_demos_landing_over_foreign_copies(tmp_path):
    landed = landed_dataset(
        tmp_path,
        kill_rows(100, 1, game=1, clans=FOREIGN_CLANS, match_date="2026-02-20"),
        kill_rows(200, 2, game=2, clans=FOREIGN_CLANS, match_date="2026-02-21"),
    )
    results = [
        processed(tmp_path, kill_rows(300, 1, game=1), "first"),
        processed(tmp_path, kill_rows(400, 2, game=2), "second"),
        processed(tmp_path, kill_rows(500, 1, game=3), "unrelated"),
    ]
    return landed, results


def test_every_landing_over_of_a_run_is_alerted_in_one_message_once_the_upload_wrote_it(tmp_path, monkeypatch):
    slack = []
    landed, results = _two_demos_landing_over_foreign_copies(tmp_path)
    tasks, _ = _upload_tasks_module(monkeypatch, landed, [], slack)
    run_xcoms = {}

    checked = _check(tasks, results, run_xcoms)

    assert refused(checked) == []
    assert slack == []

    uploaded = _upload(tasks, tmp_path, monkeypatch, run_xcoms, [300, 400, 500])

    assert all(result["success"] for result in uploaded)
    [message] = slack
    for text in ("match 300 map 1", "match 100 map 1", "2026-02-20", "match 400 map 2", "match 200 map 2",
                 "2026-02-21", "s3://bucket/bronze/"):
        assert text in message


def test_a_failed_upload_alerts_no_landing_over(tmp_path, monkeypatch):
    slack = []
    landed, results = _two_demos_landing_over_foreign_copies(tmp_path)
    tasks, _ = _upload_tasks_module(monkeypatch, landed, [], slack)
    run_xcoms = {}
    _check(tasks, results, run_xcoms)

    uploaded = _upload(tasks, tmp_path, monkeypatch, run_xcoms, [300, 400, 500], writable=False)

    assert not any(result["success"] for result in uploaded)
    assert slack == []


def test_an_upload_alerts_only_the_landings_over_of_the_matches_it_wrote(tmp_path, monkeypatch):
    slack = []
    landed, results = _two_demos_landing_over_foreign_copies(tmp_path)
    tasks, _ = _upload_tasks_module(monkeypatch, landed, [], slack)
    run_xcoms = {}
    _check(tasks, results, run_xcoms)

    _upload(tasks, tmp_path, monkeypatch, run_xcoms, [300])

    [message] = slack
    assert "match 300 map 1" in message
    assert "match 400 map 2" not in message


@pytest.mark.parametrize(
    "landed_rows, incoming_rows",
    [
        pytest.param(kill_rows(100, 1, game=1), kill_rows(300, 1, game=1), id="refused"),
        pytest.param(kill_rows(100, 1, game=1), kill_rows(100, 1, game=1), id="reprocessed"),
        pytest.param(kill_rows(100, 1, game=1), kill_rows(300, 1, game=2), id="another_game"),
        pytest.param(None, kill_rows(300, 1, game=1), id="nothing_landed"),
    ],
)
def test_a_run_without_a_landing_over_sends_no_slack_message(tmp_path, monkeypatch, landed_rows, incoming_rows):
    slack = []
    landed = None if landed_rows is None else landed_dataset(tmp_path, landed_rows)
    tasks, _ = _upload_tasks_module(monkeypatch, landed, [], slack)
    run_xcoms = {}
    _check(tasks, [processed(tmp_path, incoming_rows)], run_xcoms)

    uploaded = _upload(tasks, tmp_path, monkeypatch, run_xcoms, [incoming_rows[0]["match_id"]])

    assert all(result["success"] for result in uploaded)
    assert slack == []


def test_bronze_target_takes_the_bucket_from_the_environment(tmp_path, monkeypatch):
    tasks, _ = _upload_tasks_module(monkeypatch, landed_dataset(tmp_path, kill_rows(100, 1, game=1)), [])
    monkeypatch.setenv("S3_BUCKET_BRONZE", "configured-bronze")

    assert tasks._resolve_bronze_target(None, "bronze") == ("configured-bronze", "bronze")
    assert tasks._resolve_bronze_target("given-bucket", "bronze") == ("given-bucket", "bronze")


@pytest.mark.parametrize("value", [None, "", " "])
def test_bronze_target_without_a_bucket_fails_naming_the_variable(tmp_path, monkeypatch, value):
    tasks, _ = _upload_tasks_module(monkeypatch, landed_dataset(tmp_path, kill_rows(100, 1, game=1)), [])
    if value is None:
        monkeypatch.delenv("S3_BUCKET_BRONZE", raising=False)
    else:
        monkeypatch.setenv("S3_BUCKET_BRONZE", value)

    with pytest.raises(ValueError, match="S3_BUCKET_BRONZE"):
        tasks._resolve_bronze_target(None, "bronze")
