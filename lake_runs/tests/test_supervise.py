"""The in-container supervisor: write targets, one log per window, status, redaction.

The production commands (silver window script, gold driver, replay) are replaced by a stand-in
that dumps its environment, so the test reads exactly what each command would receive.
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

import pytest
import yaml

from lake_runs import status, supervise
from lake_runs.layout import ContainerLayout
from lake_runs.spec import RunSpec
from lake_runs.tests.conftest import REPO_ROOT

ACCESS_KEY = "AKIDEXAMPLEKEY"
SECRET_KEY = "s3cr3t'with-quote/+="
DB_PASSWORD = "p@ss w0rd"
DSN = "postgresql://owner:p%40ss%20w0rd@127.0.0.1:5433/cs_platform?sslmode=disable"

DUMP = (
    "import json, os, sys\n"
    "json.dump({'argv': sys.argv[1:], 'cwd': os.getcwd(), 'env': dict(os.environ)}, sys.stdout)\n"
    "print()\n"
)


def _layout(tmp_path: Path) -> ContainerLayout:
    repo = tmp_path / "opt"
    gold = repo / "gold"
    for directory in (repo / "silver" / "docker", gold / "scripts" / "logs", gold / "target"):
        directory.mkdir(parents=True)
    (gold / "dbt_project.yml").write_text("name: gold_layer\n", encoding="utf-8")
    (gold / "profiles.yml.example").write_text(
        (REPO_ROOT / "gold" / "profiles.yml.example").read_text(encoding="utf-8"), encoding="utf-8"
    )
    replay = repo / "silver" / "groundtruth_replay"
    replay.mkdir()
    (replay / "config.yaml").write_text(
        (REPO_ROOT / "silver" / "groundtruth_replay" / "config.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    return ContainerLayout(
        silver_dir=repo / "silver",
        pipeline_dir=repo / "CS_data_pipeline",
        common_dir=repo / "cs-platform-common",
        gold_dir=gold,
        silver_libraries_dir=repo / "silver-venv",
        run_dir=run_dir,
        work_dir=tmp_path / "work",
        temporary_dir=tmp_path / "tmp",
        baked_extensions_dir=tmp_path / "baked-extensions",
    )


def _spec(kind: str, **overrides) -> RunSpec:
    values = dict(
        run_id="20261129t120000z-test",
        kind=kind,
        release="0123456789ab",
        windows=[("2026-04-11", "2026-04-11")],
        scratch="smoke" if kind in ("silver", "gold") else None,
        write_live=None,
        silver_source=None if kind == "silver" else "live",
        select_mode=None,
        gold_tests=False,
        dbt_threads=3 if kind == "gold" else None,
        duckdb_threads=2,
        duckdb_memory_limit="6GB",
    )
    values.update(overrides)
    return RunSpec(**values)


def _environment(tmp_path: Path, **extra) -> dict:
    environ = {
        "HOME": str(tmp_path / "home"),
        "PATH": "/usr/bin:/bin",
        "OVH_S3_ENDPOINT_URL": "https://s3.invalid",
        "OVH_S3_ACCESS_KEY_ID": ACCESS_KEY,
        "OVH_S3_SECRET_ACCESS_KEY": SECRET_KEY,
        "OVH_S3_BUCKET": "lake-bucket",
        "OVH_S3_REGION": "gra",
        "IDENTITY_RESOLUTION_POSTGRES_DSN": DSN,
        "PLATFORM_PG_PASSWORD": DB_PASSWORD,
    }
    if sys.platform == "win32":
        import os

        environ["SYSTEMROOT"] = os.environ["SYSTEMROOT"]
    environ.update(extra)
    return environ


class Commands:
    """Replaces every command by the environment dump, with a chosen exit code per call."""

    def __init__(self, *exit_codes: int, output: str = "") -> None:
        self.exit_codes = list(exit_codes)
        self.output = output
        self.planned: list[list[str]] = []

    def __call__(self, argv: list[str]) -> list[str]:
        self.planned.append(argv)
        code = self.exit_codes.pop(0) if self.exit_codes else 0
        script = DUMP + f"sys.stdout.write({self.output!r}); sys.exit({code})\n"
        return [sys.executable, "-c", script, *argv]


def _prepare(layout, spec) -> None:
    spec.write(layout.run_dir / "spec.json")
    status.write(layout.run_dir / "status.json", status.initial(spec))


def _run(layout, spec, environ, commands) -> tuple[int, dict]:
    _prepare(layout, spec)
    code = supervise.supervise(layout, environ, command=commands)
    return code, status.read(layout.run_dir / "status.json")


def _dumps(layout, document) -> list[dict]:
    return [
        json.loads((layout.run_dir / step["log"]).read_text(encoding="utf-8").splitlines()[0])
        for step in document["steps"]
        if step["state"] != "not_run"
    ]


def test_scratch_silver_windows_write_only_under_the_scratch_prefix(tmp_path):
    layout = _layout(tmp_path)
    spec = _spec("silver", windows=[("2026-04-11", "2026-04-11"), ("2026-04-12", "2026-04-14")])
    # A stale shell or secret file must not be able to redirect the write.
    environ = _environment(
        tmp_path,
        SILVER_OUTPUT_PREFIX="s3a://lake-bucket/silver",
        SILVER_SELECT_MODE="backfill",
        SILVER_CONFIG_FILE="/etc/other.yaml",
    )
    commands = Commands()

    code, document = _run(layout, spec, environ, commands)

    assert code == 0 and document["state"] == "succeeded"
    assert commands.planned[0] == [
        "bash",
        str(layout.silver_dir / "docker" / "run_silver_window.sh"),
    ]
    first, second = _dumps(layout, document)
    for dump in (first, second):
        env = dump["env"]
        assert env["SILVER_OUTPUT_PREFIX"] == "s3a://lake-bucket/scratch/lake-runs/smoke/silver"
        assert "SILVER_SELECT_MODE" not in env
        assert "SILVER_CONFIG_FILE" not in env
        assert not Path(env["CS_SECRETS_DIR"]).exists()
        assert env["DUCKDB_THREADS"] == "2"
        assert env["DUCKDB_MEMORY_LIMIT"] == "6GB"
        assert env["DUCKDB_TEMP_DIRECTORY"] == str(layout.work_dir / "spill")
        assert env["CS_IDENTITY_PACKAGE_PATH"] == str(layout.pipeline_dir)
    assert (first["env"]["MATCH_DATE_FROM"], first["env"]["MATCH_DATE_TO"]) == (
        "2026-04-11",
        "2026-04-11",
    )
    assert (second["env"]["MATCH_DATE_FROM"], second["env"]["MATCH_DATE_TO"]) == (
        "2026-04-12",
        "2026-04-14",
    )
    assert [step["log"] for step in document["steps"]] == [
        "logs/01_2026-04-11_2026-04-11.log",
        "logs/02_2026-04-12_2026-04-14.log",
    ]
    assert document["write_prefix"] == "scratch/lake-runs/smoke/silver"


def test_live_silver_run_writes_the_live_prefix(tmp_path):
    layout = _layout(tmp_path)
    spec = _spec("silver", scratch=None, write_live="silver")

    _, document = _run(layout, spec, _environment(tmp_path), Commands())

    assert _dumps(layout, document)[0]["env"]["SILVER_OUTPUT_PREFIX"] == "s3a://lake-bucket/silver"


@pytest.mark.parametrize(
    "overrides",
    [{"scratch": None}, {"scratch": "a", "write_live": "silver"}, {"scratch": "../silver"}],
)
def test_a_spec_without_one_valid_write_target_fails_before_any_command(tmp_path, overrides):
    layout = _layout(tmp_path)
    spec = _spec("silver")
    _prepare(layout, spec)
    document = json.loads((layout.run_dir / "spec.json").read_text(encoding="utf-8"))
    document.update(overrides)
    (layout.run_dir / "spec.json").write_text(json.dumps(document), encoding="utf-8")
    commands = Commands()

    code = supervise.supervise(layout, _environment(tmp_path), command=commands)

    assert code == 1
    assert status.read(layout.run_dir / "status.json")["state"] == "failed"
    assert commands.planned == []


def test_a_missing_bucket_fails_the_run_naming_it(tmp_path):
    layout = _layout(tmp_path)
    environ = _environment(tmp_path)
    del environ["OVH_S3_BUCKET"]
    commands = Commands()

    code, document = _run(layout, _spec("silver"), environ, commands)

    assert code == 1 and "OVH_S3_BUCKET" in document["error"]
    assert commands.planned == []


def test_a_failed_window_stops_the_run_and_later_windows_are_not_run(tmp_path):
    layout = _layout(tmp_path)
    windows = [
        ("2026-04-11", "2026-04-11"),
        ("2026-04-12", "2026-04-12"),
        ("2026-04-13", "2026-04-13"),
    ]

    code, document = _run(
        layout, _spec("silver", windows=windows), _environment(tmp_path), Commands(0, 7)
    )

    assert code == 1 and document["state"] == "failed"
    assert [(s["state"], s["exit_code"]) for s in document["steps"]] == [
        ("succeeded", 0),
        ("failed", 7),
        ("not_run", None),
    ]
    assert document["finished_at"]


def test_status_shows_the_running_window_while_it_runs(tmp_path):
    layout = _layout(tmp_path)
    _prepare(layout, _spec("silver"))
    status_path = layout.run_dir / "status.json"

    def command(argv):
        script = f"print(open({str(status_path)!r}, encoding='utf-8').read().replace(chr(10), ''))"
        return [sys.executable, "-c", script]

    supervise.supervise(layout, _environment(tmp_path), command=command)

    seen = json.loads(
        (layout.run_dir / "logs" / "01_2026-04-11_2026-04-11.log").read_text(encoding="utf-8")
    )
    assert (seen["state"], seen["steps"][0]["state"]) == ("running", "running")


def test_a_command_that_cannot_be_started_fails_the_run(tmp_path):
    layout = _layout(tmp_path)
    _prepare(layout, _spec("silver"))

    code = supervise.supervise(
        layout, _environment(tmp_path), command=lambda argv: [str(tmp_path / "no-such-program")]
    )

    document = status.read(layout.run_dir / "status.json")
    assert code == 1 and document["state"] == "failed"
    assert document["steps"][0]["state"] == "failed"


def test_no_secret_reaches_a_log_the_status_or_the_console(tmp_path, capsys):
    layout = _layout(tmp_path)
    sql_escaped = SECRET_KEY.replace("'", "''")
    ddl = f"CREATE SECRET (KEY_ID '{ACCESS_KEY}', SECRET '{sql_escaped}')"
    output = f"{ddl} {SECRET_KEY}\n{DSN}\npw={DB_PASSWORD}"

    _run(layout, _spec("silver"), _environment(tmp_path), Commands(1, output=output))

    log = (layout.run_dir / "logs" / "01_2026-04-11_2026-04-11.log").read_text(encoding="utf-8")
    redacted = log.split("\n", 1)[1]
    console = "".join(capsys.readouterr())
    status_text = (layout.run_dir / "status.json").read_text(encoding="utf-8")
    for secret in (ACCESS_KEY, SECRET_KEY, sql_escaped, DB_PASSWORD, "p%40ss%20w0rd", DSN):
        assert secret not in redacted + console + status_text
    assert "CREATE SECRET (KEY_ID '***', SECRET '***') ***" in redacted
    assert "pw=***" in redacted
    # The first line is the stand-in's environment dump: the secrets in it are replaced too.
    first_line = log.split("\n", 1)[0]
    assert ACCESS_KEY not in first_line and "p%40ss%20w0rd" not in first_line


def test_scratch_gold_run_pins_every_write_prefix_and_runs_from_a_throwaway_copy(tmp_path):
    layout = _layout(tmp_path)
    spec = _spec("gold", silver_source="scratch:smoke", gold_tests=True)
    commands = Commands()

    code, document = _run(layout, spec, _environment(tmp_path), commands)

    assert code == 0, document
    (argv,) = commands.planned
    assert argv == [
        "python3",
        "scripts/rebuild_gold_v2_dbt_weekly.py",
        "--start",
        "2026-04-11",
        "--end",
        "2026-04-11",
        "--test-each-window",
    ]
    (dump,) = _dumps(layout, document)
    env = dump["env"]
    project = layout.temporary_dir / "gold"
    assert Path(dump["cwd"]).resolve() == project.resolve()
    assert env["GOLD_V2_PREFIX"] == "scratch/lake-runs/smoke/gold_v2"
    assert env["GOLD_PREFIX"] == "scratch/lake-runs/smoke/gold"
    assert env["SILVER_PREFIX"] == "scratch/lake-runs/smoke/silver"
    assert env["DBT_TARGET"] == "duckdb"
    assert env["DBT_THREADS"] == "3"
    assert env["PYTHONFAULTHANDLER"] == "1"
    assert env["DBT_PROFILES_DIR"] == str(project)
    # dbt logs and compiled artifacts hold the secret DDL: they stay on the temporary filesystem.
    for name in ("DBT_LOG_PATH", "DBT_TARGET_PATH"):
        assert Path(env[name]).is_relative_to(layout.temporary_dir)
    assert Path(env["DBT_DUCKDB_PATH"]).is_relative_to(layout.work_dir)
    assert env["DUCKDB_TEMP_DIR"] == str(layout.work_dir / "spill")
    assert env["DUCKDB_MEMORY_LIMIT"] == "6GB"
    profile = yaml.safe_load((project / "profiles.yml").read_text(encoding="utf-8"))
    settings = profile["gold_layer"]["outputs"]["duckdb"]["settings"]
    assert settings["threads"] == 2
    assert settings["memory_limit"] == "{{ env_var('DUCKDB_MEMORY_LIMIT', '6GB') }}"
    assert not (project / "target").exists() and not (project / "scripts" / "logs").exists()


def test_the_gold_path_helpers_resolve_inside_the_scratch_prefix(tmp_path, monkeypatch):
    from gold_pipeline import duckdb_paths

    layout = _layout(tmp_path)
    _, document = _run(layout, _spec("gold"), _environment(tmp_path), Commands())
    env = _dumps(layout, document)[0]["env"]
    for name, value in env.items():
        if name.startswith(("OVH_S3_", "GOLD_", "SILVER_")):
            monkeypatch.setenv(name, value)
    # The stand-in's dump is redacted; the contract values come from the test environment again.
    for name, value in _environment(tmp_path).items():
        if name.startswith("OVH_S3_"):
            monkeypatch.setenv(name, value)

    assert duckdb_paths.gold_v2_delta_path("fact_clutch") == (
        "s3://lake-bucket/scratch/lake-runs/smoke/gold_v2/fact_clutch"
    )
    assert (
        duckdb_paths.gold_delta_path("dim_team")
        == "s3://lake-bucket/scratch/lake-runs/smoke/gold/dim_team"
    )
    assert duckdb_paths.silver_delta_path("kill_events") == "s3://lake-bucket/silver/kill_events"


def test_live_gold_run_writes_gold_v2_and_still_cannot_write_the_frozen_legacy_prefix(tmp_path):
    layout = _layout(tmp_path)
    spec = _spec("gold", scratch=None, write_live="warehouse/gold_v2")

    _, document = _run(layout, spec, _environment(tmp_path), Commands())

    env = _dumps(layout, document)[0]["env"]
    assert env["GOLD_V2_PREFIX"] == "warehouse/gold_v2"
    assert env["GOLD_PREFIX"].startswith("scratch/lake-runs/")
    assert env["SILVER_PREFIX"] == "silver"


@pytest.mark.parametrize(
    "name",
    [
        "GOLD_V2_BUCKET",
        "FACT_CLUTCH_DELTA_PATH",
        "SMOKE_WINDOW_TERMINAL_DELTA_PATH",
        "GOLD_SCHEMA_EVOLUTION",
    ],
)
def test_a_variable_that_redirects_or_reshapes_a_gold_write_fails_the_run(tmp_path, name):
    layout = _layout(tmp_path)
    commands = Commands()
    environ = _environment(tmp_path, **{name: "s3://lake-bucket/warehouse/gold_v2/fact_clutch"})

    code, document = _run(layout, _spec("gold"), environ, commands)

    assert code == 1 and name in document["error"]
    assert commands.planned == []


def test_every_gold_v2_delta_write_goes_through_a_refused_override_or_the_prefix():
    """Every override name the models read ends in ``_DELTA_PATH``, which is refused."""
    models = REPO_ROOT / "gold" / "models" / "marts" / "gold_v2"
    calls = ("write_gold_delta(", "replace_gold_table(")
    writers = [
        p for p in models.glob("*.py") if any(c in p.read_text(encoding="utf-8") for c in calls)
    ]
    assert writers
    for model in writers:
        text = model.read_text(encoding="utf-8")
        overrides = re.findall(r"os\.environ\.get\(\s*\"([A-Z0-9_]+)\",\s*gold_v2_delta_path", text)
        assert overrides and all(name.endswith("_DELTA_PATH") for name in overrides), model.name


def test_gold_stops_at_the_first_failed_window(tmp_path):
    layout = _layout(tmp_path)
    windows = [("2026-04-01", "2026-04-08"), ("2026-04-09", "2026-04-10")]

    code, document = _run(
        layout, _spec("gold", windows=windows), _environment(tmp_path), Commands(1)
    )

    assert code == 1
    assert [s["state"] for s in document["steps"]] == ["failed", "not_run"]


def test_select_reads_the_chosen_silver_and_passes_the_limits(tmp_path):
    layout = _layout(tmp_path)
    spec = _spec(
        "select",
        select_mode="backfill",
        silver_source="scratch:smoke",
        windows=[("2026-04-01", "2026-04-30")],
    )

    _, document = _run(layout, spec, _environment(tmp_path), Commands())

    env = _dumps(layout, document)[0]["env"]
    assert env["SILVER_SELECT_MODE"] == "backfill"
    assert env["SILVER_OUTPUT_PREFIX"] == "s3a://lake-bucket/scratch/lake-runs/smoke/silver"
    assert (env["MATCH_DATE_FROM"], env["MATCH_DATE_TO"]) == ("2026-04-01", "2026-04-30")
    assert document["write_prefix"] is None


SELECTION_LINE = (
    'SILVER_SELECTION_JSON={"mode": "incremental", '
    '"dates": ["2026-04-01", "2026-04-02", "2026-04-11"], '
    '"ranges": [["2026-04-01", "2026-04-02"], ["2026-04-11", "2026-04-11"]]}\n'
)


def _select_spec():
    return _spec("select", select_mode="incremental", windows=[])


def test_a_select_run_records_the_selected_ranges_in_its_status(tmp_path):
    layout = _layout(tmp_path)

    code, document = _run(
        layout, _select_spec(), _environment(tmp_path), Commands(output=SELECTION_LINE)
    )

    assert (code, document["state"], document["error"]) == (0, "succeeded", None)
    assert document["selection"] == [
        {"from": "2026-04-01", "to": "2026-04-02"},
        {"from": "2026-04-11", "to": "2026-04-11"},
    ]


def test_a_select_run_that_selects_nothing_succeeds_with_an_empty_selection(tmp_path):
    layout = _layout(tmp_path)
    line = 'SILVER_SELECTION_JSON={"mode": "incremental", "dates": [], "ranges": []}\n'

    code, document = _run(layout, _select_spec(), _environment(tmp_path), Commands(output=line))

    assert (code, document["state"], document["selection"]) == (0, "succeeded", [])


@pytest.mark.parametrize(
    "output, reason",
    [
        ("Window selection (incremental): 0 bronze dates\n", "SILVER_SELECTION_JSON="),
        ('SILVER_SELECTION_JSON={"ranges": [["2026-04-01"\n', "JSON"),
    ],
)
def test_a_select_run_without_a_readable_selection_fails_with_the_reason(tmp_path, output, reason):
    layout = _layout(tmp_path)

    code, document = _run(layout, _select_spec(), _environment(tmp_path), Commands(output=output))

    assert (code, document["state"], document["selection"]) == (1, "failed", None)
    assert reason in document["error"]
    assert document["steps"][0]["name"] in document["error"]


def test_a_failed_select_step_records_no_selection(tmp_path):
    layout = _layout(tmp_path)

    code, document = _run(
        layout, _select_spec(), _environment(tmp_path), Commands(2, output=SELECTION_LINE)
    )

    assert (code, document["state"], document["selection"]) == (1, "failed", None)
    assert document["error"].startswith("step select_incremental failed with exit 2")


def test_the_selection_is_read_after_redaction(tmp_path):
    layout = _layout(tmp_path)
    output = f"connecting with {SECRET_KEY}\n" + SELECTION_LINE

    _, document = _run(layout, _select_spec(), _environment(tmp_path), Commands(output=output))

    assert len(document["selection"]) == 2
    status_text = (layout.run_dir / "status.json").read_text(encoding="utf-8")
    log = (layout.run_dir / document["steps"][0]["log"]).read_text(encoding="utf-8")
    assert SECRET_KEY not in status_text + log


@pytest.mark.parametrize(
    "kind, windows",
    [
        ("silver", [("2026-04-11", "2026-04-11")]),
        ("gold", [("2026-04-11", "2026-04-11")]),
        ("replay", []),
    ],
)
def test_runs_of_other_kinds_keep_their_status_fields(tmp_path, kind, windows):
    layout = _layout(tmp_path)

    _, document = _run(
        layout,
        _spec(kind, windows=windows),
        _environment(tmp_path),
        Commands(output=SELECTION_LINE),
    )

    assert set(document) == {
        "version", "run_id", "kind", "release", "state", "write_prefix", "silver_source",
        "windows", "created_at", "started_at", "finished_at", "error", "steps",
    }  # fmt: skip


def test_replay_exports_hltv_then_judges_the_chosen_silver_with_host_sized_resources(tmp_path):
    layout = _layout(tmp_path)
    spec = _spec("replay", silver_source="scratch:smoke", windows=[])
    commands = Commands(0, 1)

    code, document = _run(layout, spec, _environment(tmp_path), commands)

    assert commands.planned == [
        [
            "python3",
            "-m",
            "silver.groundtruth_replay.hltv_export",
            "--output-dir",
            str(layout.run_dir / "hltv"),
        ],
        [
            "python3",
            "-m",
            "silver.groundtruth_replay",
            "--config",
            str(layout.run_dir / "replay.yaml"),
            "--output-dir",
            str(layout.run_dir / "report"),
        ],
    ]
    assert code == 1
    assert [s["state"] for s in document["steps"]] == ["succeeded", "failed"]
    # The replay also exits 1 when it crashes: the report tells a failed gate from that.
    assert "gate" in document["error"] and "report/groundtruth_replay.txt" in document["error"]
    assert "crashed" in document["error"]

    from silver.groundtruth_replay.config import load_config

    config = load_config(
        str(layout.run_dir / "replay.yaml"), env=_dumps(layout, document)[1]["env"]
    )
    assert config.silver.lake_prefix == "scratch/lake-runs/smoke/silver"
    assert (config.runtime.threads, config.runtime.memory_limit) == (2, "6GB")
    assert config.runtime.temp_directory == str(layout.work_dir / "spill")
    assert (
        Path(config.tally_exceptions_file)
        == layout.silver_dir / "groundtruth_replay" / "tally_exceptions.yaml"
    )
    assert Path(config.hltv.matches) == layout.run_dir / "hltv" / "matches.csv"
    assert config.thresholds.both_exact_pct_min == 98.09


def test_work_files_are_removed_when_the_run_ends(tmp_path):
    layout = _layout(tmp_path)

    def command(argv):
        script = f"open({str(layout.work_dir / 'spill' / 'big.tmp')!r}, 'w').write('x')"
        return [sys.executable, "-c", script]

    _prepare(layout, _spec("silver"))
    assert supervise.supervise(layout, _environment(tmp_path), command=command) == 0

    assert list(layout.work_dir.iterdir()) == []


def test_baked_duckdb_extensions_are_visible_under_the_temporary_home(tmp_path):
    if sys.platform == "win32":
        pytest.skip("symlinks need privileges on Windows")
    layout = _layout(tmp_path)
    layout.baked_extensions_dir.mkdir()
    (layout.baked_extensions_dir / "marker").write_text("x", encoding="utf-8")
    environ = _environment(tmp_path)

    _run(layout, _spec("silver"), environ, Commands())

    assert (Path(environ["HOME"]) / ".duckdb" / "extensions" / "marker").read_text(
        encoding="utf-8"
    ) == "x"


# ---------------------------------------------------------------------------
# silver then gold in one run
# ---------------------------------------------------------------------------
TWO_WINDOWS = [("2026-04-01", "2026-04-07"), ("2026-04-08", "2026-04-10")]


def _silver_gold_spec(**overrides) -> RunSpec:
    values = dict(
        scratch="smoke",
        silver_source=None,
        dbt_threads=3,
        gold_duckdb_threads=4,
        gold_duckdb_memory_limit="5GB",
    )
    values.update(overrides)
    return _spec("silver-gold", **values)


def test_each_window_builds_silver_then_gold_from_the_copy_silver_kept(tmp_path):
    layout = _layout(tmp_path)

    code, document = _run(
        layout, _silver_gold_spec(windows=TWO_WINDOWS), _environment(tmp_path), Commands()
    )

    assert code == 0 and document["state"] == "succeeded"
    assert [step["name"] for step in document["steps"]] == [
        "2026-04-01_2026-04-07_silver",
        "2026-04-01_2026-04-07_gold",
        "2026-04-08_2026-04-10_silver",
        "2026-04-08_2026-04-10_gold",
    ]
    silver, gold, later_silver, later_gold = _dumps(layout, document)
    copy = silver["env"]["SILVER_WINDOW_COPY_DIRECTORY"]
    later_copy = later_silver["env"]["SILVER_WINDOW_COPY_DIRECTORY"]
    assert copy != later_copy
    assert Path(copy).is_relative_to(layout.work_dir)
    assert gold["argv"] == [
        "python3", "scripts/rebuild_gold_v2_dbt_weekly.py",
        "--start", "2026-04-01", "--end", "2026-04-07",
        "--silver-source-dir", copy,
    ]  # fmt: skip
    assert later_gold["argv"][-2:] == ["--silver-source-dir", later_copy]

    scratch = "scratch/lake-runs/smoke"
    assert document["write_prefix"] == f"{scratch}/silver"
    assert document["gold_write_prefix"] == f"{scratch}/gold_v2"
    assert silver["env"]["SILVER_OUTPUT_PREFIX"] == f"s3a://lake-bucket/{scratch}/silver"
    assert (silver["env"]["MATCH_DATE_FROM"], silver["env"]["MATCH_DATE_TO"]) == TWO_WINDOWS[0]
    assert gold["env"]["SILVER_PREFIX"] == f"{scratch}/silver"
    assert gold["env"]["GOLD_V2_PREFIX"] == f"{scratch}/gold_v2"
    assert gold["env"]["GOLD_PREFIX"] == f"{scratch}/gold"
    assert "SILVER_OUTPUT_PREFIX" not in gold["env"]

    # Each layer has its own libraries and DuckDB resources.
    assert silver["env"]["PATH"].startswith(str(layout.silver_libraries_dir / "bin") + os.pathsep)
    assert gold["env"]["PATH"] == "/usr/bin:/bin"
    assert (silver["env"]["DUCKDB_THREADS"], silver["env"]["DUCKDB_MEMORY_LIMIT"]) == ("2", "6GB")
    assert gold["env"]["DUCKDB_MEMORY_LIMIT"] == "5GB"
    assert gold["env"]["DBT_THREADS"] == "3"
    profile = yaml.safe_load(
        (layout.temporary_dir / "gold" / "profiles.yml").read_text(encoding="utf-8")
    )
    assert profile["gold_layer"]["outputs"]["duckdb"]["settings"]["threads"] == 4


def test_a_live_silver_gold_run_writes_both_live_prefixes(tmp_path):
    layout = _layout(tmp_path)
    spec = _silver_gold_spec(scratch=None, write_live="silver", write_live_gold="warehouse/gold_v2")

    _, document = _run(layout, spec, _environment(tmp_path), Commands())

    silver, gold = _dumps(layout, document)
    assert silver["env"]["SILVER_OUTPUT_PREFIX"] == "s3a://lake-bucket/silver"
    assert (gold["env"]["SILVER_PREFIX"], gold["env"]["GOLD_V2_PREFIX"]) == ("silver", "warehouse/gold_v2")


def test_the_window_copy_is_removed_after_its_gold_step_and_a_failed_gold_ends_the_run(tmp_path):
    layout = _layout(tmp_path)
    gold_exits = [0, 3]

    def command(argv):
        if argv[0] == "bash":
            # A silver step: exit 9 when a copy of an earlier window is still there.
            script = (
                "import os, pathlib, sys\n"
                "copy = pathlib.Path(os.environ['SILVER_WINDOW_COPY_DIRECTORY'])\n"
                "left = list(copy.parent.glob('*'))\n"
                "copy.mkdir(parents=True)\n"
                "(copy / 'rows').write_text('x')\n"
                "sys.exit(9 if left else 0)\n"
            )
        else:
            copy = argv[argv.index("--silver-source-dir") + 1]
            code = gold_exits.pop(0)
            script = (
                "import pathlib, sys\n"
                f"sys.exit({code} if pathlib.Path({copy!r}, 'rows').is_file() else 4)\n"
            )
        return [sys.executable, "-c", script]

    _prepare(layout, _silver_gold_spec(windows=TWO_WINDOWS))

    assert supervise.supervise(layout, _environment(tmp_path), command=command) == 1

    document = status.read(layout.run_dir / "status.json")
    assert [step["exit_code"] for step in document["steps"]] == [0, 0, 0, 3]
    assert "2026-04-08_2026-04-10_gold" in document["error"]
    assert list(layout.work_dir.iterdir()) == []


def test_a_failed_silver_step_leaves_gold_unbuilt(tmp_path):
    layout = _layout(tmp_path)

    _, document = _run(layout, _silver_gold_spec(), _environment(tmp_path), Commands(1))

    assert [step["state"] for step in document["steps"]] == ["failed", "not_run"]


def test_a_refused_gold_variable_stops_a_silver_gold_run_before_silver_writes(tmp_path):
    layout = _layout(tmp_path)
    commands = Commands()

    code, document = _run(
        layout, _silver_gold_spec(), _environment(tmp_path, GOLD_V2_BUCKET="elsewhere"), commands
    )

    assert code == 1 and "GOLD_V2_BUCKET" in document["error"]
    assert commands.planned == []
