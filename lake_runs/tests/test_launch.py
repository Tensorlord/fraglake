"""Starting a detached run: explicit write target, preconditions checked before anything starts."""

from __future__ import annotations

import json
import os
import shutil
from itertools import pairwise

import pytest

from lake_runs import concurrency
from lake_runs.spec import RunSpec
from lake_runs.tests.conftest import COMMIT


def _spec(host) -> dict:
    return json.loads((host.only_run() / "spec.json").read_text(encoding="utf-8"))


def _mounts(argv: list[str]) -> dict[str, str]:
    """``{container path: host path[:ro]}`` of the ``--volume`` options."""
    mounts = {}
    for option, value in pairwise(argv):
        if option == "--volume":
            source, target, *mode = value.split(":")
            mounts[target] = source + (":" + mode[0] if mode else "")
    return mounts


def _option(argv: list[str], name: str) -> str:
    return argv[argv.index(name) + 1]


SILVER = ["start", "silver", "--window", "2026-04-11"]
GOLD = ["start", "gold", "--window", "2026-04-11"]
SILVER_GOLD = ["start", "silver-gold", "--window", "2026-04-11"]


@pytest.mark.parametrize(
    "argv",
    [
        SILVER,
        [*SILVER, "--scratch", "a", "--write-live", "silver"],
        [*SILVER, "--write-live", "yes"],
        [*SILVER, "--write-live", "warehouse/gold_v2"],
        [*SILVER, "--scratch", "../../silver"],
        [*SILVER, "--scratch", "a/b"],
        [*SILVER, "--scratch", ""],
        [*GOLD, "--silver", "live"],
        [*GOLD, "--silver", "live", "--write-live", "warehouse/gold"],
        [*GOLD, "--silver", "scratch:a", "--write-live", "warehouse/gold_v2"],
        [*GOLD, "--scratch", "a"],
        [*GOLD, "--scratch", "a", "--silver", "silver"],
        [*GOLD, "--scratch", "a", "--silver", "scratch:../silver"],
        [*SILVER, "--scratch", "a", "--write-live-gold", "warehouse/gold_v2"],
        SILVER_GOLD,
        [*SILVER_GOLD, "--write-live", "silver"],
        [*SILVER_GOLD, "--write-live-gold", "warehouse/gold_v2"],
        [*SILVER_GOLD, "--write-live", "silver", "--write-live-gold", "warehouse/gold"],
        [*SILVER_GOLD, "--write-live", "warehouse/gold_v2", "--write-live-gold", "silver"],
        [*SILVER_GOLD, "--scratch", "a", "--write-live-gold", "warehouse/gold_v2"],
        [*SILVER_GOLD, "--scratch", "a", "--silver", "live"],
    ],
)
def test_a_run_without_an_unambiguous_write_target_is_refused_and_nothing_starts(host, argv):
    assert host.cli(*argv) == 2
    assert host.docker.run_calls == []
    assert host.runs() == []


@pytest.mark.parametrize(
    "window",
    [
        "2026-13-01",
        "2026-04-12:2026-04-11",
        "april",
        "2026-04-11:",
        "2026-04-11:2026-04-12:2026-04-13",
        "20260411",
    ],
)
def test_a_malformed_window_is_refused(host, window):
    assert host.cli("start", "silver", "--scratch", "a", "--window", window) == 2
    assert host.docker.run_calls == []


def test_scratch_silver_run_starts_one_detached_memory_capped_container(host, capsys):
    code = host.cli(*SILVER, "--scratch", "smoke", "--window", "2026-04-12:2026-04-14")

    assert code == 0
    (argv,) = host.docker.run_calls
    assert "--detach" in argv
    assert _option(argv, "--memory") == "9g"
    assert _option(argv, "--memory-swap") == "9g"
    assert _option(argv, "--network") == "host"
    assert _option(argv, "--user") == f"{os.getuid()}:{os.getgid()}"
    assert f"cs-lake-silver:{COMMIT[:12]}" in argv
    # Piped output reaches the window log while the command is still running.
    assert "PYTHONUNBUFFERED=1" in argv
    run = host.only_run()
    mounts = _mounts(argv)
    assert mounts["/run/lake-run"] == str(run)
    assert mounts["/opt/silver"] == f"{host.base_dir / 'releases' / COMMIT / 'silver'}:ro"
    secrets = [t for t in mounts if t.startswith("/run/secrets/")]
    assert sorted(secrets) == [
        "/run/secrets/cs-platform/identity-resolution.env",
        "/run/secrets/cs-platform/ovh-s3.env",
    ]
    assert all(mounts[t].endswith(":ro") for t in secrets)
    spec = _spec(host)
    assert spec["scratch"] == "smoke"
    assert spec["write_live"] is None
    assert spec["windows"] == [["2026-04-11", "2026-04-11"], ["2026-04-12", "2026-04-14"]]
    assert spec["duckdb_threads"] == 2
    assert spec["duckdb_memory_limit"] == "6GB"
    assert spec["dbt_threads"] is None
    started = json.loads(capsys.readouterr().out)
    assert started["run_id"] == run.name
    assert started["write_prefix"] == "scratch/lake-runs/smoke/silver"
    assert started["logs"] == str(run / "logs")


def test_a_gold_run_takes_its_dbt_threads_from_the_host_configuration(host):
    host.config["gold_dbt_threads"] = 6
    host.write_config()

    assert host.cli(*GOLD, "--scratch", "a", "--silver", "scratch:a") == 0

    assert _spec(host)["dbt_threads"] == 6


def test_a_host_configuration_without_the_gold_dbt_threads_starts_nothing(host, capsys):
    del host.config["gold_dbt_threads"]
    host.write_config()

    assert host.cli(*GOLD, "--scratch", "a", "--silver", "scratch:a") == 2

    assert "gold_dbt_threads" in capsys.readouterr().err
    assert host.docker.run_calls == []


SHARED_SOURCES = {"/opt/cs-platform-common": "common/src", "/opt/lake-runs/lake_runs": "lake_runs"}


@pytest.mark.parametrize(
    "argv, sources",
    [
        (SILVER, {"/opt/silver": "silver", "/opt/CS_data_pipeline": "pipeline"}),
        ([*GOLD, "--silver", "scratch:a"], {"/opt/gold": "gold"}),
        (
            SILVER_GOLD,
            {"/opt/silver": "silver", "/opt/CS_data_pipeline": "pipeline", "/opt/gold": "gold"},
        ),
    ],
)
def test_a_run_started_through_current_mounts_the_code_of_its_own_release(host, argv, sources):
    # In the Airflow scheduler ``current`` is a bind mount: a directory that keeps the release it
    # held at container start, while the host's ``current`` may already point at a newer one.
    current = host.base_dir / "current"
    current.mkdir()
    shutil.copy(host.release_dir / "release.json", current)
    host.release_dir = current

    assert host.cli(*argv, "--scratch", "a") == 0

    (run_argv,) = host.docker.run_calls
    release = host.base_dir / "releases" / COMMIT
    mounts = _mounts(run_argv)
    for target, source in {**SHARED_SOURCES, **sources}.items():
        assert mounts[target] == f"{release / source}:ro"
    assert not any(source.startswith(str(current)) for source in mounts.values())


def test_a_run_uses_the_tree_and_the_image_of_its_release_id(host):
    release_id = "20261214t101500z-" + "a" * 12 + "-" + "b" * 12
    manifest = {
        "version": 2,
        "release_id": release_id,
        "commit": COMMIT,
        "layers": {"private": "c" * 40},
        "stack": {"compose_file": "private/stack/compose.yaml", "env_file": None},
    }
    (host.release_dir / "release.json").write_text(json.dumps(manifest), encoding="utf-8")

    assert host.cli(*SILVER, "--scratch", "a") == 0

    (argv,) = host.docker.run_calls
    assert f"cs-lake-silver:{release_id}" in argv
    release = host.base_dir / "releases" / release_id
    assert _mounts(argv)["/opt/silver"] == f"{release / 'silver'}:ro"


@pytest.mark.parametrize(
    "manifest",
    [
        {"version": 2, "commit": COMMIT},
        {"version": 1, "commit": "main"},
        {"version": 3, "release_id": COMMIT, "commit": COMMIT},
    ],
)
def test_an_unusable_release_json_refuses_the_start(host, manifest, capsys):
    (host.release_dir / "release.json").write_text(json.dumps(manifest), encoding="utf-8")

    assert host.cli(*SILVER, "--scratch", "a") == 2
    assert "release.json" in capsys.readouterr().err
    assert host.docker.run_calls == []


def test_secrets_never_reach_the_docker_command(host):
    (host.secrets_dir / "ovh-s3.env").write_text(
        "OVH_S3_SECRET_ACCESS_KEY=hunter2hunter2\n", encoding="utf-8"
    )

    assert host.cli(*SILVER, "--scratch", "a") == 0

    assert not any("hunter2" in part for call in host.docker.calls for part in call)


def test_live_silver_write_needs_the_live_prefix_typed_out(host, capsys):
    assert host.cli(*SILVER, "--write-live", "silver") == 0

    assert _spec(host)["write_live"] == "silver"
    assert json.loads(capsys.readouterr().out)["write_prefix"] == "silver"


def test_gold_run_uses_the_gold_image_its_secrets_and_the_existing_secret_shim(host):
    assert host.cli(*GOLD, "--scratch", "a", "--silver", "scratch:a") == 0

    (argv,) = host.docker.run_calls
    image_at = argv.index(f"cs-lake-gold:{COMMIT[:12]}")
    assert argv[image_at + 1 :] == [
        "/opt/gold/scripts/with_lake_secrets.sh",
        "python3",
        "-m",
        "lake_runs.supervise",
    ]
    assert sorted(t for t in _mounts(argv) if t.startswith("/run/secrets/")) == [
        "/run/secrets/cs-platform/gold-platform-pg.env",
        "/run/secrets/cs-platform/ovh-s3.env",
    ]


@pytest.mark.parametrize(
    "argv",
    [
        ["start", "select", "--silver", "live", "--mode", "backfill"],
        ["start", "replay", "--silver", "scratch:a"],
    ],
)
def test_read_only_runs_need_a_silver_source_and_no_write_target(host, argv, capsys):
    assert host.cli(*argv) == 0
    assert json.loads(capsys.readouterr().out)["write_prefix"] is None


def test_a_select_run_mounts_the_lake_and_identity_secrets_read_only(host):
    assert host.cli("start", "select", "--silver", "live", "--mode", "incremental") == 0

    (argv,) = host.docker.run_calls
    mounts = _mounts(argv)
    secrets = {target: source for target, source in mounts.items() if target.startswith("/run/secrets/")}
    assert secrets == {
        f"/run/secrets/cs-platform/{name}": f"{host.secrets_dir / name}:ro"
        for name in ("ovh-s3.env", "identity-resolution.env")
    }


def test_dry_run_prints_the_command_and_changes_nothing(host, capsys):
    assert host.cli(*SILVER, "--scratch", "a", "--dry-run") == 0

    assert json.loads(capsys.readouterr().out)["docker"][:2] == ["docker", "run"]
    assert host.docker.calls == []
    assert host.runs() == []


@pytest.mark.parametrize("name", ["ovh-s3.env", "identity-resolution.env"])
def test_a_missing_secret_file_refuses_the_start(host, name, capsys):
    (host.secrets_dir / name).unlink()

    assert host.cli(*SILVER, "--scratch", "a") == 2
    assert name in capsys.readouterr().err
    assert host.docker.run_calls == []


@pytest.mark.parametrize("mode", [0o640, 0o604, 0o666])
def test_a_secret_file_others_can_read_refuses_the_start(host, mode, capsys):
    os.chmod(host.secrets_dir / "ovh-s3.env", mode)

    assert host.cli(*SILVER, "--scratch", "a") == 2
    assert "600" in capsys.readouterr().err
    assert host.docker.run_calls == []


def test_a_missing_image_refuses_the_start(host, capsys):
    host.docker.missing_images.add(f"cs-lake-silver:{COMMIT[:12]}")

    assert host.cli(*SILVER, "--scratch", "a") == 2
    assert "cs-lake-silver" in capsys.readouterr().err
    assert host.runs() == []


def _allow(host, runs: int) -> None:
    host.config["max_concurrent_runs"] = runs
    host.write_config()


def _start(host, capsys, *argv: str) -> str:
    """Start a run that keeps running; its run id."""
    assert host.cli(*argv) == 0
    run_id = json.loads(capsys.readouterr().out)["run_id"]
    host.docker.running.append(run_id)
    return run_id


def _refused(host, capsys, *argv: str) -> str:
    """The reason ``argv`` is refused; asserts that no container was started for it."""
    started = len(host.docker.run_calls)
    runs = host.runs()
    assert host.cli(*argv) == 2
    assert len(host.docker.run_calls) == started
    assert host.runs() == runs
    return capsys.readouterr().err


def _silver(window: str, scratch: str = "a") -> list[str]:
    return ["start", "silver", "--window", window, "--scratch", scratch]


def test_a_second_run_is_refused_while_one_is_running_and_one_is_allowed(host, capsys):
    first = _start(host, capsys, *_silver("2026-04-11"))

    reason = _refused(host, capsys, *_silver("2026-04-12"))

    assert first in reason
    assert "running" in reason


def test_as_many_runs_run_at_once_as_the_host_configuration_allows(host, capsys):
    _allow(host, 2)
    first = _start(host, capsys, *_silver("2026-04-11"))
    second = _start(host, capsys, *_silver("2026-04-12"))

    reason = _refused(host, capsys, *_silver("2026-04-13"))

    assert first in reason and second in reason
    assert "at most 2" in reason


@pytest.mark.parametrize("window", ["2026-04-14", "2026-04-09:2026-04-11", "2026-04-12:2026-04-13"])
def test_runs_that_write_the_same_prefix_share_no_date(host, capsys, window):
    _allow(host, 2)
    first = _start(host, capsys, *_silver("2026-04-11:2026-04-14"))

    reason = _refused(host, capsys, *_silver(window))

    assert first in reason
    assert "scratch/lake-runs/a/silver" in reason


def test_runs_that_write_different_prefixes_may_share_dates(host, capsys):
    _allow(host, 2)
    _start(host, capsys, *_silver("2026-04-11"))

    _start(host, capsys, *_silver("2026-04-11", scratch="b"))

    assert len(host.docker.run_calls) == 2


def test_a_run_of_another_kind_is_refused_while_one_is_running(host, capsys):
    _allow(host, 2)
    first = _start(host, capsys, *_silver("2026-04-11"))

    reason = _refused(host, capsys, *GOLD, "--scratch", "a", "--silver", "scratch:a")

    assert first in reason
    assert "kind" in reason


def test_nothing_starts_beside_a_running_container_whose_status_cannot_be_read(host, capsys):
    _allow(host, 2)
    host.docker.running = ["20261201t030000z-silver-live"]

    reason = _refused(host, capsys, *_silver("2026-04-11"))

    assert "20261201t030000z-silver-live" in reason


def test_a_running_run_keeps_its_work_directory_when_another_one_starts(host, capsys):
    _allow(host, 2)
    first = _start(host, capsys, *_silver("2026-04-11"))
    work = host.base_dir / "lake-runs" / "work"
    spill = work / first / "spill"
    spill.mkdir(parents=True)
    (work / "old-run").mkdir()

    second = _start(host, capsys, *_silver("2026-04-12"))

    assert spill.is_dir()
    assert sorted(p.name for p in work.iterdir()) == sorted([first, second])


def test_leftover_work_directories_are_cleared_before_a_new_run(host):
    leftover = host.base_dir / "lake-runs" / "work" / "old-run" / "spill"
    leftover.mkdir(parents=True)

    assert host.cli(*SILVER, "--scratch", "a") == 0

    assert not leftover.parent.exists()
    work = host.base_dir / "lake-runs" / "work"
    assert [p.name for p in work.iterdir()] == [host.only_run().name]


def test_runs_work_and_the_start_lock_live_under_lake_runs_of_the_base_dir(host):
    assert host.cli(*SILVER, "--scratch", "a") == 0

    (argv,) = host.docker.run_calls
    lake_runs = host.base_dir / "lake-runs"
    run = host.only_run()
    assert run.parent == lake_runs / "runs"
    assert _mounts(argv)["/work"] == str(lake_runs / "work" / run.name)
    assert (lake_runs / ".start.lock").is_file()
    assert sorted(p.name for p in host.base_dir.iterdir()) == ["lake-runs", "secrets"]


def test_a_container_that_cannot_start_leaves_a_failed_status(host, capsys):
    host.docker.run_error = "no space left on device"

    assert host.cli(*SILVER, "--scratch", "a") == 1

    status = json.loads((host.only_run() / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert "no space left on device" in status["error"]
    assert "no space left on device" in capsys.readouterr().err


def test_the_printed_status_query_names_the_configuration_read_from_the_variable(host, monkeypatch, capsys):
    from lake_runs import cli

    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", str(host.config_path))

    code = cli.main(
        [*SILVER, "--scratch", "a"], docker=host.docker, release_dir=host.release_dir
    )

    assert code == 0
    query = json.loads(capsys.readouterr().out)["query"]
    assert query == f"python3 -m lake_runs --config {host.config_path} status {host.only_run().name}"


# --- configuration locations of a run container (repository split spec, "Runtime composition") ---

KINDS = {
    "silver": [*SILVER, "--scratch", "a"],
    "select": ["start", "select", "--mode", "incremental", "--silver", "live"],
    "gold": [*GOLD, "--scratch", "a", "--silver", "scratch:a"],
    "silver-gold": [*SILVER_GOLD, "--scratch", "a"],
    "replay": ["start", "replay", "--silver", "live"],
}


def _environment(argv: list[str]) -> dict[str, str]:
    return dict(value.split("=", 1) for option, value in pairwise(argv) if option == "--env")


def _started(host) -> tuple[dict[str, str], dict[str, str]]:
    """``(environment, mounts)`` of the one container a silver run started."""
    assert host.cli(*KINDS["silver"]) == 0
    (argv,) = host.docker.run_calls
    return _environment(argv), _mounts(argv)


@pytest.fixture
def no_config_dir(monkeypatch):
    monkeypatch.delenv("CS_PLATFORM_CONFIG_DIR", raising=False)


@pytest.mark.parametrize("kind", sorted(KINDS))
def test_every_run_container_receives_the_host_configuration_the_launcher_read(host, no_config_dir, kind):
    assert host.cli(*KINDS[kind]) == 0

    (argv,) = host.docker.run_calls
    assert _environment(argv)["CS_PLATFORM_HOST_CONFIG"] == str(host.config_path)
    assert _mounts(argv)[str(host.config_path)] == f"{host.config_path}:ro"


def test_a_launcher_configured_by_the_variable_hands_the_same_file_on(host, no_config_dir, monkeypatch):
    from lake_runs import cli

    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", str(host.config_path))

    assert cli.main(KINDS["silver"], docker=host.docker, release_dir=host.release_dir) == 0

    (argv,) = host.docker.run_calls
    assert _environment(argv)["CS_PLATFORM_HOST_CONFIG"] == str(host.config_path)
    assert _mounts(argv)[str(host.config_path)] == f"{host.config_path}:ro"


def test_without_a_configuration_directory_none_is_named_or_mounted(host, no_config_dir):
    environment, mounts = _started(host)

    assert "CS_PLATFORM_CONFIG_DIR" not in environment
    assert not any(target.endswith("config") for target in mounts)


def test_a_configuration_directory_under_current_is_mounted_from_the_runs_own_release(host, monkeypatch):
    # ``current`` may name a newer release by the time the daemon resolves it; the source is pinned too.
    directory = host.base_dir / "current" / "private" / "config"
    (host.release_dir / "private" / "config").mkdir(parents=True)
    monkeypatch.setenv("CS_PLATFORM_CONFIG_DIR", str(directory))

    environment, mounts = _started(host)

    assert environment["CS_PLATFORM_CONFIG_DIR"] == str(directory)
    release = host.base_dir / "releases" / COMMIT
    assert mounts[str(directory)] == f"{release / 'private' / 'config'}:ro"


def test_a_release_without_a_private_layer_names_the_directory_but_mounts_nothing(host, monkeypatch):
    # docker creates a missing mount source, here inside the release.
    directory = host.base_dir / "current" / "private" / "config"
    monkeypatch.setenv("CS_PLATFORM_CONFIG_DIR", str(directory))

    environment, mounts = _started(host)

    assert environment["CS_PLATFORM_CONFIG_DIR"] == str(directory)
    assert str(directory) not in mounts


def test_a_configuration_directory_outside_the_release_is_mounted_as_it_is(host, monkeypatch, tmp_path):
    directory = tmp_path / "ml-config"
    directory.mkdir()
    monkeypatch.setenv("CS_PLATFORM_CONFIG_DIR", str(directory))

    environment, mounts = _started(host)

    assert environment["CS_PLATFORM_CONFIG_DIR"] == str(directory)
    assert mounts[str(directory)] == f"{directory}:ro"


@pytest.mark.parametrize("value", ["private/config", "/srv/a:/srv/b"])
def test_a_configuration_directory_docker_cannot_mount_is_refused(host, monkeypatch, capsys, value):
    # A relative source would be a named volume; ':' would split the option.
    monkeypatch.setenv("CS_PLATFORM_CONFIG_DIR", value)

    assert host.cli(*KINDS["silver"]) == 2
    assert host.docker.run_calls == []
    assert host.runs() == []
    assert "CS_PLATFORM_CONFIG_DIR" in capsys.readouterr().err


# --- silver then gold in one run ----------------------------------------------


@pytest.mark.parametrize(
    "silver_cap, gold_cap, expected", [("9g", "12g", "12g"), ("11g", "9000m", "11g")]
)
def test_a_silver_gold_run_is_one_container_of_the_gold_image_with_both_layers(
    host, capsys, silver_cap, gold_cap, expected
):
    host.config["resources"]["silver"].update(container_memory=silver_cap, duckdb_threads=2)
    host.config["resources"]["gold"].update(
        container_memory=gold_cap, duckdb_threads=5, duckdb_memory_limit="7GB"
    )
    host.write_config()

    assert host.cli(*SILVER_GOLD, "--write-live", "silver", "--write-live-gold", "warehouse/gold_v2") == 0

    (argv,) = host.docker.run_calls
    assert _option(argv, "--memory") == _option(argv, "--memory-swap") == expected
    assert f"cs-lake-gold:{COMMIT[:12]}" in argv
    release = host.base_dir / "releases" / COMMIT
    mounts = _mounts(argv)
    for target, source in {
        "/opt/silver": "silver",
        "/opt/CS_data_pipeline": "pipeline",
        "/opt/gold": "gold",
    }.items():
        assert mounts[target] == f"{release / source}:ro"
    assert sorted(t for t in mounts if t.startswith("/run/secrets/")) == [
        "/run/secrets/cs-platform/gold-platform-pg.env",
        "/run/secrets/cs-platform/identity-resolution.env",
        "/run/secrets/cs-platform/ovh-s3.env",
    ]
    # Every mounted secret file is sourced before the supervisor starts.
    assert argv[-2] == "-c" and "/run/secrets/cs-platform/*.env" in argv[-1]
    spec = _spec(host)
    assert (spec["duckdb_threads"], spec["duckdb_memory_limit"]) == (2, "6GB")
    assert (spec["gold_duckdb_threads"], spec["gold_duckdb_memory_limit"]) == (5, "7GB")
    assert spec["dbt_threads"] == 4
    started = json.loads(capsys.readouterr().out)
    assert (started["write_prefix"], started["gold_write_prefix"]) == ("silver", "warehouse/gold_v2")


def test_silver_gold_runs_beside_each_other_share_no_date_of_a_prefix(host, capsys):
    _allow(host, 3)
    first = _start(host, capsys, *SILVER_GOLD, "--scratch", "a")

    reason = _refused(host, capsys, *SILVER_GOLD, "--scratch", "a")

    assert first in reason
    assert "scratch/lake-runs/a/silver" in reason and "scratch/lake-runs/a/gold_v2" in reason
    _start(host, capsys, *SILVER_GOLD, "--scratch", "b")
    _start(host, capsys, "start", "silver-gold", "--window", "2026-04-12", "--scratch", "a")
    assert len(host.docker.run_calls) == 3


def test_the_date_check_covers_the_gold_prefix_of_a_silver_gold_run():
    spec = RunSpec(
        run_id="new",
        kind="silver-gold",
        release=COMMIT,
        windows=[("2026-04-11", "2026-04-12")],
        scratch="a",
        write_live=None,
        silver_source=None,
        select_mode=None,
        gold_tests=False,
        dbt_threads=1,
        duckdb_threads=1,
        duckdb_memory_limit="1GB",
        gold_duckdb_threads=1,
        gold_duckdb_memory_limit="1GB",
    )
    running = {
        "kind": "silver-gold",
        "write_prefix": "scratch/lake-runs/other/silver",
        "gold_write_prefix": "scratch/lake-runs/a/gold_v2",
        "windows": [["2026-04-12", "2026-04-14"]],
    }

    reason = concurrency.refusal(spec, {"running": running}, 2)

    assert "scratch/lake-runs/a/gold_v2" in reason
