"""The remote commands run by a POSIX shell against a real directory tree and a fake docker."""

from __future__ import annotations

import io
import json
import os
import subprocess
import tarfile
from pathlib import Path, PurePosixPath

import pytest

from platform_release import host_facts, release
from platform_release.release_manifest import ReleaseManifest
from platform_release.release_steps import PrepareScript
from platform_release.stack_definition import StackDefinition

# OLD was delivered before release ids, and is named by its commit.
OLD = "1" * 40
NEW = "20261214t101500z-" + "2" * 12
MANIFEST = ReleaseManifest(NEW, "2" * 40, {"private": "a" * 40})
# Answers of the fake docker, chosen per test through environment variables.
FAKE_DOCKER = """#!/bin/sh
case "$1 $2" in
  "ps --quiet") printf '%s' "$FAKE_SCHEDULER" ;;
  "ps --filter") printf '%s' "$FAKE_LAKE_RUNS" ;;
  "ps --format") printf '%s' "$FAKE_IMAGES" ;;
  "exec "*) printf '%s' "$FAKE_TASKS" ;;
  "image inspect") case " $FAKE_MISSING " in *" $3 "*) exit 1 ;; esac ;;
  "compose --project-name")
    case "$*" in
      *" config --services") printf '%s\n' $FAKE_SERVICES ;;
      *" build") echo "$*" >> "$FAKE_BUILT" ;;
      *) echo "unexpected docker $*" >&2; exit 9 ;;
    esac ;;
  "image rm") case " $FAKE_IN_USE " in *" $3 "*) exit 1 ;; esac; echo "$3" >> "$FAKE_REMOVED" ;;
  *) echo "unexpected docker $*" >&2; exit 9 ;;
esac
"""


@pytest.fixture
def shell(tmp_path):
    if os.name != "posix":
        pytest.skip("the remote commands run in a POSIX shell with GNU find on the host")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    environment = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "FAKE_REMOVED": str(tmp_path / "removed.txt"),
        "FAKE_BUILT": str(tmp_path / "built.txt"),
    }

    def run(command: str, stdin: bytes = b"", *, fails: bool = False, **fake: str) -> str:
        result = subprocess.run(
            ["sh", "-c", command],
            input=stdin,
            capture_output=True,
            env={**environment, **{f"FAKE_{k.upper()}": v for k, v in fake.items()}},
        )
        assert (result.returncode != 0) == fails, result.stderr.decode()
        return result.stdout.decode()

    return run


@pytest.fixture
def paths(tmp_path) -> release.HostPaths:
    # A space and a quote in the base directory: every path must reach the shell quoted.
    base = tmp_path / "it's a base"
    base.mkdir()
    return release.HostPaths(PurePosixPath(base.as_posix()), NEW)


def _archive(name: str = "lake_runs/hello.py", data: bytes = b"print('hello')\n") -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(
        fileobj=buffer, mode="w", format=tarfile.PAX_FORMAT, pax_headers={"comment": "a" * 40}
    ) as archive:
        info = tarfile.TarInfo(name)
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


def test_extract_writes_the_release_once_and_a_repeat_only_touches_it(shell, paths):
    release_dir = Path(str(paths.release))
    command = release.extract_command(paths, MANIFEST, complete=True)

    shell(command, _archive())
    manifest = release_dir / "release.json"
    assert json.loads(manifest.read_text()) == json.loads(MANIFEST.render())
    assert (release_dir / "lake_runs" / "hello.py").read_bytes() == b"print('hello')\n"
    os.utime(manifest, (1, 1))

    shell(command, b"anything")

    assert manifest.stat().st_mtime > 1
    assert not Path(f"{release_dir}.partial").exists()


def _extract_with_layer(shell, paths, layer: bytes, *, fails: bool = False) -> None:
    shell(release.extract_command(paths, MANIFEST, complete=False), _archive())
    assert not Path(str(paths.release)).exists()
    command = release.layer_command(paths, "private", MANIFEST, complete=True)
    shell(command, layer, fails=fails)


def test_a_release_appears_only_complete_with_its_layer_and_a_repeat_drains_it(shell, paths):
    release_dir = Path(str(paths.release))

    _extract_with_layer(shell, paths, _archive("stack/compose.yaml"))

    assert (release_dir / "private" / "stack" / "compose.yaml").is_file()
    assert (release_dir / "lake_runs" / "hello.py").is_file()
    assert json.loads((release_dir / "release.json").read_text())["layers"] == {
        "private": "a" * 40
    }
    shell(release.extract_command(paths, MANIFEST, complete=False), b"anything")
    shell(release.layer_command(paths, "private", MANIFEST, complete=True), b"anything")
    assert not Path(f"{release_dir}.partial").exists()


def test_a_failed_layer_leaves_no_release_and_a_retry_starts_over(shell, paths):
    release_dir = Path(str(paths.release))

    _extract_with_layer(shell, paths, b"not a tar archive" * 100, fails=True)

    assert not release_dir.exists()
    _extract_with_layer(shell, paths, _archive("stack/compose.yaml"))
    assert (release_dir / "release.json").is_file()


def test_the_facts_and_release_queries_print_the_file_or_nothing(shell, paths):
    facts = host_facts.facts_command(paths.base_dir)
    manifest = release.release_query_command(paths)
    assert shell(facts) == shell(manifest) == ""

    for directory, name in (
        (paths.base_dir / "config", "host-facts.json"),
        (paths.release, "release.json"),
    ):
        Path(str(directory)).mkdir(parents=True)
        Path(str(directory / name)).write_text(name, encoding="utf-8")

    assert shell(facts) == "host-facts.json"
    assert shell(manifest) == "release.json"


def test_the_image_check_names_the_images_that_are_gone(shell, paths):
    gone = f"cs-lake-gold:{NEW}"

    assert shell(release.images_check_command(paths), missing=gone) == f"MISSING_IMAGE {gone}\n"
    assert shell(release.images_check_command(paths)) == ""


def test_the_stack_build_needs_the_scheduler_service_and_the_airflow_image(
    shell, paths, tmp_path
):
    Path(str(paths.release)).mkdir(parents=True)
    stack = StackDefinition("private/stack/compose.yaml", "private/stack/stack.env")
    command = release.stack_build_command(paths, stack)
    built = tmp_path / "built.txt"

    shell(command, b"A=1\n", fails=True, services="airflow-init")
    assert not built.exists()

    shell(command, b"A=1\n", services="airflow-init airflow-scheduler")
    assert Path(str(paths.release / "airflow-host.env")).read_text() == "A=1\n"
    assert built.read_text().rstrip().endswith("private/stack/compose.yaml build")

    image = f"cs-airflow:{NEW}"
    shell(command, b"A=1\n", fails=True, services="airflow-scheduler", missing=image)


def test_switch_points_current_at_the_release_and_writes_the_host_env(shell, paths):
    for release_id in (OLD, NEW):
        Path(str(paths.releases / release_id)).mkdir(parents=True)
    shell(release.switch_command(release.HostPaths(paths.base_dir, OLD)), b"A=1\n")

    shell(release.switch_command(paths), f"AIRFLOW_IMAGE=cs-airflow:{NEW}\n".encode())

    current = Path(str(paths.current))
    assert os.readlink(current) == str(paths.release)
    assert Path(str(paths.host_env)).read_text() == f"AIRFLOW_IMAGE=cs-airflow:{NEW}\n"
    assert sorted(p.name for p in Path(str(paths.base_dir)).iterdir()) == [
        "airflow-host.env",
        "current",
        "releases",
    ]


def test_the_prune_query_lists_releases_by_delivery_time_and_running_images(shell, paths):
    for release_id, mtime in ((OLD, 100), (NEW, 200)):
        directory = Path(str(paths.releases / release_id))
        directory.mkdir(parents=True)
        (directory / "release.json").write_text("{}")
        os.utime(directory / "release.json", (mtime, mtime))
    Path(str(paths.releases / f"{OLD}.partial")).mkdir()

    output = shell(
        release.prune_query_command(paths),
        images=f"IMAGE cs-lake-silver:{OLD[:12]}\nIMAGE postgres:17\n",
    )

    releases, in_use = release._parse_prune_query(output, paths)
    assert sorted(releases) == [(100.0, OLD), (200.0, NEW)]
    assert in_use == {OLD[:12]}


def test_removal_deletes_the_directory_and_reports_an_image_docker_kept(shell, paths, tmp_path):
    directory = Path(str(paths.releases / OLD))
    directory.mkdir(parents=True)
    kept = f"cs-lake-gold:{OLD[:12]}"

    output = shell(release.remove_releases_command(paths, [OLD]), in_use=kept)

    assert not directory.exists()
    assert output == f"KEPT_IMAGE {kept}\n"
    assert (tmp_path / "removed.txt").read_text().split() == [
        f"cs-lake-silver:{OLD[:12]}",
        f"cs-airflow:{OLD[:12]}",
    ]


@pytest.mark.parametrize(
    "fake, expected",
    [
        ({"scheduler": "", "lake_runs": ""}, []),
        ({"scheduler": "abc123\n", "tasks": "TASKS_CHECKED 0\n", "lake_runs": ""}, []),
        (
            {
                "scheduler": "abc123\n",
                "tasks": 'ACTIVE_TASK {"dag_id": "d", "run_id": "r", "task_id": "t", '
                '"map_index": "-1", "state": "queued"}\nTASKS_CHECKED 1\n',
                "lake_runs": "LAKE_RUN cs-lake-run-x\n",
            },
            [
                "Airflow task d.t (run r, map index -1) is queued",
                "lake run container cs-lake-run-x is running",
            ],
        ),
    ],
)
def test_the_guard_reports_active_tasks_and_lake_runs(shell, fake, expected):
    assert release.active_work(shell(release.guard_command(), **fake)) == expected


# Writes what it was given, then succeeds only when an earlier run left its partial output.
PREPARE_SCRIPT = b"""set -eu
printf '%s\\n' "$RELEASE_DIR" "$BASE_DIR" "$AIRFLOW_IMAGE" > "$RELEASE_DIR/environment.txt"
cat > "$RELEASE_DIR/stdin.txt"
if [ -d "$RELEASE_DIR/runtime" ]; then touch "$RELEASE_DIR/runtime/complete"; exit 0; fi
mkdir "$RELEASE_DIR/runtime"
exit 3
"""


def test_a_prepare_script_runs_with_its_environment_and_again_after_it_failed(shell, paths):
    release_dir = Path(str(paths.release))
    layer = _archive("scripts/prepare.sh", PREPARE_SCRIPT)
    step = PrepareScript("runtime", "private/scripts/prepare.sh").step()
    (prepare,) = release.step_commands(paths, MANIFEST.commit, [step])

    _extract_with_layer(shell, paths, layer)
    shell(prepare.command, b"not for the script", fails=True)

    assert (release_dir / "environment.txt").read_text().splitlines() == [
        str(paths.release),
        str(paths.base_dir),
        f"cs-airflow:{NEW}",
    ]
    assert (release_dir / "stdin.txt").read_bytes() == b""
    assert not Path(str(paths.current)).exists()

    # The same commit again: the release is reused with what the failed run left in it.
    shell(release.extract_command(paths, MANIFEST, complete=False), _archive())
    shell(release.layer_command(paths, "private", MANIFEST, complete=True), layer)
    shell(prepare.command)

    assert (release_dir / "runtime" / "complete").is_file()
