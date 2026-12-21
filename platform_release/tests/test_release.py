"""Delivering and activating a release, in order, against a fake ssh.

Delivery: host preflight, source from git, layers, images, steps and prepare scripts, guard,
switch, stack, pruning.
Activation: preflight, the release's manifest and images, guard, switch, stack; no build.
"""

from __future__ import annotations

import io
import json
import re
import shlex
import subprocess
import tarfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

import pytest

from platform_release import airflow_host_env, cli, host_facts, release
from platform_release.host_config import load_config
from platform_release.release_layers import load_layers
from platform_release.release_manifest import ReleaseManifest
from platform_release.release_steps import ReleaseStep
from platform_release.stack_definition import StackDefinition
from platform_release.tests.conftest import WITHOUT_STACK
from platform_release.tests.host_configs import valid_config, valid_facts

BASE = "/srv/data/cs-platform"
# Releases delivered before release ids: named by their commit.
OLD = ["1" * 40, "2" * 40, "3" * 40, "4" * 40]
COMPOSE_FILE = "pipeline/docker-compose.airflow.yaml"
# The repository the tests deliver from (the ``checkout`` fixture), set for every test.
CHECKOUT: Path


class FakeHost:
    """Records every remote command; answers the guard and prune queries like the host would."""

    def __init__(
        self,
        *,
        fail_at: str | None = None,
        scheduler: bool = True,
        active_tasks: list[dict] | None = None,
        lake_runs: list[str] | None = None,
        guard_output: str | None = None,
        releases: list[tuple[float, str]] | None = None,
        running_images: list[str] | None = None,
        kept_images: list[str] | None = None,
        facts: str | None = None,
        manifests: dict[str, str] | None = None,
        missing_images: list[str] | None = None,
    ) -> None:
        self.commands: list[str] = []
        self.inputs: dict[str, bytes] = {}
        self.fail_at = fail_at
        self.scheduler = scheduler
        self.active_tasks = active_tasks or []
        self.lake_runs = lake_runs or []
        self.guard_output = guard_output
        self.releases = releases or []
        self.running_images = running_images or []
        self.kept_images = kept_images or []
        self.facts = json.dumps(valid_facts(BASE)) if facts is None else facts
        self.manifests = manifests or {}
        self.missing_images = missing_images or []
        self.current = ""

    def __call__(self, argv, *, input=None, capture=False):
        assert argv[0] == "ssh"
        command = argv[-1]
        self.commands.append(command)
        if input is not None:
            self.inputs[phase_of(command)] = input
        if self.fail_at is not None and phase_of(command) == self.fail_at:
            return subprocess.CompletedProcess(argv, 1, b"", b"boom")
        return subprocess.CompletedProcess(argv, 0, self._answer(command).encode(), b"")

    def _answer(self, command: str) -> str:
        phase = phase_of(command)
        if phase == "preflight":
            return self.facts
        if phase == "release":
            release_id = re.search(r"/releases/([^/]+)/release\.json", command).group(1)
            return self.manifests.get(release_id, "")
        if phase == "images":
            return "".join(f"MISSING_IMAGE {image}\n" for image in self.missing_images)
        if phase == "switch":
            self.current = re.search(r"ln -sfn \S+/releases/(\S+) ", command).group(1)
        if phase == "guard":
            if self.guard_output is not None:
                return self.guard_output
            lines = []
            if self.scheduler:
                lines += [f"ACTIVE_TASK {json.dumps(task)}" for task in self.active_tasks]
                lines.append(f"TASKS_CHECKED {len(self.active_tasks)}")
            else:
                lines.append("AIRFLOW_SCHEDULER_NOT_RUNNING")
            lines += [f"LAKE_RUN {name}" for name in self.lake_runs]
            return "\n".join(lines) + "\n"
        if phase == "prune":
            current = (9e9, self.current)
            lines = [f"RELEASE {t} {BASE}/releases/{c}" for t, c in [*self.releases, current]]
            lines += [f"IMAGE {image}" for image in self.running_images]
            return "\n".join(lines) + "\n"
        if phase == "remove":
            return "".join(f"KEPT_IMAGE {image}\n" for image in self.kept_images)
        return ""

    def phases(self) -> list[str]:
        return [phase_of(command) for command in self.commands]


def phase_of(command: str) -> str:
    prepared = re.fullmatch(r"RELEASE_DIR=.* sh .*/([^/ ']+)'? < /dev/null", command)
    if prepared:
        return f"prepare:{prepared.group(1)}"
    if "host-facts.json" in command:
        return "preflight"
    extracted = re.search(r"tar -xf - -C ([^;]+)", command)
    if extracted:
        target = extracted.group(1)
        return "extract" if target.endswith(".partial") else f"layer:{target.rsplit('/', 1)[1]}"
    if command.startswith("docker build"):
        return "build"
    if " build; docker image inspect " in command:
        return "stack-build"
    if "MISSING_IMAGE" in command:
        return "images"
    if command.startswith("echo step-"):
        return command.split()[1]
    if "TASKS_CHECKED" in command:
        return "guard"
    if "mv -T" in command:
        return "switch"
    if command.startswith("docker compose"):
        return "compose"
    if "find " in command:
        return "prune"
    if "rm -rf --" in command:
        return "remove"
    if command.startswith("if [ -f ") and "/release.json" in command:
        return "release"
    raise AssertionError(f"unexpected remote command {command}")


def _git(*argv: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(CHECKOUT), *argv], capture_output=True, text=True)


def head() -> str:
    return _git("rev-parse", "HEAD").stdout.strip()


def head_time() -> int:
    return int(_git("show", "-s", "--format=%ct", "HEAD").stdout.strip())


def stamp(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y%m%dt%H%M%Sz")


def head_release_id() -> str:
    return f"{stamp(head_time())}-{head()[:12]}"


@pytest.fixture(autouse=True)
def delivered_checkout(checkout):
    global CHECKOUT
    CHECKOUT = checkout


@pytest.fixture
def config(tmp_path):
    path = tmp_path / "host.json"
    path.write_text(json.dumps(valid_config(BASE)), encoding="utf-8")
    return load_config(path)


STEPS = (
    ReleaseStep("step-a", lambda context: f"echo step-a {shlex.quote(str(context.release_dir))}"),
    ReleaseStep("step-b", lambda context: f"echo step-b {context.commit}"),
)


def _deliver(
    host: FakeHost,
    config,
    *,
    force: bool = False,
    ref: str = "HEAD",
    layers=(),
    stack: StackDefinition = StackDefinition(),
):
    return release.deliver(
        release.Remote(["user@server"], host),
        config,
        ref,
        repository=CHECKOUT,
        force=force,
        steps=STEPS,
        layers=layers,
        stack=stack,
    )


def test_a_delivery_runs_its_phases_in_order(config):
    host = FakeHost(releases=[(1.0, OLD[0])])

    delivery = _deliver(host, config)

    assert delivery.commit == head()
    assert delivery.release_id == head_release_id()
    assert host.phases() == [
        "preflight",
        "extract",
        "build",
        "build",
        "build",
        "step-a",
        "step-b",
        "guard",
        "switch",
        "compose",
        "prune",
    ]


def test_the_release_is_the_commit_archive_with_linux_line_endings(config):
    host = FakeHost()

    delivery = _deliver(host, config)

    with tarfile.open(fileobj=io.BytesIO(host.inputs["extract"])) as archive:
        names = set(archive.getnames())
        script = archive.extractfile("silver/docker/run_silver_window.sh").read()
    assert b"\r\n" not in script
    assert {"gold/scripts/with_lake_secrets.sh", "pipeline/docker/Dockerfile.gold-dbt"} <= names
    assert {"platform_release/release.py", "deploy/hosts/home_server.example.json"} <= names
    assert any(n.startswith("common/src/cs_platform_common/") for n in names)
    assert {n.split("/")[0] for n in names} <= set(release.RELEASE_PATHS)
    release_dir = f"{BASE}/releases/{delivery.release_id}"
    (extract,) = [c for c in host.commands if phase_of(c) == "extract"]
    assert release_dir in extract and delivery.commit in extract


def test_the_release_holds_the_code_of_the_match_winner_jobs(config):
    host = FakeHost()

    _deliver(host, config)

    with tarfile.open(fileobj=io.BytesIO(host.inputs["extract"])) as archive:
        names = set(archive.getnames())
    # The match winner DAGs run this package and the sibling packages it imports, from the release.
    assert {
        "ml/match_winner_model/__main__.py",
        "ml/match_winner_model/runtime.py",
        "ml/prematch_features/duel_strengths.py",
        "ml/team_rating/bradley_terry.py",
        "ml/player_duel_rating/__init__.py",
        "ml/map_round_projection/__init__.py",
    } <= names


def test_three_images_are_built_from_the_release_tagged_with_its_id(config):
    host = FakeHost()

    release_id = _deliver(host, config).release_id

    builds = [c for c in host.commands if phase_of(c) == "build"]
    release_dir = f"{BASE}/releases/{release_id}"
    assert [shlex.split(c)[3] for c in builds] == [
        f"cs-lake-silver:{release_id}",
        f"cs-lake-gold:{release_id}",
        f"cs-airflow:{release_id}",
    ]
    # The gold image takes the silver libraries from the silver image built just before it.
    assert shlex.split(builds[1])[5:] == [
        f"{release_dir}/pipeline/docker/Dockerfile.gold-dbt",
        "--build-arg",
        f"SILVER_IMAGE=cs-lake-silver:{release_id}",
        f"{release_dir}/gold",
    ]
    assert shlex.split(builds[2])[5:] == [
        f"{release_dir}/pipeline/docker/Dockerfile.airflow",
        f"{release_dir}/pipeline",
    ]


def test_release_steps_get_the_paths_of_the_new_release(config):
    host = FakeHost()

    delivery = _deliver(host, config)
    commit = delivery.commit

    assert f"echo step-a {BASE}/releases/{delivery.release_id}" in host.commands
    assert f"echo step-b {commit}" in host.commands


@pytest.mark.parametrize("phase", ["extract", "build", "step-a", "step-b"])
def test_a_failure_before_the_guard_leaves_current_and_the_stack(config, phase):
    host = FakeHost(fail_at=phase)

    with pytest.raises(release.ReleaseError, match="exit 1"):
        _deliver(host, config)

    assert host.phases()[-1] == phase
    assert not {"guard", "switch", "compose", "prune"} & set(host.phases())


def test_the_switch_writes_the_airflow_host_env_and_points_current_at_the_release(config):
    host = FakeHost()

    delivery = _deliver(host, config)
    commit, release_id = delivery.commit, delivery.release_id

    (switch,) = [c for c in host.commands if phase_of(c) == "switch"]
    assert f"ln -sfn {BASE}/releases/{release_id} {BASE}/current.partial" in switch
    assert f"mv -T {BASE}/current.partial {BASE}/current" in switch
    assert f"mv {BASE}/airflow-host.env.partial {BASE}/airflow-host.env" in switch
    env = dict(line.split("=", 1) for line in host.inputs["switch"].decode("utf-8").splitlines())
    assert env == {
        "CS_PLATFORM_BASE_DIR": BASE,
        "CS_PLATFORM_COMMIT": commit,
        "AIRFLOW_IMAGE": f"cs-airflow:{release_id}",
        "AIRFLOW_BIND_ADDRESS": "192.0.2.10",
        "AIRFLOW_PORT": "8081",
        "AIRFLOW_UID": "1000",
        "AIRFLOW_GID": "1000",
        "DOCKER_GID": "107",
        "AIRFLOW_PARALLELISM": "8",
        "AIRFLOW_MAX_ACTIVE_TASKS_PER_DAG": "4",
        "AIRFLOW_LAKE_RUNS_POOL_SLOTS": "1",
        "AIRFLOW_MEMORY_INIT": "1g",
        "AIRFLOW_MEMORY_APISERVER": "1g",
        "AIRFLOW_MEMORY_SCHEDULER": "3g",
        "AIRFLOW_MEMORY_DAG_PROCESSOR": "1g",
        "AIRFLOW_MEMORY_TRIGGERER": "512m",
    }


def test_the_airflow_host_env_gives_the_lake_runs_pool_one_slot_per_concurrent_run(tmp_path):
    path = tmp_path / "host.json"
    path.write_text(json.dumps({**valid_config(BASE), "max_concurrent_runs": 3}), encoding="utf-8")

    text = airflow_host_env.render(load_config(path), "a" * 40, "release-1")

    assert "AIRFLOW_LAKE_RUNS_POOL_SLOTS=3" in text.splitlines()


def test_the_stack_is_recreated_from_current_with_the_host_env(config):
    host = FakeHost()

    _deliver(host, config)

    (compose,) = [c for c in host.commands if phase_of(c) == "compose"]
    assert shlex.split(compose) == [
        "docker",
        "compose",
        "--project-name",
        "cs-platform-airflow",
        "--env-file",
        f"{BASE}/airflow-host.env",
        "--file",
        f"{BASE}/current/pipeline/docker-compose.airflow.yaml",
        "up",
        "--detach",
        "--remove-orphans",
    ]


RUNNING_TASK = {
    "dag_id": "cs2_silver_duckdb",
    "run_id": "scheduled__2026-12-10",
    "task_id": "poll_window",
    "map_index": "-1",
    "state": "running",
}


@pytest.mark.parametrize(
    "host_kwargs, named",
    [
        ({"active_tasks": [RUNNING_TASK]}, "cs2_silver_duckdb.poll_window"),
        ({"active_tasks": [{**RUNNING_TASK, "state": "up_for_retry"}]}, "up_for_retry"),
        ({"lake_runs": ["cs-lake-run-20261210t010000z-silver-x"]}, "cs-lake-run-20261210t"),
        ({"scheduler": False, "lake_runs": ["cs-lake-run-a"]}, "cs-lake-run-a"),
    ],
)
def test_the_guard_refuses_while_work_is_active_and_nothing_switches(config, host_kwargs, named):
    host = FakeHost(**host_kwargs)

    with pytest.raises(release.ActiveWorkError, match=named):
        _deliver(host, config)

    assert host.phases()[-1] == "guard"


def test_force_switches_over_active_work_and_reports_it(config):
    host = FakeHost(active_tasks=[RUNNING_TASK], lake_runs=["cs-lake-run-a"])

    delivery = _deliver(host, config, force=True)

    assert host.phases()[-3:] == ["switch", "compose", "prune"]
    assert len(delivery.forced_over) == 2


def test_no_running_scheduler_and_no_lake_run_is_no_active_work(config):
    host = FakeHost(scheduler=False)

    delivery = _deliver(host, config)

    assert "switch" in host.phases() and delivery.forced_over == []


@pytest.mark.parametrize(
    "host_kwargs",
    [
        {"fail_at": "guard"},
        # The scheduler query printed nothing: no answer is never read as "no active work".
        {"guard_output": ""},
        {"guard_output": "LAKE_RUN\n"},
        {"guard_output": "TASKS_CHECKED 0\nAIRFLOW_SCHEDULER_NOT_RUNNING\n"},
    ],
)
def test_a_guard_without_an_answer_refuses_unless_forced(config, host_kwargs):
    with pytest.raises(release.ReleaseError, match="--force"):
        _deliver(FakeHost(**host_kwargs), config)

    forced = FakeHost(**host_kwargs)
    delivery = _deliver(forced, config, force=True)
    assert delivery.guard_error and "switch" in forced.phases()


def test_a_failed_stack_start_stops_before_pruning(config):
    host = FakeHost(fail_at="compose", releases=[(1.0, OLD[0])])

    with pytest.raises(release.ReleaseError):
        _deliver(host, config)

    assert host.phases()[-1] == "compose"


def test_pruning_keeps_the_newest_releases_current_and_those_in_use():
    releases = [(4.0, OLD[3]), (3.0, OLD[2]), (2.0, OLD[1]), (1.0, OLD[0]), (0.5, "5" * 40)]

    removed = release.prunable(releases, current=OLD[0], in_use={OLD[1][:12]}, retention=2)

    # OLD[3], OLD[2] newest; OLD[1] in use by a running container; OLD[0] current.
    assert removed == ["5" * 40]


def test_pruning_removes_old_release_directories_and_their_three_images(config):
    releases = [(4.0, OLD[3]), (3.0, OLD[2]), (2.0, OLD[1]), (1.0, OLD[0])]
    host = FakeHost(
        releases=releases,
        running_images=[f"cs-lake-silver:{OLD[0][:12]}", "postgres:17"],
        kept_images=[f"cs-lake-gold:{OLD[1][:12]}"],
    )

    delivery = _deliver(host, config)

    # retention 3: the current commit, OLD[3], OLD[2]; OLD[0] runs a container.
    assert delivery.pruned == [OLD[1]]
    assert delivery.kept_images == [f"cs-lake-gold:{OLD[1][:12]}"]
    (remove,) = [c for c in host.commands if phase_of(c) == "remove"]
    assert f"rm -rf -- {BASE}/releases/{OLD[1]};" in remove
    images = remove.split(" for image in ", 1)[1].split(";", 1)[0]
    assert images == " ".join(
        f"{repository}:{OLD[1][:12]}"
        for repository in ("cs-lake-silver", "cs-lake-gold", "cs-airflow")
    )
    for kept in (OLD[0], OLD[2], OLD[3]):
        assert kept[:12] not in remove
    assert delivery.release_id not in remove


def test_nothing_is_removed_when_every_release_is_kept(config):
    host = FakeHost(releases=[(1.0, OLD[0])])

    delivery = _deliver(host, config)

    assert delivery.pruned == [] and "remove" not in host.phases()


def test_an_unknown_commit_sends_nothing(config):
    host = FakeHost()

    with pytest.raises(release.ReleaseError, match="no-such-ref"):
        _deliver(host, config, ref="no-such-ref")

    assert host.commands == []


AWKWARD = PurePosixPath("/srv/it's here/$(touch pwned)")


def test_every_path_in_a_remote_command_is_shell_quoted():
    paths = release.HostPaths(AWKWARD, OLD[0])
    stack = StackDefinition("private/stack/compose.yaml", "private/stack/stack.env")
    manifest = ReleaseManifest(OLD[0], OLD[0], {"private": OLD[1]}, stack)
    commands = [
        host_facts.facts_command(AWKWARD),
        release.extract_command(paths, manifest, complete=False),
        release.layer_command(paths, "private", manifest, complete=True),
        release.stack_build_command(paths, stack),
        release.release_query_command(paths),
        release.images_check_command(paths),
        release.compose_up_command(paths, stack),
        *release.build_commands(paths),
        release.switch_command(paths),
        release.compose_up_command(paths),
        release.prune_query_command(paths),
        release.remove_releases_command(paths, [OLD[1]]),
    ]

    for command in commands:
        # An unquoted path would appear verbatim; shlex.quote rewrites the single quote.
        assert "it's here" not in command
    # And the shell reads the quoted path back as one word.
    assert f"{AWKWARD}/releases/{OLD[0]}/silver" in shlex.split(release.build_commands(paths)[0])
    assert f"{AWKWARD}/airflow-host.env" in shlex.split(release.compose_up_command(paths))


# CLI


def _cli(tmp_path, *argv: str, host: FakeHost, command: str = "deliver") -> int:
    config_path = tmp_path / "host.json"
    config_path.write_text(json.dumps(valid_config(BASE)), encoding="utf-8")
    profile = tmp_path / "ssh.json"
    profile.write_text(json.dumps({"ssh_arguments": ["user@server"]}), encoding="utf-8")
    return cli.main(
        ["--config", str(config_path), command, "--ssh-profile", str(profile), *argv],
        runner=host,
        repository=CHECKOUT,
        steps=STEPS,
    )


def test_dry_run_prints_the_remote_commands_in_order_and_sends_nothing(tmp_path, capsys):
    host = FakeHost()

    assert _cli(tmp_path, "--commit", "HEAD", "--dry-run", host=host) == 0

    printed = json.loads(capsys.readouterr().out)
    assert host.commands == []
    assert printed["commit"] == head()
    assert printed["release_id"] == head_release_id()
    assert [c["phase"] for c in printed["commands"]] == [
        "preflight",
        "extract",
        "build",
        "build",
        "build",
        "step:step-a",
        "step:step-b",
        "guard",
        "switch",
        "compose",
        "prune",
    ]
    assert "AIRFLOW_IMAGE=cs-airflow:" in printed["commands"][8]["stdin"]


def test_cli_exits_2_naming_the_active_work_and_0_with_force(tmp_path, capsys):
    host = FakeHost(active_tasks=[RUNNING_TASK])

    assert _cli(tmp_path, "--commit", "HEAD", host=host) == 2
    assert "cs2_silver_duckdb.poll_window" in capsys.readouterr().err

    forced = FakeHost(active_tasks=[RUNNING_TASK])
    assert _cli(tmp_path, "--commit", "HEAD", "--force", host=forced) == 0
    assert "switched over active work" in capsys.readouterr().err


def test_cli_exits_1_when_a_build_fails(tmp_path, capsys):
    assert _cli(tmp_path, "--commit", "HEAD", host=FakeHost(fail_at="build")) == 1
    assert "remote command failed" in capsys.readouterr().err


# Release id, release.json and layers

LAYER_COMMIT = "a" * 40
STACK_ARGUMENTS = [
    "--stack-file",
    "private/stack/compose.yaml",
    "--stack-env",
    "private/stack/stack.env",
]
STACK_FILES = ("stack/compose.yaml", "stack/stack.env")


def layer_archive(
    files=("src/package/__init__.py",),
    *,
    commit: str | None = LAYER_COMMIT,
    mtime: int = 1_000_000_000,
    extra: tuple[tarfile.TarInfo, ...] = (),
    mode: str = "w",
) -> bytes:
    """What ``git archive`` writes: the commit in a global header, files dated at commit time."""
    buffer = io.BytesIO()
    headers = {} if commit is None else {"comment": commit}
    with tarfile.open(
        fileobj=buffer, mode=mode, format=tarfile.PAX_FORMAT, pax_headers=headers
    ) as archive:
        for name in files:
            data = b"content\n"
            info = tarfile.TarInfo(name)
            info.size, info.mtime = len(data), mtime
            archive.addfile(info, io.BytesIO(data))
        for info in extra:
            archive.addfile(info)
    return buffer.getvalue()


def _layer(tmp_path, data: bytes, name: str = "private") -> str:
    path = tmp_path / f"{name}.tar"
    path.write_bytes(data)
    return f"{name}={path}"


def _manifest_written(host: FakeHost) -> dict:
    """The ``release.json`` the last extraction writes before it publishes the release."""
    (command,) = [c for c in host.commands if "printf '%s' " in c and "tar -xf" in c]
    words = shlex.split(command)
    return json.loads(words[words.index("printf") + 2])


def test_a_delivery_with_a_layer_extracts_it_after_the_public_tree_and_before_the_builds(
    tmp_path,
):
    host = FakeHost()
    data = layer_archive()

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", _layer(tmp_path, data), host=host) == 0

    assert host.phases() == [
        "preflight",
        "extract",
        "layer:private",
        "build",
        "build",
        "build",
        "step-a",
        "step-b",
        "guard",
        "switch",
        "compose",
        "prune",
    ]
    assert host.inputs["layer:private"] == data
    release_id = host.current
    (public, layer) = [c for c in host.commands if "tar -xf" in c]
    assert f"tar -xf - -C {BASE}/releases/{release_id}.partial/private" in layer
    # The release appears, complete with its layers, only when the last archive is unpacked.
    assert "mv " not in public
    assert f"mv {BASE}/releases/{release_id}.partial {BASE}/releases/{release_id}" in layer


def test_release_json_without_layers_records_the_commit_and_the_release_id(config):
    host = FakeHost()

    delivery = _deliver(host, config)

    assert _manifest_written(host) == {
        "version": 2,
        "release_id": delivery.release_id,
        "commit": head(),
        "layers": {},
        "stack": {"compose_file": COMPOSE_FILE, "env_file": None},
    }


def test_release_json_records_the_commit_of_every_layer_and_the_stack(tmp_path):
    host = FakeHost()

    assert (
        _cli(
            tmp_path,
            "--commit",
            "HEAD",
            "--layer",
            _layer(tmp_path, layer_archive(STACK_FILES)),
            "--layer",
            _layer(tmp_path, layer_archive(commit="b" * 40), "extra"),
            *STACK_ARGUMENTS,
            host=host,
        )
        == 0
    )

    assert _manifest_written(host) == {
        "version": 2,
        "release_id": host.current,
        "commit": head(),
        "layers": {"private": LAYER_COMMIT, "extra": "b" * 40},
        "stack": {
            "compose_file": "private/stack/compose.yaml",
            "env_file": "private/stack/stack.env",
        },
    }


def test_the_commit_of_a_layer_is_read_from_a_real_git_archive(tmp_path):
    archive = subprocess.run(
        ["git", "-C", str(CHECKOUT), "archive", "--format=tar", "HEAD", "--", "lake_runs"],
        capture_output=True,
        check=True,
    ).stdout

    (layer,) = load_layers([_layer(tmp_path, archive)], reserved=release.RELEASE_PATHS)

    assert (layer.name, layer.commit, layer.commit_time) == ("private", head(), head_time())
    assert "lake_runs/launch.py" in layer.files


def test_release_ids_sort_by_their_newest_source_and_follow_the_content(tmp_path):
    def delivered(data: bytes) -> str:
        host = FakeHost()
        layer = _layer(tmp_path, data)
        assert _cli(tmp_path, "--commit", "HEAD", "--layer", layer, host=host) == 0
        return host.current

    newest = head_time() + 100
    older_layer = delivered(layer_archive(mtime=head_time() - 100))
    newer_layer = delivered(layer_archive(mtime=newest, commit="b" * 40))

    assert older_layer.startswith(f"{stamp(head_time())}-{head()[:12]}-")
    assert newer_layer.startswith(f"{stamp(newest)}-{head()[:12]}-")
    assert older_layer < newer_layer
    # The same sources are the same release; another layer commit is another one.
    assert delivered(layer_archive(mtime=head_time() - 100)) == older_layer
    assert delivered(layer_archive(mtime=head_time() - 100, commit="c" * 40)) != older_layer


@pytest.mark.parametrize("phase", ["extract", "layer:private"])
def test_a_failed_extraction_leaves_current_and_the_stack(tmp_path, capsys, phase):
    host = FakeHost(fail_at=phase)
    layer = _layer(tmp_path, layer_archive())

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", layer, host=host) == 1

    assert host.phases()[-1] == phase
    assert not {"guard", "switch", "compose", "prune"} & set(host.phases())
    assert "remote command failed" in capsys.readouterr().err


@pytest.mark.parametrize(
    "name",
    ["", "..", "a/b", "Private", "with space", "release.json", "silver", "deploy", "ml", "x;rm"],
)
def test_a_layer_name_outside_the_grammar_or_of_the_public_tree_is_refused(
    tmp_path, capsys, name
):
    host = FakeHost()
    argument = _layer(tmp_path, layer_archive()).replace("private=", f"{name}=", 1)

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", argument, host=host) == 2

    assert host.commands == []
    assert "layer" in capsys.readouterr().err


def test_a_layer_without_a_name_or_given_twice_is_refused(tmp_path):
    argument = _layer(tmp_path, layer_archive())
    for layers in ([argument.split("=", 1)[1]], [argument, argument]):
        host = FakeHost()
        options = [option for layer in layers for option in ("--layer", layer)]

        assert _cli(tmp_path, "--commit", "HEAD", *options, host=host) == 2
        assert host.commands == []


def _member(name: str, kind: bytes = tarfile.REGTYPE, link: str = "") -> tarfile.TarInfo:
    info = tarfile.TarInfo(name)
    info.type, info.linkname = kind, link
    return info


@pytest.mark.parametrize(
    "data",
    [
        layer_archive(extra=(_member("../escaped"),)),
        layer_archive(extra=(_member("src/../../escaped"),)),
        layer_archive(extra=(_member("/etc/escaped"),)),
        layer_archive(extra=(_member("link", tarfile.SYMTYPE, "/etc"),)),
        layer_archive(extra=(_member("link", tarfile.SYMTYPE, "src"),)),
        layer_archive(extra=(_member("link", tarfile.LNKTYPE, "src/package/__init__.py"),)),
        layer_archive(extra=(_member("device", tarfile.CHRTYPE),)),
        layer_archive(commit=None),
        layer_archive(commit="not-a-commit"),
        layer_archive(files=()),
        layer_archive(mode="w:gz"),
        b"not a tar archive",
    ],
    ids=[
        "parent",
        "inner-parent",
        "absolute",
        "absolute-symlink",
        "symlink",
        "hard-link",
        "device",
        "no-commit",
        "bad-commit",
        "empty",
        "compressed",
        "not-a-tar",
    ],
)
def test_a_layer_archive_that_is_not_a_plain_git_archive_is_refused(tmp_path, capsys, data):
    host = FakeHost()

    argument = _layer(tmp_path, data)

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", argument, host=host) == 2
    assert host.commands == []
    assert "private" in capsys.readouterr().err


def test_a_layer_archive_with_members_behind_a_damaged_block_is_refused(tmp_path, capsys):
    # Python's tarfile ends at a damaged header; GNU tar on the host would skip it and go on.
    plain, hidden = layer_archive(), layer_archive(files=("../escaped",))
    host = FakeHost()
    end_of_members = plain.index(b"content\n") + 512
    argument = _layer(tmp_path, plain[:end_of_members] + b"x" * 512 + hidden)

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", argument, host=host) == 2

    assert host.commands == []
    assert "private" in capsys.readouterr().err


def test_a_missing_layer_archive_is_refused(tmp_path, capsys):
    host = FakeHost()
    argument = f"private={tmp_path / 'absent.tar'}"

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", argument, host=host) == 2
    assert host.commands == []
    assert "absent.tar" in capsys.readouterr().err


# Stack definition


def test_a_supplied_stack_builds_its_own_image_and_starts_from_its_files(tmp_path):
    host = FakeHost()
    layer = _layer(tmp_path, layer_archive(STACK_FILES))

    assert (
        _cli(tmp_path, "--commit", "HEAD", "--layer", layer, *STACK_ARGUMENTS, host=host) == 0
    )

    assert host.phases() == [
        "preflight",
        "extract",
        "layer:private",
        "build",
        "build",
        "stack-build",
        "step-a",
        "step-b",
        "guard",
        "switch",
        "compose",
        "prune",
    ]
    release_id = host.current
    release_dir = f"{BASE}/releases/{release_id}"
    (build,) = [c for c in host.commands if phase_of(c) == "stack-build"]
    compose = (
        f"docker compose --project-name cs-platform-airflow "
        f"--env-file {release_dir}/private/stack/stack.env "
        f"--env-file {release_dir}/airflow-host.env "
        f"--file {release_dir}/private/stack/compose.yaml"
    )
    # Before the switch: the scheduler service the guard looks for, the build, the image.
    assert f"{compose} config --services | grep -qxF airflow-scheduler; " in build
    assert f"{compose} build; docker image inspect cs-airflow:{release_id}" in build
    assert f"cat > {release_dir}/airflow-host.env" in build
    assert f"AIRFLOW_IMAGE=cs-airflow:{release_id}\n".encode() in host.inputs["stack-build"]
    (up,) = [c for c in host.commands if phase_of(c) == "compose"]
    assert shlex.split(up) == [
        "docker",
        "compose",
        "--project-name",
        "cs-platform-airflow",
        "--env-file",
        f"{BASE}/current/private/stack/stack.env",
        "--env-file",
        f"{BASE}/airflow-host.env",
        "--file",
        f"{BASE}/current/private/stack/compose.yaml",
        "up",
        "--detach",
        "--remove-orphans",
        "--no-build",
    ]


@pytest.mark.parametrize("option", ["--stack-file", "--stack-env"])
@pytest.mark.parametrize(
    "path",
    [
        "/etc/compose.yaml",
        "../compose.yaml",
        "private/../../compose.yaml",
        "private/a compose.yaml",
        "private/$(touch x).yaml",
        "private/stack/absent.yaml",
        "",
    ],
)
def test_a_stack_path_outside_the_release_is_refused(tmp_path, capsys, option, path):
    host = FakeHost()
    layer = _layer(tmp_path, layer_archive(STACK_FILES))

    assert _cli(tmp_path, "--commit", "HEAD", "--layer", layer, option, path, host=host) == 2

    assert host.commands == []
    assert "stack" in capsys.readouterr().err


def test_a_stack_file_of_the_public_tree_is_found(tmp_path):
    host = FakeHost()
    stack = ["--stack-file", "platform_release/cli.py"]

    assert _cli(tmp_path, "--commit", "HEAD", *stack, "--dry-run", host=host) == 0


@pytest.mark.parametrize("options", [[], ["--force"], ["--dry-run"]])
def test_a_delivery_whose_default_compose_file_is_absent_from_the_commit_sends_nothing(
    tmp_path, capsys, options
):
    host = FakeHost()

    assert _cli(tmp_path, "--commit", WITHOUT_STACK, *options, host=host) == 2

    assert host.commands == []
    error = capsys.readouterr().err
    assert COMPOSE_FILE in error and "--stack-file" in error


def test_a_commit_without_the_default_compose_file_is_delivered_with_a_supplied_stack(tmp_path):
    host = FakeHost()
    layer = _layer(tmp_path, layer_archive(STACK_FILES))
    arguments = ["--commit", WITHOUT_STACK, "--layer", layer, *STACK_ARGUMENTS]

    assert _cli(tmp_path, *arguments, host=host) == 0

    assert host.phases()[-3:] == ["switch", "compose", "prune"]


def test_dry_run_covers_layers_and_a_supplied_stack(tmp_path, capsys):
    host = FakeHost()
    layer = _layer(tmp_path, layer_archive(STACK_FILES))

    arguments = ["--commit", "HEAD", "--layer", layer, *STACK_ARGUMENTS, "--dry-run"]
    assert _cli(tmp_path, *arguments, host=host) == 0

    printed = json.loads(capsys.readouterr().out)
    assert host.commands == []
    assert printed["layers"] == {"private": LAYER_COMMIT}
    commands = {c["phase"]: c for c in printed["commands"]}
    assert "partial/private" in commands["layer:private"]["command"]
    assert commands["layer:private"]["stdin"] == f"private layer at {LAYER_COMMIT}"
    assert "private/stack/compose.yaml build" in commands["stack-build"]["command"]
    assert "private/stack/compose.yaml up" in commands["compose"]["command"]
    assert printed["release_id"] in commands["switch"]["command"]


# Preflight


def _facts(**changes) -> str:
    return json.dumps({**valid_facts(BASE), **changes})


@pytest.mark.parametrize(
    "facts, named",
    [
        ("", "host provisioning"),
        ("not json", "host-facts.json"),
        ("[]", "host-facts.json"),
        (_facts(version=2), "version"),
        (_facts(extra=1), "extra"),
        (json.dumps({k: v for k, v in valid_facts(BASE).items() if k != "base_dir"}), "base_dir"),
        (_facts(base_dir="/srv/other"), "base_dir"),
        # Another documentation address than the configuration's ``airflow.bind_address``.
        (_facts(lan_bind_address="198.51.100.10"), "lan_bind_address"),
    ],
)
def test_the_preflight_refuses_a_host_that_disagrees_and_nothing_is_sent(
    tmp_path, capsys, facts, named
):
    for force in ([], ["--force"]):
        host = FakeHost(facts=facts)

        assert _cli(tmp_path, "--commit", "HEAD", *force, host=host) == 2

        assert host.phases() == ["preflight"]
        assert named in capsys.readouterr().err


def test_the_preflight_reads_the_facts_the_host_role_installed_under_base_dir(config):
    host = FakeHost()

    _deliver(host, config)

    assert f"cat {BASE}/config/host-facts.json" in host.commands[0]


# Activation


NEWER = "20261214t101500z-" + "b" * 12
EARLIER = "20261213t080000z-" + "c" * 12 + "-" + "d" * 12


def _manifest(release_id: str = EARLIER, **changes) -> str:
    return json.dumps(
        {
            "version": 2,
            "release_id": release_id,
            "commit": "c" * 40,
            "layers": {"private": LAYER_COMMIT},
            "stack": {"compose_file": COMPOSE_FILE, "env_file": None},
            **changes,
        }
    )


def _activate(tmp_path, release_id: str, *argv: str, host: FakeHost) -> int:
    return _cli(tmp_path, release_id, *argv, host=host, command="activate")


def test_activate_switches_to_the_release_and_recreates_the_stack_without_a_build(
    tmp_path, capsys
):
    host = FakeHost(manifests={EARLIER: _manifest()})

    assert _activate(tmp_path, EARLIER, host=host) == 0

    assert host.phases() == ["preflight", "release", "images", "guard", "switch", "compose"]
    assert f"ln -sfn {BASE}/releases/{EARLIER} {BASE}/current.partial" in host.commands[-2]
    env = host.inputs["switch"].decode("utf-8")
    assert f"AIRFLOW_IMAGE=cs-airflow:{EARLIER}\n" in env
    assert f"CS_PLATFORM_COMMIT={'c' * 40}\n" in env
    assert shlex.split(host.commands[-1]) == [
        "docker",
        "compose",
        "--project-name",
        "cs-platform-airflow",
        "--env-file",
        f"{BASE}/airflow-host.env",
        "--file",
        f"{BASE}/current/{COMPOSE_FILE}",
        "up",
        "--detach",
        "--remove-orphans",
        "--no-build",
    ]
    (images,) = [c for c in host.commands if phase_of(c) == "images"]
    for repository in ("cs-lake-silver", "cs-lake-gold", "cs-airflow"):
        assert f"{repository}:{EARLIER}" in images
    assert EARLIER in capsys.readouterr().out


def test_activate_starts_the_stack_the_release_was_delivered_with(tmp_path):
    stack = {"compose_file": "private/stack/compose.yaml", "env_file": "private/stack/stack.env"}
    host = FakeHost(manifests={EARLIER: _manifest(stack=stack)})

    assert _activate(tmp_path, EARLIER, host=host) == 0

    up = shlex.split(host.commands[-1])
    assert f"{BASE}/current/private/stack/compose.yaml" in up
    assert f"{BASE}/current/private/stack/stack.env" in up


def test_activate_takes_a_release_delivered_before_release_ids(tmp_path):
    host = FakeHost(manifests={OLD[0]: json.dumps({"version": 1, "commit": OLD[0]})})

    assert _activate(tmp_path, OLD[0], host=host) == 0

    assert f"AIRFLOW_IMAGE=cs-airflow:{OLD[0][:12]}\n".encode() in host.inputs["switch"]
    assert f"{BASE}/current/{COMPOSE_FILE}" in shlex.split(host.commands[-1])


def test_activate_refuses_a_release_id_the_host_does_not_have(tmp_path, capsys):
    host = FakeHost(manifests={EARLIER: _manifest()})

    assert _activate(tmp_path, NEWER, host=host) == 2

    assert host.phases() == ["preflight", "release"]
    assert NEWER in capsys.readouterr().err


@pytest.mark.parametrize(
    "release_id",
    ["", "..", "../x", "current", "20261214t101500z-bbbbbbbbbbbb; rm -rf /", "1" * 39],
)
def test_activate_refuses_a_text_that_is_no_release_id_and_sends_nothing(
    tmp_path, capsys, release_id
):
    host = FakeHost()

    assert _activate(tmp_path, release_id, host=host) == 2

    assert host.commands == []
    assert "release id" in capsys.readouterr().err


@pytest.mark.parametrize(
    "manifest",
    [
        "not json",
        _manifest(version=3),
        _manifest(release_id=NEWER),
        _manifest(commit="main"),
        _manifest(layers={"..": LAYER_COMMIT}),
        _manifest(stack={"compose_file": "../compose.yaml", "env_file": None}),
        json.dumps({"version": 1, "commit": "c" * 40}),
    ],
    ids=[
        "not-json",
        "version",
        "other-id",
        "commit",
        "layer",
        "stack-path",
        "old-manifest-under-a-new-id",
    ],
)
def test_activate_refuses_an_unusable_release_json(tmp_path, capsys, manifest):
    host = FakeHost(manifests={EARLIER: manifest})

    assert _activate(tmp_path, EARLIER, host=host) == 2

    assert host.phases() == ["preflight", "release"]
    assert "release.json" in capsys.readouterr().err


def test_activate_refuses_when_an_image_of_the_release_is_gone(tmp_path, capsys):
    host = FakeHost(
        manifests={EARLIER: _manifest()}, missing_images=[f"cs-lake-gold:{EARLIER}"]
    )

    assert _activate(tmp_path, EARLIER, host=host) == 2

    assert host.phases()[-1] == "images"
    assert f"cs-lake-gold:{EARLIER}" in capsys.readouterr().err


@pytest.mark.parametrize(
    "host_kwargs, code",
    [
        ({"active_tasks": [RUNNING_TASK]}, 2),
        ({"lake_runs": ["cs-lake-run-a"]}, 2),
        ({"fail_at": "guard"}, 1),
        ({"guard_output": ""}, 1),
    ],
)
def test_activate_cannot_skip_the_active_work_guard(tmp_path, capsys, host_kwargs, code):
    host = FakeHost(manifests={EARLIER: _manifest()}, **host_kwargs)

    assert _activate(tmp_path, EARLIER, host=host) == code

    assert host.phases()[-1] == "guard"
    error = capsys.readouterr().err
    assert "nothing switched" in error and "--force overrides" not in error


def test_activate_has_no_force_option(tmp_path):
    host = FakeHost(manifests={EARLIER: _manifest()})

    assert _activate(tmp_path, EARLIER, "--force", host=host) == 2
    assert host.commands == []


def test_activate_refuses_a_host_that_disagrees_with_the_configuration(tmp_path):
    host = FakeHost(manifests={EARLIER: _manifest()}, facts=_facts(base_dir="/srv/other"))

    assert _activate(tmp_path, EARLIER, host=host) == 2
    assert host.phases() == ["preflight"]


def test_activate_dry_run_reads_the_release_and_changes_nothing(tmp_path, capsys):
    host = FakeHost(manifests={EARLIER: _manifest()})

    assert _activate(tmp_path, EARLIER, "--dry-run", host=host) == 0

    assert host.phases() == ["preflight", "release"]
    printed = json.loads(capsys.readouterr().out)
    assert printed["release_id"] == EARLIER and printed["commit"] == "c" * 40
    assert [c["phase"] for c in printed["commands"]] == [
        "preflight",
        "release",
        "images",
        "guard",
        "switch",
        "compose",
    ]
    assert f"AIRFLOW_IMAGE=cs-airflow:{EARLIER}" in printed["commands"][4]["stdin"]


def test_pruning_removes_the_images_of_a_release_by_its_id(config):
    in_use_id = "20261201t000000z-" + "e" * 12
    unused_id = "20261202t000000z-" + "f" * 12
    releases = [(4.0, NEWER), (3.0, EARLIER), (2.0, OLD[1]), (1.0, OLD[0])]
    releases += [(0.5, in_use_id), (0.4, unused_id)]
    host = FakeHost(releases=releases, running_images=[f"cs-airflow:{in_use_id}"])

    delivery = _deliver(host, config)

    assert delivery.pruned == sorted([OLD[0], OLD[1], unused_id])
    (remove,) = [c for c in host.commands if phase_of(c) == "remove"]
    assert f"{BASE}/releases/{unused_id}" in remove
    for repository in ("cs-lake-silver", "cs-lake-gold", "cs-airflow"):
        assert f"{repository}:{unused_id}" in remove
        assert f"{repository}:{in_use_id}" not in remove


# Prepare scripts

SCRIPTS = ("scripts/runtime.sh", "scripts/binary.sh")
PREPARE = [
    "--prepare",
    "runtime=private/scripts/runtime.sh",
    "--prepare",
    "binary=private/scripts/binary.sh",
]


def _deliver_prepared(tmp_path, *argv: str, host: FakeHost) -> int:
    layer = _layer(tmp_path, layer_archive((*SCRIPTS, *STACK_FILES)))
    return _cli(tmp_path, "--commit", "HEAD", "--layer", layer, *argv, host=host)


@pytest.mark.parametrize(
    "stack_options, images",
    [([], ["build", "build", "build"]), (STACK_ARGUMENTS, ["build", "build", "stack-build"])],
    ids=["default-stack", "supplied-stack"],
)
def test_prepare_scripts_run_after_the_builds_and_steps_and_before_the_guard(
    tmp_path, stack_options, images
):
    host = FakeHost()

    assert _deliver_prepared(tmp_path, *stack_options, *PREPARE, host=host) == 0

    assert host.phases() == [
        "preflight",
        "extract",
        "layer:private",
        *images,
        "step-a",
        "step-b",
        "prepare:runtime.sh",
        "prepare:binary.sh",
        "guard",
        "switch",
        "compose",
        "prune",
    ]


def test_a_prepare_script_gets_the_new_release_the_base_directory_and_the_airflow_image(
    tmp_path,
):
    host = FakeHost()

    assert _deliver_prepared(tmp_path, *PREPARE, host=host) == 0

    release_id = host.current
    release_dir = f"{BASE}/releases/{release_id}"
    (command,) = [c for c in host.commands if phase_of(c) == "prepare:runtime.sh"]
    assert shlex.split(command) == [
        f"RELEASE_DIR={release_dir}",
        f"BASE_DIR={BASE}",
        f"AIRFLOW_IMAGE=cs-airflow:{release_id}",
        "sh",
        f"{release_dir}/private/scripts/runtime.sh",
        "<",
        "/dev/null",
    ]


def test_a_prepare_script_of_the_public_tree_needs_no_layer(tmp_path):
    host = FakeHost()
    prepare = ["--prepare", "secrets=gold/scripts/with_lake_secrets.sh"]

    assert _cli(tmp_path, "--commit", "HEAD", *prepare, host=host) == 0

    assert "prepare:with_lake_secrets.sh" in host.phases()


def test_a_failed_prepare_script_leaves_current_and_the_stack(tmp_path, capsys):
    host = FakeHost(fail_at="prepare:runtime.sh")

    assert _deliver_prepared(tmp_path, *PREPARE, host=host) == 1

    # The later script does not run either.
    assert host.phases()[-1] == "prepare:runtime.sh"
    assert not {"guard", "switch", "compose", "prune"} & set(host.phases())
    assert "remote command failed" in capsys.readouterr().err


def test_force_does_not_pass_over_a_failed_prepare_script(tmp_path):
    host = FakeHost(fail_at="prepare:binary.sh")

    assert _deliver_prepared(tmp_path, *PREPARE, "--force", host=host) == 1

    assert host.phases()[-1] == "prepare:binary.sh"


def test_a_prepare_option_adds_its_command_and_changes_no_other(tmp_path, capsys):
    def listed(*argv: str) -> list[dict]:
        assert _deliver_prepared(tmp_path, *argv, "--dry-run", host=host) == 0
        return json.loads(capsys.readouterr().out)["commands"]

    host = FakeHost()
    without = listed()
    prepared = listed("--prepare", "runtime=private/scripts/runtime.sh")

    assert host.commands == []
    (added,) = [c for c in prepared if c["phase"] == "step:runtime"]
    assert added["stdin"] is None
    assert phase_of(added["command"]) == "prepare:runtime.sh"
    assert [c for c in prepared if c != added] == without
    assert prepared[prepared.index(added) + 1]["phase"] == "guard"


@pytest.mark.parametrize(
    "path",
    [
        "/etc/prepare.sh",
        "../prepare.sh",
        "private/../../prepare.sh",
        "private/scripts/../scripts/runtime.sh",
        "private/a script.sh",
        "private/$(touch x).sh",
        "private/scripts/absent.sh",
        "private/scripts",
        "",
    ],
)
@pytest.mark.parametrize("options", [[], ["--dry-run"]], ids=["delivery", "dry-run"])
def test_a_prepare_script_outside_the_release_is_refused(tmp_path, capsys, options, path):
    host = FakeHost()

    assert _deliver_prepared(tmp_path, "--prepare", f"runtime={path}", *options, host=host) == 2

    assert host.commands == []
    assert "prepare script" in capsys.readouterr().err


@pytest.mark.parametrize(
    "arguments",
    [
        ["private/scripts/runtime.sh"],
        ["=private/scripts/runtime.sh"],
        ["Runtime=private/scripts/runtime.sh"],
        ["a b=private/scripts/runtime.sh"],
        ["x;rm=private/scripts/runtime.sh"],
        ["runtime=private/scripts/runtime.sh", "runtime=private/scripts/binary.sh"],
        # A registered step of the delivery has this name.
        ["step-a=private/scripts/runtime.sh"],
    ],
    ids=["no-name", "empty-name", "upper-case", "space", "shell", "twice", "registered-step"],
)
def test_a_prepare_argument_without_a_usable_name_is_refused(tmp_path, capsys, arguments):
    host = FakeHost()
    options = [option for argument in arguments for option in ("--prepare", argument)]

    assert _deliver_prepared(tmp_path, *options, host=host) == 2

    assert host.commands == []
    assert "prepare script" in capsys.readouterr().err


def test_activating_a_prepared_release_runs_no_script(tmp_path):
    delivered = FakeHost()
    assert _deliver_prepared(tmp_path, *PREPARE, host=delivered) == 0
    manifest = json.dumps(_manifest_written(delivered))
    host = FakeHost(manifests={delivered.current: manifest})

    assert _activate(tmp_path, delivered.current, host=host) == 0

    assert host.phases() == ["preflight", "release", "images", "guard", "switch", "compose"]


def test_activate_has_no_prepare_option(tmp_path):
    host = FakeHost(manifests={EARLIER: _manifest()})

    assert _activate(tmp_path, EARLIER, *PREPARE[:2], host=host) == 2
    assert host.commands == []
