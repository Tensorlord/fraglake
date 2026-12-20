"""The sandbox without Docker: refusals, what it creates and removes, and what goes onto the host."""

from __future__ import annotations

import json
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from delivery_sandbox import cli, host_contents, lifecycle
from platform_release.host_config import load_config
from platform_release.tests.host_configs import valid_config

PLENTY = 500 * 2**30


class FakeDocker:
    """Answers ``docker``, ``ssh-keygen``, ``icacls`` and ``ssh`` like a healthy host; records calls."""

    def __init__(self, *, fail: tuple[str, ...] = ()) -> None:
        self.calls: list[list[str]] = []
        self.inputs: list[str] = []
        # The first words of a command that must fail.
        self.fail = fail

    def __call__(self, argv, *, input=None, capture=False):
        self.calls.append(list(argv))
        if input is not None:
            self.inputs.append(input.decode("utf-8"))
        failed = bool(self.fail) and tuple(argv[: len(self.fail)]) == self.fail
        return subprocess.CompletedProcess(argv, int(failed), self._answer(argv).encode(), b"boom")

    def _answer(self, argv) -> str:
        if argv[0] == "ssh-keygen":
            key = argv[argv.index("-f") + 1]
            for path, text in ((key, "private\n"), (f"{key}.pub", "ssh-ed25519 AAAA sandbox\n")):
                with open(path, "w", encoding="utf-8") as handle:
                    handle.write(text)
        if argv[:2] == ["docker", "version"]:
            return "linux\n"
        if argv[:2] == ["docker", "port"]:
            return "127.0.0.1:40022\n"
        if "stat" in argv:
            return "2375\n"
        if "{{.DockerRootDir}}" in argv:
            return "/var/lib/docker\n"
        if "/etc/ssh/ssh_host_ed25519_key.pub" in argv:
            return "ssh-ed25519 HOSTKEY root@sandbox\n"
        return ""


def disk(free: int):
    return lambda path: SimpleNamespace(free=free)


@pytest.fixture
def template(tmp_path):
    path = tmp_path / "template.json"
    path.write_text(json.dumps(valid_config("/srv/data/cs-platform")), encoding="utf-8")
    return path


def up(directory, template, docker, free: int = PLENTY) -> int:
    argv = ["up", "--directory", str(directory), "--host-config", str(template)]
    return cli.main(argv, runner=docker, disk_usage=disk(free))


def down(directory, docker) -> int:
    return cli.main(["down", "--directory", str(directory)], runner=docker)


def test_up_refuses_under_20_gb_free_and_creates_nothing(tmp_path, template, capsys):
    docker = FakeDocker()

    assert up(tmp_path / "box", template, docker, free=20 * 2**30 - 1) == cli.EXIT_REFUSED

    assert docker.calls == []
    assert not (tmp_path / "box").exists()
    assert "20 GB needed" in capsys.readouterr().err


def test_up_refuses_an_invalid_template_and_creates_nothing(tmp_path, template):
    document = json.loads(template.read_text())
    del document["airflow"]["port"]
    template.write_text(json.dumps(document))
    docker = FakeDocker()

    assert up(tmp_path / "box", template, docker) == cli.EXIT_REFUSED

    assert docker.calls == []
    assert not (tmp_path / "box").exists()


def test_up_refuses_a_directory_that_already_holds_a_sandbox(tmp_path, template):
    directory = tmp_path / "box"
    assert up(directory, template, FakeDocker()) == cli.EXIT_OK
    state = (directory / lifecycle.STATE_FILE).read_text()
    second = FakeDocker()

    assert up(directory, template, second) == cli.EXIT_REFUSED

    assert second.calls == []
    assert (directory / lifecycle.STATE_FILE).read_text() == state


def test_the_one_container_publishes_ssh_on_loopback_and_mounts_no_host_path(tmp_path, template):
    docker = FakeDocker()

    assert up(tmp_path / "box", template, docker) == cli.EXIT_OK

    (run,) = [call for call in docker.calls if call[:2] == ["docker", "run"]]
    assert run.count("--privileged") == 1
    assert [run[i + 1] for i, word in enumerate(run) if word == "--publish"] == ["127.0.0.1::22"]
    state = json.loads((tmp_path / "box" / lifecycle.STATE_FILE).read_text())
    mounts = [run[i + 1] for i, word in enumerate(run) if word in ("--volume", "-v", "--mount")]
    assert mounts == [f"{state['volume']}:/var/lib/docker"]
    assert not [call for call in docker.calls if call[:2] == ["docker", "cp"]]


def test_no_secret_of_the_sandbox_host_is_on_a_command_line(tmp_path, template):
    docker = FakeDocker()
    assert up(tmp_path / "box", template, docker) == cli.EXIT_OK
    stdin = "".join(docker.inputs)
    superuser = stdin.split("POSTGRES_PASSWORD=")[1].splitlines()[0]
    fernet = stdin.split("AIRFLOW__CORE__FERNET_KEY='")[1].split("'")[0]

    words = [word for call in docker.calls for word in call]

    assert not [word for word in words if superuser in word or fernet in word]


def test_up_writes_the_profile_platform_release_reads_and_down_leaves_nothing(tmp_path, template):
    directory = tmp_path / "box"
    docker = FakeDocker()
    assert up(directory, template, docker) == cli.EXIT_OK
    state = json.loads((directory / lifecycle.STATE_FILE).read_text())
    profile = json.loads((directory / lifecycle.PROFILE_FILE).read_text())
    assert profile == {
        "ssh_arguments": [
            "-F",
            (directory.resolve() / "ssh_config").as_posix(),
            "delivery-sandbox",
        ]
    }
    assert (directory / "known_hosts").read_text() == "[127.0.0.1]:40022 ssh-ed25519 HOSTKEY\n"
    assert load_config(directory / lifecycle.CONFIG_FILE).base_dir.as_posix() == "/srv/cs-platform"
    remove = FakeDocker()

    assert down(directory, remove) == cli.EXIT_OK

    removed = [call[1:] for call in remove.calls if "rm" in call]
    assert removed == [
        ["rm", "--force", "--volumes", state["container"]],
        ["volume", "rm", state["volume"]],
        ["image", "rm", state["image"]],
    ]
    assert list(directory.iterdir()) == []


def test_down_keeps_the_state_when_the_daemon_does_not_answer(tmp_path, template):
    directory = tmp_path / "box"
    assert up(directory, template, FakeDocker()) == cli.EXIT_OK
    silent = FakeDocker(fail=("docker", "version"))

    assert down(directory, silent) == cli.EXIT_REFUSED

    assert (directory / lifecycle.STATE_FILE).exists()
    assert not [call for call in silent.calls if "rm" in call]


def test_down_keeps_the_state_when_a_removal_fails(tmp_path, template):
    directory = tmp_path / "box"
    assert up(directory, template, FakeDocker()) == cli.EXIT_OK

    assert down(directory, FakeDocker(fail=("docker", "volume", "rm"))) == cli.EXIT_FAILED

    assert (directory / lifecycle.STATE_FILE).exists()


def test_down_after_a_failed_up_removes_what_was_created(tmp_path, template):
    directory = tmp_path / "box"
    assert up(directory, template, FakeDocker(fail=("docker", "build"))) == cli.EXIT_FAILED
    remove = FakeDocker(fail=("docker", "container", "inspect"))

    assert down(directory, remove) == cli.EXIT_OK

    assert [call[1] for call in remove.calls if "rm" in call] == ["volume", "image"]
    assert list(directory.iterdir()) == []


def test_down_without_a_sandbox_is_refused(tmp_path):
    docker = FakeDocker()

    assert down(tmp_path, docker) == cli.EXIT_REFUSED

    assert docker.calls == []


def test_the_sandbox_host_config_changes_only_what_describes_the_host():
    template = valid_config("/srv/data/cs-platform")

    config = host_contents.host_config(template, docker_gid=2375)

    changed_airflow = {
        key: value
        for key, value in config["airflow"].items()
        if value != template["airflow"][key]
    }
    assert changed_airflow == {"bind_address": "127.0.0.1", "docker_gid": 2375}
    assert (config["airflow"]["uid"], config["airflow"]["gid"]) == (1000, 1000)
    assert [key for key in config if config[key] != template[key]] == ["base_dir", "airflow"]
    assert config["base_dir"] == "/srv/cs-platform"


def test_the_host_facts_hold_the_keys_the_delivery_preflight_reads():
    assert host_contents.host_facts("/var/lib/docker") == {
        "version": 1,
        "base_dir": "/srv/cs-platform",
        "docker_data_root": "/var/lib/docker",
        "shared_pg_network": "shared-pg",
        "lan_bind_address": "127.0.0.1",
    }


@pytest.mark.skipif(shutil.which("ssh") is None, reason="needs the ssh client")
def test_ssh_reads_the_key_and_host_files_of_a_directory_with_a_space(tmp_path):
    directory = tmp_path / "a sandbox"
    directory.mkdir()
    config = directory / "ssh_config"
    config.write_text(lifecycle.ssh_config(directory, 40022), encoding="utf-8")

    result = subprocess.run(
        ["ssh", "-G", "-F", config.as_posix(), "delivery-sandbox"],
        capture_output=True,
        check=True,
        text=True,
    )

    resolved = dict(line.split(" ", 1) for line in result.stdout.splitlines() if " " in line)
    assert resolved["identityfile"] == (directory / "ssh_key").as_posix()
    assert resolved["userknownhostsfile"] == (directory / "known_hosts").as_posix()
    assert (resolved["hostname"], resolved["port"], resolved["user"]) == (
        "127.0.0.1",
        "40022",
        "deploy",
    )
