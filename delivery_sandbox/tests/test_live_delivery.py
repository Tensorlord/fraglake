"""A real sandbox: up, a delivery of a tiny commit, down, and nothing is left (needs Docker).

The sandbox goes into pytest's temporary directory, whose drive needs the free space ``up`` asks
for (``--basetemp`` chooses another drive).
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from delivery_sandbox import cli, lifecycle
from platform_release import cli as release_cli
from platform_release.stack_definition import PROJECT
from platform_release.tests.host_configs import valid_config

# The least a delivery takes: the three images it builds and the compose file it starts. The stack is
# one client of the sandbox database that reads the delivered release.
TINY_COMMIT = {
    "silver/docker/Dockerfile": "FROM scratch\nCOPY docker/Dockerfile /marker\n",
    "pipeline/docker/Dockerfile.gold-dbt": "FROM scratch\nCOPY marker /marker\n",
    "pipeline/docker/Dockerfile.airflow": "FROM scratch\nCOPY marker /marker\n",
    "gold/marker": "gold\n",
    "pipeline/marker": "pipeline\n",
    "common/marker": "common\n",
    "lake_runs/marker": "delivered\n",
    "platform_release/marker": "platform_release\n",
    "deploy/marker": "deploy\n",
    "pipeline/docker-compose.airflow.yaml": """\
services:
  probe:
    image: postgres:17
    command: ["sleep", "infinity"]
    env_file:
      - ${CS_PLATFORM_BASE_DIR:?}/secrets/airflow.env
    volumes:
      - ${CS_PLATFORM_BASE_DIR:?}/current:/release:ro
    networks:
      - shared-pg
networks:
  shared-pg:
    name: shared-pg
    external: true
""",
}


def docker(*argv: str) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *argv], capture_output=True, text=True)


def has_linux_docker() -> bool:
    try:
        result = docker("version", "--format", "{{.Server.Os}}")
    except OSError:
        return False
    return result.returncode == 0 and result.stdout.strip() == "linux"


pytestmark = pytest.mark.skipif(not has_linux_docker(), reason="no Docker daemon for Linux")


def tiny_repository(path: Path) -> Path:
    for name, content in TINY_COMMIT.items():
        (path / name).parent.mkdir(parents=True, exist_ok=True)
        (path / name).write_text(content, encoding="utf-8", newline="\n")
    git = ["git", "-C", str(path)]
    identity = ["-c", "user.name=test", "-c", "user.email=test@users.noreply.github.com"]
    subprocess.run([*git, "init", "--quiet"], check=True)
    subprocess.run([*git, "add", "."], check=True, capture_output=True)
    subprocess.run([*git, *identity, "commit", "--quiet", "-m", "tiny"], check=True)
    return path


def test_up_a_delivery_of_a_tiny_commit_and_down_leave_nothing(tmp_path):
    source = tiny_repository(tmp_path / "source")
    template = tmp_path / "template.json"
    template.write_text(json.dumps(valid_config("/srv/data/cs-platform")), encoding="utf-8")
    directory = tmp_path / "a sandbox"
    names = None
    try:
        code = cli.main(["up", "--directory", str(directory), "--host-config", str(template)])
        names = lifecycle.Sandbox(directory).names()
        assert code == cli.EXIT_OK
        mounts = json.loads(docker("inspect", "--format", "{{json .Mounts}}", names.container).stdout)
        assert [(mount["Type"], mount["Name"]) for mount in mounts] == [("volume", names.volume)]
        profile = directory / lifecycle.PROFILE_FILE
        config = directory / lifecycle.CONFIG_FILE

        delivered = release_cli.main(
            ["--config", str(config), "deliver", "--ssh-profile", str(profile), "--commit", "HEAD"],
            repository=source,
        )

        assert delivered == release_cli.EXIT_OK
        ssh = ["ssh", *json.loads(profile.read_text())["ssh_arguments"]]
        probe = f"docker compose --project-name {PROJECT} ps --quiet probe"
        script = (
            f'set -eu; probe=$({probe}); docker exec "$probe" cat /release/lake_runs/marker; '
            'docker exec "$probe" sh -c '
            "'psql \"$AIRFLOW_CONN_PLATFORM_PG\" -Atc \"SELECT count(*) FROM sandbox.matches\"'"
        )
        seen = subprocess.run([*ssh, script], capture_output=True, text=True, check=True)
        assert seen.stdout.split() == ["delivered", "2"]
    finally:
        if names is not None:
            assert cli.main(["down", "--directory", str(directory)]) == cli.EXIT_OK

    assert docker("container", "inspect", names.container).returncode != 0
    assert docker("volume", "inspect", names.volume).returncode != 0
    assert docker("image", "inspect", names.image).returncode != 0
    assert list(directory.iterdir()) == []
