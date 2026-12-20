"""Bring a sandbox host up in a directory of its own and take it down again.

``up`` builds the image, starts one privileged container with a named volume for its Docker data,
puts the host layout and a throwaway Postgres into it and writes into the directory what a delivery
needs: an SSH key, the known host key, an ssh configuration, the SSH profile naming it and the host
configuration. The directory's state file names every Docker object created, and ``down`` removes
exactly those and the files. Nothing of the workstation is mounted into the sandbox.
"""

from __future__ import annotations

import getpass
import json
import os
import secrets
import shutil
import subprocess
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path

from delivery_sandbox import host_contents
from platform_release.host_config import load_config

# Free space the drive of the sandbox directory must have before an image or volume is created.
MINIMUM_FREE_BYTES = 20 * 2**30
POSTGRES_IMAGE = "postgres:17"
PREFIX = "cs-delivery-sandbox"
LABEL = f"{PREFIX}.directory"
STATE_FILE = "sandbox.json"
STATE_VERSION = 1
KEY_FILE = "ssh_key"
KNOWN_HOSTS_FILE = "known_hosts"
SSH_CONFIG_FILE = "ssh_config"
PROFILE_FILE = "ssh_profile.json"
CONFIG_FILE = "host_config.json"
# The host alias of the sandbox in its ssh_config.
SSH_HOST = "delivery-sandbox"
# What `down` removes from the directory besides the state file, which goes last.
WRITTEN_FILES = (
    KEY_FILE,
    f"{KEY_FILE}.pub",
    KNOWN_HOSTS_FILE,
    SSH_CONFIG_FILE,
    PROFILE_FILE,
    CONFIG_FILE,
)
_PACKAGE = Path(__file__).resolve().parent
_WAIT_SECONDS = 120

Runner = Callable[..., subprocess.CompletedProcess]


class SandboxError(RuntimeError):
    """A Docker or SSH step failed."""


class RefusedError(SandboxError):
    """The request cannot be carried out as asked; nothing was created or removed."""


def run_command(
    argv: list[str], *, input: bytes | None = None, capture: bool = False
) -> subprocess.CompletedProcess:
    return subprocess.run(argv, input=input, capture_output=capture)


@dataclass(frozen=True)
class Names:
    """The Docker objects of one sandbox."""

    container: str
    volume: str
    image: str

    @classmethod
    def new(cls) -> Names:
        suffix = secrets.token_hex(4)
        return cls(f"{PREFIX}-{suffix}", f"{PREFIX}-{suffix}-docker", f"{PREFIX}:{suffix}")


def check_free_space(directory: Path, disk_usage=shutil.disk_usage) -> None:
    existing = next(path for path in (directory, *directory.parents) if path.exists())
    free = disk_usage(existing).free
    if free < MINIMUM_FREE_BYTES:
        raise RefusedError(
            f"only {free / 2**30:.1f} GB free on the drive of {directory}, "
            f"{MINIMUM_FREE_BYTES // 2**30} GB needed; nothing was created"
        )


def container_arguments(names: Names, directory: Path) -> list[str]:
    """``docker run`` arguments: SSH on a free loopback port, one named volume, no host path."""
    return [
        "run",
        "--detach",
        "--privileged",
        "--name",
        names.container,
        "--hostname",
        "delivery-sandbox",
        "--label",
        f"{LABEL}={directory}",
        "--publish",
        "127.0.0.1::22",
        "--volume",
        f"{names.volume}:/var/lib/docker",
        names.image,
    ]


def ssh_config(directory: Path, port: int) -> str:
    """The ssh client configuration of the sandbox: its own key and known host key."""

    def path(name: str) -> str:
        # Quoted for a space; '%' starts a token in these two options.
        return '"' + (directory / name).as_posix().replace("%", "%%") + '"'

    options = {
        "HostName": "127.0.0.1",
        "Port": str(port),
        "User": host_contents.USER,
        "IdentityFile": path(KEY_FILE),
        "IdentitiesOnly": "yes",
        "UserKnownHostsFile": path(KNOWN_HOSTS_FILE),
        "StrictHostKeyChecking": "yes",
        "BatchMode": "yes",
    }
    lines = "".join(f"    {name} {value}\n" for name, value in options.items())
    return f"Host {SSH_HOST}\n{lines}"


def ssh_arguments(directory: Path) -> list[str]:
    """Arguments of ``ssh`` for the sandbox. ``-F`` leaves every other configuration out."""
    # Options go into the file: ssh clients on Windows differ in how they read quotes in arguments.
    return ["-F", (directory / SSH_CONFIG_FILE).as_posix(), SSH_HOST]


class Sandbox:
    """The sandbox of one directory."""

    def __init__(
        self,
        directory: Path,
        runner: Runner = run_command,
        disk_usage=shutil.disk_usage,
    ) -> None:
        self.directory = directory.resolve()
        self._runner = runner
        self._disk_usage = disk_usage

    # -- commands ---------------------------------------------------------------------------------

    def _run(self, argv: list[str]) -> None:
        """Run with output on this terminal; raise when it fails."""
        if self._runner(argv).returncode != 0:
            raise SandboxError(f"failed: {' '.join(argv)}")

    def _query(self, argv: list[str], input: bytes | None = None) -> str:
        result = self._runner(argv, input=input, capture=True)
        if result.returncode != 0:
            error = (result.stderr or b"").decode("utf-8", errors="replace").strip()
            raise SandboxError(f"failed: {' '.join(argv)}: {error}")
        return (result.stdout or b"").decode("utf-8", errors="replace").strip()

    def _succeeds(self, argv: list[str]) -> bool:
        return self._runner(argv, capture=True).returncode == 0

    def _inside(self, names: Names, *argv: str, input: bytes | None = None) -> str:
        """Run a command in the sandbox container."""
        options = ["--interactive"] if input is not None else []
        return self._query(["docker", "exec", *options, names.container, *argv], input=input)

    def _wait(self, what: str, names: Names, *argv: str) -> None:
        deadline = time.monotonic() + _WAIT_SECONDS
        while not self._succeeds(["docker", "exec", names.container, *argv]):
            if time.monotonic() > deadline:
                self._runner(["docker", "logs", "--tail", "50", names.container])
                raise SandboxError(f"{what} did not become ready in {_WAIT_SECONDS} s")
            time.sleep(1)

    def _require_docker(self) -> None:
        try:
            system = self._query(["docker", "version", "--format", "{{.Server.Os}}"])
        except (SandboxError, OSError) as exc:
            raise RefusedError(f"the Docker daemon does not answer: {exc}") from exc
        if system != "linux":
            raise RefusedError("the sandbox needs a Docker daemon that runs Linux containers")

    # -- up ---------------------------------------------------------------------------------------

    def up(self, template_config: Path) -> None:
        state_file = self.directory / STATE_FILE
        if state_file.exists():
            raise RefusedError(f"a sandbox already exists in {self.directory}: run down first")
        # An invalid template is refused before anything is created.
        load_config(template_config)
        template = json.loads(Path(template_config).read_text(encoding="utf-8"))
        check_free_space(self.directory, self._disk_usage)
        self._require_docker()

        self.directory.mkdir(parents=True, exist_ok=True)
        names = Names.new()
        # Written first: whatever fails below, down knows what to remove.
        state = {"version": STATE_VERSION, **asdict(names)}
        state_file.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")

        label = f"{LABEL}={self.directory}"
        self._run(
            ["docker", "build", "--tag", names.image, "--label", label, str(_PACKAGE / "image")]
        )
        self._query(["docker", "volume", "create", "--label", label, names.volume])
        self._query(["docker", *container_arguments(names, self.directory)])
        self._wait("the sandbox's Docker daemon", names, "docker", "info")
        self._set_up_host(names, template)
        self._write_access(names)

    def _set_up_host(self, names: Names, template: dict) -> None:
        docker_gid = int(self._inside(names, "stat", "-c", "%g", "/var/run/docker.sock"))
        data_root = self._inside(names, "docker", "info", "--format", "{{.DockerRootDir}}")
        config = host_contents.host_config(template, docker_gid)
        config_file = self.directory / CONFIG_FILE
        config_file.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
        load_config(config_file)
        passwords = host_contents.Passwords()
        base, user = host_contents.BASE_DIR, host_contents.USER

        owned = [str(base), *(str(base / name) for name in host_contents.SUBDIRECTORIES)]
        self._make_directories(names, user, user, "0755", *owned)
        self._make_directories(
            names, user, user, "0700", str(base / "secrets"), f"/home/{user}/.ssh"
        )
        role_directory = str(host_contents.HOST_ROLE_FILE.parent)
        self._make_directories(names, "root", user, "0750", role_directory)
        superuser_directory = str(host_contents.SUPERUSER_ENV_FILE.parent)
        self._make_directories(names, "root", "root", "0700", superuser_directory)
        facts = host_contents.host_facts(data_root)
        for file in host_contents.files(config, facts, passwords):
            self._write_inside(names, str(file.path), file.content, file.owner, file.mode)
        self._start_database(names, passwords)

    def _make_directories(
        self, names: Names, owner: str, group: str, mode: str, *paths: str
    ) -> None:
        self._inside(names, "install", "-d", "-o", owner, "-g", group, "-m", mode, *paths)

    def _write_inside(self, names: Names, path: str, content: str, owner: str, mode: str) -> None:
        # The content goes over standard input, so no secret is on a command line.
        self._inside(
            names,
            *("install", "-o", owner, "-g", owner, "-m", mode, "/dev/stdin", path),
            input=content.encode("utf-8"),
        )

    def _start_database(self, names: Names, passwords: host_contents.Passwords) -> None:
        shared_pg = host_contents.SHARED_PG
        port = host_contents.SHARED_PG_PORT
        self._inside(names, "docker", "network", "create", shared_pg)
        self._inside(
            names,
            *("docker", "run", "--detach", "--restart", "unless-stopped"),
            *("--name", shared_pg, "--network", shared_pg),
            *("--publish", f"127.0.0.1:{port}:{port}"),
            *("--env-file", str(host_contents.SUPERUSER_ENV_FILE)),
            POSTGRES_IMAGE,
        )
        # Over TCP: the temporary server of the image's first start listens on its socket only.
        self._wait(
            "the database",
            names,
            *("docker", "exec", shared_pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"),
        )
        fixture = (_PACKAGE / "fixture_schema.sql").read_text(encoding="utf-8")
        self._inside(
            names,
            *("docker", "exec", "--interactive", shared_pg),
            *("psql", "--quiet", "--set", "ON_ERROR_STOP=1", "-U", "postgres"),
            input=host_contents.database_sql(passwords, fixture).encode("utf-8"),
        )

    def _write_access(self, names: Names) -> None:
        key = self.directory / KEY_FILE
        self._query(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", names.container, "-f", str(key)]
        )
        if os.name == "nt":
            # Windows OpenSSH refuses a private key that inherits access for other accounts.
            self._query(
                ["icacls", str(key), "/inheritance:r", "/grant:r", f"{getpass.getuser()}:F"]
            )
        user = host_contents.USER
        public_key = Path(f"{key}.pub").read_text(encoding="utf-8")
        self._write_inside(names, f"/home/{user}/.ssh/authorized_keys", public_key, user, "0600")
        published = self._query(["docker", "port", names.container, "22/tcp"])
        port = int(published.splitlines()[0].rsplit(":", 1)[1])
        algorithm, host_key = self._inside(
            names, "cat", "/etc/ssh/ssh_host_ed25519_key.pub"
        ).split()[:2]
        (self.directory / KNOWN_HOSTS_FILE).write_text(
            f"[127.0.0.1]:{port} {algorithm} {host_key}\n", encoding="utf-8", newline="\n"
        )
        (self.directory / SSH_CONFIG_FILE).write_text(
            ssh_config(self.directory, port), encoding="utf-8", newline="\n"
        )
        arguments = ssh_arguments(self.directory)
        (self.directory / PROFILE_FILE).write_text(
            json.dumps({"ssh_arguments": arguments}, indent=2) + "\n", encoding="utf-8"
        )
        self._query(["ssh", *arguments, "true"])

    # -- down -------------------------------------------------------------------------------------

    def names(self) -> Names:
        try:
            state = json.loads((self.directory / STATE_FILE).read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise RefusedError(f"no sandbox in {self.directory}") from exc
        return Names(state["container"], state["volume"], state["image"])

    def down(self) -> None:
        names = self.names()
        # A daemon that does not answer must not look like one with nothing left to remove.
        self._require_docker()
        for kind, name, remove in (
            ("container", names.container, ["rm", "--force", "--volumes"]),
            ("volume", names.volume, ["volume", "rm"]),
            ("image", names.image, ["image", "rm"]),
        ):
            if self._succeeds(["docker", kind, "inspect", name]):
                self._query(["docker", *remove, name])
        for file in (*WRITTEN_FILES, STATE_FILE):
            (self.directory / file).unlink(missing_ok=True)
