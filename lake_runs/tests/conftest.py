"""A host with a delivered release, secret files and a recording docker, under ``tmp_path``."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
for entry in (REPO_ROOT, REPO_ROOT / "common" / "src", REPO_ROOT / "gold"):
    sys.path.insert(0, str(entry))

from platform_release.tests.host_configs import valid_config  # noqa: E402

COMMIT = "0123456789abcdef0123456789abcdef01234567"


class FakeDocker:
    """Records every docker command; answers the queries of the launcher and of ``status``."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.running: list[str] = []
        self.containers: dict[str, dict] = {}
        self.missing_images: set[str] = set()
        self.run_error: str | None = None
        self.removed: list[str] = []

    def __call__(self, argv: list[str]) -> subprocess.CompletedProcess:
        self.calls.append(list(argv))
        code, out, err = 0, "", ""
        if argv[1:3] == ["image", "inspect"]:
            if argv[3] in self.missing_images:
                code, err = 1, "No such image"
        elif argv[1] == "ps" and "--all" not in argv:
            out = "\n".join(self.running)
        elif argv[1] == "ps" and "--format" in argv:
            assert "label=cs.lake-run" in argv, argv
            out = "\n".join(
                f"{run_id}\t{run_id}\t{self.container_status(run_id)}" for run_id in self.containers
            )
        elif argv[1] == "ps":
            run_id = next(a for a in argv if a.startswith("label=")).split("=", 2)[2]
            out = run_id if run_id in self.containers else ""
        elif argv[1] == "inspect":
            out = json.dumps(self.containers[argv[-1]])
        elif argv[1] == "rm":
            del self.containers[argv[2]]
            self.removed.append(argv[2])
        elif argv[1] == "run":
            if self.run_error:
                code, err = 125, self.run_error
            else:
                out = "container-id"
        else:
            raise AssertionError(f"unexpected docker command {argv}")
        return subprocess.CompletedProcess(argv, code, out, err)

    def container_status(self, run_id: str) -> str:
        """``.State.Status`` of docker: ``running``, ``exited``, ``created``, ``paused``, ..."""
        state = self.containers[run_id]
        return state.get("Status") or ("running" if state["Running"] else "exited")

    @property
    def run_calls(self) -> list[list[str]]:
        return [call for call in self.calls if call[1] == "run"]


class Host:
    def __init__(self, root: Path) -> None:
        self.base_dir = root / "cs-platform"
        self.release_dir = root / "release"
        self.release_dir.mkdir(parents=True)
        (self.release_dir / "release.json").write_text(
            json.dumps({"version": 1, "commit": COMMIT}), encoding="utf-8"
        )
        self.secrets_dir = self.base_dir / "secrets"
        self.secrets_dir.mkdir(parents=True)
        for name in ("ovh-s3.env", "identity-resolution.env", "gold-platform-pg.env"):
            path = self.secrets_dir / name
            path.write_text("# test\n", encoding="utf-8")
            os.chmod(path, 0o600)
        self.config_path = root / "host.json"
        self.config = valid_config(self.base_dir)
        self.write_config()
        self.docker = FakeDocker()

    def write_config(self) -> None:
        self.config_path.write_text(json.dumps(self.config), encoding="utf-8")

    def cli(self, *argv: str) -> int:
        from lake_runs import cli

        return cli.main(
            ["--config", str(self.config_path), *argv],
            docker=self.docker,
            release_dir=self.release_dir,
        )

    def runs(self) -> list[Path]:
        runs = self.base_dir / "lake-runs" / "runs"
        return sorted(runs.iterdir()) if runs.exists() else []

    def only_run(self) -> Path:
        (run,) = self.runs()
        return run


@pytest.fixture
def host(tmp_path: Path) -> Host:
    if os.name != "posix":
        pytest.skip("the launcher runs on a Linux host (file modes, user ids, flock)")
    return Host(tmp_path)
