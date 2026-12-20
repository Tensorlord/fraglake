"""Which host configuration ``platform_release`` reads: ``--config``, else ``CS_PLATFORM_HOST_CONFIG``."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from platform_release import cli
from platform_release.tests.conftest import REPO_ROOT
from platform_release.tests.host_configs import valid_config


def _config(tmp_path: Path, name: str, base_dir: str) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(valid_config(base_dir)), encoding="utf-8")
    return str(path)


def _dry_run(tmp_path: Path, repository: Path, *global_options: str) -> int:
    profile = tmp_path / "ssh.json"
    profile.write_text(json.dumps({"ssh_arguments": ["user@server"]}), encoding="utf-8")
    deliver = ["deliver", "--ssh-profile", str(profile), "--commit", "HEAD", "--dry-run"]
    return cli.main([*global_options, *deliver], repository=repository, steps=())


def _commands(capsys) -> str:
    return json.dumps(json.loads(capsys.readouterr().out)["commands"])


def test_the_variable_names_the_configuration_when_there_is_no_argument(
    tmp_path, monkeypatch, capsys, checkout
):
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", _config(tmp_path, "host.json", "/srv/from-variable"))

    assert _dry_run(tmp_path, checkout) == 0

    assert "/srv/from-variable/releases/" in _commands(capsys)


def test_the_argument_wins_over_the_variable(tmp_path, monkeypatch, capsys, checkout):
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", _config(tmp_path, "host.json", "/srv/from-variable"))
    named = _config(tmp_path, "argument.json", "/srv/from-argument")

    assert _dry_run(tmp_path, checkout, "--config", named) == 0

    commands = _commands(capsys)
    assert "/srv/from-argument/releases/" in commands
    assert "/srv/from-variable" not in commands


def test_without_argument_and_variable_the_delivery_is_refused_naming_both(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("CS_PLATFORM_HOST_CONFIG", raising=False)

    # Refused before the repository is read.
    assert _dry_run(tmp_path, REPO_ROOT) == 2

    error = capsys.readouterr().err
    assert "--config" in error
    assert "CS_PLATFORM_HOST_CONFIG" in error
