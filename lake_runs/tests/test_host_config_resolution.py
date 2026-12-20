"""Which host configuration ``lake_runs`` reads: ``--config``, else ``CS_PLATFORM_HOST_CONFIG``."""

from __future__ import annotations

import json
from pathlib import Path

from lake_runs import cli
from lake_runs.tests.conftest import COMMIT
from platform_release.tests.host_configs import valid_config

# A dry run prints the container command and touches no file or docker: it runs on any platform.
DRY_RUN = ["start", "silver", "--scratch", "a", "--window", "2026-04-11", "--dry-run"]


def _config(tmp_path: Path, name: str, base_dir: str) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(valid_config(base_dir)), encoding="utf-8")
    return str(path)


def _run(tmp_path: Path, argv: list[str]) -> int:
    (tmp_path / "release.json").write_text(json.dumps({"version": 1, "commit": COMMIT}), encoding="utf-8")
    return cli.main(argv, release_dir=tmp_path)


def _mounted_silver_source(base_dir: str) -> str:
    return f"{Path(base_dir) / 'releases' / COMMIT / 'silver'}:"


def test_the_variable_names_the_configuration_when_there_is_no_argument(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", _config(tmp_path, "host.json", "/srv/from-variable"))

    assert _run(tmp_path, DRY_RUN) == 0

    argv = json.loads(capsys.readouterr().out)["docker"]
    assert any(a.startswith(_mounted_silver_source("/srv/from-variable")) for a in argv)


def test_the_argument_wins_over_the_variable(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", _config(tmp_path, "host.json", "/srv/from-variable"))
    named = _config(tmp_path, "argument.json", "/srv/from-argument")

    assert _run(tmp_path, ["--config", named, *DRY_RUN]) == 0

    argv = json.loads(capsys.readouterr().out)["docker"]
    assert any(a.startswith(_mounted_silver_source("/srv/from-argument")) for a in argv)
    assert not any(a.startswith(_mounted_silver_source("/srv/from-variable")) for a in argv)


def test_without_argument_and_variable_it_is_refused_naming_both(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("CS_PLATFORM_HOST_CONFIG", raising=False)

    assert _run(tmp_path, ["status"]) == 2

    error = capsys.readouterr().err
    assert "--config" in error
    assert "CS_PLATFORM_HOST_CONFIG" in error
