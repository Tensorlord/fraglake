"""The match winner DAG tasks (pipeline/dags/tasks/match_winner_tasks.py) run this package's CLI: their arguments
parse with the CLI's own parser and select the configuration in ``CS_PLATFORM_CONFIG_DIR``; the module's deployment
settings come from environment variables without defaults."""
from __future__ import annotations

import importlib.util
import sys
from datetime import date, time
from pathlib import Path

import pytest

ML_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_DIR))

from match_winner_model.__main__ import EXIT_INVALID_CONFIGURATION, _parser, main  # noqa: E402

DAG_COMMANDS_PATH = ML_DIR.parent / "pipeline" / "dags" / "tasks" / "match_winner_tasks.py"


def dag_commands():
    spec = importlib.util.spec_from_file_location("match_winner_dag_commands", DAG_COMMANDS_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def config_dir(tmp_path, monkeypatch) -> Path:
    directory = tmp_path / "config"
    monkeypatch.setenv("CS_PLATFORM_CONFIG_DIR", str(directory))
    return directory


@pytest.mark.parametrize("command", ["daily", "fit-monthly"])
def test_dag_arguments_parse_with_the_config_of_the_config_directory(command, config_dir):
    arguments = _parser().parse_args(dag_commands().cli_arguments(command, "2026-09-20"))

    assert arguments.command == command
    assert arguments.as_of == date(2026, 9, 20)
    assert arguments.config == config_dir / "match_winner.yaml"


@pytest.mark.parametrize("command", ["daily", "fit-monthly"])
def test_the_cli_reads_the_config_of_the_config_directory(command, config_dir, monkeypatch, capsys):
    monkeypatch.chdir(ML_DIR)  # the DAG task's working directory

    def context_factory(config, name):
        pytest.fail("there is no configuration file to build a context from")

    exit_code = main(dag_commands().cli_arguments(command, "2026-09-20"), context_factory=context_factory)

    assert exit_code == EXIT_INVALID_CONFIGURATION
    assert str(config_dir / "match_winner.yaml") in capsys.readouterr().err


def test_feed_settings_come_from_their_variables(monkeypatch):
    monkeypatch.setenv("CS_PLATFORM_UPCOMING_FEED_DAG_ID", "sample_upcoming_feed")
    monkeypatch.setenv("CS_PLATFORM_UPCOMING_FEED_RUN_TIME", "04:30")

    assert dag_commands().upcoming_feed_dag_id() == "sample_upcoming_feed"
    assert dag_commands().upcoming_feed_run_time() == time(4, 30)


@pytest.mark.parametrize("value", [None, ""], ids=["unset", "empty"])
@pytest.mark.parametrize(
    ("variable", "reader"),
    [
        ("CS_PLATFORM_CONFIG_DIR", "production_config"),
        ("CS_PLATFORM_UPCOMING_FEED_DAG_ID", "upcoming_feed_dag_id"),
        ("CS_PLATFORM_UPCOMING_FEED_RUN_TIME", "upcoming_feed_run_time"),
    ],
)
def test_a_missing_variable_is_refused_by_name(variable, reader, value, monkeypatch):
    if value is None:
        monkeypatch.delenv(variable, raising=False)
    else:
        monkeypatch.setenv(variable, value)

    with pytest.raises(ValueError, match=variable):
        getattr(dag_commands(), reader)()


@pytest.mark.parametrize(
    ("variable", "reader", "value"),
    [
        ("CS_PLATFORM_CONFIG_DIR", "production_config", "relative/config"),
        ("CS_PLATFORM_UPCOMING_FEED_RUN_TIME", "upcoming_feed_run_time", "5 o'clock"),
        ("CS_PLATFORM_UPCOMING_FEED_RUN_TIME", "upcoming_feed_run_time", "24:00"),
    ],
)
def test_a_malformed_variable_is_refused_by_name(variable, reader, value, monkeypatch):
    monkeypatch.setenv(variable, value)

    with pytest.raises(ValueError, match=variable):
        getattr(dag_commands(), reader)()
