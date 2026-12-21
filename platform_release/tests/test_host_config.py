"""Host configuration: every value is required and checked, none has a default in code."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from platform_release.host_config import ConfigError, load_config, load_host_config
from platform_release.tests.conftest import REPO_ROOT
from platform_release.tests.host_configs import valid_config


def _load(tmp_path: Path, document: dict):
    path = tmp_path / "host.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return load_config(path)


def _document() -> dict:
    return valid_config("/srv/data/cs-platform")


def _changed(path: list[str], value) -> dict:
    document = copy.deepcopy(_document())
    target = document
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return document


def test_a_valid_configuration_loads(tmp_path):
    config = _load(tmp_path, _document())

    assert config.base_dir.as_posix() == "/srv/data/cs-platform"
    assert config.resources["gold"].duckdb_memory_limit == "6GB"
    assert config.release_retention == 3
    assert config.gold_dbt_threads == 4
    assert config.airflow.bind_address == "192.0.2.10"
    assert (config.airflow.uid, config.airflow.gid, config.airflow.docker_gid) == (1000, 1000, 107)
    assert config.airflow.memory["scheduler"] == "3g"
    assert (config.airflow.parallelism, config.airflow.max_active_tasks_per_dag) == (8, 4)


def test_the_number_of_concurrent_runs_is_the_one_the_file_names(tmp_path):
    assert _load(tmp_path, _changed(["max_concurrent_runs"], 2)).max_concurrent_runs == 2


def test_the_example_configuration_loads_and_holds_placeholders():
    # The loader refuses a missing or unknown key, so loading proves the example has the full key set.
    config = load_config(REPO_ROOT / "deploy" / "hosts" / "home_server.example.json")

    assert config.base_dir.as_posix() == "/srv/cs-platform"
    assert config.airflow.bind_address == "192.0.2.10"


@pytest.mark.parametrize(
    "path, value",
    [
        (["version"], 2),
        (["base_dir"], "relative/dir"),
        (["base_dir"], ""),
        (["base_dir"], "/srv/with:colon"),
        (["docker_network"], "bad network"),
        (["docker_network"], None),
        (["release_retention"], 0),
        (["release_retention"], "3"),
        (["release_retention"], True),
        (["max_concurrent_runs"], 0),
        (["max_concurrent_runs"], 9),
        (["max_concurrent_runs"], "2"),
        (["max_concurrent_runs"], True),
        (["max_concurrent_runs"], None),
        (["resources", "silver", "duckdb_threads"], 0),
        (["resources", "silver", "duckdb_threads"], True),
        (["resources", "silver", "duckdb_memory_limit"], "lots"),
        (["resources", "silver", "duckdb_memory_limit"], "10GB"),
        (["resources", "gold", "container_memory"], "9GB"),
        (["resources", "gold", "container_memory"], "5g"),
        (["resources", "replay"], None),
        (["gold_dbt_threads"], 0),
        (["gold_dbt_threads"], "4"),
        (["gold_dbt_threads"], True),
        (["gold_dbt_threads"], None),
        (["airflow", "bind_address"], "0.0.0.0"),
        (["airflow", "bind_address"], "my-server"),
        (["airflow", "bind_address"], 192),
        (["airflow", "port"], 0),
        (["airflow", "port"], "8081"),
        (["airflow", "uid"], 0),
        (["airflow", "gid"], -1),
        (["airflow", "docker_gid"], "107"),
        (["airflow", "memory", "scheduler"], "3GB"),
        (["airflow", "memory", "triggerer"], 512),
        (["airflow", "parallelism"], 0),
        (["airflow", "max_active_tasks_per_dag"], 0),
    ],
)
def test_an_invalid_value_is_refused_naming_its_key(tmp_path, path, value):
    with pytest.raises(ConfigError, match=path[-1]):
        _load(tmp_path, _changed(path, value))


@pytest.mark.parametrize(
    "path",
    [
        ["base_dir"],
        ["docker_network"],
        ["release_retention"],
        ["max_concurrent_runs"],
        ["resources", "gold", "container_memory"],
        ["gold_dbt_threads"],
        ["airflow"],
        ["airflow", "bind_address"],
        ["airflow", "docker_gid"],
        ["airflow", "memory", "dag_processor"],
    ],
)
def test_a_missing_value_is_refused_naming_its_key(tmp_path, path):
    document = copy.deepcopy(_document())
    target = document
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]

    with pytest.raises(ConfigError, match=path[-1]):
        _load(tmp_path, document)


@pytest.mark.parametrize(
    "path, key",
    [
        (["resources", "silver"], "memory"),
        (["airflow", "memory"], "worker"),
        (["airflow"], "executor"),
        ([], "ranking_db"),
    ],
)
def test_an_unknown_key_is_refused(tmp_path, path, key):
    document = copy.deepcopy(_document())
    target = document
    for name in path:
        target = target[name]
    target[key] = {} if key == "ranking_db" else "x"

    with pytest.raises(ConfigError, match=key):
        _load(tmp_path, document)


@pytest.mark.parametrize("content", ["not json", "[]"])
def test_a_file_that_is_not_a_json_object_is_refused(tmp_path, content):
    path = tmp_path / "host.json"
    path.write_text(content, encoding="utf-8")

    with pytest.raises(ConfigError):
        load_config(path)


def _write(path: Path, document: dict) -> str:
    path.write_text(json.dumps(document), encoding="utf-8")
    return str(path)


def test_the_argument_wins_over_the_variable(tmp_path):
    named = _write(tmp_path / "argument.json", valid_config("/srv/from-argument"))
    ambient = _write(tmp_path / "variable.json", valid_config("/srv/from-variable"))

    path, config = load_host_config(named, {"CS_PLATFORM_HOST_CONFIG": ambient})

    assert path == named
    assert config.base_dir.as_posix() == "/srv/from-argument"


def test_the_variable_names_the_file_when_there_is_no_argument(tmp_path):
    ambient = _write(tmp_path / "variable.json", valid_config("/srv/from-variable"))

    path, config = load_host_config(None, {"CS_PLATFORM_HOST_CONFIG": ambient})

    assert path == ambient
    assert config.base_dir.as_posix() == "/srv/from-variable"


@pytest.mark.parametrize("environ", [{}, {"CS_PLATFORM_HOST_CONFIG": ""}])
def test_without_argument_and_variable_the_error_names_both(environ):
    with pytest.raises(ConfigError) as raised:
        load_host_config(None, environ)

    assert "--config" in str(raised.value)
    assert "CS_PLATFORM_HOST_CONFIG" in str(raised.value)


def test_an_unreadable_file_named_by_the_variable_is_reported_with_the_variable(tmp_path):
    missing = str(tmp_path / "absent.json")

    with pytest.raises(ConfigError) as raised:
        load_host_config(None, {"CS_PLATFORM_HOST_CONFIG": missing})

    assert "CS_PLATFORM_HOST_CONFIG" in str(raised.value)
    assert "cannot read" in str(raised.value) and "absent.json" in str(raised.value)


def test_an_unknown_key_in_the_file_named_by_the_variable_is_refused_naming_both(tmp_path):
    ambient = _write(tmp_path / "variable.json", {**_document(), "ranking_db": {}})

    with pytest.raises(ConfigError) as raised:
        load_host_config(None, {"CS_PLATFORM_HOST_CONFIG": ambient})

    assert "CS_PLATFORM_HOST_CONFIG" in str(raised.value)
    assert "ranking_db" in str(raised.value)


def test_an_unreadable_argument_is_not_replaced_by_the_variable(tmp_path):
    ambient = _write(tmp_path / "variable.json", _document())

    with pytest.raises(ConfigError) as raised:
        load_host_config(str(tmp_path / "absent.json"), {"CS_PLATFORM_HOST_CONFIG": ambient})

    assert "CS_PLATFORM_HOST_CONFIG" not in str(raised.value)


def test_the_process_environment_is_read_by_default(tmp_path, monkeypatch):
    ambient = _write(tmp_path / "variable.json", _document())
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", ambient)

    path, _ = load_host_config(None)

    assert path == ambient
