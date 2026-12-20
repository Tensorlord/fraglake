"""Configuration, secrets and start-up of the match predictions API (spec "API", "Configuration").

Expected behaviour from the spec: the database target comes from the API's own YAML with a ``version`` field and no
default in code, read from the directory ``CS_PLATFORM_CONFIG_DIR`` names (an unset or unreadable one refuses the start
naming the variable); the key comes from ``MATCH_PREDICTIONS_API_KEY`` and a missing key refuses the start.  Exit codes
follow the other ML commands (invalid configuration 2, missing credentials 1).
"""
from __future__ import annotations

import copy
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from match_predictions_api.__main__ import EXIT_INVALID_CONFIGURATION, EXIT_START_REFUSED, main  # noqa: E402
from match_predictions_api.config import (  # noqa: E402
    ConfigurationError, DatabaseTarget, SecretsError, load_config, parse_config, secrets_from_environment)

EXAMPLE_CONFIG = ML_ROOT / "match_predictions_api" / "config" / "match_predictions_api.example.yaml"

KEY = "k" * 40
PASSWORD = "reader-password-value"


def valid_document() -> dict[str, Any]:
    return {"version": 1, "database": {"host": "db.internal", "port": 5432, "database": "cs_platform",
                                       "user": "hltv_ml_reader", "sslmode": "disable"}}


def valid_environment() -> dict[str, str]:
    return {"MATCH_PREDICTIONS_API_KEY": KEY, "HLTV_ML_READER_PASSWORD": PASSWORD}


def test_valid_document_gives_the_target() -> None:
    assert parse_config(valid_document()) == DatabaseTarget("db.internal", 5432, "cs_platform", "hltv_ml_reader",
                                                            "disable")


def test_the_example_configuration_is_valid() -> None:
    target = load_config(EXAMPLE_CONFIG)
    assert (target.host, target.user) == ("192.0.2.10", "hltv_ml_reader")


def _without(path: tuple[str, ...]) -> dict[str, Any]:
    document = valid_document()
    section = document
    for name in path[:-1]:
        section = section[name]
    del section[path[-1]]
    return document


def _with(path: tuple[str, ...], value: Any) -> dict[str, Any]:
    document = copy.deepcopy(valid_document())
    section = document
    for name in path[:-1]:
        section = section[name]
    section[path[-1]] = value
    return document


@pytest.mark.parametrize("document", [
    pytest.param(_without(("version",)), id="no-version"),
    pytest.param(_without(("database",)), id="no-database"),
    *[pytest.param(_without(("database", name)), id=f"no-{name}")
      for name in ("host", "port", "database", "user", "sslmode")],
    pytest.param(_with(("extra",), 1), id="unknown-top-level-field"),
    pytest.param(_with(("database", "password"), "x"), id="password-in-file"),
    pytest.param(_with(("version",), 2), id="other-version"),
    pytest.param(_with(("version",), "1"), id="version-as-text"),
    pytest.param(_with(("database", "port"), 0), id="port-zero"),
    pytest.param(_with(("database", "port"), "5432"), id="port-as-text"),
    pytest.param(_with(("database", "host"), "db host"), id="host-with-space"),
    pytest.param(_with(("database", "user"), "reader;drop"), id="user-not-identifier"),
    pytest.param(_with(("database", "sslmode"), "on"), id="unknown-sslmode"),
    pytest.param(_with(("database",), "db.internal"), id="database-not-mapping"),
    pytest.param(None, id="empty-file"),
])
def test_invalid_document_is_refused(document: Any) -> None:
    with pytest.raises(ConfigurationError):
        parse_config(document)


def test_secrets_are_read_from_the_environment() -> None:
    secrets = secrets_from_environment(valid_environment())
    assert secrets.api_key.reveal() == KEY
    assert secrets.reader_password.reveal() == PASSWORD
    assert KEY not in repr(secrets) and PASSWORD not in repr(secrets)


@pytest.mark.parametrize("variable", ["MATCH_PREDICTIONS_API_KEY", "HLTV_ML_READER_PASSWORD"])
@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_secret_is_refused_by_name(variable: str, value: str | None) -> None:
    environment = valid_environment()
    if value is None:
        del environment[variable]
    else:
        environment[variable] = value
    with pytest.raises(SecretsError, match=variable):
        secrets_from_environment(environment)


def test_short_key_is_refused_without_its_value() -> None:
    environment = valid_environment() | {"MATCH_PREDICTIONS_API_KEY": "abc123"}
    with pytest.raises(SecretsError) as raised:
        secrets_from_environment(environment)
    assert "abc123" not in str(raised.value)


def _environment_with(tmp_path: Path, document: Any) -> dict[str, str]:
    """A valid environment whose configuration directory holds ``document``."""
    (tmp_path / "match_predictions_api.yaml").write_text(yaml.safe_dump(document), encoding="utf-8")
    return valid_environment() | {"CS_PLATFORM_CONFIG_DIR": str(tmp_path)}


@pytest.mark.parametrize("value", [None, "", "   "])
def test_main_refuses_an_unset_configuration_directory_by_name(value: str | None,
                                                               capsys: pytest.CaptureFixture[str]) -> None:
    served: list[Any] = []
    environment = valid_environment()
    if value is not None:
        environment["CS_PLATFORM_CONFIG_DIR"] = value
    code = main([], environ=environment, serve=served.append)
    assert code == EXIT_INVALID_CONFIGURATION and served == []
    assert "CS_PLATFORM_CONFIG_DIR is not set" in capsys.readouterr().err


def test_main_refuses_a_directory_without_the_file_naming_the_variable(tmp_path: Path,
                                                                       capsys: pytest.CaptureFixture[str]) -> None:
    served: list[Any] = []
    environment = valid_environment() | {"CS_PLATFORM_CONFIG_DIR": str(tmp_path)}
    code = main([], environ=environment, serve=served.append)
    assert code == EXIT_INVALID_CONFIGURATION and served == []
    error = capsys.readouterr().err
    assert "CS_PLATFORM_CONFIG_DIR" in error and "match_predictions_api.yaml" in error


def test_main_refuses_invalid_configuration_before_reading_secrets(tmp_path: Path) -> None:
    served: list[Any] = []
    environment = _environment_with(tmp_path, _with(("version",), 2))
    del environment["MATCH_PREDICTIONS_API_KEY"]
    code = main([], environ=environment, serve=served.append)
    assert code == EXIT_INVALID_CONFIGURATION and served == []


def test_main_refuses_to_start_without_the_key(tmp_path: Path) -> None:
    served: list[Any] = []
    environment = _environment_with(tmp_path, valid_document())
    del environment["MATCH_PREDICTIONS_API_KEY"]
    code = main([], environ=environment, serve=served.append)
    assert code == EXIT_START_REFUSED and served == []


def test_main_serves_the_app_and_logs_the_configuration_file_it_read(tmp_path: Path,
                                                                     capsys: pytest.CaptureFixture[str]) -> None:
    served: list[Any] = []
    code = main([], environ=_environment_with(tmp_path, valid_document()), serve=served.append)
    assert code == 0 and len(served) == 1
    assert str(tmp_path / "match_predictions_api.yaml") in capsys.readouterr().out
