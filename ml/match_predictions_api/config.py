"""Strict loader of the API's database target and of its two secrets.

The database target (host, port, database, user, sslmode) is configuration: it differs between the home server and a
test database.  It comes from a YAML file with a ``version`` field; every field is required, an unknown field is
refused, and nothing has a default in code.  The file is ``match_predictions_api.yaml`` in the directory named by
``CS_PLATFORM_CONFIG_DIR`` (see ``config/match_predictions_api.example.yaml``); an unset or unreadable one refuses the
start with a message naming the variable.  The two secrets come from the environment (on the home server from secret
files that docker compose reads): ``MATCH_PREDICTIONS_API_KEY``, the key every request must send in ``x-api-key``, and
``HLTV_ML_READER_PASSWORD``, the password of the read-only role.  A missing one refuses the start.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import yaml
from cs_platform_common.redaction import Secret

CONFIG_DIRECTORY_VARIABLE = "CS_PLATFORM_CONFIG_DIR"
CONFIG_FILE_NAME = "match_predictions_api.yaml"
SCHEMA_VERSION = 1
API_KEY_VARIABLE = "MATCH_PREDICTIONS_API_KEY"
READER_PASSWORD_VARIABLE = "HLTV_ML_READER_PASSWORD"
# A shorter key is guessable from the LAN; the provisioning script writes 64 hex digits.
MIN_API_KEY_LENGTH = 32
_MAX_PORT = 65535
# libpq sslmode values (closed grammar).
SSL_MODES = frozenset({"disable", "allow", "prefer", "require", "verify-ca", "verify-full"})
_HOST_PATTERN = re.compile(r"[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?")
_IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_TOP_LEVEL_FIELDS = frozenset({"version", "database"})
_DATABASE_FIELDS = frozenset({"host", "port", "database", "user", "sslmode"})


class ConfigurationError(ValueError):
    """The configuration file is missing a field, has an unknown one, or a value is malformed."""


class SecretsError(RuntimeError):
    """A secret variable is missing or malformed; the message names the variable, never a value."""


@dataclass(frozen=True)
class DatabaseTarget:
    """Where the published tables are read from; the password is not part of it."""

    host: str
    port: int
    database: str
    user: str
    sslmode: str


@dataclass(frozen=True)
class ApiSecrets:
    api_key: Secret
    reader_password: Secret


def config_path_from_environment(environ: Mapping[str, str]) -> Path:
    """The configuration file in the directory ``CS_PLATFORM_CONFIG_DIR`` names; refuse an unset or blank variable."""
    directory = environ.get(CONFIG_DIRECTORY_VARIABLE, "").strip()
    if not directory:
        raise ConfigurationError(f"{CONFIG_DIRECTORY_VARIABLE} is not set: it names the directory that holds "
                                 f"{CONFIG_FILE_NAME}")
    return Path(directory) / CONFIG_FILE_NAME


def load_config(path: Path) -> DatabaseTarget:
    """Read and validate the configuration file at ``path``."""
    try:
        document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except OSError as error:
        raise ConfigurationError(f"cannot read configuration {path}: {error.strerror}") from None
    except yaml.YAMLError as error:
        raise ConfigurationError(f"configuration {path} is not valid YAML: {error}") from None
    return parse_config(document)


def parse_config(document: Any) -> DatabaseTarget:
    """Validate a parsed configuration document."""
    _check_fields(document, _TOP_LEVEL_FIELDS, "configuration")
    version = document["version"]
    if type(version) is not int or version != SCHEMA_VERSION:
        raise ConfigurationError(f"version must be {SCHEMA_VERSION}, got {version!r}")
    database = document["database"]
    _check_fields(database, _DATABASE_FIELDS, "database")
    host = _text(database, "host")
    if not _HOST_PATTERN.fullmatch(host):
        raise ConfigurationError(f"database.host is not a host name or address: {host!r}")
    port = database["port"]
    if type(port) is not int or not 1 <= port <= _MAX_PORT:
        raise ConfigurationError(f"database.port must be an integer in 1-{_MAX_PORT}, got {port!r}")
    for name in ("database", "user"):
        if not _IDENTIFIER_PATTERN.fullmatch(_text(database, name)):
            raise ConfigurationError(f"database.{name} is not an identifier: {database[name]!r}")
    sslmode = _text(database, "sslmode")
    if sslmode not in SSL_MODES:
        raise ConfigurationError(f"database.sslmode must be one of {sorted(SSL_MODES)}, got {sslmode!r}")
    return DatabaseTarget(host=host, port=port, database=database["database"], user=database["user"],
                          sslmode=sslmode)


def secrets_from_environment(environ: Mapping[str, str]) -> ApiSecrets:
    """Read the API key and the reader password; refuse a missing, blank or short key."""
    missing = [name for name in (API_KEY_VARIABLE, READER_PASSWORD_VARIABLE) if not environ.get(name, "").strip()]
    if missing:
        raise SecretsError("missing required secret variable(s): " + ", ".join(missing))
    api_key = environ[API_KEY_VARIABLE].strip()
    if len(api_key) < MIN_API_KEY_LENGTH:
        raise SecretsError(f"{API_KEY_VARIABLE} must have at least {MIN_API_KEY_LENGTH} characters")
    return ApiSecrets(api_key=Secret(api_key), reader_password=Secret(environ[READER_PASSWORD_VARIABLE]))


def _check_fields(section: Any, expected: frozenset[str], where: str) -> None:
    if not isinstance(section, dict):
        raise ConfigurationError(f"{where} must be a mapping")
    missing = sorted(expected - section.keys())
    unknown = sorted(set(section) - expected)
    if missing:
        raise ConfigurationError(f"{where} is missing field(s): {', '.join(missing)}")
    if unknown:
        raise ConfigurationError(f"{where} has unknown field(s): {', '.join(map(str, unknown))}")


def _text(section: Mapping[str, Any], name: str) -> str:
    value = section[name]
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"database.{name} must be a non-empty string")
    return value
