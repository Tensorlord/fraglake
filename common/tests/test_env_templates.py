"""Tracked env templates hold no secret value.

Secret values live outside the repository (a secrets manager or untracked files); tracked templates
(``*.env.example``, ``.env.template``) keep variable names only. A template may still carry a
non-secret setting (a port, a path, a flag) that documents the expected value, so the rule checked
here is:

- every assignment's value is empty (``KEY=``, ``KEY=""``), the one placeholder allowed, **or**
- the variable name is in ``SETTING_NAMES``, the explicit, reviewed set of non-secret settings, and
  the value is not a URL that carries a password (``scheme://user:password@host``).

The set is closed: a new variable with a value fails until it is either emptied (a secret, kept in
the secrets manager) or added to ``SETTING_NAMES`` in a reviewed change. Names are never classified
by pattern.
The scan reads the repository checkout; it needs git for the file list and skips without a
checkout (as ``test_weapon_prices_single_copy`` does).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

# The values a secret may have in a template: none at all.
ALLOWED_PLACEHOLDERS = frozenset({""})

# Non-secret settings that a template may document with a value. Reviewed name by name:
# ports, hosts, paths, sizes, flags, role and user names, provider and model names,
# schema and bucket names, parser parameters. No password, key, token, DSN or webhook is in
# this set; those are empty in every template.
SETTING_NAMES = frozenset(
    {
        "BENCHMARK_ARTIFACT_ROOT", "BENCHMARK_QUOTA_ROOT", "CLICKHOUSE_DB",
        "CLICKHOUSE_HTTP_PORT", "CLICKHOUSE_MEMORY_LIMIT", "CLICKHOUSE_NATIVE_PORT",
        "CLICKHOUSE_USER", "COMPOSE_PROJECT_NAME", "CS2_AGENT_ACCEPTED_NON_TRINO_PROFILE",
        "CS2_AGENT_API_PORT", "CS2_AGENT_AUDIT_SINK", "CS2_AGENT_BIND_ADDR",
        "CS2_AGENT_CACHE_ROOT", "CS2_AGENT_CACHE_TOTAL_DISK_CAP_MB",
        "CS2_AGENT_COMPILED_QUERY_CACHE_DISK_CAP_MB", "CS2_AGENT_CPUS",
        "CS2_AGENT_DUCKDB_BOOTSTRAP_ROOT", "CS2_AGENT_DUCKDB_CONTAINER_MEM_LIMIT",
        "CS2_AGENT_DUCKDB_ENVIRONMENT", "CS2_AGENT_DUCKDB_MEMORY_LIMIT",
        "CS2_AGENT_DUCKDB_PIDS_LIMIT", "CS2_AGENT_DUCKDB_QUERY_TIMEOUT_SECONDS",
        "CS2_AGENT_DUCKDB_SPILL_ROOT", "CS2_AGENT_DUCKDB_THREADS", "CS2_AGENT_ENVIRONMENT",
        "CS2_AGENT_FINDINGS_DISK_CAP_MB", "CS2_AGENT_FINDINGS_RETENTION_DAYS",
        "CS2_AGENT_FINDINGS_ROOT", "CS2_AGENT_HEALTH_CACHE_DISK_CAP_MB", "CS2_AGENT_LOCAL_ONLY",
        "CS2_AGENT_LOG_DISK_CAP_MB", "CS2_AGENT_LOG_LEVEL", "CS2_AGENT_LOG_RETENTION_DAYS",
        "CS2_AGENT_LOG_ROOT", "CS2_AGENT_MCP_ENABLED", "CS2_AGENT_MEMORY_LIMIT",
        "CS2_AGENT_PIDS_LIMIT", "CS2_AGENT_PROVIDER__HOST", "CS2_AGENT_PROVIDER__MODEL",
        "CS2_AGENT_QUERY_MAX_ROWS", "CS2_AGENT_QUERY_TIMEOUT_SECONDS",
        "CS2_AGENT_RESULT_CACHE_DISK_CAP_MB", "CS2_GOLD_ROOT", "CS2_MATERIALIZED_GOLD_MANIFEST",
        "DEMO_FEEDBACK_WAKE_ENABLED", "DOCKER_LOG_MAX_FILES", "DOCKER_LOG_MAX_SIZE",
        "MAP_MODEL_ALLOW_LEGACY_DB_ENV", "MAP_MODEL_INFERENCE_MODEL_SOURCE",
        "MAP_MODEL_INFER_DB_ROLE", "MAP_MODEL_MLFLOW_CONFIG_PATH",
        "MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_MIN_ROW_COUNT",
        "MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB_ORDER_BY",
        "MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS", "MAP_MODEL_REGISTRY_STAGE",
        "MAP_MODEL_TRAIN_DB_ROLE", "OVH_S3_BUCKET", "OVH_S3_ENDPOINT_URL", "OVH_S3_REGION",
        "PARSER_SAMPLING_RATE",
        "POSTGRES_DATABASE", "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_SCHEMA",
        "POSTGRES_SSLMODE", "POSTGRES_USER", "S3_BRONZE_QUARANTINE_PREFIX",
        "SPLIT_STRICT_BRONZE_PREFIX", "TRINO_BIND_ADDR", "TRINO_CPUS", "TRINO_DATA_ROOT",
        "TRINO_HOST", "TRINO_HOST_PORT", "TRINO_IMAGE", "TRINO_LOG_ROOT", "TRINO_MEMORY_LIMIT",
        "TRINO_PIDS_LIMIT", "TRINO_PORT", "TRINO_URL", "TRINO_USER",
    }
)

# Env file grammar (closed: produced by people following dotenv syntax, checked line by line).
_ASSIGNMENT = re.compile(r"^\s*(?:export\s+)?(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*=(?P<value>.*)$")
# URL user-info with a password part (RFC 3986 authority): scheme://user:password@
_URL_WITH_PASSWORD = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://[^/@\s:]*:[^/@\s]*@")


def is_env_template(name: str) -> bool:
    """A file name is an env template when it is ``.env`` or has an ``env`` and an ``example`` or
    ``template`` dot-separated part (``.env.example``, ``x.env.example``, ``runtime.example.env``,
    ``.env.local.template``)."""
    parts = name.split(".")
    return name == ".env" or ("env" in parts and bool({"example", "template"} & set(parts)))


def _unquoted(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        return value[1:-1]
    return value


def violations(text: str) -> list[str]:
    """Names (with line numbers) whose value the rule forbids. Never returns a value."""
    found: list[str] = []
    for number, line in enumerate(text.splitlines(), start=1):
        if line.lstrip().startswith("#"):
            continue
        match = _ASSIGNMENT.match(line)
        if match is None:
            continue
        name, value = match.group("name"), _unquoted(match.group("value"))
        if value in ALLOWED_PLACEHOLDERS:
            continue
        if name not in SETTING_NAMES:
            found.append(f"line {number}: {name} has a value but is not a listed setting")
        elif _URL_WITH_PASSWORD.search(value):
            found.append(f"line {number}: {name} is a URL that carries a password")
    return found


def _tracked_env_templates() -> list[Path]:
    try:
        listing = subprocess.run(
            [
                "git", "-C", str(REPO_ROOT),
                "ls-files", "-z", "--cached", "--others", "--exclude-standard",
            ],
            check=True,
            capture_output=True,
        ).stdout.decode("utf-8")
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    paths = [REPO_ROOT / p for p in listing.split("\0") if p]
    return sorted(p for p in paths if is_env_template(p.name) and p.is_file())


# --- the checker itself -------------------------------------------------------------------------


def _valid_template() -> str:
    return "\n".join(
        [
            "# comment lines are prose: OVH_S3_SECRET_ACCESS_KEY=<secret>",
            "OVH_S3_ENDPOINT_URL=https://s3.waw.io.cloud.ovh.net",
            "OVH_S3_BUCKET=example-lake-bucket",
            "OVH_S3_ACCESS_KEY_ID=",
            'OVH_S3_SECRET_ACCESS_KEY=""',
            "export POSTGRES_PASSWORD=",
            "POSTGRES_PORT=5433",
            "",
        ]
    )


def test_checker_accepts_the_valid_template() -> None:
    assert violations(_valid_template()) == []


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(
            "OVH_S3_ACCESS_KEY_ID=", "OVH_S3_ACCESS_KEY_ID=AKIAEXAMPLE", id="secret-with-value"
        ),
        pytest.param(
            'OVH_S3_SECRET_ACCESS_KEY=""', "OVH_S3_SECRET_ACCESS_KEY='x'", id="quoted-secret"
        ),
        pytest.param(
            "export POSTGRES_PASSWORD=", "export POSTGRES_PASSWORD=pw", id="export-prefix"
        ),
        pytest.param("POSTGRES_PORT=5433", "POSTGRES_PORT=5433\nNEW_SETTING=1", id="unlisted-name"),
        pytest.param(
            "OVH_S3_ENDPOINT_URL=https://s3.waw.io.cloud.ovh.net",
            "OVH_S3_ENDPOINT_URL=https://user:pw@s3.waw.io.cloud.ovh.net",
            id="setting-url-with-password",
        ),
    ],
)
def test_checker_rejects_one_change(old: str, new: str) -> None:
    text = _valid_template()
    assert old in text
    found = violations(text.replace(old, new))
    assert len(found) == 1, found
    assert "pw" not in found[0] and "AKIAEXAMPLE" not in found[0]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        (".env", True),
        (".env.example", True),
        ("x.env.example", True),
        ("runtime.example.env", True),
        (".env.template", True),
        (".env.local.template", True),
        ("home_server.env", False),
        ("env_file.py", False),
        ("env_report.json", False),
        ("NOTES.md", False),
    ],
)
def test_template_name_grammar(name: str, expected: bool) -> None:
    assert is_env_template(name) is expected


# --- the repository ------------------------------------------------------------------------------


def test_repository_has_env_templates() -> None:
    assert _tracked_env_templates(), "no env template found: the name rule or the scan is broken"


def test_every_env_template_holds_no_secret_value() -> None:
    problems = {
        path.relative_to(REPO_ROOT).as_posix(): found
        for path in _tracked_env_templates()
        if (found := violations(path.read_text(encoding="utf-8-sig")))
    }
    assert problems == {}
