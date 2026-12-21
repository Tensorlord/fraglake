"""Gold consumers use the shared OVH object-storage contract."""

from __future__ import annotations

import json
import importlib.util
import os
import re
import subprocess
import sys
from types import SimpleNamespace
from pathlib import Path

import pytest
import yaml
from jinja2 import Environment, StrictUndefined
from cs_platform_common.lake_access import LakeSettings, LakeSettingsError

REPO_ROOT = Path(__file__).resolve().parents[1]
ROOT = REPO_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gold_pipeline.delta_writer import get_storage_options  # noqa: E402

GOLDEN = json.loads((ROOT / "common/tests/golden/gold_storage_options.json").read_text("utf-8"))
ENVIRONMENT = GOLDEN["environment"]
DDL_VARIABLES = (
    "OVH_S3_ACCESS_KEY_ID",
    "OVH_S3_SECRET_ACCESS_KEY",
    "OVH_S3_ENDPOINT_URL",
    "OVH_S3_REGION",
)


def test_delta_writer_options_match_the_pre_migration_ovh_golden() -> None:
    options = dict(get_storage_options(ENVIRONMENT))
    assert {
        name: value for name, value in options.items() if name != "AWS_S3_ALLOW_UNSAFE_RENAME"
    } == GOLDEN["gold_get_ovh_storage_options"]
    assert options == GOLDEN["silver_ovh_delta_target_storage_options"]


def test_delta_writer_requires_the_full_contract() -> None:
    with pytest.raises(LakeSettingsError, match="OVH_S3_ENDPOINT_URL"):
        get_storage_options({})


def test_dbt_secret_uses_required_contract_names_and_https() -> None:
    project = (REPO_ROOT / "dbt_project.yml").read_text(encoding="utf-8")
    for name in DDL_VARIABLES:
        assert f'env_var("{name}")' in project
    assert "MINIO_" not in project
    assert "USE_SSL true" in project
    assert 'lake_s3_endpoint_host(env_var("OVH_S3_ENDPOINT_URL"))' in project
    assert 'replace("https://", "")' not in project

    parsed = yaml.safe_load(project)
    assert parsed["name"] == "gold_layer"
    assert parsed["on-run-start"]
    rendered = Environment(extensions=["jinja2.ext.do"]).from_string(_contract_macros() + parsed["on-run-start"][0]).render(
        target=SimpleNamespace(type="duckdb"),
        env_var=lambda name: ENVIRONMENT[name],
        **_DBT_CONTEXT,
    )
    expected = """
        CREATE OR REPLACE PERSISTENT SECRET _minio_gold (
          TYPE S3,
          KEY_ID 'FAKE-ACCESS-KEY-FOR-TEST-ONLY',
          SECRET 'FAKE-SECRET-KEY-FOR-TEST-ONLY',
          ENDPOINT 's3.waw.io.cloud.ovh.net',
          REGION 'waw',
          URL_STYLE 'path',
          USE_SSL true,
          SCOPE 's3://%s/'
        )
    """ % ENVIRONMENT["OVH_S3_BUCKET"]
    assert " ".join(rendered.split()) == " ".join(expected.split())

    # a blank bucket fails the hook before the secret is created
    with pytest.raises(ContractError, match="OVH_S3_BUCKET"):
        Environment(extensions=["jinja2.ext.do"]).from_string(
            _contract_macros() + parsed["on-run-start"][0]
        ).render(
            target=SimpleNamespace(type="duckdb"),
            env_var=lambda name: " " if name == "OVH_S3_BUCKET" else ENVIRONMENT[name],
            **_DBT_CONTEXT,
        )


def test_dbt_profile_and_sources_use_the_contract_without_defaults() -> None:
    profile = (REPO_ROOT / "profiles.yml.example").read_text(encoding="utf-8")
    sources = (REPO_ROOT / "models/sources/silver.yml").read_text(encoding="utf-8")
    for name in DDL_VARIABLES:
        assert f"env_var('{name}')" in profile or f'env_var("{name}")' in profile
    assert "MINIO_" not in profile
    assert "env_var('OVH_S3_BUCKET')" in sources
    assert "SILVER_BUCKET" not in sources


def test_secret_wrapper_sources_the_production_file_without_legacy_aliases() -> None:
    wrapper = (REPO_ROOT / "scripts/with_lake_secrets.sh").read_text(encoding="utf-8")
    assert ". \"$SECRETS_DIR/ovh-s3.env\"" in wrapper
    assert "MINIO_" not in wrapper


# --- dbt macros and models read the bucket from the contract only ------------

FORBIDDEN_IN_DBT_SOURCES = ("MINIO_", "SILVER_BUCKET", "example-legacy-lake-bucket")
DBT_SOURCE_SUFFIXES = {".sql", ".yml", ".yaml", ".py"}


class ContractError(Exception):
    """Stands in for dbt's CompilerError in the plain-Jinja renders."""


def _raise_compiler_error(message: str) -> None:
    raise ContractError(message)


# The names dbt's Jinja context provides that the contract macros use.
_DBT_CONTEXT = {
    "modules": SimpleNamespace(re=re),
    "exceptions": SimpleNamespace(raise_compiler_error=_raise_compiler_error),
}


def _contract_macros() -> str:
    return (REPO_ROOT / "macros" / "lake_s3_contract.sql").read_text(encoding="utf-8")


def _render_macro(macro_file: str, call: str, environ: dict[str, str]) -> str:
    def env_var(name: str, *default: str) -> str:
        if name in environ:
            return environ[name]
        if default:
            return default[0]
        raise KeyError(f"Env var required but not provided: '{name}'")

    source = (REPO_ROOT / "macros" / macro_file).read_text(encoding="utf-8")
    template = Environment(undefined=StrictUndefined).from_string(_contract_macros() + source + call)
    rendered = template.render(env_var=env_var, var=lambda name, default=None: default, **_DBT_CONTEXT)
    return " ".join(rendered.split())


def test_no_legacy_bucket_or_prefix_name_or_literal_in_dbt_macros_and_models() -> None:
    offenders = [
        f"{path.relative_to(REPO_ROOT).as_posix()}: {token}"
        for folder in ("macros", "models")
        for path in sorted((REPO_ROOT / folder).rglob("*"))
        if path.is_file() and path.suffix in DBT_SOURCE_SUFFIXES
        for token in FORBIDDEN_IN_DBT_SOURCES
        if token in path.read_text(encoding="utf-8")
    ]
    assert offenders == []


def test_rejected_maps_macro_reads_the_shared_keys_relation_not_a_path() -> None:
    # The silver location of dq_rejected_maps is defined once, by the source in
    # models/sources/silver.yml (bucket from OVH_S3_BUCKET, no default); the macro
    # carries no path of its own, so it cannot drift from the source.
    macro = (REPO_ROOT / "macros" / "gold_rejected_maps.sql").read_text(encoding="utf-8")
    body = macro[macro.index("{% macro gold_rejected_maps_cte"):]
    assert "ref('gold_rejected_maps_keys')" in body
    assert "s3://" not in body and "delta_scan" not in body


def test_silver_prefix_env_name_appears_only_in_the_silver_source_definition() -> None:
    owners = sorted(
        path.relative_to(REPO_ROOT).as_posix()
        for folder in ("macros", "models")
        for path in (REPO_ROOT / folder).rglob("*")
        if path.is_file()
        and path.suffix in DBT_SOURCE_SUFFIXES
        and "env_var('SILVER_PREFIX'" in path.read_text(encoding="utf-8")
    )
    assert owners == ["models/sources/silver.yml"]


@pytest.mark.parametrize(
    ("gold_prefix", "expected"),
    [
        (None, "s3://bucket-under-test/warehouse/gold/gold_economy_round"),
        ("/scratch/gold/", "s3://bucket-under-test/scratch/gold/gold_economy_round"),
    ],
)
def test_gold_delta_path_macro_matches_the_python_helper(
    monkeypatch: pytest.MonkeyPatch, gold_prefix: str | None, expected: str
) -> None:
    from gold_pipeline.duckdb_paths import gold_delta_path

    environ = {"OVH_S3_BUCKET": "bucket-under-test"}
    monkeypatch.delenv("GOLD_PREFIX", raising=False)
    if gold_prefix is not None:
        environ["GOLD_PREFIX"] = gold_prefix
        monkeypatch.setenv("GOLD_PREFIX", gold_prefix)
    monkeypatch.setenv("OVH_S3_BUCKET", "bucket-under-test")
    monkeypatch.setenv("OVH_S3_ENDPOINT_URL", ENVIRONMENT["OVH_S3_ENDPOINT_URL"])
    monkeypatch.setenv("OVH_S3_ACCESS_KEY_ID", ENVIRONMENT["OVH_S3_ACCESS_KEY_ID"])
    monkeypatch.setenv("OVH_S3_SECRET_ACCESS_KEY", ENVIRONMENT["OVH_S3_SECRET_ACCESS_KEY"])
    monkeypatch.setenv("OVH_S3_REGION", ENVIRONMENT["OVH_S3_REGION"])

    call = "{{ gold_delta_path('gold_economy_round') }}"
    assert gold_delta_path("gold_economy_round") == expected
    assert _render_macro("gold_delta_path.sql", call, environ) == expected


def test_gold_prefix_binds_no_environment_to_a_local(monkeypatch: pytest.MonkeyPatch) -> None:
    """A traceback rendered with locals must not print the process environment (redaction rule)."""
    import traceback

    from gold_pipeline import duckdb_paths

    class Unstrippable:
        def strip(self, *_args: object) -> str:
            raise RuntimeError("unreadable")

    class UnreadableEnvironment:
        def get(self, *_args: object) -> Unstrippable:
            return Unstrippable()

        def __repr__(self) -> str:
            return "ENVIRONMENT-WITH-A-SECRET"

    # The failure is raised below ``gold_prefix`` (in ``strip``), so its frame is on the traceback.
    # Only the module under test sees this environment; pytest itself reads os.environ.
    monkeypatch.setattr(duckdb_paths, "os", SimpleNamespace(environ=UnreadableEnvironment()))
    try:
        duckdb_paths.gold_prefix()
    except RuntimeError as exc:
        rendered = "".join(traceback.TracebackException.from_exception(exc, capture_locals=True).format())
    else:  # pragma: no cover
        pytest.fail("gold_prefix() should have raised")
    assert "unreadable" in rendered
    assert "ENVIRONMENT-WITH-A-SECRET" not in rendered


def test_gold_delta_path_macro_requires_the_contract_bucket() -> None:
    with pytest.raises(KeyError, match="OVH_S3_BUCKET"):
        _render_macro("gold_delta_path.sql", "{{ gold_delta_path('gold_economy_round') }}", {})


@pytest.mark.parametrize("blank", ["", "   "])
@pytest.mark.parametrize(
    ("macro_file", "call"),
    [
        ("gold_delta_path.sql", "{{ gold_delta_path('gold_economy_round') }}"),
        ("gold_v2_delta_path.sql", "{{ gold_v2_delta_path('fact_player_round') }}"),
    ],
)
def test_macros_fail_naming_the_variable_on_a_blank_bucket(
    macro_file: str, call: str, blank: str
) -> None:
    with pytest.raises(ContractError, match="OVH_S3_BUCKET"):
        _render_macro(macro_file, call, {"OVH_S3_BUCKET": blank})


# --- endpoint normalisation equals cs_platform_common.lake_access -------------

# (endpoint value, expected bare host, or None when lake_access rejects it)
ENDPOINT_CASES = [
    ("https://s3.waw.io.cloud.ovh.net", "s3.waw.io.cloud.ovh.net"),
    ("s3.waw.io.cloud.ovh.net", "s3.waw.io.cloud.ovh.net"),
    ("HTTPS://S3.WAW.io.cloud.ovh.net", "s3.waw.io.cloud.ovh.net"),
    ("Https://host.example", "host.example"),
    ("https://host.example/", "host.example"),
    ("host.example/", "host.example"),
    ("https://host.example:9000", "host.example:9000"),
    ("host.example:65535/", "host.example:65535"),
    ("localhost", "localhost"),
    ("http://host.example", None),
    ("HTTP://host.example", None),
    ("ftp://host.example", None),
    ("https://", None),
    ("/", None),
    ("https://host.example//", None),
    ("https://host.example/path", None),
    ("https://host.example?x=1", None),
    ("https://host.example#frag", None),
    ("https://user@host.example", None),
    ("https://[::1]:9000", None),
    ("https://host.example:0", None),
    ("https://host.example:65536", None),
    ("https://host.example:123456", None),
    ("https://host.example:", None),
    ("https://-host.example", None),
    ("https://host_name.example", None),
    ("https://host..example", None),
    ("https://host.example ", "host.example"),
    (" https://host.example", "host.example"),
    ("https://host.example\n", "host.example"),
    ("'https://host.example'", None),
    ('"host.example"', None),
    ("<endpoint>", None),
    ("https://<host>", None),
    ("", None),
    ("   ", None),
]


def _lake_access_host(endpoint: str) -> str | None:
    environ = dict(ENVIRONMENT, OVH_S3_ENDPOINT_URL=endpoint)
    try:
        return LakeSettings.from_environment(environ).endpoint_host
    except LakeSettingsError:
        return None


@pytest.mark.parametrize(("endpoint", "expected"), ENDPOINT_CASES)
def test_endpoint_macro_accepts_and_rejects_the_same_values_as_lake_access(
    endpoint: str, expected: str | None
) -> None:
    assert _lake_access_host(endpoint) == expected  # the table follows lake_access
    template = Environment(undefined=StrictUndefined).from_string(
        _contract_macros() + "{{ lake_s3_endpoint_host(value) }}"
    )
    if expected is None:
        with pytest.raises(ContractError, match="OVH_S3_ENDPOINT_URL") as raised:
            template.render(value=endpoint, **_DBT_CONTEXT)
        assert "host.example" not in str(raised.value)
    else:
        assert template.render(value=endpoint, **_DBT_CONTEXT).strip() == expected


# --- bucket validation equals cs_platform_common.lake_access ------------------

# (bucket value, expected bucket after the contract's whitespace strip, or None when rejected)
BUCKET_CASES = [
    ("bucket-under-test", "bucket-under-test"),
    ("example-lake-bucket", "example-lake-bucket"),
    ("a.b-c", "a.b-c"),
    ("abc", "abc"),
    ("a" * 63, "a" * 63),
    (" padded-bucket ", "padded-bucket"),
    ("padded-bucket\n", "padded-bucket"),
    ("ab", None),
    ("a" * 64, None),
    ("Upper-Case", None),
    ("under_score", None),
    ("-leading", None),
    ("trailing-", None),
    ("with/slash", None),
    ("two words", None),
    ("s3://bucket-under-test", None),
    ("'quoted'", None),
    ("", None),
    ("   ", None),
]


def _lake_access_bucket(bucket: str) -> str | None:
    environ = dict(ENVIRONMENT, OVH_S3_BUCKET=bucket)
    try:
        return LakeSettings.from_environment(environ).bucket
    except LakeSettingsError:
        return None


@pytest.mark.parametrize(("bucket", "expected"), BUCKET_CASES)
def test_bucket_macro_accepts_and_rejects_the_same_values_as_lake_access(
    bucket: str, expected: str | None
) -> None:
    assert _lake_access_bucket(bucket) == expected  # the table follows lake_access
    call = "{{ lake_s3_bucket() }}"
    if expected is None:
        with pytest.raises(ContractError, match="OVH_S3_BUCKET") as raised:
            _render_macro("gold_delta_path.sql", call, {"OVH_S3_BUCKET": bucket})
        assert len(bucket.strip()) < 8 or bucket.strip() not in str(raised.value)
    else:
        assert _render_macro("gold_delta_path.sql", call, {"OVH_S3_BUCKET": bucket}) == expected


# --- real dbt (dbt-core + dbt-duckdb installed; skipped otherwise) -----------

DBT_AVAILABLE = importlib.util.find_spec("dbt.adapters.duckdb") is not None
# The window reaches dbt through the environment (macros/gold_window.sql).
WINDOW_ENV = {"DBT_WINDOW_START_DATE": "2026-01-01", "DBT_WINDOW_END_DATE": "2026-01-02"}


def _contract(**overrides: str) -> dict[str, str]:
    contract = {
        "OVH_S3_ENDPOINT_URL": ENVIRONMENT["OVH_S3_ENDPOINT_URL"],
        "OVH_S3_ACCESS_KEY_ID": ENVIRONMENT["OVH_S3_ACCESS_KEY_ID"],
        "OVH_S3_SECRET_ACCESS_KEY": ENVIRONMENT["OVH_S3_SECRET_ACCESS_KEY"],
        "OVH_S3_BUCKET": "bucket-under-test",
        "OVH_S3_REGION": ENVIRONMENT["OVH_S3_REGION"],
    }
    contract.update(overrides)
    return contract


def _run_dbt(tmp_path: Path, args: list[str], contract: dict[str, str]) -> subprocess.CompletedProcess:
    profile = {
        "gold_layer": {
            "target": "duckdb",
            "outputs": {"duckdb": {"type": "duckdb", "path": ":memory:", "schema": "gold"}},
        }
    }
    (tmp_path / "profiles.yml").write_text(yaml.safe_dump(profile), encoding="utf-8")
    environ = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("OVH_S3_", "MINIO_", "SILVER_", "GOLD_", "DBT_", "PLATFORM_PG_"))
    }
    return subprocess.run(
        [
            sys.executable, "-m", "dbt.cli.main", *args,
            "--project-dir", str(REPO_ROOT),
            "--profiles-dir", str(tmp_path),
            "--target-path", str(tmp_path / "target"),
            "--log-path", str(tmp_path / "logs"),
        ],
        cwd=REPO_ROOT,
        env={**environ, **contract},
        capture_output=True,
        text=True,
        timeout=300,
    )


@pytest.mark.skipif(not DBT_AVAILABLE, reason="dbt-duckdb is not installed")
def test_dbt_compile_with_only_the_contract_variables_renders_the_contract_bucket(
    tmp_path: Path,
) -> None:
    completed = _run_dbt(
        tmp_path,
        [
            "compile",
            "--select", "gold_economy_round_base_rounds", "gold_player_position_density_total",
            "gold_rejected_maps_keys",
        ],
        _contract(**WINDOW_ENV),
    )
    assert completed.returncode == 0, completed.stdout[-2000:] + completed.stderr[-2000:]
    compiled = tmp_path / "target" / "compiled" / "gold_layer" / "models" / "marts" / "gold"
    base_rounds = (compiled / "gold_economy_round_base_rounds.sql").read_text(encoding="utf-8")
    density = (compiled / "gold_player_position_density_total.sql").read_text(encoding="utf-8")
    keys = (compiled / "gold_rejected_maps_keys.sql").read_text(encoding="utf-8")
    # The shared exclusion relation is the one reader of the silver quarantine table; the mart
    # reads that relation instead of a path of its own.
    assert "delta_scan('s3://bucket-under-test/silver/dq_rejected_maps')" in keys
    assert "gold_rejected_maps_keys" in base_rounds and "dq_rejected_maps" not in base_rounds
    assert "delta_scan('s3://bucket-under-test/warehouse/gold/gold_player_position_density')" in density


@pytest.mark.skipif(not DBT_AVAILABLE, reason="dbt-duckdb is not installed")
@pytest.mark.parametrize("blank", ["", "  "])
def test_real_dbt_compile_fails_naming_a_blank_bucket(tmp_path: Path, blank: str) -> None:
    completed = _run_dbt(
        tmp_path,
        ["compile", "--select", "gold_economy_round_base_rounds"],
        _contract(OVH_S3_BUCKET=blank, **WINDOW_ENV),
    )
    assert completed.returncode != 0
    assert "OVH_S3_BUCKET is blank" in completed.stdout + completed.stderr


@pytest.mark.skipif(not DBT_AVAILABLE, reason="dbt-duckdb is not installed")
@pytest.mark.parametrize(
    ("endpoint", "expected"),
    [("HTTPS://S3.WAW.io.cloud.ovh.net/", "s3.waw.io.cloud.ovh.net"), ("http://secret-host.example", None)],
)
def test_real_dbt_endpoint_macro(tmp_path: Path, endpoint: str, expected: str | None) -> None:
    sql = "select '{{ lake_s3_endpoint_host(env_var(\"OVH_S3_ENDPOINT_URL\")) }}' as host"
    completed = _run_dbt(
        tmp_path, ["show", "--inline", sql, "--output", "json"], _contract(OVH_S3_ENDPOINT_URL=endpoint)
    )
    output = completed.stdout + completed.stderr
    if expected is None:
        assert completed.returncode != 0
        assert "OVH_S3_ENDPOINT_URL must use the https:// scheme" in output
        assert "secret-host.example" not in output
    else:
        assert completed.returncode == 0, output[-2000:]
        assert expected in output
