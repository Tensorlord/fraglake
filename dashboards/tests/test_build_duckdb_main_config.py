"""Contract guard for the environment handling of scripts/build-duckdb-main.mjs.

The script reads the five ``OVH_S3_*`` contract variables
(docs/development.md#configuration-and-secrets) with no default in code, derives the bare
``HOST[:PORT]`` the DuckDB secret needs, and keeps the VPS TLS-proxy workaround as the
Evidence-only flag ``EVIDENCE_S3_PLAIN_HTTP``. ``loadConfig(env)`` is pure, so these tests
inject a fake environment into the real JS through ``node`` (skipped when node is missing)
and never touch ``process.env`` of the test run or any object store.

Expected values below are written from the contract page, not copied from the script.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "dashboards" / "scripts" / "build-duckdb-main.mjs"
NODE = shutil.which("node")

CONTRACT_VARS = (
    "OVH_S3_ENDPOINT_URL",
    "OVH_S3_ACCESS_KEY_ID",
    "OVH_S3_SECRET_ACCESS_KEY",
    "OVH_S3_BUCKET",
    "OVH_S3_REGION",
)

pytestmark = pytest.mark.skipif(NODE is None, reason="node not on PATH; cannot execute the JS helpers")

_HARNESS = """
import { loadConfig, buildSecretDdl, buildInitializeSql, rewriteBucketRefs } from %s;
const env = JSON.parse(process.argv[1]);
try {
  const cfg = loadConfig(env);
  const sql = "SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/gold_trades');";
  console.log(JSON.stringify({ ok: true, cfg, ddl: buildSecretDdl(cfg), init: buildInitializeSql(cfg),
    rewrittenSql: rewriteBucketRefs(sql, cfg.bucket) }));
} catch (err) {
  console.log(JSON.stringify({ ok: false, message: err.message }));
}
"""


def _valid_env() -> dict[str, str]:
    return {
        "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
        "OVH_S3_ACCESS_KEY_ID": "AKFAKE",
        "OVH_S3_SECRET_ACCESS_KEY": "SKFAKE",
        "OVH_S3_BUCKET": "example-lake-bucket",
        "OVH_S3_REGION": "waw",
    }


def _load(env: dict[str, str]) -> dict:
    result = subprocess.run(
        [NODE, "--input-type=module", "-e", _HARNESS % json.dumps(SCRIPT.as_uri()), json.dumps(env)],
        capture_output=True,
        text=True,
        cwd=SCRIPT.parent,
        check=False,
    )
    assert result.returncode == 0, f"node harness failed: {result.stderr}"
    return json.loads(result.stdout)


def test_ovh_environment_gives_the_https_secret() -> None:
    out = _load(_valid_env())
    assert out["ok"] is True
    assert out["cfg"]["endpoint"] == "s3.waw.io.cloud.ovh.net"
    assert out["cfg"]["bucket"] == "example-lake-bucket"
    assert out["cfg"]["region"] == "waw"
    assert out["cfg"]["useSsl"] is True
    assert out["cfg"]["memoryLimit"] is None
    assert out["ddl"] == (
        "CREATE OR REPLACE SECRET _minio_gold (\n"
        "  TYPE S3,\n"
        "  KEY_ID 'AKFAKE',\n"
        "  SECRET 'SKFAKE',\n"
        "  ENDPOINT 's3.waw.io.cloud.ovh.net',\n"
        "  REGION 'waw',\n"
        "  URL_STYLE 'path',\n"
        "  USE_SSL true\n"
        ");"
    )
    assert out["rewrittenSql"] == "SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_trades');"


def test_configured_bucket_is_bound_into_ssot_sql_without_other_changes() -> None:
    out = _load({**_valid_env(), "OVH_S3_BUCKET": "custom-lake-bucket"})
    assert out["rewrittenSql"] == "SELECT * FROM delta_scan('s3://custom-lake-bucket/warehouse/gold/gold_trades');"


@pytest.mark.parametrize(
    ("endpoint", "host"),
    [
        ("s3.waw.io.cloud.ovh.net", "s3.waw.io.cloud.ovh.net"),
        ("https://S3.WAW.io.cloud.ovh.net/", "s3.waw.io.cloud.ovh.net"),
        ("https://s3.example.test:9443", "s3.example.test:9443"),
    ],
)
def test_endpoint_is_reduced_to_a_bare_host(endpoint: str, host: str) -> None:
    out = _load({**_valid_env(), "OVH_S3_ENDPOINT_URL": endpoint})
    assert out["cfg"]["endpoint"] == host


@pytest.mark.parametrize("name", CONTRACT_VARS)
@pytest.mark.parametrize("blank", ["missing", "", "   "])
def test_missing_or_blank_contract_variable_fails_closed_naming_it(name: str, blank: str) -> None:
    env = _valid_env()
    if blank == "missing":
        del env[name]
    else:
        env[name] = blank
    out = _load(env)
    assert out["ok"] is False
    assert name in out["message"]
    assert "AKFAKE" not in out["message"]
    assert "SKFAKE" not in out["message"]


def test_legacy_names_are_not_read() -> None:
    legacy = {
        "EVIDENCE_MINIO_ENDPOINT": "127.0.0.1:9000",
        "EVIDENCE_MINIO_ACCESS_KEY": "minio",
        "EVIDENCE_MINIO_SECRET_KEY": "minio123",
        "EVIDENCE_MINIO_REGION": "us-east-1",
        "EVIDENCE_MINIO_BUCKET": "example-legacy-lake-bucket",
        "MINIO_S3_REGION": "us-east-1",
        "S3_REGION": "us-east-1",
    }
    out = _load(legacy)
    assert out["ok"] is False
    for name in CONTRACT_VARS:
        assert name in out["message"]


@pytest.mark.parametrize("endpoint", ["http://s3.waw.io.cloud.ovh.net", "https://host/path", "https://us:pw@host"])
def test_bad_endpoint_is_rejected_without_echoing_it(endpoint: str) -> None:
    out = _load({**_valid_env(), "OVH_S3_ENDPOINT_URL": endpoint})
    assert out["ok"] is False
    assert "OVH_S3_ENDPOINT_URL" in out["message"]
    assert endpoint not in out["message"]


def test_vps_tls_proxy_flag_turns_ssl_off_and_nothing_else_does() -> None:
    proxied = _load({**_valid_env(), "EVIDENCE_S3_PLAIN_HTTP": "true"})
    assert proxied["cfg"]["useSsl"] is False
    assert proxied["cfg"]["endpoint"] == "s3.waw.io.cloud.ovh.net"  # still the real OVH host
    assert "USE_SSL false" in proxied["ddl"]
    for value in ("", "false", "FALSE"):
        assert _load({**_valid_env(), "EVIDENCE_S3_PLAIN_HTTP": value})["cfg"]["useSsl"] is True
    bad = _load({**_valid_env(), "EVIDENCE_S3_PLAIN_HTTP": "yes"})
    assert bad["ok"] is False
    assert "EVIDENCE_S3_PLAIN_HTTP" in bad["message"]


def test_initialize_sql_carries_secret_and_optional_memory_limit() -> None:
    plain = _load(_valid_env())["init"]
    assert "INSTALL delta; LOAD delta;" in plain
    assert "ENDPOINT 's3.waw.io.cloud.ovh.net'" in plain
    assert "memory_limit" not in plain
    bounded = _load({**_valid_env(), "EVIDENCE_DUCKDB_MEMORY_LIMIT": "1GB"})["init"]
    assert "SET memory_limit='1GB';" in bounded


def test_environment_is_read_only_inside_main() -> None:
    """Importing the module must not read process.env; only main() does, once."""
    src = SCRIPT.read_text(encoding="utf-8")
    code_lines = [
        line for line in src.splitlines() if "process.env" in line and not line.lstrip().startswith(("*", "//"))
    ]
    assert [line.strip() for line in code_lines] == ["const config = loadConfig(process.env);"]
    assert src.index("loadConfig(process.env)") > src.index("async function main()")
