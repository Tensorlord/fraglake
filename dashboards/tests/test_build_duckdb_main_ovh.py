"""Offline guard for the OVH retargeting of scripts/build-duckdb-main.mjs.

The retargeting retires the VPS MinIO and points the Evidence ``duckdb_main`` source
at OVH Object Storage (region ``waw``, TLS).
The SSOT view DDL under ``sql/evidence_views_duckdb/`` names no bucket: it carries
the ``${OVH_S3_BUCKET}`` token, which the bootstrap script binds to the configured
bucket at replay time (the script reads the ``OVH_S3_*`` contract, see
``test_build_duckdb_main_config.py``).

Invariants asserted here (no MinIO/OVH/network needed):

* ``rewriteBucketRefs`` binds every ``${OVH_S3_BUCKET}`` token to the configured bucket
  and leaves every other bucket/prefix untouched;
* secret DDL: ``buildSecretDdl`` renders the OVH endpoint/region/USE_SSL shape;
* the replay path in ``main()`` actually applies ``rewriteBucketRefs`` and the
  script only runs ``main()`` when executed directly (helpers stay importable
  in environments without node_modules, e.g. this test).

The behavioral assertions execute the real JS via ``node`` (skipped when node
is not on PATH) so the test guards the shipped transform, not a Python
re-implementation of it.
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

_JS_HARNESS = """
import { rewriteBucketRefs, buildSecretDdl } from %s;
const sample = [
  "SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/gold_trades');",
  "SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/silver/dq_rejected_maps');",
  "SELECT * FROM delta_scan('s3://other-bucket/warehouse/gold/x');",
].join("\\n");
const out = {
  configured: rewriteBucketRefs(sample, "custom-lake-bucket"),
  secret_ovh: buildSecretDdl({
    endpoint: "s3.waw.io.cloud.ovh.net",
    accessKey: "AK",
    secretKey: "SK",
    region: "waw",
    useSsl: true,
  }),
  secret_default: buildSecretDdl({
    endpoint: "127.0.0.1:9000",
    accessKey: "minio",
    secretKey: "minio123",
    region: "us-east-1",
    useSsl: false,
  }),
};
console.log(JSON.stringify(out));
"""


def _run_js_harness() -> dict:
    script_url = SCRIPT.as_uri()
    result = subprocess.run(
        [NODE, "--input-type=module", "-e", _JS_HARNESS % json.dumps(script_url)],
        capture_output=True,
        text=True,
        cwd=SCRIPT.parent,
        check=False,
    )
    assert result.returncode == 0, f"node harness failed: {result.stderr}"
    return json.loads(result.stdout)


@pytest.fixture(scope="module")
def js() -> dict:
    if NODE is None:
        pytest.skip("node not on PATH; cannot execute the JS helpers")
    return _run_js_harness()


def test_configured_bucket_is_bound_to_every_token(js: dict) -> None:
    rewritten = js["configured"]
    assert "s3://custom-lake-bucket/warehouse/gold/gold_trades" in rewritten
    assert "s3://custom-lake-bucket/silver/dq_rejected_maps" in rewritten
    # Other buckets are never touched, and no token survives.
    assert "s3://other-bucket/warehouse/gold/x" in rewritten
    assert "${" not in rewritten


def test_secret_ddl_ovh_shape(js: dict) -> None:
    ddl = js["secret_ovh"]
    assert "TYPE S3" in ddl
    assert "ENDPOINT 's3.waw.io.cloud.ovh.net'" in ddl
    assert "REGION 'waw'" in ddl
    assert "URL_STYLE 'path'" in ddl
    assert "USE_SSL true" in ddl


def test_secret_ddl_plain_http_shape(js: dict) -> None:
    """buildSecretDdl renders host:port, region and USE_SSL false exactly as given (proxy shape)."""
    ddl = js["secret_default"]
    assert "ENDPOINT '127.0.0.1:9000'" in ddl
    assert "REGION 'us-east-1'" in ddl
    assert "USE_SSL false" in ddl


def test_replay_path_applies_bucket_rewrite() -> None:
    """Structural guard: main() must replay bodies through rewriteBucketRefs."""
    src = SCRIPT.read_text(encoding="utf-8")
    assert "rewriteBucketRefs(fs.readFileSync(sqlPath, \"utf-8\"), config.bucket)" in src
    # The bucket comes from the contract variable, with no default in code.
    assert 'env[BUCKET_VAR].trim()' in src
    assert 'BUCKET_VAR = "OVH_S3_BUCKET"' in src
    assert "EVIDENCE_MINIO" not in src


def test_main_guarded_for_direct_execution() -> None:
    """Importing the module (as tests do) must not trigger a build."""
    src = SCRIPT.read_text(encoding="utf-8")
    assert "process.argv[1]" in src
    assert "fileURLToPath(import.meta.url)" in src
