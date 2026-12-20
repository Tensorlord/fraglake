"""Lake independence of dashboards/scripts/gold_powerbi_duckdb_port.py.

The generator derives the column-drift expected types from the SSOT contract (Trino-to-DuckDB
type mapping), so it opens no lake connection and reads no environment. These tests pin that:
the process environment is stripped of every lake-related name first, the rejected-maps scan carries
the same bucket token as the committed views, and no legacy MinIO name or default survives in the
source (object-storage contract: docs/development.md#configuration-and-secrets).
"""

from __future__ import annotations

import ast
import importlib.util
import os
import re
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "dashboards" / "scripts" / "gold_powerbi_duckdb_port.py"
GP_DIR = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb" / "gold_powerbi"

BUCKET = "${OVH_S3_BUCKET}"
AMBIENT_PREFIXES = ("OVH_S3_", "MINIO_", "S3_", "CS2_MINIO_", "CS2_AGENT_", "AWS_", "GOLD_POWERBI_")


@pytest.fixture(autouse=True)
def hermetic_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith(AMBIENT_PREFIXES):
            monkeypatch.delenv(name)


def _load_script() -> Any:
    spec = importlib.util.spec_from_file_location("gold_powerbi_duckdb_port_under_test", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def script() -> Any:
    return _load_script()


def test_rejected_maps_scan_carries_the_bucket_token_and_matches_the_committed_view(script: Any) -> None:
    """The generator must reproduce what is committed (it used to emit the retired bucket)."""
    src = script.split_views(script.SRC_CONTRACT.read_text(encoding="utf-8"))
    name = "v_semantic_rejected_map_leakage"
    generated = script.port_contract_body(src[name])
    assert f"delta_scan('s3://{BUCKET}/silver/dq_rejected_maps')" in generated
    committed = (GP_DIR / f"{name}.sql").read_text(encoding="utf-8")
    assert committed.endswith(generated)


def test_generator_needs_no_lake_connection() -> None:
    source = SCRIPT.read_text(encoding="utf-8")
    assert "cs_platform_common" not in source


def test_script_does_not_read_the_environment_itself() -> None:
    source = SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported = {
        alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names
    } | {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module}
    assert "os" not in imported
    attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    assert not attributes & {"environ", "getenv", "putenv"}
    assert not re.search(r"minio|127\.0\.0\.1|(?<!OVH_)S3_ENDPOINT|S3_ACCESS_KEY|S3_SECRET_KEY|us-east-1", source, re.IGNORECASE)
    assert "example-legacy-lake-bucket/" not in source


def test_importing_the_script_reads_no_environment() -> None:
    _load_script()  # must not raise with every variable absent
