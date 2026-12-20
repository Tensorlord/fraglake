"""S3 client construction in the parquet DAG uses the shared OVH contract."""

from __future__ import annotations

import importlib
import subprocess
import sys
import types
from pathlib import Path

import pytest


OVH_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "test-access",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret",
    "OVH_S3_BUCKET": "lake-test-bucket",
    "OVH_S3_REGION": "waw",
}


@pytest.fixture
def parquet_tasks(monkeypatch):
    """Import the DAG helpers without installing Airflow in the unit test environment."""
    decorators = types.ModuleType("airflow.decorators")

    def task(*args, **kwargs):
        if args and callable(args[0]):
            return args[0]
        return lambda function: function

    decorators.task = task
    airflow = types.ModuleType("airflow")
    airflow.__path__ = []
    models = types.ModuleType("airflow.models")
    models.__path__ = []
    variable = types.ModuleType("airflow.models.variable")
    variable.Variable = object
    monkeypatch.setitem(sys.modules, "airflow", airflow)
    monkeypatch.setitem(sys.modules, "airflow.decorators", decorators)
    monkeypatch.setitem(sys.modules, "airflow.models", models)
    monkeypatch.setitem(sys.modules, "airflow.models.variable", variable)

    sys.modules.pop("dags.tasks.parquet_conversion_tasks", None)
    return importlib.import_module("dags.tasks.parquet_conversion_tasks")


def test_setup_s3_client_uses_shared_path_style_ovh_options(parquet_tasks, monkeypatch):
    from cs_platform_common.lake_access import LakeSettings

    settings = LakeSettings.from_environment(OVH_ENV)
    monkeypatch.setattr(LakeSettings, "from_environment", classmethod(lambda cls: settings))
    captured = {}
    monkeypatch.setattr(parquet_tasks.boto3, "client", lambda service, **kwargs: captured.update(kwargs) or object())

    parquet_tasks.setup_s3_client()

    assert captured == {
        "endpoint_url": "https://s3.waw.io.cloud.ovh.net",
        "aws_access_key_id": "test-access",
        "aws_secret_access_key": "test-secret",
        "region_name": "waw",
        "config": captured["config"],
    }
    assert captured["config"].signature_version == "s3v4"
    assert captured["config"].s3["addressing_style"] == "path"


@pytest.mark.parametrize("arguments", [[], ["only-a-bucket"]])
def test_diagnose_demo_file_requires_bucket_and_key(arguments):
    """The diagnostic has no default object: both come from the command line."""
    script = Path(__file__).resolve().parents[2] / "scripts" / "diagnose_demo_file.py"

    result = subprocess.run(
        [sys.executable, str(script), *arguments], capture_output=True, text=True, check=False
    )

    assert result.returncode != 0
    assert "<bucket> <object_key>" in result.stderr
