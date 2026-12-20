"""Phase 0 (0.6, ADAPTED): config-precedence characterization for the THREE
constructors that survive on this base (arg > env > default), before any refactor.

ADAPTATION: the original plan named further constructors, ``DatabricksDemoConnector``
(deleted by the prior naming-cleanup epic) and ``PostgresDemoConnector``
(deleted: no production caller). Both are EXCLUDED here.

Sites pinned:
    - cs_data_pipeline/utils/clickhouse_client.py:16   ClickHouseClient
    - cs_data_pipeline/utils/minio_client.py:22          MinIOClient
    - cs_data_pipeline/utils/s3_direct_loader.py:21      S3DirectLoader

Also pins two "gaps" in the precedence pattern (verified, not fixed here):
    - MinIOClient's ``secure`` kwarg has NO env-var fallback at all (MINIO_SECURE is
      read nowhere in this constructor) -- only the explicit arg (default False)
      matters.
    - S3DirectLoader's ``aws_region``/``base_prefix`` kwargs have NO env-var fallback
      either -- only the explicit arg (or hardcoded default) matters.
"""

from __future__ import annotations

import sys
import types

import pytest


def _install_client_stubs(monkeypatch):
    """Stub the two packages not installed in this environment (clickhouse_connect,
    minio). boto3/botocore/dotenv/psycopg2/pandas/pyarrow are all real and already
    available, so ClickHouseClient/MinIOClient/S3DirectLoader
    can otherwise be imported and instantiated for real (no network calls happen at
    __init__ time beyond MinIOClient's bucket_exists() check, which the fake client
    below answers offline).
    """
    if "clickhouse_connect" not in sys.modules:
        clickhouse_module = types.ModuleType("clickhouse_connect")
        clickhouse_module.get_client = lambda **kwargs: None
        driver_module = types.ModuleType("clickhouse_connect.driver")
        driver_module.Client = object
        clickhouse_module.driver = driver_module
        monkeypatch.setitem(sys.modules, "clickhouse_connect", clickhouse_module)
        monkeypatch.setitem(sys.modules, "clickhouse_connect.driver", driver_module)

    if "minio" not in sys.modules:

        class _FakeMinio:
            def __init__(self, *args, **kwargs):
                pass

            def bucket_exists(self, bucket):
                return True

        minio_module = types.ModuleType("minio")
        minio_module.Minio = _FakeMinio
        minio_error_module = types.ModuleType("minio.error")
        minio_error_module.S3Error = type("S3Error", (Exception,), {})
        monkeypatch.setitem(sys.modules, "minio", minio_module)
        monkeypatch.setitem(sys.modules, "minio.error", minio_error_module)


@pytest.fixture()
def clickhouse_client_cls(monkeypatch):
    _install_client_stubs(monkeypatch)
    from cs_data_pipeline.utils.clickhouse_client import ClickHouseClient

    return ClickHouseClient


@pytest.fixture()
def minio_client_cls(monkeypatch):
    _install_client_stubs(monkeypatch)
    from cs_data_pipeline.utils.minio_client import MinIOClient

    return MinIOClient


@pytest.fixture()
def s3_direct_loader_cls(monkeypatch):
    _install_client_stubs(monkeypatch)
    from cs_data_pipeline.utils.s3_direct_loader import S3DirectLoader

    return S3DirectLoader


CLICKHOUSE_ENV_VARS = (
    "CLICKHOUSE_HOST",
    "CLICKHOUSE_PORT",
    "CLICKHOUSE_USER",
    "CLICKHOUSE_PASSWORD",
    "CLICKHOUSE_DATABASE",
)


def test_clickhouse_client_defaults_when_no_arg_and_no_env(clickhouse_client_cls, monkeypatch):
    for var in CLICKHOUSE_ENV_VARS:
        monkeypatch.delenv(var, raising=False)

    client = clickhouse_client_cls()

    assert (client.host, client.port, client.username, client.password, client.database) == (
        "localhost",
        8123,
        "default",
        "",
        "hltv_analytics",
    )


def test_clickhouse_client_uses_env_when_no_arg(clickhouse_client_cls, monkeypatch):
    monkeypatch.setenv("CLICKHOUSE_HOST", "env-host")
    monkeypatch.setenv("CLICKHOUSE_PORT", "1234")
    monkeypatch.setenv("CLICKHOUSE_USER", "env-user")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "env-pass")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "env-db")

    client = clickhouse_client_cls()

    assert (client.host, client.port, client.username, client.password, client.database) == (
        "env-host",
        1234,
        "env-user",
        "env-pass",
        "env-db",
    )


def test_clickhouse_client_arg_overrides_env(clickhouse_client_cls, monkeypatch):
    monkeypatch.setenv("CLICKHOUSE_HOST", "env-host")
    monkeypatch.setenv("CLICKHOUSE_PORT", "1234")
    monkeypatch.setenv("CLICKHOUSE_USER", "env-user")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "env-pass")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "env-db")

    client = clickhouse_client_cls(
        host="arg-host", port=9999, username="arg-user", password="arg-pass", database="arg-db"
    )

    assert (client.host, client.port, client.username, client.password, client.database) == (
        "arg-host",
        9999,
        "arg-user",
        "arg-pass",
        "arg-db",
    )


OVH_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "test-access",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret",
    "OVH_S3_BUCKET": "lake-test-bucket",
    "OVH_S3_REGION": "waw",
}


def test_minio_client_uses_validated_ovh_settings_and_https(minio_client_cls, monkeypatch):
    from cs_platform_common.lake_access import LakeSettings
    import cs_data_pipeline.utils.minio_client as minio_module

    settings = LakeSettings.from_environment(OVH_ENV)
    minio_args = {}
    boto_args = {}

    class _RecordingMinio:
        def __init__(self, endpoint, **kwargs):
            minio_args.update(endpoint=endpoint, **kwargs)

        def bucket_exists(self, bucket):
            return True

    monkeypatch.setattr(minio_module, "Minio", _RecordingMinio)
    monkeypatch.setattr(minio_module.boto3, "client", lambda name, **kwargs: boto_args.update(kwargs) or object())

    client = minio_client_cls(settings=settings)

    assert (client.endpoint, client.bucket, client.secure) == (
        "https://s3.waw.io.cloud.ovh.net",
        "lake-test-bucket",
        True,
    )
    assert minio_args == {
        "endpoint": "s3.waw.io.cloud.ovh.net",
        "access_key": "test-access",
        "secret_key": "test-secret",
        "secure": True,
    }
    assert boto_args["endpoint_url"] == "https://s3.waw.io.cloud.ovh.net"
    assert boto_args["region_name"] == "waw"
    assert boto_args["aws_access_key_id"] == "test-access"
    assert boto_args["aws_secret_access_key"] == "test-secret"
    assert boto_args["config"].s3["addressing_style"] == "path"


def test_minio_client_requires_contract_when_settings_not_injected(minio_client_cls, monkeypatch):
    from cs_platform_common.lake_access import REQUIRED_VARS, LakeSettingsError

    for var in REQUIRED_VARS:
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(LakeSettingsError, match="OVH_S3_ENDPOINT_URL"):
        minio_client_cls()


S3_ENV_VARS = ("S3_BUCKET_DATA_LAKE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")


def test_s3_direct_loader_without_a_bucket_fails_naming_the_variable(
    s3_direct_loader_cls, monkeypatch
):
    for var in S3_ENV_VARS:
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ValueError, match="S3_BUCKET_DATA_LAKE"):
        s3_direct_loader_cls()


def test_s3_direct_loader_still_requires_credentials(s3_direct_loader_cls, monkeypatch):
    for var in S3_ENV_VARS:
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ValueError, match="AWS credentials not configured"):
        s3_direct_loader_cls(bucket_name="arg-bucket")


def test_s3_direct_loader_uses_env_when_no_arg(s3_direct_loader_cls, monkeypatch):
    monkeypatch.setenv("S3_BUCKET_DATA_LAKE", "env-bucket-name")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env-access-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env-secret-key")

    loader = s3_direct_loader_cls()

    assert (loader.bucket_name, loader.aws_access_key_id, loader.aws_secret_access_key) == (
        "env-bucket-name",
        "env-access-key",
        "env-secret-key",
    )
    # Gap: aws_region / base_prefix have no env fallback -- always the hardcoded default
    # unless passed explicitly as an arg.
    assert loader.aws_region == "us-east-1"
    assert loader.base_prefix == "cs-data-lake/bronze"


def test_s3_direct_loader_arg_overrides_env(s3_direct_loader_cls, monkeypatch):
    monkeypatch.setenv("S3_BUCKET_DATA_LAKE", "env-bucket-name")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env-access-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env-secret-key")

    loader = s3_direct_loader_cls(
        bucket_name="arg-bucket",
        aws_access_key_id="arg-key",
        aws_secret_access_key="arg-secret",
        aws_region="eu-west-1",
    )

    assert (loader.bucket_name, loader.aws_access_key_id, loader.aws_secret_access_key, loader.aws_region) == (
        "arg-bucket",
        "arg-key",
        "arg-secret",
        "eu-west-1",
    )
