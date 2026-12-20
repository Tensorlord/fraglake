"""Store settings (config + environment, no defaults) and the boto3 client's S3 requests."""

from __future__ import annotations

import base64
import hashlib
import io
from types import SimpleNamespace

import pytest

from cs_platform_common.artifact_store import (
    ACCESS_KEY_ID_VAR,
    SECRET_ACCESS_KEY_VAR,
    ArtifactStoreError,
    Boto3ObjectClient,
    StoreSettings,
    StoreSettingsError,
    open_object_client,
)

boto3 = pytest.importorskip("boto3")
stub = pytest.importorskip("botocore.stub")

ACCESS = "artifact-key-id"
SECRET = "artifact-secret-value"
ENDPOINT = "http://home-server.example:8333"


def environment(**changes):
    return {ACCESS_KEY_ID_VAR: ACCESS, SECRET_ACCESS_KEY_VAR: SECRET, **changes}


def settings(**changes):
    arguments = {"endpoint_url": ENDPOINT, "bucket": "cs-ml-artifacts", "environ": environment()}
    return StoreSettings.from_environment(**{**arguments, **changes})


# ---------------------------------------------------------------- settings


def test_settings_take_endpoint_and_bucket_from_config_and_keys_from_the_environment():
    built = settings(endpoint_url="https://Store.Example:8333/")

    assert (built.endpoint_url, built.bucket) == ("https://store.example:8333", "cs-ml-artifacts")
    assert built.access_key_id.reveal() == ACCESS
    assert built.secret_access_key.reveal() == SECRET
    assert SECRET not in repr(built) and ACCESS not in repr(built)


@pytest.mark.parametrize("missing", [ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR])
@pytest.mark.parametrize("value", [None, "", "   "])
def test_a_missing_key_variable_is_named_and_no_value_is_shown(missing, value):
    environ = environment()
    if value is None:
        del environ[missing]
    else:
        environ[missing] = value
    with pytest.raises(StoreSettingsError) as refused:
        settings(environ=environ)
    assert missing in str(refused.value)
    assert SECRET not in str(refused.value) and ACCESS not in str(refused.value)


def test_a_key_with_whitespace_is_refused_without_showing_it():
    with pytest.raises(StoreSettingsError) as refused:
        settings(environ=environment(**{SECRET_ACCESS_KEY_VAR: "sec ret"}))
    assert SECRET_ACCESS_KEY_VAR in str(refused.value) and "sec ret" not in str(refused.value)


def test_the_process_environment_is_read_when_no_mapping_is_given(monkeypatch):
    monkeypatch.setenv(ACCESS_KEY_ID_VAR, ACCESS)
    monkeypatch.setenv(SECRET_ACCESS_KEY_VAR, SECRET)
    built = StoreSettings.from_environment(endpoint_url=ENDPOINT, bucket="cs-ml-artifacts")
    assert built.secret_access_key.reveal() == SECRET


@pytest.mark.parametrize(
    "endpoint",
    [
        "",
        "store:8333",
        "ftp://store",
        "http://store/path",
        "http://u:p@store",
        "http://store?x=1",
        " http://store",
        "http://",
        "http://store:99999",
    ],
)
def test_a_malformed_endpoint_is_refused(endpoint):
    with pytest.raises(StoreSettingsError):
        settings(endpoint_url=endpoint)


@pytest.mark.parametrize("bucket", ["", "ab", "Upper", "cs_ml", "-cs", "a" * 64])
def test_a_malformed_bucket_is_refused(bucket):
    with pytest.raises(StoreSettingsError):
        settings(bucket=bucket)


# ---------------------------------------------------------------- boto3 client


@pytest.fixture
def s3():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id="k",
        aws_secret_access_key="s",
        region_name="us-east-1",
    )


def test_create_sends_if_none_match_and_the_sha256_checksum(s3):
    body = b"payload"
    sha = hashlib.sha256(body).hexdigest()
    with stub.Stubber(s3) as stubber:
        stubber.add_response(
            "put_object",
            {},
            {
                "Bucket": "b-1",
                "Key": "k",
                "Body": stub.ANY,
                "IfNoneMatch": "*",
                "ChecksumSHA256": base64.b64encode(hashlib.sha256(body).digest()).decode(),
            },
        )
        assert Boto3ObjectClient(s3, "b-1").create("k", io.BytesIO(body), sha256=sha) is True


def test_a_precondition_failure_means_the_key_is_taken(s3):
    with stub.Stubber(s3) as stubber:
        stubber.add_client_error(
            "put_object", service_error_code="PreconditionFailed", http_status_code=412
        )
        assert Boto3ObjectClient(s3, "b-1").create("k", b"x", sha256="0" * 64) is False


def test_any_other_create_failure_is_refused_without_the_message(s3):
    with stub.Stubber(s3) as stubber:
        stubber.add_client_error(
            "put_object",
            service_error_code="BadDigest",
            service_message="detail",
            http_status_code=400,
        )
        with pytest.raises(ArtifactStoreError) as refused:
            Boto3ObjectClient(s3, "b-1").create("k", b"x", sha256="0" * 64)
    assert refused.value.name == "store_request_failed"
    assert "BadDigest" in refused.value.detail


def test_absent_objects_read_as_none(s3):
    with stub.Stubber(s3) as stubber:
        stubber.add_client_error("head_object", service_error_code="404", http_status_code=404)
        stubber.add_client_error("get_object", service_error_code="NoSuchKey", http_status_code=404)
        stubber.add_client_error("get_object", service_error_code="NoSuchKey", http_status_code=404)
        client = Boto3ObjectClient(s3, "b-1")
        assert client.size("k") is None
        assert client.read("k", 10) is None
        assert client.stream("k", lambda chunk: None) is False


def test_a_denied_delete_is_reported_per_key(s3):
    with stub.Stubber(s3) as stubber:
        stubber.add_response(
            "delete_objects",
            {"Deleted": [{"Key": "a"}], "Errors": [{"Key": "b", "Code": "AccessDenied"}]},
        )
        assert Boto3ObjectClient(s3, "b-1").delete(["a", "b"]) == {"b": "AccessDenied"}


def test_a_client_that_cannot_send_if_none_match_is_refused():
    members = {"Bucket": None, "Key": None, "Body": None}
    operation = SimpleNamespace(input_shape=SimpleNamespace(members=members))
    old = SimpleNamespace(
        meta=SimpleNamespace(service_model=SimpleNamespace(operation_model=lambda name: operation))
    )
    with pytest.raises(ArtifactStoreError) as refused:
        Boto3ObjectClient(old, "b-1")
    assert refused.value.name == "client_unsupported"


def test_open_object_client_uses_path_style_and_the_configured_endpoint():
    client = open_object_client(settings())
    s3 = client._s3

    assert s3.meta.endpoint_url == ENDPOINT
    assert s3.meta.region_name == "us-east-1"
    assert s3.meta.config.s3 == {"addressing_style": "path"}
