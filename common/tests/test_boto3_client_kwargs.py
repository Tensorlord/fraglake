"""boto3 client arguments: endpoint, signing, path addressing, redaction.

Expectations come from the contract (SigV4, path-style bucket addressing, https endpoint, the
settings' region); the client is built offline and inspected, nothing is sent.
"""

from __future__ import annotations

import logging
import subprocess
import sys

import pytest

from cs_platform_common.lake_access import LakeSettings
from cs_platform_common.lake_access.boto3_client import BOTO3_SECRET_KEYS, boto3_client_kwargs
from cs_platform_common.redaction import REDACTED_TEXT

ENDPOINT = "https://s3.waw.io.cloud.ovh.net"
ACCESS_KEY = "FAKE-ACCESS-KEY-FOR-TEST-ONLY"
SECRET_KEY = "FAKE-SECRET-KEY-FOR-TEST-ONLY"
BUCKET = "example-lake-bucket"
REGION = "waw"

boto3 = pytest.importorskip("boto3")


def _settings() -> LakeSettings:
    return LakeSettings(
        endpoint_url=ENDPOINT,
        access_key_id=ACCESS_KEY,
        secret_access_key=SECRET_KEY,
        bucket=BUCKET,
        region=REGION,
    )


def test_kwargs_carry_endpoint_credentials_and_region():
    kwargs = boto3_client_kwargs(_settings())

    assert kwargs["endpoint_url"] == ENDPOINT
    assert kwargs["aws_access_key_id"] == ACCESS_KEY
    assert kwargs["aws_secret_access_key"] == SECRET_KEY
    assert kwargs["region_name"] == REGION
    assert set(kwargs) == {
        "endpoint_url",
        "aws_access_key_id",
        "aws_secret_access_key",
        "region_name",
        "config",
    }


def test_config_selects_sigv4_and_path_addressing():
    config = boto3_client_kwargs(_settings())["config"]

    assert config.signature_version == "s3v4"
    assert config.s3 == {"addressing_style": "path"}


def test_a_client_built_from_the_kwargs_signs_v4_in_path_style():
    client = boto3.client("s3", **boto3_client_kwargs(_settings()))

    url = client.generate_presigned_url(
        "get_object", Params={"Bucket": BUCKET, "Key": "silver/x.parquet"}, ExpiresIn=60
    )

    assert client.meta.endpoint_url == ENDPOINT
    assert client.meta.region_name == REGION
    assert url.startswith(f"{ENDPOINT}/{BUCKET}/silver/x.parquet?")  # bucket in the path
    assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in url
    assert f"X-Amz-Credential={ACCESS_KEY}%2F" in url
    assert f"%2F{REGION}%2Fs3%2Faws4_request" in url


def test_display_forms_mask_the_credentials(caplog: pytest.LogCaptureFixture):
    kwargs = boto3_client_kwargs(_settings())

    with caplog.at_level(logging.DEBUG):
        logging.getLogger("lake").info("kwargs: %s", kwargs)
    forms = [repr(kwargs), str(kwargs), f"{kwargs}", repr(kwargs.copy()), caplog.text]

    for text in forms:
        assert ACCESS_KEY not in text
        assert SECRET_KEY not in text
    assert all(REDACTED_TEXT in text for text in forms)
    assert kwargs.secret_keys == BOTO3_SECRET_KEYS == {"aws_access_key_id", "aws_secret_access_key"}
    assert ENDPOINT in repr(kwargs)


def test_a_non_settings_argument_is_rejected():
    with pytest.raises(TypeError, match="LakeSettings"):
        boto3_client_kwargs({"endpoint_url": ENDPOINT})  # type: ignore[arg-type]


def test_importing_the_module_needs_no_botocore():
    code = (
        "import sys; sys.modules['botocore'] = None; "
        "import cs_platform_common.lake_access.boto3_client as m; "
        "from cs_platform_common.lake_access import LakeSettings; "
        "s = LakeSettings(endpoint_url='https://s3.waw.io.cloud.ovh.net', access_key_id='a', "
        "secret_access_key='b', bucket='some-bucket', region='waw'); "
        "\ntry:\n    m.boto3_client_kwargs(s)\nexcept ImportError as e:\n"
        "    assert 'cs-platform-common[boto3]' in str(e)\nelse:\n    raise SystemExit('no error')"
    )

    result = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)

    assert result.returncode == 0, result.stderr
