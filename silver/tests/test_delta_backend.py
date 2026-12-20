"""Unit tests for silver/maintenance/delta_backend.py.

Pure, no live OVH connection required: ``resolve_delta_config`` takes an
injected environment mapping and only constructs validated lake settings (no
network I/O at construction time). The only target is ``ovh``; the local MinIO
target and its ``CS2_MINIO_*`` variables were removed with the shared
lake-access primitives.
"""
from __future__ import annotations

import pytest
from cs_platform_common.lake_access import LakeSettingsError
from fake_lake_settings import fake_maintenance_environment

from silver.maintenance.delta_backend import (
    DeltaTargetError,
    OvhDeltaTarget,
    assert_endpoint_matches_target,
    resolve_delta_config,
    resolve_requested_target_label,
)


def _environment(**overrides: str) -> dict[str, str]:
    return fake_maintenance_environment(**overrides)


def test_unset_target_fails_closed():
    with pytest.raises(DeltaTargetError, match="CS2_DELTA_TARGET"):
        resolve_delta_config(environ=_environment())


def test_unrecognised_target_fails_closed():
    with pytest.raises(DeltaTargetError):
        resolve_delta_config("aws", environ=_environment())


def test_removed_minio_target_fails_closed():
    with pytest.raises(DeltaTargetError, match="'minio'"):
        resolve_delta_config("minio", environ=_environment())


def test_blank_target_fails_closed():
    with pytest.raises(DeltaTargetError):
        resolve_delta_config(environ=_environment(CS2_DELTA_TARGET="   "))


def test_ovh_target_without_lake_environment_fails_closed():
    with pytest.raises(LakeSettingsError, match="OVH_S3_ENDPOINT_URL"):
        resolve_delta_config("ovh", environ={"CS2_DELTA_EXPECTED_BUCKET": "example-lake-bucket"})


@pytest.mark.parametrize("value", [None, "", "   "])
def test_ovh_target_without_an_expected_bucket_fails_closed_naming_the_variable(value):
    environ = _environment()
    del environ["CS2_DELTA_EXPECTED_BUCKET"]
    if value is not None:
        environ["CS2_DELTA_EXPECTED_BUCKET"] = value
    with pytest.raises(DeltaTargetError, match="CS2_DELTA_EXPECTED_BUCKET"):
        resolve_delta_config("ovh", environ=environ)


def test_the_expected_bucket_is_not_derived_from_the_lake_bucket():
    """A lake bucket that changes without the expected bucket is refused: the two are
    configured separately, so the check cannot agree with itself."""
    config = resolve_delta_config(
        "ovh", environ=_environment(CS2_DELTA_EXPECTED_BUCKET="the-maintained-bucket")
    )
    assert config.expected_bucket == "the-maintained-bucket"
    with pytest.raises(DeltaTargetError, match="resolved bucket 'example-lake-bucket'"):
        assert_endpoint_matches_target(config, "ovh")


def test_ovh_target_without_region_fails_closed_naming_the_variable():
    environ = _environment()
    del environ["OVH_S3_REGION"]
    with pytest.raises(LakeSettingsError, match="OVH_S3_REGION"):
        resolve_delta_config("ovh", environ=environ)


def test_ovh_target_resolves_and_sets_unsafe_rename_and_https_only():
    config = resolve_delta_config("ovh", environ=_environment())
    assert isinstance(config, OvhDeltaTarget)
    assert config.target == "ovh"
    assert config.endpoint.startswith("https://")
    assert config.bucket == "example-lake-bucket"
    options = config.storage_options()
    # AC11
    assert options["AWS_S3_ALLOW_UNSAFE_RENAME"] == "true"
    # AC8: the OVH target stays https-only / AWS_ALLOW_HTTP never true here.
    assert options["AWS_ALLOW_HTTP"] == "false"
    assert options["AWS_REGION"] == "waw"


def test_storage_options_do_not_print_credentials():
    config = resolve_delta_config("ovh", environ=_environment())
    text = repr(config.storage_options()) + repr(config)
    assert "FAKESECRETKEY" not in text
    assert "FAKEACCESSKEY" not in text


def test_target_comes_from_the_environment_when_not_passed():
    config = resolve_delta_config(environ=_environment(CS2_DELTA_TARGET=" OVH "))
    assert config.target == "ovh"


def test_requested_label_is_independent_of_the_resolved_config():
    assert resolve_requested_target_label("OVH", environ={}) == "ovh"
    assert resolve_requested_target_label(None, environ={"CS2_DELTA_TARGET": "ovh"}) == "ovh"
    assert resolve_requested_target_label(None, environ={}) == ""


def test_assert_endpoint_matches_target_passes_for_matching_ovh():
    config = resolve_delta_config("ovh", environ=_environment())
    assert_endpoint_matches_target(config, "ovh")  # must not raise


def test_assert_endpoint_matches_target_rejects_target_label_mismatch():
    config = resolve_delta_config("ovh", environ=_environment())
    with pytest.raises(DeltaTargetError, match="does not match"):
        assert_endpoint_matches_target(config, "minio")


def test_assert_endpoint_matches_target_rejects_unexpected_bucket():
    """The contract validates the SHAPE of the bucket name; the destructive-stage
    guard checks it is the bucket the operator named for maintenance."""
    config = resolve_delta_config(
        "ovh", environ=_environment(OVH_S3_BUCKET="some-other-bucket")
    )
    with pytest.raises(DeltaTargetError, match="resolved bucket 'some-other-bucket'"):
        assert_endpoint_matches_target(config, "ovh")


def test_assert_endpoint_matches_target_rejects_non_ovh_host():
    """The correct bucket name behind a host that is not an OVH endpoint (for
    example a proxy or a different provider) is still refused."""
    config = resolve_delta_config(
        "ovh", environ=_environment(OVH_S3_ENDPOINT_URL="https://s3.example.com")
    )
    with pytest.raises(DeltaTargetError, match="does not look like an OVH endpoint"):
        assert_endpoint_matches_target(config, "ovh")


def test_assert_endpoint_matches_target_rejects_unknown_target_label():
    """NIT-7: a target label outside the recognised set that happens to match
    config.target must not silently pass (a fail-closed precondition whose
    unknown-label branch is a silent no-op is no guard)."""
    config = resolve_delta_config("ovh", environ=_environment())
    object.__setattr__(config, "target", "aws")
    with pytest.raises(DeltaTargetError, match="not a recognised target"):
        assert_endpoint_matches_target(config, "aws")
