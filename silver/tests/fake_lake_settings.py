"""A fake, valid ``OVH_S3_*`` environment and the ``LakeSettings`` built from it.

Silver tests inject this mapping instead of reading real variables
(``docs/development.md#configuration-and-secrets``); nothing here is a real credential and
nothing needs a network.
"""

from __future__ import annotations

from cs_platform_common.lake_access import LakeSettings

FAKE_LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKEACCESSKEY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKESECRETKEY",
    "OVH_S3_BUCKET": "example-lake-bucket",
    "OVH_S3_REGION": "waw",
}


def fake_maintenance_environment(**overrides: str) -> dict[str, str]:
    """The lake environment plus the bucket the destructive maintenance stages may run against."""
    expected = {"CS2_DELTA_EXPECTED_BUCKET": FAKE_LAKE_ENVIRONMENT["OVH_S3_BUCKET"]}
    return {**FAKE_LAKE_ENVIRONMENT, **expected, **overrides}


def fake_lake_environment(**overrides: str) -> dict[str, str]:
    """The valid environment with ``overrides`` applied (each negative case changes one value)."""
    return {**FAKE_LAKE_ENVIRONMENT, **overrides}


def fake_lake_settings(**overrides: str) -> LakeSettings:
    return LakeSettings.from_environment(fake_lake_environment(**overrides))
