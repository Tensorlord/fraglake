"""Gate for the built wheel: run it with the wheel's own interpreter, outside the source tree.

    <venv>/bin/python -I common/ci/check_installed_wheel.py

Fails (non-zero exit, message on stderr) unless the package is imported from site-packages, ships
its ``py.typed`` marker, declares no hard dependency, and importing the capability modules loads
neither duckdb nor boto3.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import sys

DISTRIBUTION = "cs-platform-common"
OPTIONAL_EXTRAS = ("duckdb", "boto3", "botocore", "deltalake")


def main() -> list[str]:
    failures: list[str] = []

    package = importlib.import_module("cs_platform_common")
    location = str(package.__file__)
    if "site-packages" not in location.replace("\\", "/"):
        failures.append("cs_platform_common was not imported from site-packages")

    files = {str(f).replace("\\", "/") for f in importlib.metadata.files(DISTRIBUTION) or []}
    if "cs_platform_common/py.typed" not in files:
        failures.append("the wheel does not contain cs_platform_common/py.typed")

    hard = [r for r in importlib.metadata.requires(DISTRIBUTION) or [] if "extra ==" not in r]
    if hard:
        failures.append(f"the wheel declares hard dependencies: {hard}")

    for module in (
        "cs_platform_common.artifact_store",
        "cs_platform_common.lake_access",
        "cs_platform_common.redaction",
    ):
        importlib.import_module(module)
    loaded = [m for m in OPTIONAL_EXTRAS if m in sys.modules]
    if loaded:
        failures.append(f"importing the capability modules loaded optional extras: {loaded}")

    from cs_platform_common.lake_access import LakeSettings

    settings = LakeSettings.from_environment(
        {
            "OVH_S3_ENDPOINT_URL": "s3.example.invalid",
            "OVH_S3_ACCESS_KEY_ID": "check-key",
            "OVH_S3_SECRET_ACCESS_KEY": "check-secret",
            "OVH_S3_BUCKET": "check-bucket",
            "OVH_S3_REGION": "check-region",
        }
    )
    if settings.endpoint_url != "https://s3.example.invalid" or "check-secret" in repr(settings):
        failures.append("LakeSettings smoke check failed")

    return failures


if __name__ == "__main__":
    problems = main()
    for problem in problems:
        print(f"FAIL: {problem}", file=sys.stderr)
    if not problems:
        print("installed wheel OK")
    sys.exit(1 if problems else 0)
