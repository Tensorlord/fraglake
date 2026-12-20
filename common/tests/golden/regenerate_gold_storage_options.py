"""Regenerate ``gold_storage_options.json``: what the repository's current OVH resolvers return.

Run from the repository root with duckdb and boto3 installed (the silver module imports them):

    python common/tests/golden/regenerate_gold_storage_options.py

The golden file records, for the fixed FAKE environment below,
  - ``cs_platform_common.lake_access.storage_options`` (read path), and
  - ``silver.maintenance.delta_backend.OvhDeltaTarget.storage_options`` (write path: the same
    options plus ``AWS_S3_ALLOW_UNSAFE_RENAME``).
It is output of the pre-existing code, so a change to it needs review against the spec.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "example-lake-bucket",
    "OVH_S3_REGION": "waw",
}
COMMAND = "python common/tests/golden/regenerate_gold_storage_options.py"
OUTPUT = Path(__file__).resolve().with_name("gold_storage_options.json")
REPOSITORY_ROOT = Path(__file__).resolve().parents[3]


def main() -> None:
    sys.path.insert(0, str(REPOSITORY_ROOT))
    sys.path.insert(0, str(REPOSITORY_ROOT / "common" / "src"))
    from silver.maintenance.delta_backend import OvhDeltaTarget

    from cs_platform_common.lake_access import LakeSettings, storage_options

    settings = LakeSettings.from_environment(ENVIRONMENT)
    golden = {
        "command": COMMAND,
        "environment": ENVIRONMENT,
        "gold_get_ovh_storage_options": dict(storage_options(settings, allow_unsafe_rename=False)),
        "silver_ovh_delta_target_storage_options": dict(
            OvhDeltaTarget(settings, expected_bucket=settings.bucket).storage_options()
        ),
    }
    OUTPUT.write_text(
        json.dumps(golden, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n"
    )
    print(f"wrote {OUTPUT}")


if __name__ == "__main__":
    main()
