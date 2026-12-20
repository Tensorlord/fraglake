"""Shared fixtures for the gold test suite.

The suite runs without any lake or platform database environment (CI sets no ``OVH_S3_*``). A
test that runs a gold_v2 ``model(dbt, con)`` entry point with ``write_gold_delta``
stubbed still resolves the target path through ``gold_v2_delta_path``, which needs
a bucket: ``GOLD_V2_BUCKET`` or else the required ``OVH_S3_BUCKET``. The fixture
below supplies a scratch bucket name, so those tests neither need nor read an
ambient lake environment, and nothing is written anywhere.
"""

from __future__ import annotations

import pytest

SCRATCH_GOLD_V2_BUCKET = "scratch-gold-v2-bucket"


@pytest.fixture
def scratch_gold_v2_bucket(monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setenv("GOLD_V2_BUCKET", SCRATCH_GOLD_V2_BUCKET)
    return SCRATCH_GOLD_V2_BUCKET
