import os
import sys

import pytest

try:
    from pyspark.sql import SparkSession
    _PYSPARK_AVAILABLE = True
except ImportError:
    _PYSPARK_AVAILABLE = False


# Historical note: this package was formerly developed as a standalone repo
# (`databricks_cs_transformations`, importable as `Demoinfocs.databricks_cs_transformations`)
# and tests imported it under that dotted path via a sys.modules alias shim
# registered here. Since the 2026-07-06 monorepo consolidation this code lives
# at cs-platform/silver/ and is a real, directly importable `silver` package,
# so the shim was removed and tests now
# import `silver...` / `silver.pipeline...` directly. ROOT_DIR below (the repo
# root, parent of `silver/`) is what makes that plain package import resolve.
ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)


@pytest.fixture(scope="session")
def spark():
    if not _PYSPARK_AVAILABLE:
        pytest.skip("pyspark not installed")
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("silver_tests")
        .getOrCreate()
    )
    yield spark
    spark.stop()
