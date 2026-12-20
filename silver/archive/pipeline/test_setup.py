"""
WSL setup verification for the local silver pipeline.

This script validates the supported local path:
- WSL/Linux shell
- Python 3.11
- Java 11
- pyspark 3.5.1
- delta-spark 3.2.0
- MinIO on http://localhost:9000
"""

import os
import sys
from pathlib import Path


EXPECTED_PYSPARK_VERSION = "3.5.1"
EXPECTED_DELTA_VERSION = "3.2.0"
DEFAULT_MINIO_ENDPOINT = "http://localhost:9000"
DEFAULT_BRONZE_BASE_PATH = "s3a://example-legacy-lake-bucket/bronze"
SMOKE_ENTITY = "kill_events"
SMOKE_DATE_FROM = "2026-04-10"
SMOKE_DATE_TO = "2026-04-13"


def _bootstrap_imports():
    # repo root (cs-platform/), parent of the `silver` package -- must be on
    # sys.path so `silver.pipeline...` resolves as a real package import.
    root_dir = Path(__file__).resolve().parents[2]
    if str(root_dir) not in sys.path:
        sys.path.insert(0, str(root_dir))

    from silver.pipeline.config_loader import load_config
    from silver.pipeline.cdf_batch_runner import run_date_batch_pipeline
    from silver.pipeline.local_runner import (
        create_local_spark_session,
        build_argument_parser,
    )

    return load_config, run_date_batch_pipeline, create_local_spark_session, build_argument_parser


def test_imports():
    """Validate Python dependencies and pinned versions."""
    print("Testing Python packages and versions...")

    try:
        import pyspark
        actual_pyspark = pyspark.__version__
        if actual_pyspark != EXPECTED_PYSPARK_VERSION:
            print(
                f"  FAIL PySpark version mismatch: expected {EXPECTED_PYSPARK_VERSION}, "
                f"found {actual_pyspark}"
            )
            return False
        print(f"  OK PySpark {actual_pyspark}")
    except ImportError as exc:
        print(f"  FAIL PySpark import failed: {exc}")
        return False

    try:
        import delta
        actual_delta = getattr(delta, "__version__", "unknown")
        if actual_delta != EXPECTED_DELTA_VERSION:
            print(
                f"  FAIL delta-spark version mismatch: expected {EXPECTED_DELTA_VERSION}, "
                f"found {actual_delta}"
            )
            return False
        print(f"  OK delta-spark {actual_delta}")
    except ImportError as exc:
        print(f"  FAIL delta-spark import failed: {exc}")
        return False

    try:
        import yaml  # noqa: F401
        print("  OK PyYAML")
    except ImportError as exc:
        print(f"  FAIL PyYAML import failed: {exc}")
        return False

    return True


def test_spark_session(create_local_spark_session, minio_endpoint=DEFAULT_MINIO_ENDPOINT):
    """Create the local Spark session through the supported bootstrap."""
    print("\nTesting local Spark bootstrap...")
    try:
        spark = create_local_spark_session(
            minio_endpoint=minio_endpoint,
            hive_metastore_uri=os.getenv("THRIFT_HIVE_METASTORE_URI", ""),
        )
        print(f"  OK Spark {spark.version}")
        return spark
    except Exception as exc:
        print(f"  FAIL Spark bootstrap failed: {exc}")
        return None


def test_minio_connection(spark, base_path=DEFAULT_BRONZE_BASE_PATH):
    """Validate MinIO connectivity and bronze Delta visibility."""
    print("\nTesting MinIO bronze access...")
    try:
        df = spark.read.format("delta").load(f"{base_path}/{SMOKE_ENTITY}/")
        count = df.count()
        print(f"  OK MinIO bronze path readable: {base_path}/{SMOKE_ENTITY}/")
        print(f"  OK {SMOKE_ENTITY} rows visible: {count:,}")
        return True
    except Exception as exc:
        print(f"  FAIL MinIO bronze access failed: {exc}")
        return False


def test_config_loading(load_config):
    """Validate config loading and freeze bronze source override."""
    config_path = Path(__file__).resolve().parent / "config_local.yaml"
    print("\nTesting config loading...")
    try:
        config = load_config(str(config_path))
        bronze_source_name = config.resolve_bronze_source_name("freeze_events")
        print(f"  OK Config loaded from {config_path}")
        print(f"  OK freeze_events bronze source: {bronze_source_name}")
        return config
    except Exception as exc:
        print(f"  FAIL Config loading failed: {exc}")
        return None


def test_cli_parser(build_argument_parser):
    """Ensure the local runner exposes the supported date-range CLI."""
    print("\nTesting local runner CLI...")
    parser = build_argument_parser()
    args = parser.parse_args(
        [
            "--entities",
            SMOKE_ENTITY,
            "--match-date-from",
            SMOKE_DATE_FROM,
            "--match-date-to",
            SMOKE_DATE_TO,
            "--no-write",
        ]
    )
    if args.match_date_from != SMOKE_DATE_FROM or args.match_date_to != SMOKE_DATE_TO:
        print("  FAIL Date-range flags were not parsed correctly")
        return False
    print("  OK Date-range CLI flags are available")
    return True


def test_date_batch_invocation(run_date_batch_pipeline, spark, config):
    """Run the supported smoke date-range path without writing output."""
    print("\nTesting date-batch invocation path...")
    try:
        results = run_date_batch_pipeline(
            config_path=str(Path(__file__).resolve().parent / "config_local.yaml"),
            match_date_from=SMOKE_DATE_FROM,
            match_date_to=SMOKE_DATE_TO,
            entities=[SMOKE_ENTITY],
            spark=spark,
            config=config,
            write_output=False,
            output_format="minio",
        )
        if SMOKE_ENTITY not in results:
            print(f"  FAIL No result returned for {SMOKE_ENTITY}")
            return False
        print(f"  OK Date-batch dry-run succeeded for {SMOKE_ENTITY}")
        return True
    except Exception as exc:
        print(f"  FAIL Date-batch invocation failed: {exc}")
        return False


def main():
    """Run all supported WSL readiness checks."""
    print("=" * 80)
    print("CS2 SILVER PIPELINE - WSL READINESS VERIFICATION")
    print("=" * 80)
    print("Supported target: WSL/Linux only")
    print(f"Expected PySpark: {EXPECTED_PYSPARK_VERSION}")
    print(f"Expected delta-spark: {EXPECTED_DELTA_VERSION}")
    print("=" * 80)

    load_config, run_date_batch_pipeline, create_local_spark_session, build_argument_parser = _bootstrap_imports()

    all_passed = True
    if not test_imports():
        all_passed = False

    config = test_config_loading(load_config)
    if config is None:
        all_passed = False

    if not test_cli_parser(build_argument_parser):
        all_passed = False

    spark = test_spark_session(create_local_spark_session)
    if spark is None:
        all_passed = False
        print("\nCannot continue without Spark.")
        sys.exit(1)

    if not test_minio_connection(spark):
        all_passed = False

    if config is not None and not test_date_batch_invocation(run_date_batch_pipeline, spark, config):
        all_passed = False

    print("\n" + "=" * 80)
    if all_passed:
        print("ALL CHECKS PASSED")
        print("\nCanonical smoke command:")
        print(
            "python pipeline/local_runner.py "
            "--config pipeline/config_local.yaml "
            "--init-catalog-sql "
            "--entities kill_events "
            "--no-write"
        )
        print("\nCanonical date-range command:")
        print(
            "python pipeline/local_runner.py "
            "--config pipeline/config_local.yaml "
            "--init-catalog-sql "
            "--entities kill_events freeze_events "
            f"--match-date-from {SMOKE_DATE_FROM} "
            f"--match-date-to {SMOKE_DATE_TO} "
            "--no-write"
        )
    else:
        print("ONE OR MORE CHECKS FAILED")
    print("=" * 80)

    try:
        spark.stop()
        print("\nSpark session stopped")
    except Exception:
        pass

    sys.exit(0 if all_passed else 1)


if __name__ == "__main__":
    main()
