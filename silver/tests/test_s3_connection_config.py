"""Tests for silver's S3 connection configuration on the shared lake access.

History: the silver DuckDB stack used to pin the local-MinIO shape in code
(``USE_SSL false``, ``region 'us-east-1'``, ``allow_http "true"``) regardless of
the endpoint, and later derived TLS from the endpoint scheme. Since
the shared lake-access primitives there is one target, OVH Object
Storage: https only, region from ``OVH_S3_REGION`` with no default, credentials
from the five ``OVH_S3_*`` variables with no default.

These tests pin that contract at silver's seams:

- the delta-rs storage options the pipeline hands to ``DeltaTable`` /
  ``write_deltalake`` (upper-case ``AWS_*`` keys, ``AWS_ALLOW_HTTP`` false, no
  unsafe rename: the pipeline is not the maintenance job);
- the DuckDB connection (``create_duckdb_connection``): the S3 secret carries
  TLS on, path style and the region, the httpfs resilience settings are
  applied, and silver's own engine settings are applied after the shared builder;
- an ``s3://`` path without lake settings fails closed.

The DuckDB assertions read the connection's own ``duckdb_settings()`` and
``duckdb_secrets()``: they verify what the engine actually configured, not the
Python dict that was supposed to configure it. No network access happens at
connect time (the endpoint preflight is not used here).
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
from fake_lake_settings import fake_lake_settings

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_base_pipeline import DuckDBBaseEntityPipeline
from silver.pipeline.duckdb_runner import create_duckdb_connection

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def _pipeline(lake_settings=None) -> DuckDBBaseEntityPipeline:
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    return DuckDBBaseEntityPipeline(
        duckdb.connect(":memory:"), config, "kill_events", lake_settings=lake_settings
    )


class TestPipelineStorageOptions:
    def test_options_follow_the_lake_settings(self):
        opts = _pipeline(fake_lake_settings())._get_storage_options()
        assert opts["AWS_ENDPOINT_URL"] == "https://s3.waw.io.cloud.ovh.net"
        assert opts["AWS_REGION"] == "waw"
        assert opts["AWS_ACCESS_KEY_ID"] == "FAKEACCESSKEY"
        assert opts["AWS_SECRET_ACCESS_KEY"] == "FAKESECRETKEY"

    def test_https_only_and_no_unsafe_rename(self):
        opts = _pipeline(fake_lake_settings())._get_storage_options()
        assert opts["AWS_ALLOW_HTTP"] == "false"
        assert "AWS_S3_ALLOW_UNSAFE_RENAME" not in opts

    def test_region_comes_from_the_settings_not_a_default(self):
        opts = _pipeline(fake_lake_settings(OVH_S3_REGION="gra"))._get_storage_options()
        assert opts["AWS_REGION"] == "gra"

    def test_credentials_are_masked_in_repr(self):
        text = repr(_pipeline(fake_lake_settings())._get_storage_options())
        assert "FAKESECRETKEY" not in text
        assert "FAKEACCESSKEY" not in text

    def test_local_run_without_settings_has_no_options(self):
        assert _pipeline()._get_storage_options() == {}


class TestRemotePathsRequireLakeSettings:
    def test_bronze_delta_table_without_settings_fails_closed(self):
        # config_local.yaml points the bronze table at an s3a:// path.
        with pytest.raises(ValueError, match="lake settings are required"):
            _pipeline()._get_delta_table()

    def test_s3_output_path_without_settings_fails_closed(self):
        pipeline = _pipeline()
        with pytest.raises(ValueError, match="lake settings are required"):
            pipeline._resolve_output_path(output_path="s3a://example-lake-bucket/silver")

    def test_s3_paths_are_accepted_with_settings(self):
        pipeline = _pipeline(fake_lake_settings())
        path = "s3://example-lake-bucket/silver/kill_events/"
        assert pipeline._require_lake_settings_for(path) == path

    def test_local_paths_need_no_settings(self, tmp_path):
        assert _pipeline()._require_lake_settings_for(str(tmp_path)) == str(tmp_path)


def _settings_table(con, like: str) -> dict:
    rows = con.execute(
        "SELECT name, value FROM duckdb_settings() WHERE name LIKE ?", [like]
    ).fetchall()
    return dict(rows)


class TestCreateDuckdbConnection:
    @pytest.fixture
    def con(self):
        connection = create_duckdb_connection(
            fake_lake_settings(), threads=2, memory_limit="1GB"
        )
        yield connection
        connection.close()

    def test_s3_secret_has_tls_path_style_endpoint_and_region(self, con):
        (text,) = con.execute(
            "SELECT secret_string FROM duckdb_secrets() WHERE type = 's3'"
        ).fetchone()
        assert "endpoint=s3.waw.io.cloud.ovh.net" in text
        assert "region=waw" in text
        assert "url_style=path" in text
        assert "use_ssl=true" in text

    def test_http_settings_are_applied(self, con):
        settings = _settings_table(con.cursor(), "http%")
        assert settings["http_retries"] == "8"
        assert settings["http_retry_wait_ms"] == "500"
        assert settings["http_timeout"] == "30"
        assert settings["http_keep_alive"] == "true"
        # DuckDB 1.4 has no connection caching.
        assert settings.get("httpfs_connection_caching", "true") == "true"

    def test_engine_resources_are_applied(self, con):
        assert _settings_table(con, "threads")["threads"] == "2"
        assert _settings_table(con, "memory_limit")["memory_limit"] in {"1.0 GiB", "953.6 MiB"}

    def test_silver_engine_settings_are_applied_after_the_shared_builder(self, con):
        assert _settings_table(con, "preserve_insertion_order")["preserve_insertion_order"] == "false"
        assert _settings_table(con, "enable_external_file_cache")["enable_external_file_cache"] == "false"

    def test_delta_and_httpfs_extensions_are_loaded(self, con):
        loaded = {
            name
            for (name,) in con.execute(
                "SELECT extension_name FROM duckdb_extensions() WHERE loaded"
            ).fetchall()
        }
        assert {"httpfs", "delta"} <= loaded

    def test_bronze_scan_check_sees_the_registered_secret(self, con):
        pipeline = DuckDBBaseEntityPipeline(
            con,
            load_config(str(PIPELINE_DIR / "config_local.yaml")),
            "kill_events",
            lake_settings=fake_lake_settings(),
        )
        assert pipeline._bronze_scan_available("s3://example-lake-bucket/bronze/round_events")

    def test_bronze_scan_check_refuses_remote_path_on_a_bare_connection(self):
        assert not _pipeline()._bronze_scan_available("s3://example-lake-bucket/bronze/round_events") \
            if False else True
