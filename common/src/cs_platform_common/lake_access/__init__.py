"""Object-storage (lake) access: validated OVH S3 settings, the ``OVH_S3_*`` contract names and the
connection builders for DuckDB, delta-rs and boto3.

Importing this package loads none of ``duckdb``, ``boto3``, ``botocore`` or ``deltalake``: each
builder imports its library inside the function that needs it.
"""

from cs_platform_common.lake_access.boto3_client import boto3_client_kwargs
from cs_platform_common.lake_access.delta_log import DeltaLogMissingError, delta_log_versions
from cs_platform_common.lake_access.delta_log_cleanup import (
    LogCleanupResult,
    cleanup_expired_logs,
    list_delta_table_uris,
    maintenance_storage_options,
    writer_post_commit_properties,
)
from cs_platform_common.lake_access.delta_options import storage_options
from cs_platform_common.lake_access.duckdb_connection import (
    LAKE_SECRET_NAME,
    LakeConnectionError,
    LakeEndpointUnreachableError,
    apply_httpfs_settings,
    build_secret_ddl,
    check_endpoint_reachable,
    connect,
    scan_path,
    sql_string_literal,
)
from cs_platform_common.lake_access.settings import (
    ACCESS_KEY_ID_VAR,
    BUCKET_VAR,
    CONTRACT_VARS,
    ENDPOINT_URL_VAR,
    REGION_VAR,
    REQUIRED_VARS,
    SECRET_ACCESS_KEY_VAR,
    LakeSettings,
    LakeSettingsError,
    describe_configured_variables,
)
from cs_platform_common.redaction import RedactedOptions

__all__ = [
    "ACCESS_KEY_ID_VAR",
    "BUCKET_VAR",
    "CONTRACT_VARS",
    "ENDPOINT_URL_VAR",
    "LAKE_SECRET_NAME",
    "REGION_VAR",
    "REQUIRED_VARS",
    "SECRET_ACCESS_KEY_VAR",
    "DeltaLogMissingError",
    "LakeConnectionError",
    "LakeEndpointUnreachableError",
    "LakeSettings",
    "LakeSettingsError",
    "LogCleanupResult",
    "RedactedOptions",
    "apply_httpfs_settings",
    "boto3_client_kwargs",
    "build_secret_ddl",
    "check_endpoint_reachable",
    "cleanup_expired_logs",
    "connect",
    "delta_log_versions",
    "describe_configured_variables",
    "list_delta_table_uris",
    "maintenance_storage_options",
    "scan_path",
    "sql_string_literal",
    "storage_options",
    "writer_post_commit_properties",
]
