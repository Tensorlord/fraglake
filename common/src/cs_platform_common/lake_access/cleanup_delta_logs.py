"""Command: delete the expired Delta log files of every table at or under the given roots.

    python -m cs_platform_common.lake_access.cleanup_delta_logs s3://bucket/bronze s3://bucket/silver

Reads the ``OVH_S3_*`` settings (boto3 and deltalake extras). ``--list`` only prints the tables
found. One table at a time; the exit code is 1 when a table failed or a root holds no table.
Safe to run again, and safe beside writers: only files past the table's retention and older than
its checkpoint are deleted.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from cs_platform_common.lake_access.boto3_client import boto3_client_kwargs
from cs_platform_common.lake_access.delta_log_cleanup import (
    cleanup_expired_logs,
    list_delta_table_uris,
)
from cs_platform_common.lake_access.delta_options import storage_options
from cs_platform_common.lake_access.settings import LakeSettings


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m cs_platform_common.lake_access.cleanup_delta_logs",
        description="Delete the expired Delta log files of every table at or under the roots.",
    )
    parser.add_argument("roots", nargs="+", metavar="s3://bucket/prefix")
    parser.add_argument("--list", action="store_true", help="print the tables, delete nothing")
    args = parser.parse_args(argv)

    import boto3

    settings = LakeSettings.from_environment()
    s3_client = boto3.client("s3", **boto3_client_kwargs(settings))
    # No commit is made, so the single-writer rename flag is not needed.
    options = storage_options(settings, allow_unsafe_rename=False)

    exit_code = 0
    for root in args.roots:
        tables = list_delta_table_uris(s3_client, root)
        if not tables:
            print(f"no Delta table at or under {root}", file=sys.stderr)
            exit_code = 1
        for table_uri in tables:
            if args.list:
                print(table_uri)
                continue
            result = cleanup_expired_logs(table_uri, options)
            line = f"{table_uri} status={result['status']} attempts={result['attempts']}"
            if result["status"] == "cleaned":
                print(line, flush=True)
            else:
                print(f"{line} error={result['error']}", file=sys.stderr, flush=True)
                exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
