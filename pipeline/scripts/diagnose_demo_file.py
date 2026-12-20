#!/usr/bin/env python3
"""Diagnostic script to check demo file status in MinIO."""

import os
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from cs_data_pipeline.utils.minio_client import MinIOClient
from minio.error import S3Error


def diagnose_demo_file(bucket: str, object_key: str):
    """Check if demo file exists and report its size.

    Args:
        bucket: S3 bucket name
        object_key: Object key/path (e.g., "hltv-demos/2387489-wild-vs-naturpeek-mirage.dem")
    """
    print(f"🔍 Diagnosing demo file in MinIO...")
    print(f"   Bucket: {bucket}")
    print(f"   Key: {object_key}")
    print(f"   Full path: s3://{bucket}/{object_key}")
    print()

    # Initialize MinIO client
    client = MinIOClient()

    print(f"✓ Connected to MinIO at {client.endpoint}")
    print(f"  Using credentials: {client.access_key} / {'*' * len(client.secret_key)}")
    print()

    # Check if bucket exists
    try:
        bucket_exists = client.client.bucket_exists(bucket)
        if not bucket_exists:
            print(f"❌ ERROR: Bucket '{bucket}' does not exist!")
            print()
            print("📋 Available buckets:")
            for b in client.client.list_buckets():
                print(f"   - {b.name}")
            return False
        print(f"✓ Bucket '{bucket}' exists")
    except S3Error as e:
        print(f"❌ ERROR: Failed to check bucket: {e}")
        return False

    # Try to get object metadata (stat_object)
    try:
        stat = client.client.stat_object(bucket, object_key)
        size_bytes = stat.size
        size_mb = size_bytes / (1024 * 1024)

        print(f"✓ File exists!")
        print(f"  Size: {size_bytes:,} bytes ({size_mb:.2f} MB)")
        print(f"  Last modified: {stat.last_modified}")
        print(f"  Content type: {stat.content_type}")
        print(f"  ETag: {stat.etag}")
        print()

        if size_bytes < 100:
            print(f"⚠️  WARNING: File size is suspiciously small ({size_bytes} bytes)")
            print("   This suggests the file upload failed or is corrupted.")
            return False

        if size_mb < 10:
            print(f"⚠️  WARNING: File size is smaller than expected for a CS2 demo")
            print(f"   Typical demos are 50-150 MB, this one is only {size_mb:.2f} MB")

        print("✅ File appears valid!")
        return True

    except S3Error as e:
        if e.code == 'NoSuchKey':
            print(f"❌ ERROR: File does not exist at path: {object_key}")
            print()
            print("🔎 Searching for similar files in bucket...")

            # Try to find similar files
            try:
                # Extract the parent prefix
                prefix = "/".join(object_key.split("/")[:-1])
                if prefix:
                    print(f"   Looking in directory: {prefix}/")
                    objects = list(client.client.list_objects(bucket, prefix=prefix, recursive=False))

                    if objects:
                        print(f"   Found {len(objects)} objects in this directory:")
                        for obj in objects[:10]:  # Show first 10
                            print(f"      - {obj.object_name} ({obj.size:,} bytes)")
                        if len(objects) > 10:
                            print(f"      ... and {len(objects) - 10} more")
                    else:
                        print(f"   ❌ No objects found in {prefix}/")
            except Exception as search_err:
                print(f"   Failed to search: {search_err}")
        else:
            print(f"❌ ERROR: Failed to stat object: {e}")

        return False

    except Exception as e:
        print(f"❌ ERROR: Unexpected error: {e}")
        return False


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(f"Usage: python {sys.argv[0]} <bucket> <object_key>")
    bucket, object_key = sys.argv[1], sys.argv[2]

    success = diagnose_demo_file(bucket, object_key)

    print()
    print("=" * 60)
    if success:
        print("✅ DIAGNOSIS: File is valid and accessible")
        print("   The parser should be able to read this file.")
        print("   If parser still fails, check parser S3 credentials/config.")
    else:
        print("❌ DIAGNOSIS: File is missing or corrupted")
        print("   ACTION REQUIRED:")
        print("   1. Verify the demo was uploaded to the correct bucket/path")
        print("   2. Check the demo upload logs")
        print("   3. Re-upload the demo file if needed")
    print("=" * 60)

    sys.exit(0 if success else 1)
