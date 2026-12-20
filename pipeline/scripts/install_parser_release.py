#!/usr/bin/env python3
"""Install a pinned bronze-parser release binary from a VPS-reachable artifact store.

Provisions the Linux parser binary that ``PARSER_BINARY_PATH`` points at
(default ``/opt/airflow/parsers/parser.exe``) from a versioned release prefix
holding ``SHA256SUMS`` and the release binaries. The caller names the release
(``--version`` or ``PARSER_RELEASE_VERSION``) and the SHA-256 it expects of the
Linux binary (``--expected-sha256``); neither has a default. Both the release's
``SHA256SUMS`` entry and the fetched bytes must match that digest BEFORE the
binary is installed; a mismatch aborts the install and leaves any previously
installed binary untouched.

Source layouts supported:

- OVH object storage (the VPS-reachable source, see ``docs/deployment.md``):
  the lake bucket
  with release root ``example-parser-artifacts/releases``.
- The legacy local-MinIO dedicated bucket: pass ``--bucket example-parser-artifacts
  --release-root releases``.
- A local directory shaped like a release root (``--source-dir``), for
  offline installs and verification drills.

Configuration is resolved at the edge from CLI flags, then environment
variables: ``PARSER_ARTIFACTS_S3_ENDPOINT``/``OVH_S3_ENDPOINT_URL``,
``PARSER_ARTIFACTS_BUCKET``/``OVH_S3_BUCKET``,
``PARSER_ARTIFACTS_S3_REGION``/``OVH_S3_REGION``,
``PARSER_ARTIFACTS_RELEASE_ROOT``, and credentials from
``AWS_ACCESS_KEY_ID``/``AWS_SECRET_ACCESS_KEY`` or the ``OVH_S3_*`` pair.
Missing configuration is a hard error that names the missing variables;
secret values are never logged.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

logger = logging.getLogger(__name__)

DEFAULT_RELEASE_ROOT = "example-parser-artifacts/releases"
BINARY_NAME_TEMPLATE = "bronze_parser_{version}_{goos}_{goarch}"
LINUX_BINARY_MODE = 0o755
SHA256_HEX = re.compile(r"[0-9a-f]{64}")


class InstallError(RuntimeError):
    """Provisioning failed; nothing was installed or the previous binary was kept."""


class ArtifactSource(Protocol):
    """Reads release artifacts by key relative to the release root."""

    def read(self, key: str) -> bytes: ...


@dataclass(frozen=True)
class LocalDirArtifactSource:
    root: Path

    def read(self, key: str) -> bytes:
        try:
            return (self.root / key).read_bytes()
        except FileNotFoundError as exc:
            raise InstallError(f"artifact not found under {self.root}: {key}") from exc


class S3GetObjectClient(Protocol):
    """Narrow S3 client surface: only what S3ArtifactSource calls."""

    def get_object(self, *, Bucket: str, Key: str) -> Any: ...  # noqa: N803 - boto3 kwarg names


@dataclass(frozen=True)
class S3ArtifactSource:
    client: S3GetObjectClient
    bucket: str

    def read(self, key: str) -> bytes:
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            raise InstallError(
                f"failed to fetch s3://{self.bucket}/{key}: {type(exc).__name__}"
            ) from exc
        return response["Body"].read()


@dataclass(frozen=True)
class S3Config:
    endpoint_url: str
    region: str
    bucket: str
    release_root: str
    access_key: str
    secret_key: str


def release_binary_name(version: str, goos: str = "linux", goarch: str = "amd64") -> str:
    return BINARY_NAME_TEMPLATE.format(version=version, goos=goos, goarch=goarch)


def parse_sha256sums(text: str) -> dict[str, str]:
    sums: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        digest, _, name = line.partition(" ")
        name = name.lstrip(" *")
        if not digest or not name:
            raise InstallError(f"malformed SHA256SUMS line: {line!r}")
        sums[name] = digest.lower()
    if not sums:
        raise InstallError("SHA256SUMS is empty")
    return sums


def install_parser_release(
    *,
    version: str,
    expected_sha256: str,
    dest: Path,
    source: ArtifactSource,
    release_root: str = "",
) -> Path:
    """Fetch + checksum-verify + atomically install the pinned Linux binary.

    ``expected_sha256`` is the pin: the release's ``SHA256SUMS`` entry and the
    fetched binary must both equal it. Idempotent: an already-installed binary
    with that digest is kept as-is. On any verification failure the existing
    ``dest`` (if any) is left untouched and ``InstallError`` is raised.
    """
    expected = expected_sha256.strip().lower()
    if not SHA256_HEX.fullmatch(expected):
        raise InstallError(f"expected sha256 must be 64 hex characters, got {expected_sha256!r}")

    prefix = f"{release_root}/{version}" if release_root else version
    sums = parse_sha256sums(source.read(f"{prefix}/SHA256SUMS").decode("utf-8"))

    binary_name = release_binary_name(version)
    published = sums.get(binary_name)
    if published is None:
        raise InstallError(
            f"SHA256SUMS for {version} has no entry for {binary_name}; "
            f"entries present: {sorted(sums)}"
        )
    if published != expected:
        raise InstallError(
            f"checksum mismatch for {binary_name} from release {version}: "
            f"expected {expected}, SHA256SUMS lists {published}. Refusing to install."
        )

    if dest.exists():
        installed = hashlib.sha256(dest.read_bytes()).hexdigest()
        if installed == expected:
            logger.info("parser %s already installed at %s (sha256 match); nothing to do", version, dest)
            return dest
        logger.warning("existing binary at %s fails the pinned checksum; replacing", dest)

    payload = source.read(f"{prefix}/{binary_name}")
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected:
        raise InstallError(
            f"checksum mismatch for {binary_name} from release {version}: "
            f"expected {expected}, got {actual}. Refusing to install."
        )

    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=dest.parent, prefix=f".{dest.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as tmp_file:
            tmp_file.write(payload)
        os.chmod(tmp_name, LINUX_BINARY_MODE)
        os.replace(tmp_name, dest)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise

    logger.info("installed parser %s -> %s (sha256 %s)", version, dest, actual)
    return dest


def _first_env(*names: str) -> str:
    for name in names:
        value = os.getenv(name, "").strip()
        if value:
            return value
    return ""


def resolve_s3_config(args: argparse.Namespace) -> S3Config:
    endpoint = args.endpoint_url or _first_env("PARSER_ARTIFACTS_S3_ENDPOINT", "OVH_S3_ENDPOINT_URL")
    bucket = args.bucket or _first_env("PARSER_ARTIFACTS_BUCKET", "OVH_S3_BUCKET")
    region = args.region or _first_env("PARSER_ARTIFACTS_S3_REGION", "OVH_S3_REGION") or "us-east-1"
    release_root = args.release_root or _first_env("PARSER_ARTIFACTS_RELEASE_ROOT") or DEFAULT_RELEASE_ROOT
    access_key = _first_env("AWS_ACCESS_KEY_ID", "OVH_S3_ACCESS_KEY_ID")
    secret_key = _first_env("AWS_SECRET_ACCESS_KEY", "OVH_S3_SECRET_ACCESS_KEY")

    missing = [
        label
        for label, value in (
            ("endpoint (PARSER_ARTIFACTS_S3_ENDPOINT or OVH_S3_ENDPOINT_URL)", endpoint),
            ("bucket (PARSER_ARTIFACTS_BUCKET or OVH_S3_BUCKET)", bucket),
            ("access key (AWS_ACCESS_KEY_ID or OVH_S3_ACCESS_KEY_ID)", access_key),
            ("secret key (AWS_SECRET_ACCESS_KEY or OVH_S3_SECRET_ACCESS_KEY)", secret_key),
        )
        if not value
    ]
    if missing:
        raise InstallError("missing S3 configuration: " + "; ".join(missing))
    return S3Config(endpoint, region, bucket, release_root, access_key, secret_key)


def build_s3_source(config: S3Config) -> S3ArtifactSource:
    import boto3  # lazy: unit tests and --source-dir installs must not need it

    client = boto3.client(
        "s3",
        endpoint_url=config.endpoint_url,
        region_name=config.region,
        aws_access_key_id=config.access_key,
        aws_secret_access_key=config.secret_key,
    )
    return S3ArtifactSource(client=client, bucket=config.bucket)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    env_version = os.getenv("PARSER_RELEASE_VERSION", "").strip()
    parser.add_argument(
        "--version",
        default=env_version,
        required=not env_version,
        help="release version to install (or PARSER_RELEASE_VERSION)",
    )
    parser.add_argument(
        "--expected-sha256",
        required=True,
        help="SHA-256 the release's Linux binary must have",
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=Path(os.getenv("PARSER_BINARY_PATH", "/opt/airflow/parsers/parser.exe")),
        help="where to install the Linux binary (default: PARSER_BINARY_PATH or %(default)s)",
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        default=None,
        help="read artifacts from a local release-root directory instead of S3",
    )
    parser.add_argument("--endpoint-url", default="", help="S3 endpoint URL")
    parser.add_argument("--bucket", default="", help="S3 bucket holding the release root")
    parser.add_argument("--region", default="", help="S3 region")
    parser.add_argument(
        "--release-root",
        default="",
        help=(
            f"key prefix holding releases/<version>/ in the bucket (default: {DEFAULT_RELEASE_ROOT}); "
            "ignored when --source-dir is given"
        ),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    try:
        if args.source_dir is not None:
            source: ArtifactSource = LocalDirArtifactSource(root=args.source_dir)
            # --source-dir points at the release root itself; --release-root is ignored.
            release_root = ""
        else:
            config = resolve_s3_config(args)
            source = build_s3_source(config)
            release_root = config.release_root
        dest = install_parser_release(
            version=args.version,
            expected_sha256=args.expected_sha256,
            dest=args.dest,
            source=source,
            release_root=release_root,
        )
    except InstallError as exc:
        logger.error("%s", exc)
        return 1
    print(dest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
