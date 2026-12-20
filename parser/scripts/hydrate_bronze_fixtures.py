#!/usr/bin/env python3
"""Hydrate and verify bronze parser real-demo fixtures from the manifest."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, unquote, urlparse
from urllib.request import url2pathname


DEFAULT_MANIFEST = Path("cmd/bronze_parser/testdata/bronze/fixture_manifest.json")


@dataclass(frozen=True)
class Fixture:
    fixture_id: str
    relative_path: str
    storage_object: str
    sha256: str
    size_bytes: int


class HydrationError(Exception):
    pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Download manifest-listed bronze fixtures and verify sha256/size."
    )
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument(
        "--fixture-root",
        type=Path,
        help="Hydration target. Defaults to CS2_DEMO_FIXTURE_DIR or manifest repo_fixture_root.",
    )
    parser.add_argument(
        "--source-uri",
        help="Override manifest fixture_root_policy.source_of_truth_uri, e.g. s3://bucket/v1/ or file:///tmp/store/.",
    )
    parser.add_argument(
        "--download-tool",
        choices=("auto", "aws", "mc"),
        default="auto",
        help="S3 download tool. file:// sources ignore this setting.",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Do not download; only verify already hydrated fixtures.",
    )
    parser.add_argument(
        "--download-retries",
        type=int,
        default=3,
        help="Attempts per fixture when downloading. Ignored with --verify-only.",
    )
    args = parser.parse_args(argv)

    try:
        manifest_path = args.manifest.resolve()
        manifest = load_manifest(manifest_path)
        fixtures = load_fixtures(manifest)
        fixture_root = resolve_fixture_root(args, manifest, manifest_path)
        source_uri = args.source_uri or manifest["fixture_root_policy"]["source_of_truth_uri"]
        hydrate_or_verify(
            fixtures=fixtures,
            fixture_root=fixture_root,
            source_uri=source_uri,
            verify_only=args.verify_only,
            download_tool=args.download_tool,
            download_retries=args.download_retries,
        )
    except HydrationError as exc:
        print(f"fixture hydration failed: {exc}", file=sys.stderr)
        return 1

    print(f"verified {len(fixtures)} bronze fixture(s) in {fixture_root}")
    return 0


def load_manifest(path: Path) -> dict:
    try:
        with path.open("r", encoding="utf-8") as handle:
            manifest = json.load(handle)
    except OSError as exc:
        raise HydrationError(f"read manifest {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise HydrationError(f"decode manifest {path}: {exc}") from exc

    policy = manifest.get("fixture_root_policy") or {}
    if not policy.get("repo_fixture_root"):
        raise HydrationError("manifest missing fixture_root_policy.repo_fixture_root")
    if not policy.get("source_of_truth_uri"):
        raise HydrationError("manifest missing fixture_root_policy.source_of_truth_uri")
    return manifest


def load_fixtures(manifest: dict) -> list[Fixture]:
    raw_fixtures = manifest.get("fixtures")
    if not isinstance(raw_fixtures, list) or not raw_fixtures:
        raise HydrationError("manifest fixtures must be a non-empty list")

    fixtures: list[Fixture] = []
    for index, raw in enumerate(raw_fixtures):
        fixture_id = require_string(raw, "id", index)
        relative_path = require_string(raw, "relative_path", index)
        storage_object = require_string(raw, "storage_object", index)
        sha256 = require_string(raw, "sha256", index)
        size_bytes = raw.get("size_bytes")
        if len(sha256) != 64 or sha256.lower() != sha256:
            raise HydrationError(f"fixture {fixture_id} has invalid lowercase sha256")
        if not isinstance(size_bytes, int) or size_bytes <= 0:
            raise HydrationError(f"fixture {fixture_id} has invalid positive size_bytes")
        ensure_safe_relative(relative_path, f"fixture {fixture_id} relative_path")
        fixtures.append(
            Fixture(
                fixture_id=fixture_id,
                relative_path=relative_path,
                storage_object=storage_object,
                sha256=sha256,
                size_bytes=size_bytes,
            )
        )
    return fixtures


def require_string(raw: dict, field: str, index: int) -> str:
    value = raw.get(field)
    if not isinstance(value, str) or not value:
        raise HydrationError(f"fixture[{index}] missing non-empty {field}")
    return value


def ensure_safe_relative(value: str, label: str) -> None:
    path = Path(value)
    if path.is_absolute() or ".." in path.parts:
        raise HydrationError(f"{label} must stay under the fixture root: {value}")


def resolve_fixture_root(args: argparse.Namespace, manifest: dict, manifest_path: Path) -> Path:
    if args.fixture_root is not None:
        return args.fixture_root.resolve()
    env_root = os.environ.get("CS2_DEMO_FIXTURE_DIR")
    if env_root:
        return Path(env_root).resolve()
    repo_root = manifest_path.parents[4]
    return (repo_root / manifest["fixture_root_policy"]["repo_fixture_root"]).resolve()


def hydrate_or_verify(
    *,
    fixtures: list[Fixture],
    fixture_root: Path,
    source_uri: str,
    verify_only: bool,
    download_tool: str,
    download_retries: int,
) -> None:
    if download_retries < 1:
        raise HydrationError("--download-retries must be >= 1")

    fixture_root.mkdir(parents=True, exist_ok=True)
    downloader = build_downloader(source_uri, download_tool)

    for fixture in fixtures:
        target = (fixture_root / fixture.relative_path).resolve()
        ensure_child_path(target, fixture_root, fixture.fixture_id)
        if not verify_only and not fixture_matches(target, fixture):
            target.parent.mkdir(parents=True, exist_ok=True)
            download_with_retries(downloader, fixture, target, download_retries)
        verify_fixture(target, fixture)


def download_with_retries(
    downloader: "Downloader", fixture: Fixture, target: Path, attempts: int
) -> None:
    last_error: HydrationError | None = None
    for attempt in range(1, attempts + 1):
        try:
            if target.exists():
                target.unlink()
            downloader.download(fixture.storage_object, target)
            return
        except HydrationError as exc:
            last_error = exc
            if target.exists():
                target.unlink()
            if attempt < attempts:
                print(
                    f"retrying fixture {fixture.fixture_id} download after failure "
                    f"({attempt}/{attempts}): {exc}",
                    file=sys.stderr,
                )
    raise HydrationError(
        f"fixture {fixture.fixture_id} download failed after {attempts} attempt(s): {last_error}"
    )


def ensure_child_path(target: Path, root: Path, fixture_id: str) -> None:
    try:
        target.relative_to(root)
    except ValueError as exc:
        raise HydrationError(f"fixture {fixture_id} target escapes fixture root: {target}") from exc


def fixture_matches(path: Path, fixture: Fixture) -> bool:
    try:
        verify_fixture(path, fixture)
    except HydrationError:
        return False
    return True


def verify_fixture(path: Path, fixture: Fixture) -> None:
    if not path.exists():
        raise HydrationError(f"fixture {fixture.fixture_id} missing at {path}")
    actual_size = path.stat().st_size
    if actual_size != fixture.size_bytes:
        raise HydrationError(
            f"fixture {fixture.fixture_id} size mismatch at {path}: "
            f"got {actual_size}, want {fixture.size_bytes}"
        )
    actual_sha256 = sha256_file(path)
    if actual_sha256 != fixture.sha256:
        raise HydrationError(
            f"fixture {fixture.fixture_id} sha256 mismatch at {path}: "
            f"got {actual_sha256}, want {fixture.sha256}"
        )


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build_downloader(source_uri: str, download_tool: str) -> "Downloader":
    parsed = urlparse(source_uri)
    if parsed.scheme == "file":
        return FileDownloader(Path(url2pathname(unquote(parsed.path))))
    if parsed.scheme != "s3":
        raise HydrationError(f"unsupported source URI scheme {parsed.scheme!r}; use s3:// or file://")

    if download_tool == "auto":
        if shutil.which("aws"):
            download_tool = "aws"
        elif shutil.which("mc"):
            download_tool = "mc"
        else:
            raise HydrationError("no S3 download tool found; install aws CLI or mc")

    if download_tool == "aws":
        if not shutil.which("aws"):
            raise HydrationError("aws CLI selected but not found on PATH")
        return AWSS3Downloader(parsed)

    if not shutil.which("mc"):
        raise HydrationError("mc selected but not found on PATH")
    return MinIODownloader(parsed)


class Downloader:
    def download(self, storage_object: str, target: Path) -> None:
        raise NotImplementedError


class FileDownloader(Downloader):
    def __init__(self, root: Path) -> None:
        self.root = root

    def download(self, storage_object: str, target: Path) -> None:
        ensure_safe_relative(storage_object, f"storage_object {storage_object}")
        source = self.root / storage_object
        if not source.exists():
            raise HydrationError(f"fixture source object missing: {source}")
        shutil.copyfile(source, target)


class AWSS3Downloader(Downloader):
    def __init__(self, parsed_source_uri) -> None:
        self.bucket = parsed_source_uri.netloc
        self.prefix = parsed_source_uri.path.strip("/")

    def download(self, storage_object: str, target: Path) -> None:
        key = resolve_object_key(self.prefix, storage_object)
        env = os.environ.copy()
        env.setdefault("AWS_EC2_METADATA_DISABLED", "true")
        if os.environ.get("S3_ACCESS_KEY") and not env.get("AWS_ACCESS_KEY_ID"):
            env["AWS_ACCESS_KEY_ID"] = os.environ["S3_ACCESS_KEY"]
        if os.environ.get("S3_SECRET_KEY") and not env.get("AWS_SECRET_ACCESS_KEY"):
            env["AWS_SECRET_ACCESS_KEY"] = os.environ["S3_SECRET_KEY"]
        if os.environ.get("S3_REGION") and not env.get("AWS_DEFAULT_REGION"):
            env["AWS_DEFAULT_REGION"] = os.environ["S3_REGION"]

        command = ["aws", "s3", "cp", f"s3://{self.bucket}/{key}", str(target), "--only-show-errors"]
        endpoint = endpoint_url()
        if endpoint:
            command.extend(["--endpoint-url", endpoint])
        run(command, env=env)


class MinIODownloader(Downloader):
    alias = "cs2fixture"

    def __init__(self, parsed_source_uri) -> None:
        self.bucket = parsed_source_uri.netloc
        self.prefix = parsed_source_uri.path.strip("/")

    def download(self, storage_object: str, target: Path) -> None:
        key = resolve_object_key(self.prefix, storage_object)
        env = os.environ.copy()
        if not env.get(f"MC_HOST_{self.alias}"):
            endpoint = endpoint_url()
            access_key = env.get("S3_ACCESS_KEY")
            secret_key = env.get("S3_SECRET_KEY")
            if not endpoint or not access_key or not secret_key:
                raise HydrationError(
                    "mc requires MC_HOST_cs2fixture or S3_ENDPOINT/S3_ACCESS_KEY/S3_SECRET_KEY"
                )
            endpoint_parts = urlparse(endpoint)
            host = endpoint_parts.netloc or endpoint_parts.path
            scheme = endpoint_parts.scheme or ("https" if use_ssl() else "http")
            env[f"MC_HOST_{self.alias}"] = (
                f"{scheme}://{quote(access_key, safe='')}:{quote(secret_key, safe='')}@{host}"
            )

        run(["mc", "--quiet", "cp", f"{self.alias}/{self.bucket}/{key}", str(target)], env=env)


def resolve_object_key(prefix: str, storage_object: str) -> str:
    normalized = storage_object.strip("/")
    if not normalized:
        raise HydrationError("storage_object must not be empty")
    if prefix and not normalized.startswith(prefix.rstrip("/") + "/"):
        return f"{prefix.rstrip('/')}/{normalized}"
    return normalized


def endpoint_url() -> str:
    endpoint = os.environ.get("S3_ENDPOINT", "").strip()
    if not endpoint:
        return ""
    if "://" in endpoint:
        return endpoint
    return f"{'https' if use_ssl() else 'http'}://{endpoint}"


def use_ssl() -> bool:
    return os.environ.get("S3_USE_SSL", "true").lower() not in {"0", "false", "no"}


def run(command: list[str], *, env: dict[str, str]) -> None:
    try:
        subprocess.run(command, env=env, check=True)
    except subprocess.CalledProcessError as exc:
        raise HydrationError(f"download command failed with exit code {exc.returncode}") from exc


if __name__ == "__main__":
    raise SystemExit(main())
