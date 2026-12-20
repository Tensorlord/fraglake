#!/usr/bin/env python3
"""Verify downloaded bronze parser release artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import subprocess
import sys
from pathlib import Path


def native_target() -> tuple[str, str] | None:
    system = platform.system().lower()
    machine = platform.machine().lower()
    if system.startswith("linux"):
        goos = "linux"
    elif system.startswith("windows"):
        goos = "windows"
    else:
        return None

    if machine in {"amd64", "x86_64", "x64"}:
        return goos, "amd64"
    return None


def parse_identity(output: str) -> dict[str, str]:
    identity: dict[str, str] = {}
    for line in output.splitlines():
        key, separator, value = line.partition("=")
        if separator:
            identity[key] = value
    return identity


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_manifest(args: argparse.Namespace) -> dict[str, object]:
    manifest_path = args.dist_dir / "release_manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"read {manifest_path}: {exc}") from exc

    expected = {
        "version": args.version,
        "commit": args.commit,
        "build_date": args.build_date,
        "schema_version": args.schema_version,
    }
    mismatches = {
        key: {"expected": value, "actual": manifest.get(key)}
        for key, value in expected.items()
        if manifest.get(key) != value
    }
    if mismatches:
        raise RuntimeError(f"release manifest metadata mismatch: {mismatches}")

    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise RuntimeError("release manifest artifacts must be a non-empty list")
    return manifest


def verify_artifact_checksums(args: argparse.Namespace, manifest: dict[str, object]) -> None:
    artifacts = manifest["artifacts"]
    assert isinstance(artifacts, list)
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise RuntimeError("release manifest artifact entries must be objects")
        name = artifact.get("name")
        checksum_file = artifact.get("checksum_file")
        expected_sha256 = artifact.get("sha256")
        if not all(isinstance(value, str) and value for value in (name, checksum_file, expected_sha256)):
            raise RuntimeError(f"artifact entry missing name/checksum_file/sha256: {artifact}")

        binary = args.dist_dir / name
        if not binary.is_file():
            raise RuntimeError(f"downloaded artifact missing: {binary}")
        actual_sha256 = sha256_file(binary)
        if actual_sha256 != expected_sha256:
            raise RuntimeError(
                f"{name} sha256 mismatch against release manifest: "
                f"got {actual_sha256}, want {expected_sha256}"
            )

        checksum_path = args.dist_dir / checksum_file
        try:
            checksum_line = checksum_path.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise RuntimeError(f"read {checksum_path}: {exc}") from exc
        expected_line = f"{expected_sha256}  {name}"
        if checksum_line != expected_line:
            raise RuntimeError(
                f"{checksum_file} contents mismatch: got {checksum_line!r}, want {expected_line!r}"
            )


def verify_native_binary(args: argparse.Namespace, manifest: dict[str, object]) -> None:
    target = native_target()
    if target is None:
        print("host cannot execute a release target; skipped --version probe", file=sys.stderr)
        return

    artifacts = manifest["artifacts"]
    assert isinstance(artifacts, list)
    expected_identity = {
        "version": args.version,
        "commit": args.commit,
        "build_date": args.build_date,
        "schema_version": args.schema_version,
    }
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            continue
        if (artifact.get("os"), artifact.get("arch")) != target:
            continue
        binary = args.dist_dir / str(artifact["name"])
        binary.chmod(binary.stat().st_mode | 0o111)
        result = subprocess.run(
            [str(binary), "--version"],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        actual = parse_identity(result.stdout)
        mismatches = {
            key: {"expected": value, "actual": actual.get(key)}
            for key, value in expected_identity.items()
            if actual.get(key) != value
        }
        if mismatches:
            raise RuntimeError(f"{binary.name} --version mismatch: {mismatches}")
        return

    raise RuntimeError(f"release manifest does not include native target {target[0]}/{target[1]}")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist-dir", type=Path, required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--build-date", required=True)
    parser.add_argument("--schema-version", required=True)
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    try:
        manifest = verify_manifest(args)
        verify_artifact_checksums(args, manifest)
        verify_native_binary(args, manifest)
    except (RuntimeError, subprocess.CalledProcessError, OSError) as exc:
        print(f"downloaded release artifact verification failed: {exc}", file=sys.stderr)
        return 1
    print("downloaded release artifact metadata and native binary identity verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
