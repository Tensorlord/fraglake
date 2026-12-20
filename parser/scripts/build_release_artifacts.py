#!/usr/bin/env python3
"""Build bronze parser release binaries and metadata."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import subprocess
import sys
from pathlib import Path


SCHEMA_VERSION = "bronze_parser_v1.1"
TARGETS = (
    ("linux", "amd64", ""),
    ("windows", "amd64", ".exe"),
)


def run(command: list[str], *, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(
        command,
        check=True,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    return result.stdout


def git_value(args: list[str], fallback: str) -> str:
    try:
        value = run(["git", *args]).strip()
    except (FileNotFoundError, subprocess.CalledProcessError):
        return fallback
    return value or fallback


def default_version() -> str:
    ref_name = os.environ.get("GITHUB_REF_NAME")
    if ref_name:
        return ref_name
    exact_tag = git_value(["describe", "--tags", "--exact-match"], "")
    if exact_tag:
        return exact_tag
    return git_value(["describe", "--tags", "--dirty", "--always"], "dev")


def default_commit() -> str:
    return os.environ.get("GITHUB_SHA") or git_value(["rev-parse", "--verify", "HEAD"], "unknown")


def default_build_date() -> str:
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    return now.isoformat().replace("+00:00", "Z")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_identity(output: str) -> dict[str, str]:
    identity: dict[str, str] = {}
    for line in output.splitlines():
        key, separator, value = line.partition("=")
        if separator:
            identity[key] = value
    return identity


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


def build_target(
    *,
    dist_dir: Path,
    version: str,
    commit: str,
    build_date: str,
    schema_version: str,
    goos: str,
    goarch: str,
    extension: str,
) -> dict[str, object]:
    binary_name = f"bronze_parser_{version}_{goos}_{goarch}{extension}"
    output_path = dist_dir / binary_name
    ldflags = " ".join(
        (
            "-s",
            "-w",
            f"-X main.version={version}",
            f"-X main.commit={commit}",
            f"-X main.buildDate={build_date}",
            f"-X main.schemaVersion={schema_version}",
        )
    )
    env = os.environ.copy()
    env.update(
        {
            "CGO_ENABLED": "0",
            "GOOS": goos,
            "GOARCH": goarch,
        }
    )
    run(
        [
            "go",
            "build",
            "-trimpath",
            "-ldflags",
            ldflags,
            "-o",
            str(output_path),
            "./cmd/bronze_parser",
        ],
        env=env,
    )

    checksum = sha256_file(output_path)
    checksum_name = f"{binary_name}.sha256"
    checksum_path = dist_dir / checksum_name
    checksum_path.write_text(f"{checksum}  {binary_name}\n", encoding="utf-8")

    return {
        "name": binary_name,
        "path": binary_name,
        "checksum_file": checksum_name,
        "os": goos,
        "arch": goarch,
        "sha256": checksum,
        "size_bytes": output_path.stat().st_size,
    }


def verify_native_binary(
    *,
    dist_dir: Path,
    artifacts: list[dict[str, object]],
    expected: dict[str, str],
) -> list[dict[str, object]]:
    target = native_target()
    if target is None:
        return []

    checks: list[dict[str, object]] = []
    for artifact in artifacts:
        if (artifact["os"], artifact["arch"]) != target:
            continue
        binary = dist_dir / str(artifact["name"])
        output = run([str(binary), "--version"])
        actual = parse_identity(output)
        mismatches = {
            key: {"expected": value, "actual": actual.get(key)}
            for key, value in expected.items()
            if actual.get(key) != value
        }
        if mismatches:
            raise RuntimeError(f"{binary.name} --version mismatch: {mismatches}")
        checks.append({"artifact": artifact["name"], "identity": actual})
    return checks


def write_release_artifacts(args: argparse.Namespace) -> Path:
    repo_root = Path(__file__).resolve().parents[1]
    dist_dir = Path(args.dist_dir)
    if not dist_dir.is_absolute():
        dist_dir = repo_root / dist_dir
    dist_dir.mkdir(parents=True, exist_ok=True)

    artifacts = [
        build_target(
            dist_dir=dist_dir,
            version=args.version,
            commit=args.commit,
            build_date=args.build_date,
            schema_version=args.schema_version,
            goos=goos,
            goarch=goarch,
            extension=extension,
        )
        for goos, goarch, extension in TARGETS
    ]

    expected_identity = {
        "version": args.version,
        "commit": args.commit,
        "build_date": args.build_date,
        "schema_version": args.schema_version,
    }
    native_checks = verify_native_binary(
        dist_dir=dist_dir,
        artifacts=artifacts,
        expected=expected_identity,
    )

    manifest = {
        "version": args.version,
        "commit": args.commit,
        "build_date": args.build_date,
        "schema_version": args.schema_version,
        "source": {
            "repository": os.environ.get("GITHUB_REPOSITORY", ""),
            "ref": os.environ.get("GITHUB_REF", ""),
            "ref_name": os.environ.get("GITHUB_REF_NAME", ""),
            "workflow": os.environ.get("GITHUB_WORKFLOW", ""),
            "run_id": os.environ.get("GITHUB_RUN_ID", ""),
        },
        "artifacts": artifacts,
        "native_version_checks": native_checks,
    }

    manifest_path = dist_dir / "release_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    checksums = [
        f"{artifact['sha256']}  {artifact['name']}"
        for artifact in artifacts
    ]
    checksums.append(f"{sha256_file(manifest_path)}  {manifest_path.name}")
    (dist_dir / "SHA256SUMS").write_text("\n".join(checksums) + "\n", encoding="utf-8")
    return manifest_path


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", default=default_version())
    parser.add_argument("--commit", default=default_commit())
    parser.add_argument("--build-date", default=default_build_date())
    parser.add_argument("--schema-version", default=SCHEMA_VERSION)
    parser.add_argument("--dist-dir", default="dist/release")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    try:
        manifest_path = write_release_artifacts(args)
    except (RuntimeError, subprocess.CalledProcessError) as exc:
        print(f"release artifact build failed: {exc}", file=sys.stderr)
        return 1
    print(f"wrote release manifest: {manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
