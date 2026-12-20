"""Unit tests for scripts/install_parser_release.py.

Covers the provisioning contract a deployment depends on: install of the named
release against the SHA-256 the caller expects, verification BEFORE install (a
corrupted or different artifact must abort and leave any existing binary
untouched), idempotent re-install, and SHA256SUMS parsing. Uses a dict-backed fake ArtifactSource -- no network, no boto3.
"""

from __future__ import annotations

import hashlib
import importlib.util
import stat
import sys
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "install_parser_release.py"


def _load_installer_module():
    spec = importlib.util.spec_from_file_location("install_parser_release_under_test", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def installer():
    return _load_installer_module()


class FakeSource:
    """Dict-backed ArtifactSource; records reads for idempotency assertions."""

    def __init__(self, objects: dict[str, bytes]):
        self._objects = objects
        self.reads: list[str] = []

    def read(self, key: str) -> bytes:
        self.reads.append(key)
        try:
            return self._objects[key]
        except KeyError:
            raise KeyError(key)


VERSION = "v1.1.0"
BINARY_NAME = f"bronze_parser_{VERSION}_linux_amd64"
PAYLOAD = b"fake-linux-parser-binary" * 64
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()


def _release_objects(payload: bytes = PAYLOAD, digest: str = DIGEST) -> dict[str, bytes]:
    return {
        f"releases/{VERSION}/SHA256SUMS": f"{digest}  {BINARY_NAME}\n".encode(),
        f"releases/{VERSION}/{BINARY_NAME}": payload,
    }


def test_install_happy_path_writes_executable_binary(installer, tmp_path):
    source = FakeSource(_release_objects())
    dest = tmp_path / "parsers" / "parser.exe"

    result = installer.install_parser_release(
        version=VERSION, expected_sha256=DIGEST, dest=dest, source=source, release_root="releases"
    )

    assert result == dest
    assert dest.read_bytes() == PAYLOAD
    # Exact 0o755 holds on Linux (the install target); Windows chmod maps it to
    # 0o777, so assert the executable bits rather than the exact mode.
    assert stat.S_IMODE(dest.stat().st_mode) & 0o111


def test_corrupted_artifact_aborts_and_leaves_existing_binary_untouched(installer, tmp_path):
    dest = tmp_path / "parsers" / "parser.exe"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"previous-known-good-binary")

    corrupted = bytearray(PAYLOAD)
    corrupted[100] ^= 0xFF
    source = FakeSource(_release_objects(payload=bytes(corrupted)))

    with pytest.raises(installer.InstallError, match="checksum mismatch"):
        installer.install_parser_release(
            version=VERSION, expected_sha256=DIGEST, dest=dest, source=source, release_root="releases"
        )

    assert dest.read_bytes() == b"previous-known-good-binary"


def test_corrupted_artifact_does_not_create_dest(installer, tmp_path):
    dest = tmp_path / "parsers" / "parser.exe"
    corrupted = bytearray(PAYLOAD)
    corrupted[0] ^= 0xFF
    source = FakeSource(_release_objects(payload=bytes(corrupted)))

    with pytest.raises(installer.InstallError, match="checksum mismatch"):
        installer.install_parser_release(
            version=VERSION, expected_sha256=DIGEST, dest=dest, source=source, release_root="releases"
        )

    assert not dest.exists()
    assert list(dest.parent.glob("*.tmp")) == []


def test_reinstall_is_idempotent_when_digest_matches(installer, tmp_path):
    dest = tmp_path / "parsers" / "parser.exe"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(PAYLOAD)
    source = FakeSource(_release_objects())

    installer.install_parser_release(
        version=VERSION, expected_sha256=DIGEST, dest=dest, source=source, release_root="releases"
    )

    assert source.reads == [f"releases/{VERSION}/SHA256SUMS"]


def test_stale_binary_failing_checksum_is_replaced(installer, tmp_path):
    dest = tmp_path / "parsers" / "parser.exe"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"stale-binary")
    source = FakeSource(_release_objects())

    installer.install_parser_release(
        version=VERSION, expected_sha256=DIGEST, dest=dest, source=source, release_root="releases"
    )

    assert dest.read_bytes() == PAYLOAD


def test_missing_binary_entry_in_sums_is_an_error(installer, tmp_path):
    objects = _release_objects()
    objects[f"releases/{VERSION}/SHA256SUMS"] = b"deadbeef  some_other_file\n"
    source = FakeSource(objects)

    with pytest.raises(installer.InstallError, match="no entry"):
        installer.install_parser_release(
            version=VERSION,
            expected_sha256=DIGEST,
            dest=tmp_path / "parser.exe",
            source=source,
            release_root="releases",
        )


def test_parse_sha256sums_formats(installer):
    text = f"{DIGEST}  {BINARY_NAME}\n{DIGEST} *other.bin\n\n"
    sums = installer.parse_sha256sums(text)
    assert sums == {BINARY_NAME: DIGEST, "other.bin": DIGEST}


def test_parse_sha256sums_rejects_empty(installer):
    with pytest.raises(installer.InstallError, match="empty"):
        installer.parse_sha256sums("  \n")


def test_missing_artifact_aborts_install_with_install_error(installer, tmp_path):
    """Real sources raise InstallError for missing artifacts; it must abort cleanly."""

    class MissingArtifactSource:
        def read(self, key: str) -> bytes:
            raise installer.InstallError(f"artifact not found: {key}")

    dest = tmp_path / "parsers" / "parser.exe"
    with pytest.raises(installer.InstallError, match="artifact not found"):
        installer.install_parser_release(
            version=VERSION,
            expected_sha256=DIGEST,
            dest=dest,
            source=MissingArtifactSource(),
            release_root="releases",
        )

    assert not dest.exists()


def test_resolve_s3_config_names_missing_configuration(installer, monkeypatch):
    for var in (
        "PARSER_ARTIFACTS_S3_ENDPOINT",
        "OVH_S3_ENDPOINT_URL",
        "PARSER_ARTIFACTS_BUCKET",
        "OVH_S3_BUCKET",
        "AWS_ACCESS_KEY_ID",
        "OVH_S3_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "OVH_S3_SECRET_ACCESS_KEY",
    ):
        monkeypatch.delenv(var, raising=False)

    args = installer.parse_args(["--version", VERSION, "--expected-sha256", DIGEST])
    with pytest.raises(installer.InstallError, match="missing S3 configuration") as exc_info:
        installer.resolve_s3_config(args)

    message = str(exc_info.value)
    assert "PARSER_ARTIFACTS_S3_ENDPOINT" in message
    assert "PARSER_ARTIFACTS_BUCKET" in message
    assert "AWS_ACCESS_KEY_ID" in message
    assert "AWS_SECRET_ACCESS_KEY" in message


def _write_release_dir(root: Path) -> Path:
    for key, data in _release_objects().items():
        path = root / key.removeprefix("releases/")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    return root


def _cli_args(tmp_path: Path, dest: Path) -> list[str]:
    release_dir = _write_release_dir(tmp_path / "release-root")
    return ["--version", VERSION, "--source-dir", str(release_dir), "--dest", str(dest)]


def test_cli_installs_when_the_expected_sha256_matches(installer, tmp_path):
    dest = tmp_path / "parsers" / "parser.exe"

    status = installer.main(_cli_args(tmp_path, dest) + ["--expected-sha256", DIGEST.upper()])

    assert status == 0
    assert dest.read_bytes() == PAYLOAD


def test_cli_refuses_a_release_with_a_different_sha256(installer, tmp_path, caplog):
    dest = tmp_path / "parsers" / "parser.exe"
    other = hashlib.sha256(b"another build").hexdigest()

    status = installer.main(_cli_args(tmp_path, dest) + ["--expected-sha256", other])

    assert status == 1
    assert not dest.exists()
    assert "checksum mismatch" in caplog.text


def test_cli_requires_the_expected_sha256(installer, tmp_path, capsys):
    dest = tmp_path / "parsers" / "parser.exe"

    with pytest.raises(SystemExit) as exit_info:
        installer.main(_cli_args(tmp_path, dest))

    assert exit_info.value.code == 2
    assert "--expected-sha256" in capsys.readouterr().err
    assert not dest.exists()


@pytest.mark.parametrize("expected", ["", "deadbeef", "z" * 64])
def test_a_malformed_expected_sha256_is_refused_before_anything_is_read(installer, tmp_path, expected):
    source = FakeSource(_release_objects())

    with pytest.raises(installer.InstallError, match="64 hex characters"):
        installer.install_parser_release(
            version=VERSION,
            expected_sha256=expected,
            dest=tmp_path / "parser.exe",
            source=source,
            release_root="releases",
        )

    assert source.reads == []


def test_an_installed_binary_is_not_kept_when_the_pin_differs(installer, tmp_path):
    dest = tmp_path / "parsers" / "parser.exe"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(PAYLOAD)
    other = hashlib.sha256(b"another build").hexdigest()

    with pytest.raises(installer.InstallError, match="checksum mismatch"):
        installer.install_parser_release(
            version=VERSION,
            expected_sha256=other,
            dest=dest,
            source=FakeSource(_release_objects()),
            release_root="releases",
        )

    assert dest.read_bytes() == PAYLOAD


def test_cli_has_no_default_release_version(installer, monkeypatch, capsys):
    monkeypatch.delenv("PARSER_RELEASE_VERSION", raising=False)

    with pytest.raises(SystemExit) as exit_info:
        installer.parse_args(["--expected-sha256", DIGEST])

    assert exit_info.value.code == 2
    assert "--version" in capsys.readouterr().err


def test_cli_takes_the_release_version_from_the_environment(installer, monkeypatch):
    monkeypatch.setenv("PARSER_RELEASE_VERSION", "v9.9.9")

    assert installer.parse_args(["--expected-sha256", DIGEST]).version == "v9.9.9"
