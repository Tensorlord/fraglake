import hashlib
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT_PATH = Path(__file__).with_name("hydrate_bronze_fixtures.py")

spec = importlib.util.spec_from_file_location("hydrate_bronze_fixtures", SCRIPT_PATH)
hydrate = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = hydrate
spec.loader.exec_module(hydrate)


class HydrateBronzeFixturesTest(unittest.TestCase):
    def test_file_source_hydrates_and_verifies_manifest_fixtures(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "store"
            source_fixture = source_root / "v1" / "fixture.dem"
            source_fixture.parent.mkdir(parents=True)
            content = b"fixture bytes"
            source_fixture.write_bytes(content)

            manifest = write_manifest(root, source_root, content)
            fixture_root = root / "hydrated"

            code = hydrate.main(
                [
                    "--manifest",
                    str(manifest),
                    "--fixture-root",
                    str(fixture_root),
                ]
            )

            self.assertEqual(0, code)
            self.assertEqual(content, (fixture_root / "fixture.dem").read_bytes())

    def test_verify_only_fails_for_missing_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "store"
            manifest = write_manifest(root, source_root, b"fixture bytes")

            result = run_script(
                root,
                "--manifest",
                str(manifest),
                "--fixture-root",
                str(root / "hydrated"),
                "--verify-only",
            )

            self.assertNotEqual(0, result.returncode)
            self.assertIn("missing", result.stderr)

    def test_verify_only_fails_for_size_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "store"
            manifest = write_manifest(root, source_root, b"expected")
            fixture_root = root / "hydrated"
            fixture_root.mkdir()
            (fixture_root / "fixture.dem").write_bytes(b"wrong-size")

            result = run_script(
                root,
                "--manifest",
                str(manifest),
                "--fixture-root",
                str(fixture_root),
                "--verify-only",
            )

            self.assertNotEqual(0, result.returncode)
            self.assertIn("size mismatch", result.stderr)

    def test_verify_only_fails_for_sha256_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "store"
            expected = b"expected"
            actual = b"same-len"
            self.assertEqual(len(expected), len(actual))
            manifest = write_manifest(root, source_root, expected)
            fixture_root = root / "hydrated"
            fixture_root.mkdir()
            (fixture_root / "fixture.dem").write_bytes(actual)

            result = run_script(
                root,
                "--manifest",
                str(manifest),
                "--fixture-root",
                str(fixture_root),
                "--verify-only",
            )

            self.assertNotEqual(0, result.returncode)
            self.assertIn("sha256 mismatch", result.stderr)


def write_manifest(root: Path, source_root: Path, content: bytes) -> Path:
    manifest = {
        "fixture_root_policy": {
            "repo_fixture_root": "fixtures",
            "source_of_truth_uri": source_root.as_uri() + "/",
        },
        "fixtures": [
            {
                "id": "fixture",
                "relative_path": "fixture.dem",
                "storage_object": "v1/fixture.dem",
                "sha256": hashlib.sha256(content).hexdigest(),
                "size_bytes": len(content),
            }
        ],
    }
    path = root / "fixture_manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def run_script(cwd: Path, *args: str):
    return subprocess.run(
        [sys.executable, str(SCRIPT_PATH), *args],
        cwd=cwd,
        text=True,
        capture_output=True,
        check=False,
    )


if __name__ == "__main__":
    unittest.main()
