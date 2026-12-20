from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

from data_augmentation.cs2_synth.dataset_validation import read_output_records
from data_augmentation.cs2_synth.schema import EXPECTED_GOLD_TABLES
from data_augmentation.cs2_synth.writers import stable_json_dumps


DATA_AUGMENTATION_ROOT = Path(__file__).resolve().parents[1]


def _run_generate(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "cs2_synth.generate", *args],
        check=False,
        capture_output=True,
        cwd=DATA_AUGMENTATION_ROOT,
        text=True,
    )


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _normalized_manifest(path: Path) -> dict[str, Any]:
    manifest = _load_json(path)
    manifest["config"]["out"] = "<out>"
    if manifest["config"].get("profile_path") is not None:
        manifest["config"]["profile_path"] = "<profile>"
    if manifest["profile_source"].get("path"):
        manifest["profile_source"]["path"] = "<profile>"
    return manifest


class Cs2SynthGenerateCliOutputTests(unittest.TestCase):
    def test_generate_writes_all_expected_tables_and_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_path = Path(tmp) / "synthetic_gold"
            result = _run_generate(
                "--catalog",
                "main",
                "--schema",
                "gold",
                "--matches",
                "2",
                "--seed",
                "42",
                "--identity-mode",
                "fictitious",
                "--out",
                str(output_path),
                "--format",
                "parquet",
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("validation_status=passed", result.stdout)
            for table in EXPECTED_GOLD_TABLES:
                self.assertTrue((output_path / f"{table}.parquet").exists(), table)
            self.assertEqual(
                sorted(path.stem for path in output_path.glob("gold_*.parquet")),
                list(EXPECTED_GOLD_TABLES),
            )
            for artifact in (
                "manifest.json",
                "profile.json",
                "validation_report.json",
                "soft_rule_report.json",
            ):
                self.assertTrue((output_path / artifact).exists(), artifact)

            manifest = _load_json(output_path / "manifest.json")
            validation_report = _load_json(output_path / "validation_report.json")
            self.assertEqual(manifest["output_format"], "parquet")
            self.assertEqual(manifest["seed"], 42)
            self.assertEqual(manifest["identity_mode"], "fictitious")
            self.assertEqual(manifest["profile_source"]["type"], "default")
            self.assertEqual(manifest["package"]["name"], "cs2_synth")
            self.assertEqual(manifest["soft_rules"], manifest["config"]["soft_rules"])
            self.assertEqual(manifest["rare_cases"], manifest["config"]["rare_cases"])
            self.assertEqual(
                sorted(manifest["generated_table_row_counts"]),
                list(EXPECTED_GOLD_TABLES),
            )
            self.assertEqual(validation_report["status"], "passed")

    def test_generate_can_consume_example_yaml_config(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_path = Path(tmp) / "yaml_config_output"
            result = _run_generate(
                "--config",
                "synthetic_gold.yaml",
                "--out",
                str(output_path),
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            manifest = _load_json(output_path / "manifest.json")
            self.assertEqual(manifest["matches"], 2)
            self.assertEqual(manifest["seed"], 42)
            self.assertEqual(sorted(manifest["tables"]), list(EXPECTED_GOLD_TABLES))

    def test_generate_can_copy_profile_artifact_and_record_source(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            profile_path = tmp_path / "profile.json"
            profile = {
                "artifact_type": "cs2_synth.profile",
                "version": 1,
                "source": {"catalog": "main", "schema": "gold"},
                "tables": {},
            }
            profile_path.write_text(stable_json_dumps(profile), encoding="utf-8")
            output_path = tmp_path / "profiled_output"

            result = _run_generate(
                "--matches",
                "1",
                "--seed",
                "99",
                "--profile",
                str(profile_path),
                "--out",
                str(output_path),
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(_load_json(output_path / "profile.json"), profile)
            manifest = _load_json(output_path / "manifest.json")
            self.assertEqual(manifest["profile_source"]["type"], "file")
            self.assertEqual(manifest["profile_source"]["path"], str(profile_path))

    def test_conditioned_mode_can_run_with_default_profile(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_path = Path(tmp) / "conditioned_default_profile"

            result = _run_generate(
                "--matches",
                "1",
                "--seed",
                "42",
                "--identity-mode",
                "conditioned",
                "--out",
                str(output_path),
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            profile = _load_json(output_path / "profile.json")
            self.assertEqual(profile["source"], "default_synthetic_priors")
            self.assertIn("identity_priors", profile)
            manifest = _load_json(output_path / "manifest.json")
            self.assertEqual(manifest["identity_mode"], "conditioned")
            self.assertEqual(manifest["profile_source"]["type"], "default")

    def test_same_seed_config_and_profile_are_semantically_deterministic(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            output_a = tmp_path / "a"
            output_b = tmp_path / "b"
            common_args = [
                "--matches",
                "2",
                "--seed",
                "123",
                "--identity-mode",
                "fictitious",
                "--format",
                "parquet",
            ]

            first = _run_generate(*common_args, "--out", str(output_a))
            second = _run_generate(*common_args, "--out", str(output_b))

            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(second.returncode, 0, second.stderr)
            self.assertEqual(
                stable_json_dumps(read_output_records(output_a)),
                stable_json_dumps(read_output_records(output_b)),
            )
            self.assertEqual(
                stable_json_dumps(_load_json(output_a / "validation_report.json")),
                stable_json_dumps(_load_json(output_b / "validation_report.json")),
            )
            self.assertEqual(
                stable_json_dumps(_normalized_manifest(output_a / "manifest.json")),
                stable_json_dumps(_normalized_manifest(output_b / "manifest.json")),
            )

    def test_invalid_config_fails_with_clear_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "bad.json"
            config_path.write_text('{"matches": 0}', encoding="utf-8")

            result = _run_generate("--config", str(config_path))

            self.assertEqual(result.returncode, 2)
            self.assertIn("matches must be greater than zero", result.stderr)


if __name__ == "__main__":
    unittest.main()
