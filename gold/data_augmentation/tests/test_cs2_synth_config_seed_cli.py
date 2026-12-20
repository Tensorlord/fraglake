from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from data_augmentation.cs2_synth.config import ConfigError, SyntheticConfig, load_config
from data_augmentation.cs2_synth.seed import SeedManager


DATA_AUGMENTATION_ROOT = Path(__file__).resolve().parents[1]


class Cs2SynthConfigSeedCliTests(unittest.TestCase):
    def test_defaults_match_epic_foundation_contract(self) -> None:
        config = SyntheticConfig().validated()

        self.assertEqual(config.catalog, "main")
        self.assertEqual(config.schema, "gold")
        self.assertEqual(config.output_format, "parquet")
        self.assertEqual(config.identity_mode, "fictitious")
        self.assertFalse(config.generate_silver)

    def test_config_file_supports_json_and_rejects_unsupported_format(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "synthetic_gold.json"
            config_path.write_text('{"format": "csv"}', encoding="utf-8")

            with self.assertRaisesRegex(ConfigError, "output_format"):
                load_config(config_path)

    def test_seed_manager_derives_repeatable_independent_streams(self) -> None:
        first = SeedManager(42).rng("player-round").random()
        second = SeedManager(42).rng("player-round").random()
        other_namespace = SeedManager(42).rng("team-round").random()
        other_seed = SeedManager(7).rng("player-round").random()

        self.assertEqual(first, second)
        self.assertNotEqual(first, other_namespace)
        self.assertNotEqual(first, other_seed)

    def test_generate_help_exposes_epic_cli_contract(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "cs2_synth.generate", "--help"],
            check=False,
            capture_output=True,
            cwd=DATA_AUGMENTATION_ROOT,
            text=True,
        )

        self.assertEqual(result.returncode, 0)
        for option in (
            "--catalog",
            "--schema",
            "--matches",
            "--seed",
            "--identity-mode",
            "--out",
            "--format",
            "--config",
        ):
            self.assertIn(option, result.stdout)

    def test_generate_rejects_unsupported_identity_mode(self) -> None:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "cs2_synth.generate",
                "--identity-mode",
                "preserve_real",
            ],
            check=False,
            capture_output=True,
            cwd=DATA_AUGMENTATION_ROOT,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("invalid choice", result.stderr)

    def test_generate_rejects_unsupported_output_format(self) -> None:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "cs2_synth.generate",
                "--format",
                "csv",
            ],
            check=False,
            capture_output=True,
            cwd=DATA_AUGMENTATION_ROOT,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("invalid choice", result.stderr)


if __name__ == "__main__":
    unittest.main()
