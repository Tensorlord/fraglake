import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd


MODULE_DIR = Path(__file__).resolve().parent
if str(MODULE_DIR) not in sys.path:
    sys.path.insert(0, str(MODULE_DIR))

MODULE_PATH = MODULE_DIR / "train_map1_model.py"
SPEC = importlib.util.spec_from_file_location("train_map1_model", MODULE_PATH)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError(f"Unable to load module at {MODULE_PATH}")
trainer = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = trainer
SPEC.loader.exec_module(trainer)


class DataQualityGateTests(unittest.TestCase):
    def test_freshness_gate_violates_when_stale(self) -> None:
        frame = pd.DataFrame(
            {
                "match_datetime": [
                    "2025-01-01T00:00:00Z",
                    "2025-01-02T00:00:00Z",
                ]
            }
        )
        thresholds = {
            "freshness": {
                "max_data_staleness_hours": 24.0,
            }
        }
        now_utc = pd.Timestamp("2025-01-05T00:00:00Z")

        violations, metrics = trainer.evaluate_freshness_gate(frame, thresholds, now_utc=now_utc)

        self.assertEqual(len(violations), 1)
        self.assertIn("data_staleness_hours", violations[0])
        self.assertGreater(metrics["observed_data_staleness_hours"], 24.0)

    def test_null_rate_gate_detects_threshold_breach(self) -> None:
        frame = pd.DataFrame({"candidate_map": ["nuke", None, "inferno", None]})
        thresholds = {
            "null_rates": {
                "columns": {"candidate_map": 0.2},
                "fail_on_missing_columns": True,
            }
        }

        violations, metrics = trainer.evaluate_null_rate_gate(frame, thresholds)

        self.assertEqual(len(violations), 1)
        self.assertIn("candidate_map.null_rate", violations[0])
        self.assertAlmostEqual(metrics["checked_columns"]["candidate_map"]["null_rate"], 0.5)

    def test_category_drift_gate_flags_large_shift(self) -> None:
        train_df = pd.DataFrame({"candidate_map": ["nuke"] * 95 + ["inferno"] * 5})
        test_df = pd.DataFrame({"candidate_map": ["inferno"] * 95 + ["nuke"] * 5})
        thresholds = {
            "category_drift": {
                "columns": ["candidate_map"],
                "max_total_variation_distance": 0.2,
                "max_new_category_rate": 0.2,
                "min_rows_per_split": 10,
                "fail_on_missing_columns": True,
            }
        }

        violations, metrics = trainer.evaluate_category_drift_gate(train_df, test_df, thresholds)

        self.assertGreaterEqual(len(violations), 1)
        self.assertTrue(
            any("candidate_map.total_variation_distance" in violation for violation in violations)
        )
        self.assertGreater(metrics["columns"]["candidate_map"]["total_variation_distance"], 0.2)

    def test_veto_action_vocabulary_gate_flags_unknown_and_missing(self) -> None:
        profile = pd.DataFrame(
            {
                "action_type_l": ["removed", "picked", "mystery_action"],
                "rows": [50, 45, 5],
            }
        )
        thresholds = {
            "veto_action_vocabulary": {
                "allowed_action_types": ["removed", "picked", "left_over"],
                "required_action_types": ["removed", "picked", "left_over"],
                "max_unknown_action_type_rate": 0.01,
            }
        }

        violations, metrics = trainer.evaluate_veto_action_vocabulary_gate(profile, thresholds)

        self.assertEqual(len(violations), 2)
        self.assertTrue(any("unknown_action_type_rate" in violation for violation in violations))
        self.assertTrue(any("missing_required_action_types" in violation for violation in violations))
        self.assertAlmostEqual(metrics["unknown_action_type_rate"], 0.05)

    def test_load_data_quality_thresholds_merges_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            cfg_path = Path(tmp_dir) / "thresholds.yaml"
            cfg_path.write_text(
                """
{
  "freshness": {"max_data_staleness_hours": 12},
  "null_rates": {"columns": {"candidate_map": 0.01}}
}
                """.strip(),
                encoding="utf-8",
            )

            merged = trainer.load_data_quality_thresholds(str(cfg_path))

            self.assertEqual(merged["freshness"]["max_data_staleness_hours"], 12)
            self.assertEqual(merged["null_rates"]["columns"]["candidate_map"], 0.01)
            self.assertIn("match_datetime", merged["null_rates"]["columns"])


if __name__ == "__main__":
    unittest.main()
