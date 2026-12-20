from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from gold_pipeline.config_loader import ConfigError, load_config


def _config(*, models, **overrides):
    """Build a minimal valid gold pipeline config dict for tests.

    Returns the base ``pipeline``/``source``/``target``/``incremental``
    sections plus the caller-supplied ``models`` list. Optional sections
    (e.g. ``performance``, ``guardrails``) are intentionally NOT included
    unless passed explicitly via ``overrides`` — some tests rely on the
    loader's own default resolution for those sections, so this builder
    must not bake in defaults for them.
    """
    config = {
        "pipeline": {"name": "gold_local", "version": "1.0.0", "timezone": "UTC"},
        "source": {"catalog": "main", "schema": "silver"},
        "target": {
            "stage_schema": "gold_stage",
            "mart_schema": "gold",
            "powerbi_schema": "gold_powerbi",
        },
        "incremental": {
            "offsets_table": "main.logs.gold_pipeline_offsets",
            "runs_table": "main.logs.gold_pipeline_runs",
            "dq_events_table": "main.logs.gold_dq_events",
            "dq_metrics_table": "main.logs.gold_dq_metrics",
            "lookback_days": 2,
            "late_arrival_days": 7,
        },
        "models": models,
    }
    config.update(overrides)
    return config


class ConfigLoaderTests(unittest.TestCase):
    def test_load_json_config_and_resolve_model_sql_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": True,
                        "depends_on": [],
                        "watermark_column": "match_date",
                    }
                ]
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            loaded = load_config(config_path)
            self.assertEqual(loaded.pipeline_name, "gold_local")
            self.assertEqual(len(loaded.models), 1)
            self.assertEqual(loaded.models[0].sql_file, sql_path.resolve())
            self.assertEqual(loaded.query_timeout_seconds, 1800)
            self.assertEqual(loaded.max_retries, 2)
            self.assertEqual(loaded.retry_backoff_seconds, 2.0)
            self.assertEqual(loaded.retry_backoff_multiplier, 2.0)
            self.assertEqual(loaded.model_runs_table, "main.logs.gold_pipeline_model_runs")
            self.assertTrue(loaded.guardrails.enabled)
            self.assertEqual(loaded.guardrails.baseline_lookback_runs, 20)
            self.assertEqual(loaded.guardrails.min_baseline_runs, 5)

    def test_missing_model_sql_file_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_missing",
                        "sql_file": "missing.sql",
                        "enabled": True,
                        "depends_on": [],
                    }
                ]
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            with self.assertRaises(ConfigError):
                load_config(config_path)

    def test_model_enabled_false_is_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": False,
                    }
                ]
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            loaded = load_config(config_path)
            self.assertFalse(loaded.models[0].enabled)

    def test_model_enabled_non_boolean_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": "false",
                    }
                ]
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            with self.assertRaises(ConfigError):
                load_config(config_path)

    def test_performance_config_is_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": True,
                        "depends_on": [],
                        "watermark_column": "match_date",
                    }
                ],
                performance={
                    "query_timeout_seconds": 90,
                    "max_retries": 4,
                    "retry_backoff_seconds": 0.5,
                    "retry_backoff_multiplier": 1.5,
                    "run_summary_dir": "my_summaries",
                },
                guardrails={
                    "enabled": True,
                    "baseline_lookback_runs": 12,
                    "min_baseline_runs": 4,
                    "runtime_growth_ratio": {"warn": 1.4, "fail": 1.9},
                    "row_delta_change_ratio": {"warn": 0.6, "fail": 1.2},
                    "min_baseline_row_delta": 50,
                },
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            loaded = load_config(config_path)
            self.assertEqual(loaded.query_timeout_seconds, 90)
            self.assertEqual(loaded.max_retries, 4)
            self.assertEqual(loaded.retry_backoff_seconds, 0.5)
            self.assertEqual(loaded.retry_backoff_multiplier, 1.5)
            self.assertEqual(loaded.run_summary_dir, (root / "my_summaries").resolve())
            self.assertEqual(loaded.guardrails.baseline_lookback_runs, 12)
            self.assertEqual(loaded.guardrails.min_baseline_runs, 4)
            self.assertEqual(loaded.guardrails.runtime_growth_ratio.warn, 1.4)
            self.assertEqual(loaded.guardrails.runtime_growth_ratio.fail, 1.9)
            self.assertEqual(loaded.guardrails.row_delta_change_ratio.warn, 0.6)
            self.assertEqual(loaded.guardrails.row_delta_change_ratio.fail, 1.2)
            self.assertEqual(loaded.guardrails.min_baseline_row_delta, 50.0)

    def test_dq_config_is_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": True,
                        "depends_on": [],
                        "watermark_column": "match_date",
                        "unique_keys": ["match_id", "map_partition", "round_num"],
                        "dq": {
                            "policy": "fail",
                            "business_keys": ["match_id", "map_partition", "round_num"],
                            "checks": [
                                {
                                    "name": "model_a_keys_not_null",
                                    "type": "not_null",
                                    "columns": ["match_id", "map_partition", "round_num"],
                                },
                                {
                                    "name": "model_a_required_clan_not_blank",
                                    "type": "not_blank",
                                    "action": "fail",
                                    "columns": ["team_clan_name"],
                                },
                                {
                                    "name": "model_a_no_rejected_maps_written",
                                    "type": "no_rejected_maps_written",
                                    "action": "fail",
                                    "columns": ["match_id", "map_partition"],
                                },
                                {
                                    "name": "model_a_round_reference",
                                    "type": "referential",
                                    "columns": ["match_id", "map_partition", "round_num"],
                                    "reference_table": "main.silver.round_events",
                                    "reference_columns": ["match_id", "map_partition", "round_num"],
                                },
                            ],
                        },
                    }
                ]
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            loaded = load_config(config_path)
            model = loaded.models[0]
            self.assertEqual(model.dq_policy, "fail")
            self.assertEqual(model.dq_business_keys, ("match_id", "map_partition", "round_num"))
            self.assertEqual(len(model.dq_checks), 4)
            self.assertEqual(model.dq_checks[0].check_type, "not_null")
            self.assertEqual(model.dq_checks[1].check_type, "not_blank")
            self.assertEqual(model.dq_checks[1].action, "fail")
            self.assertEqual(model.dq_checks[2].check_type, "no_rejected_maps_written")
            self.assertEqual(model.dq_checks[2].columns, ("match_id", "map_partition"))
            self.assertEqual(model.dq_checks[3].check_type, "referential")

    def test_invalid_dq_check_required_fields_raise(self) -> None:
        invalid_checks = [
            {
                "name": "blank_without_columns",
                "type": "not_blank",
                "expected": "columns",
            },
            {
                "name": "rejected_without_map_partition",
                "type": "no_rejected_maps_written",
                "columns": ["match_id"],
                "expected": r"exactly \[match_id, map_partition\]",
            },
        ]

        for invalid_check in invalid_checks:
            with self.subTest(check=invalid_check["name"]):
                with tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    sql_path = root / "model_a.sql"
                    sql_path.write_text("SELECT 1", encoding="utf-8")

                    config_path = root / "config.json"
                    check = {
                        key: value
                        for key, value in invalid_check.items()
                        if key != "expected"
                    }
                    config = _config(
                        models=[
                            {
                                "name": "model_a",
                                "sql_file": "model_a.sql",
                                "enabled": True,
                                "dq": {
                                    "policy": "fail",
                                    "checks": [check],
                                },
                            }
                        ]
                    )
                    config_path.write_text(json.dumps(config), encoding="utf-8")

                    with self.assertRaisesRegex(ConfigError, str(invalid_check["expected"])):
                        load_config(config_path)

    def test_invalid_dq_policy_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": True,
                        "dq": {"policy": "block", "checks": []},
                    }
                ]
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            with self.assertRaises(ConfigError):
                load_config(config_path)

    def test_invalid_guardrail_threshold_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql_path = root / "model_a.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")

            config_path = root / "config.json"
            config = _config(
                models=[
                    {
                        "name": "model_a",
                        "sql_file": "model_a.sql",
                        "enabled": True,
                    }
                ],
                guardrails={"runtime_growth_ratio": {"warn": 2.0, "fail": 1.5}},
            )
            config_path.write_text(json.dumps(config), encoding="utf-8")

            with self.assertRaises(ConfigError):
                load_config(config_path)


if __name__ == "__main__":
    unittest.main()
