"""Shared path/config constants for the ``retrain_job`` package.

Pure code motion: moved verbatim from the top of the former
``scripts/retrain_job.py`` module. ``SCRIPT_DIR`` must still resolve to the
``scripts/`` directory -- since this module now lives one level deeper
(``scripts/retrain_job/constants.py`` instead of ``scripts/retrain_job.py``),
it needs one extra ``.parent`` to land on the same directory as before.
``PROJECT_DIR`` / ``REPO_ROOT`` are derived from ``SCRIPT_DIR`` exactly as
before, so both resolve to the identical absolute paths the pre-split module
produced (in-container and on-host).
"""
from __future__ import annotations

import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = SCRIPT_DIR.parent
REPO_ROOT = PROJECT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env

DEFAULT_CONFIG_PATH = PROJECT_DIR / "config" / "retraining.yaml"
DEFAULT_MODEL_CARD_PATH = PROJECT_DIR / "reports" / "model_card.md"
DEFAULT_COMPARISON_PATH = PROJECT_DIR / "reports" / "challenger_vs_prod.json"
DEFAULT_RUN_HISTORY_DIR = PROJECT_DIR / "reports" / "retraining_runs"
DEFAULT_EXPERIMENT_MATRIX_REPORT_PATH = PROJECT_DIR / "reports" / "experiment_matrix_summary.json"
DEFAULT_FORMAT_TRANSFER_DECISION_REPORT_PATH = PROJECT_DIR / "reports" / "format_transfer_decision_report.json"
DEFAULT_FORMAT_TRANSFER_DECISION_MARKDOWN_PATH = PROJECT_DIR / "reports" / "format_transfer_decision_report.md"
DEFAULT_PRODUCTION_REPORT_PATH = PROJECT_DIR / "reports" / "production_training_report.json"
DEFAULT_V2_RELEASE_BUNDLE_DIR = PROJECT_DIR / "reports" / "v2_release_bundles"
RELEASE_GATE_V2_TARGETS = ("team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2")
DEFAULT_TARGETS = RELEASE_GATE_V2_TARGETS
ACTIVE_RETRAINING_TARGETS = RELEASE_GATE_V2_TARGETS
RETIRED_RETRAINING_TARGETS = ("occurrence", "decider", "ordered_matrix")
ALL_V2_TARGET_SELECTOR = "all_v2"
RETRAINING_TRIGGER_REASONS = ("scheduled", "backfill", "map_pool_change", "incident")
V2_RELEASE_BUNDLE_SCHEMA_VERSION = "map_prediction.v2_release_bundle.v1"
V2_RELEASE_BUNDLE_REQUIRED_KEYS = (
    "schema_version",
    "report_type",
    "target",
    "generated_at_utc",
    "run_id",
    "candidate_model",
    "baseline_model",
    "promotion_summary",
    "promotion_handoff",
    "backtest_report",
    "calibration_report",
    "slice_report",
    "promotion_comparison",
)
DEFAULT_V2_DATA_QUALITY_GATE_CONFIG = {
    "min_input_row_count": 1,
    "min_train_row_count": 1,
    "min_test_row_count": 1,
    "max_label_staleness_hours": 168.0,
    "require_label_freshness": True,
    "require_active_map_pool": True,
    "require_target_completeness": True,
}
FORMAT_TRANSFER_TARGETS = ("leftover_v2", "team_pick_ordered_v2", "team_pick_unordered_v2")
FORMAT_TRANSFER_REQUIRED_SLICES = {
    "leftover_v2": ("Bo1", "Bo3", "Bo5"),
    "team_pick_ordered_v2": ("Bo3", "Bo5"),
    "team_pick_unordered_v2": ("Bo3", "Bo5"),
}
DEFAULT_EXPERIMENT_MATRIX_MAX_COMBINATIONS = 32
load_project_env()
