"""Grid evaluation: every variant on the walk-forward dates, one pre-declared choice.

``evaluate_grid(config, grid, sources, comparison)`` scores each variant of the grid (a mapping from dotted
``model.*`` / ``optimizer.*`` fields to lists of values) exactly as ``evaluation.evaluate`` scores one
configuration, and then names one of them by the selection rule.  The rule is fixed by the configuration
that every variant shares (``evaluation.max_calibration_error`` and ``evaluation.map_auc_margin``) and by
the code below; no grid field can change it, the dates or the lockbox (``config.check_evaluation_grid``).

Never the lockbox
-----------------
This module has no lockbox parameter and calls ``evaluation.evaluate_variant`` only with ``lockbox=False``.
Every variant receives inputs cut at ``evaluation.lockbox_start`` (``evaluation.scoring_limit``), so no
lockbox row exists for any fit, score or baseline.  The lockbox is scored afterwards, once, for the chosen
hash, with ``evaluate --lockbox`` on that variant's configuration.

One extraction, one read of the outside inputs
----------------------------------------------
Duel tables are extracted first, in the calling thread, one per distinct extraction setting
(``pipeline.extract_distinct``); the rankings, ``player_strength_v1`` history and HLTV 3.0 maps are read once.
Variants then fit and score in parallel on a thread pool over those read-only inputs, the way
``pipeline.run_variants`` runs fits.  Each variant writes its own report under ``evaluations/<hash>/``.

Selection rule
--------------
1. Drop a variant whose pooled walk-forward duel calibration error is above ``evaluation.max_calibration_error``.
2. Drop a variant whose walk-forward map AUC is below ``player_strength_v1``'s on the same maps minus
   ``evaluation.map_auc_margin``.  A missing AUC (no scorable maps) fails the guardrail.
3. Rank the rest by pooled walk-forward duel log-loss, lower first.  Values that agree to ``TIE_DECIMALS``
   decimals are tied and ordered by configuration hash, ascending.
4. The first is chosen; when none survives, nothing is chosen.

The selection table (``selection.json`` and ``selection.md`` under ``grid_evaluations/<grid id>/``) lists
every variant with its gain and interval, calibration, map AUC, top-20 count, hash and verdict.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from .comparison_baselines import LEGACY_BASELINE, ComparisonSources
from .config import DuelRatingConfig, check_evaluation_grid, expand_grid
from .duel_extraction import DuelSources, extraction_hash
from .evaluation import (EPOCH, EvaluationError, EvaluationReport, OutsideInputs, SharedInputs, _write_atomic,
                         evaluate_variant, outside_inputs, scoring_limit, shared_inputs, walk_forward_days)
from .pipeline import extract_distinct
from .ranking_quality import top20_from_top_teams

SELECTION_VERSION = 1
GRID_EVALUATIONS_DIRECTORY = "grid_evaluations"
SELECTION_FILE = "selection.json"
SELECTION_MARKDOWN_FILE = "selection.md"
TIE_DECIMALS = 12
DROP_CALIBRATION = "calibration error above the limit"
DROP_MAP_AUC = "map AUC below player_strength_v1's"


class GridEvaluationError(RuntimeError):
    """The grid cannot be evaluated."""


@dataclass(frozen=True)
class GridEvaluation:
    """The selection table, the chosen variant and the per-variant reports."""

    grid_id: str
    chosen_config_hash: str | None
    document: dict[str, Any]
    markdown: str
    reports: tuple[EvaluationReport, ...]
    json_path: Path
    markdown_path: Path


# --------------------------------------------------------------------------- selection


def _drop_reasons(row: Mapping[str, Any], calibration_limit: float, map_auc_margin: float) -> list[str]:
    reasons: list[str] = []
    error = row["calibration_error"]
    if error is None or error > calibration_limit:
        reasons.append(DROP_CALIBRATION)
    auc, reference = row["map_auc"], row["reference_map_auc"]
    if auc is None or reference is None or auc < reference - map_auc_margin:
        reasons.append(DROP_MAP_AUC)
    return reasons


def select_variant(rows: Sequence[Mapping[str, Any]], calibration_limit: float, map_auc_margin: float
                   ) -> tuple[list[dict[str, Any]], str | None]:
    """Apply the selection rule to variant rows; return them in table order and the chosen hash (or ``None``).

    A row needs ``config_hash``, ``duel_log_loss``, ``calibration_error``, ``map_auc`` and
    ``reference_map_auc``.  The result adds ``drop_reasons``, ``dropped``, ``rank`` (1 for the best surviving
    variant, ``None`` for a dropped one) and ``chosen``.  Surviving variants come first in rank order, then the
    dropped ones by hash.
    """
    judged = [{**row, "drop_reasons": _drop_reasons(row, calibration_limit, map_auc_margin)} for row in rows]
    survivors = sorted((r for r in judged if not r["drop_reasons"]),
                       key=lambda r: (round(r["duel_log_loss"], TIE_DECIMALS), r["config_hash"]))
    dropped = sorted((r for r in judged if r["drop_reasons"]), key=lambda r: r["config_hash"])
    table = [{**r, "dropped": False, "rank": position, "chosen": position == 1}
             for position, r in enumerate(survivors, start=1)]
    table += [{**r, "dropped": True, "rank": None, "chosen": False} for r in dropped]
    return table, (table[0]["config_hash"] if survivors else None)


def _row(report: EvaluationReport, config: DuelRatingConfig, grid: Mapping[str, Sequence[Any]]) -> dict[str, Any]:
    section = report.document["walk_forward"]
    duel, gain = section["duel"], section["duel"]["gain"]
    values: Any = config.to_dict()
    chosen_values: dict[str, Any] = {}
    for path in grid:
        value = values
        for part in path.split("."):
            value = value[part]
        chosen_values[path] = value
    return {
        "config_hash": report.config_hash, "grid_values": chosen_values,
        "duel_log_loss": duel["model"]["log_loss"], "context_only_duel_log_loss": duel["context_only"]["log_loss"],
        "gain": gain["gain"], "gain_standard_error": gain["standard_error"], "gain_lower": gain["lower"],
        "gain_upper": gain["upper"], "beats_context_only": duel["beats_context_only"],
        "in_sample_gain": duel["in_sample"]["gain"], "calibration_error": duel["model"]["calibration_error"],
        "map_auc": section["map"]["model"]["auc"],
        "reference_map_auc": section["baselines"]["predictors"][LEGACY_BASELINE]["auc"],
        "map_log_loss": section["map"]["model"]["log_loss"],
        "top20_from_top30_teams": top20_from_top_teams(section["ranking_quality"]),
        "report": str(report.json_path)}


# --------------------------------------------------------------------------- markdown


def _fixed(value: float | int | None, digits: int = 5) -> str:
    if value is None:
        return "n/a"
    return str(value) if isinstance(value, int) else f"{value:.{digits}f}"


def _markdown(document: Mapping[str, Any]) -> str:
    rule = document["rule"]
    lines = ["# Duel rating grid evaluation", "",
             f"- Grid: `{document['grid_id']}` (data snapshot `{document['data_snapshot']}`)",
             f"- Walk-forward dates: {', '.join(document['walk_forward_dates'])}",
             f"- Lockbox {document['lockbox']['start']} to {document['lockbox']['end']}: not scored "
             "(excluded from every date, fit and duel of every variant)",
             "", "## Selection rule", "",
             f"1. Drop a variant whose calibration error is above {rule['max_calibration_error']}.",
             f"2. Drop a variant whose map AUC is below player_strength_v1's minus {rule['map_auc_margin']}.",
             "3. Rank the rest by pooled walk-forward duel log-loss (lower is better); ties by configuration hash.",
             "", "## Chosen", ""]
    chosen = document["chosen"]
    lines += ([f"`{chosen['config_hash']}` with {', '.join(f'{k} = {v}' for k, v in chosen['grid_values'].items())}."]
              if chosen else ["No variant passes both guardrails; nothing is chosen."])
    lines += ["", "## Selection table", "",
              "| Rank | Hash | " + " | ".join(document["grid"]) + " | Duel log-loss | Gain | Interval | "
              "Beats context-only | In-sample gain | Calibration error | Map AUC | player_strength_v1 AUC | "
              "Top 20 from top 30 | Verdict |",
              "|" + "---|" * (14 + len(document["grid"]))]
    for row in document["variants"]:
        verdict = "CHOSEN" if row["chosen"] else "dropped: " + "; ".join(row["drop_reasons"]) if row["dropped"] else "ranked"
        interval = f"{_fixed(row['gain_lower'])} to {_fixed(row['gain_upper'])}"
        lines.append(
            f"| {row['rank'] if row['rank'] is not None else '-'} | `{row['config_hash'][:12]}` | "
            + " | ".join(str(row["grid_values"][path]) for path in document["grid"])
            + f" | {_fixed(row['duel_log_loss'])} | {_fixed(row['gain'])} | {interval} | "
            f"{'yes' if row['beats_context_only'] else 'no'} | {_fixed(row['in_sample_gain'])} | "
            f"{_fixed(row['calibration_error'])} | {_fixed(row['map_auc'])} | {_fixed(row['reference_map_auc'])} | "
            f"{_fixed(row['top20_from_top30_teams'])} | {verdict} |")
    lines += ["", "Full hashes and report paths are in `selection.json`.", ""]
    return "\n".join(lines)


# --------------------------------------------------------------------------- evaluate


def grid_id(hashes: Sequence[str]) -> str:
    """Identity of a grid: the digest of its variants' configuration hashes."""
    return hashlib.sha256(json.dumps(sorted(hashes)).encode()).hexdigest()


def evaluate_grid(config: DuelRatingConfig, grid: Mapping[str, Sequence[Any]], sources: DuelSources,
                  comparison: ComparisonSources) -> GridEvaluation:
    """Evaluate every variant of ``grid`` on the walk-forward dates of ``config`` and choose one by the rule.

    Writes each variant's report (``evaluations/<hash>/report.*``) and the selection table
    (``grid_evaluations/<grid id>/selection.*``) under ``config.output.experiment_location``.
    """
    started = time.perf_counter()
    check_evaluation_grid(grid)
    variants = expand_grid(config, grid)
    hashes = [variant.config_hash for variant in variants]
    if len(set(hashes)) != len(hashes):
        raise GridEvaluationError("Two variants have the same configuration hash; their reports would collide.")
    if not walk_forward_days(config):
        raise EvaluationError(
            "No walk-forward date fits: ranking.first_as_of plus evaluation.horizon_days is after "
            "evaluation.lockbox_start.")

    limit = scoring_limit(config, lockbox=False)
    extractions = extract_distinct(variants, sources)
    outside: OutsideInputs = outside_inputs(sources, comparison, limit)
    shared: dict[tuple[str, str], SharedInputs] = {
        key: shared_inputs(extraction, outside, limit) for key, extraction in extractions.items()}

    def work(variant: DuelRatingConfig) -> EvaluationReport:
        return evaluate_variant(variant, shared[(extraction_hash(variant), variant.output.experiment_location)],
                                lockbox=False)

    workers = max(1, min(len(variants), os.cpu_count() or 1))
    if workers == 1:
        reports = tuple(work(variant) for variant in variants)
    else:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="duel-grid") as pool:
            reports = tuple(pool.map(work, variants))

    rows = [_row(report, variant, grid) for report, variant in zip(reports, variants)]
    table, chosen_hash = select_variant(rows, config.evaluation.max_calibration_error,
                                        config.evaluation.map_auc_margin)
    chosen = next((row for row in table if row["chosen"]), None)
    identity = grid_id(hashes)
    snapshots = sorted({report.data_snapshot for report in reports})
    document: dict[str, Any] = {
        "selection_version": SELECTION_VERSION, "grid_id": identity,
        "grid": {path: list(values) for path, values in grid.items()},
        "data_snapshot": snapshots[0] if len(snapshots) == 1 else snapshots,
        "walk_forward_dates": [(EPOCH + timedelta(days=day)).isoformat() for day in walk_forward_days(config)],
        "lockbox": {"scored": False, "start": config.evaluation.lockbox_start, "end": config.evaluation.lockbox_end},
        "rule": {"max_calibration_error": config.evaluation.max_calibration_error,
                 "map_auc_margin": config.evaluation.map_auc_margin, "rank_by": "pooled_walk_forward_duel_log_loss",
                 "tie_break": "configuration hash, ascending", "tie_decimals": TIE_DECIMALS},
        "variants": table,
        "chosen": None if chosen is None else {"config_hash": chosen_hash, "grid_values": chosen["grid_values"]},
        "run": {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "extractions": len(extractions), "variants": len(variants),
                "seconds": round(time.perf_counter() - started, 3)},
    }
    markdown = _markdown(document)
    directory = Path(config.output.experiment_location) / GRID_EVALUATIONS_DIRECTORY / identity
    json_path, markdown_path = directory / SELECTION_FILE, directory / SELECTION_MARKDOWN_FILE
    _write_atomic(json_path, json.dumps(document, indent=2, sort_keys=True, allow_nan=False))
    _write_atomic(markdown_path, markdown)
    return GridEvaluation(identity, chosen_hash, document, markdown, reports, json_path, markdown_path)

