"""Paired comparison of two evaluations of the round projection (the A/B path).

``compare(config, baseline_hash, candidate_hash)`` reads ``evaluations/<hash>/`` of both under
``output.experiment_location`` and refuses unless they describe the same split and the same test maps with the same
outcomes.  For the round model and for each baseline it reports the difference ``candidate - baseline`` of every metric
with a 95 % interval from a bootstrap over matches (the same resample for both sides; the draws are
``evaluation.bootstrap_draws`` of the configuration given to the command).

The A/B rule is fixed in advance: the candidate's feature is accepted when the interval of the primary metric's
improvement (baseline NLL minus candidate NLL) lies above zero, that is, when the upper end of the interval of the NLL
difference is below zero.  ``accepted`` in the output is that rule applied to the round models.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from cs_platform_common.directory_publication import publish_directory

from .config import ProjectionConfig
from .evaluation import (EVALUATIONS_DIRECTORY, METHOD_TITLES, METHODS, PREDICTIONS_FILE, REPORT_JSON_FILE,
                         json_safe)
from .metrics import METRIC_NAMES, PRIMARY_METRIC, Outcomes, Predictions, paired_bootstrap
from .team_strength import COVERAGE_WINDOWS

__all__ = ["COMPARISONS_DIRECTORY", "ComparisonRefused", "compare"]

COMPARISONS_DIRECTORY = "comparisons"
COMPARISON_JSON_FILE = "comparison.json"
COMPARISON_MARKDOWN_FILE = "comparison.md"
# Directory names carry a hash prefix only (full hashes would exceed Windows path limits); the files hold the full ones.
DIRECTORY_HASH_PREFIX = 16
OUTCOME_COLUMNS = ("match_id", "map_partition", "observed_remaining_rounds", "overtime_played", "a_won_map")


class ComparisonRefused(RuntimeError):
    """The two evaluations cannot be compared, or one of them cannot be read."""


def _load(config: ProjectionConfig, config_hash: str) -> tuple[dict[str, Any], pa.Table]:
    directory = Path(config.output.experiment_location) / EVALUATIONS_DIRECTORY / config_hash
    try:
        report = json.loads((directory / REPORT_JSON_FILE).read_text(encoding="utf-8"))
        table = pq.read_table(directory / PREDICTIONS_FILE)
    except (OSError, ValueError, pa.ArrowException) as exc:
        raise ComparisonRefused(f"No readable evaluation {config_hash} in {directory}: {exc}") from exc
    tagged = (table.schema.metadata or {}).get(b"config_hash", b"").decode()
    if report.get("config_hash") != config_hash or tagged != config_hash:
        raise ComparisonRefused(f"The files in {directory} do not belong to evaluation {config_hash}.")
    return report, table


def _outcomes(table: pa.Table) -> Outcomes:
    return Outcomes(match_id=table.column("match_id").to_numpy().astype(np.int64),
                    remaining_rounds=table.column("observed_remaining_rounds").to_numpy().astype(np.int64),
                    overtime=np.asarray(table.column("overtime_played").to_numpy(zero_copy_only=False), dtype=bool),
                    a_won=np.asarray(table.column("a_won_map").to_numpy(zero_copy_only=False), dtype=bool))


def _predictions(table: pa.Table, method: str) -> Predictions:
    return Predictions(*(table.column(f"{method}_{name}").to_numpy().astype(np.float64) for name in
                         ("p_observed_remaining", "expected_remaining", "p_overtime", "p_a_wins")))


def _check_same_maps(baseline: tuple[dict[str, Any], pa.Table], candidate: tuple[dict[str, Any], pa.Table]) -> None:
    if baseline[0]["split"] != candidate[0]["split"]:
        raise ComparisonRefused("The evaluations use different splits: "
                                f"{baseline[0]['split']} against {candidate[0]['split']}.")
    if baseline[0]["map_set_fingerprint"] != candidate[0]["map_set_fingerprint"] \
            or not baseline[1].select(OUTCOME_COLUMNS).equals(candidate[1].select(OUTCOME_COLUMNS)):
        raise ComparisonRefused("The evaluations scored different test maps or outcomes.")


def _number(value: float | None) -> str:
    return "n/a" if value is None or not np.isfinite(value) else f"{value:.4f}"


def _coverage(report: Mapping[str, Any]) -> dict[str, Any] | None:
    """Per-window strength coverage of an evaluation; None when it did not use team strength."""
    block = report.get("team_strength")
    if not block:
        return None
    if "windows" not in block:
        raise ComparisonRefused(f"Evaluation {report.get('config_hash')} was written before strength coverage was "
                                "reported per window; evaluate it again.")
    return dict(block["windows"])


def _coverage_lines(result: Mapping[str, Any]) -> list[str]:
    lines = ["## Team strength coverage (maps without strength / maps)", "", "| Evaluation | Training | Validation | Test |",
             "|---|---|---|---|"]
    for side in ("baseline", "candidate"):
        windows = result["team_strength"][side]
        cells = ["not used"] * 3 if windows is None else [
            f"{windows[name]['maps_without_strength']} / {windows[name]['maps']}" for name in COVERAGE_WINDOWS]
        lines.append(f"| {side} {result[f'{side}_hash'][:DIRECTORY_HASH_PREFIX]} | " + " | ".join(cells) + " |")
    return lines + [""]


def render_markdown(result: Mapping[str, Any]) -> str:
    lines = [f"# Comparison of {result['candidate_hash']} against {result['baseline_hash']}", "",
             f"Differences are candidate minus baseline, paired match bootstrap ({result['draws']} draws, "
             f"{result['level']:.0%} interval). The A/B rule accepts the candidate's round model when the interval of "
             f"{PRIMARY_METRIC} lies below zero: **{'accepted' if result['accepted'] else 'not accepted'}**.", ""]
    lines += _coverage_lines(result)
    for method in METHODS:
        lines += [f"## {METHOD_TITLES[method]}", "", "| Metric | Baseline | Candidate | Difference | Interval |",
                  "|---|---|---|---|---|"]
        for metric in METRIC_NAMES:
            row = result["methods"][method][metric]
            lines.append(f"| {metric} | {_number(row['baseline'])} | {_number(row['candidate'])} | "
                         f"{_number(row['difference'])} | {_number(row['lower'])} to {_number(row['upper'])} |")
        lines.append("")
    return "\n".join(lines)


def compare(config: ProjectionConfig, baseline_hash: str, candidate_hash: str) -> Path:
    """Write ``comparisons/<baseline prefix>__<candidate prefix>/`` and return it; raise ``ComparisonRefused``."""
    baseline, candidate = _load(config, baseline_hash), _load(config, candidate_hash)
    _check_same_maps(baseline, candidate)
    outcomes = _outcomes(baseline[1])
    draws = config.evaluation.bootstrap_draws
    methods = {method: paired_bootstrap(outcomes, _predictions(baseline[1], method), _predictions(candidate[1], method),
                                        draws) for method in METHODS}
    primary = methods["model"][PRIMARY_METRIC]
    result = {"baseline_hash": baseline_hash, "candidate_hash": candidate_hash, "comparison_config_hash": config.config_hash,
              "baseline_data_snapshot": baseline[0]["data_snapshot"],
              "candidate_data_snapshot": candidate[0]["data_snapshot"],
              "split": baseline[0]["split"], "map_set_fingerprint": baseline[0]["map_set_fingerprint"],
              "maps": int(outcomes.match_id.size), "draws": draws, "level": 0.95, "primary_metric": PRIMARY_METRIC,
              "accepted": bool(np.isfinite(primary["upper"]) and primary["upper"] < 0.0),
              "team_strength": {"baseline": _coverage(baseline[0]), "candidate": _coverage(candidate[0])},
              "methods": methods}
    result = json_safe(result)

    def write(staging: Path) -> None:
        (staging / COMPARISON_JSON_FILE).write_text(json.dumps(result, sort_keys=True, indent=2), encoding="utf-8")
        (staging / COMPARISON_MARKDOWN_FILE).write_text(render_markdown(result), encoding="utf-8")

    name = f"{baseline_hash[:DIRECTORY_HASH_PREFIX]}__{candidate_hash[:DIRECTORY_HASH_PREFIX]}"
    return publish_directory(Path(config.output.experiment_location) / COMPARISONS_DIRECTORY / name, write)
