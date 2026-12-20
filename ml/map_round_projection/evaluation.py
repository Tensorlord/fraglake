"""Evaluation of the second-half round projection: split, round model, baselines B0 and B1, metrics, report.

``evaluate(config, sources, strengths)`` builds the halftime dataset (``halftime_dataset``), then

1. splits the maps by match date from the configuration: training = before ``split.validation_start``, validation and
   test = the configured inclusive windows (maps after the test window are not used and counted);
2. fits the round model (``round_win_model``) on the training maps for each regularisation strength of the grid and
   keeps the strength with the lowest mean negative log-likelihood of the observed remaining rounds on the validation
   window; the same choice is made separately for baseline B1;
3. refits the chosen strengths on training plus validation and scores the **test window once** (the one place test rows
   are read: nothing before this step receives a mask or a row that contains a test map);
4. writes ``<experiment_location>/evaluations/<config_hash>/``: ``report.json``, ``report.md`` and
   ``predictions.parquet`` (test window), all tagged with the hash and the Gold snapshot id.  An existing directory of
   the same hash is never overwritten: the test window is scored once per configuration.

Methods, all on the exact score process (``score_process``) from the halftime state:

* ``model``: per-side round probabilities from the round model;
* ``b1``: the same with the map x side term only;
* ``b0``: per halftime score the empirical joint distribution of (remaining rounds, winner) from the fitting maps
  (each map also counted with the teams exchanged, so the table does not depend on which team is A), mixed with the
  map's B1 distribution at weight ``model.baseline_mix_weight``.  Without any fitting map at that halftime score it is
  B1.  Its overtime and winner probabilities come from the same mixture.

Baselines and the final model use the same maps (training plus validation) for the test window.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

import numpy as np
import numpy.typing as npt
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from cs_platform_common.directory_publication import publish_directory
from cs_platform_common.match_format import REGULATION_HALF_ROUNDS, Side
from player_duel_rating.strength_history import StrengthHistory

from .config import ProjectionConfig
from .halftime_dataset import GoldSources, HalftimeDataset, build_halftime_dataset
from .metrics import (CALIBRATION_BINS, INTERVAL_LEVEL, METRIC_NAMES, PRIMARY_METRIC, PROBABILITY_FLOOR, Outcomes,
                      Predictions, calibration_bins, paired_bootstrap, point_metrics)
from .round_win_model import (RoundGroups, TeamColumns, aggregate_second_half, build_team_columns,
                              fit_round_win_model, predict_round_probabilities)
from .score_process import ScoreDistribution, score_distribution
from .team_strength import TeamStrength, team_strength, window_coverage

__all__ = ["EVALUATIONS_DIRECTORY", "EvaluationError", "METHODS", "evaluate", "evaluate_dataset", "json_safe"]

Floats = npt.NDArray[np.float64]

EVALUATIONS_DIRECTORY = "evaluations"
REPORT_JSON_FILE = "report.json"
REPORT_MARKDOWN_FILE = "report.md"
PREDICTIONS_FILE = "predictions.parquet"
METHODS = ("model", "b0", "b1")
METHOD_TITLES = {"model": "Round model", "b0": "B0 empirical", "b1": "B1 map x side"}
# Maps are scored in blocks: a block's distribution array is maps x remaining rounds (up to about 126 columns).
CHUNK_MAPS = 2048
REPORT_FORMAT_VERSION = 2


class EvaluationError(RuntimeError):
    """The configuration, the data or an existing output does not allow the evaluation."""


# --------------------------------------------------------------------------- scoring of one set of maps


@dataclass(frozen=True)
class MapSet:
    """The maps of one window: arrays in table order."""

    rows: npt.NDArray[np.int64]
    halftime_a: npt.NDArray[np.int64]
    halftime_b: npt.NDArray[np.int64]
    sides: list[Side]
    outcomes: Outcomes


def _map_set(maps: pa.Table, mask: npt.NDArray[np.bool_]) -> MapSet:
    rows = np.flatnonzero(mask)
    chosen = maps.take(pa.array(rows))
    return MapSet(
        rows=rows,
        halftime_a=chosen.column("a_halftime_rounds").to_numpy().astype(np.int64),
        halftime_b=chosen.column("b_halftime_rounds").to_numpy().astype(np.int64),
        sides=[Side(value) for value in chosen.column("a_second_half_side").to_pylist()],
        outcomes=Outcomes(
            match_id=chosen.column("match_id").to_numpy().astype(np.int64),
            remaining_rounds=chosen.column("remaining_rounds").to_numpy().astype(np.int64),
            overtime=np.asarray(chosen.column("overtime_played").to_numpy(zero_copy_only=False), dtype=bool),
            a_won=np.asarray(chosen.column("a_won_map").to_numpy(zero_copy_only=False), dtype=bool)))


@dataclass(frozen=True)
class EmpiricalTable:
    """Counts of fitting maps per halftime score of A (0..12), remaining rounds and winner (index 1 = A wins)."""

    counts: Floats

    @classmethod
    def from_maps(cls, maps: pa.Table, mask: npt.NDArray[np.bool_]) -> EmpiricalTable:
        chosen = maps.take(pa.array(np.flatnonzero(mask)))
        half_a = chosen.column("a_halftime_rounds").to_numpy().astype(np.int64)
        remaining = chosen.column("remaining_rounds").to_numpy().astype(np.int64)
        a_won = np.asarray(chosen.column("a_won_map").to_numpy(zero_copy_only=False), dtype=bool).astype(np.int64)
        counts = np.zeros((REGULATION_HALF_ROUNDS + 1, int(remaining.max(initial=1)) + 1, 2))
        np.add.at(counts, (half_a, remaining, a_won), 1.0)
        np.add.at(counts, (REGULATION_HALF_ROUNDS - half_a, remaining, 1 - a_won), 1.0)  # the teams exchanged
        return cls(counts)

    def joint(self, halftime_a: npt.NDArray[np.int64]) -> tuple[Floats, Floats, npt.NDArray[np.bool_]]:
        """``P(R = r, A wins)`` and ``P(R = r, B wins)`` for r = 1.. per map, and whether the halftime score was seen."""
        cells = self.counts[halftime_a]
        total = cells.sum(axis=(1, 2))
        seen = total > 0
        scaled = cells / np.where(seen, total, 1.0)[:, None, None]
        return scaled[:, 1:, 1], scaled[:, 1:, 0], seen


def _pad(array: Floats, width: int) -> Floats:
    if array.shape[1] >= width:
        return array
    return np.concatenate([array, np.zeros((array.shape[0], width - array.shape[1]))], axis=1)


@dataclass(frozen=True)
class Scored:
    """Per method: its predictions on a map set, the pmf of R of each map and the count at the probability floor."""

    predictions: dict[str, Predictions]
    remaining_pmf: dict[str, list[list[float]]]


def _chunks(count: int) -> Iterator[slice]:
    for start in range(0, count, CHUNK_MAPS):
        yield slice(start, min(start + CHUNK_MAPS, count))


def _summarise(a_wins: Floats, b_wins: Floats, observed: npt.NDArray[np.int64]) -> tuple[Predictions, Floats]:
    pmf = a_wins + b_wins
    width = pmf.shape[1]
    rounds = np.arange(1, width + 1)
    within = observed <= width
    observed_probability = np.where(within, pmf[np.arange(len(observed)), np.minimum(observed, width) - 1], 0.0)
    # Regulation ends after at most 12 more rounds; R >= 13 means round 25 was played, that is overtime.
    return Predictions(observed_probability, pmf @ rounds, pmf[:, REGULATION_HALF_ROUNDS:].sum(axis=1),
                       a_wins.sum(axis=1)), pmf


def score_methods(maps: MapSet, probabilities: Mapping[str, tuple[Floats, Floats]], empirical: EmpiricalTable | None,
                  mix_weight: float, keep_pmf: bool) -> Scored:
    """Score ``maps`` with the methods whose round probabilities are given; ``b0`` needs ``empirical`` and ``b1``."""
    collected: dict[str, list[Predictions]] = {name: [] for name in (*probabilities, *(["b0"] if empirical else []))}
    pmfs: dict[str, list[list[float]]] = {name: [] for name in collected}
    for part in _chunks(len(maps.rows)):
        observed = maps.outcomes.remaining_rounds[part]
        dists: dict[str, ScoreDistribution] = {}
        for name, (p_ct, p_t) in probabilities.items():
            dists[name] = score_distribution(maps.halftime_a[part], maps.halftime_b[part], maps.sides[part],
                                             p_ct[part], p_t[part])
        results: dict[str, tuple[Floats, Floats]] = {name: (d.a_wins_by_remaining, d.b_wins_by_remaining)
                                                      for name, d in dists.items()}
        if empirical is not None:
            a_emp, b_emp, seen = empirical.joint(maps.halftime_a[part])
            base_a, base_b = results["b1"]
            width = max(base_a.shape[1], a_emp.shape[1])
            keep = seen[:, None]
            results["b0"] = (np.where(keep, (1 - mix_weight) * _pad(a_emp, width) + mix_weight * _pad(base_a, width),
                                      _pad(base_a, width)),
                             np.where(keep, (1 - mix_weight) * _pad(b_emp, width) + mix_weight * _pad(base_b, width),
                                      _pad(base_b, width)))
        for name, (a_wins, b_wins) in results.items():
            predictions, pmf = _summarise(a_wins, b_wins, observed)
            collected[name].append(predictions)
            if keep_pmf:
                pmfs[name] += pmf.tolist()
    merged = {name: Predictions(*(np.concatenate([getattr(p, field) for p in parts]) for field in
                                  ("p_observed_remaining", "expected_remaining", "p_overtime", "p_a_wins")))
              for name, parts in collected.items()}
    return Scored(merged, pmfs)


# --------------------------------------------------------------------------- fitting and selection


@dataclass(frozen=True)
class Selection:
    """The grid of one method on the validation window and the strength chosen."""

    grid: list[dict[str, float]]
    chosen: float


def _select_regularisation(config: ProjectionConfig, features: Sequence[str], names: Sequence[str],
                           team: TeamColumns, groups: RoundGroups, train: npt.NDArray[np.bool_],
                           validation: MapSet, column_team: Callable[[npt.NDArray[np.int64]], TeamColumns]
                           ) -> Selection:
    """Fit on ``train`` for each strength and keep the lowest validation NLL of the observed remaining rounds."""
    grid = []
    for strength in config.model.regularisation_grid:
        model = fit_round_win_model(features, names, team, groups, train, strength)
        p_ct, p_t = predict_round_probabilities(model, [names[i] for i in validation.rows],
                                                column_team(validation.rows))
        scored = score_methods(validation, {"model": (p_ct, p_t)}, None, config.model.baseline_mix_weight, False)
        nll = point_metrics(validation.outcomes, scored.predictions["model"])[PRIMARY_METRIC]
        grid.append({"regularisation": strength, "validation_nll": nll})
    best = min(grid, key=lambda row: row["validation_nll"])
    return Selection(grid, best["regularisation"])


def _subset(team: TeamColumns, rows: npt.NDArray[np.int64]) -> TeamColumns:
    return TeamColumns(team.names, team.matrix[rows])


# --------------------------------------------------------------------------- the evaluation


@dataclass(frozen=True)
class EvaluationResult:
    report: dict[str, Any]
    predictions: pa.Table


def json_safe(value: Any) -> Any:
    """JSON-safe copy: non-finite floats become null."""
    if isinstance(value, float):
        return value if np.isfinite(value) else None
    if isinstance(value, Mapping):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, np.generic):
        return json_safe(value.item())
    return value


def _window_masks(config: ProjectionConfig, maps: pa.Table) -> dict[str, npt.NDArray[np.bool_]]:
    days = maps.column("match_date").to_pylist()
    split = config.split

    def mask(test: Callable[[date], bool]) -> npt.NDArray[np.bool_]:
        return np.array([test(day) for day in days], dtype=bool)

    return {"training": mask(lambda day: day < split.validation_start),
            "validation": mask(lambda day: split.validation_start <= day <= split.validation_end),
            "test": mask(lambda day: split.test_start <= day <= split.test_end),
            "after_test": mask(lambda day: day > split.test_end),
            "between": mask(lambda day: split.validation_end < day < split.test_start)}


def _fingerprint(outcomes: Outcomes, partitions: npt.NDArray[np.int64]) -> str:
    digest = hashlib.sha256()
    for row in zip(outcomes.match_id.tolist(), partitions.tolist(), outcomes.remaining_rounds.tolist(),
                   outcomes.a_won.astype(int).tolist()):
        digest.update(("%d,%d,%d,%d\n" % row).encode())
    return digest.hexdigest()


def _method_report(outcomes: Outcomes, predictions: Predictions) -> dict[str, Any]:
    return {"metrics": point_metrics(outcomes, predictions),
            "overtime_calibration": calibration_bins(predictions.p_overtime, outcomes.overtime),
            "winner_calibration": calibration_bins(predictions.p_a_wins, outcomes.a_won),
            "maps_at_probability_floor": int((predictions.p_observed_remaining < PROBABILITY_FLOOR).sum())}


def _predictions_table(config_hash: str, snapshot: str, maps: pa.Table, test: MapSet, scored: Scored) -> pa.Table:
    chosen = maps.take(pa.array(test.rows))
    columns: dict[str, Any] = {
        "match_id": chosen.column("match_id"), "map_partition": chosen.column("map_partition"),
        "match_date": chosen.column("match_date"), "map_name": chosen.column("map_name"),
        "observed_remaining_rounds": pa.array(test.outcomes.remaining_rounds),
        "overtime_played": pa.array(test.outcomes.overtime), "a_won_map": pa.array(test.outcomes.a_won)}
    for method in METHODS:
        predictions = scored.predictions[method]
        columns[f"{method}_p_observed_remaining"] = pa.array(predictions.p_observed_remaining)
        columns[f"{method}_expected_remaining"] = pa.array(predictions.expected_remaining)
        columns[f"{method}_p_overtime"] = pa.array(predictions.p_overtime)
        columns[f"{method}_p_a_wins"] = pa.array(predictions.p_a_wins)
        columns[f"{method}_remaining_pmf"] = pa.array(scored.remaining_pmf[method], pa.list_(pa.float64()))
    table = pa.table(columns)
    return table.replace_schema_metadata({b"config_hash": config_hash.encode(), b"data_snapshot": snapshot.encode()})


def _require_strength_coverage(coverage: Mapping[str, Mapping[str, int]]) -> None:
    """Refuse a strength feature that the fit or the scoring cannot see: a verdict on it would not be about the duel
    rating (the spec: the rating run must cover the dataset's dates)."""
    problems = [f"{window} has {coverage[window]['maps_without_strength']} of {coverage[window]['maps']} maps without strength"
                for window in ("validation", "test") if coverage[window]["maps_without_strength"]]
    training = coverage["training"]
    if training["maps_without_strength"] == training["maps"]:
        problems.append(f"no training map has strength ({training['maps']} maps)")
    if problems:
        raise EvaluationError("the strength run does not cover the dataset's dates: " + "; ".join(problems)
                              + ". Run the duel rating with weekly as-of dates from before the first validation day "
                              "to the end of the test window.")


def evaluate_dataset(config: ProjectionConfig, dataset: HalftimeDataset,
                     strengths: StrengthHistory | None) -> EvaluationResult:
    """The evaluation of one built dataset (see the module docstring); nothing is written."""
    all_maps = dataset.maps
    usable = np.asarray(pc.is_valid(all_maps.column("a_second_half_side")).to_numpy(zero_copy_only=False), dtype=bool)
    maps = all_maps.filter(pa.array(usable))
    names = maps.column("map_name").to_pylist()
    features = config.model.features
    windows = _window_masks(config, maps)
    for window in ("training", "validation", "test"):
        if not windows[window].any():
            raise EvaluationError(f"the {window} window holds no map; check split against the dates of the data.")

    strength: TeamStrength | None = None
    if config.strength is not None:
        if strengths is None:
            raise EvaluationError("the configuration uses the team-strength feature but no strength history was given.")
        strength = team_strength(maps, dataset.rosters, strengths)
        _require_strength_coverage(window_coverage(strength, windows))
    team = build_team_columns(maps, features, strength)
    side_only = build_team_columns(maps, ("map_side",), None)
    groups = aggregate_second_half(maps, dataset.second_half_rounds)

    train, validation_mask = windows["training"], windows["validation"]
    validation, test = _map_set(maps, validation_mask), _map_set(maps, windows["test"])

    def choose(columns: TeamColumns, used: Sequence[str]) -> Selection:
        return _select_regularisation(config, used, names, columns, groups, train, validation,
                                      lambda rows: _subset(columns, rows))

    model_selection, b1_selection = choose(team, features), choose(side_only, ("map_side",))

    # Test rows first appear below, after both regularisation strengths are fixed: the refit mask is training plus
    # validation and the empirical table is built from the same mask.
    refit = train | validation_mask
    test_names = [names[i] for i in test.rows]
    fitted = {"model": fit_round_win_model(features, names, team, groups, refit, model_selection.chosen),
              "b1": fit_round_win_model(("map_side",), names, side_only, groups, refit, b1_selection.chosen)}
    probabilities = {"model": predict_round_probabilities(fitted["model"], test_names, _subset(team, test.rows)),
                     "b1": predict_round_probabilities(fitted["b1"], test_names, _subset(side_only, test.rows))}
    scored = score_methods(test, probabilities, EmpiricalTable.from_maps(maps, refit), config.model.baseline_mix_weight,
                           keep_pmf=True)

    draws = config.evaluation.bootstrap_draws
    paired = {f"model_vs_{other}": paired_bootstrap(test.outcomes, scored.predictions[other],
                                                    scored.predictions["model"], draws) for other in ("b0", "b1")}
    partitions = maps.take(pa.array(test.rows)).column("map_partition").to_numpy().astype(np.int64)
    report: dict[str, Any] = {
        "report_format": REPORT_FORMAT_VERSION,
        "config_hash": config.config_hash, "data_snapshot": dataset.snapshot_id, "config": config.to_dict(),
        "dataset": {"maps_read": dataset.maps_read, "maps_kept": all_maps.num_rows,
                    "exclusions": dict(dataset.exclusions), "maps_without_second_half_side": int((~usable).sum())},
        "split": {**config.split.to_dict(),
                  "maps": {"training": int(windows["training"].sum()), "validation": int(windows["validation"].sum()),
                           "test": int(windows["test"].sum()), "between_validation_and_test": int(windows["between"].sum()),
                           "after_test": int(windows["after_test"].sum())}},
        "map_set_fingerprint": _fingerprint(test.outcomes, partitions),
        "regularisation": {"model": {"grid": model_selection.grid, "chosen": model_selection.chosen},
                           "b1": {"grid": b1_selection.grid, "chosen": b1_selection.chosen}},
        "fit": {name: {"maps": fitted[name].fit_maps, "rounds": fitted[name].fit_rounds,
                       "regularisation": fitted[name].regularisation, "coefficients": fitted[name].coefficients(),
                       "team_feature_scales": dict(zip(fitted[name].team_names, fitted[name].team_scales.tolist()))}
                for name in ("model", "b1")},
        "team_strength": None if strength is None else {
            "windows": window_coverage(strength, windows),
            "history_config_hash": strengths.config_hash if strengths else None},
        "methods": {name: _method_report(test.outcomes, scored.predictions[name]) for name in METHODS},
        "paired_vs_baselines": paired,
        "bootstrap": {"draws": draws, "level": INTERVAL_LEVEL, "unit": "match"},
        "calibration_bins": CALIBRATION_BINS,
        "primary_metric": PRIMARY_METRIC,
    }
    return EvaluationResult(json_safe(report), _predictions_table(config.config_hash, dataset.snapshot_id, maps, test,
                                                                scored))


# --------------------------------------------------------------------------- output


def _number(value: Any) -> str:
    return "n/a" if value is None else f"{value:.4f}"


def render_markdown(report: Mapping[str, Any]) -> str:
    """The Markdown form of a report (the JSON is the record of truth)."""
    lines = [f"# Round projection evaluation {report['config_hash']}", "",
             f"Gold V2 snapshot: `{report['data_snapshot']}`", "",
             f"Split: validation {report['split']['validation_start']} to {report['split']['validation_end']}, "
             f"test {report['split']['test_start']} to {report['split']['test_end']}; maps "
             f"{report['split']['maps']}.", "",
             f"Features: {', '.join(report['config']['model']['features'])}. Chosen regularisation: model "
             f"{report['regularisation']['model']['chosen']}, B1 {report['regularisation']['b1']['chosen']}.", "",
             "## Test-window metrics", "", "| Metric | " + " | ".join(METHOD_TITLES[m] for m in METHODS) + " |",
             "|---|" + "---|" * len(METHODS)]
    for metric in METRIC_NAMES:
        lines.append(f"| {metric}{' (primary)' if metric == PRIMARY_METRIC else ''} | " + " | ".join(
            _number(report["methods"][m]["metrics"][metric]) for m in METHODS) + " |")
    for key, other in (("model_vs_b0", "B0"), ("model_vs_b1", "B1")):
        lines += ["", f"## Round model minus {other} (paired match bootstrap, {report['bootstrap']['draws']} draws)", "",
                  "| Metric | Difference | 95 % interval |", "|---|---|---|"]
        for metric in METRIC_NAMES:
            row = report["paired_vs_baselines"][key][metric]
            lines.append(f"| {metric} | {_number(row['difference'])} | {_number(row['lower'])} to "
                         f"{_number(row['upper'])} |")
    lines += ["", "## Round model coefficients", "", "| Term | Weight |", "|---|---|"]
    lines += [f"| {name} | {weight:.4f} |" for name, weight in report["fit"]["model"]["coefficients"].items()]
    lines += ["", "## Regularisation on the validation window", "", "| Strength | Model NLL | B1 NLL |", "|---|---|---|"]
    for model_row, b1_row in zip(report["regularisation"]["model"]["grid"], report["regularisation"]["b1"]["grid"]):
        lines.append(f"| {model_row['regularisation']} | {_number(model_row['validation_nll'])} | "
                     f"{_number(b1_row['validation_nll'])} |")
    dataset = report["dataset"]
    lines += ["", "## Data", "",
              f"Maps read {dataset['maps_read']}, kept {dataset['maps_kept']}; exclusions {dataset['exclusions']}."]
    if report["team_strength"]:
        lines += ["", "## Team strength coverage", "",
                  "Maps without strength have zero strength features; the evaluation refuses a run with any in the "
                  "validation or test window.", "", "| Window | Maps | Without strength |", "|---|---|---|"]
        lines += [f"| {window} | {row['maps']} | {row['maps_without_strength']} |"
                  for window, row in report["team_strength"]["windows"].items()]
    return "\n".join(lines) + "\n"


def evaluation_directory(config: ProjectionConfig, config_hash: str | None = None) -> Path:
    return Path(config.output.experiment_location) / EVALUATIONS_DIRECTORY / (config_hash or config.config_hash)


def write_evaluation(config: ProjectionConfig, result: EvaluationResult) -> Path:
    def write(staging: Path) -> None:
        (staging / REPORT_JSON_FILE).write_text(json.dumps(result.report, sort_keys=True, indent=2), encoding="utf-8")
        (staging / REPORT_MARKDOWN_FILE).write_text(render_markdown(result.report), encoding="utf-8")
        pq.write_table(result.predictions, staging / PREDICTIONS_FILE)

    return publish_directory(evaluation_directory(config), write)


def evaluate(config: ProjectionConfig, sources: GoldSources, strengths: StrengthHistory | None) -> Path:
    """Build the dataset, evaluate, write the evaluation directory and return it.

    Refuses before any read when the configuration's evaluation exists (the test window is scored once).
    """
    if evaluation_directory(config).exists():
        raise EvaluationError(f"{evaluation_directory(config)} exists: this configuration's test window is already "
                              "scored. Change the configuration, or remove the directory deliberately.")
    return write_evaluation(config, evaluate_dataset(config, build_halftime_dataset(config, sources), strengths))
