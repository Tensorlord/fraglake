"""The jobs of the match winner model: ``daily``, ``backfill``, ``fit-monthly``, ``promote``, ``parity``, ``gc``.

Each job takes a ``JobContext``: the validated configuration and the services it reads and writes (data source,
duel strengths, artifact store, registry directory, publisher, Rill refresh, clock, git commit). ``runtime``
builds the production context; tests build one from fakes. A job raises ``GateFailure`` when a fail-closed gate
fails (exit 3, nothing published) and ``JobError`` when it cannot run (exit 1).

daily (as of D)
  1. Reads the sources of cut D (data before D) and the fixtures of D and later; stores the ``input-snapshot``.
  2. Continues the latest stored history (``versions.latest_state``): history rows are recomputed for every day
     from that state's as-of day to D - 1 (only D - 1 when the previous day ran), each match predicted as of its
     own day with the model of its month; fixtures of D are predicted as of D with ``model@production``.
  3. Gates: staleness (withholds the fixtures only), row-count drop, missing share, sanity. A fail-closed gate
     stores the gate report and raises ``GateFailure``: nothing else is stored or published.
  4. Stores ``rating-history``, ``feature-set``, ``prediction-set`` and the gate report, publishes the six tables
     from exactly the stored content, then asks Rill to refresh (a failure is a warning).

backfill (D1..D2): the daily computation for each day in order (each stored, so day k + 1 continues day k), one
publication after the last day.

fit-monthly (as of D): fits the candidate on matches before the first day of D's month and stores it; evaluates
the candidate itself and the production model (``model@production`` of the registry) on the same rows of the last
full month (the evaluation month; the candidate has trained on it, as the user decided on 2026-12-10); the not-worse
gate compares them. Stores the gate report (inputs: the candidate) that ``promote`` requires.

gc: store retention. Besides the models and their lineage it keeps the states a next ``daily`` continues
(``versions.resumable_states``), so a run after a long pause does not restart the published history.
"""
from __future__ import annotations

import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, TextIO

import numpy as np
import pandas as pd
import pyarrow as pa

from cs_platform_common.artifact_store import ArtifactStore, ArtifactStoreError, collect, promote
from prematch_features.map_features import StrengthSource
from prematch_features.map_results import map_results
from prematch_features.sources import SourceFrames, fixtures_from_matches

from . import gates as g
from .config import MatchWinnerConfig
from .design import Design, DesignSettings, build_design, training_rows
from .model import MODEL as MODEL_PREDICTOR
from .model import fit_model
from .publication import (MAP_WINNER_PREDICTIONS, MATCH_WINNER_PREDICTIONS, TEAM_MAP_OFFSET_HISTORY,
                          TEAM_RATING_HISTORY, ModelVersion, PublicationContent, PublicationRecord,
                          PublicationResult)
from .references import ELO, RANK
from .scoring import evaluate_models, log_loss, score
from .tables import carry_forward, prediction_tables, rating_tables
from .versions import (FEATURE_SET, GATE_REPORT, GATE_REPORT_FILE, INPUT_SNAPSHOT, MODEL, MODEL_FILE,
                       PREDICTION_SET, PRODUCTION_ALIAS, RATING_HISTORY, ModelLoader, RegisteredModel,
                       VersionWriter, input_of, json_bytes, latest_state, model_for_fixtures, model_for_month,
                       production_model, read_tables, registered_models, resumable_states)

RATING_FILES = {TEAM_RATING_HISTORY.name: "team_rating_history.parquet",
                TEAM_MAP_OFFSET_HISTORY.name: "team_map_offset_history.parquet"}
PREDICTION_FILES = {MATCH_WINNER_PREDICTIONS.name: "match_winner_predictions.parquet",
                    MAP_WINNER_PREDICTIONS.name: "map_winner_predictions.parquet"}
SNAPSHOT_FRAMES = ("matches", "vetoes", "rankings", "player_maps", "identities", "rosters", "map_outcomes")


class JobError(RuntimeError):
    """The job cannot run (inputs, store, registry or publication); exit 1."""


class GateFailure(RuntimeError):
    """A fail-closed gate failed; the report is stored and nothing is published (exit 3)."""

    def __init__(self, report: g.GateReport, gate_report_id: str | None) -> None:
        super().__init__(f"gate(s) failed: {', '.join(report.failed())}")
        self.report = report
        self.gate_report_id = gate_report_id


class DataSource(Protocol):
    def frames(self, cut: date) -> SourceFrames: ...

    def fixtures(self, as_of: date) -> pd.DataFrame:
        """``sources.FIXTURE_COLUMNS`` of the matches starting on ``as_of`` or later known on ``as_of``."""
        ...

    def team_names(self) -> pd.DataFrame: ...


class StrengthProvider(Protocol):
    def for_day(self, day: date) -> StrengthSource:
        """Duel strengths usable as of ``day`` and every earlier day."""
        ...

    def table(self, day: date) -> pd.DataFrame:
        """``as_of``, ``steam_id``, ``strength`` rows of the strengths of ``for_day(day)`` (data parity)."""
        ...


@dataclass
class JobContext:
    config: MatchWinnerConfig
    data: DataSource
    strengths: StrengthProvider
    store: ArtifactStore
    registry_directory: Path
    publish: Callable[[PublicationContent], PublicationResult]
    refresh_rill: Callable[[], str | None]  # None when refreshed, else a warning
    now: Callable[[], datetime]
    git_commit: str
    out: TextIO
    frozen_slice: Callable[[], tuple[DataSource, StrengthProvider]] | None = None
    workdir: Path | None = field(default=None)

    def say(self, text: str) -> None:
        print(text, file=self.out, flush=True)


@contextmanager
def _workdir(ctx: JobContext) -> Iterator[Path]:
    if ctx.workdir is not None:
        ctx.workdir.mkdir(parents=True, exist_ok=True)
        yield Path(tempfile.mkdtemp(dir=ctx.workdir))
        return
    with tempfile.TemporaryDirectory(prefix="match-winner-") as directory:
        yield Path(directory)


def _writer(ctx: JobContext, workdir: Path) -> VersionWriter:
    return VersionWriter(ctx.store, ctx.config.config_hash, ctx.config.state_hash, ctx.git_commit, ctx.now(),
                         workdir)


def _settings(config: MatchWinnerConfig, rank_snapshot: str | None = None,
              min_n_eff: float | None = None) -> DesignSettings:
    sufficiency = config.sufficiency if min_n_eff is None else replace(config.sufficiency, min_n_eff=min_n_eff)
    return DesignSettings(config.rating_settings(rank_snapshot), config.elo_settings(rank_snapshot),
                          config.feature_settings(rank_snapshot), sufficiency)


def _frame_table(frame: pd.DataFrame) -> pa.Table:
    frame = frame.copy()
    for column in frame.columns:
        if frame[column].dtype == object and frame[column].map(lambda v: isinstance(v, tuple)).any():
            frame[column] = frame[column].map(lambda v: list(v) if isinstance(v, tuple) else v)
    return pa.Table.from_pandas(frame.reset_index(drop=True), preserve_index=False)


def _counts(frames: SourceFrames) -> dict[str, int]:
    return {"matches": len(frames.matches), "maps": int(frames.matches.maps.map(len).sum()),
            "vetoes": len(frames.vetoes)}


def _data_day(frames: SourceFrames) -> date | None:
    return None if frames.matches.empty else frames.matches.day.max().date()


def _store_snapshot(writer: VersionWriter, frames: SourceFrames, fixtures: pd.DataFrame, names: pd.DataFrame,
                    as_of: date):
    files = {f"{name}.parquet": _frame_table(getattr(frames, name)) for name in SNAPSHOT_FRAMES}
    files["fixtures.parquet"] = _frame_table(fixtures)
    files["team_names.parquet"] = _frame_table(names)
    data_day = _data_day(frames)
    return writer.put(INPUT_SNAPSHOT, f"inputs before {frames.cut.isoformat()}", files, as_of=as_of,
                      facts={"cut": frames.cut.isoformat(), "input_rows": _counts(frames),
                             "data_day": None if data_day is None else data_day.isoformat()})


def _days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def _history_fixtures(matches: pd.DataFrame, first: date, last: date) -> pd.DataFrame:
    """Played matches of days ``first``..``last`` as fixtures, each as of its own day."""
    fixtures = fixtures_from_matches(matches, first_day=first)
    fixtures = fixtures[fixtures.day <= pd.Timestamp(last)].reset_index(drop=True)
    return fixtures.assign(as_of=fixtures.day, played=True)


def _scored_by_month(design: Design, as_of_model: dict[date, RegisteredModel | None], loader: ModelLoader
                     ) -> tuple[pd.DataFrame, pd.DataFrame, set[str]]:
    """Score each as-of day's fixtures with its model; days without a model give no rows."""
    match_parts, map_parts, used = [], [], set()
    for day, chosen in sorted(as_of_model.items()):
        if chosen is None:
            continue
        stamp = pd.Timestamp(day)
        match = design.match[design.match.as_of == stamp]
        maps = design.map[design.map.as_of == stamp]
        if match.empty:
            continue
        rows = score(loader.load(chosen), chosen.entry.content_id, match, maps)
        match_parts.append(rows[0])
        map_parts.append(rows[1])
        used.add(chosen.entry.content_id)
    match_rows = pd.concat(match_parts, ignore_index=True) if match_parts else None
    map_rows = pd.concat(map_parts, ignore_index=True) if map_parts else None
    return match_rows, map_rows, used


def _empty_rows(maps: bool) -> pd.DataFrame:
    columns = ["as_of", "hltv_match_id", *(["map_name"] if maps else []), "predictor", "model_content_id", "status",
               "reason", "p_team1_win", "p_team2_win", *([] if maps else ["series_fallback_b4"])]
    frame = pd.DataFrame({c: pd.Series([], dtype=object) for c in columns})
    frame["as_of"] = frame.as_of.astype("datetime64[ns]")
    for c in ("p_team1_win", "p_team2_win"):
        frame[c] = frame[c].astype(float)
    return frame


def _model_versions(models: list[RegisteredModel]) -> tuple[ModelVersion, ...]:
    return tuple(ModelVersion(m.entry.content_id, m.entry.release, m.fit_cut, m.entry.metrics.to_document(),
                              m.promoted_at, tuple(m.entry.aliases)) for m in models)


@dataclass(frozen=True)
class DayResult:
    as_of: date
    report: g.GateReport
    content: PublicationContent
    prediction_set: str
    gate_report: str


def compute_day(ctx: JobContext, as_of: date, workdir: Path) -> DayResult:
    """One daily computation (steps 1-4 of the module docstring without the publication)."""
    config = ctx.config
    writer = _writer(ctx, workdir)
    frames = ctx.data.frames(as_of)
    fixtures = ctx.data.fixtures(as_of)
    names = ctx.data.team_names()
    snapshot = _store_snapshot(writer, frames, fixtures, names, as_of)
    data_day = _data_day(frames)
    if data_day is None:
        raise JobError(f"no played match before {as_of}")

    previous = latest_state(ctx.store, before=as_of, state_hash=config.state_hash)
    first_history = date.fromisoformat(previous.facts["as_of"]) if previous else as_of - timedelta(days=1)
    staleness = g.staleness(data_day, as_of, config.gates.max_data_age_days)
    history = _history_fixtures(frames.matches, first_history, as_of - timedelta(days=1))
    current = fixtures.assign(as_of=pd.Timestamp(as_of), played=False) if staleness.passed else \
        fixtures.iloc[0:0].assign(as_of=pd.Timestamp(as_of), played=False)
    current = current[~current.hltv_match_id.isin(history.hltv_match_id)]
    all_fixtures = pd.concat([history, current], ignore_index=True)
    rating_days = _days(first_history, as_of)

    design = build_design(frames, all_fixtures, ctx.strengths.for_day(as_of), _settings(config),
                          rating_days=rating_days)
    models = registered_models(ctx.store, ctx.registry_directory)
    loader = ModelLoader(ctx.store, workdir)
    chosen = {day: model_for_month(models, day) for day in _days(first_history, as_of - timedelta(days=1))}
    fixture_model = model_for_fixtures(models, as_of)
    chosen[as_of] = fixture_model
    match_rows, map_rows, used = _scored_by_month(design, chosen, loader)
    match_rows = _empty_rows(False) if match_rows is None else match_rows
    map_rows = _empty_rows(True) if map_rows is None else map_rows

    new_match, new_map = prediction_tables(match_rows, map_rows, design.match, design.map, names)
    new_rating, new_offset = rating_tables(design.ratings, config.rating.offset_maps, config.rating_hash)
    prev_tables: dict[str, pa.Table] = {}
    prev_rating = None
    if previous is not None:
        prev_tables.update(read_tables(ctx.store, previous, workdir))
        prev_rating = input_of(ctx.store, previous, RATING_HISTORY)
        prev_tables.update(read_tables(ctx.store, prev_rating, workdir))
    tables = {
        TEAM_RATING_HISTORY.name: carry_forward(prev_tables.get(RATING_FILES[TEAM_RATING_HISTORY.name]), new_rating,
                                                TEAM_RATING_HISTORY, first_history),
        TEAM_MAP_OFFSET_HISTORY.name: carry_forward(prev_tables.get(RATING_FILES[TEAM_MAP_OFFSET_HISTORY.name]),
                                                    new_offset, TEAM_MAP_OFFSET_HISTORY, first_history),
        MATCH_WINNER_PREDICTIONS.name: carry_forward(
            prev_tables.get(PREDICTION_FILES[MATCH_WINNER_PREDICTIONS.name]), new_match, MATCH_WINNER_PREDICTIONS,
            first_history),
        MAP_WINNER_PREDICTIONS.name: carry_forward(
            prev_tables.get(PREDICTION_FILES[MAP_WINNER_PREDICTIONS.name]), new_map, MAP_WINNER_PREDICTIONS,
            first_history)}

    today = design.match[design.match.as_of == pd.Timestamp(as_of)]
    report = g.GateReport((
        staleness,
        g.row_count_drop(_counts(frames), previous.facts.get("input_rows") if previous else None,
                         config.gates.max_row_drop_share),
        g.missing_share(today, config.gates.max_unknown_team_share, config.gates.max_missing_strength_share),
        g.sanity(match_rows.rename(columns={"as_of": "as_of_day"}), map_rows.rename(columns={"as_of": "as_of_day"}))))
    fail_closed = tuple(gate for gate in report.gates if gate.name != g.STALENESS)
    if not all(gate.passed for gate in fail_closed):
        stored = writer.put(GATE_REPORT, f"daily gates {as_of.isoformat()}",
                            {GATE_REPORT_FILE: json_bytes(report.to_document())}, as_of=as_of, inputs=[snapshot],
                            facts={"command": "daily", "passed": False, "failed": list(report.failed())})
        raise GateFailure(report, stored.content_id)

    rating = writer.put(RATING_HISTORY, f"team ratings to {as_of.isoformat()}",
                        {RATING_FILES[k]: tables[k] for k in RATING_FILES}, as_of=as_of,
                        inputs=[snapshot, *([prev_rating] if prev_rating else [])],
                        facts={"rating_hash": config.rating_hash, "first_recomputed_day": first_history.isoformat()})
    features = writer.put(FEATURE_SET, f"design rows as of {first_history.isoformat()}..{as_of.isoformat()}",
                          {"match_features.parquet": _frame_table(design.match),
                           "map_features.parquet": _frame_table(design.map)}, as_of=as_of, inputs=[snapshot])
    model_inputs = [m.manifest for m in models if m.entry.content_id in used]
    predictions = writer.put(
        PREDICTION_SET, f"predictions as of {as_of.isoformat()}", {PREDICTION_FILES[k]: tables[k]
                                                                   for k in PREDICTION_FILES},
        as_of=as_of, inputs=[features, rating, *model_inputs, *([previous] if previous else [])],
        facts={"input_rows": _counts(frames), "data_day": data_day.isoformat(),
               "first_recomputed_day": first_history.isoformat(), "fixtures_withheld": not staleness.passed,
               "fixture_model": None if fixture_model is None else fixture_model.entry.content_id})
    gate_report = writer.put(GATE_REPORT, f"daily gates {as_of.isoformat()}",
                             {GATE_REPORT_FILE: json_bytes(report.to_document())}, as_of=as_of,
                             inputs=[predictions, snapshot],
                             facts={"command": "daily", "passed": True, "failed": list(report.failed())})
    record = PublicationRecord(
        data_day=data_day, as_of_day=as_of,
        model_release=None if fixture_model is None else fixture_model.entry.release,
        model_content_id=None if fixture_model is None else fixture_model.entry.content_id,
        gate_results={**report.to_document(), "prediction_set": predictions.content_id,
                      "gate_report": gate_report.content_id})
    content = PublicationContent(tables[TEAM_RATING_HISTORY.name], tables[TEAM_MAP_OFFSET_HISTORY.name],
                                 tables[MATCH_WINNER_PREDICTIONS.name], tables[MAP_WINNER_PREDICTIONS.name],
                                 _model_versions(models), record)
    return DayResult(as_of, report, content, predictions.content_id, gate_report.content_id)


def _publish(ctx: JobContext, result: DayResult) -> PublicationResult:
    try:
        published = ctx.publish(result.content)
    except Exception as exc:  # the publication module raises PublicationError; anything else is a failure too
        raise JobError(f"publication failed; the previous publication stays: {exc}") from exc
    ctx.say(f"published as_of={result.as_of} rows={dict(published.row_counts)}")
    warning = ctx.refresh_rill()
    if warning:
        ctx.say(f"WARNING: Rill refresh failed: {warning}")
    return published


def _say_day(ctx: JobContext, result: DayResult) -> None:
    ctx.say(f"as_of={result.as_of} prediction_set={result.prediction_set} gate_report={result.gate_report}")
    staleness = result.report.get(g.STALENESS)
    if staleness is not None and not staleness.passed:
        ctx.say(f"WARNING: data is stale (data day {staleness.detail['data_day']}): fixture predictions withheld; "
                "ratings and history published")


def run_daily(ctx: JobContext, as_of: date) -> DayResult:
    with _workdir(ctx) as workdir:
        result = compute_day(ctx, as_of, workdir)
        _say_day(ctx, result)
        _publish(ctx, result)
        return result


def run_backfill(ctx: JobContext, first: date, last: date) -> DayResult:
    if last < first:
        raise JobError(f"--to {last} is before --from {first}")
    result = None
    with _workdir(ctx) as workdir:
        for day in _days(first, last):
            result = compute_day(ctx, day, workdir / day.isoformat())
            _say_day(ctx, result)
        assert result is not None
        _publish(ctx, result)
        return result


# --------------------------------------------------------------------------- monthly fit


def _month_start(day: date) -> date:
    return day.replace(day=1)


def history_design(frames: SourceFrames, strengths: StrengthSource, settings: DesignSettings, first: date,
                   last: date) -> Design:
    """Every played match of days ``first``..``last`` predicted as of its own day."""
    return build_design(frames, _history_fixtures(frames.matches, first, last), strengths, settings)


def _window(design: Design, first: date, last: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    lo, hi = pd.Timestamp(first), pd.Timestamp(last)
    return (design.match[(design.match.as_of >= lo) & (design.match.as_of <= hi)],
            design.map[(design.map.as_of >= lo) & (design.map.as_of <= hi)])


def _finite(value: float) -> float | None:
    return float(value) if np.isfinite(value) else None


@dataclass(frozen=True)
class MonthlyResult:
    model_id: str
    gate_report_id: str
    report: g.GateReport


def run_fit_monthly(ctx: JobContext, as_of: date) -> MonthlyResult:
    config = ctx.config
    cut = _month_start(as_of)
    evaluation_start = _month_start(cut - timedelta(days=1))
    with _workdir(ctx) as workdir:
        writer = _writer(ctx, workdir)
        frames = ctx.data.frames(cut)
        no_fixtures = fixtures_from_matches(frames.matches.iloc[0:0], first_day=cut)
        snapshot = _store_snapshot(writer, frames, no_fixtures, ctx.data.team_names(), as_of)
        design = history_design(frames, ctx.strengths.for_day(cut - timedelta(days=1)), _settings(config),
                                config.model.train_start, cut - timedelta(days=1))
        try:
            candidate = fit_model(*training_rows(design), cut, config.model)
        except ValueError as exc:
            raise JobError(f"model fit failed: {exc}") from exc
        match_eval, map_eval = _window(design, evaluation_start, cut - timedelta(days=1))
        models = registered_models(ctx.store, ctx.registry_directory)
        production = production_model(models)
        compared = {"candidate": candidate}
        if production is not None:
            compared["production"] = ModelLoader(ctx.store, workdir).load(production)
        evaluated = evaluate_models(compared, match_eval, map_eval)  # the same rows for both models
        scores = evaluated["candidate"]
        production_scores = evaluated.get("production")
        gate = g.not_worse({level: scores[level][MODEL_PREDICTOR] for level in ("series", "map")},
                           None if production_scores is None else
                           {level: production_scores[level][MODEL_PREDICTOR] for level in ("series", "map")},
                           config.gates.not_worse_tolerance)
        report = g.GateReport((gate,))
        model = writer.put(MODEL, f"match winner model fitted before {cut.isoformat()}",
                           {MODEL_FILE: json_bytes(candidate.to_dict())}, as_of=as_of, inputs=[snapshot],
                           facts={"fit_cut": cut.isoformat(), "train_start": config.model.train_start.isoformat(),
                                  "training": candidate.training})
        series = scores["series"]
        references = {RANK: _finite(series[RANK]), ELO: _finite(series[ELO])}
        if production_scores is not None:
            references["production"] = _finite(production_scores["series"][MODEL_PREDICTOR])
        metrics = None
        if _finite(series[MODEL_PREDICTOR]) is not None and all(v is not None for v in references.values()):
            metrics = {"evaluation_month": evaluation_start.strftime("%Y-%m"),
                       "log_loss": float(series[MODEL_PREDICTOR]), "references": references}
        passed = report.passed and metrics is not None
        document = {**report.to_document(), "evaluation": {
            "month": evaluation_start.strftime("%Y-%m"), "candidate_model": model.content_id,
            "candidate": _jsonable(scores), "production": _jsonable(production_scores),
            "production_model": None if production is None else production.entry.content_id}}
        stored = writer.put(GATE_REPORT, f"monthly gate of {model.content_id}",
                            {GATE_REPORT_FILE: json_bytes(document)}, as_of=as_of, inputs=[model, snapshot],
                            facts={"command": "fit-monthly", "passed": passed,
                                   **({"metrics": metrics} if metrics is not None else {})})
        ctx.say(f"candidate={model.content_id} fit_cut={cut} gate_report={stored.content_id} passed={passed}")
        ctx.say(f"evaluation {evaluation_start:%Y-%m}: candidate {_jsonable(scores)}; "
                f"production {_jsonable(production_scores)}")
        result = MonthlyResult(model.content_id, stored.content_id, report)
        if not passed:
            raise GateFailure(report if not report.passed else g.GateReport(
                (g.GateResult(g.NOT_WORSE, False, {"reason": "no scored rows in the evaluation month"}),)),
                stored.content_id)
        return result


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, float):
        return _finite(value)
    return value


GATE_REFUSALS = frozenset({"gate_report_missing", "gate_report_failed", "gate_report_invalid"})


def run_promote(ctx: JobContext, model_id: str, release: str) -> None:
    try:
        result = promote(ctx.store, ctx.registry_directory, model_id, release=release, aliases=[PRODUCTION_ALIAS])
    except ArtifactStoreError as exc:
        if exc.name in GATE_REFUSALS:
            raise GateFailure(g.GateReport((g.GateResult(g.NOT_WORSE, False, {"refusal": exc.name}),)), None) from exc
        raise JobError(f"promotion refused: {exc}") from exc
    ctx.say(f"promoted {result.content_id} as release {result.release} aliases {list(result.aliases)} "
            f"(previous latest {result.previous_release}); commit: "
            + ", ".join(str(path) for path in result.files_changed))


def run_gc(ctx: JobContext, apply: bool) -> None:
    report = collect(ctx.store, ctx.registry_directory, now=ctx.now(),
                     retention_days=ctx.config.store.retention_daily_days, apply=apply,
                     keep=resumable_states(ctx.store))
    ctx.say(f"{'deleted' if report.applied else 'would delete'} {len(report.plan.versions)} versions and "
            f"{len(report.plan.objects)} objects")
    for problem in report.problems:
        ctx.say(f"problem: {problem}")


# --------------------------------------------------------------------------- parity


REFERENCE_PREDICTIONS = "predictions"  # layout of the T1 reference directory
REFERENCE_COLUMNS = {"map": {MODEL_PREDICTOR: "A2_nopick", RANK: "R_rank", ELO: "R_elo"},
                     "series": {MODEL_PREDICTOR: "B5u_RE", RANK: "R_rank_clean", ELO: "R_elo_clean"}}
REFERENCE_KEYS = {"map": ["hltv_match_id", "map_name"], "series": ["hltv_match_id"]}
PARITY_SAMPLE_KEYS = 20


def _compare_predictions(production: pd.DataFrame, reference: pd.DataFrame, keys: list[str], mine: str,
                         theirs: str) -> dict[str, Any]:
    left = production[[*keys, mine]].rename(columns={mine: "p"}).dropna(subset=["p"])
    right = reference[[*keys, theirs, "y"]].rename(columns={theirs: "q"})
    joined = left.merge(right, on=keys, how="outer", indicator=True)
    both = joined[joined._merge == "both"]
    diff = (both.p - both.q).abs()
    labelled = both[both.y.notna()]
    return {"rows": int(len(both)), "only_production": int((joined._merge == "left_only").sum()),
            "only_reference": int((joined._merge == "right_only").sum()),
            "max_abs_prob_diff": float(diff.max()) if len(diff) else float("nan"),
            "log_loss": log_loss(labelled.y, labelled.p), "log_loss_reference": log_loss(labelled.y, labelled.q),
            "log_loss_diff": log_loss(labelled.y, labelled.p) - log_loss(labelled.y, labelled.q)}


def code_parity(config: MatchWinnerConfig, frames: SourceFrames, strengths: StrengthSource) -> g.GateResult:
    parity = config.parity
    settings = _settings(config, parity.rank_snapshot, parity.min_n_eff)
    last = max(window.end for window in parity.windows.values())
    design = history_design(frames, strengths, settings, config.model.train_start, last)
    reference_root = config.path(parity.reference_directory) / REFERENCE_PREDICTIONS
    comparisons = {}
    for name, window in parity.windows.items():
        model = fit_model(*training_rows(design), window.start, config.model)
        match, maps = _window(design, window.start, window.end)
        match_rows, map_rows = score(model, None, match, maps)
        for level, rows, design_rows, keys in (
                ("series", match_rows, match, ["as_of", "hltv_match_id"]),
                ("map", map_rows, maps, ["as_of", "hltv_match_id", "map_name"])):
            wide = rows.pivot_table(index=keys, columns="predictor", values="p_team1_win", aggfunc="first",
                                    dropna=False).reset_index()
            known = design_rows[design_rows.team1_won.notna()][keys]
            wide = known.merge(wide, on=keys, how="inner")
            reference = pd.read_parquet(reference_root / f"{name}_{level}.parquet")
            for predictor, column in REFERENCE_COLUMNS[level].items():
                comparisons[f"{name}:{level}:{predictor}"] = _compare_predictions(
                    wide, reference, REFERENCE_KEYS[level], predictor, column)
    return g.code_parity(comparisons, parity.max_abs_prob_diff, parity.max_log_loss_diff)


def _compare_frames(production: pd.DataFrame, reference: pd.DataFrame, keys: list[str],
                    values: list[str]) -> dict[str, Any]:
    left = production[[*keys, *values]].drop_duplicates(keys)
    right = reference[[*keys, *values]].drop_duplicates(keys)
    joined = left.merge(right, on=keys, how="outer", indicator=True, suffixes=("_production", "_reference"))
    only_left = joined[joined._merge == "left_only"][keys]
    only_right = joined[joined._merge == "right_only"][keys]
    both = joined[joined._merge == "both"]
    differing = {}
    for column in values:
        a, b = both[f"{column}_production"], both[f"{column}_reference"]
        if pd.api.types.is_float_dtype(a) or pd.api.types.is_float_dtype(b):
            a, b = a.astype(float), b.astype(float)
            delta = (a - b).abs()
            bad = (delta > 1e-9) | (a.isna() != b.isna())
            differing[column] = {"rows": int(bad.sum()), "max_abs_diff": _finite(float(delta.max()))
                                 if len(delta) else None}
        else:
            bad = ~((a.astype(str) == b.astype(str)) | (a.isna() & b.isna()))
            differing[column] = {"rows": int(bad.sum())}

    def sample(frame: pd.DataFrame) -> list:
        return [[str(v) for v in row] for row in frame.head(PARITY_SAMPLE_KEYS).itertuples(index=False)]

    return {"production_rows": int(len(left)), "reference_rows": int(len(right)),
            "only_production": int(len(only_left)), "only_reference": int(len(only_right)),
            "only_production_keys": sample(only_left), "only_reference_keys": sample(only_right),
            "differing": differing}


def data_parity(production: SourceFrames, reference: SourceFrames, production_strengths: pd.DataFrame,
                reference_strengths: pd.DataFrame) -> dict[str, Any]:
    """Counts and differing keys per table of the production extraction against the frozen research extract."""
    def vetoes(frames: SourceFrames) -> pd.DataFrame:
        return frames.vetoes.merge(frames.matches[["match_key", "hltv_match_id"]], on="match_key")

    def lineups(frames: SourceFrames) -> pd.DataFrame:
        return frames.player_maps.merge(frames.matches[["match_key", "hltv_match_id"]], on="match_key")

    def maps(frames: SourceFrames) -> pd.DataFrame:
        return map_results(frames.matches, frames.map_outcomes)

    def matches(frames: SourceFrames) -> pd.DataFrame:
        return frames.matches.assign(maps=frames.matches.maps.map("|".join))

    return {
        "matches": _compare_frames(matches(production), matches(reference), ["hltv_match_id"],
                                   ["start_time", "best_of", "team1_hltv_id", "team2_hltv_id", "winner_team_hltv_id",
                                    "team1_score", "team2_score", "maps"]),
        "maps": _compare_frames(maps(production), maps(reference), ["hltv_match_id", "map_name"],
                                ["map_won", "rounds1", "rounds2"]),
        "vetoes": _compare_frames(vetoes(production), vetoes(reference), ["hltv_match_id", "veto_sequence_number"],
                                  ["hltv_team_id", "action_type", "map_name"]),
        "rankings": _compare_frames(production.rankings, reference.rankings, ["snapshot_date", "hltv_team_id"],
                                    ["hltv_world_rank", "hltv_points"]),
        "lineups": _compare_frames(lineups(production), lineups(reference),
                                   ["hltv_match_id", "map_order", "team_hltv_id", "player_hltv_id"], []),
        "strengths": _compare_frames(production_strengths, reference_strengths, ["as_of", "steam_id"], ["strength"]),
    }


def run_parity(ctx: JobContext) -> g.GateResult:
    config = ctx.config
    if ctx.frozen_slice is None:
        raise JobError("no frozen research slice is configured for this context")
    frozen_data, frozen_strengths = ctx.frozen_slice()
    cut = config.parity.cut
    with _workdir(ctx) as workdir:
        writer = _writer(ctx, workdir)
        reference_frames = frozen_data.frames(cut)
        last_day = cut - timedelta(days=1)
        try:
            gate = code_parity(config, reference_frames, frozen_strengths.for_day(last_day))
        except (ValueError, OSError) as exc:
            raise JobError(f"code parity could not run: {exc}") from exc
        report = data_parity(ctx.data.frames(cut), reference_frames, ctx.strengths.table(last_day),
                             frozen_strengths.table(last_day))
        stored = writer.put(GATE_REPORT, f"parity at cut {cut.isoformat()}",
                            {"code_parity.json": json_bytes(_jsonable(gate.to_document())),
                             "data_parity.json": json_bytes(_jsonable(report))}, as_of=cut,
                            facts={"command": "parity", "passed": gate.passed})
        ctx.say(f"code_parity passed={gate.passed} gate_report={stored.content_id}")
        for name, comparison in gate.detail["comparisons"].items():
            ctx.say(f"  {name}: rows {comparison['rows']} only_production {comparison['only_production']} "
                    f"only_reference {comparison['only_reference']} max|dp| {comparison['max_abs_prob_diff']:.3e} "
                    f"dLL {comparison['log_loss_diff']:+.2e}")
        for table, comparison in report.items():
            ctx.say(f"  data parity {table}: production {comparison['production_rows']} reference "
                    f"{comparison['reference_rows']} only_production {comparison['only_production']} only_reference "
                    f"{comparison['only_reference']} differing "
                    f"{ {k: v['rows'] for k, v in comparison['differing'].items()} }")
        if not gate.passed:
            raise GateFailure(g.GateReport((gate,)), stored.content_id)
        return gate
