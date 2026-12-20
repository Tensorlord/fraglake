"""The jobs' use of the artifact store and the model registry (``cs_platform_common.artifact_store``).

Kinds written (spec "Artifact store and registry"); every version's facts hold ``config_hash``, ``state_hash``,
``as_of`` and ``git_commit``:

| Kind | Files | Inputs |
|---|---|---|
| ``input-snapshot`` | the source frames of the cut and the fixtures (Parquet) | - |
| ``rating-history`` | ``team_rating_history``, ``team_map_offset_history`` (publication columns, whole history) | snapshot, previous rating history |
| ``feature-set`` | the match and map design rows of the run | snapshot |
| ``prediction-set`` | ``match_winner_predictions``, ``map_winner_predictions`` (publication columns, whole history + fixtures) | feature set, rating history, models used, previous prediction set |
| ``model`` | ``model.json`` (``MatchWinnerModel.to_dict``); facts ``fit_cut`` | snapshot |
| ``gate-report`` | ``gate_report.json``; facts ``passed`` (and ``metrics`` for a candidate model) | what it judged |

Files are written byte-for-byte reproducibly (sorted rows, fixed Parquet settings), so a rerun on the same inputs
gives the same content ids.

The daily history is carried from run to run: a daily run continues the latest stored ``prediction-set`` of an
earlier as-of day with the same ``state_hash`` (``latest_state``), so a backfill is the daily run day after day.
Retention never deletes the states a next run continues (``resumable_states``), however old they are.

Models for predictions: history rows of day d use the registered model with the latest fit cut on or before both the
first day of d's month and the fit cut of ``model@production`` (``model_for_month``; equal fit cuts: the production
model, else the highest release). So history only uses models fitted before their month, and never a model newer than
the production one: a rollback (promoting an earlier model again) covers history. Fixtures of the as-of day use
``model@production`` when it was fitted on or before that day, else the same month rule (a backtest as of a past day
never uses a model fitted after it).
"""
from __future__ import annotations

import json
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from cs_platform_common.artifact_store import (ArtifactStore, InputRef, RegistryEntry, VersionManifest,
                                               read_registry)

from .model import MatchWinnerModel

INPUT_SNAPSHOT = "input-snapshot"
RATING_HISTORY = "rating-history"
FEATURE_SET = "feature-set"
PREDICTION_SET = "prediction-set"
MODEL = "model"
GATE_REPORT = "gate-report"

MODEL_FILE = "model.json"
GATE_REPORT_FILE = "gate_report.json"
PRODUCTION_ALIAS = "production"
PARQUET_COMPRESSION = "zstd"
GIT_TIMEOUT_SECONDS = 30


def json_bytes(document: Any) -> bytes:
    return (json.dumps(document, sort_keys=True, indent=1, allow_nan=False, ensure_ascii=False) + "\n").encode()


@dataclass(frozen=True)
class VersionWriter:
    """Writes versions of one run into the store (files staged in ``workdir``)."""

    store: ArtifactStore
    config_hash: str
    state_hash: str
    git_commit: str
    now: datetime
    workdir: Path

    def put(self, kind: str, name: str, files: Mapping[str, pa.Table | bytes], *, as_of: date,
            inputs: Sequence[VersionManifest | InputRef] = (), facts: Mapping[str, Any] | None = None
            ) -> VersionManifest:
        directory = self.workdir / kind / as_of.isoformat()
        directory.mkdir(parents=True, exist_ok=True)
        local = {}
        for path, content in files.items():
            target = directory / path
            if isinstance(content, pa.Table):
                pq.write_table(content.replace_schema_metadata(None), target, compression=PARQUET_COMPRESSION)
            else:
                target.write_bytes(content)
            local[path] = target
        refs = [ref.as_input() if isinstance(ref, VersionManifest) else ref for ref in inputs]
        all_facts = {"config_hash": self.config_hash, "state_hash": self.state_hash, "as_of": as_of.isoformat(),
                     "git_commit": self.git_commit, **dict(facts or {})}
        return self.store.put_version(kind=kind, name=name, files=local, inputs=refs, facts=all_facts,
                                      created_at=self.now).manifest


def read_tables(store: ArtifactStore, manifest: VersionManifest, workdir: Path) -> dict[str, pa.Table]:
    """Every Parquet file of a version, pulled (sha256 verified) and read, by its path."""
    directory = workdir / "pulled" / manifest.content_id
    store.pull(manifest.content_id, directory, expected_digest=manifest.digest)
    return {entry.path: pq.read_table(directory / entry.path) for entry in manifest.files
            if entry.path.endswith(".parquet")}


def read_json(store: ArtifactStore, manifest: VersionManifest, path: str, workdir: Path) -> Any:
    directory = workdir / "pulled" / manifest.content_id
    store.pull(manifest.content_id, directory, expected_digest=manifest.digest)
    return json.loads((directory / path).read_text(encoding="utf-8"))


def latest_state(store: ArtifactStore, *, before: date, state_hash: str) -> VersionManifest | None:
    """The stored prediction set of the latest as-of day before ``before`` with this ``state_hash``."""
    candidates = [m for m in store.versions([PREDICTION_SET])
                  if m.facts.get("state_hash") == state_hash and m.facts["as_of"] < before.isoformat()]
    return max(candidates, key=lambda m: (m.facts["as_of"], m.created_at, m.content_id), default=None)


def input_of(store: ArtifactStore, manifest: VersionManifest, kind: str) -> VersionManifest:
    refs = [ref for ref in manifest.inputs if ref.kind == kind]
    if len(refs) != 1:
        raise ValueError(f"{manifest.content_id} does not list exactly one {kind} input")
    return store.require_version(refs[0].content_id)


def resumable_states(store: ArtifactStore) -> set[str]:
    """Content ids a next ``daily`` reads to continue the history: per ``state_hash`` the state of the latest as-of
    day and the one a rerun of that day continues, each with its rating history."""
    keep: set[str] = set()
    for state_hash in {m.facts.get("state_hash") for m in store.versions([PREDICTION_SET])}:
        latest = latest_state(store, before=date.max, state_hash=state_hash)
        earlier = latest_state(store, before=date.fromisoformat(latest.facts["as_of"]), state_hash=state_hash)
        for state in filter(None, (latest, earlier)):
            keep |= {state.content_id, input_of(store, state, RATING_HISTORY).content_id}
    return keep


# --------------------------------------------------------------------------- registry


@dataclass(frozen=True)
class RegisteredModel:
    entry: RegistryEntry
    fit_cut: date
    promoted_at: datetime
    manifest: VersionManifest


def promotion_time(path: Path) -> datetime:
    """Commit time of the last commit that touched the registry file; its modification time when uncommitted."""
    try:
        done = subprocess.run(["git", "log", "-1", "--format=%cI", "--", path.name], cwd=path.parent,
                              capture_output=True, text=True, timeout=GIT_TIMEOUT_SECONDS)
        stamp = done.stdout.strip() if done.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        stamp = ""
    if stamp:
        return datetime.fromisoformat(stamp).astimezone(timezone.utc)
    return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)


def registered_models(store: ArtifactStore, directory: Path) -> list[RegisteredModel]:
    """Every promoted model of the registry with its fit cut (from the stored model's facts)."""
    models = []
    for content_id, entry in sorted(read_registry(directory).items()):
        manifest = store.require_version(content_id)
        if manifest.digest != entry.digest:
            raise ValueError(f"the registry holds {content_id} with digest {entry.digest}, the store "
                             f"{manifest.digest}")
        models.append(RegisteredModel(entry, date.fromisoformat(manifest.facts["fit_cut"]),
                                      promotion_time(Path(directory) / f"{content_id}.json"), manifest))
    return models


def _release(entry: RegistryEntry) -> tuple[int, ...]:
    return tuple(int(part) for part in entry.release.split("."))


def production_model(models: Sequence[RegisteredModel]) -> RegisteredModel | None:
    return next((m for m in models if PRODUCTION_ALIAS in m.entry.aliases), None)


def model_for_month(models: Sequence[RegisteredModel], day: date) -> RegisteredModel | None:
    """The model of the history rows of ``day``: fitted on or before the month start and not newer than production."""
    month_start = day.replace(day=1)
    production = production_model(models)
    latest_cut = month_start if production is None else min(month_start, production.fit_cut)
    eligible = [m for m in models if m.fit_cut <= latest_cut]
    return max(eligible, key=lambda m: (m.fit_cut, m is production, _release(m.entry)), default=None)


def model_for_fixtures(models: Sequence[RegisteredModel], as_of: date) -> RegisteredModel | None:
    production = production_model(models)
    if production is not None and production.fit_cut <= as_of:
        return production
    return model_for_month(models, as_of)


class ModelLoader:
    """Pulls registered models (every file checked against the registry's digest) and keeps them for the run."""

    def __init__(self, store: ArtifactStore, workdir: Path) -> None:
        self._store = store
        self._workdir = workdir
        self._loaded: dict[str, MatchWinnerModel] = {}

    def load(self, model: RegisteredModel) -> MatchWinnerModel:
        content_id = model.entry.content_id
        if content_id not in self._loaded:
            directory = self._workdir / "models" / content_id
            self._store.pull(content_id, directory, expected_digest=model.entry.digest)
            document = json.loads((directory / MODEL_FILE).read_text(encoding="utf-8"))
            self._loaded[content_id] = MatchWinnerModel.from_dict(document)
        return self._loaded[content_id]
