"""Strength history: the duel strength of every fitted player at every as-of date, and its reader.

A run writes ``strength_history.parquet`` beside its ranking.  The ranking lists only eligible
players on a scale re-anchored to the list; the history is the fit itself, for downstream code that
needs any player's strength as of a day:

* one row per player the fit rated and as-of date, in ``HISTORY_SCHEMA``;
* ``strength`` and ``uncertainty`` are the fit's own values, on the fit's scale of that date (the
  same scale as ``fits.parquet``'s prior parameters and the duel probability
  ``sigmoid(s_killer - s_victim + context)``), never re-anchored to a listed set;
* ``unranked_prior`` says the player's prior mean is the fitted constant ``u`` (no ranked team at
  their first match); ``unranked_strength`` is the ``u`` of the date, repeated on every row of it so
  the file is self-contained;
* ``config_hash`` and ``data_snapshot`` are columns and Parquet schema metadata.

``StrengthHistory`` reads and checks a run directory, then answers ``strengths(steam_ids, day)``:

* the values come from the latest as-of date on or before ``day``;
* a player the fit had not rated at that date gets ``u`` of that date and no uncertainty;
* before the first as-of date there is nothing (``None``): no fit existed then;
* a run of another configuration, or files that do not belong together, are rejected.

Days between as-of dates use the earlier fit: a fit at date ``D`` sees duels strictly before ``D``,
so its values are known at ``D`` and not earlier.
"""
from __future__ import annotations

import bisect
import json
import math
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
import numpy.typing as npt
import pyarrow as pa
import pyarrow.parquet as pq

from .config import ConfigurationError, load_config_from_mapping

if TYPE_CHECKING:
    from .duel_strength_fit import FitResult
    from .ranking import RankingEvidence

HISTORY_FILE = "strength_history.parquet"
MANIFEST_FILE = "manifest.json"
CONFIG_HASH_KEY = b"config_hash"
DATA_SNAPSHOT_KEY = b"data_snapshot"
EPOCH = date(1970, 1, 1)

HISTORY_SCHEMA = pa.schema([
    ("as_of", pa.date32()), ("steam_id", pa.int64()), ("strength", pa.float64()),
    ("uncertainty", pa.float64()), ("duel_count", pa.int64()), ("unranked_prior", pa.bool_()),
    ("unranked_strength", pa.float64())])
TAGGED_SCHEMA = HISTORY_SCHEMA.append(pa.field("config_hash", pa.string())).append(
    pa.field("data_snapshot", pa.string()))


class StrengthHistoryError(RuntimeError):
    """The history cannot be read, or does not belong to the requested run."""


def history_rows(result: FitResult, evidence: RankingEvidence, team_rank: npt.NDArray[np.floating],
                 as_of: int) -> pa.Table:
    """The rated players of one fit as ``HISTORY_SCHEMA`` rows, ordered by SteamID.

    ``team_rank`` is the duel table's first-match team rank per player (NaN = unranked prior).
    ``duel_count`` counts the duels before ``as_of`` the player took part in, like the ranking's.
    """
    players = len(result.strengths)
    before = evidence.duel_day < as_of
    duels = (np.bincount(evidence.duel_killer[before], minlength=players)
             + np.bincount(evidence.duel_victim[before], minlength=players))
    rated = np.flatnonzero(np.isfinite(result.strengths))
    steam = evidence.steam_id.take(pa.array(rated)).to_numpy(zero_copy_only=False)
    rated = rated[np.argsort(steam, kind="stable")]
    count = len(rated)
    return pa.table({
        "as_of": pa.array(np.full(count, as_of, dtype=np.int32), pa.int32()).cast(pa.date32()),
        "steam_id": evidence.steam_id.take(pa.array(rated)),
        "strength": pa.array(result.strengths[rated]),
        "uncertainty": pa.array(result.uncertainties[rated]),
        "duel_count": pa.array(duels[rated].astype(np.int64)),
        "unranked_prior": pa.array(np.isnan(team_rank[rated])),
        "unranked_strength": pa.array(np.full(count, result.u, dtype=np.float64)),
    }, schema=HISTORY_SCHEMA)


def tag_history(table: pa.Table, config_hash: str, data_snapshot: str) -> pa.Table:
    """Add the hash and snapshot columns and set the Parquet metadata (``TAGGED_SCHEMA``)."""
    count = table.num_rows
    tagged = table.append_column("config_hash", pa.array([config_hash] * count, pa.string()))
    tagged = tagged.append_column("data_snapshot", pa.array([data_snapshot] * count, pa.string()))
    return tagged.replace_schema_metadata({CONFIG_HASH_KEY: config_hash.encode(),
                                           DATA_SNAPSHOT_KEY: data_snapshot.encode()})


@dataclass(frozen=True)
class PlayerStrength:
    """One requested player at the as-of date used.

    ``seen`` False: the fit had not rated the player; ``strength`` is then ``u`` of the date and
    ``uncertainty``, ``duel_count`` and ``unranked_prior`` are None.
    """

    steam_id: int
    strength: float
    uncertainty: float | None
    duel_count: int | None
    unranked_prior: bool | None
    seen: bool


@dataclass(frozen=True)
class StrengthsAsOf:
    as_of: date
    unseen_strength: float
    players: tuple[PlayerStrength, ...]


@dataclass(frozen=True)
class _Snapshot:
    """The rows of one as-of date, looked up by SteamID."""

    unseen_strength: float
    rows: dict[int, tuple[float, float, int, bool]]


def _date(days: int) -> date:
    return EPOCH + timedelta(days=days)


class StrengthHistory:
    """A checked strength history of one run, read once and queried by day."""

    def __init__(self, config_hash: str, data_snapshot: str, snapshots: dict[date, _Snapshot]) -> None:
        self.config_hash = config_hash
        self.data_snapshot = data_snapshot
        self._snapshots = snapshots
        self._dates = sorted(snapshots)

    @property
    def as_of_dates(self) -> tuple[date, ...]:
        return tuple(self._dates)

    @classmethod
    def open(cls, run_directory: str | Path, config_hash: str) -> StrengthHistory:
        """Read ``run_directory`` and check that its manifest and history belong to ``config_hash``."""
        directory = Path(run_directory)
        try:
            manifest = json.loads((directory / MANIFEST_FILE).read_text(encoding="utf-8"))
            table = pq.read_table(directory / HISTORY_FILE)
        except (OSError, ValueError, pa.ArrowException) as exc:
            raise StrengthHistoryError(f"No readable strength history of {config_hash} in {directory}: {exc}") from exc
        snapshot = _check_manifest(manifest, directory, config_hash)
        _check_table(table, directory, config_hash, snapshot, manifest)
        return cls(config_hash, snapshot, _snapshots(table))

    def strengths(self, steam_ids: Sequence[int], day: date) -> StrengthsAsOf | None:
        """The strengths of ``steam_ids`` from the latest as-of date on or before ``day``.

        Returns None when ``day`` precedes the first as-of date.  Players come back in the order
        given; an unseen player carries ``u`` of the date.
        """
        position = bisect.bisect_right(self._dates, day)
        if position == 0:
            return None
        as_of = self._dates[position - 1]
        snapshot = self._snapshots[as_of]
        players = []
        for steam_id in steam_ids:
            row = snapshot.rows.get(int(steam_id))
            if row is None:
                players.append(PlayerStrength(int(steam_id), snapshot.unseen_strength, None, None, None, False))
            else:
                players.append(PlayerStrength(int(steam_id), row[0], row[1], row[2], row[3], True))
        return StrengthsAsOf(as_of, snapshot.unseen_strength, tuple(players))


def read_strengths(run_directory: str | Path, config_hash: str, steam_ids: Sequence[int],
                   day: date) -> StrengthsAsOf | None:
    """One-shot ``StrengthHistory.open(...).strengths(...)``; open the history once for many days."""
    return StrengthHistory.open(run_directory, config_hash).strengths(steam_ids, day)


def _check_manifest(manifest: object, directory: Path, config_hash: str) -> str:
    if not isinstance(manifest, dict):
        raise StrengthHistoryError(f"The manifest in {directory} is not an object.")
    try:
        recomputed = load_config_from_mapping(manifest["config"]).config_hash
    except (KeyError, ConfigurationError) as exc:
        raise StrengthHistoryError(f"The manifest in {directory} holds no valid configuration: {exc}") from exc
    if manifest.get("config_hash") != config_hash or recomputed != config_hash:
        raise StrengthHistoryError(f"The run in {directory} does not belong to configuration {config_hash}.")
    snapshot = manifest.get("data_snapshot")
    if not isinstance(snapshot, str):
        raise StrengthHistoryError(f"The manifest in {directory} names no data snapshot.")
    if HISTORY_FILE not in manifest.get("files", []):
        raise StrengthHistoryError(f"The manifest in {directory} does not list {HISTORY_FILE}.")
    return snapshot


def _check_table(table: pa.Table, directory: Path, config_hash: str, snapshot: str,
                 manifest: dict[str, Any]) -> None:
    where = directory / HISTORY_FILE
    if table.schema.remove_metadata() != TAGGED_SCHEMA:
        raise StrengthHistoryError(f"{where} is not a strength history (columns or types differ).")
    metadata = table.schema.metadata or {}
    if metadata.get(CONFIG_HASH_KEY) != config_hash.encode() or metadata.get(DATA_SNAPSHOT_KEY) != snapshot.encode():
        raise StrengthHistoryError(f"{where} is not tagged with configuration {config_hash} and snapshot {snapshot}.")
    for column, expected in (("config_hash", config_hash), ("data_snapshot", snapshot)):
        if any(value != expected for value in set(table.column(column).to_pylist())):
            raise StrengthHistoryError(f"{where} holds rows of another configuration or data snapshot.")
    expected_dates = {date.fromisoformat(value) for value in manifest.get("as_of_dates", [])}
    if set(table.column("as_of").to_pylist()) != expected_dates:
        raise StrengthHistoryError(f"{where} does not hold exactly the run's as-of dates.")
    keys = list(zip(table.column("as_of").to_pylist(), table.column("steam_id").to_pylist()))
    if len(set(keys)) != len(keys):
        raise StrengthHistoryError(f"{where} lists a player twice on one as-of date.")
    for name in ("strength", "uncertainty", "unranked_strength"):
        if not all(math.isfinite(value) for value in table.column(name).to_pylist()):
            raise StrengthHistoryError(f"{where} holds a missing or non-finite {name}.")
    if any(value < 0 for value in table.column("uncertainty").to_pylist()) \
            or any(value < 0 for value in table.column("duel_count").to_pylist()):
        raise StrengthHistoryError(f"{where} holds a negative uncertainty or duel count.")


def _snapshots(table: pa.Table) -> dict[date, _Snapshot]:
    columns = {name: table.column(name).to_pylist() for name in HISTORY_SCHEMA.names}
    found: dict[date, _Snapshot] = {}
    for index, as_of in enumerate(columns["as_of"]):
        snapshot = found.setdefault(as_of, _Snapshot(columns["unranked_strength"][index], {}))
        if columns["unranked_strength"][index] != snapshot.unseen_strength:
            raise StrengthHistoryError(f"The history holds two unranked strengths for {as_of}.")
        snapshot.rows[columns["steam_id"][index]] = (
            columns["strength"][index], columns["uncertainty"][index], columns["duel_count"][index],
            columns["unranked_prior"][index])
    return found
