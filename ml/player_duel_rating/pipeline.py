"""Pipeline: ``run(config)`` over the configured as-of dates, and grids of variants.

One variant is one validated configuration.  For it the pipeline extracts the duel table once
(``extract_duels``, cached), then fits the configured as-of dates in order, each warm-started from
the previous date, and ranks the eligible players of every date.  The outputs of a variant are

``<output.experiment_location>/runs/<config hash>/``
    ``ranking.parquet``  the eligible players of every as-of date (see ``ranking.RANKING_SCHEMA``)
    ``fits.parquet``     one row per as-of date: iterations, convergence, warm start, prior parameters
    ``strength_history.parquet``  every rated player at every as-of date on the fit's scale
                         (format and reader: ``strength_history``)
    ``manifest.json``    configuration, hash, data snapshot, extraction hash and file names

Every table carries ``config_hash`` and ``data_snapshot`` as columns and as Parquet schema metadata.
A rerun of the same configuration replaces its directory atomically (a data update changes the
snapshot recorded inside, not the directory).

Variants are independent units.  Their duel tables are extracted first, in the calling thread, one
per distinct extraction setting, so silver is read at most once for a grid that only changes fit
settings.  The fits of different variants then run on a thread pool.  Workers share only the
read-only duel table (its arrays are frozen) and each owns its warm-start chain and output tables;
torch releases the interpreter lock while the device works, so one variant's host-to-device copy
and ranking overlap another's optimiser steps.  Nothing is written outside
``output.experiment_location``; no database is written.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from cs_platform_common.directory_publication import publish_directory

from .config import DuelRatingConfig, expand_grid
from .duel_extraction import DuelExtraction, DuelSources, extract_duels, extraction_hash
from .duel_strength_fit import DuelTable, FitResult, fit
from .ranking import RankingEvidence, rank_players
from .strength_history import (CONFIG_HASH_KEY, DATA_SNAPSHOT_KEY, EPOCH, HISTORY_FILE, MANIFEST_FILE,
                               history_rows, tag_history)

RUNS_DIRECTORY = "runs"
GRIDS_DIRECTORY = "grids"
RANKING_FILE = "ranking.parquet"
FITS_FILE = "fits.parquet"
COMPARISON_FILE = "comparison.parquet"


class PipelineError(RuntimeError):
    """The configured run cannot be carried out."""


@dataclass(frozen=True)
class VariantRun:
    """Result of one variant: its tables, identity and where they were written."""

    config: DuelRatingConfig
    config_hash: str
    data_snapshot: str
    extraction_hash: str
    from_cache: bool
    ranking: pa.Table
    fits: pa.Table
    output_directory: Path
    fit_seconds: float
    strength_history: pa.Table


@dataclass(frozen=True)
class GridRun:
    variants: tuple[VariantRun, ...]
    comparison: pa.Table
    comparison_directory: Path


def as_of_days(config: DuelRatingConfig) -> list[int]:
    """The configured as-of dates as days since 1970-01-01, first to last in steps."""
    ranking = config.ranking
    first, last = date.fromisoformat(ranking.first_as_of), date.fromisoformat(ranking.last_as_of)
    step = timedelta(days=ranking.as_of_step_days)
    days: list[int] = []
    current = first
    while current <= last:
        days.append((current - EPOCH).days)
        current += step
    return days


def duel_table(extraction: DuelExtraction) -> DuelTable:
    """The extraction as the fit's ``DuelTable``: the same columns, frozen, no copy of meaning.

    ``team_rank`` is each player's rank at their first match (NaN when unranked), which the
    extraction computes from snapshots strictly before that match.
    """
    duels = extraction.duels
    rank = pc.fill_null(extraction.players.column("first_team_rank").cast(pa.float64()), float("nan"))
    table = DuelTable(duels.column("killer_idx").to_numpy(), duels.column("victim_idx").to_numpy(),
                      extraction.feature_matrix(), extraction.feature_names,
                      duels.column("day").to_numpy(), rank.to_numpy())
    for array in (table.killer, table.victim, table.context, table.day, table.team_rank):
        array.flags.writeable = False
    return table


def _tagged(table: pa.Table, config_hash: str, data_snapshot: str) -> pa.Table:
    tagged = table.append_column("config_hash", pa.array([config_hash] * table.num_rows, pa.string()))
    tagged = tagged.append_column("data_snapshot", pa.array([data_snapshot] * table.num_rows, pa.string()))
    return tagged.replace_schema_metadata({CONFIG_HASH_KEY: config_hash.encode(), DATA_SNAPSHOT_KEY: data_snapshot.encode()})


def _fit_row(result: FitResult, as_of: int, warm: bool, duels_used: int) -> dict[str, Any]:
    return {"as_of": EPOCH + timedelta(days=as_of), "iterations": result.iterations,
            "converged": result.converged, "warm_started": warm, "duels_used": duels_used,
            "players_rated": int(np.isfinite(result.strengths).sum()), "prior_a": result.a,
            "prior_b": result.b, "prior_u": result.u, "context_names": list(result.context_names),
            "context_weights": [float(w) for w in result.context_weights]}


FITS_SCHEMA = pa.schema([
    ("as_of", pa.date32()), ("iterations", pa.int32()), ("converged", pa.bool_()), ("warm_started", pa.bool_()),
    ("duels_used", pa.int64()), ("players_rated", pa.int64()), ("prior_a", pa.float64()),
    ("prior_b", pa.float64()), ("prior_u", pa.float64()), ("context_names", pa.list_(pa.string())),
    ("context_weights", pa.list_(pa.float64()))])


def _fit_history(config: DuelRatingConfig, table: DuelTable,
                 evidence: RankingEvidence) -> tuple[pa.Table, pa.Table, pa.Table]:
    """Fit the configured dates in order, each warm-started from the previous.

    Returns (ranking, fits, strength history); the history holds every rated player on the fit's scale.
    """
    rankings: list[pa.Table] = []
    histories: list[pa.Table] = []
    rows: list[dict[str, Any]] = []
    previous: FitResult | None = None
    for as_of in as_of_days(config):
        used = int((table.day < as_of).sum())
        if used == 0:
            raise PipelineError(f"No duels before as-of date {EPOCH + timedelta(days=as_of)}; "
                                "start ranking.first_as_of after the first match in the data.")
        result = fit(table, config, as_of, warm_start=previous)
        rows.append(_fit_row(result, as_of, previous is not None, used))
        rankings.append(rank_players(result, evidence, config.ranking, as_of))
        histories.append(history_rows(result, evidence, table.team_rank, as_of))
        previous = result
    return pa.concat_tables(rankings), pa.Table.from_pylist(rows, schema=FITS_SCHEMA), pa.concat_tables(histories)


def _write_variant(config: DuelRatingConfig, extraction: DuelExtraction, ranking: pa.Table, fits: pa.Table,
                   strength_history: pa.Table) -> Path:
    final = Path(config.output.experiment_location) / RUNS_DIRECTORY / config.config_hash

    def write(directory: Path) -> None:
        pq.write_table(ranking, directory / RANKING_FILE)
        pq.write_table(fits, directory / FITS_FILE)
        pq.write_table(strength_history, directory / HISTORY_FILE)
        manifest = {"config_hash": config.config_hash, "data_snapshot": extraction.snapshot_id,
                    "extraction_hash": extraction.extraction_hash, "config": config.to_dict(),
                    "as_of_dates": [(EPOCH + timedelta(days=d)).isoformat() for d in as_of_days(config)],
                    "files": [RANKING_FILE, FITS_FILE, HISTORY_FILE]}
        (directory / MANIFEST_FILE).write_text(json.dumps(manifest, sort_keys=True, indent=2), encoding="utf-8")

    publish_directory(final, write)
    return final


def extract_distinct(variants: Sequence[DuelRatingConfig], sources: DuelSources) -> dict[tuple[str, str], DuelExtraction]:
    """One extraction per distinct extraction setting and cache location, in the calling thread."""
    found: dict[tuple[str, str], DuelExtraction] = {}
    for config in variants:
        key = (extraction_hash(config), config.output.experiment_location)
        if key not in found:
            found[key] = extract_duels(config, sources)
    return found


def run_variants(variants: Sequence[DuelRatingConfig], sources: DuelSources) -> tuple[VariantRun, ...]:
    """Run independent variants; their fits run in parallel and their outputs never overlap."""
    hashes = [config.config_hash for config in variants]
    if len(set(hashes)) != len(hashes):
        raise PipelineError("Two variants have the same configuration hash; their outputs would collide.")
    extractions = extract_distinct(variants, sources)
    prepared: dict[tuple[str, str], tuple[DuelTable, RankingEvidence]] = {
        key: (duel_table(extraction), RankingEvidence.from_extraction(extraction))
        for key, extraction in extractions.items()}

    def work(config: DuelRatingConfig) -> VariantRun:
        key = (extraction_hash(config), config.output.experiment_location)
        extraction = extractions[key]
        table, evidence = prepared[key]
        started = time.perf_counter()
        ranking, fits, history = _fit_history(config, table, evidence)
        seconds = time.perf_counter() - started
        ranking = _tagged(ranking, config.config_hash, extraction.snapshot_id)
        fits = _tagged(fits, config.config_hash, extraction.snapshot_id)
        history = tag_history(history, config.config_hash, extraction.snapshot_id)
        directory = _write_variant(config, extraction, ranking, fits, history)
        return VariantRun(config, config.config_hash, extraction.snapshot_id, extraction.extraction_hash,
                          extraction.from_cache, ranking, fits, directory, seconds, history)

    workers = max(1, min(len(variants), os.cpu_count() or 1))
    if workers == 1:
        return tuple(work(config) for config in variants)
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="duel-variant") as pool:
        return tuple(pool.map(work, variants))


def run(config: DuelRatingConfig, sources: DuelSources) -> VariantRun:
    """Rank the eligible players at every configured as-of date and write the outputs."""
    return run_variants([config], sources)[0]


def _grid_value(config: DuelRatingConfig, path: str) -> Any:
    value: Any = config.to_dict()
    for part in path.split("."):
        value = value[part]
    return value


def _comparison(grid: Mapping[str, Sequence[Any]], runs: Sequence[VariantRun]) -> pa.Table:
    """One row per variant: its grid values, identity and a descriptive summary of its last ranking."""
    columns: dict[str, list[Any]] = {path: [_grid_value(r.config, path) for r in runs] for path in grid}
    top_steam: list[int | None] = []
    top_name: list[str | None] = []
    listed: list[int] = []
    for variant in runs:
        ranking = variant.ranking
        last = ranking.filter(pc.equal(ranking.column("as_of"), pc.max(ranking.column("as_of")))) \
            if ranking.num_rows else ranking
        listed.append(last.num_rows)
        top = last.filter(pc.equal(last.column("rank"), 1)) if last.num_rows else last
        top_steam.append(top.column("steam_id")[0].as_py() if top.num_rows else None)
        top_name.append(top.column("name")[0].as_py() if top.num_rows else None)
    columns.update({
        "config_hash": [r.config_hash for r in runs], "data_snapshot": [r.data_snapshot for r in runs],
        "as_of_dates": [r.fits.num_rows for r in runs],
        "total_iterations": [int(pc.sum(r.fits.column("iterations")).as_py()) for r in runs],
        "all_converged": [bool(pc.all(r.fits.column("converged")).as_py()) for r in runs],
        "listed_players_last_as_of": listed, "top_player_steam_id": top_steam, "top_player_name": top_name,
        "fit_seconds": [round(r.fit_seconds, 3) for r in runs],
        "output_directory": [str(r.output_directory) for r in runs]})
    return pa.table(columns)


def run_grid(config: DuelRatingConfig, grid: Mapping[str, Sequence[Any]], sources: DuelSources) -> GridRun:
    """Run every variant of ``grid`` over ``config`` and write a comparison table beside the outputs.

    The grid maps dotted configuration fields to lists of values.  The comparison is written to
    ``<base experiment location>/grids/<digest of the variant hashes>/``; it carries no outcome metric.
    """
    variants = expand_grid(config, grid)
    runs = run_variants(variants, sources)
    comparison = _comparison(grid, runs)
    grid_id = hashlib.sha256(json.dumps(sorted(r.config_hash for r in runs)).encode()).hexdigest()
    directory = Path(config.output.experiment_location) / GRIDS_DIRECTORY / grid_id

    def write(staging: Path) -> None:
        pq.write_table(comparison, staging / COMPARISON_FILE)
        (staging / MANIFEST_FILE).write_text(json.dumps(
            {"grid": {path: list(values) for path, values in grid.items()},
             "variants": [r.config_hash for r in runs]}, sort_keys=True, indent=2), encoding="utf-8")

    publish_directory(directory, write)
    return GridRun(runs, comparison, directory)
