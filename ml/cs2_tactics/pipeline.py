"""End-to-end orchestration, validation, and parity checks for CS2 tactics assets."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import tempfile
from pathlib import Path
from typing import Any, Mapping, Sequence

import pandas as pd

from .extraction import (
    ExtractionAssetResult,
    CsvAssetWriter,
    CsvDirectorySource,
    ExtractionError,
    ExtractionRunResult,
    PartitionFilter,
    TacticsExtractionRunner,
)
from .marts import TacticsMartRunner
from .semantic_contract import TACTICS_CONTRACT
from .spatial import SpatialExtractionRunner
from .state_windows import StateWindowExtractionRunner


PIPELINE_ASSET_LAYOUT = {
    "round_index": "base_assets",
    "lineup_index": "base_assets",
    "team_state_windows": "state_windows",
    "player_state_windows": "state_windows",
    "spatial_occupancy_grid": "spatial",
    "spatial_mart": "spatial",
    "economy_mart": "marts",
    "tempo_decision_mart": "marts",
    "utility_mart": "marts",
    "postplant_mart": "marts",
}
PIPELINE_ASSET_NAMES = tuple(PIPELINE_ASSET_LAYOUT.keys())
ROUND_KEY_COLUMNS = ["match_id", "map_partition", "round_num"]
ROUND_TEAM_KEY_COLUMNS = [*ROUND_KEY_COLUMNS, "clan_name", "team"]
ALLOWED_T_DISADVANTAGE_BUCKETS = {"minus_1", "minus_2", "minus_3_or_worse"}
RUSH_COMMIT_WINDOW = int(TACTICS_CONTRACT["scenario_rules"]["rush"]["site_commit_window_seconds"])
EVIDENCE_DIR_NAME = "evidence"
RUN_MANIFEST_FILENAME = "latest_pipeline_run.json"
VALIDATION_FILENAME = "latest_validation.json"
PARITY_FILENAME = "latest_parity.json"
MART_ASSET_NAMES = ("economy_mart", "tempo_decision_mart", "utility_mart", "postplant_mart")
MART_WRITE_SORT_KEYS = {
    asset_name: [*TACTICS_CONTRACT["assets"][asset_name]["partition_keys"], "round_num", "team"]
    for asset_name in MART_ASSET_NAMES
}


@dataclass(frozen=True)
class PipelinePaths:
    output_root: Path
    base_assets: Path
    state_windows: Path
    spatial: Path
    marts: Path
    evidence: Path

    @classmethod
    def from_root(cls, output_root: Path) -> "PipelinePaths":
        return cls(
            output_root=output_root,
            base_assets=output_root / "base_assets",
            state_windows=output_root / "state_windows",
            spatial=output_root / "spatial",
            marts=output_root / "marts",
            evidence=output_root / EVIDENCE_DIR_NAME,
        )

    def ensure_directories(self) -> None:
        for directory in (self.output_root, self.base_assets, self.state_windows, self.spatial, self.marts, self.evidence):
            directory.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True)
class PipelineRunResult:
    mode: str
    partition_filter: PartitionFilter
    run_id: str
    paths: PipelinePaths
    steps: Mapping[str, ExtractionRunResult]
    validation_evidence_path: Path
    parity_evidence_path: Path | None
    manifest_path: Path

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "partition_filter": self.partition_filter.to_serializable(),
            "run_id": self.run_id,
            "paths": {
                "output_root": str(self.paths.output_root),
                "base_assets": str(self.paths.base_assets),
                "state_windows": str(self.paths.state_windows),
                "spatial": str(self.paths.spatial),
                "marts": str(self.paths.marts),
                "evidence": str(self.paths.evidence),
            },
            "steps": {name: result.to_dict() for name, result in self.steps.items()},
            "validation_evidence_path": str(self.validation_evidence_path),
            "parity_evidence_path": None if self.parity_evidence_path is None else str(self.parity_evidence_path),
            "manifest_path": str(self.manifest_path),
        }


def _asset_path(paths: PipelinePaths, asset_name: str) -> Path:
    directory_name = PIPELINE_ASSET_LAYOUT[asset_name]
    directory = getattr(paths, directory_name)
    return directory / f"{asset_name}.csv"


def _filter_frame(frame: pd.DataFrame, partition_filter: PartitionFilter) -> pd.DataFrame:
    return partition_filter.apply_to_frame(frame) if not partition_filter.is_empty() else frame.copy().reset_index(drop=True)


def _read_asset(paths: PipelinePaths, asset_name: str) -> pd.DataFrame:
    asset_path = _asset_path(paths, asset_name)
    if not asset_path.is_file():
        raise ExtractionError(f"Expected pipeline asset '{asset_name}' at '{asset_path}', but it does not exist.")
    return pd.read_csv(asset_path)


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")


def _missing_join_rows(left: pd.DataFrame, right: pd.DataFrame, join_columns: Sequence[str]) -> int:
    if left.empty:
        return 0
    merge = left.merge(right[list(join_columns)].drop_duplicates(), on=list(join_columns), how="left", indicator=True)
    return int((merge["_merge"] == "left_only").sum())


def _round_team_base(round_index: pd.DataFrame) -> pd.DataFrame:
    round_columns = ["match_date", "match_id", "map_partition", "round_num", "t_clan_name", "ct_clan_name"]
    base = round_index[round_columns].copy()
    ct_rows = base.rename(columns={"ct_clan_name": "clan_name"})
    ct_rows["team"] = "CT"
    t_rows = base.rename(columns={"t_clan_name": "clan_name"})
    t_rows["team"] = "T"
    return pd.concat(
        [
            ct_rows[["match_date", "match_id", "map_partition", "round_num", "clan_name", "team"]],
            t_rows[["match_date", "match_id", "map_partition", "round_num", "clan_name", "team"]],
        ],
        ignore_index=True,
    ).drop_duplicates().reset_index(drop=True)


def _null_rate(frame: pd.DataFrame, column_name: str) -> float:
    if column_name not in frame.columns or frame.empty:
        return 0.0
    return float(frame[column_name].isna().mean())


def _as_bool(value: Any) -> bool:
    if pd.isna(value):
        return False
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "t", "yes"}


def _bool_series(series: pd.Series) -> pd.Series:
    return series.map(_as_bool)


def _normalize_scalar(value: Any) -> Any:
    if pd.isna(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        return round(value, 10)
    return str(value)


def _canonicalize_frame(frame: pd.DataFrame) -> list[tuple[Any, ...]]:
    if frame.empty:
        return []
    canonical = frame.copy()
    canonical = canonical.reindex(sorted(canonical.columns), axis=1)
    rows = []
    for row in canonical.itertuples(index=False, name=None):
        rows.append(tuple(_normalize_scalar(value) for value in row))
    return sorted(rows, key=lambda row: tuple("" if value is None else str(value) for value in row))


def _mismatch_preview(reference_frame: pd.DataFrame, candidate_frame: pd.DataFrame) -> dict[str, Any]:
    reference_rows = _canonicalize_frame(reference_frame)
    candidate_rows = _canonicalize_frame(candidate_frame)
    preview: dict[str, Any] = {
        "reference_rows": len(reference_rows),
        "candidate_rows": len(candidate_rows),
    }
    if reference_rows != candidate_rows:
        reference_only = [row for row in reference_rows if row not in candidate_rows][:3]
        candidate_only = [row for row in candidate_rows if row not in reference_rows][:3]
        preview["reference_only_preview"] = reference_only
        preview["candidate_only_preview"] = candidate_only
    return preview


def validate_pipeline_outputs(paths: PipelinePaths, partition_filter: PartitionFilter | None = None) -> dict[str, Any]:
    effective_filter = partition_filter or PartitionFilter()
    round_index = _filter_frame(_read_asset(paths, "round_index"), effective_filter)
    lineup_index = _filter_frame(_read_asset(paths, "lineup_index"), effective_filter)
    team_state_windows = _filter_frame(_read_asset(paths, "team_state_windows"), effective_filter)
    player_state_windows = _filter_frame(_read_asset(paths, "player_state_windows"), effective_filter)
    spatial_occupancy_grid = _filter_frame(_read_asset(paths, "spatial_occupancy_grid"), effective_filter)
    spatial_mart = _filter_frame(_read_asset(paths, "spatial_mart"), effective_filter)
    economy_mart = _filter_frame(_read_asset(paths, "economy_mart"), effective_filter)
    tempo_mart = _filter_frame(_read_asset(paths, "tempo_decision_mart"), effective_filter)
    utility_mart = _filter_frame(_read_asset(paths, "utility_mart"), effective_filter)
    postplant_mart = _filter_frame(_read_asset(paths, "postplant_mart"), effective_filter)

    round_team_base = _round_team_base(round_index)
    planted_round_team_base = round_team_base.merge(
        round_index.loc[_bool_series(round_index["bomb_planted"]), ROUND_KEY_COLUMNS],
        on=ROUND_KEY_COLUMNS,
        how="inner",
    )
    team_window_base = team_state_windows[ROUND_TEAM_KEY_COLUMNS + ["window_name"]].drop_duplicates()

    row_counts = {
        asset_name: {
            "row_count": int(len(frame)),
            "distinct_match_dates": sorted(frame["match_date"].astype(str).dropna().unique().tolist()) if "match_date" in frame.columns else [],
        }
        for asset_name, frame in (
            ("round_index", round_index),
            ("lineup_index", lineup_index),
            ("team_state_windows", team_state_windows),
            ("player_state_windows", player_state_windows),
            ("spatial_occupancy_grid", spatial_occupancy_grid),
            ("spatial_mart", spatial_mart),
            ("economy_mart", economy_mart),
            ("tempo_decision_mart", tempo_mart),
            ("utility_mart", utility_mart),
            ("postplant_mart", postplant_mart),
        )
    }

    join_completeness = {
        "lineup_index_orphan_rows": _missing_join_rows(
            lineup_index,
            round_team_base[["match_id", "map_partition", "clan_name", "team"]],
            ["match_id", "map_partition", "clan_name", "team"],
        ),
        "team_state_windows_missing_round_team": _missing_join_rows(
            team_window_base,
            round_team_base,
            ROUND_TEAM_KEY_COLUMNS,
        ),
        "player_state_windows_missing_round_team": _missing_join_rows(
            player_state_windows[ROUND_TEAM_KEY_COLUMNS].drop_duplicates(),
            round_team_base,
            ROUND_TEAM_KEY_COLUMNS,
        ),
        "spatial_occupancy_grid_missing_team_window": _missing_join_rows(
            spatial_occupancy_grid[ROUND_TEAM_KEY_COLUMNS + ["phase_bucket"]].rename(columns={"phase_bucket": "window_name"}).drop_duplicates(),
            team_window_base,
            ROUND_TEAM_KEY_COLUMNS + ["window_name"],
        ),
        "spatial_mart_missing_team_window": _missing_join_rows(
            spatial_mart[ROUND_TEAM_KEY_COLUMNS + ["phase_bucket"]].rename(columns={"phase_bucket": "window_name"}).drop_duplicates(),
            team_window_base,
            ROUND_TEAM_KEY_COLUMNS + ["window_name"],
        ),
        "economy_mart_missing_round_team": _missing_join_rows(economy_mart[ROUND_TEAM_KEY_COLUMNS], round_team_base, ROUND_TEAM_KEY_COLUMNS),
        "tempo_decision_mart_missing_round_team": _missing_join_rows(tempo_mart[ROUND_TEAM_KEY_COLUMNS], round_team_base, ROUND_TEAM_KEY_COLUMNS),
        "utility_mart_missing_round_team": _missing_join_rows(utility_mart[ROUND_TEAM_KEY_COLUMNS].drop_duplicates(), round_team_base, ROUND_TEAM_KEY_COLUMNS),
        "postplant_mart_missing_planted_round_team": _missing_join_rows(
            postplant_mart[ROUND_TEAM_KEY_COLUMNS],
            planted_round_team_base,
            ROUND_TEAM_KEY_COLUMNS,
        ),
    }

    null_rate_columns = {
        "round_index": ["match_date", "match_id", "map_partition", "round_num", "map_name", "t_clan_name", "ct_clan_name", "winning_side"],
        "lineup_index": ["match_date", "match_id", "map_partition", "clan_name", "team", "lineup_id", "lineup_index"],
        "team_state_windows": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "lineup_id", "window_name"],
        "player_state_windows": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "lineup_id", "window_name", "player_token"],
        "spatial_occupancy_grid": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "phase_bucket", "map_semantic_bucket", "grid_cell_id"],
        "spatial_mart": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "phase_bucket", "map_semantic_bucket"],
        "economy_mart": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "lineup_id", "econ_scenario_bucket"],
        "tempo_decision_mart": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "lineup_id"],
        "utility_mart": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "lineup_id", "grenade_type"],
        "postplant_mart": ["match_date", "match_id", "map_partition", "round_num", "clan_name", "team", "lineup_id", "planted_site_bucket"],
    }
    asset_frames = {
        "round_index": round_index,
        "lineup_index": lineup_index,
        "team_state_windows": team_state_windows,
        "player_state_windows": player_state_windows,
        "spatial_occupancy_grid": spatial_occupancy_grid,
        "spatial_mart": spatial_mart,
        "economy_mart": economy_mart,
        "tempo_decision_mart": tempo_mart,
        "utility_mart": utility_mart,
        "postplant_mart": postplant_mart,
    }
    null_rates = {
        asset_name: {column_name: _null_rate(asset_frames[asset_name], column_name) for column_name in column_names}
        for asset_name, column_names in null_rate_columns.items()
    }

    scenario_rule_samples = {
        "econ_scenario_bucket": [],
        "rush_window": [],
        "score_pressure": [],
        "opening_duel_loss_ct": [],
        "t_disadvantage": [],
        "retake": [],
    }
    for row in economy_mart.head(5).to_dict("records"):
        equipment_value = int(pd.to_numeric(row.get("equipment_value"), errors="coerce") or 0)
        expected_bucket = "full_buy"
        if equipment_value < 5000:
            expected_bucket = "full_eco"
        elif equipment_value < 10000:
            expected_bucket = "semi_eco"
        elif equipment_value < 20000:
            expected_bucket = "semi_buy"
        scenario_rule_samples["econ_scenario_bucket"].append(
            {
                "match_id": row["match_id"],
                "round_num": int(row["round_num"]),
                "team": row["team"],
                "equipment_value": equipment_value,
                "reported_bucket": row["econ_scenario_bucket"],
                "expected_bucket": expected_bucket,
                "passed": row["econ_scenario_bucket"] == expected_bucket,
            }
        )

    for row in tempo_mart.loc[_bool_series(tempo_mart["scenario_rush"])].head(5).to_dict("records"):
        commit_seconds = pd.to_numeric(row.get("freeze_end_to_site_commit_seconds"), errors="coerce")
        scenario_rule_samples["rush_window"].append(
            {
                "match_id": row["match_id"],
                "round_num": int(row["round_num"]),
                "team": row["team"],
                "freeze_end_to_site_commit_seconds": None if pd.isna(commit_seconds) else float(commit_seconds),
                "passed": not pd.isna(commit_seconds) and float(commit_seconds) <= RUSH_COMMIT_WINDOW,
            }
        )

    for row in tempo_mart.head(5).to_dict("records"):
        score_delta = float(pd.to_numeric(row.get("score_pressure_delta"), errors="coerce") or 0.0)
        scenario_rule_samples["score_pressure"].append(
            {
                "match_id": row["match_id"],
                "round_num": int(row["round_num"]),
                "team": row["team"],
                "score_pressure_delta": score_delta,
                "reported_flag": _as_bool(row["scenario_score_pressure"]),
                "expected_flag": score_delta <= -5.0,
                "passed": _as_bool(row["scenario_score_pressure"]) == (score_delta <= -5.0),
            }
        )

    for row in tempo_mart.loc[_bool_series(tempo_mart["scenario_opening_duel_loss_ct"])].head(5).to_dict("records"):
        scenario_rule_samples["opening_duel_loss_ct"].append(
            {
                "match_id": row["match_id"],
                "round_num": int(row["round_num"]),
                "team": row["team"],
                "commit_after_opening_loss": row["commit_after_opening_loss"],
                "passed": row["team"] == "CT" and row["commit_after_opening_loss"] != "not_applicable",
            }
        )

    for row in tempo_mart.loc[tempo_mart["scenario_t_disadvantage_bucket"].notna()].head(5).to_dict("records"):
        scenario_rule_samples["t_disadvantage"].append(
            {
                "match_id": row["match_id"],
                "round_num": int(row["round_num"]),
                "team": row["team"],
                "scenario_t_disadvantage_bucket": row["scenario_t_disadvantage_bucket"],
                "passed": row["team"] == "T" and row["scenario_t_disadvantage_bucket"] in ALLOWED_T_DISADVANTAGE_BUCKETS,
            }
        )

    for row in postplant_mart.loc[_bool_series(postplant_mart["scenario_retake"])].head(5).to_dict("records"):
        ct_reentry_seconds = pd.to_numeric(row.get("ct_reentry_seconds"), errors="coerce")
        scenario_rule_samples["retake"].append(
            {
                "match_id": row["match_id"],
                "round_num": int(row["round_num"]),
                "team": row["team"],
                "ct_reentry_seconds": None if pd.isna(ct_reentry_seconds) else float(ct_reentry_seconds),
                "passed": row["team"] == "CT" and not pd.isna(ct_reentry_seconds),
            }
        )

    failures: list[str] = []
    if row_counts["round_index"]["row_count"] == 0:
        failures.append("round_index did not materialize any rows for the requested scope.")
    if row_counts["lineup_index"]["row_count"] == 0:
        failures.append("lineup_index did not materialize any rows for the requested scope.")
    for check_name, missing_rows in join_completeness.items():
        if missing_rows:
            failures.append(f"{check_name}={missing_rows}")
    for asset_name, asset_null_rates in null_rates.items():
        for column_name, value in asset_null_rates.items():
            if value > 0.0:
                failures.append(f"{asset_name}.{column_name}_null_rate={value:.3f}")
    for sample_name, samples in scenario_rule_samples.items():
        if any(not sample["passed"] for sample in samples):
            failures.append(f"{sample_name}_samples_failed")

    evidence = {
        "partition_filter": effective_filter.to_serializable(),
        "row_counts": row_counts,
        "join_completeness": join_completeness,
        "null_rates": null_rates,
        "scenario_rule_samples": scenario_rule_samples,
        "failures": failures,
        "status": "failed" if failures else "passed",
    }
    if failures:
        raise ExtractionError(f"Pipeline validation failed: {'; '.join(failures)}")
    return evidence


def compare_pipeline_outputs(
    reference_paths: PipelinePaths,
    candidate_paths: PipelinePaths,
    partition_filter: PartitionFilter,
) -> dict[str, Any]:
    mismatches: dict[str, Any] = {}
    comparisons: dict[str, Any] = {}

    for asset_name in PIPELINE_ASSET_NAMES:
        reference_frame = _filter_frame(_read_asset(reference_paths, asset_name), partition_filter)
        candidate_frame = _filter_frame(_read_asset(candidate_paths, asset_name), partition_filter)
        match = _canonicalize_frame(reference_frame) == _canonicalize_frame(candidate_frame)
        comparisons[asset_name] = {
            "matched": match,
            "reference_row_count": int(len(reference_frame)),
            "candidate_row_count": int(len(candidate_frame)),
        }
        if not match:
            mismatches[asset_name] = _mismatch_preview(reference_frame, candidate_frame)

    evidence = {
        "partition_filter": partition_filter.to_serializable(),
        "comparisons": comparisons,
        "mismatches": mismatches,
        "status": "failed" if mismatches else "passed",
    }
    if mismatches:
        mismatch_names = ", ".join(sorted(mismatches))
        raise ExtractionError(f"Incremental parity check failed for assets: {mismatch_names}")
    return evidence


@dataclass
class TacticsPipelineRunner:
    source_dir: Path
    output_root: Path

    def _paths(self) -> PipelinePaths:
        return PipelinePaths.from_root(self.output_root)

    def _run_mart_step(self, *, mode: str, partition_filter: PartitionFilter, paths: PipelinePaths) -> ExtractionRunResult:
        if mode != "incremental":
            return TacticsMartRunner(
                source=CsvDirectorySource(self.source_dir),
                writer=CsvAssetWriter(paths.marts),
            ).run(mode=mode, partition_filter=partition_filter)

        with tempfile.TemporaryDirectory(prefix="cs2_tactics_marts_") as temp_dir_name:
            temp_mart_dir = Path(temp_dir_name)
            full_result = TacticsMartRunner(
                source=CsvDirectorySource(self.source_dir),
                writer=CsvAssetWriter(temp_mart_dir),
            ).run(mode="full", partition_filter=PartitionFilter())
            writer = CsvAssetWriter(paths.marts)
            assets: dict[str, ExtractionAssetResult] = {}
            for asset_name in MART_ASSET_NAMES:
                full_frame = pd.read_csv(temp_mart_dir / f"{asset_name}.csv")
                filtered_frame = partition_filter.apply_to_frame(full_frame)
                output_path = writer.write_asset(
                    asset_name,
                    filtered_frame,
                    MART_WRITE_SORT_KEYS[asset_name],
                    mode,
                    partition_filter,
                )
                assets[asset_name] = ExtractionAssetResult(
                    asset_name=asset_name,
                    row_count=len(filtered_frame),
                    output_path=output_path,
                    completeness_report=full_result.assets[asset_name].completeness_report,
                )
            return ExtractionRunResult(mode=mode, partition_filter=partition_filter, assets=assets)

    def _run_full_reference(self, partition_filter: PartitionFilter) -> tuple[PipelinePaths, dict[str, Any]]:
        with tempfile.TemporaryDirectory(prefix="cs2_tactics_full_") as temp_dir_name:
            temp_output_root = Path(temp_dir_name)
            reference_runner = TacticsPipelineRunner(source_dir=self.source_dir, output_root=temp_output_root)
            reference_result = reference_runner.run(
                mode="full",
                partition_filter=PartitionFilter(),
                check_parity=False,
            )
            parity_evidence = compare_pipeline_outputs(
                reference_result.paths,
                self._paths(),
                partition_filter,
            )
            return reference_result.paths, parity_evidence

    def run(
        self,
        *,
        mode: str,
        partition_filter: PartitionFilter | None = None,
        check_parity: bool | None = None,
        parity_reference_root: Path | None = None,
    ) -> PipelineRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported pipeline mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        parity_enabled = (mode == "incremental") if check_parity is None else bool(check_parity)
        paths = self._paths()
        paths.ensure_directories()

        extraction_result = TacticsExtractionRunner(
            source=CsvDirectorySource(self.source_dir),
            writer=CsvAssetWriter(paths.base_assets),
        ).run(mode=mode, partition_filter=effective_filter)
        state_window_result = StateWindowExtractionRunner(
            base_asset_source=CsvDirectorySource(paths.base_assets),
            raw_state_source=CsvDirectorySource(self.source_dir),
            writer=CsvAssetWriter(paths.state_windows),
        ).run(mode=mode, partition_filter=effective_filter)
        spatial_result = SpatialExtractionRunner(
            base_asset_source=CsvDirectorySource(paths.base_assets),
            window_asset_source=CsvDirectorySource(paths.state_windows),
            writer=CsvAssetWriter(paths.spatial),
        ).run(mode=mode, partition_filter=effective_filter)
        mart_result = self._run_mart_step(mode=mode, partition_filter=effective_filter, paths=paths)

        validation_evidence = validate_pipeline_outputs(paths, effective_filter)
        validation_path = paths.evidence / VALIDATION_FILENAME
        _write_json(validation_path, validation_evidence)

        parity_path: Path | None = None
        if parity_enabled:
            if parity_reference_root is not None:
                parity_evidence = compare_pipeline_outputs(
                    PipelinePaths.from_root(parity_reference_root),
                    paths,
                    effective_filter,
                )
            else:
                _, parity_evidence = self._run_full_reference(effective_filter)
            parity_path = paths.evidence / PARITY_FILENAME
            _write_json(parity_path, parity_evidence)

        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        manifest = {
            "run_id": run_id,
            "mode": mode,
            "partition_filter": effective_filter.to_serializable(),
            "steps": {
                "base_extraction": extraction_result.to_dict(),
                "state_windows": state_window_result.to_dict(),
                "spatial": spatial_result.to_dict(),
                "marts": mart_result.to_dict(),
            },
            "validation_evidence_path": str(validation_path),
            "parity_evidence_path": None if parity_path is None else str(parity_path),
        }
        manifest_path = paths.evidence / RUN_MANIFEST_FILENAME
        _write_json(manifest_path, manifest)

        return PipelineRunResult(
            mode=mode,
            partition_filter=effective_filter,
            run_id=run_id,
            paths=paths,
            steps={
                "base_extraction": extraction_result,
                "state_windows": state_window_result,
                "spatial": spatial_result,
                "marts": mart_result,
            },
            validation_evidence_path=validation_path,
            parity_evidence_path=parity_path,
            manifest_path=manifest_path,
        )


__all__ = [
    "EVIDENCE_DIR_NAME",
    "PARITY_FILENAME",
    "PIPELINE_ASSET_NAMES",
    "PipelinePaths",
    "PipelineRunResult",
    "RUN_MANIFEST_FILENAME",
    "TacticsPipelineRunner",
    "VALIDATION_FILENAME",
    "compare_pipeline_outputs",
    "validate_pipeline_outputs",
]
