from __future__ import annotations

from pathlib import Path
from typing import Dict, Sequence

SUPPORTED_OUTPUT_FORMATS = {"json", "parquet", "both"}


def resolve_parser_output_format(raw_value: str | None) -> str:
    """Resolve and validate parser output format."""
    output_format = (raw_value or "both").strip().lower()
    if output_format not in SUPPORTED_OUTPUT_FORMATS:
        supported = ", ".join(sorted(SUPPORTED_OUTPUT_FORMATS))
        raise ValueError(
            f"Invalid PARSER_OUTPUT_FORMAT '{output_format}'. Expected one of: {supported}"
        )
    return output_format


def outputs_include_json(output_format: str) -> bool:
    """Return True when parser output format includes JSON files."""
    resolved = resolve_parser_output_format(output_format)
    return resolved in ("json", "both")


def outputs_include_parquet(output_format: str) -> bool:
    """Return True when parser output format includes Parquet files."""
    resolved = resolve_parser_output_format(output_format)
    return resolved in ("parquet", "both")


def required_parquet_files_from_json(required_json_files: Sequence[str]) -> list[str]:
    """Derive required parquet filenames from required json filenames."""
    return [f"{Path(name).stem}.parquet" for name in required_json_files]


def detect_missing_split_parser_artifacts(
    output_dir: Path,
    *,
    output_format: str,
    required_json_files: Sequence[str],
    required_parquet_files: Sequence[str],
    require_json_merge: bool,
) -> Dict[str, list[str]]:
    """Return missing required JSON/Parquet artifacts for one split parser output directory."""
    resolved_output_format = resolve_parser_output_format(output_format)
    existing_files = {path.name for path in output_dir.glob("*") if path.is_file()}

    missing_json_files: list[str] = []
    missing_parquet_files: list[str] = []

    if require_json_merge or outputs_include_json(resolved_output_format):
        missing_json_files = [name for name in required_json_files if name not in existing_files]

    if outputs_include_parquet(resolved_output_format):
        missing_parquet_files = [name for name in required_parquet_files if name not in existing_files]

    return {
        "missing_json_files": missing_json_files,
        "missing_parquet_files": missing_parquet_files,
    }


def list_available_split_parser_artifacts(output_dir: Path) -> Dict[str, list[str]]:
    """List available JSON and Parquet files for diagnostics."""
    return {
        "json_files": sorted(path.name for path in output_dir.glob("*.json")),
        "parquet_files": sorted(path.name for path in output_dir.glob("*.parquet")),
    }
