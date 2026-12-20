#!/usr/bin/env python3
"""
Parser wrapper for local demo files.

Flow:
1. Read local demo file path from DEMO_FILE_PATH.
2. Run parser binary with PARSER_OUTPUT_FORMAT=json|parquet|both.
3. Copy parser artifacts to LOCAL_OUTPUT_DIR.
4. Print JSON status to stdout for XCom.
"""
import json
import os
import pickle
import re
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Dict, List, Tuple


TEMP_DIR = Path(os.getenv("TEMP_DIR", "/tmp/demo_parser"))
RESULT_PATH = os.getenv("PARSER_RESULT_PATH", "").strip()
SUPPORTED_OUTPUT_FORMATS = {"json", "parquet", "both"}


def resolve_output_format() -> str:
    """Resolve and validate parser output format."""
    output_format = os.getenv("PARSER_OUTPUT_FORMAT", "both").strip().lower()
    if output_format not in SUPPORTED_OUTPUT_FORMATS:
        supported = ", ".join(sorted(SUPPORTED_OUTPUT_FORMATS))
        raise ValueError(f"Invalid PARSER_OUTPUT_FORMAT '{output_format}'. Expected one of: {supported}")
    return output_format


def resolve_sampling_rate() -> str:
    """Return ``PARSER_SAMPLING_RATE``; it is required and has no default."""
    sampling_rate = os.getenv("PARSER_SAMPLING_RATE", "").strip()
    if not sampling_rate:
        raise ValueError("PARSER_SAMPLING_RATE is not set; it is required and has no default")
    return sampling_rate


def write_result_file(result: Dict) -> None:
    """Write parser result JSON to a file if configured."""
    if not RESULT_PATH:
        return
    try:
        result_path = Path(RESULT_PATH)
        result_path.parent.mkdir(parents=True, exist_ok=True)
        with result_path.open("wb") as handle:
            pickle.dump(result, handle)
    except Exception as exc:
        print(f"Failed to write result file {RESULT_PATH}: {exc}", file=sys.stderr)


def _safe_dem_id_from_path(demo_path: Path) -> str:
    """Build a filesystem-safe identifier from the demo filename."""
    dem_name = demo_path.name
    dem_id = dem_name.rsplit(".", 1)[0]
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", dem_id)


def run_parser(
    demo_path: Path,
    output_dir: Path,
    match_id: str,
    parser_binary: str,
    output_format: str,
) -> None:
    """Run the parser binary."""
    output_dir.mkdir(parents=True, exist_ok=True)

    # NOTE: no -match-id flag. Mirrors the main DAG's
    # _build_parser_bash_command (cs2_demo_processing_dag_databricks.py): the
    # bronze_parser binaries do not define -match-id
    # (verified live on the VPS: "flag provided but not defined: -match-id"),
    # so passing it makes every split-strict parse fail with exit code 2. The
    # parser derives its own internal label via generateMatchID(demoPath) and
    # downstream stamping keys bronze output on the DAG-side match_id anyway.
    cmd = [
        parser_binary,
        "-demo",
        str(demo_path),
        "-output",
        str(output_dir),
        "-format",
        output_format,
        "-sampling",
        resolve_sampling_rate(),
        "-weapon-fire-sample",
        os.getenv("PARSER_WEAPON_FIRE_SAMPLE", "1"),
    ]

    feature_flags = {
        "-enable-weapon-fires": os.getenv("PARSER_ENABLE_WEAPON_FIRES", "false"),
        "-enable-high-volume-events": os.getenv("PARSER_ENABLE_HIGH_VOLUME", "false"),
        "-enable-player-states": os.getenv("PARSER_ENABLE_PLAYER_STATES", "true"),
        "-enable-team-states": os.getenv("PARSER_ENABLE_TEAM_STATES", "true"),
        "-enable-economy-events": os.getenv("PARSER_ENABLE_ECONOMY_EVENTS", "true"),
        "-enable-game-flow-events": os.getenv("PARSER_ENABLE_GAME_FLOW_EVENTS", "false"),
        "-enable-player-events": os.getenv("PARSER_ENABLE_PLAYER_EVENTS", "true"),
        "-pretty": os.getenv("PARSER_ENABLE_PRETTY", "false"),
        "-verbose": os.getenv("PARSER_VERBOSE", "false"),
    }
    for flag, value in feature_flags.items():
        if value.lower() == "true":
            cmd.append(flag)

    print(f"Running parser: {' '.join(cmd)}", file=sys.stderr)
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=int(os.getenv("PARSER_TIMEOUT", "600")),
    )
    if result.returncode != 0:
        print(f"Parser stdout: {result.stdout}", file=sys.stderr)
        print(f"Parser stderr: {result.stderr}", file=sys.stderr)
        raise RuntimeError(f"Parser failed with exit code {result.returncode}")

    print("Parser completed successfully", file=sys.stderr)


def collect_output_files(local_dir: Path, output_format: str) -> Tuple[List[Path], List[Path]]:
    """Collect parser artifacts for JSON/Parquet outputs."""
    json_files: List[Path] = []
    parquet_files: List[Path] = []

    if output_format in ("json", "both"):
        json_files = sorted(local_dir.glob("*.json"))
        if not json_files:
            raise RuntimeError(f"No JSON files found in {local_dir}")

    if output_format in ("parquet", "both"):
        parquet_files = sorted(local_dir.glob("*.parquet"))
        if not parquet_files:
            raise RuntimeError(f"No Parquet files found in {local_dir}")

    return json_files, parquet_files


def main():
    """Main execution flow."""
    start_time = time.time()
    work_dir: Path | None = None

    try:
        demo_file_path = str(os.getenv("DEMO_FILE_PATH") or "").strip()
        match_id = str(os.getenv("MATCH_ID") or "").strip()
        local_output_dir = str(os.getenv("LOCAL_OUTPUT_DIR") or "").strip()
        parser_binary = os.getenv("PARSER_BINARY", "/opt/parser/parser.exe")
        parser_output_format = resolve_output_format()

        if not demo_file_path:
            raise ValueError("DEMO_FILE_PATH environment variable required")
        if not match_id:
            raise ValueError("MATCH_ID environment variable required")
        if not local_output_dir:
            raise ValueError("LOCAL_OUTPUT_DIR environment variable required")

        source_demo_path = Path(demo_file_path)
        if not source_demo_path.exists():
            raise FileNotFoundError(f"Demo file does not exist: {source_demo_path}")
        if not source_demo_path.is_file():
            raise ValueError(f"DEMO_FILE_PATH must point to a file: {source_demo_path}")

        print("=== Parser Task Started ===", file=sys.stderr)
        print(f"Match ID: {match_id}", file=sys.stderr)
        print(f"Demo: {source_demo_path}", file=sys.stderr)
        print(f"Output dir: {local_output_dir}", file=sys.stderr)
        print(f"Parser output format: {parser_output_format}", file=sys.stderr)

        dem_id = _safe_dem_id_from_path(source_demo_path)
        unique_suffix = uuid.uuid4().hex[:8]
        work_dir = TEMP_DIR / f"{match_id}_{dem_id}_{unique_suffix}"
        demo_path = work_dir / source_demo_path.name
        parser_output_dir = work_dir / "output"

        if work_dir.exists():
            shutil.rmtree(work_dir)
        work_dir.mkdir(parents=True, exist_ok=True)

        print(f"Copying local demo to work dir: {demo_path}", file=sys.stderr)
        shutil.copy2(source_demo_path, demo_path)

        run_parser(demo_path, parser_output_dir, match_id, parser_binary, parser_output_format)
        json_files, parquet_files = collect_output_files(parser_output_dir, parser_output_format)

        local_dest = Path(local_output_dir)
        local_dest.mkdir(parents=True, exist_ok=True)

        copied_count = 0
        if json_files:
            print(f"Copying {len(json_files)} JSON files to {local_dest}", file=sys.stderr)
            for json_file in json_files:
                dest_file = local_dest / json_file.name
                shutil.copy(json_file, dest_file)
                copied_count += 1
                print(f"Copied {json_file.name}", file=sys.stderr)
        if parquet_files:
            print(f"Copying {len(parquet_files)} Parquet files to {local_dest}", file=sys.stderr)
            for parquet_file in parquet_files:
                dest_file = local_dest / parquet_file.name
                shutil.copy(parquet_file, dest_file)
                copied_count += 1
                print(f"Copied {parquet_file.name}", file=sys.stderr)

        duration = time.time() - start_time
        result: Dict[str, object] = {
            "success": True,
            "match_id": match_id,
            "duration_seconds": round(duration, 2),
        }
        if json_files:
            result["local_json_path"] = str(local_dest)
            result["files_created"] = [f.name for f in json_files]
        if parquet_files:
            result["local_parquet_path"] = str(local_dest)
            result["parquet_files_created"] = [f.name for f in parquet_files]

        print(f"Local mode complete: {copied_count} files in {local_dest}", file=sys.stderr)
        write_result_file(result)
        print(json.dumps(result))
        sys.exit(0)

    except Exception as e:
        duration = time.time() - start_time
        error_result = {
            "success": False,
            "error": str(e),
            "error_type": type(e).__name__,
            "duration_seconds": round(duration, 2),
        }
        write_result_file(error_result)
        print(f"ERROR: {e}", file=sys.stderr)
        print(json.dumps(error_result))
        sys.exit(1)
    finally:
        if work_dir and work_dir.exists():
            try:
                shutil.rmtree(work_dir)
            except Exception as cleanup_exc:
                print(f"WARNING: failed to cleanup work dir {work_dir}: {cleanup_exc}", file=sys.stderr)


if __name__ == "__main__":
    main()
