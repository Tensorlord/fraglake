from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from .dataset_validation import REQUIRED_COLUMNS


def stable_json_dumps(payload: Any) -> str:
    return json.dumps(
        payload,
        default=_json_default,
        indent=2,
        sort_keys=True,
        separators=(",", ": "),
    ) + "\n"


def write_json_artifact(path: str | Path, payload: Any) -> Path:
    artifact_path = Path(path)
    artifact_path.parent.mkdir(parents=True, exist_ok=True)
    artifact_path.write_text(stable_json_dumps(payload), encoding="utf-8")
    return artifact_path


def write_table_records(
    output_dir: str | Path,
    table_records: dict[str, list[dict[str, Any]]],
    *,
    output_format: str = "parquet",
) -> dict[str, str]:
    if output_format != "parquet":
        raise ValueError("Only parquet output is supported.")

    import pandas as pd

    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    written: dict[str, str] = {}
    for table_name, records in sorted(table_records.items()):
        required = REQUIRED_COLUMNS.get(table_name, set())
        observed = set(records[0]) if records else set()
        columns = sorted(required | observed)
        frame = pd.DataFrame(records, columns=columns)
        path = root / f"{table_name}.parquet"
        frame.to_parquet(path, index=False)
        written[table_name] = str(path)
    return written


def _json_default(value: Any) -> Any:
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")
