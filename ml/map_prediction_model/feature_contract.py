"""Feature schema parsing and strict parity validation helpers."""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pandas as pd


SCORING_FUNCTION_NAME = "hltv_ml.f_map_prediction_scoring_features"

SQL_INTEGER_TYPES = {
    "INT",
    "INT2",
    "INT4",
    "INT8",
    "INTEGER",
    "SMALLINT",
    "BIGINT",
}

SQL_NUMERIC_TYPES = {
    "NUMERIC",
    "DECIMAL",
    "REAL",
    "DOUBLE PRECISION",
    "FLOAT",
    "FLOAT4",
    "FLOAT8",
}

SQL_STRING_TYPES = {
    "TEXT",
    "VARCHAR",
    "CHARACTER VARYING",
    "CHAR",
    "CHARACTER",
}

SQL_DATETIME_TYPES = {
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP WITHOUT TIME ZONE",
}

SQL_BOOLEAN_TYPES = {"BOOLEAN", "BOOL"}


@dataclass(frozen=True)
class ColumnSchema:
    name: str
    sql_type: str


def _normalize_sql_type(sql_type: str) -> str:
    return " ".join(sql_type.strip().upper().split())


def _strip_sql_line_comments(sql_text: str) -> str:
    return re.sub(r"--.*?$", "", sql_text, flags=re.MULTILINE)


def _extract_returns_table_block(sql_text: str, function_name: str) -> str:
    clean = _strip_sql_line_comments(sql_text)
    pattern = re.compile(
        rf"""
        CREATE\s+OR\s+REPLACE\s+FUNCTION\s+{re.escape(function_name)}\s*
        \(.*?\)\s*
        RETURNS\s+TABLE\s*\(
          (?P<body>.*?)
        \)\s*
        LANGUAGE
        """,
        flags=re.IGNORECASE | re.DOTALL | re.VERBOSE,
    )
    match = pattern.search(clean)
    if not match:
        raise ValueError(f"Could not find RETURNS TABLE for function '{function_name}'.")
    return match.group("body")


def parse_returns_table_schema(sql_text: str, function_name: str = SCORING_FUNCTION_NAME) -> list[ColumnSchema]:
    block = _extract_returns_table_block(sql_text, function_name)
    out: list[ColumnSchema] = []

    for raw_line in block.splitlines():
        line = raw_line.strip().rstrip(",")
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) != 2:
            raise ValueError(f"Unexpected RETURNS TABLE line: '{raw_line.strip()}'")
        name, sql_type = parts
        out.append(ColumnSchema(name=name, sql_type=_normalize_sql_type(sql_type)))

    if not out:
        raise ValueError(f"No output columns parsed for function '{function_name}'.")
    return out


def load_returns_table_schema(sql_path: Path, function_name: str = SCORING_FUNCTION_NAME) -> list[ColumnSchema]:
    return parse_returns_table_schema(sql_path.read_text(encoding="utf-8"), function_name=function_name)


def scoring_feature_columns(schema: Sequence[ColumnSchema], excluded_columns: Iterable[str]) -> list[str]:
    excluded = set(excluded_columns)
    return [col.name for col in schema if col.name not in excluded]


def _split_select_items(select_block: str) -> list[str]:
    items: list[str] = []
    current: list[str] = []
    depth = 0
    in_single = False
    in_double = False
    i = 0

    while i < len(select_block):
        ch = select_block[i]
        nxt = select_block[i + 1] if i + 1 < len(select_block) else ""

        if ch == "'" and not in_double:
            current.append(ch)
            if in_single and nxt == "'":
                current.append(nxt)
                i += 2
                continue
            in_single = not in_single
            i += 1
            continue

        if ch == '"' and not in_single:
            in_double = not in_double
            current.append(ch)
            i += 1
            continue

        if not in_single and not in_double:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth = max(0, depth - 1)
            elif ch == "," and depth == 0:
                item = "".join(current).strip()
                if item:
                    items.append(item)
                current = []
                i += 1
                continue

        current.append(ch)
        i += 1

    tail = "".join(current).strip()
    if tail:
        items.append(tail)
    return items


def _extract_select_output_name(select_item: str) -> str:
    as_match = re.search(r"(?i)\bAS\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*$", select_item)
    if as_match:
        return as_match.group(1)

    tail_match = re.search(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*$", select_item.strip())
    if not tail_match:
        raise ValueError(f"Could not infer output column name from select item: '{select_item}'")
    return tail_match.group(1)


def load_top_level_select_output_columns(sql_path: Path, from_marker: str) -> list[str]:
    sql_text = _strip_sql_line_comments(sql_path.read_text(encoding="utf-8"))
    lower = sql_text.lower()
    marker_idx = lower.find(from_marker.lower())
    if marker_idx < 0:
        raise ValueError(f"Could not find from_marker '{from_marker}' in {sql_path}.")

    select_idx = lower.rfind("select", 0, marker_idx)
    if select_idx < 0:
        raise ValueError(f"Could not find SELECT before marker '{from_marker}' in {sql_path}.")

    select_block = sql_text[select_idx + len("select") : marker_idx]
    select_items = _split_select_items(select_block)
    if not select_items:
        raise ValueError(f"No select items parsed in {sql_path}.")
    return [_extract_select_output_name(item) for item in select_items]


def _sql_type_family(sql_type: str) -> str:
    t = _normalize_sql_type(sql_type)
    if t in SQL_INTEGER_TYPES or t in SQL_NUMERIC_TYPES:
        return "numeric"
    if t in SQL_STRING_TYPES:
        return "string"
    if t in SQL_DATETIME_TYPES:
        return "datetime"
    if t in SQL_BOOLEAN_TYPES:
        return "boolean"
    return "unknown"


def _is_numeric_object_series(series: pd.Series) -> bool:
    non_null = series.dropna()
    if non_null.empty:
        return True
    sample = non_null.iloc[:1000]
    return all(
        isinstance(v, (int, float, Decimal, np.integer, np.floating)) and not isinstance(v, bool) for v in sample
    )


def _is_string_object_series(series: pd.Series) -> bool:
    non_null = series.dropna()
    if non_null.empty:
        return True
    sample = non_null.iloc[:1000]
    return all(isinstance(v, str) for v in sample)


def _is_datetime_object_series(series: pd.Series) -> bool:
    non_null = series.dropna()
    if non_null.empty:
        return True
    sample = non_null.iloc[:1000]
    return all(isinstance(v, (pd.Timestamp, dt.datetime, dt.date, np.datetime64)) for v in sample)


def _is_bool_object_series(series: pd.Series) -> bool:
    non_null = series.dropna()
    if non_null.empty:
        return True
    sample = non_null.iloc[:1000]
    return all(isinstance(v, (bool, np.bool_)) for v in sample)


def _is_dtype_compatible(series: pd.Series, sql_type: str) -> bool:
    family = _sql_type_family(sql_type)
    if family == "unknown":
        return True
    if family == "numeric":
        return pd.api.types.is_numeric_dtype(series.dtype) or _is_numeric_object_series(series)
    if family == "string":
        return pd.api.types.is_string_dtype(series.dtype) or _is_string_object_series(series)
    if family == "datetime":
        return pd.api.types.is_datetime64_any_dtype(series.dtype) or _is_datetime_object_series(series)
    if family == "boolean":
        return pd.api.types.is_bool_dtype(series.dtype) or _is_bool_object_series(series)
    return True


def _validate_column_order(actual_columns: Sequence[str], expected_columns: Sequence[str], context: str) -> None:
    actual = list(actual_columns)
    expected = list(expected_columns)
    if actual == expected:
        return

    missing = [col for col in expected if col not in actual]
    extra = [col for col in actual if col not in expected]
    details: list[str] = []
    if missing:
        details.append(f"missing={missing}")
    if extra:
        details.append(f"extra={extra}")
    if not missing and not extra:
        details.append("column order differs")
    raise ValueError(f"{context} schema mismatch ({'; '.join(details)}).")


def validate_dataframe_against_schema(df: pd.DataFrame, schema: Sequence[ColumnSchema], context: str) -> None:
    expected_columns = [col.name for col in schema]
    _validate_column_order(df.columns.tolist(), expected_columns, context=context)

    for col in schema:
        if not _is_dtype_compatible(df[col.name], col.sql_type):
            raise ValueError(
                f"{context} dtype mismatch for '{col.name}': "
                f"expected SQL type '{col.sql_type}', pandas dtype '{df[col.name].dtype}'."
            )


def validate_required_feature_columns(
    actual_columns: Sequence[str],
    required_columns: Sequence[str],
    allowed_non_feature_columns: Iterable[str],
    context: str,
) -> None:
    actual = list(actual_columns)
    required = list(required_columns)
    allowed_non_features = set(allowed_non_feature_columns)

    if len(set(required)) != len(required):
        raise ValueError(f"{context} required feature list contains duplicates.")

    missing = [col for col in required if col not in actual]
    if missing:
        raise ValueError(f"{context} missing required features: {missing}.")

    extra = [col for col in actual if col not in required and col not in allowed_non_features]
    if extra:
        raise ValueError(f"{context} unexpected extra features: {extra}.")

    actual_feature_order = [col for col in actual if col in set(required)]
    if actual_feature_order != required:
        raise ValueError(
            f"{context} feature order mismatch. Expected {required}, got {actual_feature_order}."
        )
