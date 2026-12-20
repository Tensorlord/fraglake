"""
DuckDB SQL building blocks for complex Parquet/Delta types.

Provides functions that return SQL expression strings for:
  - MAP<VARCHAR, BIGINT>  (inventory snapshots)
  - STRUCT / nested fields (player positions)
  - LIST<STRUCT>          (weapons array in player_states)

All functions return plain SQL strings safe to embed inside a SELECT or CTE.
"""

from __future__ import annotations

import ast
import re
from typing import Dict, Optional


# ---------------------------------------------------------------------------
# MAP helpers
# ---------------------------------------------------------------------------

def map_remove_key_sql(col: str, key_to_remove: str) -> str:
    """Return a DuckDB SQL expression that removes *key_to_remove* from a MAP column.

    Works on MAP(VARCHAR, BIGINT) columns.  Returns NULL if the column is NULL.
    """
    return (
        f"CASE WHEN {col} IS NULL THEN NULL "
        f"ELSE map_from_entries(list_filter(map_entries({col}), e -> e.key != '{key_to_remove}')) "
        f"END"
    )


def map_remove_knife_sql(col: str) -> str:
    """Remove knife (key '405') from a MAP<VARCHAR, BIGINT> inventory column."""
    return map_remove_key_sql(col, "405")


def map_ids_to_names_sql(
    col: str,
    mapping_dict: Dict[int, str],
    skip_ids: tuple = (405,),
) -> str:
    """Return a DuckDB SQL expression that maps integer ID keys to name keys.

    Transforms MAP<VARCHAR, BIGINT> (weapon IDs → counts) into
    MAP<VARCHAR, BIGINT> (weapon names → counts).  Keys not found in
    *mapping_dict* are kept as-is.  IDs in *skip_ids* are excluded.
    """
    cases: list[str] = []
    for k, v in sorted(mapping_dict.items()):
        if k in skip_ids:
            continue
        escaped = v.replace("'", "''")
        cases.append(f"WHEN CAST(e.key AS INTEGER) = {k} THEN '{escaped}'")

    case_sql = " ".join(cases)
    return (
        f"CASE WHEN {col} IS NULL THEN NULL "
        f"ELSE map_from_entries(list_transform(map_entries({col}), "
        f"e -> {{key: CASE {case_sql} ELSE e.key END, value: e.value}}"
        f")) END"
    )


# ---------------------------------------------------------------------------
# STRUCT / LIST helpers
# ---------------------------------------------------------------------------

def weapons_array_to_json_sql(inventory_struct_col: str) -> str:
    """Convert player_states inventory STRUCT to a JSON string (knife removed).

    Bronze type: inventory STRUCT(has_defuse BOOLEAN, weapons LIST(STRUCT(...)))
    Silver type: inventory VARCHAR  (JSON array of weapon structs)

    Args:
        inventory_struct_col: column name of the inventory STRUCT (e.g. ``inventory``)
    """
    return (
        f"CASE WHEN {inventory_struct_col} IS NULL THEN NULL "
        f"ELSE to_json(list_filter({inventory_struct_col}.weapons, w -> w.name != 'Knife')) "
        f"END"
    )


def weapons_list_to_json_sql(weapons_list_col: str) -> str:
    """Convert a weapons LIST column to JSON after removing Knife entries."""
    return (
        f"CASE WHEN {weapons_list_col} IS NULL THEN NULL "
        f"ELSE to_json(list_filter({weapons_list_col}, w -> w.name != 'Knife')) "
        f"END"
    )


# ---------------------------------------------------------------------------
# CASE WHEN builder (for enum columns)
# ---------------------------------------------------------------------------

def build_case_when_sql(
    source_col: str,
    mapping_dict: Dict[int, str],
    default: str = "NULL",
) -> str:
    """Build ``CASE source_col WHEN k THEN 'v' … ELSE default END`` SQL.

    Args:
        source_col: Column name to switch on.
        mapping_dict: Integer → string mapping.
        default: Value for ELSE branch.  Use ``"NULL"`` for a SQL NULL.
    """
    if not mapping_dict:
        return f"CAST({default} AS VARCHAR)" if default != "NULL" else "NULL"

    cases = []
    for k, v in sorted(mapping_dict.items()):
        escaped = v.replace("'", "''")
        cases.append(f"WHEN {k} THEN '{escaped}'")
    case_sql = " ".join(cases)
    else_sql = f"'{default}'" if default not in ("NULL", None) else "NULL"
    return f"CASE {source_col} {case_sql} ELSE {else_sql} END"


# ---------------------------------------------------------------------------
# Spark col()-expression → DuckDB SQL converter
# ---------------------------------------------------------------------------

def spark_expr_to_sql(expr_str: str) -> Optional[str]:
    """Best-effort conversion of a simple Spark ``col()``-based expression to DuckDB SQL.

    Handles: ``col("x")``, ``lit("v")``, ``lit(n)``, ``lit(True/False)``,
    Python ``==``, ``&``, ``|``, ``~col``.

    Returns ``None`` if the expression contains ``when(`` / ``.otherwise(`` chains
    that require per-entity handling.
    """
    stripped = expr_str.strip()

    # Detect unsupported when/otherwise chains
    if "when(" in stripped or ".when(" in stripped or ".otherwise(" in stripped:
        return None

    result = stripped
    # col("field") → field
    result = re.sub(r'col\("([^"]+)"\)', r'\1', result)
    # lit("value") → 'value'
    result = re.sub(r'lit\("([^"]+)"\)', r"'\1'", result)
    # lit(True) / lit(False)
    result = result.replace("lit(True)", "TRUE").replace("lit(False)", "FALSE")
    # lit(number)
    result = re.sub(r"lit\((\d+(?:\.\d+)?)\)", r"\1", result)
    # Python == → SQL =
    result = result.replace("==", "=")
    # ~word → NOT word
    result = re.sub(r"~(\w+)", r"NOT \1", result)
    # Python & → AND, | → OR
    result = result.replace(" & ", " AND ").replace(" | ", " OR ")

    return result.strip()


def strip_sql_line_comments(sql: str) -> str:
    """Remove ``-- ...`` line comments, leaving ``--`` inside single-quoted literals alone.

    A multi-line condition from the config may carry comments; once its lines are joined
    into one, a comment would swallow the rest of the condition.
    """
    lines = []
    for line in sql.splitlines():
        in_literal = False
        cut = len(line)
        i = 0
        while i < len(line):
            char = line[i]
            if char == "'":
                in_literal = not in_literal
            elif not in_literal and line.startswith("--", i):
                cut = i
                break
            i += 1
        lines.append(line[:cut])
    return "\n".join(lines)


def spark_filter_to_sql(condition: str) -> str:
    """Translate a narrow Spark-style boolean filter expression to DuckDB SQL.

    Leaves SQL-native conditions unchanged. Supports only the subset currently
    used in config-driven data-quality filters.
    """
    stripped = strip_sql_line_comments(condition).strip()
    if not stripped:
        return stripped

    result = stripped
    uses_spark_syntax = 'col("' in result or ".isin(" in result

    def _replace_isin(match: re.Match[str]) -> str:
        field_name = match.group(1)
        values_expr = match.group(2)
        try:
            parsed_values = ast.literal_eval(values_expr)
        except Exception as exc:
            raise ValueError(f"Unsupported .isin() values: {values_expr}") from exc
        if not isinstance(parsed_values, (list, tuple)):
            raise ValueError(f".isin() expects a list/tuple literal, got: {values_expr}")

        rendered_values = []
        for value in parsed_values:
            if isinstance(value, str):
                escaped = value.replace("'", "''")
                rendered_values.append(f"'{escaped}'")
            elif isinstance(value, bool):
                rendered_values.append("TRUE" if value else "FALSE")
            elif value is None:
                rendered_values.append("NULL")
            else:
                rendered_values.append(str(value))
        return f"{field_name} IN ({', '.join(rendered_values)})"

    result = re.sub(r'col\("([^"]+)"\)\.isin\((\[[^\)]*\])\)', _replace_isin, result)
    result = re.sub(r"col\('([^']+)'\)\.isin\((\[[^\)]*\])\)", _replace_isin, result)
    result = re.sub(r'col\("([^"]+)"\)', r"\1", result)
    result = re.sub(r"col\('([^']+)'\)", r"\1", result)

    result = result.replace("True", "TRUE").replace("False", "FALSE")
    result = result.replace("==", "=")
    result = re.sub(r"(?<![<>=!])!(?!=)", "NOT ", result)
    result = result.replace("!=", "<>")
    result = re.sub(r"~\s*\(", "NOT (", result)
    result = re.sub(r"~\s*([A-Za-z_][A-Za-z0-9_\.]*)", r"NOT \1", result)
    result = result.replace("&", " AND ")
    result = result.replace("|", " OR ")
    result = re.sub(r"\s+", " ", result).strip()

    if 'col("' in result or "col('" in result or ".isin(" in result or re.search(r"\.\w+\(", result):
        raise ValueError(f"Unsupported Spark filter syntax: {condition}")

    if uses_spark_syntax and result == stripped:
        raise ValueError(f"Unsupported Spark filter syntax: {condition}")

    return result
