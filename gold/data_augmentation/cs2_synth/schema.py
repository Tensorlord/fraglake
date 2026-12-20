from __future__ import annotations

from dataclasses import asdict, dataclass
import re
from typing import Any, Iterable, Mapping


EXPECTED_GOLD_TABLES: tuple[str, ...] = tuple(
    sorted(
        (
            "gold_clutch_events",
            "gold_damage_sources",
            "gold_economy_round",
            "gold_match_player_summary",
            "gold_match_team_summary",
            "gold_objective_events",
            "gold_opening_duels",
            "gold_player_position_samples",
            "gold_player_round_stats",
            "gold_round_timeline_summary",
            "gold_team_round_stats",
            "gold_trades",
            "gold_utility_impact",
            "gold_weapon_usage",
        )
    )
)


class SchemaContractError(ValueError):
    """Raised when the observed gold schema does not match the expected surface."""


@dataclass(frozen=True)
class ColumnContract:
    name: str
    ordinal_position: int
    sql_type: str
    nullable: bool
    python_type: str
    pandas_dtype: str
    arrow_type: str

    @classmethod
    def from_information_schema(cls, row: Mapping[str, Any]) -> "ColumnContract":
        sql_type = str(row["data_type"])
        return cls(
            name=str(row["column_name"]),
            ordinal_position=int(row["ordinal_position"]),
            sql_type=sql_type,
            nullable=str(row.get("is_nullable", "YES")).upper() == "YES",
            python_type=python_type_for_sql_type(sql_type),
            pandas_dtype=pandas_dtype_for_sql_type(sql_type),
            arrow_type=arrow_type_for_sql_type(sql_type),
        )


def validate_expected_tables(
    available_tables: Iterable[str],
    expected_tables: Iterable[str] = EXPECTED_GOLD_TABLES,
) -> None:
    available = set(available_tables)
    expected = set(expected_tables)
    missing = sorted(expected - available)
    if missing:
        raise SchemaContractError(
            "Missing expected gold table(s): " + ", ".join(missing)
        )


def build_schema_contract(
    *,
    catalog: str,
    schema_name: str,
    column_rows: Iterable[Mapping[str, Any]],
    expected_tables: Iterable[str] = EXPECTED_GOLD_TABLES,
) -> dict[str, Any]:
    expected = tuple(sorted(expected_tables))
    columns_by_table: dict[str, list[ColumnContract]] = {table: [] for table in expected}

    for row in column_rows:
        table_name = str(row["table_name"])
        if table_name not in columns_by_table:
            continue
        columns_by_table[table_name].append(ColumnContract.from_information_schema(row))

    missing_columns = [table for table, columns in columns_by_table.items() if not columns]
    if missing_columns:
        raise SchemaContractError(
            "No column metadata found for expected gold table(s): "
            + ", ".join(missing_columns)
        )

    tables: dict[str, Any] = {}
    for table_name in expected:
        ordered_columns = sorted(
            columns_by_table[table_name],
            key=lambda column: (column.ordinal_position, column.name),
        )
        tables[table_name] = {
            "columns": [asdict(column) for column in ordered_columns],
            "column_order": [column.name for column in ordered_columns],
        }

    return {
        "artifact_type": "cs2_synth.schema_contract",
        "version": 2,
        "source": {"catalog": catalog, "schema": schema_name},
        "expected_tables": list(expected),
        "tables": tables,
    }


_INTEGER_TYPES = frozenset(
    {
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "hugeint",
        "utinyint",
        "usmallint",
        "uinteger",
        "ubigint",
        "uhugeint",
    }
)


def python_type_for_sql_type(data_type: str) -> str:
    base = _base_type(data_type)
    if base in _INTEGER_TYPES:
        return "int"
    if base in {"real", "float", "double", "decimal"}:
        return "float"
    if base == "boolean":
        return "bool"
    if base == "date":
        return "datetime.date"
    if base.startswith("timestamp"):
        return "datetime.datetime"
    if base == "time":
        return "datetime.time"
    if base in {"varbinary", "blob"}:
        return "bytes"
    if base == "array":
        return "list"
    if base in {"map", "row", "struct"}:
        return "dict"
    return "str"


def pandas_dtype_for_sql_type(data_type: str) -> str:
    base = _base_type(data_type)
    if base in _INTEGER_TYPES:
        return "Int64"
    if base in {"real", "float", "double", "decimal"}:
        return "Float64"
    if base == "boolean":
        return "boolean"
    if base in {"date", "time"} or base.startswith("timestamp"):
        return "datetime64[ns]"
    if base in {"varbinary", "blob"}:
        return "object"
    if base in {"array", "map", "row", "struct"}:
        return "object"
    return "string"


def arrow_type_for_sql_type(data_type: str) -> str:
    base = _base_type(data_type)
    if base in _INTEGER_TYPES:
        return "int64"
    if base in {"real", "float", "double"}:
        return "double"
    if base == "decimal":
        return "decimal128"
    if base == "boolean":
        return "bool"
    if base == "date":
        return "date32"
    if base.startswith("timestamp"):
        return "timestamp[us]"
    if base == "time":
        return "time64[us]"
    if base in {"varbinary", "blob"}:
        return "binary"
    if base == "array":
        return "list"
    if base == "map":
        return "map"
    if base in {"row", "struct"}:
        return "struct"
    return "string"


def is_numeric_type(data_type: str) -> bool:
    return _base_type(data_type) in _INTEGER_TYPES | {"real", "float", "double", "decimal"}


def is_comparable_type(data_type: str) -> bool:
    base = _base_type(data_type)
    return (
        is_numeric_type(data_type)
        or base in {"varchar", "char", "date", "time"}
        or base.startswith("timestamp")
    )


def is_categorical_type(data_type: str) -> bool:
    return _base_type(data_type) in {"varchar", "char", "boolean"}


def _base_type(data_type: str) -> str:
    normalized = data_type.strip().lower()
    if normalized.endswith("]"):
        return "array"
    match = re.match(r"([a-z]+)", normalized)
    return match.group(1) if match else normalized
