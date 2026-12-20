from __future__ import annotations

import argparse
import re
from pathlib import Path
from typing import Any, Iterable, Mapping, Protocol

import duckdb
from cs_platform_common.lake_access import (
    LakeSettings,
    connect as lake_connect,
    scan_path,
    sql_string_literal,
)

from .config import ConfigError, load_config, merge_cli_overrides
from .schema import (
    EXPECTED_GOLD_TABLES,
    SchemaContractError,
    build_schema_contract,
    is_categorical_type,
    is_comparable_type,
    is_numeric_type,
    validate_expected_tables,
)
from .writers import write_json_artifact


GOLD_LAKE_PREFIX = "warehouse/gold"

# Artifact version of the profile `profile_gold` writes. Version 1 is the
# built-in prior profile of `generate.default_profile` (no column metrics);
# version 2 is a profile measured from the lake: per-column `sql_type` and
# metrics plus the embedded schema contract.
PROFILE_ARTIFACT_VERSION = 2

# DuckDB's delta extension reports a Delta table that does not exist as an
# IOException carrying one of these markers; any other IOException (403,
# unreachable endpoint, timeout) is a lake access failure, not a missing table.
_DELTA_TABLE_NOT_FOUND_MARKERS = (
    "InvalidTableLocationError",
    "Path does not exist",
    "No such file",
    "NoSuchKey",
)


class QueryClient(Protocol):
    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        ...


class DuckDBQueryClient:
    """Query client over a DuckDB connection."""

    def __init__(self, connection: duckdb.DuckDBPyConnection):
        self.connection = connection

    @classmethod
    def from_lake(
        cls,
        *,
        schema_name: str,
        gold_prefix: str = GOLD_LAKE_PREFIX,
        expected_tables: Iterable[str] = EXPECTED_GOLD_TABLES,
    ) -> "DuckDBQueryClient":
        """Open the OVH lake and expose each gold Delta table as `<schema>.<table>`.

        A Delta table that does not exist is left unregistered so `profile_gold`
        reports it through `SchemaContractError` as a missing table. Any other
        failure (forbidden, unreachable endpoint, bad credentials) raises
        `SchemaContractError` naming the table and the exception type.
        """
        settings = LakeSettings.from_environment()
        connection = lake_connect(settings, extensions=("delta",))
        schema_ident = _quote_identifier(schema_name)
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_ident}")
        for table_name in expected_tables:
            path = scan_path(settings, f"{gold_prefix}/{table_name}")
            try:
                connection.execute(
                    f"CREATE OR REPLACE VIEW {schema_ident}.{_quote_identifier(table_name)} AS "
                    f"SELECT * FROM delta_scan({sql_string_literal(path)})"
                )
            except duckdb.Error as exc:
                if _is_delta_table_not_found(exc):
                    continue
                raise SchemaContractError(
                    f"Could not register {schema_name}.{table_name}: "
                    f"{_describe_lake_error(exc)}; this is a lake access failure, "
                    "not a missing table."
                ) from exc
        return cls(connection)

    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        cursor = self.connection.execute(sql)
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def _is_delta_table_not_found(error: duckdb.Error) -> bool:
    message = str(error)
    return isinstance(error, duckdb.IOException) and any(
        marker in message for marker in _DELTA_TABLE_NOT_FOUND_MARKERS
    )


def _describe_lake_error(error: duckdb.Error) -> str:
    """Exception type plus the delta kernel error kind; never the message body."""
    kind = re.search(r"DeltaKernel \w+", str(error))
    return type(error).__name__ + (f" ({kind.group(0)})" if kind else "")


def profile_gold(
    *,
    catalog: str,
    schema_name: str,
    query_client: QueryClient,
    expected_tables: Iterable[str] = EXPECTED_GOLD_TABLES,
    categorical_limit: int = 50,
) -> dict[str, Any]:
    expected = tuple(sorted(expected_tables))
    table_rows = query_client.fetch_all(_tables_sql(schema_name))
    available_tables = sorted(str(row["table_name"]) for row in table_rows)
    validate_expected_tables(available_tables, expected)

    column_rows = query_client.fetch_all(_columns_sql(schema_name, expected))
    contract = build_schema_contract(
        catalog=catalog,
        schema_name=schema_name,
        column_rows=column_rows,
        expected_tables=expected,
    )

    profile_tables: dict[str, Any] = {}
    for table_name in expected:
        table_contract = contract["tables"][table_name]
        columns = table_contract["columns"]
        row_count = _fetch_row_count(query_client, schema_name, table_name)
        metrics = _fetch_column_metrics(
            query_client,
            schema_name,
            table_name,
            columns,
            row_count,
        )
        _attach_categorical_values(
            query_client,
            schema_name,
            table_name,
            columns,
            metrics,
            categorical_limit,
        )
        profile_tables[table_name] = {
            "row_count": row_count,
            "columns": metrics,
        }

    return {
        "artifact_type": "cs2_synth.profile",
        "version": PROFILE_ARTIFACT_VERSION,
        "source": {"catalog": catalog, "schema": schema_name},
        "expected_tables": list(expected),
        "schema_contract": contract,
        "tables": profile_tables,
    }


def write_profile_artifacts(
    profile: Mapping[str, Any],
    *,
    out: str | Path,
    schema_contract_out: str | Path | None = None,
) -> tuple[Path, Path]:
    profile_path = write_json_artifact(out, profile)
    contract_path = (
        Path(schema_contract_out)
        if schema_contract_out is not None
        else profile_path.with_name(f"{profile_path.stem}.schema_contract.json")
    )
    write_json_artifact(contract_path, profile["schema_contract"])
    return profile_path, contract_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m data_augmentation.cs2_synth.profile",
        description="Profile the current CS2 gold tables with DuckDB over the OVH lake.",
    )
    parser.add_argument("--config", help="Optional JSON/YAML synthetic generator config.")
    parser.add_argument("--catalog", default=None, help="Catalog label recorded in the artifacts.")
    parser.add_argument("--schema", dest="schema_name", default=None, help="Schema name for the registered gold views.")
    parser.add_argument("--out", required=True, help="Profile JSON artifact path.")
    parser.add_argument(
        "--schema-contract-out",
        default=None,
        help="Optional schema contract JSON path. Defaults beside --out.",
    )
    parser.add_argument(
        "--categorical-limit",
        type=int,
        default=50,
        help="Maximum top values recorded for categorical columns.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.categorical_limit <= 0:
        parser.error("--categorical-limit must be greater than zero")

    try:
        config = merge_cli_overrides(
            load_config(args.config),
            catalog=args.catalog,
            schema=args.schema_name,
        )
        query_client = DuckDBQueryClient.from_lake(schema_name=config.schema)
        profile = profile_gold(
            catalog=config.catalog,
            schema_name=config.schema,
            query_client=query_client,
            categorical_limit=args.categorical_limit,
        )
        profile_path, contract_path = write_profile_artifacts(
            profile,
            out=args.out,
            schema_contract_out=args.schema_contract_out,
        )
    except (ConfigError, SchemaContractError, ValueError, RuntimeError, duckdb.Error) as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")

    print(f"Wrote profile artifact: {profile_path}")
    print(f"Wrote schema contract artifact: {contract_path}")
    return 0


def _fetch_row_count(
    query_client: QueryClient,
    schema_name: str,
    table_name: str,
) -> int:
    rows = query_client.fetch_all(
        "SELECT COUNT(*) AS row_count "
        f"FROM {_qualified_table(schema_name, table_name)}"
    )
    if not rows:
        raise SchemaContractError(f"Could not fetch row count for {table_name}.")
    return int(rows[0]["row_count"])


def _fetch_column_metrics(
    query_client: QueryClient,
    schema_name: str,
    table_name: str,
    columns: list[Mapping[str, Any]],
    row_count: int,
) -> dict[str, Any]:
    sql = _column_metrics_sql(schema_name, table_name, columns)
    rows = query_client.fetch_all(sql)
    aggregate_row = rows[0] if rows else {}
    metrics: dict[str, Any] = {}
    for column in columns:
        name = str(column["name"])
        sql_type = str(column["sql_type"])
        null_count = int(aggregate_row.get(f"{name}__null_count") or 0)
        column_metrics: dict[str, Any] = {
            "sql_type": sql_type,
            "python_type": column["python_type"],
            "pandas_dtype": column["pandas_dtype"],
            "arrow_type": column["arrow_type"],
            "null_count": null_count,
            "null_rate": _safe_rate(null_count, row_count),
            "distinct_count": _optional_int(aggregate_row.get(f"{name}__distinct_count")),
        }
        if is_comparable_type(sql_type):
            column_metrics["min"] = aggregate_row.get(f"{name}__min")
            column_metrics["max"] = aggregate_row.get(f"{name}__max")
        if is_numeric_type(sql_type):
            column_metrics["distribution"] = {
                "avg": aggregate_row.get(f"{name}__avg"),
                "stddev_pop": aggregate_row.get(f"{name}__stddev_pop"),
                "p25": aggregate_row.get(f"{name}__p25"),
                "p50": aggregate_row.get(f"{name}__p50"),
                "p75": aggregate_row.get(f"{name}__p75"),
            }
        metrics[name] = column_metrics
    return metrics


def _attach_categorical_values(
    query_client: QueryClient,
    schema_name: str,
    table_name: str,
    columns: list[Mapping[str, Any]],
    metrics: dict[str, Any],
    categorical_limit: int,
) -> None:
    for column in columns:
        name = str(column["name"])
        if not is_categorical_type(str(column["sql_type"])):
            continue
        rows = query_client.fetch_all(
            _categorical_values_sql(schema_name, table_name, name, categorical_limit)
        )
        normalized = [
            {"value": row.get("value"), "count": int(row.get("count", 0))}
            for row in rows
        ]
        normalized.sort(key=lambda item: (-item["count"], str(item["value"])))
        metrics[name]["categorical_values"] = normalized


def _tables_sql(schema_name: str) -> str:
    return (
        "SELECT table_name "
        "FROM information_schema.tables "
        f"WHERE table_schema = {_quote_literal(schema_name)} "
        "AND table_type IN ('BASE TABLE', 'VIEW') "
        "ORDER BY table_name"
    )


def _columns_sql(schema_name: str, table_names: Iterable[str]) -> str:
    names = ", ".join(_quote_literal(table) for table in sorted(table_names))
    return (
        "SELECT table_name, column_name, ordinal_position, data_type, is_nullable "
        "FROM information_schema.columns "
        f"WHERE table_schema = {_quote_literal(schema_name)} "
        f"AND table_name IN ({names}) "
        "ORDER BY table_name, ordinal_position"
    )


def _column_metrics_sql(
    schema_name: str,
    table_name: str,
    columns: list[Mapping[str, Any]],
) -> str:
    expressions: list[str] = []
    for column in columns:
        name = str(column["name"])
        sql_type = str(column["sql_type"])
        ident = _quote_identifier(name)
        expressions.append(f"count_if({ident} IS NULL) AS {_quote_identifier(name + '__null_count')}")
        expressions.append(f"approx_count_distinct({ident}) AS {_quote_identifier(name + '__distinct_count')}")
        if is_comparable_type(sql_type):
            expressions.append(f"min({ident}) AS {_quote_identifier(name + '__min')}")
            expressions.append(f"max({ident}) AS {_quote_identifier(name + '__max')}")
        if is_numeric_type(sql_type):
            numeric_expr = f"CAST({ident} AS double)"
            expressions.append(f"avg({numeric_expr}) AS {_quote_identifier(name + '__avg')}")
            expressions.append(
                f"stddev_pop({numeric_expr}) AS {_quote_identifier(name + '__stddev_pop')}"
            )
            expressions.append(
                f"approx_quantile({numeric_expr}, 0.25) AS {_quote_identifier(name + '__p25')}"
            )
            expressions.append(
                f"approx_quantile({numeric_expr}, 0.50) AS {_quote_identifier(name + '__p50')}"
            )
            expressions.append(
                f"approx_quantile({numeric_expr}, 0.75) AS {_quote_identifier(name + '__p75')}"
            )
    return (
        "SELECT\n  "
        + ",\n  ".join(expressions)
        + f"\nFROM {_qualified_table(schema_name, table_name)}"
    )


def _categorical_values_sql(
    schema_name: str,
    table_name: str,
    column_name: str,
    limit: int,
) -> str:
    ident = _quote_identifier(column_name)
    return (
        f"SELECT {ident} AS value, COUNT(*) AS count "
        f"FROM {_qualified_table(schema_name, table_name)} "
        f"WHERE {ident} IS NOT NULL "
        f"GROUP BY {ident} "
        "ORDER BY count DESC, value ASC "
        f"LIMIT {limit}"
    )


def _qualified_table(schema_name: str, table_name: str) -> str:
    return ".".join(_quote_identifier(part) for part in (schema_name, table_name))


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _safe_rate(numerator: int, denominator: int) -> float:
    if denominator <= 0:
        return 0.0
    return round(numerator / denominator, 6)


def _optional_int(value: Any) -> int | None:
    return None if value is None else int(value)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
