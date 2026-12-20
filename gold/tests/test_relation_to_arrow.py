"""relation_to_arrow — deadlock-safe replacement for rel.arrow().read_all().

DuckDB 1.5.5 intermittently deadlocks (worker threads parked in futex, zero
sockets) when a query result is delivered via the Arrow output path. The
helper in gold_pipeline.delta_writer fetches tuples via rel.fetchall() (which
does not trigger the deadlock) and rebuilds the Arrow table with an explicit
schema derived from the relation's DuckDB column types.

These tests pin:
  * schema identity vs .arrow().read_all() for every mapped DuckDB type
  * content identity (values, nulls) vs .arrow().read_all()
  * the empty-result edge case
  * loud failure (RuntimeError) on unmapped types — never silent drift
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gold_pipeline.delta_writer import (  # noqa: E402
    _pa_type_from_duckdb,
    relation_to_arrow,
)


# ---------------------------------------------------------------------------
# _pa_type_from_duckdb: type mapping
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "duckdb_type,expected",
    [
        ("BOOLEAN", pa.bool_()),
        ("INTEGER", pa.int32()),
        ("BIGINT", pa.int64()),
        ("DOUBLE", pa.float64()),
        ("VARCHAR", pa.string()),
        ("DATE", pa.date32()),
        ("TIMESTAMP", pa.timestamp("us")),
        ("TIMESTAMP WITH TIME ZONE", pa.timestamp("us", tz="UTC")),
        ("TIME", pa.time64("us")),
        ("DECIMAL(10,2)", pa.decimal128(10, 2)),
        ("DECIMAL(38,0)", pa.decimal128(38, 0)),
        ("HUGEINT", pa.decimal128(38, 0)),
    ],
)
def test_type_mapping(duckdb_type: str, expected: pa.DataType) -> None:
    assert _pa_type_from_duckdb(duckdb_type) == expected


def test_array_type_mapping() -> None:
    assert _pa_type_from_duckdb("VARCHAR[]") == pa.list_(pa.string())
    assert _pa_type_from_duckdb("INTEGER[]") == pa.list_(pa.int32())


def test_unmapped_type_raises_loudly() -> None:
    with pytest.raises(RuntimeError, match="unmapped DuckDB type"):
        _pa_type_from_duckdb("STRUCT(a INTEGER)")


def test_array_column_matches_arrow_path() -> None:
    con = duckdb.connect()
    sql = """
        SELECT ARRAY['a','b']::VARCHAR[] AS c_arr_str,
               ARRAY[1,2,3]::INTEGER[] AS c_arr_int,
               CAST(NULL AS VARCHAR[]) AS c_arr_null
    """
    expected = con.sql(sql).arrow().read_all()
    actual = relation_to_arrow(con.sql(sql))
    assert actual.schema == expected.schema
    assert actual.to_pydict() == expected.to_pydict()


# ---------------------------------------------------------------------------
# relation_to_arrow: schema + content identity vs .arrow().read_all()
# ---------------------------------------------------------------------------
_SQL_ALL_TYPES = """
    SELECT
        CAST(1 AS BIGINT) AS c_bigint,
        CAST(2 AS INTEGER) AS c_int,
        CAST(3.5 AS DOUBLE) AS c_double,
        CAST('x' AS VARCHAR) AS c_varchar,
        DATE '2026-03-17' AS c_date,
        TIMESTAMP '2026-03-17 12:34:56' AS c_ts,
        CAST(true AS BOOLEAN) AS c_bool,
        CAST(NULL AS BIGINT) AS c_null_bigint,
        CAST(NULL AS VARCHAR) AS c_null_varchar
"""


def test_schema_and_content_match_arrow_path() -> None:
    con = duckdb.connect()
    expected = con.sql(_SQL_ALL_TYPES).arrow().read_all()
    actual = relation_to_arrow(con.sql(_SQL_ALL_TYPES))
    assert actual.schema == expected.schema
    assert actual.to_pydict() == expected.to_pydict()


def test_null_values_preserved() -> None:
    con = duckdb.connect()
    actual = relation_to_arrow(con.sql(_SQL_ALL_TYPES))
    assert actual.column("c_null_bigint")[0].as_py() is None
    assert actual.column("c_null_varchar")[0].as_py() is None


def test_empty_result_keeps_schema() -> None:
    con = duckdb.connect()
    expected = con.sql(f"{_SQL_ALL_TYPES} LIMIT 0").arrow().read_all()
    actual = relation_to_arrow(con.sql(f"{_SQL_ALL_TYPES} LIMIT 0"))
    assert actual.num_rows == 0
    assert actual.schema == expected.schema
