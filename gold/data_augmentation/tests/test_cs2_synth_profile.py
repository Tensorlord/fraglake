from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import duckdb

from data_augmentation.cs2_synth import profile as profile_module
from data_augmentation.cs2_synth.profile import (
    DuckDBQueryClient,
    profile_gold,
    write_profile_artifacts,
)
from data_augmentation.cs2_synth.schema import EXPECTED_GOLD_TABLES, SchemaContractError
from data_augmentation.cs2_synth.writers import stable_json_dumps


class _FakeGoldQueryClient:
    def __init__(self, *, missing_table: str | None = None):
        self.expected_tables = [
            table for table in EXPECTED_GOLD_TABLES if table != missing_table
        ]
        self.columns = []
        ordinal = 1
        for table in EXPECTED_GOLD_TABLES:
            table_columns = [
                {
                    "table_name": table,
                    "column_name": "match_id",
                    "ordinal_position": 1,
                    "data_type": "bigint",
                    "is_nullable": "NO",
                },
                {
                    "table_name": table,
                    "column_name": "map_name",
                    "ordinal_position": 2,
                    "data_type": "varchar",
                    "is_nullable": "YES",
                },
            ]
            if table == "gold_player_position_samples":
                table_columns.append(
                    {
                        "table_name": table,
                        "column_name": "sample_offset_seconds",
                        "ordinal_position": 3,
                        "data_type": "integer",
                        "is_nullable": "NO",
                    }
                )
            self.columns.extend(table_columns)
            ordinal += 1
        self.sql: list[str] = []

    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        self.sql.append(sql)
        if "information_schema.tables" in sql:
            return [{"table_name": table} for table in self.expected_tables]
        if "information_schema.columns" in sql:
            return [
                row for row in self.columns if row["table_name"] in self.expected_tables
            ]
        if "COUNT(*) AS row_count" in sql:
            return [{"row_count": 3}]
        if "GROUP BY" in sql and "map_name" in sql:
            return [{"value": "mirage", "count": 2}, {"value": "nuke", "count": 1}]
        return [
            {
                "match_id__null_count": 0,
                "match_id__distinct_count": 3,
                "match_id__min": 100,
                "match_id__max": 102,
                "match_id__avg": 101.0,
                "match_id__stddev_pop": 0.816,
                "match_id__p25": 100.5,
                "match_id__p50": 101.0,
                "match_id__p75": 101.5,
                "map_name__null_count": 0,
                "map_name__distinct_count": 2,
                "map_name__min": "mirage",
                "map_name__max": "nuke",
                "sample_offset_seconds__null_count": 0,
                "sample_offset_seconds__distinct_count": 3,
                "sample_offset_seconds__min": 10,
                "sample_offset_seconds__max": 40,
                "sample_offset_seconds__avg": 25.0,
                "sample_offset_seconds__stddev_pop": 12.247,
                "sample_offset_seconds__p25": 10.0,
                "sample_offset_seconds__p50": 25.0,
                "sample_offset_seconds__p75": 40.0,
            }
        ]


class Cs2SynthProfileTests(unittest.TestCase):
    def test_profile_fails_when_expected_table_is_missing(self) -> None:
        client = _FakeGoldQueryClient(missing_table="gold_weapon_usage")

        with self.assertRaisesRegex(SchemaContractError, "gold_weapon_usage"):
            profile_gold(catalog="main", schema_name="gold", query_client=client)

    def test_profile_covers_all_tables_and_schema_contract_column_order(self) -> None:
        client = _FakeGoldQueryClient()

        profile = profile_gold(catalog="main", schema_name="gold", query_client=client)

        self.assertEqual(sorted(profile["tables"]), list(EXPECTED_GOLD_TABLES))
        contract = profile["schema_contract"]
        position_contract = contract["tables"]["gold_player_position_samples"]
        self.assertEqual(
            position_contract["column_order"],
            ["match_id", "map_name", "sample_offset_seconds"],
        )
        match_id = position_contract["columns"][0]
        self.assertEqual(match_id["python_type"], "int")
        self.assertEqual(match_id["pandas_dtype"], "Int64")
        self.assertEqual(match_id["arrow_type"], "int64")
        map_metrics = profile["tables"]["gold_player_position_samples"]["columns"]["map_name"]
        self.assertEqual(
            map_metrics["categorical_values"],
            [{"value": "mirage", "count": 2}, {"value": "nuke", "count": 1}],
        )

    def test_profile_artifact_is_stable_for_identical_query_results(self) -> None:
        first = profile_gold(
            catalog="main",
            schema_name="gold",
            query_client=_FakeGoldQueryClient(),
        )
        second = profile_gold(
            catalog="main",
            schema_name="gold",
            query_client=_FakeGoldQueryClient(),
        )

        self.assertEqual(stable_json_dumps(first), stable_json_dumps(second))

    def test_profile_writer_emits_profile_and_adjacent_schema_contract(self) -> None:
        profile = profile_gold(
            catalog="main",
            schema_name="gold",
            query_client=_FakeGoldQueryClient(),
        )
        with tempfile.TemporaryDirectory() as tmp:
            profile_path, contract_path = write_profile_artifacts(
                profile,
                out=Path(tmp) / "profile.json",
            )

            self.assertTrue(profile_path.exists())
            self.assertTrue(contract_path.exists())
            self.assertEqual(contract_path.name, "profile.schema_contract.json")

    def test_profile_runs_against_a_real_duckdb_connection(self) -> None:
        connection = duckdb.connect()
        connection.execute("CREATE SCHEMA gold")
        for table in EXPECTED_GOLD_TABLES:
            extra = ", sample_offset_seconds INTEGER" if table == "gold_player_position_samples" else ""
            extra_values = ", 10" if extra else ""
            connection.execute(f"CREATE TABLE gold.{table} (match_id BIGINT, map_name VARCHAR{extra})")
            connection.execute(
                f"INSERT INTO gold.{table} VALUES (100, 'mirage'{extra_values}), "
                f"(101, 'mirage'{extra_values}), (102, 'nuke'{extra_values})"
            )

        profile = profile_gold(
            catalog="main",
            schema_name="gold",
            query_client=DuckDBQueryClient(connection),
        )

        samples = profile["tables"]["gold_player_position_samples"]
        self.assertEqual(samples["row_count"], 3)
        match_id = samples["columns"]["match_id"]
        self.assertEqual(match_id["sql_type"], "BIGINT")
        self.assertEqual(match_id["python_type"], "int")
        self.assertEqual((match_id["min"], match_id["max"]), (100, 102))
        self.assertEqual(match_id["distribution"]["p50"], 101.0)
        self.assertEqual(
            samples["columns"]["map_name"]["categorical_values"],
            [{"value": "mirage", "count": 2}, {"value": "nuke", "count": 1}],
        )

    def test_profile_reports_a_table_missing_from_duckdb(self) -> None:
        connection = duckdb.connect()
        connection.execute("CREATE SCHEMA gold")
        for table in EXPECTED_GOLD_TABLES:
            if table != "gold_weapon_usage":
                connection.execute(f"CREATE TABLE gold.{table} (match_id BIGINT)")

        with self.assertRaisesRegex(SchemaContractError, "gold_weapon_usage"):
            profile_gold(
                catalog="main",
                schema_name="gold",
                query_client=DuckDBQueryClient(connection),
            )


class _ViewRegistrationConnection:
    """Stands in for the lake connection: `fail` maps table name -> error to raise."""

    def __init__(self, fail: dict[str, Exception]):
        self.fail = fail
        self.registered: list[str] = []

    def execute(self, sql: str) -> None:
        if not sql.startswith("CREATE OR REPLACE VIEW"):
            return
        for table, error in self.fail.items():
            if f'"{table}"' in sql:
                raise error
        self.registered.append(sql)


class Cs2SynthFromLakeTests(unittest.TestCase):
    def _from_lake(self, fail: dict[str, Exception]) -> _ViewRegistrationConnection:
        connection = _ViewRegistrationConnection(fail)
        with (
            mock.patch.object(profile_module.LakeSettings, "from_environment"),
            mock.patch.object(profile_module, "lake_connect", return_value=connection),
            mock.patch.object(profile_module, "scan_path", side_effect=lambda _s, key: f"s3://b/{key}"),
        ):
            DuckDBQueryClient.from_lake(schema_name="gold")
        return connection

    def test_missing_delta_table_is_left_unregistered(self) -> None:
        missing = duckdb.IOException(
            "IO Error: DeltaKernel InvalidTableLocationError (28): Invalid table location: "
            'Path does not exist: "s3://b/warehouse/gold/gold_weapon_usage/".'
        )

        connection = self._from_lake({"gold_weapon_usage": missing})

        self.assertEqual(len(connection.registered), len(EXPECTED_GOLD_TABLES) - 1)

    def test_unreachable_or_forbidden_lake_is_not_reported_as_a_missing_table(self) -> None:
        forbidden = duckdb.IOException(
            "IO Error: DeltaKernel ObjectStoreError (8): Error interacting with object store: "
            "Generic S3 error: Error performing GET s3://b/x/_delta_log/_last_checkpoint - HTTP error 403"
        )

        with self.assertRaises(SchemaContractError) as raised:
            self._from_lake({"gold_weapon_usage": forbidden})

        message = str(raised.exception)
        self.assertIn("gold_weapon_usage", message)
        self.assertIn("IOException", message)
        self.assertIn("ObjectStoreError", message)
        self.assertIn("lake access failure", message)
        self.assertNotIn("403", message)


if __name__ == "__main__":
    unittest.main()
