"""Offline unit tests for gold_pipeline.pinned_reads.

CI-safe: no S3, no DuckDB, no deltalake — heavy imports inside
``pinned_reads`` are lazy, so these tests exercise only the pure logic
(identifier/version validation, path/bucket resolution, probe-SQL selection,
canonical serialization, manifest schema validation). The networked paths
(enumeration, snapshot_entry, register_pinned_table) are exercised for real
by the determinism double-run evidence, not here.

Written as ``unittest.TestCase`` (Wave B review F6): gold-tests.yml runs
``python -m unittest discover``, which collects ZERO tests from pytest-style
module-level functions. ``unittest.TestCase`` is collected by BOTH runners —
unittest in CI and pytest locally.
"""

from __future__ import annotations

import contextlib
import os
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Iterator

GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

from gold_pipeline import pinned_reads  # noqa: E402

LAKE_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "contract-bucket",
    "OVH_S3_REGION": "waw",
}


@contextlib.contextmanager
def _patched_env(
    set_vars: dict[str, str] | None = None,
    del_vars: tuple[str, ...] = (),
) -> Iterator[None]:
    """set/del env vars and restore the prior state (monkeypatch stand-in)."""
    touched = list(del_vars) + list(set_vars or {})
    old = {key: os.environ.get(key) for key in touched}
    try:
        for key in del_vars:
            os.environ.pop(key, None)
        for key, value in (set_vars or {}).items():
            os.environ[key] = value
        yield
    finally:
        for key, value in old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


# ---------------------------------------------------------------------------
# Identifier / version validation
# ---------------------------------------------------------------------------


class TestValidateIdentifier(unittest.TestCase):
    def test_accepts_snake_case(self) -> None:
        for name in ["dim_team", "gold_trades", "a", "t1_2"]:
            with self.subTest(name=name):
                self.assertEqual(pinned_reads.validate_identifier(name), name)

    def test_rejects_unsafe(self) -> None:
        for name in [
            "",
            "Dim_Team",
            "1table",
            "dim team",
            "dim-team",
            "dim.team",
            "dim/team",
            "a'; DROP TABLE x; --",
            "*",
        ]:
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    pinned_reads.validate_identifier(name)


class TestValidateVersion(unittest.TestCase):
    def test_accepts_zero_and_positive(self) -> None:
        self.assertEqual(pinned_reads.validate_version(0), 0)
        self.assertEqual(pinned_reads.validate_version(145), 145)

    def test_rejects_non_int_and_negative(self) -> None:
        for version in [True, False, -1, 1.5, "3", None]:
            with self.subTest(version=version):
                with self.assertRaises(ValueError):
                    pinned_reads.validate_version(version)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Bucket / prefix / path resolution
# ---------------------------------------------------------------------------


class TestBucketAndPathResolution(unittest.TestCase):
    def test_pinned_read_bucket_uses_env(self) -> None:
        with _patched_env({**LAKE_ENV, "OVH_S3_BUCKET": "env-bucket"}):
            self.assertEqual(pinned_reads.pinned_read_bucket(), "env-bucket")

    def test_pinned_read_bucket_blank_env_has_no_default(self) -> None:
        with _patched_env({**LAKE_ENV, "OVH_S3_BUCKET": "   "}):
            with self.assertRaisesRegex(Exception, "OVH_S3_BUCKET"):
                pinned_reads.pinned_read_bucket()

    def test_pinned_read_bucket_unset_has_no_default(self) -> None:
        without_bucket = {k: v for k, v in LAKE_ENV.items() if k != "OVH_S3_BUCKET"}
        with _patched_env(without_bucket, del_vars=("OVH_S3_BUCKET",)):
            with self.assertRaisesRegex(Exception, "OVH_S3_BUCKET"):
                pinned_reads.pinned_read_bucket()

    def test_layer_prefix_defaults(self) -> None:
        with _patched_env(del_vars=("GOLD_PREFIX", "GOLD_V2_PREFIX")):
            self.assertEqual(pinned_reads.layer_prefix("gold"), "warehouse/gold")
            self.assertEqual(pinned_reads.layer_prefix("gold_v2"), "warehouse/gold_v2")

    def test_layer_prefix_rejects_unknown_layer(self) -> None:
        with self.assertRaises(ValueError):
            pinned_reads.layer_prefix("silver")

    def test_pinned_delta_path_legacy_layer(self) -> None:
        with _patched_env({**LAKE_ENV, "OVH_S3_BUCKET": "bkt"}, del_vars=("GOLD_PREFIX",)):
            self.assertEqual(
                pinned_reads.pinned_delta_path("dim_team"),
                "s3://bkt/warehouse/gold/dim_team",
            )

    def test_pinned_delta_path_gold_v2_layer(self) -> None:
        with _patched_env({**LAKE_ENV, "OVH_S3_BUCKET": "bkt"}, del_vars=("GOLD_V2_PREFIX",)):
            self.assertEqual(
                pinned_reads.pinned_delta_path("smoke_window_terminal", layer="gold_v2"),
                "s3://bkt/warehouse/gold_v2/smoke_window_terminal",
            )

    def test_pinned_delta_path_validates_table_name(self) -> None:
        with self.assertRaises(ValueError):
            pinned_reads.pinned_delta_path("../escape")


# ---------------------------------------------------------------------------
# Canonical probe SQL + serialization
# ---------------------------------------------------------------------------


class TestCanonicalProbeAndSerialization(unittest.TestCase):
    def test_canonical_probe_sql_grouped_when_match_date_present(self) -> None:
        sql = pinned_reads.canonical_probe_sql(["a", "match_date", "b"])
        self.assertIn("GROUP BY match_date", sql)
        self.assertIn("ORDER BY match_date", sql)

    def test_canonical_probe_sql_count_only_without_match_date(self) -> None:
        sql = pinned_reads.canonical_probe_sql(["team_id", "team_name"])
        self.assertEqual(sql, pinned_reads.COUNT_PROBE_SQL)
        self.assertNotIn("GROUP BY", sql)

    def test_canonical_result_bytes_deterministic_and_type_visible(self) -> None:
        import datetime as dt

        rows = [(dt.date(2026, 8, 12), 25), (dt.date(2026, 8, 13), 30)]
        first = pinned_reads.canonical_result_bytes(rows)
        self.assertEqual(first, pinned_reads.canonical_result_bytes(list(rows)))
        # A date must never serialize identically to its bare string form.
        self.assertNotEqual(
            first, pinned_reads.canonical_result_bytes([("2026-08-12", 25)])
        )


# ---------------------------------------------------------------------------
# Manifest validation / round-trip
# ---------------------------------------------------------------------------


def _synthetic_manifest() -> dict:
    return {
        "manifest_schema_version": pinned_reads.MANIFEST_SCHEMA_VERSION,
        "generated_at_utc": "2026-08-19T00:00:00+00:00",
        "generator": "test",
        "layers": {
            "gold": {
                "prefix": "warehouse/gold",
                "frozen": True,
                "tables": {
                    "dim_team": {
                        "delta_version": 145,
                        "row_count": 749,
                        "max_match_date": None,
                    },
                    "gold_trades": {
                        "delta_version": 12,
                        "row_count": 0,
                        "max_match_date": "2026-08-14",
                    },
                },
            }
        },
    }


class TestManifest(unittest.TestCase):
    def test_committed_manifest_is_valid_and_names_no_bucket_or_location(self) -> None:
        pins = Path(__file__).resolve().parents[1] / "models" / "marts" / "gold_v2" / "pins"
        manifest = pinned_reads.load_manifest(pins / "parity_snapshot_manifest.json")
        self.assertEqual(
            set(manifest), {"manifest_schema_version", "generated_at_utc", "generator", "layers"}
        )
        for _layer, _table, entry in pinned_reads.iter_manifest_tables(manifest):
            self.assertEqual(set(entry), {"delta_version", "row_count", "max_match_date"})

    def test_validate_manifest_accepts_synthetic(self) -> None:
        self.assertTrue(pinned_reads.validate_manifest(_synthetic_manifest()))

    def test_validate_manifest_rejects_shape_defects(self) -> None:
        mutators = [
            lambda m: m.update(manifest_schema_version=999),
            lambda m: m.update(generator=""),
            lambda m: m.update(layers={}),
            lambda m: m["layers"]["gold"]["tables"]["dim_team"].update(delta_version=True),
            lambda m: m["layers"]["gold"]["tables"]["dim_team"].update(delta_version=-1),
            lambda m: m["layers"]["gold"]["tables"]["dim_team"].update(row_count=-5),
            lambda m: m["layers"]["gold"]["tables"]["dim_team"].update(max_match_date=20260814),
            lambda m: m["layers"]["gold"].update(tables={}),
        ]
        for i, mutate in enumerate(mutators):
            with self.subTest(mutator=i):
                manifest = _synthetic_manifest()
                mutate(manifest)
                with self.assertRaises(ValueError):
                    pinned_reads.validate_manifest(manifest)

    def test_manifest_write_load_round_trip(self) -> None:
        manifest = _synthetic_manifest()
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "pins" / "manifest.json"
            pinned_reads.write_manifest(manifest, out)
            loaded = pinned_reads.load_manifest(out)
            self.assertEqual(loaded, manifest)
            # Canonical serialization: sorted keys + trailing newline.
            raw = out.read_bytes()
            self.assertTrue(raw.endswith(b"\n"))
            self.assertEqual(raw, pinned_reads.manifest_json_bytes(manifest))

    def test_iter_manifest_tables_sorted(self) -> None:
        seen = [
            (layer, name)
            for layer, name, _ in pinned_reads.iter_manifest_tables(_synthetic_manifest())
        ]
        self.assertEqual(seen, [("gold", "dim_team"), ("gold", "gold_trades")])


if __name__ == "__main__":
    unittest.main()
