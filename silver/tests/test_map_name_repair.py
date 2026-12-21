import sys
from pathlib import Path

import duckdb
import pytest

from silver.pipeline import map_name_repair
from silver.pipeline.config_loader import load_config
from silver.pipeline.map_name_repair import (
    MAP_NAME_REPAIR_REFERENCE_TABLE,
    ensure_shared_map_package_path,
    expand_maps_played_rows,
    register_map_name_repair_reference,
)

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def _config():
    return load_config(str(PIPELINE_DIR / "config_local.yaml"))


def test_expand_maps_played_rows_accepts_common_postgres_shapes():
    rows = expand_maps_played_rows(
        [
            (2391508, ["Inferno", "Dust2", "muke"]),
            (2392000, '["Mirage", "Nuke"]'),
            (2392001, "{Ancient,Vertigo}"),
        ],
        _config(),
    )

    assert rows == [
        (2391508, 1, "Inferno", "inferno"),
        (2391508, 2, "Dust2", "dust"),
        (2392000, 1, "Mirage", "mirage"),
        (2392000, 2, "Nuke", "nuke"),
        (2392001, 1, "Ancient", "ancient"),
        (2392001, 2, "Vertigo", "vertigo"),
    ]


def test_register_map_name_repair_reference_skips_missing_dsn_in_non_strict_mode(monkeypatch):
    monkeypatch.delenv("IDENTITY_RESOLUTION_POSTGRES_DSN", raising=False)
    config = _config()
    config.map_name_repair.postgres_dsn = ""
    con = duckdb.connect(":memory:")
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT 2391508::BIGINT AS match_id
"""
    )

    stats = register_map_name_repair_reference(con, config, "source_view")

    assert stats["skipped"] is True
    assert stats["reason"] == "missing_dsn:IDENTITY_RESOLUTION_POSTGRES_DSN"
    assert con.execute(f"SELECT COUNT(*) FROM {MAP_NAME_REPAIR_REFERENCE_TABLE}").fetchone()[0] == 0


def test_register_map_name_repair_reference_raises_missing_dsn_in_strict_mode(monkeypatch):
    monkeypatch.delenv("IDENTITY_RESOLUTION_POSTGRES_DSN", raising=False)
    config = _config()
    config.map_name_repair.postgres_dsn = ""
    config.map_name_repair.strict = True
    con = duckdb.connect(":memory:")
    con.execute(
        """
CREATE OR REPLACE TEMP VIEW source_view AS
SELECT 2391508::BIGINT AS match_id
"""
    )

    with pytest.raises(RuntimeError, match="map_name_repair_failed:missing_dsn"):
        register_map_name_repair_reference(con, config, "source_view")


def test_ensure_shared_map_package_path_adds_existing_env_path_and_absent_is_safe(tmp_path, monkeypatch):
    package_root = tmp_path / "shared"
    (package_root / "cs_data_pipeline").mkdir(parents=True)

    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(package_root))
    added = ensure_shared_map_package_path()
    assert added == str(package_root.resolve())
    assert str(package_root.resolve()) in sys.path

    # When the configured env path is missing and the parent-walk finds no package
    # directory (anchored outside the checkout here), the helper returns None
    # instead of raising or resolving to some other path.
    monkeypatch.setattr(map_name_repair, "__file__", str(tmp_path / "silver" / "pipeline" / "map_name_repair.py"))
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(tmp_path / "missing"))
    assert ensure_shared_map_package_path() is None
