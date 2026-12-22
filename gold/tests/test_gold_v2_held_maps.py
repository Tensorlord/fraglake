"""held_maps — the list of the held maps gold_v2 publishes, and what the leakage check leaves out.

A held match (a player without an HLTV identity) has an ``unresolved_player`` row in
``silver.dq_rejected_maps`` for every map. Gold publishes it; ``held_maps`` lists those maps,
every one of the lake whatever the run's window, and each run rewrites the table as a whole.
Two runs may write the same prefix at once: neither fails, and the table left behind holds what
its last writer read. The dashboards' leakage check does not count held maps. That a held map
with another rejection reason stays excluded from the facts is pinned on the key models
(``test_rejected_maps.py``).

Silver and the table are local Delta tables: delta-rs refuses a stale commit there as it does on
the object store.
"""

from __future__ import annotations

import datetime
import importlib.util
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

from gold_pipeline import delta_writer  # noqa: E402
from gold_pipeline import held_maps as held_maps_source  # noqa: E402

GOLD_V2_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
LEAKAGE_VIEW = (
    GOLD_ROOT.parent
    / "dashboards" / "sql" / "evidence_views_duckdb" / "gold_powerbi"
    / "v_semantic_rejected_map_leakage.sql"
)

HELD = "unresolved_player"
# (match_id, map_partition, match_date, rejection_reason)
LAKE_ROWS = [
    (1, 1, "2026-04-01", HELD),
    (2, 1, "2026-04-05", HELD),
    (2, 2, "2026-04-05", HELD),
    (2, 2, "2026-04-05", "foreign_demo"),
    (3, 1, "2026-04-05", "no_usable_round"),
    (4, 1, "2026-05-10", HELD),
]
ALL_HELD = [
    (1, 1, "2026-04-01"),
    (2, 1, "2026-04-05"),
    (2, 2, "2026-04-05"),
    (4, 1, "2026-05-10"),
]
NONE_HELD = [(3, 1, "2026-04-05", "no_usable_round")]
HELD_MAPS_COLUMNS = {"match_id": "long", "map_partition": "long", "match_date": "date"}


class _StubDbt:
    def config(self, **_kwargs) -> None:
        return None


def _load_held_maps_model():
    path = GOLD_V2_DIR / "held_maps.py"
    spec = importlib.util.spec_from_file_location("_held_maps_model", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Lake:
    """A local silver ``dq_rejected_maps`` and the held_maps table gold writes from it."""

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.silver = root / "silver" / "dq_rejected_maps"
        self.held_maps_path = (root / "gold_v2" / "held_maps").as_posix()
        self.module = _load_held_maps_model()
        self.con = duckdb.connect(":memory:")
        monkeypatch.setattr(self.module, "get_storage_options", lambda: {})
        monkeypatch.setattr(
            held_maps_source, "silver_delta_path", lambda table: (root / "silver" / table).as_posix()
        )
        monkeypatch.setattr(delta_writer.time, "sleep", lambda _seconds: None)
        monkeypatch.setenv("HELD_MAPS_DELTA_PATH", self.held_maps_path)
        monkeypatch.delenv("GOLD_SCHEMA_EVOLUTION", raising=False)

    def set_rejected(self, rows: list[tuple]) -> None:
        write_deltalake(
            str(self.silver),
            pa.table(
                {
                    "match_id": pa.array([r[0] for r in rows], pa.int64()),
                    "map_partition": pa.array([r[1] for r in rows], pa.int64()),
                    "match_date": pa.array(
                        [datetime.date.fromisoformat(r[2]) for r in rows], pa.date32()
                    ),
                    "rejection_reason": pa.array([r[3] for r in rows], pa.string()),
                }
            ),
            partition_by=["match_date"],
            mode="overwrite",
        )

    def run(self) -> None:
        """What one gold run does for held_maps."""
        self.module.model(_StubDbt(), self.con)

    def read(self):
        return held_maps_source.read_held_maps(self.con)

    def replace(self, read_rows) -> None:
        delta_writer.replace_gold_table(
            read_rows, self.held_maps_path, storage_options={}, model_name="held_maps"
        )

    def held_maps(self) -> list[tuple]:
        table = DeltaTable(self.held_maps_path).to_pyarrow_table()
        return sorted(
            (row["match_id"], row["map_partition"], row["match_date"].isoformat())
            for row in table.to_pylist()
        )

    def columns(self) -> dict[str, str]:
        schema = DeltaTable(self.held_maps_path).schema()
        return {field.name: field.type.type for field in schema.fields}


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scratch_gold_v2_bucket: str):
    built = Lake(tmp_path, monkeypatch)
    yield built
    built.con.close()


def test_a_one_day_window_lists_every_held_map_of_the_lake(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DBT_WINDOW_START_DATE", "2026-04-05")
    monkeypatch.setenv("DBT_WINDOW_END_DATE", "2026-04-05")
    lake.set_rejected(LAKE_ROWS)
    lake.run()
    assert lake.held_maps() == ALL_HELD
    assert lake.columns() == HELD_MAPS_COLUMNS


def test_every_run_replaces_the_whole_list(lake: Lake) -> None:
    lake.set_rejected(LAKE_ROWS)
    lake.run()
    # Matches 1 and 4 are released, match 5 is held.
    lake.set_rejected(
        [r for r in LAKE_ROWS if r[0] not in (1, 4)] + [(5, 1, "2026-04-09", HELD)]
    )
    lake.run()
    assert lake.held_maps() == [
        (2, 1, "2026-04-05"),
        (2, 2, "2026-04-05"),
        (5, 1, "2026-04-09"),
    ]


def test_without_a_held_map_the_table_is_written_with_its_schema(lake: Lake) -> None:
    lake.set_rejected(NONE_HELD)
    lake.run()
    assert lake.held_maps() == []
    assert lake.columns() == HELD_MAPS_COLUMNS


def test_the_last_release_empties_the_list(lake: Lake) -> None:
    lake.set_rejected(LAKE_ROWS)
    lake.run()
    lake.set_rejected(NONE_HELD)
    lake.run()
    assert lake.held_maps() == []
    assert lake.columns() == HELD_MAPS_COLUMNS


@pytest.mark.parametrize(
    "before",
    [
        pytest.param(None, id="no-table-yet"),
        pytest.param(NONE_HELD, id="empty-table"),
        pytest.param([(9, 1, "2026-03-01", HELD)], id="table-with-rows"),
    ],
)
def test_a_run_that_loses_to_another_reads_again(lake: Lake, before: list[tuple] | None) -> None:
    if before is not None:
        lake.set_rejected(before)
        lake.run()
    # This run reads first; then a match is held and another run writes the newer list.
    lake.set_rejected(LAKE_ROWS)
    reads = []

    def read_then_another_run_writes():
        rows = lake.read()
        reads.append(rows.num_rows)
        if len(reads) == 1:
            lake.set_rejected(LAKE_ROWS + [(5, 1, "2026-04-09", HELD)])
            lake.replace(lake.read)
        return rows

    lake.replace(read_then_another_run_writes)

    # It did not fail, did not keep its first rows and did not add to the other run's.
    assert reads == [len(ALL_HELD), len(ALL_HELD) + 1]
    assert lake.held_maps() == sorted(ALL_HELD + [(5, 1, "2026-04-09")])


def test_the_leakage_view_does_not_count_held_maps() -> None:
    # The committed DuckDB view (generated from the source SQL), over local tables.
    view = LEAKAGE_VIEW.read_text(encoding="utf-8")
    scan = "delta_scan('s3://${OVH_S3_BUCKET}/silver/dq_rejected_maps')"
    assert view.count(scan) == 1
    marts = (
        "fact_opening_duel", "fact_clutch", "fact_pistol_followup", "fact_position_sample",
        "fact_trade", "fact_map_outcome", "fact_match_player", "fact_match_team",
        "fact_economy_round", "dim_team_identity", "dim_player_identity",
    )
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE SCHEMA gold_v2")
        for mart in marts:
            con.execute(f"CREATE TABLE gold_v2.{mart} (match_id BIGINT, map_partition BIGINT)")
        # Maps in a mart: (2, 1) is held only, (2, 2) held and foreign, (3, 1) rejected.
        con.execute("INSERT INTO gold_v2.fact_trade VALUES (2, 1), (2, 2), (3, 1)")
        con.execute(
            "CREATE TABLE rejected (match_id BIGINT, map_partition BIGINT, rejection_reason VARCHAR)"
        )
        con.executemany(
            "INSERT INTO rejected VALUES (?, ?, ?)", [(r[0], r[1], r[3]) for r in LAKE_ROWS]
        )
        for statement in view.replace(scan, "rejected").split(";"):
            if statement.strip():
                con.execute(statement)
        leaked = con.execute(
            "SELECT CAST(match_id AS BIGINT), map_partition FROM "
            "gold_powerbi.v_semantic_rejected_map_leakage ORDER BY 1, 2"
        ).fetchall()
    finally:
        con.close()
    assert leaked == [(2, 2), (3, 1)]
