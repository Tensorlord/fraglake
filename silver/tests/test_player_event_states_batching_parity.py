"""Per-day vs per-match batching parity test for PlayerEventStatesDuckDBPipeline.

The PR ``fix/player-event-states-oom`` reverts ``PlayerEventStatesDuckDBPipeline``
from ``_ArrowDayBatchEntityPipeline`` (one Arrow table per day) to
``_ArrowDayChunkedEntityPipeline`` (one Arrow table per match, flushed at 250k
rows) to prevent OOM on the 15 GiB box.  The revert is safe only because the
dedup result is *input-scoping-invariant*: scoping rows to a single match before
deduplication must produce the same surviving representative as scoping to the
whole day.

This test locks in that invariance **hermetically** (in-memory DuckDB, no MinIO,
no Delta, no network).

How it works
------------
* The real ``dedup_tiebreak`` / ``deduplication_keys`` / ``merge_sequence_by``
  config is loaded from the worktree's ``pipeline/config.yaml``, so any future
  config change that would break the invariance is automatically caught.
* A synthetic ``player_event_states`` table is built with two distinct matches on
  the same ``match_date``, each containing duplicate rows on the dedup key
  ``(match_id, map_partition, event_id, steam_id_64)`` so that dedup actually
  fires.  Rows are inserted in a shuffled order.
* The QUALIFY clause is produced by the real
  ``DuckDBBaseEntityPipeline._build_dedup_qualify()`` — the same code that runs
  in production.
* **Per-day simulation**: QUALIFY is applied to the full synthetic table (all
  matches at once, as in the per-day batch path).
* **Per-match simulation**: QUALIFY is applied once per distinct ``match_id``,
  results are unioned (as in the per-match chunked path, modulo the write step
  which is not exercised here).
* The two result sets are compared as sorted multisets (order-independent).

Scope / what this does NOT cover
---------------------------------
The test does not exercise Delta/Parquet writes, ``_run_chunked``, or MinIO.
It verifies only the dedup+transform SQL invariance that makes the revert
semantically safe — which is the load-bearing property the PR depends on.
"""

from __future__ import annotations

import os
import random
from typing import List, Tuple

import duckdb
import pytest

from silver.pipeline.config_loader import (
    BronzeConfig,
    DataQualityConfig,
    DeltaConfig,
    PostgresConfig,
    PipelineConfig,
    load_config,
)
from silver.pipeline.duckdb_base_pipeline import (
    DuckDBBaseEntityPipeline,
)

# ---------------------------------------------------------------------------
# Locate the real config.yaml relative to this test file so the test always
# reads the worktree's copy (conftest.py registers the worktree package alias).
# ---------------------------------------------------------------------------
_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_WORKTREE_ROOT = os.path.dirname(_THIS_DIR)
_CONFIG_YAML = os.path.join(_WORKTREE_ROOT, "pipeline", "config.yaml")

# ---------------------------------------------------------------------------
# Synthetic table schema — minimal columns for the dedup key + payload columns
# that will differ between duplicate rows (so the content-hash tiebreak has
# something to differentiate, and we can verify the correct winner is picked).
# ---------------------------------------------------------------------------
COLS = [
    "match_id",        # dedup key
    "map_partition",   # dedup key
    "event_id",        # dedup key
    "steam_id_64",     # dedup key
    "tick",            # merge_sequence_by
    "match_date",      # partition column (day grouping)
    "health",          # payload — differs between physical duplicates
    "armor",           # payload
]

CREATE_TABLE_DDL = """
CREATE TABLE pes_synthetic (
    match_id       BIGINT,
    map_partition  BIGINT,
    event_id       BIGINT,
    steam_id_64    BIGINT,
    tick           BIGINT,
    match_date     DATE,
    health         INTEGER,
    armor          INTEGER
)
"""

# ---------------------------------------------------------------------------
# Synthetic rows — one match_date, two matches (match_id 1 and 2).
# Each match has one duplicate pair on the dedup key (health/armor differ →
# content-hash tiebreak fires and picks the same survivor regardless of order)
# plus one unambiguous row (unique key, always survives).
# ---------------------------------------------------------------------------
#
# match_id=1, map_partition=1
ROW_M1_DUP_A = (1, 1, 100, 1111, 5000, "2026-01-15", 80, 50)   # duplicate pair A
ROW_M1_DUP_B = (1, 1, 100, 1111, 5000, "2026-01-15", 75, 45)   # duplicate pair B (same dedup key)
ROW_M1_SOLO  = (1, 1, 200, 2222, 6000, "2026-01-15", 90, 30)   # unique key, always survives

# match_id=2, map_partition=1
ROW_M2_DUP_A = (2, 1, 300, 3333, 7000, "2026-01-15", 60, 20)   # duplicate pair A
ROW_M2_DUP_B = (2, 1, 300, 3333, 7000, "2026-01-15", 55, 15)   # duplicate pair B (same dedup key)
ROW_M2_SOLO  = (2, 1, 400, 4444, 8000, "2026-01-15", 100, 0)   # unique key, always survives

ALL_ROWS = [
    ROW_M1_DUP_A, ROW_M1_DUP_B, ROW_M1_SOLO,
    ROW_M2_DUP_A, ROW_M2_DUP_B, ROW_M2_SOLO,
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load_pipeline(con: duckdb.DuckDBPyConnection) -> DuckDBBaseEntityPipeline:
    """Build a pipeline whose entity config is loaded from the REAL config.yaml."""
    config = load_config(_CONFIG_YAML)
    return DuckDBBaseEntityPipeline(con, config, "player_event_states")


def _create_table(con: duckdb.DuckDBPyConnection, rows: List[Tuple]) -> None:
    con.execute("DROP TABLE IF EXISTS pes_synthetic")
    con.execute(CREATE_TABLE_DDL)
    con.executemany("INSERT INTO pes_synthetic VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)


def _run_qualify(
    con: duckdb.DuckDBPyConnection, qualify: str, where: str = ""
) -> List[Tuple]:
    """Return deduplicated rows (all columns, sorted for order-independent compare)."""
    col_list = ", ".join(COLS)
    where_clause = f"WHERE {where} " if where else ""
    sql = (
        f"SELECT {col_list} FROM pes_synthetic "
        f"{where_clause}"
        f"QUALIFY {qualify} "
        f"ORDER BY {col_list}"
    )
    return con.execute(sql).fetchall()


# ---------------------------------------------------------------------------
# The parity test
# ---------------------------------------------------------------------------

def test_per_day_and_per_match_dedup_produce_identical_row_multiset():
    """Per-day (all-at-once) and per-match (scoped) dedup give the same rows.

    This is the load-bearing invariant that makes the _ArrowDayBatchEntityPipeline
    → _ArrowDayChunkedEntityPipeline revert in PlayerEventStatesDuckDBPipeline safe.
    """
    con = duckdb.connect(":memory:")
    pipeline = _load_pipeline(con)

    # Confirm we loaded the real keys from config (guards against misconfiguration).
    real_keys = pipeline.entity_config.deduplication_keys
    assert "match_id" in real_keys, f"dedup keys from config.yaml unexpected: {real_keys}"
    assert "event_id" in real_keys
    assert "steam_id_64" in real_keys
    assert pipeline.entity_config.dedup_tiebreak == ["__deterministic_content_hash__"], (
        f"Expected content-hash tiebreak but got: {pipeline.entity_config.dedup_tiebreak}"
    )

    # Build the QUALIFY clause from the real entity config.
    qualify = pipeline._build_dedup_qualify(COLS)
    assert "md5(concat_ws(" in qualify, "content-hash term missing from QUALIFY"

    # Insert rows in a shuffled order to test input-order independence.
    shuffled = list(ALL_ROWS)
    random.seed(42)
    random.shuffle(shuffled)
    _create_table(con, shuffled)

    # ---- Per-day simulation: dedup across ALL matches at once ----
    per_day_rows = _run_qualify(con, qualify)

    # ---- Per-match simulation: dedup each match independently, then union ----
    match_ids = sorted({r[0] for r in ALL_ROWS})
    per_match_parts: List[List[Tuple]] = []
    for mid in match_ids:
        rows = _run_qualify(con, qualify, where=f"match_id = {mid}")
        per_match_parts.extend(rows)
    # Sort the union for order-independent comparison.
    per_match_rows = sorted(per_match_parts)

    # ---- Assert the two multisets are identical ----
    if per_day_rows != per_match_rows:
        pytest.fail(
            "DIVERGENCE DETECTED: per-day and per-match dedup produce different rows.\n"
            f"Per-day   ({len(per_day_rows)} rows): {per_day_rows}\n"
            f"Per-match ({len(per_match_rows)} rows): {per_match_rows}"
        )

    # Sanity: we should have exactly 4 rows (2 per match; one dup pair collapsed).
    assert len(per_day_rows) == 4, (
        f"Expected 4 surviving rows (2 per match after dedup) but got {len(per_day_rows)}"
    )


def test_dedup_survivor_is_max_content_hash_row():
    """Assert the dedup QUALIFY picks the row with the MAXIMUM content hash.

    Design
    ------
    A single dedup group (5 rows) shares the full dedup key
    ``(match_id=99, map_partition=1, event_id=555, steam_id_64=99999)`` AND the
    same ``tick=1000``, so **the content-hash tiebreak is the sole discriminator**
    (``tick DESC`` is a pure tie across all five rows).

    The expected winner is identified by an **independent oracle** that computes
    ``md5(concat_ws(...))`` directly in a DuckDB query — it does NOT call
    ``_build_dedup_content_hash_term``.  The oracle derives the column list from
    the REAL entity config (so a config change is still caught), but builds the
    ``md5(concat_ws(...))`` expression itself.

    Sensitivity guarantee
    --------------------
    If ``_build_dedup_content_hash_term`` were replaced with a constant expression
    (e.g. ``"'x'"``) — the constant-tiebreak mutation described in the PR review —
    DuckDB's QUALIFY would pick an arbitrary row from the five-row tie, not the
    max-hash row.  With 5 distinct-payload rows inserted in shuffled order, the
    probability that an arbitrary survivor matches the max-hash row is ≤ 1/5.
    The test asserts the exact winning payload, so any non-max survivor causes it
    to FAIL deterministically.
    """
    con = duckdb.connect(":memory:")
    pipeline = _load_pipeline(con)

    # ------------------------------------------------------------------
    # Step 1: derive the hash-column list from the real config
    # (mirrors _build_dedup_content_hash_term's logic, but computed HERE).
    # _DEDUP_CONTENT_HASH_IGNORE_COLUMNS = ("ingest_date",) per production code.
    # We apply the same ignore-set to our fixture column set.
    # ------------------------------------------------------------------
    IGNORE_COLS = set(pipeline._DEDUP_CONTENT_HASH_IGNORE_COLUMNS)
    # Use COLS (the fixture column set) as the "available_columns" universe,
    # minus any ignored columns — exactly what production passes to the term builder.
    hash_cols = sorted(col for col in COLS if col not in IGNORE_COLS)
    assert hash_cols, "No columns remain after applying ignore-list; check COLS / IGNORE_COLS"
    # Confirm the expected sorted column order (snapshot check so a rename is loud):
    assert hash_cols == ["armor", "event_id", "health", "map_partition",
                         "match_date", "match_id", "steam_id_64", "tick"], (
        f"Hash column list changed unexpectedly: {hash_cols}"
    )

    # ------------------------------------------------------------------
    # Step 2: build the independent reference hash expression.
    # This is the oracle — it matches production semantics but is NOT
    # routed through _build_dedup_content_hash_term, so a mutation there
    # cannot make this oracle agree with a broken production term.
    # ------------------------------------------------------------------
    cast_exprs = ", ".join(f"CAST({col} AS VARCHAR)" for col in hash_cols)
    reference_hash_expr = f"md5(concat_ws('||', {cast_exprs}))"

    # ------------------------------------------------------------------
    # Step 3: five-row fixture — same dedup key + tick, distinct payloads.
    # Inserted in shuffled order so the test is input-order independent.
    # The expected winner is the row with the MAXIMUM content hash, which
    # is NOT the row with the highest numeric payload values (health=10,
    # armor=5 wins despite being the smallest payload — confirming the
    # test asserts the hash-max row, not a trivially "largest" row).
    # ------------------------------------------------------------------
    DEDUP_GROUP_ROWS = [
        # (match_id, map_partition, event_id, steam_id_64, tick, match_date, health, armor)
        (99, 1, 555, 99999, 1000, "2026-05-01", 10,  5),   # row A — hash winner
        (99, 1, 555, 99999, 1000, "2026-05-01", 20, 15),   # row B
        (99, 1, 555, 99999, 1000, "2026-05-01", 30, 25),   # row C
        (99, 1, 555, 99999, 1000, "2026-05-01", 40, 35),   # row D
        (99, 1, 555, 99999, 1000, "2026-05-01", 50, 45),   # row E
    ]
    # Shuffled insertion order (seed=7 → E, B, D, A, C)
    shuffled = list(DEDUP_GROUP_ROWS)
    random.seed(7)
    random.shuffle(shuffled)
    _create_table(con, shuffled)

    # ------------------------------------------------------------------
    # Step 4: independently find the expected winner = row with max hash.
    # ------------------------------------------------------------------
    col_list = ", ".join(COLS)
    oracle_sql = (
        f"SELECT {col_list} FROM pes_synthetic "
        f"ORDER BY {reference_hash_expr} DESC LIMIT 1"
    )
    oracle_rows = con.execute(oracle_sql).fetchall()
    assert len(oracle_rows) == 1, "Oracle returned no rows"
    expected_winner = oracle_rows[0]
    expected_health = expected_winner[COLS.index("health")]
    expected_armor  = expected_winner[COLS.index("armor")]

    # Sanity: verify no md5 ties (oracle is unambiguous)
    hash_values_sql = (
        f"SELECT {reference_hash_expr} AS h FROM pes_synthetic ORDER BY h DESC"
    )
    all_hashes = [r[0] for r in con.execute(hash_values_sql).fetchall()]
    assert len(all_hashes) == len(set(all_hashes)), (
        "md5 collision in fixture rows — pick distinct payloads to avoid ambiguous oracle"
    )
    # Verify the winner is not trivially the highest-payload row (health=50, armor=45);
    # this would not distinguish a hash-max check from a naive payload-max check.
    assert not (expected_health == 50 and expected_armor == 45), (
        "Fixture design flaw: winner happens to be the highest-payload row; "
        "choose payloads where hash-max != payload-max to make the test meaningful"
    )

    # ------------------------------------------------------------------
    # Step 5: run production QUALIFY and extract the surviving row.
    # ------------------------------------------------------------------
    qualify = pipeline._build_dedup_qualify(COLS)
    surviving_rows = _run_qualify(con, qualify)
    assert len(surviving_rows) == 1, (
        f"Expected exactly 1 surviving row from the dedup group, got {len(surviving_rows)}: "
        f"{surviving_rows}"
    )
    survivor = surviving_rows[0]
    survivor_health = survivor[COLS.index("health")]
    survivor_armor  = survivor[COLS.index("armor")]

    # ------------------------------------------------------------------
    # Step 6: assert the production survivor == the oracle winner.
    # ------------------------------------------------------------------
    assert (survivor_health, survivor_armor) == (expected_health, expected_armor), (
        f"Production QUALIFY picked the wrong row.\n"
        f"Expected (health={expected_health}, armor={expected_armor}) "
        f"[max content-hash row per independent oracle]\n"
        f"Got      (health={survivor_health}, armor={survivor_armor})\n"
        f"QUALIFY clause: {qualify}\n"
        f"This failure indicates the content-hash tiebreak is non-deterministic "
        f"or constant — a broken/missing md5 term lets DuckDB pick an arbitrary survivor."
    )


def test_dedup_config_keys_match_expected_player_event_states_schema():
    """Smoke-test: the real config dedup keys are exactly the expected PES keys.

    If config.yaml changes the dedup key set for player_event_states, this test
    will catch it so the parity test above can be updated to match.
    """
    con = duckdb.connect(":memory:")
    pipeline = _load_pipeline(con)
    keys = set(pipeline.entity_config.deduplication_keys)
    expected = {"match_id", "map_partition", "event_id", "steam_id_64"}
    assert keys == expected, (
        f"player_event_states dedup keys changed in config.yaml.\n"
        f"Expected: {expected}\nActual: {keys}\n"
        "Update the parity test if this is intentional."
    )
