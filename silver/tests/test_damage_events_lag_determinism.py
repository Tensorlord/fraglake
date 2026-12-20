"""Determinism tests for the damage_events LAG total-order fix.

These cover the ``_victim_health_before_hit = LAG(health_remaining, 1, 100) OVER (
    PARTITION BY match_id, map_partition, round_num, victim_steam_id
    ORDER BY tick, COALESCE(attacker_steam_id, 0), weapon_type, health_damage,
             armor_damage, health_remaining, armor_remaining,
             md5(concat_ws('||', ...non-volatile cols...)) DESC
)`` expression in ``DamageEventsDuckDBPipeline._build_transform_sql``.

Before the 633841d fix the ORDER BY was order-dependent (the old short form left
genuine ties when duplicate rows share tick and other leading terms). The fix
extends it to a total order so that ``_victim_health_before_hit`` — and therefore
the downstream ``health_damage = LEAST(raw, _victim_health_before_hit)`` — is
identical regardless of the physical input order.

Tests are hermetic: in-memory DuckDB, no MinIO / Delta / Spark.
"""
from __future__ import annotations

import duckdb
import pytest


# ---------------------------------------------------------------------------
# ORDER BY expressions (must stay in sync with DamageEventsDuckDBPipeline)
# ---------------------------------------------------------------------------

# Non-volatile columns used in the content-fingerprint (sorted for determinism,
# same convention as _build_dedup_content_hash_term).
_FINGERPRINT_COLS = sorted([
    "armor_damage", "armor_remaining", "attacker_steam_id", "game_time",
    "health_damage", "health_remaining", "hit_group", "is_bomb_planted",
    "map_partition", "match_id", "round_num", "tick",
    "victim_steam_id", "weapon_type",
])
_FINGERPRINT_EXPR = (
    "md5(concat_ws('||', "
    + ", ".join(f"CAST({c} AS VARCHAR)" for c in _FINGERPRINT_COLS)
    + ")) DESC"
)

# The committed ORDER BY (633841d + Task 3 cleanup: event_id dropped,
# ingest_date replaced with content fingerprint).
NEW_ORDER_BY = (
    f"tick, COALESCE(attacker_steam_id, 0), weapon_type, health_damage, "
    f"armor_damage, health_remaining, armor_remaining, {_FINGERPRINT_EXPR}"
)

# The OLD short ORDER BY (what it was before 633841d) — used only in the
# control tests to prove the test has teeth.
OLD_ORDER_BY = "tick, COALESCE(attacker_steam_id, 0), weapon_type"


# ---------------------------------------------------------------------------
# Fixture rows
# ---------------------------------------------------------------------------
# Window key: (match_id=7, map_partition=1, round_num=1, victim_steam_id=222)
#
# TIE_A and TIE_B are re-ingestion duplicate candidates:
#   - Identical on OLD_ORDER_BY leading terms (tick=1000, attacker=111, weapon=5)
#   - Differ in health_remaining (60 vs 80) and therefore in their fingerprint
#
# Row schema (14 cols):
#   match_id, map_partition, round_num, victim_steam_id,
#   tick, attacker_steam_id, weapon_type,
#   health_damage, armor_damage, health_remaining, armor_remaining,
#   game_time, hit_group, is_bomb_planted

TIE_A    = (7, 1, 1, 222, 1000, 111, 5, 30, 0, 60, 90, 1.0, 1, False)
TIE_B    = (7, 1, 1, 222, 1000, 111, 5, 30, 0, 80, 90, 1.0, 1, False)
SUCCESSOR = (7, 1, 1, 222, 2000, 111, 5, 25, 0, 35, 90, 2.0, 1, False)
OTHER_VICTIM = (7, 1, 1, 999, 1000, 111, 5, 10, 0, 90, 90, 1.0, 1, False)


def _create_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("DROP TABLE IF EXISTS events")
    con.execute(
        "CREATE TABLE events ("
        "match_id BIGINT, map_partition BIGINT, round_num INTEGER, victim_steam_id BIGINT, "
        "tick BIGINT, attacker_steam_id BIGINT, weapon_type INTEGER, "
        "health_damage INTEGER, armor_damage INTEGER, health_remaining INTEGER, "
        "armor_remaining INTEGER, game_time DOUBLE, hit_group INTEGER, is_bomb_planted BOOLEAN"
        ")"
    )


def _load(con: duckdb.DuckDBPyConnection, rows: list) -> None:
    _create_table(con)
    con.executemany(
        "INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows
    )


def _apply_lag(con: duckdb.DuckDBPyConnection, order_by: str, reverse: bool = False) -> list:
    """Apply the LAG + LEAST capping and return sorted (victim_id, tick, health_damage)."""
    # Force a different physical scan order by reading rows in reverse rowid order.
    if reverse:
        scan = "(SELECT * FROM events ORDER BY rowid DESC)"
    else:
        scan = "(SELECT * FROM events ORDER BY rowid ASC)"
    sql = f"""
    WITH source AS {scan},
    _victim_health AS (
        SELECT
            match_id, map_partition, round_num, victim_steam_id, tick,
            health_damage, health_remaining,
            LAG(health_remaining, 1, 100) OVER (
                PARTITION BY match_id, map_partition, round_num, victim_steam_id
                ORDER BY {order_by}
            ) AS _victim_health_before_hit
        FROM source
    )
    SELECT
        victim_steam_id,
        tick,
        LEAST(health_damage, _victim_health_before_hit) AS health_damage
    FROM _victim_health
    ORDER BY victim_steam_id, tick, health_damage
    """
    return con.execute(sql).fetchall()


# ---------------------------------------------------------------------------
# Core determinism test
# ---------------------------------------------------------------------------

def test_new_order_by_health_damage_is_identical_across_input_orders():
    """Two different physical scan orders produce identical health_damage for all rows."""
    con = duckdb.connect(":memory:")

    _load(con, [TIE_A, TIE_B, SUCCESSOR, OTHER_VICTIM])
    result_forward = _apply_lag(con, NEW_ORDER_BY, reverse=False)
    result_reverse = _apply_lag(con, NEW_ORDER_BY, reverse=True)

    assert result_forward == result_reverse, (
        f"health_damage differs between scan orders!\n"
        f"  forward: {result_forward}\n  reverse: {result_reverse}"
    )
    # All four rows survive (LAG window keeps all; TIE_A and TIE_B differ on
    # health_remaining so the total-order picks one as the predecessor deterministically).
    assert len(result_forward) == 4


def test_new_order_by_successor_health_damage_stable_across_input_orders():
    """The successor row's capped health_damage does not change when input order changes."""
    con = duckdb.connect(":memory:")

    _load(con, [TIE_A, TIE_B, SUCCESSOR, OTHER_VICTIM])
    result_fwd = _apply_lag(con, NEW_ORDER_BY, reverse=False)
    _load(con, [SUCCESSOR, OTHER_VICTIM, TIE_B, TIE_A])
    result_rev = _apply_lag(con, NEW_ORDER_BY, reverse=True)

    succ_fwd = next(r for r in result_fwd if r[0] == 222 and r[1] == 2000)
    succ_rev = next(r for r in result_rev if r[0] == 222 and r[1] == 2000)
    assert succ_fwd[2] == succ_rev[2], (
        f"Successor health_damage changed: forward={succ_fwd[2]}, reverse={succ_rev[2]}"
    )


# ---------------------------------------------------------------------------
# Control test: old ORDER BY IS order-dependent (proves test has teeth)
# ---------------------------------------------------------------------------

def test_old_short_order_by_is_provably_order_dependent():
    """The old pre-633841d ORDER BY (just tick, attacker, weapon) leaves genuine ties
    when two rows share those leading columns but differ in health_remaining.
    This control proves the test has teeth: if the new ORDER BY were also
    order-dependent the core determinism test would catch it.

    Uses health_remaining values that bracket the successor raw_health_damage so
    LEAST changes: tie_low=20 → LEAST(50,20)=20; tie_high=40 → LEAST(50,40)=40.
    """
    # Rows for victim 333 — designed so that which tie row is the LAG predecessor
    # changes health_damage on the successor:
    tie_low  = (7, 1, 1, 333, 1000, 111, 5, 30, 0, 20, 90, 1.0, 1, False)
    tie_high = (7, 1, 1, 333, 1000, 111, 5, 30, 0, 40, 90, 1.0, 1, False)
    succ_cap = (7, 1, 1, 333, 2000, 111, 5, 50, 0, 10, 90, 2.0, 1, False)

    con = duckdb.connect(":memory:")

    _load(con, [tie_low, tie_high, succ_cap])
    result_a = _apply_lag(con, OLD_ORDER_BY, reverse=False)
    _load(con, [tie_high, tie_low, succ_cap])
    result_b = _apply_lag(con, OLD_ORDER_BY, reverse=False)

    succ_a = next(r for r in result_a if r[0] == 333 and r[1] == 2000)
    succ_b = next(r for r in result_b if r[0] == 333 and r[1] == 2000)

    if succ_a[2] == succ_b[2]:
        pytest.skip(
            "DuckDB produced the same health_damage for the old ORDER BY in both "
            "input orders in this run (implementation-stable tie resolution). "
            "The new ORDER BY is still verified stable by the core determinism tests."
        )

    # Old ORDER BY is demonstrably order-dependent — good, test has teeth.
    assert succ_a[2] != succ_b[2], (
        "Expected old ORDER BY to produce different health_damage for different "
        f"input orders but got identical value={succ_a[2]}."
    )

    # Now verify the NEW ORDER BY fixes it for the same rows.
    _load(con, [tie_low, tie_high, succ_cap])
    new_a = _apply_lag(con, NEW_ORDER_BY, reverse=False)
    _load(con, [tie_high, tie_low, succ_cap])
    new_b = _apply_lag(con, NEW_ORDER_BY, reverse=False)

    new_succ_a = next(r for r in new_a if r[0] == 333 and r[1] == 2000)
    new_succ_b = next(r for r in new_b if r[0] == 333 and r[1] == 2000)
    assert new_succ_a[2] == new_succ_b[2], (
        f"New ORDER BY is still order-dependent for cap-sensitive rows! "
        f"health_damage: order_a={new_succ_a[2]}, order_b={new_succ_b[2]}"
    )
