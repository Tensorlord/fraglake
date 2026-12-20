from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from scripts.benchmarks import duckdb_governed_parity as parity

from cs2_metric_contracts.contracts import QueryDialect


# ---------------------------------------------------------------------------
# Workload construction: window pin + dialect emission + metadata
# ---------------------------------------------------------------------------
def test_build_pinned_workloads_overrides_window_and_covers_w01_w08() -> None:
    workloads = parity.build_pinned_workloads(
        window_start=date(2026, 3, 17),
        window_end=date(2026, 3, 31),
        dialect=QueryDialect.DUCKDB,
    )
    ids = [w.workload_id for w in workloads]
    # METRIC_WORKLOAD_SPECS order (W01-W07 accepted, then W09-W22
    # composed player_round_combat), plus W23 (avg_flash_duration),
    # followed by the appended W08 semantic contract.
    assert ids == (
        [f"W{i:02d}" for i in range(1, 8)]
        + [f"W{i:02d}" for i in range(9, 24)]
        + ["W08"]
    )

    by_id = {w.workload_id: w for w in workloads}
    assert "2026-03-17" in by_id["W01"].sql or "2026-03-17" in str(by_id["W01"].bind_parameters)
    # DuckDB W08 is the 2-part (catalog-dropped) contract passthrough.
    assert by_id["W08"].sql == "SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary"
    assert by_id["W08"].sort_key_column is None
    assert by_id["W08"].sort_key_direction is None
    # Metric workloads carry the parsed ORDER BY column + direction.
    assert by_id["W03"].sort_key_column == "player_trade_success_rate"
    # Every governed metric workload sorts DESC (top-N).
    for wid in ("W01", "W02", "W03", "W04", "W05", "W06", "W07"):
        assert by_id[wid].sort_key_direction == "DESC"
    # Every integer-domain governed metric reduces to integer-domain sums ->
    # exact-safe. W23 (avg_flash_duration) is the sole float-unsafe workload.
    assert all(w.float_exact_safe for w in workloads if w.workload_id != "W23")
    assert by_id["W23"].float_exact_safe is False
    # W02 (utility_flash_impact) carries a `2.0 *` decimal literal -> DECIMAL in
    # Trino; the others do not.
    assert by_id["W02"].decimal_typed is True
    for wid in ("W01", "W03", "W04", "W05", "W06", "W07", "W08"):
        assert by_id[wid].decimal_typed is False
    # Composed player_round_combat workloads parse their ORDER BY and are
    # integer-domain exact-safe with no decimal literal (integer sums / COUNT(*) /
    # a single DOUBLE division), so cross-engine value parity stays bit-reproducible.
    assert by_id["W09"].sort_key_column == "player_kd_ratio"
    for wid in [f"W{i:02d}" for i in range(9, 23)]:
        assert by_id[wid].sort_key_direction == "DESC"
        assert by_id[wid].decimal_typed is False
        assert by_id[wid].float_exact_safe is True
    # W23 parses its ORDER BY DESC + carries no decimal literal, but IS
    # float-unsafe (bare SUM over the fractional-DOUBLE numerator).
    assert by_id["W23"].sort_key_column == "player_avg_flash_duration"
    assert by_id["W23"].sort_key_direction == "DESC"
    assert by_id["W23"].decimal_typed is False


def test_duckdb_dialect_emits_two_part_names_no_rewrite_needed() -> None:
    by_id = {
        w.workload_id: w
        for w in parity.build_pinned_workloads(
            window_start=date(2026, 3, 17),
            window_end=date(2026, 3, 31),
            dialect=QueryDialect.DUCKDB,
        )
    }
    assert '"main"."evidence_views"' not in by_id["W01"].sql
    assert '"evidence_views"."v_player_opening_metrics"' in by_id["W01"].sql
    assert not hasattr(parity, "rewrite_duckdb_catalog_references")


def test_pinned_workload_sort_key_is_read_from_compiled_query_not_parsed() -> None:
    """The harness no longer regex-parses the rendered SQL to
    recover the LIMIT-governing sort key -- ``build_pinned_workloads`` reads
    ``compiled.compiled_query.sort_key_column`` / ``sort_key_direction``
    directly (populated by the compiler at render time). Asserted over a
    REAL governed workload compiled through the production path."""
    workloads = parity.build_pinned_workloads(
        window_start=date(2026, 3, 17),
        window_end=date(2026, 3, 31),
        dialect=QueryDialect.DUCKDB,
    )
    by_id = {w.workload_id: w for w in workloads}
    assert by_id["W03"].sort_key_column == "player_trade_success_rate"
    assert by_id["W03"].sort_key_direction == "DESC"
    # W08 (semantic-contract passthrough) is built OUTSIDE the compiler, so
    # it carries no sort key -- unchanged behavior.
    assert by_id["W08"].sort_key_column is None
    assert by_id["W08"].sort_key_direction is None


def test_windowed_metric_sort_key_resolves_correctly_via_compiled_contract() -> None:
    """The ordered-window / last-N primitive's DENSE_RANK
    compiler wrap embeds its OWN ORDER BY inside a window-function
    ``OVER (...)`` clause, e.g.
    ``DENSE_RANK() OVER (PARTITION BY "player_name" ORDER BY "match_date" DESC)``
    -- a second, unrelated ``ORDER BY`` occurrence in the rendered SQL text.
    Previously, the harness had to regex-strip that window clause before
    scanning for the real statement-level ORDER BY (a required workaround),
    and that strip regex had a documented non-nesting hole (see
    tests/test_window_primitive.py::
    test_window_order_by_over_function_call_resolves_correct_sort_key).
    Now the sort key is read directly off ``compiled_query`` -- the
    STRUCTURAL source of truth -- so the SQL text's second ``ORDER BY``
    occurrence is irrelevant to how the sort key is obtained. Compiles the
    REAL windowed metric (player.form_last_5) through the production
    registry/compiler path."""
    from cs2_metric_compiler.compiler import compile_metric_query
    from cs2_metric_contracts.contracts import (
        Dimension,
        FilterOperator,
        MetricFilter,
        MetricQuery,
        SafetyClassification,
        TimeWindow,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.form_last_5"],
        metric_versions={"player.form_last_5": "1"},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        filters=[MetricFilter(field="recent_n_periods", operator=FilterOperator.LTE, value=5)],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 4, 30)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    compiled = compile_metric_query(
        query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True
    )
    sql = compiled.compiled_query.internal_sql.get_secret_value()
    # Sanity: this compiled SQL really does contain two ORDER BY occurrences
    # (the window function's + the statement-level one) -- otherwise this
    # regression test would not be exercising the scenario it guards against.
    assert sql.upper().count("ORDER BY") == 2

    assert compiled.compiled_query.sort_key_column == "player_form_last_n"
    assert compiled.compiled_query.sort_key_direction == "DESC"


def test_is_float_exact_safe_classifier() -> None:
    int_ratio = 'CAST(SUM("a") AS DOUBLE) / NULLIF(SUM("b"), 0) AS "m" ORDER BY "m" DESC'
    assert parity._is_float_exact_safe(int_ratio, "m") is True
    # W02-style float constant on integer sums is still exact-safe.
    w02 = '(SUM("f") + 2.0 * SUM("g")) / NULLIF(SUM("r"), 0) AS "m" ORDER BY "m" DESC'
    assert parity._is_float_exact_safe(w02, "m") is True
    # Order-sensitive float aggregates trip the flag.
    assert parity._is_float_exact_safe('AVG("x") AS "m"', "m") is False
    assert parity._is_float_exact_safe('SUM(CAST("v" AS DOUBLE)) AS "m"', "m") is False
    # No metric sort (W08) -> always safe.
    assert parity._is_float_exact_safe("SELECT * FROM v", None) is True


def test_is_float_exact_safe_flags_bare_fractional_double_sum() -> None:
    """True positive: a bare SUM over a fractional-DOUBLE column (cast OUTSIDE
    the SUM, as avg_flash_duration compiles) is float-unsafe, but the identical shape
    over an integer column (kills / deaths / enemy_flashes / damage_dealt) is safe."""
    # avg_flash_duration exact compiled shape: cast is OUTSIDE the SUM, so the
    # inline-cast redflag arm cannot see it -- the fractional-double allowlist does.
    unsafe = (
        'CAST(SUM("enemy_flash_duration_seconds") AS DOUBLE) '
        '/ NULLIF(SUM("enemy_flashes"), 0) AS "m" ORDER BY "m" DESC'
    )
    assert parity._is_float_exact_safe(unsafe, "some_sort_col") is False
    # Unquoted form is also caught.
    assert (
        parity._is_float_exact_safe("SUM(enemy_flash_duration_seconds) AS m", "some_sort_col")
        is False
    )
    # HARD CONSTRAINT: integer-domain SUMs stay safe (no false positive).
    assert parity._is_float_exact_safe('SUM("kills") AS "m"', "some_sort_col") is True
    assert parity._is_float_exact_safe("SUM(kills) AS m", "some_sort_col") is True
    assert parity._is_float_exact_safe('SUM("deaths") AS "m"', "some_sort_col") is True
    assert parity._is_float_exact_safe('SUM("enemy_flashes") AS "m"', "some_sort_col") is True
    assert parity._is_float_exact_safe('SUM("damage_dealt") AS "m"', "some_sort_col") is True
    assert parity._is_float_exact_safe("SUM(1) AS m", "some_sort_col") is True
    assert parity._is_float_exact_safe("COUNT(*) AS m", "some_sort_col") is True
    # The fractional-double allowlist is a curated set of KNOWN-unsafe columns.
    assert "enemy_flash_duration_seconds" in parity._FRACTIONAL_DOUBLE_SUM_COLUMNS


def test_no_false_positive_every_integer_workload_stays_exact_safe() -> None:
    """Regression guard: over the ACTUALLY-built pinned workloads, every
    integer-domain workload (W01-W07 accepted + W09-W22 composed) stays
    float_exact_safe=True, and only W23 (avg_flash_duration) is flagged unsafe.
    Asserted over the built set, not a hardcoded list."""
    workloads = parity.build_pinned_workloads(
        window_start=date(2026, 3, 17),
        window_end=date(2026, 3, 31),
        dialect=QueryDialect.DUCKDB,
    )
    by_id = {w.workload_id: w for w in workloads}
    unsafe_ids = sorted(w.workload_id for w in workloads if w.float_exact_safe is False)
    assert unsafe_ids == ["W23"], f"unexpected float-unsafe workloads: {unsafe_ids}"
    integer_ids = (
        [f"W{i:02d}" for i in range(1, 8)]
        + [f"W{i:02d}" for i in range(9, 23)]
        + ["W08"]
    )
    for wid in integer_ids:
        assert by_id[wid].float_exact_safe is True, f"{wid} regressed to float-unsafe"


# ---------------------------------------------------------------------------
# Tolerance value-comparison path has teeth + correct precedence
# ---------------------------------------------------------------------------
def test_is_float_close_matches_math_isclose_semantics() -> None:
    assert parity._is_float_close(1.0, 1.0 + 5e-10) is True  # within rel_tol=1e-9
    assert parity._is_float_close(1.0, 1.0 + 5e-8) is False  # 50x over rel_tol
    # abs_tol governs the near-zero regime where rel_tol*max underflows.
    assert parity._is_float_close(0.0, 5e-13) is True
    assert parity._is_float_close(0.0, 5e-11) is False


def test_tolerant_value_diff_passes_ulp_noise_fails_real_diff() -> None:
    """The core teeth test: ~last-ULP/~1e-11 divergence PASSES, ~1e-3 FAILS."""
    duck = [
        {"player": "A", "team": "T", "metric": 1.2833333333333334},
        {"player": "B", "team": "T", "metric": 0.9500000000000000},
    ]
    # Trino accumulates the SUM in a different order -> ~1e-11 divergence on both.
    trino_ulp = [
        {"player": "A", "team": "T", "metric": 1.2833333333333120},  # ~2e-14
        {"player": "B", "team": "T", "metric": 0.9500000000095000},  # ~1e-11
    ]
    passed = parity._tolerant_value_diff(
        duck, trino_ulp, sort_key_column="metric", sort_key_direction="DESC", limit=100
    )
    assert passed["value_parity"] == "pass"
    assert passed["comparison_mode"] == "tolerance"
    # A genuine ~1e-3 metric difference on a MATCHED identity still fails.
    trino_real = [
        {"player": "A", "team": "T", "metric": 1.284},  # ~7e-4 over -> fail
        {"player": "B", "team": "T", "metric": 0.9500000000095000},
    ]
    failed = parity._tolerant_value_diff(
        duck, trino_real, sort_key_column="metric", sort_key_direction="DESC", limit=100
    )
    assert failed["value_parity"] == "fail"
    assert failed["differing_row_count"] >= 1


def test_tolerant_value_diff_catches_identity_flip_exactly() -> None:
    """Non-metric (identity) cells are compared EXACTLY even in tolerance mode."""
    duck = [{"player": "A", "team": "T", "metric": 1.5}]
    trino = [{"player": "A_DIFF", "team": "T", "metric": 1.5}]
    diff = parity._tolerant_value_diff(
        duck, trino, sort_key_column="metric", sort_key_direction="DESC", limit=100
    )
    assert diff["value_parity"] == "fail"


def test_tolerance_path_reached_only_for_float_unsafe_via_pair() -> None:
    """Proves the tolerance branch is reached for float_exact_safe=False and NOT for
    an integer-domain (exact) workload, using the real _pair() comparison."""
    duck_rows = [{"player": "A", "team": "T", "metric": 0.9500000000000000}]
    trino_rows = [{"player": "A", "team": "T", "metric": 0.9500000000095000}]  # ~1e-11

    def _result(float_exact_safe: bool) -> dict[str, Any]:
        return _duck_result("W23", 1, duck_rows, float_exact_safe=float_exact_safe)

    paired = {
        "workload_id": "W23",
        "row_count": 1,
        "rows": trino_rows,
        "result_hash_stable": "unused_in_tolerance_mode",
        "query_id": "tq_W23",
    }
    # float-unsafe -> tolerance path -> the ~1e-11 divergence PASSES, hash skipped.
    unsafe = parity._pair(
        _result(False), paired, duck_rows,
        sort_key_column="metric", sort_key_direction="DESC", limit=100,
    )
    assert unsafe["comparison_mode"] == "tolerance"
    assert unsafe["full_parity_status"] == "pass"
    assert unsafe["hash_secondary_check"] == "skipped_tolerance_mode"
    # SAME rows but marked float-exact-safe -> exact path -> the ~1e-11 divergence
    # is a genuine double difference and FAILS (proves tolerance is NOT applied).
    safe = parity._pair(
        _result(True), paired, duck_rows,
        sort_key_column="metric", sort_key_direction="DESC", limit=100,
    )
    assert safe["comparison_mode"] == "exact"
    assert safe["full_parity_status"] == "value_mismatch"


def test_tolerant_value_diff_boundary_tie_reduced_to_value_and_count() -> None:
    """A LIMIT-truncated boundary tie is compared by (value~=, count), so arbitrary
    boundary membership does not fail while a determined-row diff still does."""
    duck = [
        {"player": "A", "team": "T", "metric": 0.9},
        {"player": "C", "team": "T", "metric": 0.5},
        {"player": "D", "team": "T", "metric": 0.5},
    ]
    # Trino: determined row A matches (~1e-12); boundary bucket has different
    # identities (E/F) but same value+count -> pass.
    trino = [
        {"player": "A", "team": "T", "metric": 0.9000000000005},
        {"player": "E", "team": "T", "metric": 0.5},
        {"player": "F", "team": "T", "metric": 0.5},
    ]
    passed = parity._tolerant_value_diff(
        duck, trino, sort_key_column="metric", sort_key_direction="DESC", limit=3
    )
    assert passed["value_parity"] == "pass"
    # But a determined-row (above-boundary) identity flip still fails.
    trino_bad = [
        {"player": "A_FLIP", "team": "T", "metric": 0.9},
        {"player": "E", "team": "T", "metric": 0.5},
        {"player": "F", "team": "T", "metric": 0.5},
    ]
    failed = parity._tolerant_value_diff(
        duck, trino_bad, sort_key_column="metric", sort_key_direction="DESC", limit=3
    )
    assert failed["value_parity"] == "fail"


def test_is_decimal_typed_flags_decimal_literal_metric() -> None:
    w02 = (
        'SELECT\n  (SUM("f") + 2.0 * SUM("g")) / NULLIF(SUM("r"), 0) AS "m"\n'
        'FROM t ORDER BY "m" DESC LIMIT 100'
    )
    assert parity._is_decimal_typed(w02, "m") is True
    int_ratio = 'SELECT\n  CAST(SUM("a") AS DOUBLE) / NULLIF(SUM("b"), 0) AS "m"\nORDER BY "m" DESC'
    assert parity._is_decimal_typed(int_ratio, "m") is False
    # SUM(1) integer literal is not a decimal literal.
    combat = 'SELECT\n  CAST(SUM("w") AS DOUBLE) / NULLIF(SUM(1), 0) AS "m"\nORDER BY "m" DESC'
    assert parity._is_decimal_typed(combat, "m") is False
    assert parity._is_decimal_typed("SELECT * FROM v", None) is False


# ---------------------------------------------------------------------------
# Numeric canonicalization (DECIMAL/DOUBLE serialization fix)
# ---------------------------------------------------------------------------
def test_as_canonical_float_recognizes_reals_keeps_ints_exact() -> None:
    # Same double from DuckDB (float) and Trino (DECIMAL text) canonicalize equal.
    assert parity._as_canonical_float(1.904564315352697) == parity._as_canonical_float(
        "1.9045643153526971"
    )
    # Integers and integer-strings stay exact (never lossily widened to float).
    assert parity._as_canonical_float(241) is None
    assert parity._as_canonical_float("241") is None
    big = 76561198012345678  # would lose precision as a float; must stay exact
    assert parity._as_canonical_float(big) is None
    # Genuinely different doubles do NOT collapse.
    assert parity._as_canonical_float("1.5") != parity._as_canonical_float("1.5000001")
    # Non-numeric / bool are untouched.
    assert parity._as_canonical_float("overpass") is None
    assert parity._as_canonical_float(True) is None


def test_canonical_row_collapses_decimal_double_serialization() -> None:
    duck = {"player": "Hexor", "metric": 1.904564315352697, "rounds": 241}
    trino = {"player": "Hexor", "metric": "1.9045643153526971", "rounds": 241}
    assert parity._canonical_row(duck) == parity._canonical_row(trino)
    # But a genuinely different double still differs.
    other = {"player": "Hexor", "metric": "1.9045643153526980", "rounds": 241}
    assert parity._canonical_row(duck) != parity._canonical_row(other)


def test_stable_value_diff_decimal_vs_double_is_pass_but_real_diff_fails() -> None:
    # W02-shape: DuckDB floats vs Trino DECIMAL strings of the SAME doubles -> pass
    # even without quantization (canonical float alone collapses same-double).
    duck = [
        {"player": "A", "team": "T", "metric": 1.904564315352697},
        {"player": "B", "team": "T", "metric": 1.0186915887850467},
    ]
    trino_same = [
        {"player": "A", "team": "T", "metric": "1.9045643153526971"},
        {"player": "B", "team": "T", "metric": "1.0186915887850467"},
    ]
    diff_pass = parity._stable_value_diff(
        duck, trino_same, sort_key_column="metric", sort_key_direction="DESC", limit=25
    )
    assert diff_pass["value_parity"] == "pass"
    # A genuinely different value (different double) still fails.
    trino_diff = [
        {"player": "A", "team": "T", "metric": "1.9045643153526980"},
        {"player": "B", "team": "T", "metric": "1.0186915887850467"},
    ]
    diff_fail = parity._stable_value_diff(
        duck, trino_diff, sort_key_column="metric", sort_key_direction="DESC", limit=25
    )
    assert diff_fail["value_parity"] == "fail"


def test_scoped_quantization_collapses_ulp_divergence_only_when_enabled() -> None:
    """DECIMAL vs DOUBLE arithmetic diverges at the last ULP (adjacent doubles).

    quantize=True (DECIMAL-typed metric) collapses it; quantize=False (exact-safe
    integer-ratio metric) does NOT -- so exact metrics stay bit-exact. A real diff
    (orders of magnitude larger than a ULP) still fails under quantization.
    """
    # Rilo-shape 1-ULP divergence (from the live W02 baseline): DuckDB
    # 1.2833333333333334 vs Trino DECIMAL text 1.2833333333333333 -- ADJACENT
    # doubles, exactly 1 ULP apart (confirmed different: float(a) != float(b)).
    assert float("1.2833333333333334") != float("1.2833333333333333")
    duck = [{"player": "Rilo", "team": "T", "metric": 1.2833333333333334}]
    trino_ulp = [{"player": "Rilo", "team": "T", "metric": "1.2833333333333333"}]
    exact = parity._stable_value_diff(
        duck, trino_ulp, sort_key_column="metric", sort_key_direction="DESC", limit=25
    )
    assert exact["value_parity"] == "fail"  # genuinely different doubles, strict
    quantized = parity._stable_value_diff(
        duck, trino_ulp, sort_key_column="metric", sort_key_direction="DESC", limit=25,
        quantize=True,
    )
    assert quantized["value_parity"] == "pass"  # ULP noise collapsed
    # A real (non-ULP) difference still fails even under quantization.
    trino_real = [{"player": "Rilo", "team": "T", "metric": "1.30"}]
    real = parity._stable_value_diff(
        duck, trino_real, sort_key_column="metric", sort_key_direction="DESC", limit=25,
        quantize=True,
    )
    assert real["value_parity"] == "fail"


def test_quantization_does_not_change_exact_metric_hash() -> None:
    # An integer-ratio metric value is bit-reproducible; quantize=False keeps its
    # hash byte-identical to the un-quantized path (regression guard for the
    # committed W01/W03-W07 stable hashes).
    rows = [{"player": "p", "team": "T", "metric": 0.8076923076923077}]
    h_exact = parity._hash_stable(
        rows, sort_key_column="metric", sort_key_direction="DESC", limit=25
    )
    h_default = parity._hash_stable(
        rows, sort_key_column="metric", sort_key_direction="DESC", limit=25, quantize=False
    )
    assert h_exact == h_default


# ---------------------------------------------------------------------------
# Tie-stable canonicalization (F4 fix + negative controls)
# ---------------------------------------------------------------------------
def _row(player: str, metric: float) -> dict[str, Any]:
    return {"player": player, "team": "T", "metric": metric}


def _stable(rows: list[dict[str, Any]], *, limit: int, direction: str = "DESC") -> str:
    return parity._hash_stable(
        rows, sort_key_column="metric", sort_key_direction=direction, limit=limit
    )


def test_sorted_hash_is_order_insensitive() -> None:
    rows = [_row("A", 0.9), _row("B", 0.8), _row("C", 0.7)]
    assert parity._hash_rows_sorted(rows) == parity._hash_rows_sorted(list(reversed(rows)))


def test_stable_hash_is_boundary_tie_tolerant_negative_control() -> None:
    """F4: a truncated top-N tie flips row MEMBERSHIP, not just order."""
    above = [_row("A", 0.9), _row("B", 0.8)]
    result_cd = [*above, _row("C", 0.5), _row("D", 0.5)]
    result_ef = [*above, _row("E", 0.5), _row("F", 0.5)]
    # Naive sorted hash spuriously mismatches on the tie flip.
    assert parity._hash_rows_sorted(result_cd) != parity._hash_rows_sorted(result_ef)
    # Tie-stable hash is invariant to the arbitrary boundary membership.
    assert _stable(result_cd, limit=4) == _stable(result_ef, limit=4)


def test_stable_hash_still_catches_a_determined_row_value_flip() -> None:
    baseline = [_row("A", 0.9), _row("B", 0.8), _row("C", 0.5), _row("D", 0.5)]
    flipped = [_row("A_RENAMED", 0.9), _row("B", 0.8), _row("C", 0.5), _row("D", 0.5)]
    assert _stable(baseline, limit=4) != _stable(flipped, limit=4)


def test_stable_tokens_asc_boundary_is_max() -> None:
    """ASC bottom-N: the truncation boundary is the MAX returned value."""
    rows_xy = [_row("A", 0.1), _row("B", 0.2), _row("X", 0.9), _row("Y", 0.9)]
    rows_zw = [_row("A", 0.1), _row("B", 0.2), _row("Z", 0.9), _row("W", 0.9)]
    _, meta = parity._stable_tokens(
        rows_xy, sort_key_column="metric", sort_key_direction="ASC", limit=4
    )
    assert meta["boundary_value"] == 0.9 and meta["boundary_tie"] is True
    assert _stable(rows_xy, limit=4, direction="ASC") == _stable(rows_zw, limit=4, direction="ASC")
    # A determined (small-value) identity flip is still caught under ASC.
    rows_flip = [_row("A2", 0.1), _row("B", 0.2), _row("X", 0.9), _row("Y", 0.9)]
    assert _stable(rows_xy, limit=4, direction="ASC") != _stable(
        rows_flip, limit=4, direction="ASC"
    )


def test_stable_tokens_untruncated_result_compares_every_row() -> None:
    rows = [_row("A", 0.9), _row("C", 0.5), _row("D", 0.5)]
    _, meta = parity._stable_tokens(
        rows, sort_key_column="metric", sort_key_direction="DESC", limit=25
    )
    assert meta["boundary_tie"] is False
    assert meta["weak_identity_evidence"] is False


def test_stable_tokens_flags_weak_identity_when_all_rows_tie() -> None:
    # Whole result collapses to one boundary bucket -> determined_row_count==0.
    rows = [_row("A", 1.0), _row("B", 1.0), _row("C", 1.0)]
    _, meta = parity._stable_tokens(
        rows, sort_key_column="metric", sort_key_direction="DESC", limit=3
    )
    assert meta["determined_row_count"] == 0
    assert meta["weak_identity_evidence"] is True


def test_stable_value_diff_reports_max_by_column_flip() -> None:
    duck = [_row("A", 0.9), _row("B", 0.8)]
    trino = [{"player": "A_DIFF", "team": "T", "metric": 0.9}, _row("B", 0.8)]
    diff = parity._stable_value_diff(
        duck, trino, sort_key_column="metric", sort_key_direction="DESC", limit=25
    )
    assert diff["value_parity"] == "fail"
    assert "player" in diff["differing_columns"]
    assert diff["max_by_columns_differ"] is True


# ---------------------------------------------------------------------------
# Gate: window-pin + anti-vacuous guards, warnings, pairing
# ---------------------------------------------------------------------------
def _duck_result(
    workload_id: str,
    row_count: int,
    rows: list[dict[str, Any]],
    *,
    limit: int = 100,
    float_exact_safe: bool = True,
    decimal_typed: bool = False,
) -> dict[str, Any]:
    col = "metric" if workload_id != "W08" else None
    direction = "DESC" if workload_id != "W08" else None
    _, meta = parity._stable_tokens(
        rows, sort_key_column=col, sort_key_direction=direction, limit=limit, quantize=decimal_typed
    )
    return {
        "workload_id": workload_id,
        "row_count": row_count,
        "columns": list(rows[0].keys()) if rows else [],
        "max_by_columns_present": [],
        "sort_key_column": col,
        "sort_key_direction": direction,
        "float_exact_safe": float_exact_safe,
        "decimal_typed": decimal_typed,
        "result_hash_stable": parity._hash_stable(
            rows, sort_key_column=col, sort_key_direction=direction, limit=limit,
            quantize=decimal_typed,
        ),
        "result_hash_sorted": parity._hash_rows_sorted(rows),
        "boundary_tie": meta,
    }


def _full_results() -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    results = []
    rows_by_id: dict[str, list[dict[str, Any]]] = {}
    for wid in ("W01", "W02", "W03", "W04", "W05", "W06"):
        rows = [_row("p", 0.9)]
        results.append(_duck_result(wid, 1, rows))
        rows_by_id[wid] = rows
    results.append(_duck_result("W07", 0, []))
    rows_by_id["W07"] = []
    w08_rows = [{"drift_type": "x", "status": "pass"}]
    results.append(_duck_result("W08", 1, w08_rows))
    rows_by_id["W08"] = w08_rows
    return results, rows_by_id


def _workloads_by_id() -> dict[str, Any]:
    return {
        w.workload_id: w
        for w in parity.build_pinned_workloads(
            window_start=date(2026, 3, 17),
            window_end=date(2026, 3, 31),
            dialect=QueryDialect.DUCKDB,
        )
    }


def _gate(results: Any, rows_by_id: Any, *, window: date, trino_paired: Any = None) -> Any:
    return parity.evaluate_gate(
        window_start=window,
        duckdb_results=results,
        duckdb_failures=[],
        duckdb_rows_by_id=rows_by_id,
        workloads_by_id=_workloads_by_id(),
        trino_paired=trino_paired,
    )


def test_gate_window_pin_blocks_early_window() -> None:
    results, rows_by_id = _full_results()
    gate = _gate(results, rows_by_id, window=date(2026, 2, 1))
    assert gate["window_pinned_ok"] is False
    assert gate["duckdb_side_accepted"] is False
    assert any("event-state completeness boundary" in b for b in gate["blockers"])


def test_gate_accepts_duckdb_side_when_non_vacuous_and_w08_passes() -> None:
    results, rows_by_id = _full_results()
    gate = _gate(results, rows_by_id, window=date(2026, 3, 17))
    assert gate["semantic_contract_status"] == "pass"
    assert gate["duckdb_side_accepted"] is True
    assert gate["trino_pairing_present"] is False
    w07 = next(c for c in gate["workload_comparisons"] if c["workload_id"] == "W07")
    assert w07["duckdb_side_status"] == "structural_zero_rows_expected"


def test_gate_anti_vacuous_guard_blocks_zero_row_leaderboard() -> None:
    results, rows_by_id = _full_results()
    results = [r for r in results if r["workload_id"] != "W02"]
    results.append(_duck_result("W02", 0, []))
    rows_by_id["W02"] = []
    gate = _gate(results, rows_by_id, window=date(2026, 3, 17))
    assert gate["duckdb_side_accepted"] is False
    assert any(b.startswith("W02: 0 rows") for b in gate["blockers"])


def test_gate_w23_zero_rows_is_structural_not_a_blocker() -> None:
    """Promote-after-live-confirmation default: W23 starts OUT of
    NON_VACUOUS_REQUIRED because its Phase-1b flash primitive is unverified live, so
    a 0-row W23 records as ``structural_zero_rows_expected`` (like W07) and does NOT
    block the DuckDB-side gate on its own -- the owner promotes W23 into the required
    set once the primitive is confirmed to populate."""
    assert "W23" not in parity.NON_VACUOUS_REQUIRED
    results, rows_by_id = _full_results()
    # Realistic: W23 is the float-unsafe workload. A 0-row result must not block.
    results.append(_duck_result("W23", 0, [], float_exact_safe=False))
    rows_by_id["W23"] = []
    gate = _gate(results, rows_by_id, window=date(2026, 3, 17))
    w23 = next(c for c in gate["workload_comparisons"] if c["workload_id"] == "W23")
    assert w23["duckdb_side_status"] == "structural_zero_rows_expected"
    # No blocker was appended for W23, and the gate stays accepted on its own.
    assert not any("W23" in blocker for blocker in gate["blockers"])
    assert gate["duckdb_side_accepted"] is True


def test_gate_emits_weak_identity_and_float_unsafe_warnings() -> None:
    results, rows_by_id = _full_results()
    # W03: whole top-N collapses to one 1.0 tie bucket -> weak identity evidence.
    results = [r for r in results if r["workload_id"] != "W03"]
    tie_rows = [_row("a", 1.0), _row("b", 1.0), _row("c", 1.0)]
    results.append(_duck_result("W03", 3, tie_rows, limit=3))
    rows_by_id["W03"] = tie_rows
    # W05: mark as order-sensitive float metric.
    results = [r for r in results if r["workload_id"] != "W05"]
    results.append(_duck_result("W05", 1, [_row("p", 0.9)], float_exact_safe=False))

    gate = _gate(results, rows_by_id, window=date(2026, 3, 17))
    # Warnings do NOT block the DuckDB-side gate.
    assert gate["duckdb_side_accepted"] is True
    assert any("one tie bucket" in w and w.startswith("W03") for w in gate["warnings"])
    assert any(
        "order-sensitive float aggregate" in w and w.startswith("W05") for w in gate["warnings"]
    )


def test_gate_full_parity_pass_and_mismatch() -> None:
    results, rows_by_id = _full_results()
    workloads = _workloads_by_id()

    def paired(rows_transform: Any) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for r in results:
            wid = r["workload_id"]
            wl = workloads[wid]
            rows = rows_transform(wid, rows_by_id[wid])
            out[wid] = {
                "workload_id": wid,
                "row_count": len(rows),
                "rows": rows,
                "result_hash_stable": parity._hash_stable(
                    rows,
                    sort_key_column=wl.sort_key_column,
                    sort_key_direction=wl.sort_key_direction,
                    limit=wl.limit,
                ),
                "query_id": f"tq_{wid}",
            }
        return out

    gate_pass = _gate(
        results, rows_by_id, window=date(2026, 3, 17), trino_paired=paired(lambda wid, rows: rows)
    )
    assert gate_pass["trino_pairing_present"] is True
    assert gate_pass["full_parity_accepted"] is True

    def flip(wid: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if wid == "W01" and rows:
            return [{**rows[0], "player": "OTHER"}]
        return rows

    gate_fail = _gate(results, rows_by_id, window=date(2026, 3, 17), trino_paired=paired(flip))
    w01 = next(c for c in gate_fail["workload_comparisons"] if c["workload_id"] == "W01")
    assert w01["full_parity_status"] == "value_mismatch"
    assert gate_fail["full_parity_accepted"] is False


def test_gate_pairing_passes_when_trino_serializes_metric_as_decimal_string() -> None:
    """The maintenance-window W02 case: DuckDB float vs Trino DECIMAL string.

    Same double, different serialization -> full_parity_status must be pass (the
    numeric canonicalization collapses it), and the stored artifact hash is
    IGNORED in favour of a recompute from rows under the current code.
    """
    duck_rows = [{"player": "A", "team": "T", "metric": 1.9322033898305084}]
    results = [_duck_result("W01", 1, duck_rows, decimal_typed=True)]
    rows_by_id = {"W01": duck_rows}
    paired = {
        "W01": {
            "workload_id": "W01",
            "row_count": 1,
            # Trino DECIMAL text ...085 -- the ADJACENT double (1-ULP arithmetic
            # divergence), collapsed by the scoped quantization for decimal_typed.
            "rows": [{"player": "A", "team": "T", "metric": "1.9322033898305085"}],
            # A STALE stored hash (old-code) that must NOT trip hash_mismatch.
            "result_hash_stable": "stale_old_code_hash",
            "query_id": "tq_W01",
        }
    }
    gate = _gate(results, rows_by_id, window=date(2026, 3, 17), trino_paired=paired)
    w01 = next(c for c in gate["workload_comparisons"] if c["workload_id"] == "W01")
    assert w01["full_parity_status"] == "pass"
    # The stored (stale) hash is retained for evidence but not used for the gate.
    assert w01["trino_result_hash_stable_stored"] == "stale_old_code_hash"
    assert w01["trino_result_hash_stable"] != "stale_old_code_hash"


def test_gate_emits_decimal_typed_warning() -> None:
    results, rows_by_id = _full_results()
    results = [r for r in results if r["workload_id"] != "W02"]
    results.append(_duck_result("W02", 1, [_row("p", 0.9)], decimal_typed=True))
    gate = _gate(results, rows_by_id, window=date(2026, 3, 17))
    assert gate["duckdb_side_accepted"] is True  # warning does not block
    assert any("DECIMAL-typed in Trino" in w and w.startswith("W02") for w in gate["warnings"])


def test_gate_full_parity_row_count_mismatch() -> None:
    results, rows_by_id = _full_results()
    paired = {
        "W01": {
            "workload_id": "W01",
            "row_count": 999,  # deliberate row-count mismatch
            "rows": [],
            "result_hash_stable": "x",
        }
    }
    gate = _gate(results, rows_by_id, window=date(2026, 3, 17), trino_paired=paired)
    w01 = next(c for c in gate["workload_comparisons"] if c["workload_id"] == "W01")
    assert w01["full_parity_status"] == "row_count_mismatch"


def test_load_trino_paired_baseline_absent_returns_none(tmp_path: Path) -> None:
    assert parity.load_trino_paired_baseline(None) is None
    assert parity.load_trino_paired_baseline(tmp_path / "missing.json") is None


# ---------------------------------------------------------------------------
# Bootstrap replay (per-file, dependency order, gold_ml skip) with a fake conn
# ---------------------------------------------------------------------------
class _FakeConn:
    def __init__(self) -> None:
        self.executed: list[str] = []

    def execute(self, sql: str) -> None:
        self.executed.append(sql)


def test_replay_bootstrap_manifest_order_and_gold_ml_skip(tmp_path: Path) -> None:
    ported = tmp_path / "ported"
    ported.mkdir()
    (ported / "a.sql").write_text("-- create; view a\nCREATE VIEW a AS SELECT 1;", encoding="utf-8")
    (ported / "b.sql").write_text("CREATE VIEW b AS SELECT 2;", encoding="utf-8")
    (ported / "gated.sql").write_text("CREATE VIEW g AS SELECT 3;", encoding="utf-8")
    manifest = {
        "gold": [{"schema": "gold", "name": "a", "file": "a.sql"}],
        "views": [
            {"schema": "ev", "name": "b", "file": "b.sql"},
            {"schema": "gm", "name": "g", "file": "gated.sql", "gold_ml_gated": True},
        ],
    }
    manifest_path = tmp_path / "bootstrap_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    conn = _FakeConn()
    replayed = parity.replay_bootstrap_manifest(
        conn,
        lake_bucket="some-lake",
        layers=["gold", "views"],
        manifest_path=manifest_path,
        ported_root=ported,
    )
    assert [r["name"] for r in replayed] == ["a", "b"]  # gated 'g' skipped, order preserved
    assert len(conn.executed) == 2
    assert "CREATE VIEW a" in conn.executed[0]


def test_bootstrap_layers_include_agent_views_between_views_and_gold_powerbi() -> None:
    """The thin agent-marts alias layer (agent.agent_player_round /
    agent.agent_team_round, over the evidence_views 'views' layer) must replay
    AFTER 'views' (its two entries select from evidence_views.v_*) and BEFORE
    gold_powerbi, so DuckDB's create-time view-reference binding never fails."""
    assert list(parity.BOOTSTRAP_LAYERS) == [
        "gold",
        "views",
        "agent_views",
        "gold_powerbi_base",
        "gold_powerbi_views",
        "contract_views",
    ]


def test_replay_bootstrap_manifest_replays_agent_views_layer_after_views(tmp_path: Path) -> None:
    """Extension of the layer-order/gold_ml-skip test above: an
    'agent_views' entry that SELECTs from a 'views' entry replays successfully
    and in the right order when both layers are requested together -- the same
    dependency shape as the real agent_player_round/agent_team_round aliases
    over v_player_round_combat/v_team_round_combat."""
    ported = tmp_path / "ported"
    ported.mkdir()
    (ported / "b.sql").write_text("CREATE VIEW b AS SELECT 2;", encoding="utf-8")
    (ported / "agent_alias.sql").write_text(
        "CREATE VIEW agent_alias AS SELECT * FROM b;", encoding="utf-8"
    )
    manifest = {
        "views": [{"schema": "ev", "name": "b", "file": "b.sql"}],
        "agent_views": [
            {"schema": "agent", "name": "agent_alias", "file": "agent_alias.sql"}
        ],
    }
    manifest_path = tmp_path / "bootstrap_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    conn = _FakeConn()
    replayed = parity.replay_bootstrap_manifest(
        conn,
        lake_bucket="some-lake",
        layers=["views", "agent_views"],
        manifest_path=manifest_path,
        ported_root=ported,
    )
    assert [r["name"] for r in replayed] == ["b", "agent_alias"]
    assert len(conn.executed) == 2
    assert "CREATE VIEW b" in conn.executed[0]
    assert "CREATE VIEW agent_alias" in conn.executed[1]


# ---------------------------------------------------------------------------
# main(): window guard short-circuit writes artifacts without touching MinIO
# ---------------------------------------------------------------------------
def test_main_early_window_blocks_without_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_dir = tmp_path / "parity"
    report = tmp_path / "report.md"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "duckdb_governed_parity.py",
            "--fail-on-blockers",
            "--window-start",
            "2026-02-01",
            "--window-end",
            "2026-02-16",
            "--output-dir",
            str(output_dir),
            "--report-output",
            str(report),
        ],
    )
    assert parity.main() == 2
    summary = json.loads((output_dir / "summary.json").read_text(encoding="utf-8"))
    assert summary["task_id"] == parity.TASK_ID
    assert summary["status"] == "blocked"
    assert summary["gate"]["window_pinned_ok"] is False
    assert report.exists()


def test_main_skip_execution_valid_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_dir = tmp_path / "parity"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "duckdb_governed_parity.py",
            "--skip-execution",
            "--output-dir",
            str(output_dir),
            "--report-output",
            str(tmp_path / "report.md"),
        ],
    )
    assert parity.main() == 0  # no --fail-on-blockers
    summary = json.loads((output_dir / "summary.json").read_text(encoding="utf-8"))
    assert summary["gate"]["duckdb_side_accepted"] is False
    assert (output_dir / "parity_duckdb_vs_trino.json").exists()
