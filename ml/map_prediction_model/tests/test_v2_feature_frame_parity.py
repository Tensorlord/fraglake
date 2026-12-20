"""Numerical parity test for the set-based / MV-backed v2 feature frame rewrite.

An earlier change rewrote ``hltv_ml.f_v2_team_matchup_feature_frame`` to scan indexed
materialized views (``mv_map_prediction_team_veto_events`` /
``mv_map_prediction_team_map_results`` / ``mv_map_prediction_team_match_results``)
instead of rebuilding the full-history dynamic views on every call. The math,
smoothing, leakage boundaries, and RETURNS TABLE contract are unchanged.

This test asserts EXACT feature parity between the rewritten function and a
reference function (``f_v2_team_matchup_feature_frame_ref``) that is a verbatim
copy of the prior, view-based definition. For a bounded sample of matches it
compares every feature cell:
  - NUMERIC columns: absolute difference <= 1e-9 (NULLs must match positionally)
  - INTEGER / BIGINT / TEXT columns: exact equality (NULLs must match)

Requirements / how to run (local Docker Postgres with full data):

  1. Apply the rewrite migration:
       docker exec -i esports-postgres-1 psql -U airflow -d cs_platform \
         < map_prediction_model/migrations/20260601_materialize_v2_history_sources.sql

  2. Install the reference (view-based) function used only by this test:
       docker exec -i esports-postgres-1 psql -U airflow -d cs_platform \
         < map_prediction_model/tests/_parity_ref_fn.sql

  3. Run:
       MAP_MODEL_PARITY_DB_URL=postgresql+psycopg2://test_user:test_password@127.0.0.1:5433/cs_platform \
       python -m pytest \
         map_prediction_model/tests/test_v2_feature_frame_parity.py -v

If neither MAP_MODEL_PARITY_DB_URL nor a reachable DB / reference function is
present, the test SKIPS (so it never red-fails CI that lacks the local DB).
"""

from __future__ import annotations

import os
from decimal import Decimal

import pytest

sqlalchemy = pytest.importorskip("sqlalchemy")
from sqlalchemy import create_engine, text  # noqa: E402

# Default to the documented local Docker Postgres URL.
DB_URL = os.environ.get(
    "MAP_MODEL_PARITY_DB_URL",
    "postgresql+psycopg2://test_user:test_password@127.0.0.1:5433/cs_platform",
)

# Number of most-recent trainable matches to compare. Bounded to keep the probe
# well under the operational safety limits (never query the unbounded frame).
SAMPLE_SIZE = int(os.environ.get("MAP_MODEL_PARITY_SAMPLE", "40"))

NUMERIC_TOLERANCE = Decimal("1e-9")

REF_FN = "hltv_ml.f_v2_team_matchup_feature_frame_ref"
NEW_FN = "hltv_ml.f_v2_team_matchup_feature_frame"

# Key columns identifying a feature row within a single match's frame.
KEY_COLS = ("team_role", "candidate_map")


def _engine():
    try:
        eng = create_engine(DB_URL)
        with eng.connect() as conn:
            conn.execute(text("SELECT 1"))
        return eng
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"parity DB not reachable ({DB_URL}): {exc}")


def _require_ref_fn(conn) -> None:
    exists = conn.execute(
        text(
            "SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'hltv_ml' AND p.proname = 'f_v2_team_matchup_feature_frame_ref'"
        )
    ).first()
    if not exists:
        pytest.skip(
            "reference function f_v2_team_matchup_feature_frame_ref missing; "
            "load map_prediction_model/tests/_parity_ref_fn.sql first"
        )


def _sample_matches(conn):
    rows = conn.execute(
        text(
            """
            SET statement_timeout = '60s';
            """
        )
    )
    rows = conn.execute(
        text(
            """
            SELECT
              mb.match_datetime,
              mb.best_of,
              mb.match_format,
              mb.team1_hltv_id AS team_x,
              mb.team2_hltv_id AS team_y
            FROM hltv_ml.v_map_prediction_match_base mb
            JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
              ON tvm.match_key = mb.match_key
            WHERE mb.match_datetime IS NOT NULL
            ORDER BY mb.match_datetime DESC
            LIMIT :n
            """
        ),
        {"n": SAMPLE_SIZE},
    ).fetchall()
    return rows


def _call(conn, fn_name, m):
    res = conn.execute(
        text(
            f"""
            SELECT * FROM {fn_name}(
              p_match_datetime => :dt,
              p_best_of => :bo,
              p_match_format => :fmt,
              p_team_x_hltv_id => :tx,
              p_team_y_hltv_id => :ty
            )
            """
        ),
        {
            "dt": m.match_datetime,
            "bo": m.best_of,
            "fmt": m.match_format,
            "tx": m.team_x,
            "ty": m.team_y,
        },
    )
    cols = list(res.keys())
    out = {}
    for row in res.fetchall():
        d = dict(zip(cols, row))
        key = tuple(d[k] for k in KEY_COLS)
        out[key] = d
    return cols, out


def _cells_equal(col, a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int,)) and isinstance(b, (int,)):
        return a == b
    if isinstance(a, Decimal) or isinstance(b, Decimal) or isinstance(a, float) or isinstance(b, float):
        try:
            return abs(Decimal(str(a)) - Decimal(str(b))) <= NUMERIC_TOLERANCE
        except Exception:  # noqa: BLE001
            return a == b
    return a == b


def test_v2_feature_frame_exact_parity():
    eng = _engine()
    mismatches = []
    compared_cells = 0
    compared_matches = 0
    with eng.connect() as conn:
        _require_ref_fn(conn)
        conn.execute(text("SET statement_timeout = '60s'"))
        matches = _sample_matches(conn)
        if not matches:
            pytest.skip("no trainable matches available in DB")

        for m in matches:
            ref_cols, ref_rows = _call(conn, REF_FN, m)
            new_cols, new_rows = _call(conn, NEW_FN, m)

            assert ref_cols == new_cols, (
                f"column set/order drift: ref={ref_cols} new={new_cols}"
            )
            assert set(ref_rows.keys()) == set(new_rows.keys()), (
                f"row-key set differs for match {m.match_datetime} "
                f"{m.team_x} vs {m.team_y}: "
                f"ref-only={set(ref_rows) - set(new_rows)} "
                f"new-only={set(new_rows) - set(ref_rows)}"
            )

            compared_matches += 1
            for key, ref_row in ref_rows.items():
                new_row = new_rows[key]
                for col in ref_cols:
                    compared_cells += 1
                    if not _cells_equal(col, ref_row[col], new_row[col]):
                        mismatches.append(
                            (m.match_datetime, m.team_x, m.team_y, key, col,
                             ref_row[col], new_row[col])
                        )

    print(
        f"\nParity: compared {compared_matches} matches, {compared_cells} feature cells, "
        f"{len(mismatches)} mismatches (tolerance abs<= {NUMERIC_TOLERANCE})"
    )
    if mismatches:
        sample = "\n".join(
            f"  match={dt} x={tx} y={ty} key={key} col={col} ref={rv!r} new={nv!r}"
            for dt, tx, ty, key, col, rv, nv in mismatches[:25]
        )
        pytest.fail(
            f"{len(mismatches)} mismatching feature cells (showing up to 25):\n{sample}"
        )


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v", "-s"]))
