"""
Gold window-scope contract tests — CI-safe (no live engine required).

HISTORY
------------------------------------------
These tests originally enforced the earlier "incremental Approach 2" contract on
gold marts declared as ``materialized='incremental'``:
  * exceptions.raise_compiler_error guard on var('match_id')/var('map_partition'),
    firing on ALL build modes (not wrapped in {% if is_incremental() %}), so a
    narrowed var could never silently recreate a table from a subset; and
  * an is_incremental()-guarded pre_hook DELETE for idempotent window replacement.

The migration replaced that architecture: every terminal gold mart
is now a dbt PYTHON model (models/marts/gold/<name>.py) materialized as a "table"
that reads a [DBT_WINDOW_START_DATE, DBT_WINDOW_END_DATE] window from env vars and
writes it to Delta via write_gold_delta() with a match_date replace_predicate. The
old .sql incremental marts survive only as <name>.sql.disabled (excluded from dbt
runs and from the *.sql glob), so the incremental-guard assertions asserted against
dead files and either errored (path gone) or passed vacuously (empty model set).

WHAT IS ENFORCED NOW
--------------------
The SAFETY PROPERTY the old guard protected — a build can never be silently narrowed
to a single match_id/map_partition and destroy the rest of the window — is preserved
by the new architecture and is what these tests now assert against the .py marts:

  1. The earlier incremental pattern is fully retired: no ACTIVE .sql gold mart still
     declares materialized='incremental' (only .sql.disabled reference copies).
  2. Every windowed terminal mart (.py) is scoped by the DBT_WINDOW_*_DATE env-var
     window, raises if the window is missing, and does NOT narrow the write by a
     match_id / map_partition var (which would truncate the rest of the window).

PHASE 2.3 EXTRACTION — WHERE THE GUARANTEE NOW LIVES
--------------------------------------------------------------
Before 2.3, every windowed .py mart carried the window read + emptiness guard INLINE
as literal source text::

    window_start = os.environ.get("DBT_WINDOW_START_DATE", "")
    window_end = os.environ.get("DBT_WINDOW_END_DATE", "")
    if not window_start or not window_end:
        raise RuntimeError("<mart>.py requires DBT_WINDOW_*_DATE env vars.")

and this test keyed the windowed-mart selector on that literal ``DBT_WINDOW_START_DATE``
token plus an ``if not ... raise`` regex. 2.3 extracted that identical read + guard into
``gold_pipeline.model_bootstrap.require_window_dates()`` and each mart now delegates::

    window_start, window_end = require_window_dates()

The SAFETY PROPERTY is unchanged (a windowed mart still fails fast on a missing/empty
window and is still scoped to that window). What moved is the ENFORCEMENT LOCUS: from an
inline literal + guard characterized by source-text scan, to a single validated helper the
marts delegate to. This test therefore re-keys ``_windowed_py_marts()`` on the
``require_window_dates(`` call site (+ ``write_gold_delta``), asserts each selected mart
delegates to the helper, and exercises the helper's fail-fast behaviour directly against
the SHIPPED symbol — rather than re-asserting the now-deleted inline literal. The
match_date ``replace_predicate`` stays INLINE in every mart, so its regex subtest is kept
verbatim. P0.8 in test_plan09_phase0a_guards.py proves the re-keyed selector returns the
SAME 15-mart membership (incl. gold_opening_duels) as the pre-2.3 token-based selector.

The live emptied-date / window-replacement behaviour (a re-run of a match_date window
fully replaces those partitions with no orphan rows, including dates that drop to zero
eligible maps) still requires a running engine + Delta stack and remains integration-
gated via the dbt singular test
tests/gold/gold_opening_duels_window_replacement_idempotent.sql — out of scope for
this offline unit gate.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
GOLD_MODELS_DIR = REPO_ROOT / "models" / "marts" / "gold"

_INCREMENTAL_RE = re.compile(r"""materialized\s*=\s*['"]incremental['"]""")
# Phase 2.3: the windowed-mart selector is re-keyed off the extracted
# require_window_dates() call site. Pre-2.3 this was _WINDOW_ENV_RE = re.compile(
# r"DBT_WINDOW_START_DATE") scanning for the inline env-var read; that literal read no
# longer lives in the marts (it moved into gold_pipeline.model_bootstrap), so the
# selector now keys on the helper delegation instead.
_REQUIRE_WINDOW_RE = re.compile(r"require_window_dates\(")
# Jinja var()-based narrowing that the earlier guard existed to forbid.
_MATCH_ID_VAR_RE = re.compile(r"""var\(\s*['"]match_id['"]""")
_MAP_PARTITION_VAR_RE = re.compile(r"""var\(\s*['"]map_partition['"]""")


def _active_gold_sql_models() -> list[Path]:
    """Gold mart .sql files that dbt would actually build (excludes .sql.disabled)."""
    return sorted(GOLD_MODELS_DIR.glob("*.sql"))


def _windowed_py_marts() -> list[Path]:
    """Terminal gold Python marts scoped by the DBT_WINDOW_*_DATE env-var window.

    These are the successors to the old incremental .sql marts (fact marts).
    Dimension models (dim_players/dim_team) are full-refresh and intentionally
    carry no window, so they are excluded.
    """
    results = []
    for py_file in sorted(GOLD_MODELS_DIR.glob("*.py")):
        text = py_file.read_text(encoding="utf-8")
        # Phase 2.3: a windowed mart is one that delegates its window read+guard to
        # require_window_dates() AND writes it to Delta via write_gold_delta(). The
        # full-refresh dims (dim_players/dim_team) call neither require_window_dates()
        # (they carry no window) and so are excluded, exactly as the pre-2.3
        # DBT_WINDOW_START_DATE-token selector excluded them.
        if _REQUIRE_WINDOW_RE.search(text) and "write_gold_delta" in text:
            results.append(py_file)
    return results


class GoldIncrementalPatternRetiredTests(unittest.TestCase):
    """The earlier materialized='incremental' gold-mart pattern must stay retired."""

    def test_no_active_sql_gold_mart_is_incremental(self) -> None:
        offenders = [
            p.name
            for p in _active_gold_sql_models()
            if _INCREMENTAL_RE.search(p.read_text(encoding="utf-8"))
        ]
        self.assertEqual(
            [],
            offenders,
            msg=(
                "The incremental-append gold-mart pattern was retired to "
                ".sql.disabled by the DuckDB Python-model migration. "
                f"These ACTIVE .sql marts declare materialized='incremental' again: {offenders}. "
                "If incremental marts are being reintroduced, restore the date-window-only "
                "guard contract and re-add its tests (see this file's git history)."
            ),
        )

    def test_no_sql_disabled_reference_copies_remain(self) -> None:
        # The 17 *.sql.disabled reference copies (Trino-materialized
        # gold marts, kept only until full-history DuckDB/Trino parity was proven —
        # the parity check closed with parity=0) were deleted along with the rest of
        # the retired Trino build path. This test used to assert the opposite (that
        # the .sql.disabled files must survive); it is inverted here to guard against
        # a regression that reintroduces stale reference copies now that they are gone.
        disabled = sorted(GOLD_MODELS_DIR.glob("*.sql.disabled"))
        self.assertEqual(
            [],
            disabled,
            msg=(
                "Expected no *.sql.disabled reference copies (deleted); "
                f"found: {[p.name for p in disabled]}"
            ),
        )


class GoldWindowScopeContractTests(unittest.TestCase):
    """
    Every windowed terminal gold Python mart must be scoped by a fail-fast window and
    must NOT narrow its write by a match_id/map_partition var.

    This preserves the exact safety property the earlier incremental guard protected:
    a build can never be silently reduced to a single map subset and truncate the rest
    of the window.

    Phase 2.3: the window read + emptiness guard was extracted from inline
    literals into gold_pipeline.model_bootstrap.require_window_dates(). The enforcement
    moved from an inline literal each mart repeated to a single validated helper the
    marts delegate to, so this class now asserts (a) each windowed mart delegates to
    require_window_dates(), and (b) the SHIPPED helper actually fails fast on a
    missing/empty window — rather than re-scanning for the now-deleted inline read+raise.
    """

    def test_windowed_marts_exist(self) -> None:
        marts = _windowed_py_marts()
        self.assertGreater(
            len(marts),
            0,
            msg="Expected at least one windowed gold Python mart in models/marts/gold/.",
        )
        names = {m.stem for m in marts}
        self.assertIn(
            "gold_opening_duels",
            names,
            msg="gold_opening_duels (the pilot mart) must be a windowed .py mart.",
        )

    def test_windowed_marts_delegate_window_read_to_require_window_dates(self) -> None:
        # Post-2.3 each windowed mart must obtain its [start, end] window from the
        # extracted helper (which fails fast on a missing/empty window) rather than
        # re-reading the env vars inline. Selection already keys on this call site, so
        # assert the set is non-empty first to keep the per-mart loop non-vacuous.
        marts = _windowed_py_marts()
        self.assertGreater(
            len(marts),
            0,
            msg="Expected at least one windowed gold Python mart to check for delegation.",
        )
        for mart in marts:
            with self.subTest(mart=mart.name):
                text = mart.read_text(encoding="utf-8")
                self.assertRegex(
                    text,
                    r"window_start,\s*window_end\s*=\s*require_window_dates\(\)",
                    msg=(
                        f"{mart.name} must obtain its window via "
                        "`window_start, window_end = require_window_dates()` (the extracted "
                        "fail-fast guard), not by re-reading the env vars inline."
                    ),
                )
                self.assertRegex(
                    text,
                    r"from\s+gold_pipeline\.model_bootstrap\s+import\s+.*require_window_dates",
                    msg=(
                        f"{mart.name} must import require_window_dates from "
                        "gold_pipeline.model_bootstrap (on its post-marker-walk import path). "
                        "Symbol order and additional imports are tolerated."
                    ),
                )

    def test_require_window_dates_helper_fails_fast_on_missing_or_empty_window(self) -> None:
        # Behavioral half of the guarantee: the shipped helper the marts now delegate to
        # must raise (no silent unbounded build) when either bound is missing or empty,
        # and must return the exact (start, end) tuple when both are set — proving the
        # helper-fed window is byte-identical to the old inline read.
        import os
        from gold_pipeline.model_bootstrap import require_window_dates

        start_key, end_key = "DBT_WINDOW_START_DATE", "DBT_WINDOW_END_DATE"
        saved = {k: os.environ.get(k) for k in (start_key, end_key)}
        try:
            # both missing -> raise
            for k in (start_key, end_key):
                os.environ.pop(k, None)
            with self.assertRaises(RuntimeError):
                require_window_dates()
            # one set, one empty -> still raise
            os.environ[start_key] = "2026-02-17"
            os.environ[end_key] = ""
            with self.assertRaises(RuntimeError):
                require_window_dates()
            # one empty, one set -> still raise
            os.environ[start_key] = ""
            os.environ[end_key] = "2026-06-30"
            with self.assertRaises(RuntimeError):
                require_window_dates()
            # both set -> returns them verbatim (byte-identical to the old inline read)
            os.environ[start_key] = "2026-02-17"
            os.environ[end_key] = "2026-06-30"
            self.assertEqual(("2026-02-17", "2026-06-30"), require_window_dates())
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    def test_windowed_marts_write_delta_with_match_date_replace_predicate(self) -> None:
        # replace_predicate stays INLINE in every mart post-2.3 (only the window read was
        # extracted), so this regex subtest is kept verbatim. Guard non-vacuity first.
        marts = _windowed_py_marts()
        self.assertGreater(len(marts), 0, msg="Expected windowed marts to check.")
        for mart in marts:
            with self.subTest(mart=mart.name):
                text = mart.read_text(encoding="utf-8")
                # The window overwrite is keyed on match_date only — the successor of the
                # old match_date-only pre_hook DELETE.
                self.assertIn("write_gold_delta", text)
                self.assertRegex(
                    text,
                    r"replace_predicate\s*=\s*[(\s]*f?\"match_date\s*>=\s*DATE",
                    msg=(
                        f"{mart.name} must overwrite by a match_date window predicate "
                        "(replace_predicate = f\"match_date >= DATE '...' AND match_date <= DATE '...'\")."
                    ),
                )

    def test_windowed_marts_do_not_narrow_by_match_id_or_map_partition_var(self) -> None:
        # The earlier guard forbade single-map narrowing via var('match_id')/var('map_partition');
        # the Python marts have no such var path at all. Assert it never creeps back in.
        marts = _windowed_py_marts()
        self.assertGreater(len(marts), 0, msg="Expected windowed marts to check.")
        for mart in marts:
            with self.subTest(mart=mart.name):
                text = mart.read_text(encoding="utf-8")
                self.assertIsNone(
                    _MATCH_ID_VAR_RE.search(text),
                    msg=(
                        f"{mart.name} must not narrow its write by a match_id var. "
                        "Re-parse the whole match_date window instead."
                    ),
                )
                self.assertIsNone(
                    _MAP_PARTITION_VAR_RE.search(text),
                    msg=(
                        f"{mart.name} must not narrow its write by a map_partition var. "
                        "Re-parse the whole match_date window instead."
                    ),
                )


if __name__ == "__main__":
    unittest.main()
