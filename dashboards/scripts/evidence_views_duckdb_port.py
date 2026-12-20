#!/usr/bin/env python3
"""Pure port transform: Trino-dialect ``evidence_views`` SQL -> DuckDB dialect.

This module holds ONE pure function, ``port_view_sql``, that mechanically
derives the DuckDB-dialect body of an evidence view from its Trino-dialect
reference body in ``dashboards/sql/evidence_views/*.sql``. It applies exactly
the three transforms authorized by the acceptance criteria and nothing
else:

1. Drop the ``main.`` catalog prefix in front of ``evidence_views.`` and
   ``gold.`` qualified references (DuckDB has no catalog level here; views
   are registered directly under the ``evidence_views`` / ``gold`` schemas).
2. Strip ``SECURITY DEFINER`` / ``security definer`` (Trino-only view
   privilege modifier; DuckDB has no such clause and errors on it).
3. Drop the ``CAST(<id> AS varchar)`` workaround that Trino's strict
   ``concat()`` required for non-string arguments. DuckDB's ``concat()``
   implicitly casts (verified: ``concat('steam_', 123::BIGINT)`` ->
   ``'steam_123'``), so the explicit cast is a pure no-op post-port and is
   removed to satisfy the "drop varchar-cast workarounds" acceptance
   criterion. Only ``AS varchar`` casts are touched -- ``AS double`` casts
   (e.g. inside ``avg(CAST(n.kills AS double))``) are a real semantic
   coercion (integer column fed to ``avg()``) and are NEVER touched.

No other rewriting happens. In particular ``max_by(...)`` calls are passed
through completely verbatim (38 occurrences across the 21 views are
tie-break-sensitive per the acceptance criteria).

This module is imported by two things:
- The one-time generation step that produced
  ``dashboards/sql/evidence_views_duckdb/*.sql`` from
  ``dashboards/sql/evidence_views/*.sql`` (invoke this file's ``main()``).
- ``dashboards/tests/test_evidence_views_duckdb_sync.py``, which re-derives
  the expected DuckDB body from each Trino reference file at test time and
  asserts it is byte-identical to the committed ported file. This is the
  sync-guard: any future edit to a reference view that is not mirrored into
  the DuckDB port (or vice versa in a way that changes semantics) fails CI.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REFERENCE_DIR = REPO_ROOT / "dashboards" / "sql" / "evidence_views"
PORTED_DIR = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"

# Regex: SECURITY DEFINER modifier (Trino view privilege clause), any case,
# with the whitespace that precedes it (so removal doesn't leave a double
# space before "AS").
_SECURITY_DEFINER_RE = re.compile(r"[ \t]+SECURITY[ \t]+DEFINER", re.IGNORECASE)

# Regex: CAST(<simple-expr> AS varchar) with no nested parens in the
# expression (true for every occurrence in the 21 reference views --
# verified by inspection: all 11 hits are single column references used as
# concat() arguments). The [^()]+ char-class cannot match nested-arg casts
# like CAST(func(x) AS varchar), but this is acceptable: all current
# occurrences are simple single-column casts. Extend the regex if nested
# casts ever appear.
_VARCHAR_CAST_RE = re.compile(
    r"CAST\(\s*([^()]+?)\s+AS\s+VARCHAR\s*\)",
    re.IGNORECASE,
)

_MAIN_EVIDENCE_VIEWS_DOT_RE = re.compile(r"\bmain\.evidence_views\.", re.IGNORECASE)
_MAIN_GOLD_DOT_RE = re.compile(r"\bmain\.gold\.", re.IGNORECASE)
# Bare "main.evidence_views" with no trailing dot -- only appears in the
# leading `create schema if not exists main.evidence_views;` DDL line.
_MAIN_EVIDENCE_VIEWS_BARE_RE = re.compile(r"\bmain\.evidence_views\b", re.IGNORECASE)


def port_view_sql(source_text: str) -> str:
    """Derive the DuckDB-dialect view body from a Trino-dialect reference body."""
    text = source_text
    text = _SECURITY_DEFINER_RE.sub("", text)
    text = _MAIN_EVIDENCE_VIEWS_DOT_RE.sub("evidence_views.", text)
    text = _MAIN_GOLD_DOT_RE.sub("gold.", text)
    text = _MAIN_EVIDENCE_VIEWS_BARE_RE.sub("evidence_views", text)
    text = _VARCHAR_CAST_RE.sub(lambda m: m.group(1).strip(), text)
    return text


def iter_reference_files() -> list[Path]:
    return sorted(REFERENCE_DIR.glob("*.sql"))


def main() -> None:
    PORTED_DIR.mkdir(parents=True, exist_ok=True)
    for source_path in iter_reference_files():
        ported_text = port_view_sql(source_path.read_text(encoding="utf-8"))
        target_path = PORTED_DIR / source_path.name
        target_path.write_text(ported_text, encoding="utf-8")
        print(f"ported {source_path.name}")


if __name__ == "__main__":
    main()
