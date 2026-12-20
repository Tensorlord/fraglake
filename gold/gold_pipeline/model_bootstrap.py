"""
gold_pipeline/model_bootstrap.py
--------------------------------
Shared bootstrap helpers for the DuckDB + Delta gold dbt-duckdb Python models
(plan09 Phase 2.1).

Currently exposes ``registered_refs`` -- the extraction of the register/unregister
pattern every windowed gold mart repeats inline today -- and ``require_window_dates``
-- the extraction of the ``DBT_WINDOW_START_DATE`` / ``DBT_WINDOW_END_DATE`` env-var
read + emptiness guard every windowed gold mart repeats inline today (plan09 Phase 2.3).
See the Phase-0 characterization guard
``gold/tests/test_plan09_phase0a_guards.py`` (search for "TARGET CONTRACT" /
``_registered_refs_target_contract``) which pins the exact enter/exit semantics this
helper must satisfy.

UPDATE: the inline per-model ``sys.path.insert`` marker-walk described above
as blocking this module's import has been REMOVED from every gold model. ``dbt`` is a
console-script entry point, so a python model exec'd by dbt-duckdb's ``run_python_job``
never saw the project root on ``sys.path`` by default -- that gap is now closed by
setting ``PYTHONPATH`` to the gold project root wherever ``dbt`` is invoked (the
gold run container: ``lake_runs`` sets it; the host-venv/driven path:
``gold/scripts/rebuild_gold_dbt_weekly.py``'s ``build_window_env()``), rather than per-model ``sys.path`` mutation. Every gold model
now does a plain top-level ``from gold_pipeline... import ...`` like any other package
import -- no bootstrap function needed or provided here for that part.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from datetime import date
from typing import Iterator


def require_window_dates() -> tuple[str, str]:
    """Read the ``[DBT_WINDOW_START_DATE, DBT_WINDOW_END_DATE]`` build window from the
    environment, raising ``RuntimeError`` if either bound is missing, empty, or not a
    well-formed ISO-8601 date.

    This is the extracted equivalent of the inline read + emptiness guard every
    windowed gold mart repeated before plan09 Phase 2.3::

        window_start = os.environ.get("DBT_WINDOW_START_DATE", "")
        window_end = os.environ.get("DBT_WINDOW_END_DATE", "")
        if not window_start or not window_end:
            raise RuntimeError("<model>.py requires DBT_WINDOW_START_DATE and DBT_WINDOW_END_DATE env vars.")

    plus a boundary-hardening format check added at plan09 Phase 2.3.G,
    which parses each bound via ``datetime.date.fromisoformat`` and raises
    ``RuntimeError`` (rather than ``argparse.ArgumentTypeError``) for consistency with
    the existing emptiness guard below.

    Semantics:
      * Each var is read with a ``""`` default, so a missing var reads as empty.
      * EMPTINESS CHECK (unchanged, runs FIRST): the guard fires when EITHER bound is
        falsy (missing OR empty string), matching ``if not window_start or not
        window_end``, and raises ``RuntimeError`` naming both env vars -- identical to
        the pre-2.3.G behavior.
      * FORMAT CHECK (new, runs AFTER emptiness passes): each non-empty bound must
        parse via ``datetime.date.fromisoformat``. A malformed value (wrong format,
        stray quote, non-date string, etc.) raises ``RuntimeError`` naming the
        SPECIFIC offending env var (``DBT_WINDOW_START_DATE`` or
        ``DBT_WINDOW_END_DATE``) and echoing the bad value.
      * On success returns ``(window_start, window_end)`` -- the same two strings the
        inline read produced (verbatim, not the parsed ``date`` objects), so a
        well-formed input's ``sql = f"..."`` interpolation is byte-identical to before.

    Returns:
        ``(window_start, window_end)`` -- both guaranteed non-empty and ISO-8601
        parseable.

    Raises:
        RuntimeError: if ``DBT_WINDOW_START_DATE`` or ``DBT_WINDOW_END_DATE`` is
        missing, empty, or not a well-formed ``YYYY-MM-DD`` date.
    """
    window_start = os.environ.get("DBT_WINDOW_START_DATE", "")
    window_end = os.environ.get("DBT_WINDOW_END_DATE", "")
    if not window_start or not window_end:
        raise RuntimeError(
            "Windowed gold marts require DBT_WINDOW_START_DATE and DBT_WINDOW_END_DATE env vars."
        )
    for var_name, value in (
        ("DBT_WINDOW_START_DATE", window_start),
        ("DBT_WINDOW_END_DATE", window_end),
    ):
        try:
            date.fromisoformat(value)
        except ValueError as exc:
            raise RuntimeError(
                f"Windowed gold marts require {var_name} to be a well-formed "
                f"YYYY-MM-DD date; got {value!r}."
            ) from exc
    return window_start, window_end


@contextmanager
def registered_refs(con, prefix: str, refs: dict) -> Iterator[list[str]]:
    """Register ``{prefix}{name}`` for every ``name`` in *refs* on enter and
    unregister ALL of them on exit -- including when the wrapped body raises.

    This is the extracted form of the inline pattern every registering gold mart
    repeats today::

        for view_name, rel in _refs.items():
            con.register(f"_xxx_{view_name}", rel)
        ...  # build/execute SQL, write Delta
        for view_name in _refs:
            try:
                con.unregister(f"_xxx_{view_name}")
            except Exception:
                pass

    Enter/exit contract (pinned by test_plan09_phase0a_guards.py's
    ``_registered_refs_target_contract``):
      * ENTER: for each ``name`` in ``refs`` (iteration order preserved),
        ``con.register(f"{prefix}{name}", refs[name])``.
      * EXIT (``try/finally``): ``con.unregister(f"{prefix}{name}")`` for every name,
        even if the body raised. The teardown swallows per-name unregister errors so
        one failing name cannot leave the rest registered -- this preserves the
        defensive ``try/except Exception: pass`` semantics of the original inline
        teardown while adding the on-raise cleanup guarantee the pattern lacked.

    Args:
        con:    A DuckDB connection (or any object exposing ``register(name, rel)``
                and ``unregister(name)``).
        prefix: The per-model view-name prefix, e.g. ``"_gds_"``. Preserved verbatim.
        refs:   Mapping of unprefixed view name -> relation object to register.

    Yields:
        The list of fully-prefixed names that were registered, in registration order.
    """
    names = [f"{prefix}{name}" for name in refs]
    for name, rel in zip(names, refs.values()):
        con.register(name, rel)
    try:
        yield names
    finally:
        for name in names:
            try:
                con.unregister(name)
            except Exception:
                pass
