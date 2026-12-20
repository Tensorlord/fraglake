"""
Phase-0 characterization guards — plan09 (gold-models pipeline refactor)

Covers P0.2, P0.3, P0.4, P0.5, P0.6, P0.8 from that plan's "Phase 0 — Safety net" section.
These are pure/unit tests + static source scans ONLY: no Trino/DuckDB/MinIO/network/dbt.
(P0.5 shells out to `python -m pytest` for four already-pure sibling suites — still no
external services are touched.)

Sibling task also adds files under gold/tests/ in parallel;
this file is scoped to the `test_plan09_phase0a_guards` name to avoid collisions and
does not modify any existing file.

IMPORTANT — false-assurance guard (mirrors the P0.2 lesson from the plan's revision log):
Phase 2.1 has now LANDED: `gold_pipeline.model_bootstrap.registered_refs`
exists and is imported directly below, and `ShippedRegisteredRefsContractTests` exercises
that SHIPPED symbol against a fake `con` (enter/exit + on-raise cleanup). The test-local
`_registered_refs_target_contract` reference implementation and the
`RegisteredRefsContractCharacterizationTests` that exercise it are KEPT as documentation
of the target contract that predated the extraction (and as a record of what was pinned
ahead of time) — they are a duplicate/forward-looking pin, not the regression guard for
the real helper; `ShippedRegisteredRefsContractTests` is.

UPDATE (2026-07-25): P0.2's premise that the repo-root marker-walk "stays inline
forever" has been reopened and reversed -- see `NoInlineSysPathMutationTests` and
`GoldPipelineImportBehaviorTests` below, which replace the retired source-regex
characterization of that inline logic with a negative source guard + a real behavior test.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_model_manifest import load_expected_gold_model_filenames


REPO_ROOT = Path(__file__).resolve().parents[1]  # gold/
GOLD_MODELS_DIR = REPO_ROOT / "models" / "marts" / "gold"
TESTS_DIR = Path(__file__).resolve().parent  # gold/tests/
THIS_FILE_NAME = Path(__file__).name

ALL_MODEL_FILES = sorted(GOLD_MODELS_DIR.glob("*.py"))
EXPECTED_MODEL_FILENAMES = load_expected_gold_model_filenames()
# The static dims intentionally do NOT use the register/unregister prefix pattern
# (plan09 2.1: "they do not use registered_refs").
# agent_team_rank_asof is a third static/non-windowed model (a platform_pg-sourced
# as-of dimension, same shape as dim_team/dim_players -- full-refresh, no match_date
# window, no con.register/registered_refs usage), so it joins this exclusion set.
DIM_MODEL_NAMES = {"dim_players", "dim_team", "agent_team_rank_asof"}


# ---------------------------------------------------------------------------
# P0.2 — 2026-07-25: the marker-walk retention guard below is
# RETIRED. plan09's original revision log called the per-model inline
# ``sys.path.insert`` marker-walk permanent ("never extracted into a
# callable") -- a later change deliberately reopens that decision (per the rule that
# the current state is the start of the search, not its ceiling) and removes
# it from all 20 gold model files. `import gold_pipeline` now resolves via
# PYTHONPATH set wherever `dbt` is invoked (see
# `gold_pipeline/model_bootstrap.py`'s module docstring for the mechanism +
# blast radius), not via per-file sys.path mutation. The two classes that
# used to live here (`MarkerWalkRetentionTests`, a source-regex pin on the
# inline block; `MarkerWalkResolutionCharacterizationTests`, a synthetic-tree
# characterization of logic that no longer exists in production) are replaced
# by `GoldModelManifestTests` (unchanged, moved) and `NoInlineSysPathMutationTests`
# + `GoldPipelineImportBehaviorTests` below -- a negative source guard (no
# model may reintroduce the marker-walk) plus a genuine behavior test that
# imports gold_pipeline from a model-shaped execution context, with a
# negative control proving the guard actually distinguishes "PYTHONPATH set"
# from "PYTHONPATH unset" rather than passing vacuously.
# ---------------------------------------------------------------------------

class GoldModelManifestTests(unittest.TestCase):
    def test_model_set_matches_manifest(self) -> None:
        # The expected gold model SET is pinned in the checked-in manifest
        # (gold/tests/fixtures/expected_gold_models.txt), not a hardcoded count:
        # adding/removing a gold model is a deliberate manifest edit in the same
        # commit as the model change.
        actual = {p.name for p in ALL_MODEL_FILES}
        missing = EXPECTED_MODEL_FILENAMES - actual  # in manifest, not on disk
        unexpected = actual - EXPECTED_MODEL_FILENAMES  # on disk, not in manifest
        self.assertEqual(
            EXPECTED_MODEL_FILENAMES,
            actual,
            msg=(
                "gold model set drifted from the checked-in manifest "
                "(gold/tests/fixtures/expected_gold_models.txt). "
                f"Missing from disk (in manifest only): {sorted(missing)}. "
                f"Unexpected on disk (not in manifest): {sorted(unexpected)}."
            ),
        )


class NoInlineSysPathMutationTests(unittest.TestCase):
    """No gold model may reintroduce the retired per-model
    inline ``sys.path.insert`` marker-walk (or any equivalent hand-rolled
    repo-root resolver) -- `import gold_pipeline` must stay a plain top-level
    package import in every model file."""

    # "sys.path" alone is the load-bearing check: no gold model references
    # sys.path for ANY reason today (verified -- zero hits across all 20
    # files), so this single bare substring closes the whole mutation family
    # (.insert/.append/.extend/+=/slice-assignment/a re-walk under a renamed
    # variable), not just the retired block's exact spelling. The remaining
    # fragments are kept as extra, more specific failure messages for the
    # retired block in particular; they are deliberately NOT "_candidates"/
    # "_REPO" bare substrings, since several models legitimately use
    # unrelated SQL CTE names like `alive_candidates` / `trade_candidates`
    # inside their `sql = f"""..."""` bodies.
    _FORBIDDEN_FRAGMENTS = (
        "sys.path",
        "_candidates = list(pathlib",
        "_REPO = next(",
        "gold_pipeline package not found from cwd=",
    )

    def test_no_model_contains_inline_sys_path_mutation(self) -> None:
        for model_file in ALL_MODEL_FILES:
            with self.subTest(model=model_file.name):
                text = model_file.read_text(encoding="utf-8")
                for fragment in self._FORBIDDEN_FRAGMENTS:
                    self.assertNotIn(
                        fragment,
                        text,
                        msg=(
                            f"{model_file.name} contains {fragment!r} -- the inline "
                            "marker-walk was retired; gold_pipeline must be "
                            "imported as a plain top-level package import instead."
                        ),
                    )


class GoldPipelineImportBehaviorTests(unittest.TestCase):
    """Behavior test replacing the retired source-regex
    characterization above.

    Proves `import gold_pipeline` resolves from a python-model-shaped
    execution context with ZERO per-file sys.path mutation. The probe below
    runs as a standalone temp .py file via `subprocess.run([sys.executable,
    probe_path], cwd=<tmp dir NOT under gold/>, env=...)` -- not a literal
    reproduction of dbt-duckdb's `run_python_job` (which loads the compiled
    model in-process via `importlib.util.spec_from_file_location` /
    `exec_module` on its own /tmp file; verified empirically against
    dbt-duckdb 1.10.1's `dbt/adapters/duckdb/environments/__init__.py`), but
    an equivalent-or-STRONGER guarantee for what's being proven here: a
    top-level script invocation puts `sys.path[0]` at the temp dir (never
    gold/), same as dbt's own console-script entry point puts `sys.path[0]`
    at its own script directory (never the caller's cwd) -- so this
    reproduces the actual root cause (no ambient cwd-based resolution to
    lean on) without invoking dbt/DuckDB/Trino/MinIO, keeping this file's
    pure/unit scope (see module docstring).
    """

    _PROBE_SOURCE = (
        "import gold_pipeline\n"
        "print(gold_pipeline.__file__)\n"
    )

    @classmethod
    def _run_probe(cls, env: dict) -> subprocess.CompletedProcess:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp).resolve()
            probe_path = tmp_root / "probe_model.py"
            probe_path.write_text(cls._PROBE_SOURCE, encoding="utf-8")
            return subprocess.run(
                [sys.executable, str(probe_path)],
                cwd=str(tmp_root),  # deliberately NOT gold/ -- mirrors dbt's /tmp temp-file exec
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )

    def test_gold_pipeline_importable_via_pythonpath_with_no_model_context(self) -> None:
        """The production mechanism (PYTHONPATH=<gold repo root>, exactly what
        the lake_runs gold container and
        `gold/scripts/rebuild_gold_dbt_weekly.py`'s `build_window_env()` set)
        makes `import gold_pipeline` resolve even when cwd/__file__ give no
        hint at all -- reproducing what every gold model now relies on."""
        env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
        result = self._run_probe(env)
        self.assertEqual(
            result.returncode,
            0,
            msg=f"expected import to succeed with PYTHONPATH set; stdout={result.stdout!r} stderr={result.stderr!r}",
        )
        self.assertIn(str(REPO_ROOT), result.stdout)

    def test_gold_pipeline_not_importable_without_pythonpath_negative_control(self) -> None:
        """Negative control: prove the guard above is non-vacuous. With
        PYTHONPATH stripped and no other hint, the SAME probe fails with
        ModuleNotFoundError -- confirming PYTHONPATH is actually the
        mechanism keeping every model's import working, not an incidental
        sys.path leak from the test runner's own environment (e.g. an
        editable install of gold_pipeline sitting in site-packages)."""
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        result = self._run_probe(env)
        self.assertNotEqual(
            result.returncode,
            0,
            msg=(
                "expected import to FAIL without PYTHONPATH (negative control); it "
                f"succeeded instead -- stdout={result.stdout!r}. This means gold_pipeline "
                "is reachable via some OTHER mechanism (e.g. an editable install), which "
                "would make the positive test above vacuous."
            ),
        )
        self.assertIn("ModuleNotFoundError", result.stderr)


# ---------------------------------------------------------------------------
# P0.4 — registered_refs contract characterization (helper does not exist yet;
# extraction lands in plan09 Phase 2.1). See module docstring for the
# false-assurance rationale.
# ---------------------------------------------------------------------------

class FakeCon:
    """Records register/unregister calls in order; no real DuckDB involved."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.currently_registered: set[str] = set()

    def register(self, name: str, rel) -> None:  # noqa: ANN001 - fake stand-in
        self.calls.append(("register", name))
        self.currently_registered.add(name)

    def unregister(self, name: str) -> None:
        self.calls.append(("unregister", name))
        self.currently_registered.discard(name)


@contextmanager
def _registered_refs_target_contract(con: FakeCon, prefix: str, refs: dict):
    """TEST-OWNED reference implementation of the PHASE-2.1 TARGET CONTRACT for the
    not-yet-extracted `registered_refs` helper.

    *** This pins a FUTURE requirement, NOT today's behavior. ***
    No current model has a try/finally (or any context manager) around its body --
    see `CurrentInlineRegisterUnregisterActualBehaviorTests` below for a
    characterization of what actually happens today on a mid-body raise (views stay
    registered). This function is NOT production code and is NOT imported from
    `gold_pipeline` -- that module does not define `registered_refs` yet (plan09
    schedules its extraction for Phase 2.1, batched into
    `gold_pipeline/model_bootstrap.py`). It exists solely to pin down, ahead of the
    refactor, the exact enter/exit semantics the plan REQUIRES the new helper to
    have: register `{prefix}{name}` for every ref on enter, and unregister ALL of
    them on exit -- including when the body raises (an improvement over today's
    pattern, not a re-statement of it).

    Phase 2.1 has now landed: see `ShippedRegisteredRefsContractTests` below
    for the regression guard against the REAL `gold_pipeline.model_bootstrap.registered_refs`.
    This local definition and the tests exercising it are kept only as a documentation
    record of the contract as it was pinned ahead of the extraction.
    """
    names = [f"{prefix}{name}" for name in refs]
    for name, rel in zip(names, refs.values()):
        con.register(name, rel)
    try:
        yield names
    finally:
        for name in names:
            con.unregister(name)


def _current_inline_register_then_late_unregister(con: FakeCon, prefix: str, refs: dict, body) -> list[str]:
    """Reproduces the CURRENT (pre-Phase-2.1) inline pattern's actual structure, as
    it exists in every registering model today (e.g. gold_opening_duels.py:41-42
    register loop / :150-154 trailing unregister loop): register every ref up
    front, run the model body, THEN unregister everything in a trailing loop with a
    bare `try/except: pass` per name -- there is no try/finally wrapping the body.
    If `body()` raises, execution never reaches the trailing unregister loop, so
    the views remain registered. This is deliberately NOT the Phase-2.1 target
    above; it characterizes what production actually does today.
    """
    names = [f"{prefix}{name}" for name in refs]
    for name, rel in zip(names, refs.values()):
        con.register(name, rel)
    body()  # if this raises, we never reach the unregister loop below
    for name in names:
        try:
            con.unregister(name)
        except Exception:
            pass
    return names


class RegisteredRefsContractCharacterizationTests(unittest.TestCase):
    """Characterizes the PHASE-2.1 TARGET contract `registered_refs` must satisfy
    once extracted (see `_registered_refs_target_contract` docstring) -- this is a
    forward-looking pin, not a lock of today's behavior. For today's actual
    on-raise behavior, see `CurrentInlineRegisterUnregisterActualBehaviorTests`.
    """

    def test_registers_prefixed_names_on_enter(self) -> None:
        con = FakeCon()
        refs = {"stg_round_events": object(), "stg_kill_events": object()}

        with _registered_refs_target_contract(con, "_god_", refs) as names:
            self.assertEqual(names, ["_god_stg_round_events", "_god_stg_kill_events"])
            self.assertEqual(
                con.currently_registered,
                {"_god_stg_round_events", "_god_stg_kill_events"},
            )
            self.assertEqual(
                con.calls,
                [
                    ("register", "_god_stg_round_events"),
                    ("register", "_god_stg_kill_events"),
                ],
            )

    def test_unregisters_all_on_normal_exit(self) -> None:
        con = FakeCon()
        refs = {"a": object(), "b": object()}

        with _registered_refs_target_contract(con, "_gce_", refs):
            pass

        self.assertEqual(con.currently_registered, set())
        self.assertEqual(
            con.calls,
            [
                ("register", "_gce_a"),
                ("register", "_gce_b"),
                ("unregister", "_gce_a"),
                ("unregister", "_gce_b"),
            ],
        )

    def test_target_contract_unregisters_all_when_body_raises(self) -> None:
        # PHASE-2.1 TARGET behavior (what the extracted helper must guarantee),
        # NOT a lock of today's behavior -- see the class docstring and
        # CurrentInlineRegisterUnregisterActualBehaviorTests below for the contrast.
        con = FakeCon()
        refs = {"a": object(), "b": object()}

        class _Boom(Exception):
            pass

        with self.assertRaises(_Boom):
            with _registered_refs_target_contract(con, "_ger_", refs):
                raise _Boom("synthetic model-body failure")

        # Teardown must still have happened for every registered name, even though
        # the body raised before reaching any explicit cleanup of its own.
        self.assertEqual(con.currently_registered, set())
        self.assertIn(("unregister", "_ger_a"), con.calls)
        self.assertIn(("unregister", "_ger_b"), con.calls)


class ShippedRegisteredRefsContractTests(unittest.TestCase):
    """Regression guard for the REAL, SHIPPED `gold_pipeline.model_bootstrap.registered_refs`
    (Phase 2.1). Exercises the actual production symbol imported at the
    top of this file against a fake `con` -- unlike `RegisteredRefsContractCharacterizationTests`
    above, which only exercises the test-local, pre-extraction target-contract copy kept as
    documentation. This class is what proves the shipped helper matches the pinned contract.
    """

    def test_registers_prefixed_names_on_enter(self) -> None:
        con = FakeCon()
        refs = {"stg_round_events": object(), "stg_kill_events": object()}

        with registered_refs(con, "_god_", refs) as names:
            self.assertEqual(names, ["_god_stg_round_events", "_god_stg_kill_events"])
            self.assertEqual(
                con.currently_registered,
                {"_god_stg_round_events", "_god_stg_kill_events"},
            )
            self.assertEqual(
                con.calls,
                [
                    ("register", "_god_stg_round_events"),
                    ("register", "_god_stg_kill_events"),
                ],
            )

    def test_unregisters_all_on_normal_exit(self) -> None:
        con = FakeCon()
        refs = {"a": object(), "b": object()}

        with registered_refs(con, "_gce_", refs):
            pass

        self.assertEqual(con.currently_registered, set())
        self.assertEqual(
            con.calls,
            [
                ("register", "_gce_a"),
                ("register", "_gce_b"),
                ("unregister", "_gce_a"),
                ("unregister", "_gce_b"),
            ],
        )

    def test_unregisters_all_when_body_raises(self) -> None:
        # Proves the shipped helper's try/finally actually guarantees cleanup on a
        # mid-body raise -- this is the real behavior, not a forward-looking pin.
        con = FakeCon()
        refs = {"a": object(), "b": object()}

        class _Boom(Exception):
            pass

        with self.assertRaises(_Boom):
            with registered_refs(con, "_ger_", refs):
                raise _Boom("synthetic model-body failure")

        self.assertEqual(con.currently_registered, set())
        self.assertIn(("unregister", "_ger_a"), con.calls)
        self.assertIn(("unregister", "_ger_b"), con.calls)


# ---------------------------------------------------------------------------
# P0.3 — require_window_dates() shipped-helper characterization
# (Phase 2.3: the window read + emptiness guard every windowed
# mart repeated inline was extracted into gold_pipeline.model_bootstrap. Phase 2.3.G
# then added boundary-hardening date-FORMAT validation on top of the
# emptiness guard -- this is the epic's one intentional behavior change: a
# malformed-but-non-empty window value now RAISES at the boundary instead of being
# passed through unchanged.)
# ---------------------------------------------------------------------------

class ShippedRequireWindowDatesContractTests(unittest.TestCase):
    """Regression guard for the REAL, SHIPPED
    ``gold_pipeline.model_bootstrap.require_window_dates`` (Phase 2.3 +
    Phase 2.3.G).

    Characterizes the emptiness guard (unchanged since Phase 2.3) PLUS the
    date-format guard added in Phase 2.3.G::

        window_start = os.environ.get("DBT_WINDOW_START_DATE", "")
        window_end = os.environ.get("DBT_WINDOW_END_DATE", "")
        if not window_start or not window_end:
            raise RuntimeError(...)
        for var_name, value in (...):
            date.fromisoformat(value)  # raises RuntimeError naming var_name on failure

    The helper does emptiness-THEN-format validation: missing OR empty -> RuntimeError
    (unchanged intent/message); non-empty but not ``date.fromisoformat``-parseable ->
    RuntimeError naming the specific offending env var (NEW in Phase 2.3.G); a well-formed
    ``YYYY-MM-DD`` pair -> returned verbatim, byte-identical to the earlier behavior.
    """

    _START_KEY = "DBT_WINDOW_START_DATE"
    _END_KEY = "DBT_WINDOW_END_DATE"

    @contextmanager
    def _window_env(self, start, end):
        """Set/clear the two window env vars (None -> unset) and restore on exit."""
        import os

        saved = {k: os.environ.get(k) for k in (self._START_KEY, self._END_KEY)}
        try:
            for key, val in ((self._START_KEY, start), (self._END_KEY, end)):
                if val is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = val
            yield
        finally:
            for key, val in saved.items():
                if val is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = val

    def test_returns_both_bounds_verbatim_when_set(self) -> None:
        with self._window_env("2026-02-17", "2026-06-30"):
            self.assertEqual(("2026-02-17", "2026-06-30"), require_window_dates())

    def test_raises_on_malformed_start_naming_the_offending_var(self) -> None:
        # Boundary hardening: a non-empty but malformed DBT_WINDOW_START_DATE
        # now RAISES at the boundary (INVERTS the earlier passthrough behavior),
        # naming the specific offending var in the message.
        with self._window_env("not-a-date", "2026-06-30"):
            with self.assertRaises(RuntimeError) as ctx:
                require_window_dates()
        message = str(ctx.exception)
        self.assertIn(self._START_KEY, message)
        self.assertIn("not-a-date", message)

    def test_raises_on_malformed_end_naming_the_offending_var(self) -> None:
        # Mirror of the above for DBT_WINDOW_END_DATE, and confirms a malformed END
        # is caught even when START is well-formed (both bounds get the check).
        with self._window_env("2026-02-17", "also-bad"):
            with self.assertRaises(RuntimeError) as ctx:
                require_window_dates()
        message = str(ctx.exception)
        self.assertIn(self._END_KEY, message)
        self.assertIn("also-bad", message)

    def test_raises_on_stray_quote_or_non_date_string(self) -> None:
        # A couple of additional malformed shapes beyond a plain non-date token:
        # a stray quote character, and a non-date but non-empty string.
        for bad_start in ('"2026-02-17"', "2026/02/17", "not-a-date-at-all"):
            with self.subTest(bad_start=bad_start):
                with self._window_env(bad_start, "2026-06-30"):
                    with self.assertRaises(RuntimeError) as ctx:
                        require_window_dates()
                    message = str(ctx.exception)
                    self.assertIn(self._START_KEY, message)
                    self.assertIn(bad_start, message)

    def test_raises_when_both_missing(self) -> None:
        with self._window_env(None, None):
            with self.assertRaises(RuntimeError):
                require_window_dates()

    def test_raises_when_start_missing(self) -> None:
        with self._window_env(None, "2026-06-30"):
            with self.assertRaises(RuntimeError):
                require_window_dates()

    def test_raises_when_end_missing(self) -> None:
        with self._window_env("2026-02-17", None):
            with self.assertRaises(RuntimeError):
                require_window_dates()

    def test_raises_when_start_empty(self) -> None:
        with self._window_env("", "2026-06-30"):
            with self.assertRaises(RuntimeError):
                require_window_dates()

    def test_raises_when_end_empty(self) -> None:
        with self._window_env("2026-02-17", ""):
            with self.assertRaises(RuntimeError):
                require_window_dates()

    def test_error_names_both_env_vars(self) -> None:
        # Preserves the old inline message INTENT (names both env vars); the per-model
        # name prefix in the old literal is the only thing intentionally dropped.
        with self._window_env(None, None):
            with self.assertRaises(RuntimeError) as ctx:
                require_window_dates()
        message = str(ctx.exception)
        self.assertIn(self._START_KEY, message)
        self.assertIn(self._END_KEY, message)


class CurrentInlineRegisterUnregisterActualBehaviorTests(unittest.TestCase):
    """Characterizes what the CURRENT (pre-Phase-2.1) inline register/unregister
    pattern actually does TODAY, in contrast to the Phase-2.1 target contract above.

    Every registering model registers its refs up front, then runs its SQL
    build/execute/write body, and only THEN unregisters everything in a trailing
    loop -- there is no try/finally (nor any context manager) around the body.
    This exists so a future `registered_refs` author does not mistake on-raise
    cleanup for a pre-existing invariant they merely need to preserve: today, a
    mid-body raise leaves the registered views in place.
    """

    def test_current_pattern_leaves_views_registered_when_body_raises(self) -> None:
        con = FakeCon()
        refs = {"a": object(), "b": object()}

        class _Boom(Exception):
            pass

        def _raising_body() -> None:
            raise _Boom("synthetic model-body failure")

        with self.assertRaises(_Boom):
            _current_inline_register_then_late_unregister(con, "_gds_", refs, _raising_body)

        # Unlike the Phase-2.1 target contract, today's pattern has no finally: the
        # views registered before the raise are still registered afterward.
        self.assertEqual(con.currently_registered, {"_gds_a", "_gds_b"})
        self.assertNotIn(("unregister", "_gds_a"), con.calls)
        self.assertNotIn(("unregister", "_gds_b"), con.calls)

    def test_current_pattern_still_unregisters_on_the_happy_path(self) -> None:
        con = FakeCon()
        refs = {"a": object(), "b": object()}

        _current_inline_register_then_late_unregister(con, "_god_", refs, lambda: None)

        self.assertEqual(con.currently_registered, set())
        self.assertIn(("unregister", "_god_a"), con.calls)
        self.assertIn(("unregister", "_god_b"), con.calls)


class ExistingModelRegisterPrefixInventoryTests(unittest.TestCase):
    """Lock in the CURRENT per-model register/unregister prefixes from source.

    This asserts the full model -> prefix BINDING for all 15 registering models
    (not just that the plan-cited examples are present as a subset), so that a
    consistent rename of any prefix -- including the 8 the plan did not cite by
    name -- or a swap between two models' prefixes is caught. Each expected prefix
    below was read directly from the current model source (see the `con.register(
    f"_xxx_{{view_name}}", rel)` line in each file), not assumed from the plan text.

    Phase-2.1 migration note: a migrated model (e.g. gold_damage_sources, the
    canary) no longer has an inline con.register/con.unregister loop -- its
    verbatim prefix is discovered instead from the
    `with registered_refs(con, "_xxx_", _refs):` call. The full 15-entry binding
    below stays unchanged (gold_damage_sources still -> `_gds_`), so a prefix rename
    or swap is still caught regardless of which pattern the model uses.
    """

    _REGISTER_RE = re.compile(r'con\.register\(f"(_\w+_)\{view_name\}"')
    _UNREGISTER_RE = re.compile(r'con\.unregister\(f"(_\w+_)\{view_name\}"')
    # Phase-2.1 MIGRATED pattern: the inline register/unregister loops are replaced by
    # `with registered_refs(con, "_xxx_", _refs):` (the context manager owns teardown).
    # The verbatim prefix is then discovered from that call instead of con.register.
    _REGISTERED_REFS_RE = re.compile(r'registered_refs\(\s*con\s*,\s*"(_\w+_)"')

    # Full current binding, read from source (models/marts/gold/<stem>.py:
    # `con.register(f"<prefix>{view_name}", rel)`). 7 of these are cited verbatim in
    # the plan (plan09, P0.4)
    # as examples; the remaining 8 were not named there but are locked here too.
    _EXPECTED_MODEL_PREFIXES = {
        "gold_clutch_events": "_gce_",
        "gold_damage_sources": "_gds_",
        "gold_economy_round": "_ger_",
        "gold_match_player_summary": "_gmps_",
        "gold_match_team_summary": "_gmts_",
        "gold_objective_events": "_goe_",
        "gold_opening_duels": "_god_",
        "gold_player_position_density": "_gppd_",
        "gold_player_position_samples": "_gpps_",
        "gold_player_round_stats": "_gprs_",
        "gold_round_timeline_summary": "_grts_",
        "gold_team_round_stats": "_gtrs_",
        "gold_trades": "_gt_",
        "gold_utility_impact": "_gui_",
        "gold_weapon_usage": "_gwu_",
        # map_radar_calibration_delta.py's
        # `with registered_refs(con, "_mrc_", _refs):` prefix.
        "map_radar_calibration_delta": "_mrc_",
        # gold_player_position_density_total_delta.py's
        # `with registered_refs(con, "_gppdt_", _refs):` prefix.
        "gold_player_position_density_total_delta": "_gppdt_",
    }

    def _windowed_or_registering_models(self) -> list[Path]:
        return [p for p in ALL_MODEL_FILES if p.stem not in DIM_MODEL_NAMES]

    def test_dims_do_not_use_the_register_prefix_pattern(self) -> None:
        for name in DIM_MODEL_NAMES:
            model_file = GOLD_MODELS_DIR / f"{name}.py"
            with self.subTest(model=model_file.name):
                text = model_file.read_text(encoding="utf-8")
                self.assertIsNone(
                    self._REGISTER_RE.search(text),
                    msg=f"{model_file.name} was expected to NOT use the con.register(f'_xxx_{{view_name}}') pattern.",
                )

    def test_every_registering_model_has_a_verbatim_consistent_prefix(self) -> None:
        discovered: dict[str, str] = {}
        for model_file in self._windowed_or_registering_models():
            with self.subTest(model=model_file.name):
                text = model_file.read_text(encoding="utf-8")
                register_match = self._REGISTER_RE.search(text)
                if register_match is not None:
                    # INLINE (pre-2.1) pattern: con.register(f"_xxx_{view_name}", rel)
                    # paired with a matching trailing con.unregister(f"_xxx_{view_name}").
                    prefix = register_match.group(1)
                    unregister_matches = self._UNREGISTER_RE.findall(text)
                    self.assertTrue(
                        unregister_matches,
                        msg=f"{model_file.name} has no con.unregister(f'_xxx_{{view_name}}') call.",
                    )
                    for unregister_prefix in unregister_matches:
                        self.assertEqual(
                            prefix,
                            unregister_prefix,
                            msg=(
                                f"{model_file.name}: register prefix {prefix!r} does not match "
                                f"unregister prefix {unregister_prefix!r} verbatim."
                            ),
                        )
                else:
                    # MIGRATED (Phase-2.1) pattern: the inline register/unregister loops
                    # were replaced by `with registered_refs(con, "_xxx_", _refs):`. Discover
                    # the verbatim prefix from that call. A prefix rename there (e.g. to
                    # "_zzz_") still fails the full-binding assertEqual below -> swap/rename
                    # detection is preserved through the migration.
                    migrated_match = self._REGISTERED_REFS_RE.search(text)
                    self.assertIsNotNone(
                        migrated_match,
                        msg=(
                            f"{model_file.name} has neither an inline "
                            "con.register(f'_xxx_{view_name}') call nor a "
                            'registered_refs(con, "_xxx_", ...) call to discover a prefix from.'
                        ),
                    )
                    prefix = migrated_match.group(1)
                    # A migrated model must have fully removed the inline unregister loop;
                    # teardown is owned solely by the context manager. A stray inline
                    # con.unregister would make the prefix source-of-truth ambiguous.
                    self.assertIsNone(
                        self._UNREGISTER_RE.search(text),
                        msg=(
                            f"{model_file.name} uses registered_refs but still has an inline "
                            "con.unregister(f'_xxx_{view_name}') loop; teardown must be owned "
                            "solely by the context manager."
                        ),
                    )
                discovered[model_file.stem] = prefix

        # Full binding lock: catches a consistent rename of ANY prefix (cited or not)
        # and a swap between two models' prefixes, not just membership/count/distinctness.
        self.assertEqual(
            self._EXPECTED_MODEL_PREFIXES,
            discovered,
            msg=(
                "Per-model register/unregister prefix binding drifted from the recorded "
                f"source-of-truth. Expected: {self._EXPECTED_MODEL_PREFIXES}\nDiscovered: {discovered}"
            ),
        )

        # All prefixes must be distinct per model (no accidental collisions) -- implied
        # by the exact dict-equality above (a swap would fail it), kept as a clearer
        # standalone failure message for that specific class of drift.
        discovered_prefixes = set(discovered.values())
        self.assertEqual(
            len(discovered_prefixes),
            len(discovered),
            msg=f"Expected one distinct prefix per model, found collisions: {discovered}",
        )


# ---------------------------------------------------------------------------
# P0.5 — retired-dependent suites baseline (guards finding #3 / Phase 3.1 quarantine)
#
# RetiredDependentSuitesBaselineTests (and its
# _EXPECTED_BASELINE pass-count pin) is REMOVED. It existed only to keep
# tests/test_pipeline_smoke.py, test_local_orchestrator.py, test_bootstrap_sql.py,
# and test_local_runner.py green as a "Phase 3.1 quarantine" baseline while those
# suites were being kept around for later physical-move triage. The full-history
# Trino/DuckDB parity check (parity=0) closed, which is exactly the trigger this
# task's own dependency graph names for deleting the Trino build path outright —
# all four suites (and the retired modules they exercised: gold_pipeline/bootstrap.py,
# local_orchestrator.py, and pipeline/local_runner.py) were deleted in the same
# change, so there is nothing left for this class to baseline.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# P0.6 — no test pins the exact per-model bootstrap RuntimeError message TEXT
# (scope: message text only; the DBT_WINDOW_* token/guard-pattern scan is P0.8).
# ---------------------------------------------------------------------------

class NoRuntimeErrorMessageTextPinningTests(unittest.TestCase):
    _MESSAGE_TEXT_NEEDLES = [
        "gold_pipeline package not found",
        "requires DBT_WINDOW_START_DATE and DBT_WINDOW_END_DATE",
    ]

    def _other_test_files(self) -> list[Path]:
        return [p for p in sorted(TESTS_DIR.glob("*.py")) if p.name != THIS_FILE_NAME]

    def test_no_sibling_test_file_pins_bootstrap_runtimeerror_message_text(self) -> None:
        offenders: dict[str, list[str]] = {}
        for test_file in self._other_test_files():
            text = test_file.read_text(encoding="utf-8")
            hits = [needle for needle in self._MESSAGE_TEXT_NEEDLES if needle in text]
            if hits:
                offenders[test_file.name] = hits

        self.assertEqual(
            {},
            offenders,
            msg=(
                "Found test(s) pinning exact per-model bootstrap RuntimeError message "
                f"text (P0.6 must stay clear before these messages can change safely): {offenders}"
            ),
        )


# ---------------------------------------------------------------------------
# P0.8 — windowed-mart selector membership record (pre/post-2.3 equivalence)
# Pre-2.3 this pinned the DBT_WINDOW_START_DATE token + `if not ... raise` inline
# guard the selector scanned for. Phase 2.3 extracted that read+guard into
# require_window_dates() and re-keyed the selector on the helper call site. This class
# EVOLVED atomically with that change: it now proves the re-keyed selector returns the
# SAME 15-mart membership (incl. gold_opening_duels) as the pre-2.3 token selector, and
# that the migrated models delegate to the helper instead of carrying the inline read.
# The _EXPECTED_WINDOWED_MART_STEMS baseline (the invariant 15) is unchanged, which is
# what makes it a genuine pre==post equivalence proof.
# ---------------------------------------------------------------------------

class WindowSourceScanSelectorMembershipTests(unittest.TestCase):
    """Pin the windowed-mart selector membership across the Phase-2.3 re-keying.

    ``_EXPECTED_WINDOWED_MART_STEMS`` is the membership baseline recorded pre-2.3 (when
    ``_windowed_py_marts()`` keyed on the inline ``DBT_WINDOW_START_DATE`` token). It is
    left UNCHANGED so that asserting the post-2.3 selector (now keyed on the extracted
    ``require_window_dates(`` call site) still returns exactly this set is a real
    pre==post equivalence proof, not a moved goalpost.
    """

    _EXPECTED_WINDOWED_MART_STEMS = {
        "gold_clutch_events",
        "gold_damage_sources",
        "gold_economy_round",
        "gold_match_player_summary",
        "gold_match_team_summary",
        "gold_objective_events",
        "gold_opening_duels",
        "gold_player_position_density",
        "gold_player_position_samples",
        "gold_player_round_stats",
        "gold_round_timeline_summary",
        "gold_team_round_stats",
        "gold_trades",
        "gold_utility_impact",
        "gold_weapon_usage",
    }

    def _import_contract_module(self):
        # test_gold_incremental_contract.py lives alongside this file in gold/tests/
        # (no package __init__.py in tests/); import it directly rather than
        # duplicating its selector, so this test tracks the REAL current selector,
        # not a hand-copied stand-in that could drift from it.
        import importlib

        return importlib.import_module("test_gold_incremental_contract")

    def test_selector_keys_on_require_window_dates_call_post_2_3(self) -> None:
        # Post-2.3 the contract module keys _windowed_py_marts() on the extracted helper
        # call site, not the old inline DBT_WINDOW_START_DATE token. The old
        # _WINDOW_ENV_RE was dropped; _REQUIRE_WINDOW_RE replaces it.
        contract = self._import_contract_module()
        self.assertFalse(
            hasattr(contract, "_WINDOW_ENV_RE"),
            msg="_WINDOW_ENV_RE should be gone post-2.3 (selector no longer scans the inline token).",
        )
        self.assertEqual(r"require_window_dates\(", contract._REQUIRE_WINDOW_RE.pattern)

    def test_migrated_selector_membership_matches_recorded_baseline(self) -> None:
        # The re-keyed (require_window_dates-based) selector must return EXACTLY the same
        # 15 marts the pre-2.3 (DBT_WINDOW_START_DATE-token) selector did. Baseline is the
        # unchanged pre-2.3 record above -> genuine pre==post equivalence proof.
        contract = self._import_contract_module()
        marts = contract._windowed_py_marts()
        stems = {m.stem for m in marts}

        self.assertEqual(
            self._EXPECTED_WINDOWED_MART_STEMS,
            stems,
            msg=(
                "Post-2.3 _windowed_py_marts() selector membership drifted from the "
                "pre-2.3 recorded baseline. The 2.3 re-keying must be membership-"
                f"preserving. Expected: {sorted(self._EXPECTED_WINDOWED_MART_STEMS)}\n"
                f"Actual: {sorted(stems)}"
            ),
        )

    def test_gold_opening_duels_is_in_the_selector(self) -> None:
        contract = self._import_contract_module()
        stems = {m.stem for m in contract._windowed_py_marts()}
        self.assertIn(
            "gold_opening_duels",
            stems,
            msg="gold_opening_duels (the pilot mart) must stay in the windowed selector post-2.3.",
        )

    def test_migrated_marts_delegate_to_helper_and_drop_inline_read(self) -> None:
        # Belt-and-suspenders static re-scan (independent of importing the contract
        # module) confirming the MIGRATED reality: each of the 15 windowed marts now
        # obtains its window via require_window_dates() and no longer carries the inline
        # env-var read or the `if not window_start or not window_end: raise` guard (both
        # moved into gold_pipeline.model_bootstrap). Enumerated over the baseline set so
        # this stays non-vacuous and discriminating.
        old_inline_read_re = re.compile(
            r'window_start\s*=\s*os\.environ\.get\(\s*["\']DBT_WINDOW_START_DATE'
        )
        old_guard_re = re.compile(r"if not window_start or not window_end:\s*\n\s*raise")
        self.assertEqual(15, len(self._EXPECTED_WINDOWED_MART_STEMS))
        for stem in self._EXPECTED_WINDOWED_MART_STEMS:
            model_file = GOLD_MODELS_DIR / f"{stem}.py"
            with self.subTest(model=model_file.name):
                text = model_file.read_text(encoding="utf-8")
                self.assertRegex(
                    text,
                    r"window_start,\s*window_end\s*=\s*require_window_dates\(\)",
                    msg=f"{stem}.py must delegate its window read to require_window_dates().",
                )
                self.assertIsNone(
                    old_inline_read_re.search(text),
                    msg=f"{stem}.py must no longer read DBT_WINDOW_START_DATE inline (moved to helper).",
                )
                self.assertIsNone(
                    old_guard_re.search(text),
                    msg=f"{stem}.py must no longer carry the inline `if not ... raise` window guard.",
                )


if __name__ == "__main__":
    unittest.main()
