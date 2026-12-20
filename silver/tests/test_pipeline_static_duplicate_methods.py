"""
Static regression gate for duplicate method definitions.

Purpose
-------
This is a cheap, purely-static safety net for the run()-deletion tasks
tracked under the epic ("upcoming" at the
time this test was written). Two `def run(self): ...` methods in the same
class body is VALID Python -- the second silently shadows the first, so
`python -m py_compile` (and even successfully importing the module) will
NOT catch it. An AST walk that explicitly counts method definitions per
class body is the only cheap way to catch that class of bug before it ships
or before it grows.

What this file asserts
-----------------------
1. Every in-scope module under silver/pipeline/*.py parses (ast.parse) and
   byte-compiles (py_compile) cleanly -- a baseline sanity check.
2. No class body in any in-scope module defines the same method name more
   times than a small, explicit, documented baseline
   (_KNOWN_PRE_EXISTING_DUPLICATES below) allows. Today that baseline is
   non-empty: `DuckDBBaseEntityPipeline.run` (silver/pipeline/
   duckdb_base_pipeline.py) and `BombEventsDuckDBPipeline.run` (silver/
   pipeline/duckdb_entity_pipelines.py) each already have a dead, shadowed
   second `def run` -- exactly the bug class the run()-deletion tasks
   exist to clean up. This test does not attempt to fix
   that (out of scope here -- no source edits), it only makes sure:
     - no NEW duplicate (anywhere, any method name) is introduced without
       being deliberately added to the baseline, and
     - the known duplicates never grow past their current count.
   Once the dead `run` overrides are deleted, the *detected*
   count will drop below the baseline and this test keeps passing (no test
   edit required). Shrinking the baseline afterwards is REQUIRED, not
   optional cleanup: while a baseline entry of 2 remains for a class whose
   dead `run` was deleted, a *reintroduced* dead `run` (count back to 2)
   on that same class would be silently re-allowed -- so reintroduction
   protection for those two specific classes (DuckDBBaseEntityPipeline,
   BombEventsDuckDBPipeline) is NOT restored until their baseline entries
   are shrunk/removed. The forcing signal is
   test_known_baseline_duplicates_are_still_exactly_present (the "pin"
   test): it goes RED the moment 1.1/1.2 delete a dead override, which
   mechanically forces the baseline to be updated in the same change.
3. A self-check / negative control (test_duplicate_method_checker_flags_*)
   proves the checker actually fires: it feeds an in-memory synthetic
   source string containing a class with two `def run` methods (NOT a
   real, edited pipeline source file) and asserts the checker flags it.
   This demonstrates the assertion in point 2 is not vacuously true.

Import strategy
----------------
`find_duplicate_methods` parses SOURCE TEXT via `ast.parse`, never imports
the target module. Every module in silver/pipeline uses package-relative
imports (`from .duckdb_base_pipeline import ...`), so importing them
individually outside the `silver.pipeline` package would fail/require
extra setup; parsing source text sidesteps that entirely and keeps this
test dependency-free (no duckdb/pyspark/etc. import needed).

This test module scans SOURCE ONLY. It never runs any pipeline code, never
opens DuckDB, and needs no Docker/Trino/MinIO/Postgres service.
"""

import ast
import glob
import os
import py_compile
import textwrap

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
PIPELINE_DIR = os.path.join(REPO_ROOT, "silver", "pipeline")

# Decorators that legitimately reuse a method name within one class body
# and are NOT the duplicate-method bug this gate targets (e.g. a
# @property / @x.setter / @x.deleter pair, or @typing.overload stubs).
_ACCESSOR_DECORATOR_NAMES = {"property", "setter", "deleter", "overload"}

# Known, pre-existing duplicate-method occurrences on the active DuckDB
# pipeline path, keyed by (module filename, qualified class name, method
# name) -> the count already present in the tree today. These are dead
# shadowed methods (see module docstring) slated for removal by the
# run()-deletion tasks. This is a ceiling, not a
# license: the assertion below fails if the *actual* count for a known
# entry ever exceeds this number, and fails for ANY duplicate not listed
# here at all.
#
# After a class's dead `run` is deleted, its entry here MUST be
# shrunk/removed (not left as a harmless-looking ceiling): a stale entry of
# 2 would silently re-allow a *reintroduced* dead `run` on that class, so
# reintroduction protection for that specific class stays OFF until the
# entry is updated. The companion pin-test
# (test_known_baseline_duplicates_are_still_exactly_present) goes RED on
# deletion to force exactly that update.
_KNOWN_PRE_EXISTING_DUPLICATES = {
    # DuckDBBaseEntityPipeline.run: dead shadowed override DELETED.
    # Its baseline entry is removed (not left as a harmless ceiling) so that
    # reintroduction protection is restored -- a re-added dead `run` on this
    # class would now be flagged again by
    # test_no_unexpected_duplicate_methods_in_pipeline_modules.
    # BombEventsDuckDBPipeline's dead/shadowed first `run` was
    # deleted; only its live `run` remains, so this class is no longer a
    # known duplicate. Entry removed so reintroduction protection is ON for it.
}


def discover_in_scope_modules():
    """Enumerate every in-scope module for this gate.

    In scope = every *.py file directly under silver/pipeline/ (the active
    DuckDB pipeline package), non-recursive. This is a plain glob, so any
    module added to silver/pipeline/ in the future is automatically picked
    up the next time this test runs -- nothing needs to be hand-maintained
    here to cover new modules.

    NOTE: this must NOT be confused with the unrelated cs-platform/pipeline/
    Airflow project, which shares the bare name "pipeline" but lives at a
    different path and is out of scope for this gate.
    """
    paths = sorted(glob.glob(os.path.join(PIPELINE_DIR, "*.py")))
    assert paths, f"expected to find *.py modules under {PIPELINE_DIR!r}"
    return paths


def _decorator_name(node):
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Call):
        return _decorator_name(node.func)
    return None


def _is_accessor_method(func_node):
    return any(
        _decorator_name(dec) in _ACCESSOR_DECORATOR_NAMES
        for dec in func_node.decorator_list
    )


# Known limitations (INTENTIONAL scoping choices, documented here so future
# readers know they are deliberate and not oversights):
#   (a) Accessor-decorated / plain-def pairs are NOT flagged. A method that
#       appears once as a decorated accessor (@property / @x.setter /
#       @x.deleter / @overload) and once as a plain `def` of the same name
#       is not counted as a duplicate, because the accessor-decorated def is
#       excluded from the per-name count (see _is_accessor_method). This is
#       contrived for `run()`; the real targets are plain,
#       undecorated `def run` pairs, which ARE flagged.
#   (b) Only DIRECT class-body children are counted. A method defined inside
#       a conditional / `try` / `if TYPE_CHECKING:` block within a class body
#       is not a direct child of the ClassDef node and is therefore not
#       counted (the walk only inspects `child.body` statements directly).
#   (c) The module glob is NON-recursive: silver/pipeline/*.py only (the
#       gate's intended scope). A future nested submodule at
#       silver/pipeline/<subdir>/*.py would NOT be auto-covered and would
#       need this gate's discovery widened to reach it.
def find_duplicate_methods(source, filename="<source>"):
    """Parse `source` (Python source text) and return every
    (qualified_class_name, method_name, count) triple where `method_name`
    is defined more than once directly in a class body (excluding
    property/setter/deleter/overload accessor pairs, which legitimately
    reuse a name).

    This parses SOURCE TEXT via ast.parse -- it never imports the module,
    so relative imports used throughout silver/pipeline (e.g.
    `from .duckdb_base_pipeline import ...`) do not need to resolve for
    this check to run, and it works even outside the `silver` package.
    """
    tree = ast.parse(source, filename=filename)
    duplicates = []

    def visit(node, class_stack):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                new_stack = class_stack + [child.name]
                qualified = ".".join(new_stack)
                counts = {}
                for stmt in child.body:
                    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        if _is_accessor_method(stmt):
                            continue
                        counts[stmt.name] = counts.get(stmt.name, 0) + 1
                for name, count in counts.items():
                    if count > 1:
                        duplicates.append((qualified, name, count))
                visit(child, new_stack)
            else:
                visit(child, class_stack)

    visit(tree, [])
    return duplicates


# ---------------------------------------------------------------------------
# AC1: py_compile / AST-parse passes for every in-scope module
# ---------------------------------------------------------------------------


def test_in_scope_modules_are_discovered():
    modules = discover_in_scope_modules()
    names = {os.path.basename(p) for p in modules}
    # Sanity check that discovery actually found the modules this gate
    # cares most about (the active DuckDB path), so a glob typo can't
    # silently make this whole test file a no-op.
    assert "duckdb_base_pipeline.py" in names
    assert "duckdb_entity_pipelines.py" in names


def test_every_in_scope_module_parses_as_valid_ast():
    for path in discover_in_scope_modules():
        with open(path, "r", encoding="utf-8") as fh:
            source = fh.read()
        ast.parse(source, filename=path)  # raises SyntaxError on failure


def test_every_in_scope_module_py_compiles(tmp_path):
    for path in discover_in_scope_modules():
        cfile = str(tmp_path / (os.path.basename(path) + ".pyc"))
        # doraise=True -> raises py_compile.PyCompileError on failure.
        # cfile redirected into tmp_path so this never writes a
        # __pycache__ artifact into the source tree under test.
        py_compile.compile(path, cfile=cfile, doraise=True)


# ---------------------------------------------------------------------------
# AC2/AC3: AST duplicate-method assertion over real in-scope source
# ---------------------------------------------------------------------------


def test_no_unexpected_duplicate_methods_in_pipeline_modules():
    """The real regression gate.

    Fails if:
      - any class in any in-scope module defines a method name a NEW
        number of times not already accounted for in
        _KNOWN_PRE_EXISTING_DUPLICATES (i.e. a brand-new duplicate,
        anywhere, of any method name -- not just `run`), or
      - a known entry's duplicate count grows past its documented
        baseline (e.g. someone pastes in a THIRD `def run`).

    Passes today because the only duplicates present are exactly the two
    documented, pre-existing dead `run()` overrides awaiting cleanup by
    the run()-deletion tasks. It will keep passing once those are deleted (detected
    count drops to/below baseline).
    """
    unexpected = []
    for path in discover_in_scope_modules():
        filename = os.path.basename(path)
        with open(path, "r", encoding="utf-8") as fh:
            source = fh.read()
        for qualified_class, method, count in find_duplicate_methods(
            source, filename=path
        ):
            allowed = _KNOWN_PRE_EXISTING_DUPLICATES.get(
                (filename, qualified_class, method), 0
            )
            if count > allowed:
                unexpected.append(
                    {
                        "file": filename,
                        "class": qualified_class,
                        "method": method,
                        "count": count,
                        "allowed_baseline": allowed,
                    }
                )
    assert unexpected == [], (
        "Found class(es) defining the same method name more times than the "
        "documented baseline allows -- this is the duplicate-method bug "
        "(a later `def foo` silently shadows an earlier one in the same "
        f"class body; py_compile cannot catch this): {unexpected}. If this "
        "is a deliberate, reviewed, pre-existing duplicate, it must be "
        "added to _KNOWN_PRE_EXISTING_DUPLICATES explicitly with a comment "
        "-- do not silently allow it."
    )


def test_known_baseline_duplicates_are_still_exactly_present():
    """Companion to the test above: proves find_duplicate_methods actually
    detects the two real, currently-known duplicates (not just that the
    unexpected-count math happens to work out to zero). If these dead overrides
    are deleted, this test will start failing and should
    be updated to shrink/remove the corresponding baseline entries -- that
    failure is a deliberate, expected signal of progress, not a bug in
    this gate.
    """
    detected = {}
    for path in discover_in_scope_modules():
        filename = os.path.basename(path)
        with open(path, "r", encoding="utf-8") as fh:
            source = fh.read()
        for qualified_class, method, count in find_duplicate_methods(
            source, filename=path
        ):
            detected[(filename, qualified_class, method)] = count

    for key, expected_count in _KNOWN_PRE_EXISTING_DUPLICATES.items():
        assert detected.get(key) == expected_count, (
            f"Expected known pre-existing duplicate {key} with count "
            f"{expected_count}, found {detected.get(key)!r}. If this "
            "duplicate was intentionally removed, update "
            "_KNOWN_PRE_EXISTING_DUPLICATES to match."
        )


# ---------------------------------------------------------------------------
# AC4: self-check / negative control -- prove the checker actually fires
# ---------------------------------------------------------------------------


def test_duplicate_method_checker_flags_synthetic_duplicate_run():
    """Negative-control self-check.

    Feeds the checker a synthetic, in-memory source string (NOT a real
    pipeline file -- nothing under silver/pipeline/ is edited) containing
    a class with two `def run` methods, and asserts the checker flags
    exactly that. This proves test_no_unexpected_duplicate_methods_in_*
    is not vacuously passing -- the checker does fire on a duplicate when
    one is present.
    """
    synthetic_source = textwrap.dedent(
        """
        class SyntheticDuckDBPipeline:
            def run(self, write_output=True):
                return "first definition"

            def other_method(self):
                return "unrelated"

            def run(self, write_output=True):
                return "second definition -- silently shadows the first"
        """
    )
    duplicates = find_duplicate_methods(
        synthetic_source, filename="<synthetic-injected-duplicate>"
    )
    assert duplicates == [("SyntheticDuckDBPipeline", "run", 2)], (
        f"expected the checker to flag exactly one duplicate `run` method "
        f"defined twice, got {duplicates!r}"
    )


def test_duplicate_method_checker_flags_triple_duplicate():
    """Negative control: three definitions of the same name should report
    count == 3, not just 'more than one'."""
    synthetic_source = textwrap.dedent(
        """
        class TripleDefinition:
            def run(self):
                return 1

            def run(self):
                return 2

            def run(self):
                return 3
        """
    )
    duplicates = find_duplicate_methods(synthetic_source)
    assert duplicates == [("TripleDefinition", "run", 3)]


def test_duplicate_method_checker_flags_nested_class_duplicate():
    """Negative control: a duplicate inside a nested class body must also
    be caught (not just at module-level class scope)."""
    synthetic_source = textwrap.dedent(
        """
        class Outer:
            class Inner:
                def run(self):
                    return 1

                def run(self):
                    return 2
        """
    )
    duplicates = find_duplicate_methods(synthetic_source)
    assert duplicates == [("Outer.Inner", "run", 2)]


def test_duplicate_method_checker_does_not_flag_clean_synthetic_class():
    """Control: a class with no duplicate methods must not be flagged."""
    clean_source = textwrap.dedent(
        """
        class CleanPipeline:
            def run(self):
                return 1

            def other_method(self):
                return 2
        """
    )
    assert find_duplicate_methods(clean_source) == []


def test_duplicate_method_checker_ignores_property_setter_pairs():
    """Control: an @property / @x.setter pair legitimately reuses a method
    name within one class body and must NOT be flagged as the
    duplicate-method bug this gate targets."""
    source = textwrap.dedent(
        """
        class HasProperty:
            @property
            def value(self):
                return self._value

            @value.setter
            def value(self, v):
                self._value = v
        """
    )
    assert find_duplicate_methods(source) == []


def test_duplicate_method_checker_ignores_overload_stubs():
    """Control: @typing.overload stub definitions legitimately reuse a
    method name and must NOT be flagged."""
    source = textwrap.dedent(
        """
        import typing

        class HasOverloads:
            @typing.overload
            def run(self, x: int) -> int: ...

            @typing.overload
            def run(self, x: str) -> str: ...

            def run(self, x):
                return x
        """
    )
    assert find_duplicate_methods(source) == []
