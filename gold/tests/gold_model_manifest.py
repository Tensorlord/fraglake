"""Shared loader for the checked-in gold-model manifest.

Single source of truth: gold/tests/fixtures/expected_gold_models.txt (a
hand-checked LITERAL list of expected gold model filenames -- see that file's
header for why it must never be glob-generated).

Both gold/tests/test_plan09_phase0a_guards.py and
gold/tests/test_plan09_phase0b_path_equivalence.py import this module instead
of each re-reading/re-parsing the manifest, so there is exactly one parser to
keep correct.
"""

from __future__ import annotations

from pathlib import Path

_MANIFEST_PATH = Path(__file__).resolve().parent / "fixtures" / "expected_gold_models.txt"


def load_expected_gold_model_filenames() -> frozenset[str]:
    """Return the manifest's expected gold model filenames (e.g. 'dim_team.py').

    Blank lines and lines starting with '#' are ignored.
    """
    lines = _MANIFEST_PATH.read_text(encoding="utf-8").splitlines()
    return frozenset(
        stripped
        for line in lines
        if (stripped := line.strip()) and not stripped.startswith("#")
    )


