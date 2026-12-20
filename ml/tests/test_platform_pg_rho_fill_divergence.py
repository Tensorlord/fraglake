"""Divergence guard: the SECOND hardcoded rho/fill copy in the platform_pg views SQL
must stay pinned to the config source-of-truth (gate 2.2).

Background
----------
There are TWO hand-maintained copies of the covariance-aware overall-sigma
constants (the cross-component Pearson rho matrix + the missing-component
sigma / dashboard-uncertainty fills):

  1. The config SSOT: player_strength_v1.yaml
     component_correlations / missing_component_fill, parsed onto
     PlayerStrengthConfig.component_correlations / .missing_component_fill.
     This is what the Trino/template render (views.py) now reads.
  2. player_strength_views_platform_pg.sql
     -- the STANDALONE, NOT template-rendered file used by the LIVE production
        platform database publish path.

Because (2) is a standalone file (consistent with the "standalone file, not
template-rendered" note in test_config_hash_regression.py), a views.py
re-render diff proves NOTHING about it: the platform_pg SQL needs its OWN pin.
This test parses the numeric rho literals and the COALESCE fill defaults out
of the platform_pg SQL and asserts they EQUAL the current SSOT in the config. A
one-sided future edit to EITHER (the config or the platform_pg SQL) must fail this
test loudly.

An earlier change moved the Trino-side SSOT from views.py module constants
(_COMPONENT_RHO / _MISSING_SIGMA_FILL / _MISSING_DU_FILL) into config, keeping
config_hash pinned at 550312aa. This gate is now re-pointed at the config so it
keeps holding the standalone platform_pg SQL honest against that SSOT.

Note on the (combat, utility) pair: its SSOT rho is -0.000 (~zero), which is
skipped by the rho==0 render guard, so the platform_pg SQL renders only 9 numeric
cross-terms and documents combat-utility as a symbolic comment. This test
therefore expects exactly those 9 rendered pairs and asserts combat-utility is
NOT rendered as a numeric term.
"""
from __future__ import annotations

import re
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating import load_player_strength_config  # noqa: E402

PLATFORM_PG_VIEWS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_views_platform_pg.sql"

_CONFIG = load_player_strength_config()
# Config SSOT: (a, b) -> rho pairs and the missing-component fills.
_CONFIG_RHO: dict[tuple[str, str], float] = {
    (entry.a, entry.b): entry.rho for entry in _CONFIG.component_correlations
}
_MISSING_SIGMA_FILL = _CONFIG.missing_component_fill.kalman_sigma
_MISSING_DU_FILL = _CONFIG.missing_component_fill.dashboard_uncertainty


# ---------------------------------------------------------------------------
# Symmetric SSOT lookup + the set of pairs expected to be RENDERED as numeric
# cross-terms (i.e. every stored pair whose rho is not ~zero).
# ---------------------------------------------------------------------------
def _symmetric_rho() -> dict[tuple[str, str], float]:
    lookup: dict[tuple[str, str], float] = {}
    for (a, b), rho in _CONFIG_RHO.items():
        lookup[(a, b)] = rho
        lookup[(b, a)] = rho
    return lookup


_SSOT_RHO = _symmetric_rho()

# Pairs whose |rho| is genuinely zero are skipped by the render guard.
_EXPECTED_RENDERED_PAIRS: set[frozenset[str]] = {
    frozenset(pair) for pair, rho in _CONFIG_RHO.items() if rho != 0.0
}
# combat-utility (rho == -0.000) must be documented-not-rendered.
_ZERO_PAIRS: set[frozenset[str]] = {
    frozenset(pair) for pair, rho in _CONFIG_RHO.items() if rho == 0.0
}


# ---------------------------------------------------------------------------
# Parsers over the raw platform_pg SQL text.
# ---------------------------------------------------------------------------
# A rendered cross-term looks like:
#   + 2.0 * 0.500000000000 * 0.200000000000 * 0.632 * COALESCE(SUM(CASE WHEN
#       history_source.component = 'combat'  THEN history_source.sigma END), 16.666)
#     * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN
#       history_source.sigma END), 16.666)
# The 4th multiplicand is the rho literal (possibly parenthesized negative), and
# the two COALESCE components identify the pair. `col` distinguishes the sigma
# block (fill 16.666) from the dashboard_uncertainty block (fill 40.0).
_CROSS_TERM_RE = re.compile(
    r"2\.0\s*\*\s*[-0-9.]+\s*\*\s*[-0-9.]+\s*\*\s*"
    r"(?P<rho>\(-?[0-9.]+\)|-?[0-9.]+)\s*\*\s*"
    r"COALESCE\(SUM\(CASE WHEN history_source\.component = '(?P<comp_i>\w+)'\s+"
    r"THEN history_source\.(?P<col>sigma|dashboard_uncertainty)\s*END\),\s*[0-9.]+\)\s*\*\s*"
    r"COALESCE\(SUM\(CASE WHEN history_source\.component = '(?P<comp_j>\w+)'",
)

# A missing-component fill default: COALESCE(SUM(CASE WHEN ... THEN
# history_source.<sigma|dashboard_uncertainty> END), <default>)
_FILL_RE = re.compile(
    r"COALESCE\(SUM\(CASE WHEN history_source\.component = '\w+'\s+"
    r"THEN history_source\.(?P<col>sigma|dashboard_uncertainty)\s*END\),\s*(?P<fill>[0-9.]+)\)",
)


def _parse_rho(literal: str) -> float:
    return float(literal.strip().strip("()"))


def _read_sql() -> str:
    return PLATFORM_PG_VIEWS_SQL_PATH.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# (a) rho matrix pin
# ---------------------------------------------------------------------------
def test_platform_pg_rho_literals_equal_ssot() -> None:
    """Every rendered rho cross-term literal in the platform_pg SQL == config SSOT."""
    sql = _read_sql()
    matches = list(_CROSS_TERM_RE.finditer(sql))
    assert matches, "No rho cross-terms parsed from platform_pg SQL -- parser or file drifted."

    for m in matches:
        comp_i, comp_j = m.group("comp_i"), m.group("comp_j")
        rho = _parse_rho(m.group("rho"))
        pair = (comp_i, comp_j)
        assert pair in _SSOT_RHO, (
            f"platform_pg SQL renders a cross-term for {pair} that is not in the "
            f"config.component_correlations SSOT."
        )
        assert rho == _SSOT_RHO[pair], (
            f"rho divergence for {pair}: platform_pg SQL has {rho}, "
            f"config SSOT has {_SSOT_RHO[pair]}. "
            f"The two hardcoded copies have drifted -- fix both files together."
        )


def test_platform_pg_rho_rendered_pairs_match_ssot_nonzero_set() -> None:
    """The set of rendered numeric cross-terms == the SSOT non-zero pairs.

    Both the sigma and dashboard_uncertainty blocks must render the full set
    of 9 non-zero pairs; these same 9 pairs are also rendered in the
    conservative_rating block. The ~zero (combat, utility) pair must NOT be
    rendered as a numeric term.
    """
    sql = _read_sql()
    by_col: dict[str, set[frozenset[str]]] = {"sigma": set(), "dashboard_uncertainty": set()}
    for m in _CROSS_TERM_RE.finditer(sql):
        by_col[m.group("col")].add(frozenset((m.group("comp_i"), m.group("comp_j"))))

    for col in ("sigma", "dashboard_uncertainty"):
        assert by_col[col] == _EXPECTED_RENDERED_PAIRS, (
            f"{col} block rendered pairs {by_col[col]} != expected SSOT non-zero "
            f"pairs {_EXPECTED_RENDERED_PAIRS}."
        )
        # combat-utility (~zero) is documented-not-rendered.
        for zero_pair in _ZERO_PAIRS:
            assert zero_pair not in by_col[col], (
                f"{col} block unexpectedly renders the ~zero pair {set(zero_pair)} "
                f"as a numeric cross-term (should be skipped by the rho==0 guard)."
            )

    # Sanity: exactly 9 rendered pairs (6 core + 3 utility), given current SSOT.
    assert len(_EXPECTED_RENDERED_PAIRS) == 9, (
        "Expected 9 non-zero rho pairs in the SSOT; if this changed intentionally, "
        "update this guard and the platform_pg SQL together."
    )


# ---------------------------------------------------------------------------
# (b) missing-component fill pin
# ---------------------------------------------------------------------------
def test_platform_pg_fills_equal_ssot() -> None:
    """Every COALESCE missing-component fill default == the config SSOT fills."""
    sql = _read_sql()
    fills = list(_FILL_RE.finditer(sql))
    assert fills, "No missing-component fill defaults parsed from platform_pg SQL."

    sigma_fills = [m.group("fill") for m in fills if m.group("col") == "sigma"]
    du_fills = [m.group("fill") for m in fills if m.group("col") == "dashboard_uncertainty"]

    assert sigma_fills, "No sigma fill defaults found in platform_pg SQL."
    assert du_fills, "No dashboard_uncertainty fill defaults found in platform_pg SQL."

    for fill in sigma_fills:
        assert float(fill) == _MISSING_SIGMA_FILL, (
            f"sigma fill divergence: platform_pg SQL has {fill}, "
            f"config.missing_component_fill.kalman_sigma is {_MISSING_SIGMA_FILL}."
        )
    for fill in du_fills:
        assert float(fill) == _MISSING_DU_FILL, (
            f"dashboard_uncertainty fill divergence: platform_pg SQL has {fill}, "
            f"config.missing_component_fill.dashboard_uncertainty is {_MISSING_DU_FILL}."
        )
