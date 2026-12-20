"""Parity guard for the team-alias normalizer.

The silver identity enrichment joins the DuckDB SQL normalizer
``identity_team_alias_normalize_sql(clan_name)`` against ``raw_name_normalized``
keys that are produced by the shared Python ``normalize_team_alias()``. The two
implementations live in different languages and MUST stay byte-for-byte
equivalent — if they drift, the equality join silently misses and team identity
(``team_hltv_id`` / ``team_canonical_name``) comes back NULL.

This test pins them together so drift fails loudly in CI instead of silently in
the data. See the team_event_states identity regression investigation for why
this matters.

Note: the only documented intentional divergence is NULL handling — the SQL
expression yields NULL on a NULL input while the Python function returns "".
The corpus below is all non-null, so both sides must produce the same non-null
string.
"""

import duckdb
import pyarrow as pa
import pytest

from silver.pipeline.identity_resolution import (
    identity_team_alias_normalize_sql,
    import_shared_identity_api,
)

# Real-world names plus adversarial edge cases: '$' substitution, backticks,
# collapsed whitespace, accented/Cyrillic/Greek/CJK characters, punctuation runs,
# a SQL apostrophe (exercises the '?' parameter binding rather than interpolation),
# and an all-symbol input that normalizes to '' / 'sss'.
#
# P2.3 additions:
# - Overlay pre-strip: leading circled-number and glyph decorations must vanish.
# - Homoglyph fold: Greek Ο (U+039F) → o; Cyrillic о (U+043E) → o.
# - Plain name after overlay (fixturealias) must survive unchanged.
_CORPUS = [
    "Team Spirit",
    "FaZe",
    "G2 Esports",
    "Na`Vi",
    "MOUZ",
    "Alpha.Game",
    "  Vanguard  ",
    "ENCE$",
    "Team $hark",
    "x$y$z",
    "9INE",
    "9INE-Academy",
    "G2  Esports",
    "ENCE!!",
    "Mörk",
    "ÉÉ",
    "Герои",
    "ΑΒΓ",
    "團隊",
    "O'Reilly",
    "$$$",
    # P2.3: overlay pre-strip cases
    "⑴ fixturealias",      # ⑴ (U+2474) leading circled number
    "★✓ fixturealias",  # ★ ✓ leading glyphs
    "① ✓ ★ fixturealias",  # ① ✓ ★ leading mixed
    "⦻ zeno",                  # ⦻ zeno  (circle-x glyph)
    "\U0001f732 zenox",              # 🜲 zenox  (FACEIT alchemical glyph)
    # P2.3: homoglyph fold cases (Greek/Cyrillic → Latin)
    "qqGΟd",                   # qqGΟd (Greek capital Ο U+039F) → qqgod
    "cΟlin",                   # cΟlin (Greek Ο) → colin
    "coΙin",                   # coΙin (Greek capital Ι U+0399) → coiin (two i's)
    # P2.3 review fix: LOWERCASE Greek confusables must fold too (not be dropped)
    "cοlin",                   # cοlin (lowercase Greek ο U+03BF) → colin
    "ναμε",                    # all-lowercase Greek ν α μ ε → name
    "qqгоd",              # qqгоd (Cyrillic г + Cyrillic о) → qqgod (г has no fold, о→o)
    "outercircle",                  # plain ASCII control
    # Interior (non-leading) overlay glyph cases — assert that the overlay
    # pre-strip is LEADING-ONLY: interior overlay glyphs are NOT caught by it
    # and instead fall through to the trailing `[^a-z0-9]+` non-alnum strip.
    # Both SQL and Python must agree on this path, so these cases are pure
    # parity checks (no expected value hardcoded — duckdb==python is the assertion).
    "ze⦻no",                       # ⦻ (U+29BB) interior overlay glyph → "zeno"
    "a①b",                         # ① (U+2460) circled-number interior → "ab"
    "x★y",                         # ★ (U+2605) star interior → "xy"
    # Names without any Latin letter or digit keep their Unicode
    # letters/digits instead of collapsing to ''; context-sensitive lowercase
    # (final sigma) must not make the two sides differ.
    "團隊",
    "ΣΣ",
    "① 團隊",
    "Outer Сircle Academy",       # Cyrillic С (U+0421) in place of Latin C
]


@pytest.fixture(scope="module")
def shared_api():
    # Imported unconditionally to match the rest of the suite (e.g.
    # test_identity_resolution_silver.py), which treats the shared
    # cs_data_pipeline identity package as a required test dependency. A skip
    # here would make this the one test that silently no-ops when the two
    # normalizers drift — defeating the guard's purpose.
    return import_shared_identity_api()


@pytest.fixture(scope="module")
def duck():
    con = duckdb.connect()
    try:
        yield con
    finally:
        con.close()


def _sql_value(duck, raw):
    # The expression repeats its input, so bind the value once in a subquery
    # instead of passing a '?' placeholder as the column expression.
    sql = "SELECT " + identity_team_alias_normalize_sql("raw") + " FROM (SELECT ? AS raw)"
    return duck.execute(sql, [raw]).fetchone()[0]


@pytest.mark.parametrize("raw", _CORPUS)
def test_sql_normalizer_matches_shared_python(raw, shared_api, duck):
    duck_value = _sql_value(duck, raw)
    py_value = shared_api.normalize_team_alias(raw)
    assert duck_value == py_value, (
        f"team-alias normalizer drift for {raw!r}: "
        f"duckdb={duck_value!r} python={py_value!r}"
    )


def test_sql_normalizer_matches_shared_python_on_every_code_point(shared_api, duck):
    """Both sides agree on every single Unicode scalar value (engine contract).

    The rules come from one set of constants, but regex dialect and case
    mapping belong to the engines; this sweep catches any code point where
    DuckDB and Python differ.
    """
    code_points = [cp for cp in range(1, 0x110000) if not 0xD800 <= cp <= 0xDFFF]
    table = pa.table({"cp": code_points, "s": [chr(cp) for cp in code_points]})
    duck.register("code_point_sweep", table)
    try:
        rows = duck.execute(
            "SELECT cp, "
            + identity_team_alias_normalize_sql("s")
            + " FROM code_point_sweep"
        ).fetchall()
    finally:
        duck.unregister("code_point_sweep")
    mismatches = [
        (hex(cp), sql_value, shared_api.normalize_team_alias(chr(cp)))
        for cp, sql_value in rows
        if sql_value != shared_api.normalize_team_alias(chr(cp))
    ]
    assert mismatches == [], mismatches[:20]
