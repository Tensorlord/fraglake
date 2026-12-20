"""Normalization helpers for parser and HLTV identity labels.

Team-name normalisation has ONE definition, in this module. The Python function
``normalize_team_alias`` and the DuckDB expression returned by
``normalize_team_alias_sql`` are both built from the constants below, so the
two cannot disagree on the rules. What can still differ is the behaviour of the
two engines on the same rule (regex dialect, case mapping); the silver parity
test ``silver/tests/test_team_alias_normalizer_parity.py`` pins that by running
both over the full code-point range.

Team rule, in order:

1. Overlay pre-strip: drop the leading run of FACEIT / HUD decoration glyphs
   (circled numbers, check mark, star, ...) and ASCII whitespace.
2. Homoglyph fold: Greek and Cyrillic letters that look like a Latin letter
   become that Latin letter ("Outer Сircle" with a Cyrillic С equals
   "Outer Circle").
3. ``$`` becomes ``s``, then lowercase.
4. Keep only ``[a-z0-9]``.
5. Only when step 4 leaves nothing (the name has no Latin letter or digit, for
   example a Chinese or Korean team name): keep every Unicode letter and digit
   instead, so such names never normalise to the empty key.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Iterable

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
# Generic words a team name can carry in one source and drop in another.
_TEAM_AFFIXES = ("team",)
_TEAM_SUFFIXES = ("esports", "gaming")
_SYMBOL_TRANSLATION = str.maketrans({"$": "s"})

# --- Team rule constants (single source for Python and SQL) -----------------

# Leading decoration characters, as inclusive code-point ranges:
#   U+2460-U+24FF  Enclosed Alphanumerics; U+3251-U+32BF  Enclosed CJK numbers;
#   U+2605 black star; U+2713 check mark; U+29BB circle with superimposed X;
#   U+1F732 alchemical symbol (FACEIT HUD glyph).
_OVERLAY_CODE_POINT_RANGES = (
    (0x2460, 0x24FF),
    (0x3251, 0x32BF),
    (0x2605, 0x2605),
    (0x2713, 0x2713),
    (0x29BB, 0x29BB),
    (0x1F732, 0x1F732),
)
# ASCII whitespace only, the same set RE2 and Python agree on: space, \t-\r.
_OVERLAY_WHITESPACE_RANGES = ((0x20, 0x20), (0x09, 0x0D))

# Greek and Cyrillic letters that are visual twins of a Latin letter.
_HOMOGLYPH_FROM = (
    "ΑΒΕΖΗΙΚΜΝΟ"  # Greek capitals
    "ΡΤΥΧ"
    "αβεζηικμνο"  # Greek lowercase
    "ρτυχ"
    "аеорсх"  # Cyrillic lowercase
    "АВЕМНОРСТХ"  # Cyrillic capitals
)
_HOMOGLYPH_TO = (
    "abezhikmno"
    "ptyx"
    "abezhikmno"
    "ptyx"
    "aeorcx"
    "abemhopctx"
)
assert len(_HOMOGLYPH_FROM) == len(_HOMOGLYPH_TO)
_HOMOGLYPH_TRANSLATION = str.maketrans(_HOMOGLYPH_FROM, _HOMOGLYPH_TO)


def _python_class_body(ranges: tuple[tuple[int, int], ...]) -> str:
    return "".join(
        f"\\U{lo:08x}" if lo == hi else f"\\U{lo:08x}-\\U{hi:08x}" for lo, hi in ranges
    )


def _re2_class_body(ranges: tuple[tuple[int, int], ...]) -> str:
    return "".join(
        f"\\x{{{lo:X}}}" if lo == hi else f"\\x{{{lo:X}}}-\\x{{{hi:X}}}" for lo, hi in ranges
    )


_OVERLAY_LEADING_RE = re.compile(
    "^["
    + _python_class_body(_OVERLAY_CODE_POINT_RANGES + _OVERLAY_WHITESPACE_RANGES)
    + "]+"
)


def normalize_alias(value: object) -> str:
    """Return a lowercase alphanumeric key for alias comparison."""
    if value is None:
        return ""
    normalized = str(value).strip().lower().translate(_SYMBOL_TRANSLATION)
    return _NON_ALNUM_RE.sub("", normalized)


def normalize_team_alias(value: object) -> str:
    """Return the base team comparison key (rule in the module docstring).

    Generic affixes such as leading "team" and trailing "esports" or
    "gaming" are variants of a key (``team_alias_variants``), so this
    function does not globally rewrite a team's identity.
    """
    if value is None:
        return ""
    text = _OVERLAY_LEADING_RE.sub("", str(value))
    # Lowercase one character at a time: str.lower() maps a final capital sigma
    # to a different letter by context, which DuckDB's lower() does not do.
    text = "".join(ch.lower() for ch in text.translate(_HOMOGLYPH_TRANSLATION))
    text = text.translate(_SYMBOL_TRANSLATION)
    ascii_key = _NON_ALNUM_RE.sub("", text)
    if ascii_key:
        return ascii_key
    return "".join(ch for ch in text if unicodedata.category(ch)[0] in "LN")


def normalize_team_alias_sql(column_sql: str) -> str:
    """DuckDB expression equal to ``normalize_team_alias(<column_sql>)``.

    Built from the same constants as the Python function. A NULL input gives
    NULL (the Python function returns "" for None); that is the one intended
    difference.
    """
    overlay = (
        "^["
        + _re2_class_body(_OVERLAY_CODE_POINT_RANGES + _OVERLAY_WHITESPACE_RANGES)
        + "]+"
    )
    stripped = f"regexp_replace(CAST({column_sql} AS VARCHAR), '{overlay}', '', 'g')"
    folded = f"translate({stripped}, '{_HOMOGLYPH_FROM}', '{_HOMOGLYPH_TO}')"
    lowered = f"replace(lower({folded}), '$', 's')"
    ascii_key = f"regexp_replace({lowered}, '[^a-z0-9]+', '', 'g')"
    unicode_key = f"regexp_replace({lowered}, '[^\\pL\\pN]+', '', 'g')"
    return f"COALESCE(NULLIF({ascii_key}, ''), {unicode_key})"


def team_alias_variants(normalized: str) -> set[str]:
    """A normalised team key and the keys it has without a leading "team" or a trailing "esports"/"gaming"."""
    variants = {normalized} if normalized else set()
    for prefix in _TEAM_AFFIXES:
        if normalized.startswith(prefix) and len(normalized) > len(prefix):
            variants.add(normalized[len(prefix) :])
    for suffix in _TEAM_SUFFIXES:
        if normalized.endswith(suffix) and len(normalized) > len(suffix):
            variants.add(normalized[: -len(suffix)])
    return variants


def count_teams_among_clans(team_names: Iterable[object], clan_names: Iterable[object]) -> int:
    """How many of a match's team names a demo's clan names carry (equal key or equal affix variant).

    A demo of the match carries both; a demo of another match carries neither, unless the two matches
    share a team. A team the demo spells differently is not counted, so a low count alone proves nothing.
    """
    clan_keys: set[str] = set()
    for clan_name in clan_names:
        clan_keys |= team_alias_variants(normalize_team_alias(clan_name))
    return sum(
        1
        for team_name in team_names
        if team_alias_variants(normalize_team_alias(team_name)) & clan_keys
    )
