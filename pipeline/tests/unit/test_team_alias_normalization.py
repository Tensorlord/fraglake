"""Team-name normalisation rules.

Expected keys are written from the rule in the silver data integrity spec
(user story 31 and task T09), not produced by running the code under test:
look-alike Greek/Cyrillic letters equal their Latin twin, and a name with no
Latin letter or digit never normalises to the empty key.
"""

import re

import pytest

from cs_data_pipeline.identity_resolution import normalize_team_alias


def test_cyrillic_lookalike_letter_resolves_to_same_key_as_latin_name():
    # T09 acceptance: "Outer Сircle Academy" (Cyrillic С, U+0421) resolves.
    assert normalize_team_alias("Outer \u0421ircle Academy") == "outercircleacademy"
    assert normalize_team_alias("Outer Circle Academy") == "outercircleacademy"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("qqG\u039fd", "qqgod"),  # Greek capital omicron
        ("c\u03bflin", "colin"),  # Greek small omicron
        ("\u03bd\u03b1\u03bc\u03b5", "name"),  # Greek small nu alpha mu epsilon
        ("\u2474 fixturealias", "fixturealias"),  # leading circled number
        ("\u2605\u2713 zeno", "zeno"),  # leading glyphs
    ],
)
def test_fold_and_overlay_prestrip(raw, expected):
    assert normalize_team_alias(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("\u5718\u968a", "\u5718\u968a"),  # two CJK ideographs
        ("\ud300\uc2a4\ud53c\ub9bf", "\ud300\uc2a4\ud53c\ub9bf"),  # Hangul
        ("\u0413\u0435\u0440\u043e\u0438", "ero"),  # partly foldable: unchanged rule
    ],
)
def test_name_without_latin_alnum_is_not_empty(raw, expected):
    assert normalize_team_alias(raw) == expected


def test_different_non_latin_names_get_different_keys():
    assert normalize_team_alias("\u5718\u968a") != normalize_team_alias("\u5718\u7403")
    assert normalize_team_alias("\u5718\u968a") != ""


def test_punctuation_only_name_stays_empty():
    assert normalize_team_alias("$$$") == "sss"
    assert normalize_team_alias("!!! ...") == ""
    assert normalize_team_alias(None) == ""


@pytest.mark.parametrize(
    "raw", ["Team Spirit", "G2 Esports", "Na`Vi", "Alpha.Game", "ENCE$", "9INE-Academy", "M\u00f6rk"]
)
def test_names_with_latin_alnum_keep_the_pre_existing_key(raw):
    # Rule before T09: lowercase, '$' -> 's', keep [a-z0-9]. Stored alias keys
    # were built with it, so names it already keys must not change.
    expected = re.sub(r"[^a-z0-9]+", "", raw.lower().replace("$", "s"))
    assert normalize_team_alias(raw) == expected
