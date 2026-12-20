"""match_format: unit tests from the CS2 competitive rules (12-round halves, first to 13, overtime
segments of 6 rounds won at 4, sides swap before rounds 13, 28, 34, 40, ...)."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

from cs_platform_common import match_format
from cs_platform_common.match_format import (
    FIRST_OVERTIME_SWAP_ROUND,
    FIRST_SWAP_ROUND,
    OVERTIME_HALF_ROUNDS,
    OVERTIME_SEGMENT_ROUNDS,
    OVERTIME_SEGMENT_WIN_ROUNDS,
    REGULATION_HALF_ROUNDS,
    ROUNDS_TO_WIN,
    Side,
    is_side_swap_round,
    legal_final_score,
    side_in_round,
)


def test_format_constants():
    assert (REGULATION_HALF_ROUNDS, ROUNDS_TO_WIN) == (12, 13)
    assert (OVERTIME_HALF_ROUNDS, OVERTIME_SEGMENT_ROUNDS, OVERTIME_SEGMENT_WIN_ROUNDS) == (3, 6, 4)
    assert (FIRST_SWAP_ROUND, FIRST_OVERTIME_SWAP_ROUND) == (13, 28)


def test_swap_rounds_are_13_28_34_40_46():
    assert [r for r in range(1, 50) if is_side_swap_round(r)] == [13, 28, 34, 40, 46]


@pytest.mark.parametrize(
    ("round_num", "expected"),
    [
        (1, Side.CT),
        (12, Side.CT),
        (13, Side.T),
        (24, Side.T),
        (25, Side.T),  # overtime starts without a swap
        (27, Side.T),
        (28, Side.CT),
        (33, Side.CT),
        (34, Side.T),
        (39, Side.T),
        (40, Side.CT),
    ],
)
def test_side_of_team_starting_ct(round_num, expected):
    assert side_in_round(Side.CT, round_num) is expected


@pytest.mark.parametrize("round_num", [1, 12, 13, 25, 27, 28, 34])
def test_teams_are_on_opposite_sides(round_num):
    assert side_in_round(Side.T, round_num) is side_in_round(Side.CT, round_num).other


@pytest.mark.parametrize("round_num", [0, -1])
def test_side_rejects_round_before_1(round_num):
    with pytest.raises(ValueError):
        side_in_round(Side.CT, round_num)


@pytest.mark.parametrize(
    "score",
    [(13, 0), (13, 11), (16, 12), (16, 14), (19, 15), (19, 17), (22, 18), (22, 20), (31, 29)],
)
def test_legal_final_scores(score):
    assert legal_final_score(*score)
    assert legal_final_score(*score[::-1])


@pytest.mark.parametrize(
    "score",
    [
        (0, 0), (12, 4), (12, 10), (12, 11), (13, 12), (14, 12),
        (14, 11), (15, 13), (16, 11), (16, 15), (19, 14),
    ],
)
def test_illegal_final_scores(score):
    assert not legal_final_score(*score)


def test_module_is_stdlib_only():
    tree = ast.parse(Path(match_format.__file__).read_text(encoding="utf-8"))
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            imported.add(node.module.split(".")[0])
    assert imported <= set(sys.stdlib_module_names)
