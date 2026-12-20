"""The CS2 competitive match format: the single copy of the rules.

Regulation is two halves of 12 rounds; the first team to 13 rounds wins. At 12-12 the map goes to
overtime. An overtime segment is 6 rounds (two halves of 3, sides swap between them) and the first
team to win 4 rounds of the segment wins the map; a 3-3 segment starts another one.

Rounds are numbered from 1 and sides swap before rounds 13 (half time), 28, 34, 40, ... (the
overtime half time is round 25 + 3 = 28, then every 6 rounds). Round 25 starts overtime without a
swap: the teams keep the sides they had in round 24.

This module is pure standard library and imports nothing from the platform. Consumers (silver round
numbering, the round projection) import it; gold SQL cannot, so gold's catalog policy keeps the
pair ``regulation_half_length_rounds``.
"""

from __future__ import annotations

import enum
from typing import Final

__all__ = [
    "FIRST_OVERTIME_SWAP_ROUND",
    "FIRST_SWAP_ROUND",
    "OVERTIME_HALF_ROUNDS",
    "OVERTIME_SEGMENT_ROUNDS",
    "OVERTIME_SEGMENT_WIN_ROUNDS",
    "REGULATION_HALF_ROUNDS",
    "ROUNDS_TO_WIN",
    "Side",
    "is_side_swap_round",
    "legal_final_score",
    "side_in_round",
]

REGULATION_HALF_ROUNDS: Final = 12
ROUNDS_TO_WIN: Final = REGULATION_HALF_ROUNDS + 1
OVERTIME_HALF_ROUNDS: Final = 3
OVERTIME_SEGMENT_ROUNDS: Final = 2 * OVERTIME_HALF_ROUNDS
# Rounds a team must win inside one overtime segment to win the map.
OVERTIME_SEGMENT_WIN_ROUNDS: Final = OVERTIME_HALF_ROUNDS + 1

# 13: the sides swap at half time.
FIRST_SWAP_ROUND: Final = REGULATION_HALF_ROUNDS + 1
# 28: regulation is 24 rounds, overtime starts at 25 and swaps after its first 3 rounds.
FIRST_OVERTIME_SWAP_ROUND: Final = 2 * REGULATION_HALF_ROUNDS + OVERTIME_HALF_ROUNDS + 1


class Side(enum.Enum):
    """A team's side in a round."""

    CT = "CT"
    T = "T"

    @property
    def other(self) -> Side:
        return Side.T if self is Side.CT else Side.CT


def _check_round(round_num: int) -> None:
    if round_num < 1:
        raise ValueError(f"round numbers start at 1, got {round_num}")


def is_side_swap_round(round_num: int) -> bool:
    """True when the sides swap before this round (13, 28, 34, 40, ...)."""
    return round_num == FIRST_SWAP_ROUND or (
        round_num >= FIRST_OVERTIME_SWAP_ROUND
        and (round_num - FIRST_OVERTIME_SWAP_ROUND) % OVERTIME_SEGMENT_ROUNDS == 0
    )


def side_in_round(first_half_side: Side, round_num: int) -> Side:
    """The side a team plays in ``round_num`` when it plays ``first_half_side`` in round 1."""
    _check_round(round_num)
    swaps = int(round_num >= FIRST_SWAP_ROUND)
    if round_num >= FIRST_OVERTIME_SWAP_ROUND:
        swaps += (round_num - FIRST_OVERTIME_SWAP_ROUND) // OVERTIME_SEGMENT_ROUNDS + 1
    return first_half_side.other if swaps % 2 else first_half_side


def legal_final_score(score_a: int, score_b: int) -> bool:
    """True when the score can end a map, in either order.

    The winner has 13 + 3n rounds, n being the number of overtime segments played after 12-12
    (each segment won 4 of 6 adds 3 rounds to each team's base). The loser has at most 11 + 3n,
    and after overtime at least 12 + 3(n - 1): the previous segment ended 3-3.
    """
    winner, loser = max(score_a, score_b), min(score_a, score_b)
    if winner < ROUNDS_TO_WIN or (winner - ROUNDS_TO_WIN) % OVERTIME_HALF_ROUNDS:
        return False
    overtimes = (winner - ROUNDS_TO_WIN) // OVERTIME_HALF_ROUNDS
    if overtimes == 0:
        return loser <= REGULATION_HALF_ROUNDS - 1
    return (
        REGULATION_HALF_ROUNDS + OVERTIME_HALF_ROUNDS * (overtimes - 1)
        <= loser
        <= REGULATION_HALF_ROUNDS - 1 + OVERTIME_HALF_ROUNDS * overtimes
    )
