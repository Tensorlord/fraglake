"""Freeze-time spend: when a round-1 freeze-start state is no buy-phase start.

Capability: recognise a round-1 freeze-start state that was recorded after
purchases, so that ``fact_economy_round`` (team) and ``fact_player_round``
(player) give a NULL ``freeze_spend`` for it instead of an understated value.

Every player starts round 1 with the CS2 start money and only the default
pistol, and nobody can buy before the freeze time starts. A demo whose
recording begins inside round 1's buy phase has its first ``freeze_time_start``
/ ``round_start`` row at that first tick, after some purchases: the start money
is already below the start money, and start minus end money misses what was
bought before. Rounds after round 1 start with whatever the previous round left
(round 13's reset to the start money showed no late start in real silver), so
the rule reads round 1 only.

Evidence (read-only probe of silver, 2026-12-03): of 23,654 round-1
team rows with an exact freeze start and end, 22,977 hold exactly 800 per alive
player with the default pistol (200 per player); the other 677 (372 maps) hold
less money. No round-1 start holds more.
"""

from __future__ import annotations

# CS2 competitive start money (mp_startmoney): the money of every player at the
# round-1 freeze start. A game-rule constant, not tunable configuration. The DQ
# singular tests (tests/gold/dq_*_freeze_spend_exact_boundaries.sql) repeat it;
# tests/test_silver_integrity_dq_negative_controls.py pins those copies to it.
ROUND_ONE_START_MONEY = 800


def start_after_purchases_sql(round_num: str, start_money: str, players: str) -> str:
    """SQL predicate: a round-1 freeze start that was recorded after purchases.

    TRUE when ``round_num`` is 1 and ``start_money`` (the money of ``players``
    players at the freeze-start row) is below ``players`` times the start money.
    A team passes its alive players at the start row; a player passes ``'1'``.
    With a NULL operand on round 1 the predicate is NULL, so callers use it as
    ``AND NOT (...)`` inside a CASE that already requires both values.
    """
    return f"({round_num} = 1 AND {start_money} < {players} * {ROUND_ONE_START_MONEY})"
