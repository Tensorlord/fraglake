"""Round-level attribute derivations shared by the gold_v2 round facts.

Capability: derive per-round attributes (pistol flag, half number, win flag)
as DuckDB SQL expression fragments, so fact_player_round and fact_team_round
cannot drift apart.

The constants mirror the catalog policy constants in
``gold/catalog/policies.yaml`` (``pistol_round_nums``,
``regulation_half_length_rounds``); a test pins them against that file.

Semantics (legacy Evidence view arithmetic,
dashboards/sql/evidence_views_duckdb/v_player_round_combat.sql):

  * ``is_pistol_round``: 1 when round_num IN PISTOL_ROUND_NUMS, else 0.
  * ``half_number``: 1 for rounds 1..12, 2 for 13..24, 3 (overtime) for > 24,
    NULL otherwise. There is NO extended overtime numbering: per-OT-period
    analysis is a query-time derivation off round_num. Halves are round-number
    arithmetic, NOT side stints (the round-28 OT side swap breaks stint=half).
  * ``side_swap_count``: how many CT/T side swaps have happened before a round
    (0 for rounds 1..12, 1 for 13..27, then one more every 6 rounds from 28).
"""

from __future__ import annotations

PISTOL_ROUND_NUMS = (1, 13)
REGULATION_HALF_LENGTH_ROUNDS = 12

# Side-swap schedule of a CS2 MR12 map with MR3 overtime: teams swap sides
# before round 13 (half-time), then before round 28 (OT starts at round 25 and
# its first half is only 3 rounds, so the swap is NOT at 25), then every 6
# rounds (28, 34, 40, ...). Game-rule constants, not tunable configuration.
HALF_TIME_SWAP_ROUND = REGULATION_HALF_LENGTH_ROUNDS + 1
OVERTIME_FIRST_SWAP_ROUND = 28
OVERTIME_SWAP_INTERVAL_ROUNDS = 6


def is_pistol_round_sql(round_num_col: str) -> str:
    """SQL expression: 1 for a pistol round, else 0 (INTEGER)."""
    nums = ", ".join(str(n) for n in PISTOL_ROUND_NUMS)
    return f"CASE WHEN {round_num_col} IN ({nums}) THEN 1 ELSE 0 END"


def half_number_sql(round_num_col: str) -> str:
    """SQL expression: 1 / 2 / 3 (overtime) by round_num, NULL when round_num < 1 or NULL."""
    half = REGULATION_HALF_LENGTH_ROUNDS
    return (
        f"CASE WHEN {round_num_col} BETWEEN 1 AND {half} THEN 1 "
        f"WHEN {round_num_col} BETWEEN {half + 1} AND {2 * half} THEN 2 "
        f"WHEN {round_num_col} > {2 * half} THEN 3 "
        f"ELSE NULL END"
    )


def round_won_null_safe_sql(winner_team_id_col: str, team_id_col: str) -> str:
    """SQL expression: 1 / 0 by winner vs team, NULL when the winner is unknown (DD22).

    An unknown winner is NULL, never 0, so win-rate denominators exclude
    unknown-outcome rounds. A NULL team id also yields NULL (outcome not
    attributable).
    """
    return (
        f"CASE WHEN {winner_team_id_col} IS NULL OR {team_id_col} IS NULL THEN NULL "
        f"WHEN {winner_team_id_col} = {team_id_col} THEN 1 ELSE 0 END"
    )


def side_swap_count_sql(round_num_col: str) -> str:
    """SQL expression: number of CT/T side swaps that happened before the round.

    Even counts mean a team is on its starting side, odd counts on the other
    side. NULL when round_num is NULL.
    """
    return (
        f"(CASE WHEN {round_num_col} < {HALF_TIME_SWAP_ROUND} THEN 0 "
        f"WHEN {round_num_col} < {OVERTIME_FIRST_SWAP_ROUND} THEN 1 "
        f"ELSE 2 + ({round_num_col} - {OVERTIME_FIRST_SWAP_ROUND}) "
        f"// {OVERTIME_SWAP_INTERVAL_ROUNDS} END)"
    )
