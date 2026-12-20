"""C3 team-round buy type (equipment-state axis) as shared SQL fragments.

Capability: derive the own buy type of a team in a round
(``'eco' | 'force' | 'full' | 'unknown'``) from ``int_team_round_state``, and
attach it to other round-grain facts, so every gold_v2 fact that carries a
buy-type column computes it from ONE definition. ``fact_team_round`` owns the
row-per-team-round column; ``fact_player_round``, ``fact_clutch``,
``fact_opening_duel``, ``fact_trade`` and ``fact_weapon_usage`` carry the same
value per participant, and ``fact_economy_round`` the opponent's economy axis.
None of them can ``dbt.ref("fact_team_round")``: ``fact_team_round`` refs
``fact_player_round`` (a cycle), and the catalog declares it L2 above
``fact_trade``. They read ``int_team_round_state`` through this module instead.

The thresholds mirror the catalog policy constants in
``gold/catalog/policies.yaml`` (``buy_type_eco_max_equipment_value``,
``buy_type_force_max_equipment_value``); a test pins them against that file.

Semantics (policies.yaml ``own_buy_type_equipment_state``):

  * start equipment value = the freeze-END tactical-start equipment value of
    the team: the exact ``team_event_states.freeze_time_end`` value, else the
    sampled round-start value when the exact boundary is a round-start
    fallback or missing, else the sampled freeze-end value.
  * ``own_buy_type``: NULL equipment -> ``'unknown'``; < ECO_MAX -> ``'eco'``;
    < FORCE_MAX -> ``'force'``; else ``'full'``.
  * Joining a team-round value onto another fact keys on the SIDE id as well:
    ``team_id`` is the in-round side id (2 = T, 3 = CT), so the join key is
    ``(match_id, map_partition, round_num, team_id)``. A round-only join
    doubles the rows (two team rows per round). A participant whose side id
    is not 2 or 3 has no team-round row: its buy type is ``'unknown'`` and no
    opponent is derived for it.
  * The opponent of side ``s`` is ``5 - s`` (2 <-> 3). A round with a single
    team row has no opponent row: the axis-B opponent buy type is
    ``'unknown'`` (the economy axis keeps NULL, see ``fact_economy_round``).
"""

from __future__ import annotations

BUY_TYPE_ECO_MAX_EQUIPMENT_VALUE = 10_000
BUY_TYPE_FORCE_MAX_EQUIPMENT_VALUE = 20_000

# Side ids of the two teams in a round (T = 2, CT = 3); the opponent of one
# is SIDE_ID_SUM - the other. Game-rule constants, not tunable configuration.
SIDE_IDS = (2, 3)
SIDE_ID_SUM = 5

UNKNOWN_BUY_TYPE = "unknown"
OWN_BUY_TYPE_VALUES = ("eco", "force", "full", UNKNOWN_BUY_TYPE)

# Key of one team-round row (grain of int_team_round_state / fact_team_round).
_ROUND_KEY_COLUMNS = ("match_id", "map_partition", "round_num")


def start_equipment_value_sql(alias: str) -> str:
    """SQL expression: freeze-END tactical-start equipment value of a team-round.

    ``alias`` names a relation with the ``fe_*`` columns of
    ``int_team_round_state``.
    """
    return (
        "CASE\n"
        f"            WHEN {alias}.fe_exact_source = 'team_event_states.freeze_time_end' THEN {alias}.fe_exact_equipment_value\n"
        f"            WHEN {alias}.fe_exact_source IN ('team_event_states.round_start_fallback', 'team_event_states.missing')\n"
        f"                THEN {alias}.fe_sampled_round_start_equipment_value\n"
        f"            ELSE {alias}.fe_sampled_freeze_equipment_value\n"
        "        END"
    )


def own_buy_type_sql(equipment_value_expr: str) -> str:
    """SQL expression: C3 own buy type of a start equipment value.

    NULL equipment maps to ``'unknown'`` (deliberate change vs the old
    ELSE-'full' fallthrough).
    """
    return (
        "CASE\n"
        f"            WHEN {equipment_value_expr} IS NULL THEN '{UNKNOWN_BUY_TYPE}'\n"
        f"            WHEN {equipment_value_expr} < {BUY_TYPE_ECO_MAX_EQUIPMENT_VALUE} THEN 'eco'\n"
        f"            WHEN {equipment_value_expr} < {BUY_TYPE_FORCE_MAX_EQUIPMENT_VALUE} THEN 'force'\n"
        "            ELSE 'full'\n"
        "        END"
    )


def team_round_own_buy_type_cte(cte_name: str, team_round_state_relation: str) -> str:
    """CTE definition projecting (match_id, map_partition, round_num, team_id, own_buy_type).

    ``team_round_state_relation`` is the registered ``int_team_round_state``
    view of the calling model. Unique on the key, because
    ``int_team_round_state`` is. Insert it into a ``WITH`` list.
    """
    return (
        f"{cte_name} AS (\n"
        "        SELECT\n"
        "            trs.match_id, trs.map_partition, trs.round_num, trs.team_id,\n"
        f"            {own_buy_type_sql(start_equipment_value_sql('trs'))} AS own_buy_type\n"
        f"        FROM {team_round_state_relation} AS trs\n"
        "    )"
    )


def own_side_id_sql(side_id_col: str) -> str:
    """SQL expression: the side id when it is 2 or 3, else NULL (not attributable)."""
    ids = ", ".join(str(i) for i in SIDE_IDS)
    return f"CASE WHEN {side_id_col} IN ({ids}) THEN {side_id_col} END"


def opposing_side_id_sql(side_id_col: str) -> str:
    """SQL expression: the opponent's side id (5 - side), NULL unless the side id is 2 or 3."""
    ids = ", ".join(str(i) for i in SIDE_IDS)
    return f"CASE WHEN {side_id_col} IN ({ids}) THEN {SIDE_ID_SUM} - {side_id_col} END"


def team_round_buy_type_join_sql(
    cte_name: str, alias: str, round_alias: str, side_id_expr: str
) -> str:
    """``LEFT JOIN`` of the team-round buy type of ONE side onto a round-grain row.

    The join key always includes ``team_id``: ``side_id_expr`` is the side id of
    the team whose buy type is wanted (``own_side_id_sql(...)`` or
    ``opposing_side_id_sql(...)``). A NULL side id matches no row.
    """
    keys = " AND ".join(
        f"{alias}.{c} = {round_alias}.{c}" for c in _ROUND_KEY_COLUMNS
    )
    return (
        f"LEFT JOIN {cte_name} AS {alias}\n"
        f"        ON {keys}\n"
        f"        AND {alias}.team_id = {side_id_expr}"
    )


def own_buy_type_or_unknown_sql(joined_column: str) -> str:
    """SQL expression: the joined axis-B buy type, ``'unknown'`` when no team-round row matched."""
    return f"COALESCE({joined_column}, '{UNKNOWN_BUY_TYPE}')"
