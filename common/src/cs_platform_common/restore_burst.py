"""Round restore bursts in CS2 kill rows: the single copy of the definition.

A server that restores a round kills the players without starting a new round, so the kill rows of
one round instance then hold the restored attempt, the World self-kills of the restore and the
replay. A restore burst is five or more distinct (killer, victim) pairs of World self-kills at one
tick. A World self-kill is a kill row with weapon type 407 whose killer is its victim, by steam id
or, because self-kill rows often have unstable steam ids, by name.

The rule is written as DuckDB SQL over the kill columns ``tick``, ``weapon_type``,
``killer_steam_id``, ``victim_steam_id``, ``killer_name`` and ``victim_name``. Consumers (silver
round instances, the split-demo merge gate) run it on their own connection.

This module is pure standard library and imports nothing from the platform.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final

__all__ = [
    "RESTORE_BURST_MIN_SELF_KILLS",
    "WORLD_SELF_KILL_WEAPON_TYPE",
    "restore_burst_ticks_sql",
    "world_self_kill_sql",
]

WORLD_SELF_KILL_WEAPON_TYPE: Final = 407
RESTORE_BURST_MIN_SELF_KILLS: Final = 5


def world_self_kill_sql() -> str:
    """SQL predicate that is true for a World self-kill row (false or NULL otherwise)."""
    return (
        f"weapon_type = {WORLD_SELF_KILL_WEAPON_TYPE} "
        "AND (killer_steam_id = victim_steam_id OR killer_name = victim_name)"
    )


def restore_burst_ticks_sql(kill_rows: str, instance_columns: Sequence[str]) -> str:
    """SELECT of ``instance_columns`` and ``tick``, one row per restore burst among ``kill_rows``.

    ``kill_rows`` is anything that can follow ``FROM``. ``instance_columns`` name one round
    instance. A row with a NULL tick or instance column cannot be placed and is in no burst.
    Both arguments are SQL written by the caller, never input data.
    """
    keys = [*instance_columns, "tick"]
    key_list = ", ".join(keys)
    placed = " AND ".join(f"{key} IS NOT NULL" for key in keys)
    return (
        f"SELECT {key_list} FROM {kill_rows} "
        f"WHERE {world_self_kill_sql()} AND {placed} "
        f"GROUP BY {key_list} "
        "HAVING COUNT(DISTINCT (killer_steam_id, victim_steam_id)) "
        f">= {RESTORE_BURST_MIN_SELF_KILLS}"
    )
