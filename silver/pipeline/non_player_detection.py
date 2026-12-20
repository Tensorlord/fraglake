"""Non-players of a map and coach-free team aggregates (spec S1).

The parser counts every member of a team in the team aggregates ``money``,
``equipment_value`` and ``alive_players``, also an in-server coach that never plays. The
bronze load removes coaches tagged ``coach|`` from the player tables only, so untagged
coaches stay in the player rows and tagged ones stay in the team rows.

Rule (evidence: ``coach-census.md`` section 5): a steam id is a **non-player for
the map** when it has no kill (World self-kills, weapon 407, excluded) and never moves more
than 64 units between freeze end and round end in any round of the map. A player with
kills stays a player even when registered as a coach elsewhere.

Two SQL builders, both pure (no I/O), shared by every consumer:

* ``non_player_ids_sql``: the map-level pre-pass, ``(match_id, map_partition, steam_id_64)``.
* ``recompute_team_aggregates_sql``: the one team aggregation, used by ``team_event_states``
  (keyed by event) and ``team_states`` (keyed by round and tick).

The player tables keep the non-player rows and flag them with ``is_non_player``.
"""

from __future__ import annotations

from typing import Sequence

from .duckdb_partition_normalization import normalized_map_partition_projection_sql

# Largest horizontal distance (game units) between the freeze-end and the round-end position
# of a round that still counts as standing still.
MOVEMENT_THRESHOLD_UNITS = 64
# kill_events.weapon_type of a World kill (a self-kill by the world, not a kill by the player).
WORLD_WEAPON_TYPE = 407

FREEZE_END_EVENT_TYPE = "freeze_time_end"
ROUND_END_EVENT_TYPE = "round_end"
# Boundary events whose player rows the pre-pass reads (the ids of the map and the positions).
BOUNDARY_EVENT_TYPES = ("round_start", "freeze_time_start", FREEZE_END_EVENT_TYPE, ROUND_END_EVENT_TYPE)
# Bronze team ids of the two sides (T, CT); other values are not players.
SIDE_IDS = (2, 3)

# Columns of the relations the builders read (map_partition already normalised, 0 -> 1).
BOUNDARY_ROW_COLUMNS = (
    "match_id",
    "map_partition",
    "round_num",
    "event_type",
    "tick",
    "steam_id_64",
    "team",
    "position",
)
KILL_ROW_COLUMNS = ("match_id", "map_partition", "killer_steam_id", "weapon_type")
PLAYER_AGGREGATE_COLUMNS = ("steam_id_64", "tick", "money", "equipment_value", "is_alive")
TEAM_AGGREGATE_COLUMNS = ("money", "equipment_value", "alive_players")
# Bronze team money is int32; a player-money sum outside it keeps the parser value.
INT32_MIN = -2147483648
INT32_MAX = 2147483647

_MAP_KEY = ("match_id", "map_partition")


def non_player_ids_sql(boundary_rows: str, kill_rows: str) -> str:
    """SQL of the non-player ids ``(match_id, map_partition, steam_id_64)``.

    ``boundary_rows``: relation with ``BOUNDARY_ROW_COLUMNS`` (player rows at the boundary
    events, ``position`` a struct with ``x`` and ``y``). ``kill_rows``: relation with
    ``KILL_ROW_COLUMNS``. A relation name or a parenthesised subquery.
    """
    side_ids = ", ".join(str(side) for side in SIDE_IDS)
    return f"""
WITH _np_ids AS (
    SELECT DISTINCT match_id, map_partition, steam_id_64
    FROM {boundary_rows}
    WHERE team IN ({side_ids}) AND steam_id_64 IS NOT NULL
),
_np_freeze_end AS (
    SELECT match_id, map_partition, round_num, steam_id_64, position
    FROM {boundary_rows}
    WHERE event_type = '{FREEZE_END_EVENT_TYPE}'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, round_num, steam_id_64 ORDER BY tick DESC
    ) = 1
),
_np_round_end AS (
    SELECT match_id, map_partition, round_num, steam_id_64, position
    FROM {boundary_rows}
    WHERE event_type = '{ROUND_END_EVENT_TYPE}'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, round_num, steam_id_64 ORDER BY tick DESC
    ) = 1
),
_np_movers AS (
    SELECT DISTINCT f.match_id, f.map_partition, f.steam_id_64
    FROM _np_freeze_end AS f
    JOIN _np_round_end AS r
      ON f.match_id = r.match_id
     AND f.map_partition = r.map_partition
     AND f.round_num = r.round_num
     AND f.steam_id_64 = r.steam_id_64
    WHERE sqrt(power(r.position.x - f.position.x, 2) + power(r.position.y - f.position.y, 2))
          > {MOVEMENT_THRESHOLD_UNITS}
),
_np_killers AS (
    SELECT DISTINCT match_id, map_partition, killer_steam_id AS steam_id_64
    FROM {kill_rows}
    WHERE killer_steam_id IS NOT NULL
      AND COALESCE(weapon_type <> {WORLD_WEAPON_TYPE}, TRUE)
)
SELECT i.match_id, i.map_partition, i.steam_id_64
FROM _np_ids AS i
WHERE NOT EXISTS (
        SELECT 1 FROM _np_movers AS m
        WHERE m.match_id = i.match_id AND m.map_partition = i.map_partition
          AND m.steam_id_64 = i.steam_id_64)
  AND NOT EXISTS (
        SELECT 1 FROM _np_killers AS k
        WHERE k.match_id = i.match_id AND k.map_partition = i.map_partition
          AND k.steam_id_64 = i.steam_id_64)
""".strip()


def recompute_team_aggregates_sql(
    team_rows: str,
    team_key: Sequence[str],
    player_rows: str,
    non_players: str,
) -> str:
    """SQL of ``team_rows`` with ``money``, ``equipment_value`` and ``alive_players`` summed
    over the player rows of the same key without the non-players.

    ``team_key``: the columns that, with the map, identify a team row and its player rows
    (``("event_id", "team")`` for team_event_states, ``("round_num", "tick", "team")`` for
    team_states). ``team_rows`` carries the bronze ``map_partition``; ``player_rows`` and
    ``non_players`` the normalised one (0 -> 1). ``player_rows`` needs ``match_id``,
    ``map_partition``, the key columns and ``PLAYER_AGGREGATE_COLUMNS``; ``non_players`` the
    columns of ``non_player_ids_sql``.

    A team row without player rows keeps the values of the parser. Physical duplicates of a
    player row are counted once. As in the parser, ``money`` sums every member and
    ``equipment_value`` only the alive ones. A money sum outside int32 (bronze player money
    holds the sentinel 2147483647 on some training demos) keeps the parser money of the row,
    so the cast back to the team schema cannot abort the day. The output has the columns and
    order of ``team_rows``.
    """
    key_columns = ", ".join(team_key)
    team_map_partition = normalized_map_partition_projection_sql("t.map_partition", "map_partition").rsplit(
        " AS ", 1
    )[0]
    join_on = " AND ".join(
        ["t.match_id = a.match_id", f"{team_map_partition} = a.map_partition"]
        + [f"t.{column} = a.{column}" for column in team_key]
    )
    return f"""
WITH _np_players AS (
    SELECT p.*
    FROM {player_rows} AS p
    WHERE NOT EXISTS (
        SELECT 1 FROM {non_players} AS n
        WHERE n.match_id = p.match_id AND n.map_partition = p.map_partition
          AND n.steam_id_64 = p.steam_id_64)
),
_np_players_unique AS (
    SELECT *
    FROM _np_players
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, {key_columns}, steam_id_64
        ORDER BY tick DESC, money DESC NULLS LAST, equipment_value DESC NULLS LAST, is_alive DESC NULLS LAST
    ) = 1
),
_np_aggregates AS (
    SELECT match_id, map_partition, {key_columns},
           SUM(money) AS money,
           COALESCE(SUM(equipment_value) FILTER (WHERE is_alive), 0) AS equipment_value,
           COUNT(*) FILTER (WHERE is_alive) AS alive_players
    FROM _np_players_unique
    GROUP BY match_id, map_partition, {key_columns}
)
SELECT t.* REPLACE (
    CASE WHEN a.money BETWEEN {INT32_MIN} AND {INT32_MAX} THEN a.money ELSE t.money END AS money,
    COALESCE(a.equipment_value, t.equipment_value) AS equipment_value,
    COALESCE(a.alive_players, t.alive_players) AS alive_players
)
FROM {team_rows} AS t
LEFT JOIN _np_aggregates AS a ON {join_on}
""".strip()
