"""Repair of rounded steam ids by map.

Bronze rows ingested 2026-02-05..2026-04-13 hold steam ids that went through a
float64 column: an id of the form 7656119xxxxxxxxxx lies between 2**56 and
2**57, where a double has a step of 16, so the id became the nearest multiple of
16, 1..8 away from the real id (research t01-rounded-steam-ids).
The rounded id is a "ghost": it is never an id of any player of that map.

The reference of real ids is the set of steam ids of the same map in bronze
``player_states`` (a non-nullable column that never went through float64). An
observed id is repaired to the reference id of its own map when

* it is a multiple of the rounding step,
* it is not itself a reference id of that map, and
* exactly one reference id of that map lies within the rounding distance.

The key is the map (match_id, map_partition), never a name or a clan. Ids of
other maps are not candidates, so two players whose ids are 16 apart in
different maps cannot be mistaken for each other.

A player can be missing from the player_states of a map he appears in (the bomb
planter of match 2389913 maps 1 and 2). Only then, and only for an id that is
not a reference id of any map, the id is repaired to the one reference id of the
whole run window within the rounding distance; when two different reference ids
qualify (twin ids in different maps) the id stays unchanged. An id without a
unique candidate is left unchanged.
"""

from __future__ import annotations

from typing import Dict, List, Sequence

import duckdb

# A double holds 53 bits of mantissa; a steam id (2**56 <= id < 2**57) is rounded
# to a multiple of 2**(56 - 52) = 16, at most half a step away.
STEAM_ID_ROUNDING_STEP = 16
STEAM_ID_ROUNDING_MAX_DISTANCE = STEAM_ID_ROUNDING_STEP // 2

STEAM_ID_MAP_REPAIR_LOOKUP_TABLE = "_steam_id_map_repair_lookup"
STEAM_ID_WINDOW_REPAIR_LOOKUP_TABLE = "_steam_id_window_repair_lookup"


def register_map_steam_id_repair_lookup(
    con: duckdb.DuckDBPyConnection,
    reference_relation: str,
    lookup_table: str = STEAM_ID_MAP_REPAIR_LOOKUP_TABLE,
    window_lookup_table: str = STEAM_ID_WINDOW_REPAIR_LOOKUP_TABLE,
) -> int:
    """Create the temp tables mapping a rounded id to its real id.

    ``lookup_table`` is per map; ``window_lookup_table`` (observed id to real id
    over the whole reference, used only when the map's own reference has no
    candidate) holds the ids with exactly one candidate in the window that are
    not a reference id of any map.

    ``reference_relation`` must expose ``match_id``, ``map_partition`` and
    ``steam_id_64`` (the real ids of every map). Returns the number of
    (map, rounded id) rows in the per-map lookup.
    """

    step = STEAM_ID_ROUNDING_STEP
    distance = STEAM_ID_ROUNDING_MAX_DISTANCE
    con.execute(
        f"""
CREATE OR REPLACE TEMP TABLE {lookup_table} AS
WITH reference AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        CAST(steam_id_64 AS BIGINT) AS steam_id_64
    FROM {reference_relation}
    WHERE match_id IS NOT NULL
      AND map_partition IS NOT NULL
      AND steam_id_64 IS NOT NULL
      AND steam_id_64 > 0
),
candidates AS (
    SELECT
        reference.match_id,
        reference.map_partition,
        reference.steam_id_64 + shifts.shift AS observed_steam_id,
        reference.steam_id_64 AS repaired_steam_id
    FROM reference
    CROSS JOIN (
        SELECT unnest(range(-{distance}, {distance} + 1)) AS shift
    ) AS shifts
    WHERE shifts.shift <> 0
      AND (reference.steam_id_64 + shifts.shift) % {step} = 0
)
SELECT
    candidates.match_id,
    candidates.map_partition,
    candidates.observed_steam_id,
    MIN(candidates.repaired_steam_id) AS repaired_steam_id
FROM candidates
LEFT JOIN reference AS real_ids
    ON real_ids.match_id = candidates.match_id
   AND real_ids.map_partition = candidates.map_partition
   AND real_ids.steam_id_64 = candidates.observed_steam_id
WHERE real_ids.steam_id_64 IS NULL
GROUP BY 1, 2, 3
HAVING COUNT(DISTINCT candidates.repaired_steam_id) = 1
""".strip()
    )
    con.execute(
        f"""
CREATE OR REPLACE TEMP TABLE {window_lookup_table} AS
WITH reference AS (
    SELECT DISTINCT CAST(steam_id_64 AS BIGINT) AS steam_id_64
    FROM {reference_relation}
    WHERE steam_id_64 IS NOT NULL
      AND steam_id_64 > 0
),
candidates AS (
    SELECT
        reference.steam_id_64 + shifts.shift AS observed_steam_id,
        reference.steam_id_64 AS repaired_steam_id
    FROM reference
    CROSS JOIN (
        SELECT unnest(range(-{distance}, {distance} + 1)) AS shift
    ) AS shifts
    WHERE shifts.shift <> 0
      AND (reference.steam_id_64 + shifts.shift) % {step} = 0
)
SELECT
    candidates.observed_steam_id,
    MIN(candidates.repaired_steam_id) AS repaired_steam_id
FROM candidates
LEFT JOIN reference AS real_ids
    ON real_ids.steam_id_64 = candidates.observed_steam_id
WHERE real_ids.steam_id_64 IS NULL
GROUP BY 1
HAVING COUNT(DISTINCT candidates.repaired_steam_id) = 1
""".strip()
    )
    return int(con.execute(f"SELECT COUNT(*) FROM {lookup_table}").fetchone()[0])


def create_steam_id_repaired_view(
    con: duckdb.DuckDBPyConnection,
    relation: str,
    steam_id_columns: Sequence[str],
    view_name: str,
    lookup_table: str = STEAM_ID_MAP_REPAIR_LOOKUP_TABLE,
    window_lookup_table: str = STEAM_ID_WINDOW_REPAIR_LOOKUP_TABLE,
) -> List[str]:
    """Create ``view_name`` over ``relation`` with the steam id columns repaired.

    Only columns present in ``relation`` are repaired, and only when the
    relation carries ``match_id`` and ``map_partition``. Column types are
    preserved; a null stays null. Returns the repaired column names (empty when
    nothing could be repaired, in which case the view is a plain projection).
    """

    described = {
        str(row[0]): str(row[1])
        for row in con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    }
    repairable = [
        column
        for column in dict.fromkeys(steam_id_columns)
        if column in described
    ]
    if not {"match_id", "map_partition"}.issubset(described):
        repairable = []

    if not repairable:
        con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM {relation}")
        return []

    replacements: List[str] = []
    joins: List[str] = []
    for index, column in enumerate(repairable):
        alias = f"_steam_repair_{index}"
        window_alias = f"_steam_repair_window_{index}"
        replacements.append(
            f"CAST(COALESCE({alias}.repaired_steam_id, "
            f"{window_alias}.repaired_steam_id, src.{column}) "
            f"AS {described[column]}) AS {column}"
        )
        joins.append(
            f"""LEFT JOIN {lookup_table} AS {alias}
    ON {alias}.match_id = src.match_id
   AND {alias}.map_partition = src.map_partition
   AND {alias}.observed_steam_id = src.{column}
LEFT JOIN {window_lookup_table} AS {window_alias}
    ON {window_alias}.observed_steam_id = src.{column}"""
        )
    con.execute(
        f"""
CREATE OR REPLACE TEMP VIEW {view_name} AS
SELECT src.* REPLACE ({", ".join(replacements)})
FROM {relation} AS src
{chr(10).join(joins)}
""".strip()
    )
    return repairable


def repair_summary(
    reference_ids: int,
    lookup_rows: int,
    repaired_columns: Dict[str, List[str]],
) -> Dict[str, object]:
    return {
        "enabled": True,
        "reference_source": "player_states",
        "rounding_step": STEAM_ID_ROUNDING_STEP,
        "max_distance": STEAM_ID_ROUNDING_MAX_DISTANCE,
        "reference_map_ids": reference_ids,
        "lookup_rows": lookup_rows,
        "repaired_columns": repaired_columns,
    }
