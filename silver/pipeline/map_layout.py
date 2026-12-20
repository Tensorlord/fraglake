"""Check the map name a demo carries against the place its kills happen (the kill layout).

Every map of the game occupies its own region of the coordinate system. The check reads, per map key, the
0.1, 0.5 and 0.9 quantiles of the victim positions in x and y over the kills of numbered rounds (round 0 is
the warm-up), builds one reference profile per map name (the
median of those six values over the maps carrying the name) and rejects a map's name when its own six values
lie far from the profile of that name and close to the profile of another one.

The check judges the name only. It does not relabel a map; ``duplicate_recordings`` turns a rejected name
into the ``mislabelled_map_name`` verdict of ``dq_rejected_maps`` (rows kept in silver, map excluded from gold).
"""

from __future__ import annotations

# Columns of the kill relation the check reads. ``victim_x``/``victim_y`` are map units.
LAYOUT_COLUMNS = ("match_id", "map_partition", "map_name", "round_num", "tick", "victim_x", "victim_y")

# Bronze writes this where it knows no map name. It is not a name: such rows are neither judged nor counted
# towards a profile.
UNNAMED_MAP = "unknown"
# Fewer kills than this do not outline a map.
MIN_LAYOUT_KILLS = 60
# A map name needs this many maps before its median profile is a reference.
MIN_PROFILE_MAPS = 20
# A name is rejected only when the map is this far (summed over the six quantiles, map units) from the
# profile of its name, and this many times farther from it than from the closest profile.
MIN_REJECTED_DISTANCE = 3000
MIN_REJECTED_DISTANCE_RATIO = 5

_QUANTILES = (("x", 0.1), ("x", 0.5), ("x", 0.9), ("y", 0.1), ("y", 0.5), ("y", 0.9))


def map_layout_sql(kill_relation: str) -> str:
    """DuckDB SELECT: one row per judged map key of ``kill_relation`` (``LAYOUT_COLUMNS``).

    A map key is judged when it has ``MIN_LAYOUT_KILLS`` positioned kills and its name has a reference
    profile. Output: ``match_id``, ``map_partition``, ``map_name``, ``layout_map_name`` (the closest
    profile), ``name_distance``, ``layout_distance`` and ``name_rejected``.
    """
    features = [f"{axis}{int(q * 100)}" for axis, q in _QUANTILES]
    map_features = ",\n        ".join(
        f"quantile_cont(victim_{axis}, {q}) AS {name}" for name, (axis, q) in zip(features, _QUANTILES)
    )
    profile_features = ",\n        ".join(f"median({name}) AS {name}" for name in features)
    distance = " + ".join(f"abs(maps.{name} - profiles.{name})" for name in features)
    return f"""
WITH kills AS (
    SELECT DISTINCT match_id, map_partition, map_name, tick, victim_x, victim_y
    FROM {kill_relation}
    WHERE round_num > 0
      AND victim_x IS NOT NULL AND victim_y IS NOT NULL
      AND map_name IS NOT NULL AND map_name <> '{UNNAMED_MAP}'
),
maps AS (
    SELECT
        match_id,
        map_partition,
        mode(map_name) AS map_name,
        {map_features}
    FROM kills
    GROUP BY match_id, map_partition
    HAVING COUNT(*) >= {MIN_LAYOUT_KILLS}
),
profiles AS (
    SELECT
        map_name,
        {profile_features}
    FROM maps
    GROUP BY map_name
    HAVING COUNT(*) >= {MIN_PROFILE_MAPS}
),
distances AS (
    SELECT
        maps.match_id,
        maps.map_partition,
        maps.map_name,
        profiles.map_name AS profile_name,
        {distance} AS distance
    FROM maps
    CROSS JOIN profiles
),
nearest AS (
    SELECT
        match_id,
        map_partition,
        map_name,
        arg_min(profile_name, distance) AS layout_map_name,
        MIN(distance) FILTER (WHERE profile_name = map_name) AS name_distance,
        MIN(distance) AS layout_distance
    FROM distances
    GROUP BY match_id, map_partition, map_name
)
SELECT
    match_id,
    map_partition,
    map_name,
    layout_map_name,
    name_distance,
    layout_distance,
    layout_map_name <> map_name
        AND name_distance > {MIN_REJECTED_DISTANCE}
        AND name_distance > {MIN_REJECTED_DISTANCE_RATIO} * layout_distance AS name_rejected
FROM nearest
WHERE name_distance IS NOT NULL
"""
