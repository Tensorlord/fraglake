"""The one definition of "the same kill sequence" of two recorded maps.

The same demo filed under two map keys gives two bronze maps whose kills are identical to the tick. Silver
rejects one of them (``silver/pipeline/duplicate_recordings.py``) and the bronze landing check refuses to land
the second (``duplicate_demo_check.py``). Both read the definition from here.

The kill sequence of a recorded copy is the set of ``(tick, victim_steam_id)`` pairs of its bronze
``kill_events`` rows. Two copies are the same game when the two sets are equal.

- A copy is ``(match_id, map_partition, ingest_date)``: bronze can hold two ingest copies of one map, and
  their kills are compared one copy at a time, not mixed.
- ``map_partition`` 0 (a single-map demo) and 1 are the same map key, as in silver.
- The killer is not part of the sequence: in batches ingested up to 2026-04-13 the nullable
  ``killer_steam_id`` was rounded by a float column, so two copies of one demo can differ in it.
  Neither is the round number: silver renumbers rounds.
- A copy with fewer than ``MIN_SEQUENCE_KILLS`` pairs has no kill sequence and equals nothing: a truncated
  parse holds too little to say which game it is.
"""

from __future__ import annotations

# Bronze ``kill_events`` columns a kill sequence is read from.
KILL_SEQUENCE_COLUMNS = ("match_id", "map_partition", "ingest_date", "tick", "victim_steam_id")

# Fewer distinct kills than this identify no game. One side of a decided map needs 13 rounds, and nearly
# every round holds several kills.
MIN_SEQUENCE_KILLS = 20


def map_partition_key_sql(column_sql: str = "map_partition") -> str:
    """DuckDB expression for the map partition of a map key: bronze 0 (single-map demo) is map 1."""
    return f"CAST(CASE WHEN {column_sql} = 0 THEN 1 ELSE {column_sql} END AS BIGINT)"


def kill_sequences_sql(relation: str) -> str:
    """DuckDB SELECT: one row per recorded copy of ``relation`` that has a kill sequence.

    ``relation`` holds bronze kill rows with ``KILL_SEQUENCE_COLUMNS``. Output columns: ``match_id``,
    ``map_partition`` (the map key), ``ingest_date``, ``kill_count`` and ``kill_sequence``, a digest of the
    ordered ``(tick, victim_steam_id)`` pairs: two copies are the same game exactly when it is equal.
    """
    return f"""
SELECT
    match_id,
    map_partition,
    ingest_date,
    COUNT(*) AS kill_count,
    md5(CAST(list_sort(list((tick, victim_steam_id))) AS VARCHAR)) AS kill_sequence
FROM (
    SELECT DISTINCT
        CAST(match_id AS BIGINT) AS match_id,
        {map_partition_key_sql()} AS map_partition,
        ingest_date,
        CAST(tick AS BIGINT) AS tick,
        CAST(victim_steam_id AS BIGINT) AS victim_steam_id
    FROM {relation}
    WHERE match_id IS NOT NULL AND map_partition IS NOT NULL
      AND tick IS NOT NULL AND victim_steam_id IS NOT NULL
) AS kills
GROUP BY match_id, map_partition, ingest_date
HAVING COUNT(*) >= {MIN_SEQUENCE_KILLS}
"""
