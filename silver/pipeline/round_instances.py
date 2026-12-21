"""Round-instance model for the silver pipeline (design, T11 implementation).

A round instance is one RoundStart. Its identity is ``(match_id, map_partition,
round_start_tick)``. This module computes, once per run and from BRONZE inputs, a
registry of the instances of every map in the run window and builds the SQL that
places the rows of any silver table on that registry:

* pre-live rows (instance round number <= 0, or a round-1 instance that starts before
  the decided round-1 instance) are removed;
* voided rows (``tick`` at or before the last restore burst of the same instance, a
  restore burst being five or more World self-kills at one tick) are removed, except the
  round's own start rows of a decided instance (``round_start`` / ``freeze_time_start`` at
  the instance's ``round_start_tick`` and the ``freeze_time_start`` at the burst tick),
  which are kept and flagged ``is_restored_start`` (the column is on every placed
  table, FALSE where a table holds no start rows);
* rows of undecided instances of later rounds are kept and flagged aborted;
* rows after the end of the decided instance are kept and flagged post-round.

Placement per table:

* ``key``          the table carries ``round_start_tick`` (13 tables);
* ``event_index``  ``player_event_states``: the instance of the event of the same ``event_id``;
* ``tick``         ``player_states``: the last instance that started before the tick;
* ``round_events`` the decided instance is the row's own ``start_tick``.

The registry tables are plain TEMP TABLEs on the run connection (they must survive
the per-day teardown of the shared chunk state) and carry a signature of the run
window so that a connection reused for another window rebuilds them.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Sequence, Tuple

import duckdb

from .duckdb_partition_normalization import normalized_map_partition_projection_sql
from .round_numbering import corrected_round_num_sql

logger = logging.getLogger(__name__)

INSTANCES_TABLE = "_round_instances"
MAPS_TABLE = "_round_instance_maps"
EVENT_INDEX_TABLE = "_round_instance_event_index"
_SIGNATURE_TABLE = "_round_instance_signature"

# Algorithmic invariants of the model (not tunable per environment).
RESTORE_BURST_MIN_SELF_KILLS = 5
WORLD_SELF_KILL_WEAPON_TYPE = 407

PLACEMENT_BY_ENTITY: Dict[str, str] = {
    "kill_events": "key",
    "damage_events": "key",
    "flash_events": "key",
    "grenade_events": "key",
    "weapon_fire_events": "key",
    "economy_events": "key",
    "freeze_events": "key",
    "bomb_events": "key",
    "team_states": "key",
    "team_event_states": "key",
    "event_index": "key",
    "player_event_states": "event_index",
    "player_states": "tick",
    "round_events": "round_events",
}

# Output columns added to every silver table that has a round.
ROW_COLUMNS = ("round_instance_ordinal", "is_aborted_instance", "is_post_round")
ROUND_EVENTS_COLUMNS = ("round_instance_ordinal", "is_aborted_instance")

# Every table placed on a round instance carries ``is_restored_start`` (user decision
# 2026-11-24), ``round_events`` excepted. The flag is TRUE on a start row that the restore
# voiding would have removed; only the entities below hold such rows, so it is FALSE
# on every row of the other tables.
RESTORED_START_COLUMN = "is_restored_start"
RESTORED_START_ENTITIES = frozenset(
    {"team_event_states", "player_event_states", "event_index", "freeze_events"}
)
# ``event_type`` values of the start-of-round snapshots (parser ``event_snapshots.go``).
_START_EVENT_TYPES = ("round_start", "freeze_time_start")

# An instance that starts before the live start of a single-part map is pre-live whatever its
# round number (spec: "rows earlier than the live start are pre-live and are removed"). On a
# map with a tick base reset (two demo parts) ticks of different parts are never compared.
# Deviation from the T03 note, which limited the rule to round 1.
_BELOW_LIVE_START = (
    "(NOT COALESCE({maps}.tick_base_reset, FALSE) AND {maps}.live_start_tick IS NOT NULL "
    "AND {rst} < {maps}.live_start_tick)"
)

_CLASSIFIER_COLUMNS = (
    "_ri_pk",
    "_ri_matched",
    "_ri_map_known",
    "_ri_round_num",
    "_ri_pre_live",
    "_ri_aborted",
    "_ri_ordinal",
    "_ri_end_tick",
    "_ri_cut_tick",
    "_ri_decided",
    "_ri_tick_valid",
    "_ri_row_tick",
    "_ri_restored",
)

# Bronze sources of the registry: silver entity name -> columns the registry reads.
_SOURCE_COLUMNS: Dict[str, Tuple[str, ...]] = {
    "round_events": ("match_id", "map_partition", "round_num", "start_tick", "end_tick"),
    "event_index": ("match_id", "map_partition", "round_num", "round_start_tick"),
    "freeze_events": ("match_id", "map_partition", "round_num", "round_start_tick"),
    "kill_events": (
        "match_id", "map_partition", "round_num", "round_start_tick", "tick",
        "killer_steam_id", "victim_steam_id", "killer_name", "victim_name", "weapon_type",
    ),
}


@dataclass(frozen=True)
class RegistryStatus:
    ready: bool
    reason: Optional[str] = None


def placement_for(entity_name: str) -> Optional[str]:
    return PLACEMENT_BY_ENTITY.get(entity_name)


def _quote(value: str) -> str:
    return value.replace("'", "''")


def _relation_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    try:
        con.execute(f"DESCRIBE SELECT * FROM {name}")
        return True
    except Exception:
        return False


# Name of the run's own copy of the window's rows of the bronze table at a path, or None to read the lake.
RelationFor = Callable[[str], Optional[str]]


def _no_relation(path: str) -> Optional[str]:
    return None


def _scan_source(path: str, relation_for: RelationFor) -> str:
    relation = relation_for(path)
    return relation if relation is not None else f"delta_scan('{_quote(path)}')"


def _source_columns(
    con: duckdb.DuckDBPyConnection, path: str, relation_for: RelationFor = _no_relation
) -> Optional[set]:
    try:
        rows = con.execute(f"DESCRIBE SELECT * FROM {_scan_source(path, relation_for)}").fetchall()
    except Exception as exc:  # table missing or not readable on this connection
        logger.info("round-instance source %s not readable: %s", path, exc)
        return None
    return {row[0] for row in rows}


def _normalized_scan(path: str, relation_for: RelationFor = _no_relation) -> str:
    """Bronze scan with the silver map_partition normalisation (0 -> 1) applied."""
    return (
        f"(SELECT * EXCLUDE (map_partition), {normalized_map_partition_projection_sql()} "
        f"FROM {_scan_source(path, relation_for)}) AS bronze_scan"
    )


def _source_select(
    entity: str,
    path: str,
    columns: set,
    date_where: str,
    select_exprs: str,
    relation_for: RelationFor = _no_relation,
) -> Optional[str]:
    """SELECT over one bronze source, or None when a needed column is missing."""
    needed = _SOURCE_COLUMNS[entity]
    if not set(needed) <= columns:
        return None
    clauses: List[str] = []
    if "round_start_count" in columns:
        clauses.append("COALESCE(round_start_count, 1) > 0")
    if date_where:
        clauses.append(date_where)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return f"SELECT {select_exprs} FROM {_normalized_scan(path, relation_for)} {where}"


def ensure_registry(
    con: duckdb.DuckDBPyConnection,
    *,
    bronze_paths: Dict[str, str],
    scan_available: Callable[[str], bool],
    date_where: str,
    signature: str,
    relation_for: RelationFor = _no_relation,
) -> RegistryStatus:
    """Build (or reuse) the run-global registry from bronze. Idempotent per signature.

    ``relation_for`` names the run's own copy of the window's rows of a bronze table (None: scan the lake).
    """
    if _relation_exists(con, INSTANCES_TABLE) and _relation_exists(con, _SIGNATURE_TABLE):
        existing = con.execute(f"SELECT signature FROM {_SIGNATURE_TABLE}").fetchone()
        if existing and existing[0] == signature:
            return RegistryStatus(True)

    round_events_path = bronze_paths["round_events"]
    if not scan_available(round_events_path):
        return RegistryStatus(False, "bronze_round_events_unavailable")
    cols = {
        name: _source_columns(con, path, relation_for)
        for name, path in bronze_paths.items()
        if scan_available(path)
    }
    re_cols = cols.get("round_events")
    if not re_cols or not set(_SOURCE_COLUMNS["round_events"]) <= re_cols:
        return RegistryStatus(False, "bronze_round_events_unavailable")
    has_scores = {"ct_score", "t_score"} <= re_cols
    for table in (INSTANCES_TABLE, MAPS_TABLE, _SIGNATURE_TABLE, EVENT_INDEX_TABLE, "_ri_rows", "_ri_relabelled", "_ri_empty_rows", "_ri_round_one"):
        con.execute(f"DROP TABLE IF EXISTS {table}")

    decided_source = _source_select(
        "round_events", round_events_path, re_cols, date_where,
        "match_id, map_partition, round_num, start_tick, end_tick"
        + (", ct_score, t_score" if has_scores else ""),
        relation_for,
    )
    # ``eff_round`` is the round of the row: a non-empty row labelled 1 whose
    # score sum S is 2 or more is round S (bronze labels a later round 1 when a demo part
    # restarts its label or a restore replays a round, and then has no row for the real
    # round 1). The rule is shared with round numbering and the round_events entity.
    if has_scores:
        eff_round = corrected_round_num_sql()
        score_term = "(COALESCE(ct_score, 0) + COALESCE(t_score, 0) = eff_round)"
        # An empty restart row (no end tick, 0-0) is never the decided instance of round 1. An
        # empty row of a later label that starts before the decided round 1 is a restart before
        # the live start, not a round (2390145 m3: empty rows labelled 2 and 3 at tick 35, round 1
        # labelled 4 at tick 55); an empty row after round 1 may stand in for a round that was
        # played (a missing round) and stays an instance of its own round.
        empty_row = (
            "(COALESCE(end_tick, 0) = 0 AND COALESCE(ct_score, 0) + COALESCE(t_score, 0) = 0 "
            "AND (eff_round = 1 OR EXISTS (SELECT 1 FROM _ri_round_one AS r1 "
            "WHERE r1.match_id = _ri_rows.match_id AND r1.map_partition = _ri_rows.map_partition "
            "AND _ri_rows.start_tick < r1.start_tick)))"
        )
    else:
        eff_round = "round_num"
        score_term = "TRUE"
        empty_row = "FALSE"
    con.execute(
        f"""
CREATE TEMP TABLE _ri_rows AS
SELECT * REPLACE (NULLIF(end_tick, 0) AS end_tick),
       {eff_round} AS eff_round, ({eff_round}) <> round_num AS relabelled
FROM ({decided_source}) AS s
WHERE start_tick IS NOT NULL AND round_num IS NOT NULL
"""
    )
    if has_scores:
        # The live round 1: the non-empty row of round 1 that wins the round-1 dedup below.
        con.execute(
            f"""
CREATE TEMP TABLE _ri_round_one AS
SELECT match_id, map_partition, start_tick
FROM _ri_rows
WHERE eff_round = 1 AND NOT (COALESCE(end_tick, 0) = 0
      AND COALESCE(ct_score, 0) + COALESCE(t_score, 0) = 0)
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY match_id, map_partition
    ORDER BY {score_term} DESC, start_tick DESC, end_tick DESC NULLS LAST, relabelled ASC
) = 1
"""
        )
    # Round S of a relabelled row also when the row loses the decided instance of S to a
    # later row (it is then an undecided instance of S, an abandoned attempt).
    con.execute(
        """
CREATE TEMP TABLE _ri_relabelled AS
SELECT match_id, map_partition, start_tick AS round_start_tick, eff_round AS round_num
FROM _ri_rows
WHERE relabelled
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY match_id, map_partition, start_tick ORDER BY eff_round DESC
) = 1
"""
    )
    # The start tick of an empty row is an undecided instance of the round it is labelled with,
    # so the rows that sit on it are flagged aborted (or pre-live) instead of staying unplaced.
    con.execute(
        f"""
CREATE TEMP TABLE _ri_empty_rows AS
SELECT DISTINCT match_id, map_partition, start_tick AS round_start_tick, eff_round AS round_num
FROM _ri_rows
WHERE {empty_row}
QUALIFY ROW_NUMBER() OVER (PARTITION BY match_id, map_partition, start_tick ORDER BY eff_round) = 1
"""
    )
    # The decided instance of a round is the survivor of the round_events dedup: the
    # row whose score sum equals the round number, then the latest start: a row labelled S and
    # a row relabelled to S compete on start alone, the later one is the replay after a restore
    # and play continues after it (a genuine row only wins a tie). Two rows of different rounds on one start
    # tick keep the one that has an end tick (a bronze empty row has end_tick 0 and is no
    # instance of its own), then the lower round number.
    # end_tick 0 is unknown, not a tick.
    con.execute(
        f"""
CREATE TEMP TABLE _ri_decided AS
SELECT match_id, map_partition, start_tick AS round_start_tick, eff_round AS round_num, end_tick
FROM (
    SELECT * FROM _ri_rows
    WHERE NOT {empty_row}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, eff_round
        ORDER BY {score_term} DESC, start_tick DESC, end_tick DESC NULLS LAST, relabelled ASC
    ) = 1
) AS per_round
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY match_id, map_partition, round_start_tick
    ORDER BY (end_tick IS NOT NULL) DESC, round_num ASC
) = 1
"""
    )

    label_selects: List[str] = []
    for entity in ("event_index", "freeze_events", "kill_events"):
        path = bronze_paths[entity]
        source_cols = cols.get(entity)
        if not source_cols:
            continue
        select = _source_select(
            entity, path, source_cols, date_where, "match_id, map_partition, round_num, round_start_tick",
            relation_for,
        )
        if select is not None:
            label_selects.append(select)
    if label_selects:
        union_sql = "\nUNION ALL\n".join(label_selects)
        con.execute(
            f"""
CREATE TEMP TABLE _ri_labels AS
SELECT match_id, map_partition, round_start_tick, round_num, COUNT(*) AS n
FROM ({union_sql}) AS u
WHERE round_start_tick IS NOT NULL AND round_num IS NOT NULL
GROUP BY ALL
"""
        )
    else:
        con.execute(
            "CREATE TEMP TABLE _ri_labels AS SELECT match_id, map_partition, round_start_tick, "
            "round_num, CAST(0 AS BIGINT) AS n FROM _ri_decided WHERE FALSE"
        )

    # A map without a decided round 1 (its round-1 row was empty or was a later round) has
    # its round 1 at the latest instance that its events label 1 and that starts before the
    # decided round 2: like the decided instance of any round, the latest start
    # is the live one and the earlier ones are restarts, which are pre-live. A start tick that
    # is already another round's instance (a second demo part restarts at the same tick)
    # leaves round 1 without an instance: it is reconstructed by round numbering.
    con.execute(
        """
INSERT INTO _ri_decided
SELECT l.match_id, l.map_partition, MAX(l.round_start_tick), 1, CAST(NULL AS BIGINT)
FROM _ri_labels AS l
JOIN _ri_decided AS r2
    ON l.match_id = r2.match_id AND l.map_partition = r2.map_partition AND r2.round_num = 2
WHERE l.round_num = 1
  AND l.round_start_tick < r2.round_start_tick
  AND NOT EXISTS (SELECT 1 FROM _ri_decided AS d
                  WHERE d.match_id = l.match_id AND d.map_partition = l.map_partition
                    AND d.round_num = 1)
  AND NOT EXISTS (SELECT 1 FROM _ri_decided AS d
                  WHERE d.match_id = l.match_id AND d.map_partition = l.map_partition
                    AND d.round_start_tick = l.round_start_tick)
  AND NOT EXISTS (SELECT 1 FROM _ri_relabelled AS x
                  WHERE x.match_id = l.match_id AND x.map_partition = l.map_partition
                    AND x.round_start_tick = l.round_start_tick)
GROUP BY l.match_id, l.map_partition
"""
    )

    kill_cols = cols.get("kill_events")
    kill_select = (
        _source_select(
            "kill_events", bronze_paths["kill_events"], kill_cols, date_where,
            "match_id, map_partition, round_start_tick, tick, killer_steam_id, victim_steam_id, "
            "killer_name, victim_name, weapon_type",
            relation_for,
        )
        if kill_cols
        else None
    )
    if kill_select is not None:
        # Same predicate as the restore-burst rule: World self-kills (id equality or
        # name equality, as bronze self-kill rows often have unstable steam ids) of five or
        # more distinct (killer, victim) pairs at one tick.
        con.execute(
            f"""
CREATE TEMP TABLE _ri_cuts AS
SELECT match_id, map_partition, round_start_tick, MAX(tick) AS restore_cut_tick
FROM (
    SELECT match_id, map_partition, round_start_tick, tick
    FROM ({kill_select}) AS k
    WHERE weapon_type = {WORLD_SELF_KILL_WEAPON_TYPE}
      AND (killer_steam_id = victim_steam_id OR killer_name = victim_name)
      AND round_start_tick IS NOT NULL AND tick IS NOT NULL
    GROUP BY match_id, map_partition, round_start_tick, tick
    HAVING COUNT(DISTINCT (killer_steam_id, victim_steam_id)) >= {RESTORE_BURST_MIN_SELF_KILLS}
) AS bursts
GROUP BY match_id, map_partition, round_start_tick
"""
        )
    else:
        con.execute(
            "CREATE TEMP TABLE _ri_cuts AS SELECT match_id, map_partition, round_start_tick, "
            "CAST(NULL AS BIGINT) AS restore_cut_tick FROM _ri_decided WHERE FALSE"
        )

    con.execute(
        """
CREATE TEMP TABLE _ri_base AS
WITH keys AS (
    SELECT match_id, map_partition, round_start_tick FROM _ri_decided
    UNION
    SELECT match_id, map_partition, round_start_tick FROM _ri_labels
    UNION
    SELECT match_id, map_partition, round_start_tick FROM _ri_relabelled
    UNION
    SELECT match_id, map_partition, round_start_tick FROM _ri_empty_rows
),
label_mode AS (
    SELECT match_id, map_partition, round_start_tick, round_num
    FROM _ri_labels
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, round_start_tick
        ORDER BY n DESC, round_num ASC
    ) = 1
)
SELECT
    k.match_id, k.map_partition, k.round_start_tick,
    COALESCE(d.round_num, rl.round_num, m.round_num, e.round_num) AS round_num,
    d.round_start_tick IS NOT NULL AS is_decided,
    d.end_tick AS end_tick,
    c.restore_cut_tick AS restore_cut_tick
FROM keys AS k
LEFT JOIN _ri_decided AS d
    ON k.match_id = d.match_id AND k.map_partition = d.map_partition
   AND k.round_start_tick = d.round_start_tick
LEFT JOIN _ri_relabelled AS rl
    ON k.match_id = rl.match_id AND k.map_partition = rl.map_partition
   AND k.round_start_tick = rl.round_start_tick
LEFT JOIN _ri_empty_rows AS e
    ON k.match_id = e.match_id AND k.map_partition = e.map_partition
   AND k.round_start_tick = e.round_start_tick
LEFT JOIN label_mode AS m
    ON k.match_id = m.match_id AND k.map_partition = m.map_partition
   AND k.round_start_tick = m.round_start_tick
LEFT JOIN _ri_cuts AS c
    ON k.match_id = c.match_id AND k.map_partition = c.map_partition
   AND k.round_start_tick = c.round_start_tick
"""
    )

    con.execute(
        f"""
CREATE TEMP TABLE {MAPS_TABLE} AS
WITH live AS (
    SELECT match_id, map_partition, MIN(round_start_tick) AS live_start_tick
    FROM _ri_base
    WHERE is_decided AND round_num = 1
    GROUP BY match_id, map_partition
),
steps AS (
    SELECT
        match_id, map_partition,
        round_start_tick < LAG(round_start_tick) OVER (
            PARTITION BY match_id, map_partition ORDER BY round_num
        ) AS stepped_back
    FROM _ri_base
    WHERE is_decided AND round_num >= 1
),
resets AS (
    SELECT match_id, map_partition, COALESCE(BOOL_OR(stepped_back), FALSE) AS tick_base_reset
    FROM steps
    GROUP BY match_id, map_partition
)
SELECT
    maps.match_id, maps.map_partition,
    live.live_start_tick AS live_start_tick,
    COALESCE(resets.tick_base_reset, FALSE) AS tick_base_reset
FROM (SELECT DISTINCT match_id, map_partition FROM _ri_base) AS maps
LEFT JOIN live USING (match_id, map_partition)
LEFT JOIN resets USING (match_id, map_partition)
"""
    )

    con.execute(
        f"""
CREATE TEMP TABLE {INSTANCES_TABLE} AS
WITH classified AS (
    SELECT
        b.*,
        (b.round_num <= 0
         OR (b.round_num = 1 AND m.live_start_tick IS NOT NULL
             AND b.round_start_tick < m.live_start_tick)
         OR {_BELOW_LIVE_START.format(rst="b.round_start_tick", maps="m")}) AS is_pre_live
    FROM _ri_base AS b
    LEFT JOIN {MAPS_TABLE} AS m
        ON b.match_id = m.match_id AND b.map_partition = m.map_partition
)
SELECT
    match_id, map_partition, round_start_tick, round_num, is_decided, is_pre_live,
    (NOT is_decided AND NOT is_pre_live) AS is_aborted,
    CAST(ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, round_num, is_pre_live
        ORDER BY round_start_tick
    ) AS SMALLINT) AS ordinal,
    end_tick, restore_cut_tick
FROM classified
"""
    )
    for temp in ("_ri_decided", "_ri_labels", "_ri_cuts", "_ri_base", "_ri_rows", "_ri_relabelled", "_ri_empty_rows", "_ri_round_one"):
        con.execute(f"DROP TABLE IF EXISTS {temp}")
    con.execute(f"CREATE TEMP TABLE {_SIGNATURE_TABLE} AS SELECT '{_quote(signature)}' AS signature")
    return RegistryStatus(True)


def ensure_event_index_map(
    con: duckdb.DuckDBPyConnection,
    *,
    event_index_path: str,
    date_where: str,
    signature: str,
    relation_for: RelationFor = _no_relation,
) -> RegistryStatus:
    """``(match_id, map_partition, event_id) -> (round_start_tick, tick)`` from bronze event_index."""
    if _relation_exists(con, EVENT_INDEX_TABLE):
        existing = con.execute(
            f"SELECT signature FROM {_SIGNATURE_TABLE}"
        ).fetchone() if _relation_exists(con, _SIGNATURE_TABLE) else None
        if existing and existing[0] == signature:
            return RegistryStatus(True)
    cols = _source_columns(con, event_index_path, relation_for)
    needed = {"match_id", "map_partition", "event_id", "round_start_tick", "tick"}
    if not cols or not needed <= cols:
        return RegistryStatus(False, "bronze_event_index_unavailable")
    clauses: List[str] = []
    if "round_start_count" in cols:
        clauses.append("COALESCE(round_start_count, 1) > 0")
    if date_where:
        clauses.append(date_where)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    con.execute(f"DROP TABLE IF EXISTS {EVENT_INDEX_TABLE}")
    con.execute(
        f"""
CREATE TEMP TABLE {EVENT_INDEX_TABLE} AS
SELECT match_id, map_partition, event_id,
       MIN(round_start_tick) AS round_start_tick, MIN(tick) AS tick
FROM {_normalized_scan(event_index_path, relation_for)}
{where}
GROUP BY match_id, map_partition, event_id
"""
    )
    return RegistryStatus(True)



# ---------------------------------------------------------------------------
# Row placement SQL
# ---------------------------------------------------------------------------

_VOIDED_PREDICATE = (
    "_ri_tick_valid AND _ri_cut_tick IS NOT NULL AND _ri_row_tick IS NOT NULL "
    "AND _ri_row_tick <= _ri_cut_tick"
)
# Start rows kept through the voiding: ``{start_row}`` is the entity's start-row test.
_RESTORED_START_PREDICATE = (
    "_ri_tick_valid AND _ri_decided AND NOT _ri_pre_live AND {start_row} "
    "AND _ri_cut_tick IS NOT NULL AND _ri_row_tick IS NOT NULL AND _ri_row_tick <= _ri_cut_tick "
    "AND (_ri_row_tick = _ri_pk OR _ri_row_tick = _ri_cut_tick) "
    "AND NOT (_ri_end_tick IS NOT NULL AND _ri_row_tick > _ri_end_tick)"
)
_POST_ROUND_PREDICATE = (
    "_ri_tick_valid AND _ri_decided AND _ri_end_tick IS NOT NULL AND _ri_row_tick IS NOT NULL "
    "AND _ri_row_tick > _ri_end_tick"
)

_TYPE_NAMES = {
    "bigint": "BIGINT",
    "integer": "INTEGER",
    "smallint": "SMALLINT",
    "tinyint": "TINYINT",
    "hugeint": "HUGEINT",
}


def _sql_type(normalized_type: str) -> str:
    return _TYPE_NAMES.get(normalized_type, "BIGINT")


def _placement_ctes(
    placement: str,
    relation: str,
    columns: Dict[str, str],
) -> Tuple[List[str], str, str]:
    """CTEs that add ``_ri_pk`` (instance key), ``_ri_map_known``, ``_ri_tick_valid``, ``_ri_row_tick``.

    Returns ``(ctes, placed_relation, reason)``; ``reason`` is non-empty when the placement
    cannot be applied to this relation (a needed column is missing).
    """
    has = columns.__contains__
    if placement == "key":
        if not has("round_start_tick") or not has("round_num"):
            return [], relation, "missing_round_start_tick"
        tick_expr = "src.tick" if has("tick") else "CAST(NULL AS BIGINT)"
        return (
            [
                f"""_ri_placed AS (
    SELECT src.*, src.round_start_tick AS _ri_pk, TRUE AS _ri_map_known, TRUE AS _ri_tick_valid,
           {tick_expr} AS _ri_row_tick
    FROM {relation} AS src
)"""
            ],
            "_ri_placed",
            "",
        )
    if placement == "round_events":
        if not has("start_tick"):
            return [], relation, "missing_start_tick"
        return (
            [
                f"""_ri_placed AS (
    SELECT src.*, src.start_tick AS _ri_pk, TRUE AS _ri_map_known, TRUE AS _ri_tick_valid,
           CAST(NULL AS BIGINT) AS _ri_row_tick
    FROM {relation} AS src
)"""
            ],
            "_ri_placed",
            "",
        )
    if placement == "event_index":
        if not has("event_id") or not has("round_num"):
            return [], relation, "missing_event_id"
        tick_expr = "COALESCE(src.tick, ei.tick)" if has("tick") else "ei.tick"
        return (
            [
                f"""_ri_placed AS (
    SELECT src.*, ei.round_start_tick AS _ri_pk,
           (ei.round_start_tick IS NOT NULL) AS _ri_map_known, TRUE AS _ri_tick_valid,
           {tick_expr} AS _ri_row_tick
    FROM {relation} AS src
    LEFT JOIN {EVENT_INDEX_TABLE} AS ei
        ON src.match_id = ei.match_id AND src.map_partition = ei.map_partition
       AND src.event_id = ei.event_id
)"""
            ],
            "_ri_placed",
            "",
        )
    if placement == "tick":
        if not has("tick") or not has("round_num"):
            return [], relation, "missing_tick"
        return (
            [
                f"""_ri_asof AS (
    SELECT src.*, a.round_start_tick AS _ri_asof_pk
    FROM {relation} AS src
    ASOF LEFT JOIN {INSTANCES_TABLE} AS a
        ON src.match_id = a.match_id AND src.map_partition = a.map_partition
       AND src.tick > a.round_start_tick
)""",
                f"""_ri_placed AS (
    SELECT p.* EXCLUDE (_ri_asof_pk),
           CASE WHEN COALESCE(m.tick_base_reset, FALSE) THEN d.round_start_tick
                ELSE p._ri_asof_pk END AS _ri_pk,
           (m.match_id IS NOT NULL) AS _ri_map_known,
           NOT COALESCE(m.tick_base_reset, FALSE) AS _ri_tick_valid,
           p.tick AS _ri_row_tick
    FROM _ri_asof AS p
    LEFT JOIN {MAPS_TABLE} AS m
        ON p.match_id = m.match_id AND p.map_partition = m.map_partition
    LEFT JOIN {INSTANCES_TABLE} AS d
        ON p.match_id = d.match_id AND p.map_partition = d.map_partition
       AND p.round_num = d.round_num AND d.is_decided
)""",
            ],
            "_ri_placed",
            "",
        )
    raise ValueError(f"unknown round-instance placement {placement!r}")


def output_columns(entity_name: str, columns: Dict[str, str]) -> List[str]:
    """Names of the columns the filter adds (``round_num`` is relabelled in place)."""
    if entity_name == "round_events":
        return list(ROUND_EVENTS_COLUMNS)
    added = [] if "round_start_tick" in columns else ["round_start_tick"]
    restored = [RESTORED_START_COLUMN]
    return added + list(ROW_COLUMNS) + restored


def _start_row_predicate(columns: Dict[str, str]) -> str:
    """SQL that is true for a start-of-round row of the source relation (FALSE when unknown).

    ``round_start`` and ``freeze_time_start`` rows are told by ``event_type``; the freeze table
    has no event type, its start is the change into freeze time (the parser's own definition).
    """
    if "event_type" in columns:
        names = ", ".join(f"'{name}'" for name in _START_EVENT_TYPES)
        return f"COALESCE(event_type IN ({names}), FALSE)"
    if {"old_is_freezetime", "new_is_freezetime"} <= set(columns):
        return "COALESCE(new_is_freezetime AND NOT old_is_freezetime, FALSE)"
    return "FALSE"


def build_unavailable_cte(entity_name: str, relation: str, columns: Dict[str, str]) -> str:
    """No registry: keep the pre-instance behaviour (``round_num > 0``) and add neutral columns."""
    parts: List[str] = []
    where = ""
    if entity_name == "round_events":
        parts = ["CAST(1 AS SMALLINT) AS round_instance_ordinal", "FALSE AS is_aborted_instance"]
    else:
        if "round_start_tick" not in columns:
            parts.append("CAST(NULL AS BIGINT) AS round_start_tick")
        parts += [
            "CAST(1 AS SMALLINT) AS round_instance_ordinal",
            "FALSE AS is_aborted_instance",
            "FALSE AS is_post_round",
        ]
        parts.append(f"FALSE AS {RESTORED_START_COLUMN}")
        if "round_num" in columns:
            where = "\n    WHERE round_num > 0"
    return f"""_round_instance AS (
    SELECT src.*, {", ".join(parts)}
    FROM {relation} AS src{where}
)"""


def build_filter_ctes(
    entity_name: str,
    relation: str,
    columns: Dict[str, str],
) -> Tuple[List[str], str, str, str]:
    """CTEs that classify and filter the rows of *relation* against the registry.

    Returns ``(ctes, output_relation, classified_relation, reason)``. When ``reason`` is
    non-empty the placement is impossible for this relation and ``ctes`` holds the
    neutral fallback instead (``classified_relation`` is empty then).
    """
    placement = placement_for(entity_name)
    if placement is None:
        raise ValueError(f"entity {entity_name!r} has no round-instance placement")
    placed_ctes, placed, reason = _placement_ctes(placement, relation, columns)
    if reason:
        return [build_unavailable_cte(entity_name, relation, columns)], "_round_instance", "", reason

    classified = f"""_ri_classified AS (
    SELECT
        p.*,
        i.round_start_tick IS NOT NULL AS _ri_matched,
        i.round_num AS _ri_round_num,
        -- an unplaced row (no instance for its start tick) below the live start is pre-live too
        (COALESCE(i.is_pre_live, FALSE)
         OR (i.round_start_tick IS NULL
             AND COALESCE({_BELOW_LIVE_START.format(rst="p._ri_pk", maps="mp")}, FALSE))) AS _ri_pre_live,
        COALESCE(i.is_aborted, FALSE) AS _ri_aborted,
        COALESCE(i.ordinal, CAST(1 AS SMALLINT)) AS _ri_ordinal,
        i.end_tick AS _ri_end_tick,
        i.restore_cut_tick AS _ri_cut_tick,
        COALESCE(i.is_decided, FALSE) AS _ri_decided
    FROM {placed} AS p
    LEFT JOIN {INSTANCES_TABLE} AS i
        ON p.match_id = i.match_id AND p.map_partition = i.map_partition
       AND p._ri_pk = i.round_start_tick
    LEFT JOIN {MAPS_TABLE} AS mp
        ON p.match_id = mp.match_id AND p.map_partition = mp.map_partition
)"""
    # A start row of a decided, live instance that the restore voiding would remove: the row at
    # the instance's own start tick, or the freeze start emitted at the restore tick. Rows
    # between the two stay voided; undecided (aborted) and post-round instances never qualify.
    keep_start = (
        _RESTORED_START_PREDICATE.format(start_row=_start_row_predicate(columns))
        if entity_name in RESTORED_START_ENTITIES
        else "FALSE"
    )
    flagged = f"""_ri_flagged AS (
    SELECT c.*, ({keep_start}) AS _ri_restored
    FROM _ri_classified AS c
)"""
    drop_internal = ", ".join(_CLASSIFIER_COLUMNS)
    if entity_name == "round_events":
        select_list = (
            ", CAST(_ri_ordinal AS SMALLINT) AS round_instance_ordinal"
            ", FALSE AS is_aborted_instance"
        )
        replace_clause = ""
        where_sql = ""
        if {"round_num", "start_tick", "ct_score", "t_score"} <= set(columns):
            # A row labelled 1 that is a later round (see ``corrected_round_num_sql``)
            # takes that round and is kept only when it is the decided instance of it; a copy
            # that lost to a later row of that round is an abandoned attempt, not a round row.
            corrected = corrected_round_num_sql("round_num", "ct_score", "t_score", "start_tick")
            round_type = _sql_type(columns.get("round_num", "bigint"))
            replace_clause = f" REPLACE (CAST({corrected} AS {round_type}) AS round_num)"
            where_sql = f"""
    WHERE NOT (round_num = 1 AND {corrected} <> 1
               AND NOT (_ri_matched AND _ri_decided AND _ri_round_num = {corrected}))"""
    else:
        extras: List[str] = []
        if "round_start_tick" not in columns:
            extras.append("_ri_pk AS round_start_tick")
        extras += [
            "CAST(_ri_ordinal AS SMALLINT) AS round_instance_ordinal",
            "_ri_aborted AS is_aborted_instance",
            f"({_POST_ROUND_PREDICATE}) AS is_post_round",
        ]
        extras.append(f"_ri_restored AS {RESTORED_START_COLUMN}")
        select_list = ", " + ", ".join(extras)
        round_type = _sql_type(columns.get("round_num", "bigint"))
        replace_clause = (
            f" REPLACE (CAST(COALESCE(_ri_round_num, round_num) AS {round_type}) AS round_num)"
        )
        # Dropped: rows of a pre-live instance; rows at or before the last restore burst of
        # their instance; rows the registry could not place that carry a non-positive round
        # label (the former valid_round filter). For tick placement a row that precedes every
        # instance of a map the registry knows is warm-up and is dropped as well.
        unplaced_kept = "round_num > 0"
        if placement == "tick":
            unplaced_kept = "(NOT _ri_map_known AND round_num > 0)"
        where_sql = f"""
    WHERE NOT _ri_pre_live
      AND (NOT ({_VOIDED_PREDICATE}) OR _ri_restored)
      AND (_ri_matched OR {unplaced_kept})"""
    final = f"""_round_instance AS (
    SELECT * EXCLUDE ({drop_internal}){replace_clause}{select_list}
    FROM _ri_flagged{where_sql}
)"""
    return placed_ctes + [classified, flagged, final], "_round_instance", "_ri_flagged", ""


def statistics_sql(ctes: Sequence[str], classified_relation: str) -> str:
    return f"""
WITH
{",\n".join(ctes)}
SELECT
    COUNT(*) AS rows_checked,
    COALESCE(SUM(CASE WHEN _ri_pre_live THEN 1 ELSE 0 END), 0) AS removed_pre_live,
    COALESCE(SUM(CASE WHEN NOT _ri_pre_live AND ({_VOIDED_PREDICATE}) AND NOT _ri_restored
                      THEN 1 ELSE 0 END), 0) AS removed_voided,
    COALESCE(SUM(CASE WHEN _ri_restored THEN 1 ELSE 0 END), 0) AS restored_start_rows,
    COALESCE(SUM(CASE WHEN NOT _ri_matched THEN 1 ELSE 0 END), 0) AS unplaced_rows,
    COALESCE(SUM(CASE WHEN _ri_matched AND NOT _ri_pre_live AND _ri_round_num <> round_num
                      THEN 1 ELSE 0 END), 0) AS relabelled_rows,
    COALESCE(SUM(CASE WHEN _ri_aborted THEN 1 ELSE 0 END), 0) AS aborted_rows,
    COALESCE(SUM(CASE WHEN {_POST_ROUND_PREDICATE} THEN 1 ELSE 0 END), 0) AS post_round_rows
FROM {classified_relation}
"""


STATISTIC_KEYS = (
    "rows_checked",
    "removed_pre_live",
    "removed_voided",
    "restored_start_rows",
    "unplaced_rows",
    "relabelled_rows",
    "aborted_rows",
    "post_round_rows",
)

# Public name of the voiding predicate over the classifier columns (read by boundary_row_guard).
VOIDED_PREDICATE_SQL = _VOIDED_PREDICATE
