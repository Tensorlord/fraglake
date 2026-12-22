"""
rejected_maps_dq.py — Silver-layer single source of truth for the rejected-maps table:
blank-clan-identity quarantine, the map-partition range check (1..5), the no-usable-round check
(a map whose round rows are all empty placeholders, or that has event rows but no round row at all)
the manually rejected maps (``foreign_demo``: a demo that is not the match it is filed under,
``mislabelled_map_name``: a map a person found under a wrong name or map number, or
``mislabelled_player_side``: a map whose bronze labels a player with the opposing side for part of it), the
maps whose bronze holds two recordings under one map key (``overlapping_recordings``), the maps whose
bronze holds round rows but no team or player state rows (``no_state_tables``), the maps whose demo is
also filed under another map key that keeps it (``duplicate_recording``, chosen by ``duplicate_recordings``) and
the maps whose map name the kill layout rejects (``mislabelled_map_name``, judged by ``map_layout``; a map rejected
as ``duplicate_recording`` carries that reason only).
The maps of a match held for a player without identity (``unresolved_player``, judged by ``match_deferral``)
are added to the table by the run that writes it; the detection SQL here does not select them. That reason marks
the match and removes none of its rows.

This module is the authoritative home of the blank-clan-identity detection logic
within the silver pipeline.  It is a byte-faithful port of
``gold_pipeline/rejected_maps.py :: CLAN_IDENTITY_SOURCE_COLUMNS`` and
``build_dq_rejected_maps_select_sql``.

The canonical column-set lives in ``CLAN_IDENTITY_SOURCE_COLUMNS`` (15 entries).
Any change to the canonical definition in the gold repo MUST be mirrored here,
and the companion test ``test_dq_rejected_maps.py::test_column_set_covers_canonical``
will catch any drift by asserting exact (table, column) pair coverage.

Output schema (silver.dq_rejected_maps, Delta, partitioned by match_date):
    match_id         BIGINT
    map_partition    BIGINT
    match_date       DATE
    rejection_reason VARCHAR   — 'blank_clan_identity', 'partition_out_of_range', 'no_usable_round',
                                 'foreign_demo', 'overlapping_recordings', 'no_state_tables',
                                 'duplicate_recording', 'mislabelled_map_name', 'mislabelled_player_side'
                                 or 'unresolved_player'

Source tables are the SILVER Delta outputs, NOT bronze.  Several eligibility
predicates here reference columns that are DERIVED during the silver transform
and do not exist in bronze (kill_events.is_suicide / is_team_kill,
damage_events.is_world_damage / is_self_damage / is_team_damage).  Reading bronze
would lose those filters and diverge from the canonical definition; the producer
(DuckDBRejectedMapsPipeline) therefore registers the silver Delta paths.

Usage (inside DuckDBRejectedMapsPipeline):
    sql = build_dq_rejected_maps_select_sql(
        source_views={
            "round_events": "_dq_rejmaps_src_round_events",   # silver Delta view
            "kill_events": "_dq_rejmaps_src_kill_events",      # silver Delta view
            ...
        },
        run_predicate="match_date >= '2026-01-01' AND match_date <= '2026-06-30'",
    )
    arrow_table = con.execute(sql).arrow()
    write_deltalake(path, arrow_table, mode="overwrite", partition_by=["match_date"], ...)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# Rejection reasons and the valid map-partition range
# ---------------------------------------------------------------------------

BLANK_CLAN_IDENTITY_REASON = "blank_clan_identity"
PARTITION_OUT_OF_RANGE_REASON = "partition_out_of_range"
NO_USABLE_ROUND_REASON = "no_usable_round"
FOREIGN_DEMO_REASON = "foreign_demo"
OVERLAPPING_RECORDINGS_REASON = "overlapping_recordings"
NO_STATE_TABLES_REASON = "no_state_tables"
DUPLICATE_RECORDING_REASON = "duplicate_recording"
MISLABELLED_MAP_NAME_REASON = "mislabelled_map_name"
MISLABELLED_PLAYER_SIDE_REASON = "mislabelled_player_side"
# Given to every map of a deferred match (``match_deferral``), beside any other reason of the map.
UNRESOLVED_PLAYER_REASON = "unresolved_player"

# A match has at most five maps (best-of-5); silver numbers them 1..5 after
# partition normalisation (raw 0 -> 1).  Anything else is a merged or mislabelled demo.
MIN_MAP_PARTITION = 1
MAX_MAP_PARTITION = 5


# ---------------------------------------------------------------------------
# Manually rejected maps (config ``data_quality.manually_rejected_maps``)
# ---------------------------------------------------------------------------

_MANUAL_ENTRY_KEYS = frozenset({"match_id", "map_partition", "match_date", "rejection_reason", "reason"})

# The verdicts a person may give a listed map: ``foreign_demo`` (the archived demo is not the match it is
# filed under; purged), ``mislabelled_map_name`` (a real game of the match under a wrong map name or map
# number; rows kept, gold excludes the map, the same verdict the kill-layout rule gives) or
# ``mislabelled_player_side`` (the right game, but bronze labels a player with the opposing side for part of the
# map, so per-team and side-attributed rows are wrong; rows kept, gold excludes the map; manual list only).
MANUAL_REJECTION_REASONS = (FOREIGN_DEMO_REASON, MISLABELLED_MAP_NAME_REASON, MISLABELLED_PLAYER_SIDE_REASON)


@dataclass(frozen=True)
class ManualRejection:
    """One map a person has rejected after checking it: the verdict ``rejection_reason`` and its evidence.

    ``reason`` documents the evidence; the rejected-maps table carries only the verdict.
    """

    match_id: int
    map_partition: int
    match_date: str  # YYYY-MM-DD
    rejection_reason: str  # one of MANUAL_REJECTION_REASONS
    reason: str


def _is_integer(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    try:
        int(value)
    except (TypeError, ValueError):
        return False
    return True


def parse_manually_rejected_maps(raw_entries: Optional[Sequence[Any]]) -> Tuple[ManualRejection, ...]:
    """Validate the configured list; a malformed entry raises ``ValueError`` (a bad list must not run silently)."""
    if raw_entries is None:
        return ()
    if not isinstance(raw_entries, (list, tuple)):
        raise ValueError("manually_rejected_maps must be a list")
    entries = []
    seen = set()
    for index, entry in enumerate(raw_entries):
        if not isinstance(entry, Mapping):
            raise ValueError(
                f"manually_rejected_maps entries must be mappings; entry {index} is {type(entry).__name__}"
            )
        unknown = sorted(set(entry) - _MANUAL_ENTRY_KEYS)
        if unknown:
            raise ValueError(f"manually_rejected_maps entry {index} has unknown keys {unknown}")
        missing = sorted(_MANUAL_ENTRY_KEYS - set(entry))
        if missing:
            raise ValueError(f"manually_rejected_maps entry {index} requires {missing}")
        if not (_is_integer(entry["match_id"]) and _is_integer(entry["map_partition"])):
            raise ValueError(f"manually_rejected_maps entry {index}: match_id and map_partition must be integers")
        try:
            match_date = date.fromisoformat(str(entry["match_date"])).isoformat()
        except ValueError as exc:
            raise ValueError(
                f"manually_rejected_maps entry {index}: match_date must be YYYY-MM-DD; got {entry['match_date']!r}"
            ) from exc
        if entry["rejection_reason"] not in MANUAL_REJECTION_REASONS:
            raise ValueError(
                f"manually_rejected_maps entry {index}: rejection_reason must be one of "
                f"{list(MANUAL_REJECTION_REASONS)}; got {entry['rejection_reason']!r}"
            )
        reason = str(entry["reason"] or "").strip()
        if not reason:
            raise ValueError(f"manually_rejected_maps entry {index} requires a non-empty reason")
        key = (int(entry["match_id"]), int(entry["map_partition"]), match_date)
        if key in seen:
            raise ValueError(f"duplicate manually_rejected_maps entry {key}")
        seen.add(key)
        entries.append(ManualRejection(*key, entry["rejection_reason"], reason))
    return tuple(entries)


# ---------------------------------------------------------------------------
# Canonical definition — ported byte-faithfully from gold_pipeline/rejected_maps.py
# CLAN_IDENTITY_SOURCE_COLUMNS (15 entries at the time of porting)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ClanIdentitySourceColumn:
    """One (table, column) entry in the blank-clan-identity detection set."""

    table_name: str
    column_name: str
    required_when_sql: Optional[str] = None
    required_columns: Tuple[str, ...] = ()

    @property
    def columns_required_for_detection(self) -> Tuple[str, ...]:
        return (self.column_name, *self.required_columns)


CLAN_IDENTITY_SOURCE_COLUMNS: Tuple[ClanIdentitySourceColumn, ...] = (
    # round_events — 3 legs
    ClanIdentitySourceColumn(
        "round_events",
        "ct_clan_name",
        required_when_sql=(
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        ),
        required_columns=("winner_team_id", "round_end_reason_name"),
    ),
    ClanIdentitySourceColumn(
        "round_events",
        "t_clan_name",
        required_when_sql=(
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        ),
        required_columns=("winner_team_id", "round_end_reason_name"),
    ),
    ClanIdentitySourceColumn(
        "round_events",
        "winner_clan_name",
        required_when_sql=(
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        ),
        required_columns=("winner_team_id", "round_end_reason_name"),
    ),
    # kill_events — 2 legs
    ClanIdentitySourceColumn(
        "kill_events",
        "killer_clan_name",
        required_when_sql=(
            "killer_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND killer_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND killer_steam_id <> victim_steam_id "
            "AND killer_team_id <> victim_team_id "
            "AND COALESCE(is_suicide, false) = false "
            "AND COALESCE(is_team_kill, false) = false "
            "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')"
        ),
        required_columns=(
            "killer_steam_id",
            "victim_steam_id",
            "killer_team_id",
            "victim_team_id",
            "is_suicide",
            "is_team_kill",
            "weapon",
        ),
    ),
    ClanIdentitySourceColumn(
        "kill_events",
        "victim_clan_name",
        required_when_sql=(
            "killer_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND killer_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND killer_steam_id <> victim_steam_id "
            "AND killer_team_id <> victim_team_id "
            "AND COALESCE(is_suicide, false) = false "
            "AND COALESCE(is_team_kill, false) = false "
            "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')"
        ),
        required_columns=(
            "killer_steam_id",
            "victim_steam_id",
            "killer_team_id",
            "victim_team_id",
            "is_suicide",
            "is_team_kill",
            "weapon",
        ),
    ),
    # damage_events — 2 legs
    ClanIdentitySourceColumn(
        "damage_events",
        "attacker_clan_name",
        required_when_sql=(
            "attacker_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND attacker_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND attacker_steam_id <> victim_steam_id "
            "AND attacker_team_id <> victim_team_id "
            "AND COALESCE(is_world_damage, false) = false "
            "AND COALESCE(is_self_damage, false) = false "
            "AND COALESCE(is_team_damage, false) = false"
        ),
        required_columns=(
            "attacker_steam_id",
            "victim_steam_id",
            "attacker_team_id",
            "victim_team_id",
            "is_world_damage",
            "is_self_damage",
            "is_team_damage",
        ),
    ),
    ClanIdentitySourceColumn(
        "damage_events",
        "victim_clan_name",
        required_when_sql=(
            "attacker_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND attacker_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND attacker_steam_id <> victim_steam_id "
            "AND attacker_team_id <> victim_team_id "
            "AND COALESCE(is_world_damage, false) = false "
            "AND COALESCE(is_self_damage, false) = false "
            "AND COALESCE(is_team_damage, false) = false"
        ),
        required_columns=(
            "attacker_steam_id",
            "victim_steam_id",
            "attacker_team_id",
            "victim_team_id",
            "is_world_damage",
            "is_self_damage",
            "is_team_damage",
        ),
    ),
    # flash_events — 2 legs
    ClanIdentitySourceColumn(
        "flash_events",
        "flasher_clan_name",
        required_when_sql="flasher_steam_id IS NOT NULL AND flasher_team_id IN (2, 3)",
        required_columns=("flasher_steam_id", "flasher_team_id"),
    ),
    ClanIdentitySourceColumn(
        "flash_events",
        "flashed_clan_name",
        required_when_sql="flashed_steam_id IS NOT NULL AND flashed_team_id IN (2, 3)",
        required_columns=("flashed_steam_id", "flashed_team_id"),
    ),
    # economy_events — 1 leg
    ClanIdentitySourceColumn(
        "economy_events",
        "player_clan_name",
        required_when_sql="player_steam_id IS NOT NULL AND player_team_id IN (2, 3)",
        required_columns=("player_steam_id", "player_team_id"),
    ),
    # grenade_events — 1 leg
    ClanIdentitySourceColumn(
        "grenade_events",
        "thrower_clan_name",
        required_when_sql="thrower_steam_id IS NOT NULL AND thrower_team_id IN (2, 3)",
        required_columns=("thrower_steam_id", "thrower_team_id"),
    ),
    # weapon_fire_events — 1 leg
    ClanIdentitySourceColumn(
        "weapon_fire_events",
        "shooter_clan_name",
        required_when_sql="shooter_steam_id IS NOT NULL AND shooter_team_id IN (2, 3)",
        required_columns=("shooter_steam_id", "shooter_team_id"),
    ),
    # bomb_plant_events — 1 leg
    ClanIdentitySourceColumn(
        "bomb_plant_events",
        "player_clan_name",
        required_when_sql=(
            "LOWER(COALESCE(event_type, '')) IN ('plant', 'plant_start') "
            "AND player_steam_id IS NOT NULL "
            "AND player_team_id IN (2, 3)"
        ),
        required_columns=("event_type", "player_steam_id", "player_team_id"),
    ),
    # bomb_defuses — 1 leg
    ClanIdentitySourceColumn(
        "bomb_defuses",
        "player_clan_name",
        required_when_sql=(
            "LOWER(COALESCE(event_type, '')) IN ('defuse', 'defuse_start') "
            "AND player_steam_id IS NOT NULL "
            "AND player_team_id IN (2, 3)"
        ),
        required_columns=("event_type", "player_steam_id", "player_team_id"),
    ),
    # bomb_pickup_drop_events — 1 leg
    ClanIdentitySourceColumn(
        "bomb_pickup_drop_events",
        "player_clan_name",
        required_when_sql=(
            "LOWER(COALESCE(event_type, '')) IN ('pickup', 'drop') "
            "AND player_steam_id IS NOT NULL "
            "AND player_team_id IN (2, 3)"
        ),
        required_columns=("event_type", "player_steam_id", "player_team_id"),
    ),
)

# Canonical count: 15 entries (3 round + 2 kill + 2 damage + 2 flash + 1 economy
# + 1 grenade + 1 weapon_fire + 1 bomb_plant + 1 bomb_defuses + 1 bomb_pickup_drop)
_EXPECTED_CANONICAL_COUNT = 15

assert len(CLAN_IDENTITY_SOURCE_COLUMNS) == _EXPECTED_CANONICAL_COUNT, (
    f"CLAN_IDENTITY_SOURCE_COLUMNS has {len(CLAN_IDENTITY_SOURCE_COLUMNS)} entries; "
    f"expected {_EXPECTED_CANONICAL_COUNT}.  Sync with gold_pipeline/rejected_maps.py."
)


# ---------------------------------------------------------------------------
# Unique source tables needed (for discovery / read ordering)
# ---------------------------------------------------------------------------

SOURCE_TABLE_NAMES: Tuple[str, ...] = tuple(
    dict.fromkeys(col.table_name for col in CLAN_IDENTITY_SOURCE_COLUMNS)
)
# = ('round_events', 'kill_events', 'damage_events', 'flash_events',
#    'economy_events', 'grenade_events', 'weapon_fire_events',
#    'bomb_plant_events', 'bomb_defuses', 'bomb_pickup_drop_events')


# Columns every source table must provide for the map-level checks (blank clan legs,
# partition range, no usable round).
DETECTION_KEY_COLUMNS: Tuple[str, ...] = ("match_id", "map_partition", "match_date")

# Extra columns of the no-usable-round check, read from round_events only.
_NO_USABLE_ROUND_COLUMNS: Tuple[str, ...] = ("winner_team_id", "round_end_reason_name")


# Inputs of the overlapping-recordings check. The rounds come from BRONZE ``round_events``
# (silver keeps one decided row per round, so the overlap of two recordings is gone after the dedup);
# ``tick_base_reset`` comes from the silver ``match_metadata`` of the same run.
RECORDING_OVERLAP_BRONZE_COLUMNS: Tuple[str, ...] = (
    "match_id", "map_partition", "match_date", "round_num", "start_tick", "end_tick",
)
RECORDING_OVERLAP_METADATA_COLUMNS: Tuple[str, ...] = (
    "match_id", "map_partition", "match_date", "tick_base_reset",
)


# Inputs of the no-state-tables check: the distinct map keys of BRONZE ``team_states`` and
# ``player_states`` of the run's window.
STATE_TABLE_KEY_COLUMNS: Tuple[str, ...] = ("match_id", "map_partition", "match_date")


def detection_columns(table_name: str) -> Tuple[str, ...]:
    """Columns of the silver source table ``table_name`` that the detection SQL reads.

    Keys first, then the columns of the table's blank-clan legs and, for round_events,
    of the no-usable-round check. Reading only these keeps a windowed copy of the table small.
    """
    columns = list(DETECTION_KEY_COLUMNS)
    if table_name == "round_events":
        columns.extend(_NO_USABLE_ROUND_COLUMNS)
    for entry in CLAN_IDENTITY_SOURCE_COLUMNS:
        if entry.table_name == table_name:
            columns.extend(entry.columns_required_for_detection)
    return tuple(dict.fromkeys(columns))


# ---------------------------------------------------------------------------
# SQL builder — ported from gold_pipeline/rejected_maps.py :: build_dq_rejected_maps_select_sql
# ---------------------------------------------------------------------------

def _sql_string_literal(value: str) -> str:
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


def _build_source_blank_rows_query(
    *,
    source_view: str,
    source_column: ClanIdentitySourceColumn,
    run_predicate: Optional[str],
) -> str:
    """Build one leg of the UNION ALL for a single (table, column) entry.

    Args:
        source_view:    DuckDB view/table name referencing this source table.
        source_column:  The ClanIdentitySourceColumn entry.
        run_predicate:  Optional WHERE predicate scoping by match_date window,
                        e.g. ``"match_date >= '2026-01-01' AND match_date <= '2026-06-30'"``.
                        If None or empty, no additional date filter is applied.
    """
    value_expression = f"CAST({source_column.column_name} AS VARCHAR)"
    blank_predicate = (
        f"{source_column.column_name} IS NULL "
        f"OR TRIM({value_expression}) = ''"
    )

    # Build ordered list of predicate fragments; the first one gets WHERE,
    # the rest get AND — ensuring valid SQL regardless of which filters are active.
    predicate_parts = []
    if run_predicate:
        predicate_parts.append(f"({run_predicate})")
    if source_column.required_when_sql:
        predicate_parts.append(f"({source_column.required_when_sql})")
    predicate_parts.append(f"({blank_predicate})")

    where_clause_lines = []
    for i, part in enumerate(predicate_parts):
        keyword = "WHERE" if i == 0 else "  AND"
        where_clause_lines.append(f"  {keyword} {part}")
    where_clause = "\n".join(where_clause_lines)

    return f"""
  SELECT
    match_id,
    map_partition,
    MIN(match_date) AS match_date,
    {_sql_string_literal(source_column.table_name)} AS source_table,
    {_sql_string_literal(source_column.column_name)} AS source_column,
    COUNT(*) AS blank_row_count
  FROM {source_view}
{where_clause}
  GROUP BY match_id, map_partition
  HAVING COUNT(*) > 0
""".rstrip()


def _build_partition_range_rows_query(
    source_view: str,
    run_predicate: Optional[str],
) -> str:
    """One leg of the partition-range check: maps of this view outside 1..5."""
    predicate_parts = []
    if run_predicate:
        predicate_parts.append(f"({run_predicate})")
    predicate_parts.append("match_id IS NOT NULL")
    predicate_parts.append(
        f"(map_partition < {MIN_MAP_PARTITION} OR map_partition > {MAX_MAP_PARTITION})"
    )
    where_clause = "\n  AND ".join(predicate_parts)
    return f"""
  SELECT
    match_id,
    map_partition,
    MIN(match_date) AS match_date
  FROM {source_view}
  WHERE {where_clause}
  GROUP BY match_id, map_partition""".rstrip()


def _build_no_usable_round_query(round_events_view: str, run_predicate: Optional[str]) -> str:
    """Maps of round_events whose every round row is an empty placeholder.

    An empty placeholder has no winner and the round-end reason ``StillInProgress`` (the shape the
    round numbering leaves for a map without a decided round, ``map_incomplete_reason = 'no_usable_round'``).
    A map with at least one decided round is not rejected for this reason.
    """
    where = f"WHERE ({run_predicate}) AND match_id IS NOT NULL" if run_predicate else "WHERE match_id IS NOT NULL"
    return f"""
  SELECT
    match_id,
    map_partition,
    MIN(match_date) AS match_date
  FROM {round_events_view}
  {where}
  GROUP BY match_id, map_partition
  HAVING bool_and(
    COALESCE(winner_team_id, 0) NOT IN (2, 3)
    AND round_end_reason_name = 'StillInProgress'
  )""".rstrip()


def _build_map_without_round_rows_query(
    round_events_view: str,
    event_views: Tuple[str, ...],
    run_predicate: Optional[str],
) -> str:
    """Maps with event rows in a source table other than round_events but no round_events row at all.

    Bronze holds events for such a map but never held a round slice for it, so silver has no round
    to number, and nothing else in silver can be reconciled with a round. Maps that have round rows
    (placeholders included) are not selected here.
    """
    where = f"WHERE ({run_predicate}) AND match_id IS NOT NULL" if run_predicate else "WHERE match_id IS NOT NULL"
    union_all = "\n    UNION ALL\n"
    events = union_all.join(
        f"    SELECT match_id, map_partition, match_date FROM {view} {where}" for view in event_views
    )
    return f"""
  SELECT
    event_rows.match_id,
    event_rows.map_partition,
    MIN(event_rows.match_date) AS match_date
  FROM (
{events}
  ) AS event_rows
  WHERE NOT EXISTS (
    SELECT 1 FROM {round_events_view} AS round_rows
    {where}
      AND round_rows.match_id = event_rows.match_id
      AND round_rows.map_partition = event_rows.map_partition
  )
  GROUP BY event_rows.match_id, event_rows.map_partition""".rstrip()


def _build_manually_rejected_query(
    round_events_view: str,
    manual_rejections: Tuple[ManualRejection, ...],
    run_predicate: Optional[str],
) -> str:
    """Listed maps that silver holds, found in ``round_events`` by key and date, with the listed verdict.

    The id keeps the column's type. An entry whose map or date is not in the table yields no row, so a stale
    entry is inert. The verdicts come from the closed set ``MANUAL_REJECTION_REASONS`` (checked by the parser).
    """
    listed = ",\n    ".join(
        f"('{entry.match_id}', {entry.map_partition}, DATE '{entry.match_date}', '{entry.rejection_reason}')"
        for entry in manual_rejections
    )
    where = f"WHERE ({run_predicate}) AND match_id IS NOT NULL" if run_predicate else "WHERE match_id IS NOT NULL"
    return f"""
  SELECT
    round_rows.match_id,
    round_rows.map_partition,
    MIN(round_rows.match_date) AS match_date,
    listed.rejection_reason
  FROM (SELECT match_id, map_partition, match_date FROM {round_events_view} {where}) AS round_rows
  JOIN (VALUES
    {listed}
  ) AS listed(match_id, map_partition, match_date, rejection_reason)
    ON CAST(round_rows.match_id AS VARCHAR) = listed.match_id
   AND round_rows.map_partition = listed.map_partition
   AND round_rows.match_date = listed.match_date
  GROUP BY round_rows.match_id, round_rows.map_partition, listed.rejection_reason""".rstrip()


def _build_overlapping_recordings_query(
    bronze_round_events_view: str,
    match_metadata_view: str,
    run_predicate: Optional[str],
) -> str:
    """Maps of one demo part whose bronze holds the rounds of two recordings under one map key.

    A decided round (start and end tick known, both above 0) of one round number that starts inside the
    live interval of a decided round of another round number cannot come from one recording: the rounds of
    one game follow each other. Bronze rows of two demos filed under one key overlap like that. Maps with a
    tick base reset are excluded: their ticks restart in the second demo part, so rounds of different parts
    overlap in tick without being two games (spec: such maps are flagged and left to the bronze follow-up).
    A map without a ``match_metadata`` row has no known tick base and is not selected.
    ``match_id`` is compared as text because bronze and silver may type it differently.
    """
    bronze_rounds = (
        f"(SELECT * FROM {bronze_round_events_view} WHERE ({run_predicate}))"
        if run_predicate
        else bronze_round_events_view
    )
    metadata_predicates = ["metadata.tick_base_reset = FALSE"]
    if run_predicate:
        metadata_predicates.insert(0, f"({run_predicate})")
    metadata_where = "\n    AND ".join(metadata_predicates)
    return f"""
  SELECT
    metadata.match_id,
    metadata.map_partition,
    MIN(metadata.match_date) AS match_date
  FROM (
    SELECT DISTINCT
      CAST(earlier.match_id AS VARCHAR) AS match_key,
      earlier.map_partition
    FROM {bronze_rounds} AS earlier
    JOIN {bronze_rounds} AS later
      ON CAST(earlier.match_id AS VARCHAR) = CAST(later.match_id AS VARCHAR)
     AND earlier.map_partition = later.map_partition
     AND earlier.round_num <> later.round_num
     AND later.start_tick > earlier.start_tick
     AND later.start_tick < earlier.end_tick
  ) AS overlapping
  JOIN {match_metadata_view} AS metadata
    ON CAST(metadata.match_id AS VARCHAR) = overlapping.match_key
   AND metadata.map_partition = overlapping.map_partition
  WHERE {metadata_where}
  GROUP BY metadata.match_id, metadata.map_partition""".rstrip()


def _build_no_state_tables_query(
    round_events_view: str,
    bronze_team_states_view: str,
    bronze_player_states_view: str,
    run_predicate: Optional[str],
) -> str:
    """Maps with round rows in silver whose bronze holds neither a ``team_states`` nor a ``player_states`` row.

    Every team and map grain of gold needs the state tables, and the map cannot be repaired from silver, so a
    map that bronze lost the state slices of is rejected rather than kept as a partial map. A map with state
    rows but without event-state rows, or with state rows for only some rounds, is not selected: only the
    complete absence of both tables counts. ``match_id`` is compared as text because bronze and silver may
    type it differently.
    """
    where = f"WHERE ({run_predicate}) AND match_id IS NOT NULL" if run_predicate else "WHERE match_id IS NOT NULL"
    return f"""
  SELECT
    round_rows.match_id,
    round_rows.map_partition,
    MIN(round_rows.match_date) AS match_date
  FROM (SELECT match_id, map_partition, match_date FROM {round_events_view} {where}) AS round_rows
  WHERE NOT EXISTS (
    SELECT 1 FROM {bronze_team_states_view} AS team_rows
    WHERE CAST(team_rows.match_id AS VARCHAR) = CAST(round_rows.match_id AS VARCHAR)
      AND team_rows.map_partition = round_rows.map_partition
  )
  AND NOT EXISTS (
    SELECT 1 FROM {bronze_player_states_view} AS player_rows
    WHERE CAST(player_rows.match_id AS VARCHAR) = CAST(round_rows.match_id AS VARCHAR)
      AND player_rows.map_partition = round_rows.map_partition
  )
  GROUP BY round_rows.match_id, round_rows.map_partition""".rstrip()


def _build_listed_keys_query(
    round_events_view: str,
    keys_view: str,
    run_predicate: Optional[str],
) -> str:
    """The maps of ``keys_view`` that silver ``round_events`` holds in the window.

    The keys (``duplicate_recording`` or ``mislabelled_map_name``) are chosen by
    ``duplicate_recordings.find_duplicate_recordings`` over all of bronze. ``match_id`` is compared as text
    because bronze and silver may type it differently.
    """
    where = f"WHERE ({run_predicate}) AND match_id IS NOT NULL" if run_predicate else "WHERE match_id IS NOT NULL"
    return f"""
  SELECT
    round_rows.match_id,
    round_rows.map_partition,
    MIN(round_rows.match_date) AS match_date
  FROM (SELECT match_id, map_partition, match_date FROM {round_events_view} {where}) AS round_rows
  WHERE EXISTS (
    SELECT 1 FROM {keys_view} AS listed_keys
    WHERE listed_keys.match_id = CAST(round_rows.match_id AS VARCHAR)
      AND listed_keys.map_partition = round_rows.map_partition
  )
  GROUP BY round_rows.match_id, round_rows.map_partition""".rstrip()


def build_dq_rejected_maps_select_sql(
    *,
    source_views: Dict[str, str],
    run_predicate: Optional[str] = None,
    source_columns: Tuple[ClanIdentitySourceColumn, ...] = CLAN_IDENTITY_SOURCE_COLUMNS,
    manual_rejections: Tuple[ManualRejection, ...] = (),
    bronze_round_events_view: Optional[str] = None,
    match_metadata_view: Optional[str] = None,
    bronze_team_states_view: Optional[str] = None,
    bronze_player_states_view: Optional[str] = None,
    duplicate_keys_view: Optional[str] = None,
    mislabelled_keys_view: Optional[str] = None,
) -> str:
    """Return a DuckDB SELECT that produces the ``silver.dq_rejected_maps`` rows.

    This is the silver-side execution of the canonical blank-clan-identity detection
    plus the map-partition range check (partitions outside 1..5).
    It produces a SELECT (NOT a write statement) suitable for
    ``con.execute(sql).arrow()`` followed by ``write_deltalake()``.

    Args:
        source_views:   Mapping of logical table_name → DuckDB view/table name,
                        e.g. ``{"round_events": "_dq_src_round_events", ...}``.
                        Tables present in CLAN_IDENTITY_SOURCE_COLUMNS but absent
                        from this dict are silently skipped (their legs are omitted).
        run_predicate:  Optional date-window WHERE clause scoping the scan,
                        e.g. ``"match_date >= '2026-01-01' AND match_date <= '2026-06-30'"``.
                        Pass None for a full-snapshot scan.
        source_columns: Override for the canonical column set (for testing only).
        manual_rejections: Configured maps (``parse_manually_rejected_maps``); a listed map that
                        ``round_events`` holds in the window gets a row with its listed verdict
                        (``foreign_demo``, ``mislabelled_map_name`` or ``mislabelled_player_side``).
        bronze_round_events_view, match_metadata_view: both given, the maps whose bronze round rows overlap
                        in tick without a tick base reset get an ``overlapping_recordings`` row
                        (``_build_overlapping_recordings_query``); the bronze view holds the decided round
                        rows (``RECORDING_OVERLAP_BRONZE_COLUMNS``), the metadata view the silver
                        ``match_metadata`` (``RECORDING_OVERLAP_METADATA_COLUMNS``).
        bronze_team_states_view, bronze_player_states_view: both given (and ``round_events`` among the source
                        views), the maps with round rows but no row in either bronze state table get a
                        ``no_state_tables`` row (``_build_no_state_tables_query``); the views hold the
                        distinct map keys (``STATE_TABLE_KEY_COLUMNS``).
        duplicate_keys_view: given (and ``round_events`` among the source views), the maps of the view get a
                        ``duplicate_recording`` row (``_build_listed_keys_query``); it holds the
                        rejected keys as ``(match_id VARCHAR, map_partition BIGINT)``.
        mislabelled_keys_view: given (and ``round_events`` among the source views), the maps of the view get a
                        ``mislabelled_map_name`` row (same query); it holds the keys whose map name the kill
                        layout rejects and that are not rejected as duplicates, as
                        ``(match_id VARCHAR, map_partition BIGINT)``.

    Returns:
        A SELECT SQL string. Output schema:
            match_id         BIGINT
            map_partition    BIGINT
            match_date       DATE
            rejection_reason VARCHAR   — 'blank_clan_identity', 'partition_out_of_range', 'no_usable_round',
                                         'foreign_demo', 'overlapping_recordings', 'no_state_tables',
                                         'duplicate_recording', 'mislabelled_map_name' or
                                         'mislabelled_player_side'

        Returns a zero-row schema SELECT if no source views are given.
    """
    legs = [
        col for col in source_columns
        if col.table_name in source_views
    ]

    if not source_views:
        return (
            "SELECT\n"
            "  CAST(NULL AS VARCHAR) AS match_id,\n"
            "  CAST(NULL AS BIGINT) AS map_partition,\n"
            "  CAST(NULL AS DATE) AS match_date,\n"
            "  CAST(NULL AS VARCHAR) AS rejection_reason\n"
            "WHERE 1 = 0"
        )

    ctes = []
    result_parts = []
    if legs:
        union_sql = "\nUNION ALL\n".join(
            _build_source_blank_rows_query(
                source_view=source_views[col.table_name],
                source_column=col,
                run_predicate=run_predicate,
            )
            for col in legs
        )
        ctes.append(f"blank_identity_rows AS (\n{union_sql}\n)")
        result_parts.append(
            "SELECT\n"
            "  match_id,\n"
            "  map_partition,\n"
            "  MIN(match_date) AS match_date,\n"
            f"  '{BLANK_CLAN_IDENTITY_REASON}' AS rejection_reason\n"
            "FROM blank_identity_rows\n"
            "GROUP BY match_id, map_partition"
        )

    range_sql = "\nUNION ALL\n".join(
        _build_partition_range_rows_query(view_name, run_predicate)
        for view_name in source_views.values()
    )
    ctes.append(f"out_of_range_rows AS (\n{range_sql}\n)")
    result_parts.append(
        "SELECT\n"
        "  match_id,\n"
        "  map_partition,\n"
        "  MIN(match_date) AS match_date,\n"
        f"  '{PARTITION_OUT_OF_RANGE_REASON}' AS rejection_reason\n"
        "FROM out_of_range_rows\n"
        "GROUP BY match_id, map_partition"
    )

    if "round_events" in source_views:
        no_usable_round_sql = _build_no_usable_round_query(source_views["round_events"], run_predicate)
        event_views = tuple(view for name, view in source_views.items() if name != "round_events")
        if event_views:
            # A map is in at most one of the two parts: placeholders are round rows, the other part has none.
            no_usable_round_sql += "\nUNION ALL\n" + _build_map_without_round_rows_query(
                source_views["round_events"], event_views, run_predicate
            )
        ctes.append(f"no_usable_round_rows AS (\n{no_usable_round_sql}\n)")
        result_parts.append(
            "SELECT\n"
            "  match_id,\n"
            "  map_partition,\n"
            "  match_date,\n"
            f"  '{NO_USABLE_ROUND_REASON}' AS rejection_reason\n"
            "FROM no_usable_round_rows"
        )

    if manual_rejections and "round_events" in source_views:
        ctes.append(
            "manually_rejected_rows AS (\n"
            f"{_build_manually_rejected_query(source_views['round_events'], manual_rejections, run_predicate)}\n)"
        )
        result_parts.append(
            "SELECT\n"
            "  match_id,\n"
            "  map_partition,\n"
            "  match_date,\n"
            "  rejection_reason\n"
            "FROM manually_rejected_rows"
        )

    if bronze_round_events_view and match_metadata_view:
        ctes.append(
            "overlapping_recordings_rows AS (\n"
            f"{_build_overlapping_recordings_query(bronze_round_events_view, match_metadata_view, run_predicate)}\n)"
        )
        result_parts.append(
            "SELECT\n"
            "  match_id,\n"
            "  map_partition,\n"
            "  match_date,\n"
            f"  '{OVERLAPPING_RECORDINGS_REASON}' AS rejection_reason\n"
            "FROM overlapping_recordings_rows"
        )

    if bronze_team_states_view and bronze_player_states_view and "round_events" in source_views:
        no_state_tables_sql = _build_no_state_tables_query(
            source_views["round_events"], bronze_team_states_view, bronze_player_states_view, run_predicate
        )
        ctes.append(f"no_state_tables_rows AS (\n{no_state_tables_sql}\n)")
        result_parts.append(
            "SELECT\n"
            "  match_id,\n"
            "  map_partition,\n"
            "  match_date,\n"
            f"  '{NO_STATE_TABLES_REASON}' AS rejection_reason\n"
            "FROM no_state_tables_rows"
        )

    listed_keys = (
        ("duplicate_recording_rows", duplicate_keys_view, DUPLICATE_RECORDING_REASON),
        ("mislabelled_map_name_rows", mislabelled_keys_view, MISLABELLED_MAP_NAME_REASON),
    )
    for cte_name, keys_view, reason in listed_keys:
        if not (keys_view and "round_events" in source_views):
            continue
        listed_sql = _build_listed_keys_query(source_views["round_events"], keys_view, run_predicate)
        ctes.append(f"{cte_name} AS (\n{listed_sql}\n)")
        result_parts.append(
            "SELECT\n"
            "  match_id,\n"
            "  map_partition,\n"
            "  match_date,\n"
            f"  '{reason}' AS rejection_reason\n"
            f"FROM {cte_name}"
        )

    header = (
        "-- SSOT query: silver.dq_rejected_maps\n"
        "-- Source: pipeline/rejected_maps_dq.py CLAN_IDENTITY_SOURCE_COLUMNS + partition range\n"
        "-- Grain: DISTINCT (match_id, map_partition, match_date, rejection_reason)\n"
        "-- Execute via con.execute(sql).arrow() and write via write_deltalake()\n"
    )
    # UNION, not UNION ALL: a map can get one verdict from two legs (a listed ``mislabelled_map_name`` map
    # that the kill layout also rejects); the table holds it once.
    return (
        header + "WITH\n" + ",\n".join(ctes) + "\n" + "\nUNION\n".join(result_parts)
    )
