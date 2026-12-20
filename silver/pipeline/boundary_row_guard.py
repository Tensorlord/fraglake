"""Boundary-row guard of the silver DQ gate (story S3).

A boundary row is a row of an event-state table whose ``event_type`` is ``round_start``,
``freeze_time_start``, ``freeze_time_end`` or ``round_end``. Gold reads the money at those
rows, so a DQ filter (or the restore voiding of ``round_instances``) that silently removes
them thins gold: ``freeze_spend`` and ``buy_type`` become NULL for the round.

Before an entity is written, the run counts the boundary events of every map that a DQ
filter or the voiding removes from a live round, and fails when a map exceeds the
configured threshold (``data_quality.boundary_row_guard.max_removed_events_per_map``).

Accepted maps: ``data_quality.boundary_row_guard.accepted_maps`` lists maps a person
has checked, each with a reason and its own limit (``max_removed_events``, above the
threshold). Such a map passes up to that limit and is reported under ``accepted_maps`` of the
statistics; above it the run fails as for any other map. The rows are still removed: the
entry changes the guard only, not the DQ filters.

Unit: a boundary event is one ``event_id``; it counts once whatever number of rows it has
(team_event_states has one row per team, player_event_states one per player), so one
threshold fits every entity.

Not counted: the round-start rows that the restore step keeps (``is_restored_start``; nothing
is lost), and, because gold never reads them, rows of a pre-live instance (warm-up, restarts
before the live start; the known round 0-1 rows of servers with a high maximum money live
there), rows of an aborted instance and post-round rows.

This module holds the configuration contract and the SQL; the pipeline runs it
(``DuckDBBaseEntityPipeline._enforce_boundary_row_guard``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

# Closed vocabulary of the parser (``parser/cmd/bronze_parser``): the four event types that
# bound a round. A schema fact, not a setting.
BOUNDARY_EVENT_TYPES = ("round_start", "freeze_time_start", "freeze_time_end", "round_end")

# Columns an entity needs for the guard to apply (event-state tables).
REQUIRED_COLUMNS = ("match_id", "map_partition", "event_id", "event_type")

CONFIG_KEY = "boundary_row_guard"
THRESHOLD_KEY = "max_removed_events_per_map"
ACCEPTED_KEY = "accepted_maps"
ACCEPTED_ENTRY_KEYS = ("match_id", "map_partition", "max_removed_events", "reason")

SOURCE_CTE = "_boundary_guard_source"
SUMMARY_MAPS_LISTED = 10


class BoundaryRowGuardError(RuntimeError):
    """A map lost more boundary events than the configured threshold."""


MapKey = Tuple[int, int]


@dataclass(frozen=True)
class AcceptedMap:
    """A map a person has checked: it may lose up to ``max_removed_events`` boundary events."""

    match_id: int
    map_partition: int
    max_removed_events: int
    reason: str


@dataclass(frozen=True)
class GuardConfig:
    max_removed_events_per_map: int
    accepted_maps: Mapping[MapKey, AcceptedMap]


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def parse_config(raw: Any) -> GuardConfig:
    """Validate ``data_quality.boundary_row_guard``; raise ``ValueError`` when it is absent or bad.

    There are no defaults: the threshold is a value the user tunes between runs and the
    accepted maps are a person's verdicts, so a config without either key does not load (an
    empty ``accepted_maps`` list is written out).
    """
    section = f"data_quality.{CONFIG_KEY}"
    if not isinstance(raw, Mapping) or not raw:
        raise ValueError(
            f"{section} must be set with the keys {THRESHOLD_KEY} (a non-negative integer) "
            f"and {ACCEPTED_KEY} (a list, may be empty)"
        )
    unknown = sorted(set(raw) - {THRESHOLD_KEY, ACCEPTED_KEY})
    if unknown:
        raise ValueError(f"{section} has unknown keys: {', '.join(unknown)}")
    if THRESHOLD_KEY not in raw:
        raise ValueError(f"{section}.{THRESHOLD_KEY} is required")
    threshold = raw[THRESHOLD_KEY]
    if not _is_int(threshold) or threshold < 0:
        raise ValueError(
            f"{section}.{THRESHOLD_KEY} must be a non-negative integer, got {threshold!r}"
        )
    if ACCEPTED_KEY not in raw:
        raise ValueError(f"{section}.{ACCEPTED_KEY} is required (an empty list when no map is accepted)")
    return GuardConfig(threshold, _parse_accepted_maps(raw[ACCEPTED_KEY], threshold))


def _parse_accepted_maps(raw: Any, threshold: int) -> Dict[MapKey, AcceptedMap]:
    where = f"data_quality.{CONFIG_KEY}.{ACCEPTED_KEY}"
    if not isinstance(raw, (list, tuple)):
        raise ValueError(f"{where} must be a list, got {type(raw).__name__}")
    accepted: Dict[MapKey, AcceptedMap] = {}
    for index, entry in enumerate(raw):
        if not isinstance(entry, Mapping):
            raise ValueError(f"{where} entry {index} must be a mapping, got {type(entry).__name__}")
        unknown = sorted(set(entry) - set(ACCEPTED_ENTRY_KEYS))
        if unknown:
            raise ValueError(f"{where} entry {index} has unknown keys: {', '.join(unknown)}")
        missing = [key for key in ACCEPTED_ENTRY_KEYS if key not in entry]
        if missing:
            raise ValueError(f"{where} entry {index} requires {', '.join(missing)}")
        match_id, map_partition = entry["match_id"], entry["map_partition"]
        if not (_is_int(match_id) and match_id > 0 and _is_int(map_partition) and map_partition > 0):
            raise ValueError(
                f"{where} entry {index}: match_id and map_partition must be positive integers, "
                f"got {match_id!r} and {map_partition!r}"
            )
        limit = entry["max_removed_events"]
        if not _is_int(limit) or limit <= threshold:
            raise ValueError(
                f"{where} entry {index}: max_removed_events must be an integer above "
                f"{THRESHOLD_KEY} ({threshold}), got {limit!r}"
            )
        reason = entry["reason"]
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"{where} entry {index} requires a non-empty reason")
        key = (match_id, map_partition)
        if key in accepted:
            raise ValueError(f"{where} has two entries for map {match_id}/{map_partition}")
        accepted[key] = AcceptedMap(match_id, map_partition, limit, reason.strip())
    return accepted


def applies(columns: Iterable[str]) -> bool:
    """True when a table has the columns of an event-state table."""
    available = set(columns)
    return all(column in available for column in REQUIRED_COLUMNS)


def source_cte(source_relation: str) -> str:
    """CTE with the boundary rows of the source, before any DQ filter or round-instance step."""
    types = ", ".join(f"'{event_type}'" for event_type in BOUNDARY_EVENT_TYPES)
    return f"""{SOURCE_CTE} AS (
    SELECT * FROM {source_relation}
    WHERE event_type IN ({types})
)"""


def removed_events_sql(
    ctes: Sequence[str],
    kept_relation: str,
    classified_relation: Optional[str],
    dq_where: str,
    voided_predicate: str,
) -> str:
    """Per map: boundary events removed by a DQ filter and by voiding, and in all.

    ``kept_relation`` holds the boundary rows the round-instance step keeps (with the
    ``is_aborted_instance`` and ``is_post_round`` flags); a row of it that fails ``dq_where``
    is removed by the DQ gate. ``classified_relation`` (None without a registry) holds every
    boundary row with the classifier columns; a live row that matches the voiding predicate is
    removed by voiding, unless the restore step keeps it as a restored start row
    (``_ri_restored``, ``is_restored_start``): nothing of it is lost.
    """
    parts: List[str] = []
    if dq_where:
        parts.append(
            f"""
    SELECT match_id, map_partition, event_id, 'filter' AS cause
    FROM {kept_relation}
    WHERE NOT is_aborted_instance AND NOT is_post_round
      AND NOT COALESCE(({dq_where}), FALSE)"""
        )
    if classified_relation:
        parts.append(
            f"""
    SELECT match_id, map_partition, event_id, 'void' AS cause
    FROM {classified_relation}
    WHERE NOT _ri_pre_live AND NOT _ri_aborted AND NOT _ri_restored AND ({voided_predicate})"""
        )
    if not parts:
        return "SELECT NULL, NULL, 0, 0, 0 WHERE FALSE"
    return f"""
WITH
{",\n".join(ctes)}
SELECT
    match_id,
    map_partition,
    COUNT(DISTINCT event_id) FILTER (WHERE cause = 'filter') AS removed_by_filters,
    COUNT(DISTINCT event_id) FILTER (WHERE cause = 'void') AS removed_by_voiding,
    COUNT(DISTINCT event_id) AS removed_events
FROM ({" UNION ALL ".join(parts)}
) AS removed
GROUP BY match_id, map_partition
"""


@dataclass(frozen=True)
class MapRemoval:
    match_id: Any
    map_partition: Any
    removed_by_filters: int
    removed_by_voiding: int
    removed_events: int


def _map_key(match_id: Any, map_partition: Any) -> Optional[MapKey]:
    try:
        return int(match_id), int(map_partition)
    except (TypeError, ValueError):
        return None


def _map_counts(m: MapRemoval) -> Dict[str, Any]:
    return {
        "match_id": m.match_id,
        "map_partition": m.map_partition,
        "removed_by_filters": m.removed_by_filters,
        "removed_by_voiding": m.removed_by_voiding,
        "removed_events": m.removed_events,
    }


def summarise(
    entity_name: str, rows: Iterable[Tuple[Any, ...]], config: GuardConfig
) -> Dict[str, Any]:
    """Statistics of the guard.

    ``maps_over_threshold`` lists every failing map: an accepted map above its own limit
    (with ``accepted_limit``) or another map above the threshold. ``accepted_maps`` lists the
    accepted maps above the threshold that their entry lets pass, with the entry's reason.
    """
    threshold = config.max_removed_events_per_map
    maps = [
        MapRemoval(match_id, map_partition, int(by_filters or 0), int(by_voiding or 0), int(total or 0))
        for match_id, map_partition, by_filters, by_voiding, total in rows
        if int(total or 0) > 0
    ]
    maps.sort(key=lambda m: (-m.removed_events, str(m.match_id), str(m.map_partition)))
    over: List[Dict[str, Any]] = []
    accepted: List[Dict[str, Any]] = []
    for m in maps:
        if m.removed_events <= threshold:
            continue
        entry = config.accepted_maps.get(_map_key(m.match_id, m.map_partition))
        if entry is None:
            over.append(_map_counts(m))
        elif m.removed_events > entry.max_removed_events:
            over.append(dict(_map_counts(m), accepted_limit=entry.max_removed_events))
        else:
            accepted.append(
                dict(_map_counts(m), max_removed_events=entry.max_removed_events, reason=entry.reason)
            )
    return {
        "entity": entity_name,
        "threshold": threshold,
        "maps_with_removals": len(maps),
        "removed_by_filters": sum(m.removed_by_filters for m in maps),
        "removed_by_voiding": sum(m.removed_by_voiding for m in maps),
        "maps_over_threshold": over,
        "accepted_maps": accepted,
    }


def enforce(summary: Dict[str, Any]) -> None:
    """Raise ``BoundaryRowGuardError`` when a map is over the threshold or its accepted limit."""
    over = summary["maps_over_threshold"]
    if not over:
        return
    listed = "; ".join(
        f"{m['match_id']}/{m['map_partition']}: {m['removed_events']} "
        f"(filters {m['removed_by_filters']}, voiding {m['removed_by_voiding']})"
        + (f" above its accepted limit {m['accepted_limit']}" if "accepted_limit" in m else "")
        for m in over[:SUMMARY_MAPS_LISTED]
    )
    more = f" and {len(over) - SUMMARY_MAPS_LISTED} more" if len(over) > SUMMARY_MAPS_LISTED else ""
    raise BoundaryRowGuardError(
        f"{summary['entity']}: {len(over)} map(s) lost more than {summary['threshold']} boundary "
        f"events ({', '.join(BOUNDARY_EVENT_TYPES)}) to DQ filters or round-instance voiding "
        f"(data_quality.{CONFIG_KEY}.{THRESHOLD_KEY}; an accepted map is held to its own "
        f"max_removed_events in {ACCEPTED_KEY}): {listed}{more}"
    )
