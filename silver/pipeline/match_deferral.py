"""Hold a match until its players have an identity.

A held match is published and marked, not removed: every map of it gets an ``unresolved_player`` row in
``dq_rejected_maps``, and its rows stay in silver.

A silver run resolves every observed Steam ID of a map to an HLTV player. An ID it cannot resolve *blocks*
when the map shows that it is a player, and one blocking ID on one map defers every map of the match.

This module owns which IDs block (``judge_map``), the ``deferred_match_maps`` rows (what blocks now, with all
that is needed to judge a map again), judging a stored map again (``judge_stored_maps``) and the history of
held matches (``deferred_match_history``). A match is *held* while one of its maps is in ``dq_rejected_maps``,
whether it is deferred for a player or a map is rejected for another reason.

The rule, for an observed ID of a map that has no HLTV player id (unresolved, or the loser of a conflict):

* a non-player of the map (silver ``player_event_states.is_non_player`` true) does not block, nor does an ID
  with an active do-not-map entry;
* an ID flagged ``is_non_player = false`` blocks;
* an ID with a kill or a death on the map blocks when its flag is unknown;
* without a kill or death: a NULL flag, or a map without event states, does not block;
* without a kill or death and without an event-state row on a map that has event states, it blocks, unless it
  is a surplus player: its team already has five other players who played on the map (team unknown: both teams
  have five). A coach, an admin or an organizer's observer in game looks like that.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import AbstractSet, Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import pyarrow as pa
from cs_platform_common.lake_access import writer_post_commit_properties

from .delta_table_properties import load_properties
from .identity_resolution import (
    IDENTITY_OBSERVATIONS_TABLE,
    PLAYER_IDENTITY_MAP_TABLE,
    collect_observed_teams_from_players,
    import_shared_identity_api,
)
from .retry_utils import retry_with_backoff

DEFERRED_MATCH_MAPS_TABLE = "deferred_match_maps"
DEFERRED_MATCH_HISTORY_TABLE = "deferred_match_history"

# Why a blocking ID has no HLTV player id. ``conflict`` is also the resolver's method name of the loser.
BLOCKING_UNRESOLVED = "unresolved"
BLOCKING_CONFLICT = "conflict"

# Players of one side: an ID beyond that many on its team is surplus.
TEAM_SIZE = 5

_BLOCKING_PLAYER_TYPE = pa.struct(
    [("steam_id_64", pa.int64()), ("names", pa.list_(pa.string())), ("reason", pa.string())]
)
_OBSERVED_PLAYER_TYPE = pa.struct(
    [
        ("steam_id_64", pa.int64()),
        ("aliases", pa.list_(pa.string())),
        ("clan_names", pa.list_(pa.string())),
        ("has_event_state", pa.bool_()),
        ("is_non_player", pa.bool_()),
        ("in_kill_events", pa.bool_()),
    ]
)

DEFERRED_MATCH_MAPS_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("match_date", pa.date32()),
        ("map_name", pa.string()),
        ("blocking_players", pa.list_(_BLOCKING_PLAYER_TYPE)),
        ("non_player_steam_ids", pa.list_(pa.int64())),
        ("has_event_states", pa.bool_()),
        ("observed_players", pa.list_(_OBSERVED_PLAYER_TYPE)),
        ("written_at", pa.timestamp("us", tz="UTC")),
    ]
)

# One row per match and holding period; ``released_at`` is NULL while the match waits. ``blocking_players`` is
# empty when no player blocks the match.
DEFERRED_MATCH_HISTORY_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("match_date", pa.date32()),
        ("held_since", pa.timestamp("us", tz="UTC")),
        ("released_at", pa.timestamp("us", tz="UTC")),
        ("rejection_reasons", pa.list_(pa.string())),
        ("map_partitions", pa.list_(pa.int64())),
        ("blocking_players", pa.list_(_BLOCKING_PLAYER_TYPE)),
    ]
)

# (match_id, map_partition)
MapKey = Tuple[int, int]
TeamKey = Callable[[str], str]


@dataclass(frozen=True)
class MapPlayer:
    """One observed Steam ID of a map with what the rule needs to know about it."""

    steam_id_64: int
    aliases: Tuple[str, ...]
    clan_names: Tuple[str, ...]
    has_event_state: bool
    is_non_player: Optional[bool]
    in_kill_events: bool


@dataclass(frozen=True)
class MapObservation:
    """The stored facts of one map: the verdict follows from them, the identity results and the do-not-map list."""

    match_id: int
    map_partition: int
    map_name: Optional[str]
    has_event_states: bool
    players: Tuple[MapPlayer, ...]


@dataclass(frozen=True)
class MapVerdict:
    """``blocking``: (player, reason). ``surplus_let_through``: IDs that only the surplus exception lets pass."""

    blocking: Tuple[Tuple[MapPlayer, str], ...]
    surplus_let_through: Tuple[int, ...]


@dataclass(frozen=True)
class WindowDeferral:
    """What one run window defers.

    ``map_rows``: the ``deferred_match_maps`` rows (maps with a blocking ID). ``rejected_maps``: every map of
    every deferred match as ``(match_id, map_partition, match_date)``. ``deferred``: per deferred match its
    blocking players, for the history.
    """

    map_rows: Tuple[Dict[str, Any], ...] = ()
    rejected_maps: Tuple[Tuple[Any, int, date], ...] = ()
    deferred: Mapping[Any, List[Dict[str, Any]]] = field(default_factory=dict)
    blocking_steam_ids: Tuple[int, ...] = ()
    surplus_steam_ids: Tuple[int, ...] = ()


def _team_of(player: MapPlayer, team_key: TeamKey) -> str:
    return team_key(player.clan_names[0]) if player.clan_names else ""


def _played(player: MapPlayer) -> bool:
    """Whether the map shows the ID playing: flagged as a player, or in a kill while unflagged."""
    if player.is_non_player is True:
        return False
    return player.is_non_player is False or player.in_kill_events


def _is_surplus(
    player: MapPlayer,
    players: Sequence[MapPlayer],
    do_not_map: AbstractSet[int],
    team_key: TeamKey,
) -> bool:
    team_sizes = Counter(
        team
        for team in (
            _team_of(other, team_key)
            for other in players
            if other.steam_id_64 != player.steam_id_64 and other.steam_id_64 not in do_not_map and _played(other)
        )
        if team
    )
    own_team = _team_of(player, team_key)
    if own_team:
        return team_sizes[own_team] >= TEAM_SIZE
    return sum(1 for size in team_sizes.values() if size >= TEAM_SIZE) >= 2


def judge_map(
    observation: MapObservation,
    unresolved: Mapping[int, str],
    do_not_map: AbstractSet[int],
    team_key: TeamKey,
) -> MapVerdict:
    """Which observed IDs of the map block it (see the module docstring).

    ``unresolved``: the IDs of the map without an HLTV player id, with the reason. ``do_not_map``: the IDs with
    an active do-not-map entry. ``team_key``: the normalised form of a clan name.
    """
    blocking: List[Tuple[MapPlayer, str]] = []
    surplus: List[int] = []
    for player in observation.players:
        reason = unresolved.get(player.steam_id_64)
        if reason is None or player.is_non_player is True or player.steam_id_64 in do_not_map:
            continue
        if player.is_non_player is False or player.in_kill_events:
            blocking.append((player, reason))
            continue
        if player.has_event_state or not observation.has_event_states:
            continue
        if _is_surplus(player, observation.players, do_not_map, team_key):
            surplus.append(player.steam_id_64)
        else:
            blocking.append((player, reason))
    return MapVerdict(tuple(blocking), tuple(surplus))


def _blocking_reason(method: Optional[str]) -> str:
    return BLOCKING_CONFLICT if method == BLOCKING_CONFLICT else BLOCKING_UNRESOLVED


def _do_not_map_ids(repository: Any, observations: Iterable[MapObservation]) -> Set[int]:
    steam_ids = sorted({str(player.steam_id_64) for observation in observations for player in observation.players})
    return {int(steam_id) for steam_id in repository.load_do_not_map_entries(steam_ids)} if steam_ids else set()


def _blocking_entries(players: Iterable[Tuple[MapPlayer, str]]) -> List[Dict[str, Any]]:
    """One entry per (Steam ID, reason) with every name seen for it, in a stable order."""
    names: Dict[Tuple[int, str], Set[str]] = {}
    for player, reason in players:
        names.setdefault((player.steam_id_64, reason), set()).update(player.aliases)
    return [
        {"steam_id_64": steam_id, "names": sorted(seen), "reason": reason}
        for (steam_id, reason), seen in sorted(names.items())
    ]


def _map_row(observation: MapObservation, verdict: MapVerdict, day: date, written_at: datetime) -> Dict[str, Any]:
    return {
        "match_id": observation.match_id,
        "map_partition": observation.map_partition,
        "match_date": day,
        "map_name": observation.map_name,
        "blocking_players": _blocking_entries(verdict.blocking),
        "non_player_steam_ids": [p.steam_id_64 for p in observation.players if p.is_non_player is True],
        "has_event_states": observation.has_event_states,
        "observed_players": [
            {
                "steam_id_64": p.steam_id_64,
                "aliases": list(p.aliases),
                "clan_names": list(p.clan_names),
                "has_event_state": p.has_event_state,
                "is_non_player": p.is_non_player,
                "in_kill_events": p.in_kill_events,
            }
            for p in observation.players
        ],
        "written_at": written_at,
    }


def event_state_flags_sql(source: str, partition_sql: str) -> str:
    """The ``states_relation`` of ``defer_matches`` from the ``player_event_states`` rows of ``source``.

    ``partition_sql`` projects ``map_partition``.
    """
    return (
        f"SELECT match_id, {partition_sql}, match_date, CAST(steam_id_64 AS BIGINT) AS steam_id_64, "
        f"bool_or(is_non_player) AS is_non_player FROM {source} GROUP BY ALL"
    )


def kill_participants_sql(source: str, partition_sql: str) -> str:
    """The ``kills_relation`` of ``defer_matches``: killers and victims of the ``kill_events`` rows of ``source``."""
    return " UNION ".join(
        f"SELECT match_id, {partition_sql}, match_date, CAST({column} AS BIGINT) AS steam_id_64 FROM {source}"
        for column in ("killer_steam_id", "victim_steam_id")
    )


def defer_matches(
    con: Any,
    repository: Any,
    *,
    maps_relation: str,
    states_relation: str,
    kills_relation: str,
    excluded_maps: AbstractSet[MapKey],
    team_key: TeamKey,
    written_at: datetime,
) -> WindowDeferral:
    """Judge the maps of the run window and return what it defers.

    The identity results are the temp tables the run's identity resolution registered on ``con``.
    ``maps_relation`` ``(match_id, map_partition, match_date)``: the maps silver holds. ``states_relation``
    ``(match_id, map_partition, steam_id_64, is_non_player)``: the event-state rows. ``kills_relation``
    ``(match_id, map_partition, steam_id_64)``: killers and victims. ``excluded_maps`` are rejected for a reason
    that removes their rows: they are not judged, but belong to their match. ``repository`` gives the
    do-not-map list.
    """
    silver_maps: Dict[MapKey, Tuple[Any, date]] = {}
    maps_of_match: Dict[int, List[Tuple[Any, int, date]]] = {}
    for match_id, partition, day in con.execute(
        f"SELECT DISTINCT match_id, map_partition, match_date FROM {maps_relation} "
        "WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND match_date IS NOT NULL "
        "ORDER BY 1, 2, 3"
    ).fetchall():
        silver_maps[(int(match_id), int(partition))] = (match_id, day)
        maps_of_match.setdefault(int(match_id), []).append((match_id, int(partition), day))

    flags: Dict[MapKey, Dict[Optional[int], Optional[bool]]] = {}
    for match_id, partition, steam_id, is_non_player in con.execute(
        f"SELECT match_id, map_partition, steam_id_64, bool_or(is_non_player) FROM {states_relation} "
        "WHERE match_id IS NOT NULL AND map_partition IS NOT NULL GROUP BY 1, 2, 3"
    ).fetchall():
        flags.setdefault((int(match_id), int(partition)), {})[steam_id] = is_non_player
    killed_or_died = {
        (int(match_id), int(partition), int(steam_id))
        for match_id, partition, steam_id in con.execute(
            f"SELECT DISTINCT match_id, map_partition, steam_id_64 FROM {kills_relation} "
            "WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND steam_id_64 IS NOT NULL"
        ).fetchall()
    }
    unresolved: Dict[MapKey, Dict[int, str]] = {}
    for match_id, partition, steam_id, method in con.execute(
        f"SELECT match_id, map_partition, steam_id_64, method FROM {PLAYER_IDENTITY_MAP_TABLE} "
        "WHERE hltv_player_id IS NULL"
    ).fetchall():
        unresolved.setdefault((int(match_id), int(partition)), {})[int(steam_id)] = _blocking_reason(method)

    observed: Dict[MapKey, List[MapPlayer]] = {}
    map_names: Dict[MapKey, Optional[str]] = {}
    for match_id, partition, steam_id, aliases, clan_names, map_name in con.execute(
        f"SELECT match_id, map_partition, steam_id_64, aliases, clan_names, map_name "
        f"FROM {IDENTITY_OBSERVATIONS_TABLE} ORDER BY 1, 2, 3"
    ).fetchall():
        key = (int(match_id), int(partition))
        if key not in silver_maps or key in excluded_maps:
            continue
        map_flags = flags.get(key, {})
        map_names[key] = map_name
        observed.setdefault(key, []).append(
            MapPlayer(
                steam_id_64=int(steam_id),
                aliases=tuple(aliases or ()),
                clan_names=tuple(clan_names or ()),
                has_event_state=int(steam_id) in map_flags,
                is_non_player=map_flags.get(int(steam_id)),
                in_kill_events=(*key, int(steam_id)) in killed_or_died,
            )
        )
    observations = [
        MapObservation(key[0], key[1], map_names[key], key in flags, tuple(players))
        for key, players in sorted(observed.items())
    ]

    do_not_map = _do_not_map_ids(repository, observations)
    map_rows: List[Dict[str, Any]] = []
    blocking_of_match: Dict[int, List[Tuple[MapPlayer, str]]] = {}
    surplus: Set[int] = set()
    for observation in observations:
        key = (observation.match_id, observation.map_partition)
        verdict = judge_map(observation, unresolved.get(key, {}), do_not_map, team_key)
        surplus.update(verdict.surplus_let_through)
        if not verdict.blocking:
            continue
        map_rows.append(_map_row(observation, verdict, silver_maps[key][1], written_at))
        blocking_of_match.setdefault(observation.match_id, []).extend(verdict.blocking)

    return WindowDeferral(
        map_rows=tuple(map_rows),
        rejected_maps=tuple(entry for match_id in sorted(blocking_of_match) for entry in maps_of_match[match_id]),
        deferred={
            # Keyed by the match id as silver types it, like ``rejected_maps``.
            maps_of_match[match_id][0][0]: _blocking_entries(players)
            for match_id, players in blocking_of_match.items()
        },
        blocking_steam_ids=tuple(
            sorted({player.steam_id_64 for players in blocking_of_match.values() for player, _ in players})
        ),
        surplus_steam_ids=tuple(sorted(surplus)),
    )


def _stored_observation(row: Mapping[str, Any]) -> MapObservation:
    return MapObservation(
        match_id=int(row["match_id"]),
        map_partition=int(row["map_partition"]),
        map_name=row["map_name"],
        has_event_states=bool(row["has_event_states"]),
        players=tuple(
            MapPlayer(
                steam_id_64=int(player["steam_id_64"]),
                aliases=tuple(player["aliases"] or ()),
                clan_names=tuple(player["clan_names"] or ()),
                has_event_state=bool(player["has_event_state"]),
                is_non_player=player["is_non_player"],
                in_kill_events=bool(player["in_kill_events"]),
            )
            for player in row["observed_players"]
        ),
    )


def judge_stored_maps(
    rows: Sequence[Mapping[str, Any]],
    repository: Any,
    api: Any = None,
) -> Dict[MapKey, MapVerdict]:
    """Judge ``deferred_match_maps`` rows again with the current rosters, dictionary, overrides and do-not-map list.

    The resolver gets what the silver run gave it (all observed players of the map, the map name, the normalised
    map partition) through ``resolve_many``, which stores nothing. All maps are loaded in one batch.
    """
    if not rows:
        return {}
    api = api or import_shared_identity_api()
    observations = {(o.match_id, o.map_partition): o for o in (_stored_observation(row) for row in rows)}
    players = {
        key: tuple(
            api.ObservedPlayer(steam_id_64=str(p.steam_id_64), aliases=p.aliases, clan_names=p.clan_names)
            for p in observation.players
        )
        for key, observation in observations.items()
    }
    teams = collect_observed_teams_from_players(players, api=api)
    keys = sorted(observations)
    names = {key: observations[key].map_name for key in keys if observations[key].map_name}
    contexts = (
        repository.load_match_contexts(keys, map_names=names) if names else repository.load_match_contexts(keys)
    )
    results = repository.resolve_many(
        {key: (contexts[key], players[key], tuple(teams.get(key, ()))) for key in keys}
    )
    do_not_map = _do_not_map_ids(repository, observations.values())
    return {
        key: judge_map(
            observations[key],
            {
                int(resolution.steam_id_64): _blocking_reason(resolution.method)
                for resolution in results[key].player_resolutions
                if resolution.hltv_player_id is None
            },
            do_not_map,
            api.normalize_clan_evidence_key,
        )
        for key in keys
    }


def held_matches(
    rejected_rows: Iterable[Mapping[str, Any]],
    blocking_players: Mapping[Any, List[Dict[str, Any]]],
) -> Dict[Any, Dict[str, Any]]:
    """The matches a run holds, each with the current values of its history record.

    ``rejected_rows``: every ``dq_rejected_maps`` row of the run, those of deferred matches included; a row
    that lacks its match id, date or map partition names no map and is left out. ``blocking_players``: per deferred
    match. Every match with a rejected map is held, so a match with only some maps rejected is held too.
    """
    rows_of_match: Dict[Any, List[Mapping[str, Any]]] = {}
    for row in rejected_rows:
        if None not in (row["match_id"], row["match_date"], row["map_partition"]):
            rows_of_match.setdefault(row["match_id"], []).append(row)
    return {
        match_id: {
            "match_date": min(row["match_date"] for row in rows),
            "rejection_reasons": sorted({row["rejection_reason"] for row in rows}),
            "map_partitions": sorted({int(row["map_partition"]) for row in rows}),
            "blocking_players": blocking_players.get(match_id, []),
        }
        for match_id, rows in rows_of_match.items()
    }


def _already_says(record: Mapping[str, Any], values: Mapping[str, Any]) -> bool:
    """Whether a history record has every rejection reason and map of ``values``."""
    return all(set(values[name]) <= set(record[name]) for name in ("rejection_reasons", "map_partitions"))


def apply_history(
    records: Sequence[Mapping[str, Any]],
    held: Mapping[Any, Mapping[str, Any]],
    window_start: Optional[date],
    window_end: Optional[date],
    now: datetime,
    *,
    add_only: bool = False,
) -> List[Dict[str, Any]]:
    """The history after a run over the window that holds ``held`` (see ``held_matches``).

    A waiting record of a match that is still held keeps its ``held_since`` and takes the current date, reasons,
    maps and blocking players; a waiting record dated inside the window whose match is not held is released
    now; a held match without a waiting record gets a new one. Released records never change.

    ``add_only``: ``held`` comes from something that judged no whole window (held match marking), so no record is
    released, and a waiting record that already has every reason and map of its match stays as it is.
    """
    updated: List[Dict[str, Any]] = []
    waiting: Set[Any] = set()
    for record in records:
        current = dict(record)
        if current["released_at"] is None:
            match_id = current["match_id"]
            if match_id in held:
                if not (add_only and _already_says(current, held[match_id])):
                    current.update(held[match_id])
                waiting.add(match_id)
            elif (
                not add_only
                and (window_start is None or current["match_date"] >= window_start)
                and (window_end is None or current["match_date"] <= window_end)
            ):
                current["released_at"] = now
        updated.append(current)
    for match_id in sorted(set(held) - waiting):
        updated.append({"match_id": match_id, "held_since": now, "released_at": None, **held[match_id]})
    return updated


def record_history(
    table_path: str,
    held: Mapping[Any, Mapping[str, Any]],
    window_start: Optional[date],
    window_end: Optional[date],
    now: datetime,
    storage_options: Optional[Dict[str, str]] = None,
    *,
    add_only: bool = False,
) -> None:
    """Apply one run, or with ``add_only`` one marking (``apply_history``), to the history table at ``table_path``.

    Nothing is written when nothing changes, so the table appears with the first held match. The write is based
    on the version that was read: a commit made in between fails it, and the retry reads again. Runs of other
    windows write the same table, so one of them may create it between the check and the write: that write fails
    instead of replacing their records, and this run is applied to them.
    """
    from deltalake import DeltaTable, write_deltalake
    from deltalake.exceptions import DeltaError

    def read_and_write() -> None:
        table = None
        records: List[Dict[str, Any]] = []
        if DeltaTable.is_deltatable(table_path, storage_options=storage_options):
            table = DeltaTable(table_path, storage_options=storage_options)
            records = table.to_pyarrow_table().to_pylist()
        updated = apply_history(records, held, window_start, window_end, now, add_only=add_only)
        if updated == records:
            return
        # match_id keeps the type of the silver tables, as in dq_rejected_maps.
        match_id_type = pa.array([record["match_id"] for record in updated]).type
        schema = DEFERRED_MATCH_HISTORY_SCHEMA.set(0, pa.field("match_id", match_id_type))
        try:
            write_deltalake(
                table if table is not None else table_path,
                pa.Table.from_pylist(updated, schema=schema),
                mode="overwrite" if table is not None else "error",
                storage_options=storage_options,
                post_commithook_properties=writer_post_commit_properties(),
                configuration=load_properties() if table is None else None,
            )
        except DeltaError:
            if table is not None or not DeltaTable.is_deltatable(table_path, storage_options=storage_options):
                raise
            read_and_write()

    retry_with_backoff()(read_and_write)()
