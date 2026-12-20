"""Find the maps whose demo is also recorded under another map key, and choose the key that keeps the game.

"The same game" is the shared definition ``cs_data_pipeline.utils.kill_sequence`` (also read by the bronze
landing check). The maps are compared over everything the bronze kill relation holds, so a pair is found
whatever the dates of its two keys.

Which keys of one game are rejected, in order:

1. Teams: the keys whose demo clan names carry fewer of their match's HLTV team names than the best key.
2. Two partitions of one match: the ones whose map name the kill layout rejects (``map_layout``), when the
   match keeps another one.
3. Keys of different matches that all carry both team names: every match but the earliest carrier
   (``match_date``, then ``match_id``).

When more than one key is still standing, the evidence does not decide which one is genuine: they are all
kept and reported as undecided.

The same read judges every map name against the kill layout (``map_layout``). A map whose name the layout rejects
and that is not rejected as a duplicate (it is no duplicate, or it is the key its game keeps, or undecided) is listed
as mislabelled; a rejected duplicate keeps that one verdict.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import pyarrow as pa

from .map_layout import map_layout_sql
from .shared_package_path import ensure_shared_package_path

logger = logging.getLogger(__name__)

# A demo that is the match it is filed under carries the names of both of its teams.
TEAMS_PER_MATCH = 2

# Columns of the bronze kill relation, with the map partition already normalised to the map key.
BRONZE_KILL_COLUMNS = (
    "match_id",
    "map_partition",
    "ingest_date",
    "match_date",
    "tick",
    "victim_steam_id",
    "killer_clan_name",
    "victim_clan_name",
    "team1_name",
    "team2_name",
    "map_name",
    "round_num",
    "victim_pos",
)

MapKey = Tuple[int, int]


@dataclass(frozen=True)
class RecordedMap:
    """One map key that holds a game recorded under more than one key, with the evidence about it."""

    match_id: int
    map_partition: int
    match_date: date
    teams_carried: int  # how many of the match's HLTV team names the demo's clans carry
    map_name_rejected: bool

    @property
    def key(self) -> MapKey:
        return (self.match_id, self.map_partition)


@dataclass(frozen=True)
class DuplicateVerdict:
    rejected: Tuple[MapKey, ...]
    # The keys that still hold the same game after the decision; empty when exactly one is left.
    undecided: Tuple[MapKey, ...]


def choose_duplicate_keys(maps: Sequence[RecordedMap]) -> DuplicateVerdict:
    """Apply the three rules of the module docstring to the keys that hold one game."""
    most = max(recorded.teams_carried for recorded in maps)
    by_match: Dict[int, List[RecordedMap]] = {}
    for recorded in maps:
        if recorded.teams_carried == most:
            by_match.setdefault(recorded.match_id, []).append(recorded)

    standing: List[RecordedMap] = []
    for partitions in by_match.values():
        accepted = [recorded for recorded in partitions if not recorded.map_name_rejected]
        standing.extend(accepted or partitions)

    if most == TEAMS_PER_MATCH:
        carrier = min(standing, key=lambda recorded: (recorded.match_date, recorded.match_id)).match_id
        standing = [recorded for recorded in standing if recorded.match_id == carrier]

    kept = {recorded.key for recorded in standing}
    return DuplicateVerdict(
        rejected=tuple(sorted(recorded.key for recorded in maps if recorded.key not in kept)),
        undecided=tuple(sorted(kept)) if len(kept) > 1 else (),
    )


def group_keys_by_game(sequences: Iterable[Tuple[str, MapKey]]) -> List[Tuple[MapKey, ...]]:
    """Groups of two or more map keys linked by an equal kill sequence, from ``(sequence, key)`` pairs.

    A key with two ingest copies can share a sequence with one key and another sequence with a second one;
    all of them form one group.
    """
    keys_by_sequence: Dict[str, Set[MapKey]] = {}
    for sequence, key in sequences:
        keys_by_sequence.setdefault(sequence, set()).add(key)

    groups: List[Set[MapKey]] = []
    for keys in keys_by_sequence.values():
        if len(keys) < 2:
            continue
        merged = set(keys)
        apart = []
        for group in groups:
            if group & merged:
                merged |= group
            else:
                apart.append(group)
        groups = apart + [merged]
    return sorted(tuple(sorted(group)) for group in groups)


def _shared_definitions() -> Tuple[Any, Any]:
    """The kill-sequence definition and the team-name rule of the pipeline package.

    Raises when the package cannot be imported (``CS_IDENTITY_PACKAGE_PATH`` unset in a deployment that
    needs it): a run that cannot apply the rule must not pass as one that found no duplicate.
    """
    ensure_shared_package_path(module_file=__file__)
    from cs_data_pipeline.identity_resolution.normalization import count_teams_among_clans
    from cs_data_pipeline.utils.kill_sequence import kill_sequences_sql

    return kill_sequences_sql, count_teams_among_clans


def _materialize_game_rows(con: Any, bronze_kills: str, keys: Sequence[MapKey]) -> str:
    """Temp table of the evidence columns of the given keys, so the evidence queries scan only their rows."""
    relation = "_duplicate_game_rows"
    wanted = pa.table(
        {
            "match_id": pa.array([match_id for match_id, _ in keys], pa.int64()),
            "map_partition": pa.array([partition for _, partition in keys], pa.int64()),
        }
    )
    con.register("_duplicate_game_keys", wanted)
    try:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {relation} AS "
            "SELECT match_id, map_partition, match_date, team1_name, team2_name, killer_clan_name, victim_clan_name "
            f"FROM {bronze_kills} SEMI JOIN _duplicate_game_keys USING (match_id, map_partition)"
        )
    finally:
        con.unregister("_duplicate_game_keys")
    return relation


def _read_recorded_maps(
    con: Any,
    game_rows: str,
    keys: Sequence[MapKey],
    name_rejected: Set[MapKey],
    count_teams_among_clans: Any,
) -> List[RecordedMap]:
    recorded = []
    for match_id, map_partition in keys:
        where = "WHERE match_id = ? AND map_partition = ?"
        match_date = con.execute(
            f"SELECT MIN(match_date) FROM {game_rows} {where}", [match_id, map_partition]
        ).fetchone()[0]
        team_names = [
            name
            for row in con.execute(
                f"SELECT ANY_VALUE(team1_name), ANY_VALUE(team2_name) FROM {game_rows} {where}",
                [match_id, map_partition],
            ).fetchall()
            for name in row
            if name is not None
        ]
        clan_names = [
            row[0]
            for row in con.execute(
                f"SELECT killer_clan_name FROM {game_rows} {where} "
                f"UNION SELECT victim_clan_name FROM {game_rows} {where}",
                [match_id, map_partition, match_id, map_partition],
            ).fetchall()
            if row[0] is not None
        ]
        recorded.append(
            RecordedMap(
                match_id=match_id,
                map_partition=map_partition,
                match_date=match_date,
                teams_carried=count_teams_among_clans(team_names, clan_names),
                map_name_rejected=(match_id, map_partition) in name_rejected,
            )
        )
    return recorded


def _create_key_relation(con: Any, relation: str, keys: Sequence[MapKey]) -> None:
    """Temp table ``relation`` of ``keys`` as ``(match_id VARCHAR, map_partition BIGINT)``."""
    rows = pa.table(
        {
            "match_id": pa.array([str(match_id) for match_id, _ in keys], pa.string()),
            "map_partition": pa.array([partition for _, partition in keys], pa.int64()),
        }
    )
    staged = f"_staged{relation}"
    con.register(staged, rows)
    try:
        con.execute(f"CREATE OR REPLACE TEMP TABLE {relation} AS SELECT * FROM {staged}")
    finally:
        con.unregister(staged)


def find_duplicate_recordings(
    con: Any,
    bronze_kills: str,
    rejected_relation: str,
    mislabelled_relation: str,
    match_date_start: Optional[str] = None,
    match_date_end: Optional[str] = None,
) -> Dict[str, Any]:
    """Judge every game of ``bronze_kills`` and register the rejected keys; return the report of the window.

    ``bronze_kills`` holds ``BRONZE_KILL_COLUMNS`` of ALL bronze kill rows. ``rejected_relation`` is created
    as a temp table ``(match_id VARCHAR, map_partition BIGINT)`` of the rejected keys, ``mislabelled_relation``
    as one of the keys whose map name the kill layout rejects and that are not rejected (over all of bronze;
    the window is applied where silver reads them). The report lists the games and the mislabelled map names
    that touch the date window (every one without a window):

    - ``duplicates``: per game its keys, the rejected ones and the undecided ones;
    - ``mislabelled_maps``: the maps whose name the kill layout rejects, duplicate or not.
    """
    kill_sequences_sql, count_teams_among_clans = _shared_definitions()

    def in_window(match_date: date) -> bool:
        text = match_date.isoformat()
        return (match_date_start is None or text >= match_date_start) and (
            match_date_end is None or text <= match_date_end
        )

    layout_source = (
        f"(SELECT match_id, map_partition, map_name, round_num, tick, victim_pos.x AS victim_x, "
        f"victim_pos.y AS victim_y FROM {bronze_kills})"
    )
    mislabelled = con.execute(
        f"""
SELECT layout.match_id, layout.map_partition, layout.map_name, layout.layout_map_name, dates.match_date
FROM ({map_layout_sql(layout_source)}) AS layout
JOIN (
    SELECT match_id, map_partition, MIN(match_date) AS match_date FROM {bronze_kills} GROUP BY 1, 2
) AS dates USING (match_id, map_partition)
WHERE layout.name_rejected
ORDER BY 1, 2
"""
    ).fetchall()
    name_rejected = {(row[0], row[1]) for row in mislabelled}

    shared = con.execute(
        f"""
WITH sequences AS ({kill_sequences_sql(bronze_kills)})
SELECT DISTINCT kill_sequence, match_id, map_partition
FROM sequences
WHERE kill_sequence IN (
    SELECT kill_sequence FROM sequences GROUP BY kill_sequence
    HAVING COUNT(DISTINCT (match_id, map_partition)) > 1
)
"""
    ).fetchall()

    games = group_keys_by_game((sequence, (match_id, partition)) for sequence, match_id, partition in shared)
    game_rows = _materialize_game_rows(con, bronze_kills, [key for keys in games for key in keys])

    rejected: List[MapKey] = []
    duplicates: List[Dict[str, Any]] = []
    for keys in games:
        recorded = _read_recorded_maps(con, game_rows, keys, name_rejected, count_teams_among_clans)
        if not any(in_window(entry.match_date) for entry in recorded):
            continue
        verdict = choose_duplicate_keys(recorded)
        rejected.extend(verdict.rejected)
        duplicates.append(
            {"keys": list(keys), "rejected": list(verdict.rejected), "undecided": list(verdict.undecided)}
        )
        if verdict.undecided:
            logger.warning(
                "dq_rejected_maps: UNDECIDED duplicate recording: maps %s hold the same game and the evidence "
                "does not say which one is genuine; all of them are kept.",
                list(verdict.undecided),
            )
        if verdict.rejected:
            logger.info(
                "dq_rejected_maps: maps %s hold the same game; rejected %s",
                list(keys),
                list(verdict.rejected),
            )

    con.execute(f"DROP TABLE {game_rows}")

    _create_key_relation(con, rejected_relation, rejected)
    _create_key_relation(con, mislabelled_relation, sorted(name_rejected.difference(rejected)))

    mislabelled_in_window = []
    for match_id, map_partition, map_name, layout_map_name, match_date in mislabelled:
        if not in_window(match_date):
            continue
        mislabelled_in_window.append(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "map_name": map_name,
                "layout_map_name": layout_map_name,
            }
        )
        logger.warning(
            "dq_rejected_maps: MISLABELLED map name: match %s map %s is labelled %s, its kill layout is %s",
            match_id,
            map_partition,
            map_name,
            layout_map_name,
        )

    return {"duplicates": duplicates, "mislabelled_maps": mislabelled_in_window}
