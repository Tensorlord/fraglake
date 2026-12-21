"""Find the maps whose demo is also recorded under another map key, and choose the key that keeps the game.

"The same game" is the shared definition ``cs_data_pipeline.utils.kill_sequence`` (also read by the bronze
landing check). The maps are compared through their stored signatures (``map_kill_signatures``), which hold the
maps of all dates, so a pair is found whatever the dates of its two keys.

Which keys of one game are rejected, in order:

1. Teams: the keys whose demo clan names carry fewer of their match's HLTV team names than the best key.
2. Two partitions of one match: the ones whose map name the kill layout rejects (``map_layout``), when the
   match keeps another one.
3. Keys of different matches that all carry both team names: every match but the earliest carrier
   (``match_date``, then ``match_id``).

When more than one key is still standing, the evidence does not decide which one is genuine: they are all
kept and reported as undecided.

The same signatures judge every map name against the kill layout (``map_layout``). A map whose name the layout
rejects and that is not rejected as a duplicate (it is no duplicate, or it is the key its game keeps, or
undecided) is listed as mislabelled; a rejected duplicate keeps that one verdict.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import pyarrow as pa

from .map_layout import LAYOUT_FEATURE_COLUMNS, map_layout_judgement_sql
from .shared_package_path import ensure_shared_package_path

logger = logging.getLogger(__name__)

# A demo that is the match it is filed under carries the names of both of its teams.
TEAMS_PER_MATCH = 2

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


def _team_name_rule() -> Any:
    """The team-name rule of the pipeline package (``count_teams_among_clans``).

    Raises when the package cannot be imported (``CS_IDENTITY_PACKAGE_PATH`` unset in a deployment that
    needs it): a run that cannot apply the rule must not pass as one that found no duplicate.
    """
    ensure_shared_package_path(module_file=__file__)
    from cs_data_pipeline.identity_resolution.normalization import count_teams_among_clans

    return count_teams_among_clans


def _read_recorded_maps(
    con: Any,
    signatures: str,
    keys: Sequence[MapKey],
    name_rejected: Set[MapKey],
    count_teams_among_clans: Any,
) -> List[RecordedMap]:
    """The evidence about each of ``keys``, read from their signatures."""
    wanted = pa.table(
        {
            "match_id": pa.array([match_id for match_id, _ in keys], pa.int64()),
            "map_partition": pa.array([partition for _, partition in keys], pa.int64()),
        }
    )
    con.register("_duplicate_game_keys", wanted)
    try:
        rows = con.execute(
            "SELECT match_id, map_partition, match_date, team1_name, team2_name, clan_names "
            f"FROM {signatures} SEMI JOIN _duplicate_game_keys USING (match_id, map_partition)"
        ).fetchall()
    finally:
        con.unregister("_duplicate_game_keys")
    evidence = {(row[0], row[1]): row for row in rows}
    recorded = []
    for key in keys:
        _, _, match_date, team1_name, team2_name, clan_names = evidence[key]
        recorded.append(
            RecordedMap(
                match_id=key[0],
                map_partition=key[1],
                match_date=match_date,
                teams_carried=count_teams_among_clans(
                    [name for name in (team1_name, team2_name) if name is not None],
                    [name for name in clan_names if name is not None],
                ),
                map_name_rejected=key in name_rejected,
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
    signatures: str,
    rejected_relation: str,
    mislabelled_relation: str,
    match_date_start: Optional[str] = None,
    match_date_end: Optional[str] = None,
) -> Dict[str, Any]:
    """Judge every game of ``signatures`` and register the rejected keys; return the report of the window.

    ``signatures`` names a relation of the maps of ALL dates (``map_kill_signatures.SIGNATURE_SCHEMA``).
    ``rejected_relation`` is created as a temp table ``(match_id VARCHAR, map_partition BIGINT)`` of the
    rejected keys, ``mislabelled_relation`` as one of the keys whose map name the kill layout rejects and that
    are not rejected (over all signatures; the window is applied where silver reads them). The report lists the
    games and the mislabelled map names that touch the date window (every one without a window):

    - ``duplicates``: per game its keys, the rejected ones and the undecided ones;
    - ``mislabelled_maps``: the maps whose name the kill layout rejects, duplicate or not.
    """
    count_teams_among_clans = _team_name_rule()

    def in_window(match_date: date) -> bool:
        text = match_date.isoformat()
        return (match_date_start is None or text >= match_date_start) and (
            match_date_end is None or text <= match_date_end
        )

    layout_columns = ", ".join(("match_id", "map_partition", "map_name", *LAYOUT_FEATURE_COLUMNS))
    mislabelled = con.execute(
        f"""
SELECT layout.match_id, layout.map_partition, layout.map_name, layout.layout_map_name, dates.match_date
FROM ({map_layout_judgement_sql(f"(SELECT {layout_columns} FROM {signatures} WHERE x10 IS NOT NULL)")}) AS layout
JOIN {signatures} AS dates USING (match_id, map_partition)
WHERE layout.name_rejected
ORDER BY 1, 2
"""
    ).fetchall()
    name_rejected = {(row[0], row[1]) for row in mislabelled}

    shared = con.execute(
        f"""
WITH sequences AS (
    SELECT DISTINCT match_id, map_partition, kill_sequence
    FROM (SELECT match_id, map_partition, UNNEST(kill_sequences) AS kill_sequence FROM {signatures})
)
SELECT kill_sequence, match_id, map_partition
FROM sequences
WHERE kill_sequence IN (
    SELECT kill_sequence FROM sequences GROUP BY kill_sequence HAVING COUNT(*) > 1
)
"""
    ).fetchall()

    games = group_keys_by_game((sequence, (match_id, partition)) for sequence, match_id, partition in shared)

    rejected: List[MapKey] = []
    duplicates: List[Dict[str, Any]] = []
    for keys in games:
        recorded = _read_recorded_maps(con, signatures, keys, name_rejected, count_teams_among_clans)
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
