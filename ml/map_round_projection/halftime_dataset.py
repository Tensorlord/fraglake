"""Halftime dataset: Gold V2 to a map-level halftime table, a second-half round table and halftime rosters.

One row per decided CS2 map at the end of its first half.  Everything a later model may use as a feature is read
from rounds 1-12 only; the label and the second-half rounds are kept in columns and tables that say so.

Inputs (Gold V2 Delta tables, read through the shared lake access; the prefix is configuration)
-----------------------------------------------------------------------------------------------
* ``fact_map_outcome``: one row per team slot per map (``team_identity_key``): halves, final score, rounds played,
  ``map_decided``, map name and date.
* ``fact_team_round``: one row per team slot per round, keyed with the side id ``team_id`` (2 = T, 3 = CT; it flips
  at half time, the slot key does not): ``team_side``, ``round_won``, ``team_world_rank`` as stamped at build.
* ``fact_player_round``: one row per player per round; ``player_team_id`` is the same side id.

Rules
-----
* Team A of a map is the slot with the lower ``team_identity_key`` (byte order); team B is the other.  The
  orientation is a function of the two keys only.
* Halftime score: each slot's ``first_half_rounds_for``.
* A's second-half side: the side A played in the last round of the first half, switched by the shared side rule
  (``cs_platform_common.match_format.side_in_round`` at round 13).  No second-half row is read for it.
* World rank of a slot: ``team_world_rank`` of its first-half rounds, as stamped (null when never stamped; the
  value of the first round that has one).
* Label ``remaining_rounds`` R = ``rounds_played`` - 12, overtime included.  Together with ``a_final_rounds``,
  ``b_final_rounds``, ``a_won_map`` and ``overtime_played`` it describes the outcome and is never a feature.
* Second-half round table: A's rows of rounds 13 and later, with the side A played and whether A won the round.
* Halftime roster of a slot: the players that have a ``fact_player_round`` row in rounds 1-12 whose ``player_team_id``
  is the side id the slot held in that round.  A player who joins after round 12 is not in it.

Exclusions
----------
Each excluded map is counted once, under the first rule it fails, in this order:

1. ``not_two_team_slots``: ``fact_map_outcome`` does not hold exactly two rows with two distinct non-null keys;
2. ``first_half_not_12_rounds``: a slot did not play 12 first-half rounds, or the two halftime scores do not sum to 12;
3. ``map_not_decided``: a slot's ``map_decided`` is not 1;
4. ``illegal_final_score``: the two final scores are not a legal CS2 final score
   (``cs_platform_common.match_format.legal_final_score``), or they do not sum to the rounds played of both slots.

``snapshot`` names the highest Delta commit of every table read plus the bucket, so a result is tied to the data it
saw.  The lake endpoint, bucket, region and keys come from the OVH_S3_* contract through
``cs_platform_common.lake_access``; none enters a file, a hash or a log.
"""
from __future__ import annotations

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

import duckdb
import pyarrow as pa
from cs_platform_common.directory_publication import publish_directory
from cs_platform_common.lake_access import (DeltaLogMissingError, LakeSettings, LakeSettingsError, connect,
                                           delta_log_versions, scan_path, sql_string_literal)
from cs_platform_common.match_format import FIRST_SWAP_ROUND, REGULATION_HALF_ROUNDS, Side, legal_final_score, side_in_round

from .config import ProjectionConfig

GOLD_TABLES = ("fact_map_outcome", "fact_team_round", "fact_player_round")
# Key of the bucket name inside the snapshot (the other keys are Gold table names).
SNAPSHOT_BUCKET_KEY = "lake_bucket"
# Gold reads from the object store are latency bound (the duel extraction measured 190 s at 48 threads against
# 266 s at 12 on silver).
LAKE_READ_THREADS = 48
READ_EXTENSIONS = ("httpfs", "delta")
SNAPSHOT_EXTENSIONS = ("httpfs",)
# The Delta reader hangs for about three minutes on a dead endpoint; a bounded TCP check fails fast instead.
LAKE_PREFLIGHT_SECONDS = 10.0

EXCLUSION_RULES = ("not_two_team_slots", "first_half_not_12_rounds", "map_not_decided", "illegal_final_score")
TEAM_A = "A"
TEAM_B = "B"

DATASET_DIRECTORY = "datasets"
MANIFEST_FILE = "manifest.json"
MAPS_FILE = "maps.parquet"
SECOND_HALF_ROUNDS_FILE = "second_half_rounds.parquet"
ROSTERS_FILE = "rosters.parquet"

MAPS_SCHEMA = pa.schema([
    ("match_id", pa.int64()), ("map_partition", pa.int64()), ("match_date", pa.date32()), ("map_name", pa.string()),
    ("team_a_key", pa.string()), ("team_b_key", pa.string()),
    ("team_a_hltv_id", pa.int32()), ("team_b_hltv_id", pa.int32()),
    ("a_halftime_rounds", pa.int32()), ("b_halftime_rounds", pa.int32()),
    ("a_second_half_side", pa.string()),
    ("a_world_rank", pa.int32()), ("b_world_rank", pa.int32()),
    ("rounds_played", pa.int32()), ("remaining_rounds", pa.int32()),
    ("a_final_rounds", pa.int32()), ("b_final_rounds", pa.int32()),
    ("a_won_map", pa.bool_()), ("overtime_played", pa.bool_()),
])
SECOND_HALF_ROUNDS_SCHEMA = pa.schema([
    ("match_id", pa.int64()), ("map_partition", pa.int64()), ("round_num", pa.int32()),
    ("a_side", pa.string()), ("a_won", pa.bool_()),
])
ROSTERS_SCHEMA = pa.schema([
    ("match_id", pa.int64()), ("map_partition", pa.int64()), ("team", pa.string()), ("team_key", pa.string()),
    ("player_steam_id", pa.int64()), ("player_hltv_id", pa.int32()), ("first_half_rounds", pa.int32()),
])


class DatasetError(RuntimeError):
    """Gold V2, the lake credentials or the configuration cannot produce the halftime dataset."""


@dataclass(frozen=True)
class GoldSources:
    """Where the dataset reads from; tests inject an in-memory version.

    ``open_gold`` returns a DuckDB connection that exposes the ``GOLD_TABLES`` by name.  ``gold_snapshot`` names
    the current Delta version of every table (and the bucket) cheaply, without reading data; it is called first.
    """

    open_gold: Callable[[], duckdb.DuckDBPyConnection]
    gold_snapshot: Callable[[], Mapping[str, str]]


@dataclass(frozen=True)
class HalftimeDataset:
    """The three tables of one build, the exclusion counts and the data they came from.

    ``maps``: ``MAPS_SCHEMA``, one row per kept map ordered by ``match_id, map_partition``.
    ``second_half_rounds``: ``SECOND_HALF_ROUNDS_SCHEMA``, team A's rounds 13 and later.
    ``rosters``: ``ROSTERS_SCHEMA``, one row per slot and halftime player.
    ``exclusions``: map count per rule of ``EXCLUSION_RULES``.
    """

    maps: pa.Table
    second_half_rounds: pa.Table
    rosters: pa.Table
    maps_read: int
    exclusions: Mapping[str, int]
    snapshot: Mapping[str, str]
    snapshot_id: str
    config_hash: str


def snapshot_id(snapshot: Mapping[str, str]) -> str:
    """The snapshot as one stable string: ``key=value`` pairs in key order."""
    return ";".join(f"{key}={snapshot[key]}" for key in sorted(snapshot))


# --------------------------------------------------------------------------- sources


def lake_sources(config: ProjectionConfig, lake: LakeSettings, *,
                 connect_lake: Callable[..., Any] = connect) -> GoldSources:
    """Production sources: the Gold V2 Delta tables in the object store.

    Endpoint, bucket and region come from ``lake`` (the OVH_S3_* contract), not from the configuration.
    ``connect_lake`` replaces the DuckDB connection builder in tests.
    """
    try:
        root = scan_path(lake, config.data.gold_prefix)
    except ValueError as exc:
        raise DatasetError(f"data.gold_prefix is not a usable bucket path: {exc}") from exc

    def connection(extensions: tuple[str, ...]) -> duckdb.DuckDBPyConnection:
        return connect_lake(lake, extensions=extensions, threads=LAKE_READ_THREADS,
                            preflight_timeout_seconds=LAKE_PREFLIGHT_SECONDS)

    def open_gold() -> duckdb.DuckDBPyConnection:
        opened = connection(READ_EXTENSIONS)
        for table in GOLD_TABLES:
            opened.execute(f"CREATE VIEW {table} AS SELECT * FROM delta_scan({sql_string_literal(f'{root}/{table}')})")
        return opened

    def gold_snapshot() -> Mapping[str, str]:
        # The snapshot only lists object names, so the Delta reader is not loaded.
        opened = connection(SNAPSHOT_EXTENSIONS)
        try:
            versions = delta_log_versions(opened, root, GOLD_TABLES)
        except DeltaLogMissingError as exc:
            raise DatasetError(f"Gold table {exc.table} has no Delta log under {exc.root}.") from exc
        else:
            return {SNAPSHOT_BUCKET_KEY: lake.bucket, **versions}
        finally:
            opened.close()

    return GoldSources(open_gold, gold_snapshot)


def sources_from_environment(config: ProjectionConfig, environ: Mapping[str, str]) -> GoldSources:
    """Lake sources from the OVH_S3_* variables of ``environ``; a missing or malformed one raises before any read."""
    try:
        lake = LakeSettings.from_environment(environ)
    except LakeSettingsError as exc:
        raise DatasetError(str(exc)) from exc
    return lake_sources(config, lake)


# --------------------------------------------------------------------------- build


def _classify(slots: list[dict[str, Any]]) -> str | None:
    """The first exclusion rule the two or more slot rows of one map fail, or None when the map is kept."""
    keys = [slot["team_identity_key"] for slot in slots]
    if len(slots) != 2 or None in keys or keys[0] == keys[1]:
        return EXCLUSION_RULES[0]
    first, second = slots
    halves = (first["first_half_rounds_played"], second["first_half_rounds_played"])
    scores = (first["first_half_rounds_for"], second["first_half_rounds_for"])
    if halves != (REGULATION_HALF_ROUNDS, REGULATION_HALF_ROUNDS) or None in scores \
            or sum(scores) != REGULATION_HALF_ROUNDS:
        return EXCLUSION_RULES[1]
    if first["map_decided"] != 1 or second["map_decided"] != 1:
        return EXCLUSION_RULES[2]
    finals = (first["rounds_for"], second["rounds_for"])
    played = (first["rounds_played"], second["rounds_played"])
    if None in finals or played[0] != played[1] or sum(finals) != played[0] \
            or not legal_final_score(finals[0], finals[1]):
        return EXCLUSION_RULES[3]
    return None


# The slot columns the map rules read; ``MAP_SLOTS_QUERY`` selects them from Gold V2 ``fact_map_outcome`` (callers
# may append a WHERE clause).
MAP_SLOT_COLUMNS = ("match_id", "map_partition", "team_identity_key", "match_date", "map_name", "team_hltv_id",
                    "first_half_rounds_for", "first_half_rounds_played", "rounds_for", "rounds_played",
                    "overtime_played", "map_decided")
MAP_SLOTS_QUERY = f"SELECT {', '.join(MAP_SLOT_COLUMNS)} FROM fact_map_outcome"


def map_slots_by_map(cursor: Any) -> dict[tuple[int, int], list[dict[str, Any]]]:
    """Group the slot rows of an executed cursor (columns ``MAP_SLOT_COLUMNS``) by ``(match_id, map_partition)``,
    slots ordered by ``team_identity_key`` within a map."""
    names = [column[0] for column in cursor.description]
    maps: dict[tuple[int, int], list[dict[str, Any]]] = {}
    for row in cursor.fetchall():
        slot = dict(zip(names, row))
        maps.setdefault((slot["match_id"], slot["map_partition"]), []).append(slot)
    for slots in maps.values():
        slots.sort(key=lambda slot: (slot["team_identity_key"] is None, slot["team_identity_key"] or ""))
    return maps


def select_decided_maps(all_maps: Mapping[tuple[int, int], list[dict[str, Any]]]
                        ) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Apply the exclusion rules: the kept maps (map-level columns, ordered by ``match_id, map_partition``) and the
    count of excluded maps per rule of ``EXCLUSION_RULES``."""
    exclusions = dict.fromkeys(EXCLUSION_RULES, 0)
    kept: list[dict[str, Any]] = []
    for slots in all_maps.values():
        rule = _classify(slots)
        if rule is None:
            kept.append(_kept_map(slots))
        else:
            exclusions[rule] += 1
    kept.sort(key=lambda row: (row["match_id"], row["map_partition"]))
    return kept, exclusions


def _read_map_slots(connection: duckdb.DuckDBPyConnection) -> dict[tuple[int, int], list[dict[str, Any]]]:
    return map_slots_by_map(connection.execute(
        f"SELECT {', '.join(MAP_SLOT_COLUMNS)} FROM map_slots ORDER BY match_id, map_partition, team_identity_key"))


def _kept_map(slots: list[dict[str, Any]]) -> dict[str, Any]:
    """The map-level columns of a kept map from its two slot rows, oriented by key."""
    a, b = sorted(slots, key=lambda slot: slot["team_identity_key"])
    remaining = a["rounds_played"] - REGULATION_HALF_ROUNDS
    return {"match_id": a["match_id"], "map_partition": a["map_partition"], "match_date": a["match_date"],
            "map_name": a["map_name"], "team_a_key": a["team_identity_key"], "team_b_key": b["team_identity_key"],
            "team_a_hltv_id": a["team_hltv_id"], "team_b_hltv_id": b["team_hltv_id"],
            "a_halftime_rounds": a["first_half_rounds_for"], "b_halftime_rounds": b["first_half_rounds_for"],
            "rounds_played": a["rounds_played"], "remaining_rounds": remaining,
            "a_final_rounds": a["rounds_for"], "b_final_rounds": b["rounds_for"],
            "a_won_map": a["rounds_for"] > b["rounds_for"], "overtime_played": bool(a["overtime_played"])}


# The three Gold tables are read once each, concurrently, into local tables holding only the columns used; every
# later query runs on them.  Reading each table once (the first design queried the object store four times) is what
# the build time depends on.  Player rows are cut to the first half here, so no later player row is even loaded.
_LOCAL_TABLES = {
    "map_slots": (
        "SELECT match_id, map_partition, team_identity_key, match_date, map_name, team_hltv_id, "
        "first_half_rounds_for, first_half_rounds_played, rounds_for, rounds_played, overtime_played, map_decided "
        "FROM fact_map_outcome", False),
    "team_rounds": (
        "SELECT match_id, map_partition, round_num, team_id, team_identity_key, team_side, team_world_rank, "
        "round_won FROM fact_team_round", False),
    "player_rounds": (
        "SELECT match_id, map_partition, round_num, player_steam_id, player_hltv_id, player_team_id "
        "FROM fact_player_round WHERE round_num <= ?", True),
}


def _load_local_tables(connection: duckdb.DuckDBPyConnection) -> None:
    def load(item: tuple[str, tuple[str, bool]]) -> None:
        name, (query, first_half_only) = item
        cursor = connection.cursor()
        try:
            cursor.execute(f"CREATE TABLE {name} AS {query}", [REGULATION_HALF_ROUNDS] if first_half_only else [])
        finally:
            cursor.close()

    with ThreadPoolExecutor(max_workers=len(_LOCAL_TABLES)) as pool:
        list(pool.map(load, _LOCAL_TABLES.items()))


# First-half facts per slot; the filter keeps every later round out of the query.
_FIRST_HALF_SLOT_SQL = """
SELECT t.match_id, t.map_partition, t.team_identity_key,
       arg_max(t.team_side, t.round_num) AS last_side,
       arg_min(t.team_world_rank, t.round_num) FILTER (WHERE t.team_world_rank IS NOT NULL) AS world_rank
FROM team_rounds t
JOIN kept_maps k ON t.match_id = k.match_id AND t.map_partition = k.map_partition
WHERE t.round_num <= ?
GROUP BY t.match_id, t.map_partition, t.team_identity_key
"""
_SECOND_HALF_ROUNDS_SQL = """
SELECT t.match_id, t.map_partition, t.round_num, t.team_side AS a_side, t.round_won = 1 AS a_won
FROM team_rounds t
JOIN kept_maps k ON t.match_id = k.match_id AND t.map_partition = k.map_partition
                AND t.team_identity_key = k.team_a_key
WHERE t.round_num > ?
ORDER BY t.match_id, t.map_partition, t.round_num
"""
_ROSTER_SQL = """
SELECT p.match_id, p.map_partition,
       CASE WHEN t.team_identity_key = k.team_a_key THEN 'A' ELSE 'B' END AS team,
       t.team_identity_key AS team_key, p.player_steam_id,
       max(p.player_hltv_id) AS player_hltv_id, count(*) AS first_half_rounds
FROM player_rounds p
JOIN team_rounds t ON t.match_id = p.match_id AND t.map_partition = p.map_partition
                      AND t.round_num = p.round_num AND t.team_id = p.player_team_id
JOIN kept_maps k ON p.match_id = k.match_id AND p.map_partition = k.map_partition
WHERE p.round_num <= ? AND p.player_steam_id IS NOT NULL
GROUP BY p.match_id, p.map_partition, team, t.team_identity_key, p.player_steam_id
ORDER BY p.match_id, p.map_partition, team, p.player_steam_id
"""


def _second_half_side(first_half_side: str | None) -> str | None:
    """The side held in round 13 by a team that held ``first_half_side`` at the end of the first half."""
    if first_half_side not in (Side.CT.value, Side.T.value):
        return None
    return side_in_round(Side(first_half_side), FIRST_SWAP_ROUND).value


def build_halftime_dataset(config: ProjectionConfig, sources: GoldSources) -> HalftimeDataset:
    """Read Gold V2 and return the halftime tables, the exclusion counts and the snapshot id."""
    snapshot = dict(sources.gold_snapshot())
    connection = sources.open_gold()
    try:
        _load_local_tables(connection)
        all_maps = _read_map_slots(connection)
        kept, exclusions = select_decided_maps(all_maps)

        key_schema = pa.schema([("match_id", pa.int64()), ("map_partition", pa.int64()),
                                ("team_a_key", pa.string()), ("team_b_key", pa.string())])
        connection.register("kept_maps", pa.Table.from_pylist(
            [{name: row[name] for name in key_schema.names} for row in kept], schema=key_schema))
        slot_facts = {(row[0], row[1], row[2]): (row[3], row[4]) for row in
                      connection.execute(_FIRST_HALF_SLOT_SQL, [REGULATION_HALF_ROUNDS]).fetchall()}
        for row in kept:
            side, rank_a = slot_facts.get((row["match_id"], row["map_partition"], row["team_a_key"]), (None, None))
            row["a_second_half_side"] = _second_half_side(side)
            row["a_world_rank"] = rank_a
            row["b_world_rank"] = slot_facts.get((row["match_id"], row["map_partition"], row["team_b_key"]),
                                                 (None, None))[1]
        second_half = connection.execute(_SECOND_HALF_ROUNDS_SQL, [REGULATION_HALF_ROUNDS]).fetch_arrow_table()
        rosters = connection.execute(_ROSTER_SQL, [REGULATION_HALF_ROUNDS]).fetch_arrow_table()
    finally:
        connection.close()

    return HalftimeDataset(
        maps=pa.Table.from_pylist(kept, schema=MAPS_SCHEMA),
        second_half_rounds=second_half.cast(SECOND_HALF_ROUNDS_SCHEMA),
        rosters=rosters.cast(ROSTERS_SCHEMA),
        maps_read=len(all_maps), exclusions=exclusions, snapshot=snapshot, snapshot_id=snapshot_id(snapshot),
        config_hash=config.config_hash)


# --------------------------------------------------------------------------- output


def write_dataset(config: ProjectionConfig, dataset: HalftimeDataset) -> Path:
    """Write the three tables and a manifest to ``<experiment_location>/datasets/<config_hash>``, replacing it."""
    import pyarrow.parquet as pq

    final = Path(config.output.experiment_location) / DATASET_DIRECTORY / dataset.config_hash

    def write(staging: Path) -> None:
        metadata = {b"config_hash": dataset.config_hash.encode(), b"data_snapshot": dataset.snapshot_id.encode()}
        for name, table in ((MAPS_FILE, dataset.maps), (SECOND_HALF_ROUNDS_FILE, dataset.second_half_rounds),
                            (ROSTERS_FILE, dataset.rosters)):
            pq.write_table(table.replace_schema_metadata({**(table.schema.metadata or {}), **metadata}),
                           staging / name)
        manifest = {"config_hash": dataset.config_hash, "data_snapshot": dataset.snapshot_id,
                    "snapshot": dict(dataset.snapshot), "config": config.to_dict(),
                    "maps_read": dataset.maps_read, "maps_kept": dataset.maps.num_rows,
                    "exclusions": dict(dataset.exclusions),
                    "files": [MAPS_FILE, SECOND_HALF_ROUNDS_FILE, ROSTERS_FILE]}
        (staging / MANIFEST_FILE).write_text(json.dumps(manifest, sort_keys=True, indent=2), encoding="utf-8")

    return publish_directory(final, write)


def dataset_fingerprint(dataset: HalftimeDataset) -> str:
    """Content hash of the three tables (order-stable: the tables are written in key order)."""
    digest = hashlib.sha256()
    for table in (dataset.maps, dataset.second_half_rounds, dataset.rosters):
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table.combine_chunks())
        digest.update(sink.getvalue().to_pybytes())
    return digest.hexdigest()
