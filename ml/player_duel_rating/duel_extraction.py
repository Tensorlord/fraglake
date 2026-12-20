"""Duel extraction: silver kill events to a compact, cached duel table.

One pass over silver ``kill_events`` (plus one read each of ``round_events``,
``match_metadata``, ``team_states`` and ``dq_rejected_maps``, and, for the armour and blindness features,
``damage_events`` and ``flash_events``) turns every kill that is a real aim duel into a row, applies the context features selected in the
configuration, and attaches to every player-map the player's team HLTV id and the
team's world rank as of the match date.  The result is cached on disk; a repeated
call with the same data snapshot and the same extraction settings reads the cache and
never touches silver.

Extraction rule (accepted for the epic, evidence in the plan and the silver README)
-----------------------------------------------------------------------------------
* Rounds exist only if silver ``round_events`` has them (no warm-up round 0).
* A *round instance* is ``(match_id, map_partition, round_num, round_start_tick)``: the
  parser keeps the same ``round_num`` when a round is replayed or restarted.  The final
  instance (``round_start_tick = round_events.start_tick``) is kept; earlier instances
  are kept only for rounds after live round 1 (aborted mid-match attempts) and dropped
  before it (pre-live attempts).
* Everything in an instance up to the last restore burst (5 or more suicides at one
  tick, the backup restore) is dropped.
* A kill needs ``tick >= round_start_tick``; there is no upper bound.  Kills after the
  round ended are kept and flagged ``round_decided`` (or dropped, per configuration).
* The last death of each victim in an instance is the one that counts.
* Maps in ``dq_rejected_maps`` (any reason) and maps with a ``round_events`` row flagged ``map_incomplete`` are
  excluded, as Gold v2 excludes them.
* Only then do the duel filters apply: no suicide, team kill, ``World`` weapon, round-1
  knife kill or configured excluded weapon.  Dead players of every kind still count for
  the alive numbers of the instance.

Feature orientation
-------------------
**A context feature must be fixed before the duel's outcome and defined identically for both players.**
Every context feature is stated from the killer's side and is *antisymmetric*: describing the same duel from
the victim's side (players exchanged, with their side, armour, blindness and weapons) negates it exactly.  The
fit adds ``x . beta`` to the killer-minus-victim strength, so a feature that kept its sign on exchange, or that
was read after the duel's own damage, would only ever push every observed win up.  Silver's kill row records
the state at the kill tick, which is already after the duel's damage; the features below therefore rebuild the
state before the exchange from ``damage_events`` and ``flash_events`` of the same round instance.
``test_player_duel_rating_extraction.py`` enforces the rule with a swap test over every feature.

* ``equipment_difference``: price of the killer's best gun in inventory minus the price of the victim's best
  gun in inventory (thousands of dollars; both sides read the same way, not the kill weapon).
* ``armor_difference``: killer minus victim *pre-duel* armour, in units of 100.  A player's pre-duel armour is
  the armour at the kill tick plus the armour damage the other duel participant dealt to him in the same round
  instance from the instance start up to the kill tick, capped at 100.  Armour damage from third players stays
  lost: a player weakened before the duel is described as weakened.
* ``alive_difference``: killer minus victim, players alive just before the death.
* ``side_map:<map>``: +1 when the killer plays CT on that map, -1 for T, 0 on other maps.
* ``is_bomb_planted``: +1 / -1 for a CT / T killer after the plant, else 0 (CT advantage on the
  planted bomb).
* ``blindness_difference``: killer blind minus victim blind, 1 or 0 each.  A player is blind when a flash event of
  the same round instance started at or before the kill's game time and its duration has not ended by then.  No
  side sign.
* ``round_decided``: +1 when the killer's side won the round and the kill came after the round
  ended, -1 when the victim's side won it, else 0 (and 0 when the winner is unknown).

There is no helmet feature: silver holds no helmet value from before the duel (the helmet at the kill is already
gone for every zero-armour victim).

``killer_is_ct`` is always present so a consumer can build further side interactions.

Secrets and location: the lake (endpoint, bucket, region, keys) comes from the OVH_S3_* contract through
``cs_platform_common.lake_access``; the team rankings database credentials come from the environment
mapping the command line hands in.  Neither has a fallback, and none enters a file, a cache key or a log.
The bucket is not part of the configuration; the data snapshot carries it (see ``lake_sources``).
"""
from __future__ import annotations

import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping

import duckdb
import numpy as np
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from cs_platform_common.directory_publication import publish_directory
from cs_platform_common.lake_access import (DeltaLogMissingError, LakeSettings, connect, delta_log_versions, scan_path,
                                           sql_string_literal)
from cs_platform_common.weapon_prices import UNPRICED, price_of
from psycopg import sql as pg_sql

from .config import CONTEXT_FEATURE_NAMES, DuelRatingConfig, TeamRankingsConfig

# Bump when the extraction rules or the output layout change: it invalidates every cache.
# 3: weapon prices come from cs_platform_common.weapon_prices (verified); M4A4, FAMAS, MP7,
# MP5-SD and PP-Bizon were priced higher before, which changes equipment_difference.
# 4: context features fixed before the duel's outcome: pre-duel armour from damage_events, blindness
# difference from flash_events, best gun in inventory on both sides, helmet_difference and attacker_blind removed.
# 5: a map in dq_rejected_maps is excluded whatever its rejection reason, as Gold v2 excludes it; before,
# only blank_clan_identity maps were, so mislabelled_map_name maps fed side_map with a wrong map name.
# 6: a map with any round_events row flagged map_incomplete is excluded, as Gold v2 excludes it
# (gold_rejected_maps_keys); before, incomplete maps fed the duels (and so the map results and team ranks).
EXTRACTION_RULES_VERSION = 6

SILVER_TABLES = ("kill_events", "round_events", "match_metadata", "team_states", "dq_rejected_maps",
                 "damage_events", "flash_events")
RESTORE_BURST_MIN_SUICIDES = 5
PLAYERS_PER_SIDE = 5
SIDE_ID_T = 2
SIDE_ID_CT = 3
# Silver reads from the object store are latency bound; T1 measured 266 s at 12 threads and 190 s at 48.
LAKE_READ_THREADS = 48
READ_EXTENSIONS = ("httpfs", "delta")
SNAPSHOT_EXTENSIONS = ("httpfs",)
DATABASE_CONNECT_TIMEOUT_SECONDS = 10
# The Delta reader hangs for about three minutes on a dead endpoint; a bounded TCP check fails fast instead.
LAKE_PREFLIGHT_SECONDS = 10.0
# Key of the bucket name inside the silver snapshot (the other keys are silver table names).
SNAPSHOT_BUCKET_KEY = "lake_bucket"
CACHE_DIRECTORY = "duel_cache"
MANIFEST_FILE = "manifest.json"
DUEL_TABLE_FILE = "duels.parquet"
PLAYER_TABLE_FILE = "players.parquet"
PLAYER_MAP_TABLE_FILE = "player_maps.parquet"
MAP_RESULT_TABLE_FILE = "map_results.parquet"

DATABASE_USER_VARIABLE = "PLATFORM_PG_USER"
DATABASE_PASSWORD_VARIABLE = "PLATFORM_PG_PASSWORD"

# The guns the equipment difference compares, by canonical silver name: pistols, SMGs, heavy weapons, rifles
# and the Zeus.  Their prices come from ``cs_platform_common.weapon_prices``.  Any other item (knife, grenades,
# armour, defuse kit, unknown names) counts as 0 here by design: the feature is the price gap between the
# killer's weapon and the victim's best gun, and the duel configuration excludes grenade and C4 kills.
PRICED_WEAPON_NAMES = (
    "Glock-18", "USP-S", "P2000", "Dual Berettas", "P250", "Tec-9", "Five-SeveN", "CZ75 Auto", "R8 Revolver",
    "Desert Eagle", "MAC-10", "MP9", "MP7", "MP5-SD", "UMP-45", "PP-Bizon", "P90", "Nova", "Sawed-Off", "MAG-7",
    "XM1014", "Negev", "M249", "SSG 08", "Galil AR", "FAMAS", "AK-47", "M4A1", "M4A4", "SG 553", "AUG", "AWP",
    "G3SG1", "SCAR-20", "Zeus x27")


def gun_prices() -> dict[str, int]:
    """Buy price in dollars of every gun in ``PRICED_WEAPON_NAMES``, keyed by lower-case name (SQL matches on it)."""
    prices: dict[str, int] = {}
    for name in PRICED_WEAPON_NAMES:
        price = price_of(name)
        if price is UNPRICED:
            raise ExtractionError(f"weapon {name!r} has no buy price in cs_platform_common.weapon_prices.")
        prices[name.lower()] = price
    return prices


PRICE_UNIT = 1000.0
ARMOR_UNIT = 100.0
ARMOR_CAP = 100

SIDE_MAP_PREFIX = "side_map:"
KILLER_SIDE_COLUMN = "killer_is_ct"


class ExtractionError(RuntimeError):
    """Silver, the rankings or the configuration cannot produce a duel table."""


# --------------------------------------------------------------------------- sources


@dataclass(frozen=True)
class DatabaseCredentials:
    user: str = field(repr=False)
    password: str = field(repr=False)


def _required_variable(env: Mapping[str, str], name: str) -> str:
    value = env.get(name)
    if not value:
        raise ExtractionError(f"{name} is not set; credentials come from the secret store, there is no fallback.")
    return value


def database_credentials_from_environment(env: Mapping[str, str]) -> DatabaseCredentials:
    """Rankings database user and password from ``env`` (the caller decides which mapping; no fallback)."""
    return DatabaseCredentials(_required_variable(env, DATABASE_USER_VARIABLE),
                               _required_variable(env, DATABASE_PASSWORD_VARIABLE))


@dataclass(frozen=True)
class DuelSources:
    """Where the extraction reads from; tests inject in-memory versions of all three.

    ``open_silver`` returns a DuckDB connection that exposes the ``SILVER_TABLES`` by name and is
    called only when the cache cannot answer.  ``silver_snapshot`` names the current version of
    every silver table cheaply, without reading data.  ``team_rankings`` returns the ranking
    snapshots (columns ``ranking_key``, ``snapshot_date``, ``hltv_team_id``, ``hltv_world_rank``).
    """

    open_silver: Callable[[], duckdb.DuckDBPyConnection]
    silver_snapshot: Callable[[], Mapping[str, str]]
    team_rankings: Callable[[], pa.Table]


def read_team_rankings(location: TeamRankingsConfig, credentials: DatabaseCredentials) -> pa.Table:
    """Read the whole team rankings table through a read-only connection."""
    query = pg_sql.SQL("SELECT ranking_key, snapshot_date, hltv_team_id, hltv_world_rank FROM {}.{}").format(
        pg_sql.Identifier(location.schema), pg_sql.Identifier(location.table))
    with psycopg.connect(host=location.host, port=location.port, dbname=location.database,
                         user=credentials.user, password=credentials.password,
                         options="-c default_transaction_read_only=on",
                         connect_timeout=DATABASE_CONNECT_TIMEOUT_SECONDS) as connection:
        rows = connection.execute(query).fetchall()
    columns = list(zip(*rows)) if rows else [(), (), (), ()]
    return pa.table({"ranking_key": pa.array(columns[0], pa.int64()),
                     "snapshot_date": pa.array(columns[1], pa.date32()),
                     "hltv_team_id": pa.array(columns[2], pa.int64()),
                     "hltv_world_rank": pa.array(columns[3], pa.int64())})


def lake_sources(config: DuelRatingConfig, lake: LakeSettings, database: DatabaseCredentials, *,
                 connect_lake: Callable[..., Any] = connect) -> DuelSources:
    """Production sources: silver Delta tables in the object store, rankings in Postgres.

    Endpoint, bucket and region come from ``lake`` (the OVH_S3_* contract), not from the configuration.  The
    bucket is the identity of the data, so the snapshot carries it (``SNAPSHOT_BUCKET_KEY``) and a cache built
    from one bucket is never reused for another.  ``connect_lake`` replaces the DuckDB connection builder in tests.
    """
    try:
        root = scan_path(lake, config.data.silver_prefix)
    except ValueError as exc:
        raise ExtractionError(f"data.silver_prefix is not a usable bucket path: {exc}") from exc

    def connection(extensions: tuple[str, ...]) -> duckdb.DuckDBPyConnection:
        return connect_lake(lake, extensions=extensions, threads=LAKE_READ_THREADS,
                            preflight_timeout_seconds=LAKE_PREFLIGHT_SECONDS)

    def open_silver() -> duckdb.DuckDBPyConnection:
        opened = connection(READ_EXTENSIONS)
        for table in SILVER_TABLES:
            opened.execute(f"CREATE VIEW {table} AS SELECT * FROM delta_scan({sql_string_literal(f'{root}/{table}')})")
        return opened

    def silver_snapshot() -> Mapping[str, str]:
        # The snapshot only lists object names, so the Delta reader is not loaded.
        opened = connection(SNAPSHOT_EXTENSIONS)
        try:
            versions = delta_log_versions(opened, root, SILVER_TABLES)
        except DeltaLogMissingError as exc:
            raise ExtractionError(f"silver table {exc.table} has no Delta log under {exc.root}.") from exc
        else:
            return {SNAPSHOT_BUCKET_KEY: lake.bucket, **versions}
        finally:
            opened.close()

    return DuelSources(open_silver, silver_snapshot, lambda: read_team_rankings(config.data.team_rankings, database))


# --------------------------------------------------------------------------- identity


def extraction_settings(config: DuelRatingConfig) -> dict[str, Any]:
    """The configuration fields that decide the duel table, and nothing else.

    Included: the silver prefix, the rankings identity (database, schema, table), the window, the excluded
    weapons, the post-round policy, the context features and a digest of the gun price table.  Excluded: where
    the same data is reached from (rankings host and port) and every fit, ranking, evaluation and output
    setting, so a fit-only change reuses the cache.  The lake endpoint and bucket are not configuration any
    more: the endpoint is only a route, and the bucket enters the cache key through the data snapshot
    (``lake_sources``), not through this hash.
    """
    data = config.data
    return {
        "rules_version": EXTRACTION_RULES_VERSION,
        "data": {"silver_prefix": data.silver_prefix,
                 "excluded_weapons": sorted({weapon.lower() for weapon in data.excluded_weapons}),
                 "window_start": data.window_start, "window_end": data.window_end,
                 "post_round_kills": data.post_round_kills,
                 "team_rankings": {"database": data.team_rankings.database, "schema": data.team_rankings.schema,
                                   "table": data.team_rankings.table}},
        "model": {"context_features": list(config.model.context_features)},
        "weapon_prices": gun_prices(),
    }


def _digest(payload: Any) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def extraction_hash(config: DuelRatingConfig) -> str:
    return _digest(extraction_settings(config))


def rankings_fingerprint(rankings: pa.Table) -> str:
    """Content hash of the rankings table, independent of row order and of the source's integer widths."""
    canonical = pa.schema([("ranking_key", pa.int64()), ("snapshot_date", pa.date32()),
                           ("hltv_team_id", pa.int64()), ("hltv_world_rank", pa.int64())])
    ordered = rankings.select(canonical.names).cast(canonical).sort_by(
        [("hltv_team_id", "ascending"), ("snapshot_date", "ascending"), ("ranking_key", "ascending")])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, canonical) as writer:
        writer.write_table(ordered.combine_chunks())
    return hashlib.sha256(sink.getvalue().to_pybytes()).hexdigest()


# --------------------------------------------------------------------------- result


@dataclass(frozen=True)
class DuelExtraction:
    """The three tables of one extraction plus how it was obtained.

    ``duels``: killer_idx, victim_idx (int32, index into ``players``), day (int32, days since 1970-01-01),
    match_id, map_partition, round_num, killer_is_ct, then one float32 column per name in ``feature_names``.
    ``players``: player_idx, steam_id, hltv_id, name, first_match_date, first_match_day, first_team_hltv_id,
    first_team_rank (null = no ranked team at the first match).
    ``player_maps``: match_id, map_partition, player_idx, day, team_hltv_id, team_rank (nulls when unknown).
    ``map_results``: match_id, map_partition, winner_team_hltv_id - the team that won more rounds of the map
    (rounds are attributed to a team through the round's winning side and the team that held that side);
    maps with a tie, an unknown winner side or no team on the winning side have no row.
    """

    duels: pa.Table
    players: pa.Table
    player_maps: pa.Table
    map_results: pa.Table
    feature_names: tuple[str, ...]
    stats: Mapping[str, Any]
    snapshot_id: str
    extraction_hash: str
    from_cache: bool

    def feature_matrix(self) -> np.ndarray:
        """Features as a (duels, features) float32 matrix in ``feature_names`` order."""
        if not self.feature_names:
            return np.zeros((self.duels.num_rows, 0), dtype=np.float32)
        return np.column_stack([self.duels.column(name).to_numpy() for name in self.feature_names]).astype(np.float32)


# --------------------------------------------------------------------------- SQL


def _price_map_sql() -> str:
    return "MAP {" + ", ".join(f"{sql_string_literal(name)}: {price}" for name, price in gun_prices().items()) + "}"


# Pass columns each feature needs from kill_events and the expression that computes it on the duel rows.
_BEST_PRICE = ("coalesce(list_max(list_transform(map_keys(k.{column}), "
               "x -> coalesce(element_at(PRICES, lower(x))[1], 0))), 0)")
_PASS_COLUMNS: dict[str, tuple[str, ...]] = {
    "equipment_difference": (
        _BEST_PRICE.format(column="killer_inventory_snapshot_name") + " AS killer_best_price",
        _BEST_PRICE.format(column="victim_inventory_snapshot_name") + " AS victim_best_price"),
    "armor_difference": ("coalesce(k.killer_armor, 0) AS killer_armor", "coalesce(k.victim_armor, 0) AS victim_armor"),
    "side_map": (),
    "alive_difference": (),
    "blindness_difference": ("k.game_time AS kill_game_time",),
    "is_bomb_planted": ("coalesce(k.is_bomb_planted, false) AS is_bomb_planted",),
    "round_decided": (),
}
_KILLER_SIDE_SIGN = "(CASE d.killer_team WHEN 'CT' THEN 1 ELSE -1 END)"
_FEATURE_EXPRESSIONS: dict[str, str] = {
    "equipment_difference": f"CAST((d.killer_best_price - d.victim_best_price) / {PRICE_UNIT} AS FLOAT)",
    "armor_difference": (
        f"CAST((least({ARMOR_CAP}, d.killer_armor + coalesce(a.armor_dealt_by_victim, 0)) - "
        f"least({ARMOR_CAP}, d.victim_armor + coalesce(a.armor_dealt_by_killer, 0))) / {ARMOR_UNIT} AS FLOAT)"),
    "alive_difference": "CAST(CASE WHEN d.alive_valid THEN d.killer_alive - d.victim_alive ELSE 0 END AS FLOAT)",
    "blindness_difference": ("CAST(CAST(coalesce(b.killer_blind, false) AS INTEGER) - "
                             "CAST(coalesce(b.victim_blind, false) AS INTEGER) AS FLOAT)"),
    "is_bomb_planted": "CAST(CASE WHEN d.is_bomb_planted THEN " + _KILLER_SIDE_SIGN + " ELSE 0 END AS FLOAT)",
    "round_decided": ("CAST(CASE WHEN d.round_decided AND d.round_winner IN ('CT', 'T') "
                      "THEN (CASE WHEN d.killer_team = d.round_winner THEN 1 ELSE -1 END) ELSE 0 END AS FLOAT)"),
}

_SCOPE_SQL = """
CREATE OR REPLACE TEMP TABLE rounds AS
SELECT match_id, map_partition, round_num, start_tick, end_tick, winner_team
FROM round_events
WHERE {window}
QUALIFY row_number() OVER (PARTITION BY match_id, map_partition, round_num ORDER BY start_tick DESC) = 1;

CREATE OR REPLACE TEMP TABLE live_round_one AS
SELECT match_id, map_partition, start_tick AS live_start FROM rounds WHERE round_num = 1;

CREATE OR REPLACE TEMP TABLE rejected AS
SELECT DISTINCT match_id, map_partition FROM dq_rejected_maps
UNION
SELECT DISTINCT match_id, map_partition FROM round_events WHERE coalesce(map_incomplete, false) AND {window};

CREATE OR REPLACE TEMP TABLE maps AS
SELECT match_id, map_partition, any_value(map_name) AS map_name, any_value(team1_hltv_id) AS team1_hltv_id,
       any_value(team2_hltv_id) AS team2_hltv_id
FROM match_metadata WHERE {window}
GROUP BY match_id, map_partition;
"""

_KILLS_SQL = """
CREATE OR REPLACE TEMP TABLE kills AS
SELECT k.match_date, k.match_id, k.map_partition, k.round_num, k.tick, k.event_id, k.round_start_tick,
       k.killer_steam_id, k.victim_steam_id, k.killer_name, k.victim_name, k.killer_hltv_id, k.victim_hltv_id,
       k.killer_team, k.victim_team, k.weapon,
       coalesce(k.is_suicide, false) AS is_suicide, coalesce(k.is_team_kill, false) AS is_team_kill,
       {pass_columns}
       r.start_tick AS round_start, r.end_tick AS round_end, r.winner_team AS round_winner, l.live_start
FROM kill_events AS k
JOIN rounds AS r ON r.match_id = k.match_id AND r.map_partition = k.map_partition AND r.round_num = k.round_num
LEFT JOIN live_round_one AS l ON l.match_id = k.match_id AND l.map_partition = k.map_partition
ANTI JOIN rejected AS x ON x.match_id = k.match_id AND x.map_partition = k.map_partition
WHERE {window};
"""

_RULE_SQL = """
CREATE OR REPLACE TEMP TABLE bursts AS
SELECT match_id, map_partition, round_num, round_start_tick, max(tick) AS last_burst
FROM (SELECT match_id, map_partition, round_num, round_start_tick, tick
      FROM kills WHERE is_suicide
      GROUP BY match_id, map_partition, round_num, round_start_tick, tick
      HAVING count(*) >= {burst_min})
GROUP BY match_id, map_partition, round_num, round_start_tick;

CREATE OR REPLACE TEMP TABLE deaths AS
SELECT k.*, (k.round_start_tick = k.round_start) AS final_instance
FROM kills AS k
LEFT JOIN bursts AS b ON b.match_id = k.match_id AND b.map_partition = k.map_partition
     AND b.round_num = k.round_num AND b.round_start_tick = k.round_start_tick
WHERE k.victim_steam_id IS NOT NULL
  AND k.tick >= k.round_start_tick
  AND k.tick > coalesce(b.last_burst, -1)
  AND (k.round_start_tick = k.round_start OR (k.round_num > 1 AND k.round_start_tick >= k.live_start))
QUALIFY row_number() OVER (
    PARTITION BY k.match_id, k.map_partition, k.round_num, k.round_start_tick, k.victim_steam_id
    ORDER BY k.tick DESC, k.event_id DESC NULLS LAST, k.killer_steam_id DESC NULLS LAST, k.weapon DESC NULLS LAST) = 1;

CREATE OR REPLACE TEMP TABLE sequenced AS
SELECT *,
       count(*) FILTER (WHERE victim_team = 'CT') OVER w AS ct_dead_before,
       count(*) FILTER (WHERE victim_team = 'T') OVER w AS t_dead_before
FROM deaths
WINDOW w AS (PARTITION BY match_id, map_partition, round_num, round_start_tick
             ORDER BY tick, event_id NULLS FIRST, victim_steam_id, killer_steam_id NULLS FIRST
             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING);

CREATE OR REPLACE TEMP TABLE duel_rows AS
SELECT CAST(row_number() OVER () AS BIGINT) AS duel_id,
       d.match_date, d.match_id, d.map_partition, d.round_num, d.round_start_tick, d.tick, d.event_id,
       d.killer_steam_id, d.victim_steam_id,
       d.killer_name, d.victim_name, d.killer_hltv_id, d.victim_hltv_id, d.killer_team, d.victim_team, d.round_winner,
       {duel_pass_columns}
       ({players_per_side} - CASE d.killer_team WHEN 'CT' THEN d.ct_dead_before ELSE d.t_dead_before END) AS killer_alive,
       ({players_per_side} - CASE d.victim_team WHEN 'CT' THEN d.ct_dead_before ELSE d.t_dead_before END) AS victim_alive,
       (killer_alive BETWEEN 1 AND {players_per_side} AND victim_alive BETWEEN 1 AND {players_per_side}) AS alive_valid,
       (d.final_instance AND d.round_end > 0 AND d.tick > d.round_end) AS round_decided
FROM sequenced AS d
WHERE NOT d.is_suicide AND NOT d.is_team_kill
  AND lower(coalesce(d.weapon, '')) <> 'world'
  AND NOT list_contains(?, lower(coalesce(d.weapon, '')))
  AND NOT (d.round_num = 1 AND lower(coalesce(d.weapon, '')) = 'knife')
  AND d.killer_steam_id IS NOT NULL
  AND d.killer_team IN ('CT', 'T') AND d.victim_team IN ('CT', 'T') AND d.killer_team <> d.victim_team
  {post_round_filter};
"""

# Pre-duel context from the damage and flash events of the same round instance.  A duel is identified by
# ``duel_id``; events join on (match, map, round, round_start_tick), so nothing from another instance of the same
# round number reaches a duel.
_ARMOR_CONTEXT_SQL = """
CREATE OR REPLACE TEMP TABLE armor_damage AS
SELECT match_id, map_partition, round_num, round_start_tick, tick, attacker_steam_id, victim_steam_id, armor_damage
FROM damage_events
WHERE armor_damage > 0 AND {window};

CREATE OR REPLACE TEMP TABLE duel_armor AS
SELECT duel_id, sum(armor_damage) FILTER (WHERE source = 'killer') AS armor_dealt_by_killer,
       sum(armor_damage) FILTER (WHERE source = 'victim') AS armor_dealt_by_victim
FROM (
    SELECT d.duel_id, 'killer' AS source, g.armor_damage
    FROM duel_rows AS d
    JOIN armor_damage AS g ON g.match_id = d.match_id AND g.map_partition = d.map_partition
         AND g.round_num = d.round_num AND g.round_start_tick = d.round_start_tick
         AND g.attacker_steam_id = d.killer_steam_id AND g.victim_steam_id = d.victim_steam_id
         AND g.tick BETWEEN d.round_start_tick AND d.tick
    UNION ALL
    SELECT d.duel_id, 'victim', g.armor_damage
    FROM duel_rows AS d
    JOIN armor_damage AS g ON g.match_id = d.match_id AND g.map_partition = d.map_partition
         AND g.round_num = d.round_num AND g.round_start_tick = d.round_start_tick
         AND g.attacker_steam_id = d.victim_steam_id AND g.victim_steam_id = d.killer_steam_id
         AND g.tick BETWEEN d.round_start_tick AND d.tick)
GROUP BY duel_id;
"""

_BLINDNESS_CONTEXT_SQL = """
CREATE OR REPLACE TEMP TABLE flashes AS
SELECT match_id, map_partition, round_num, round_start_tick, flashed_steam_id, game_time,
       game_time + flash_duration_seconds AS ends_at
FROM flash_events
WHERE flash_duration_seconds > 0 AND {window};

CREATE OR REPLACE TEMP TABLE duel_blind AS
SELECT duel_id, bool_or(role = 'killer') AS killer_blind, bool_or(role = 'victim') AS victim_blind
FROM (
    SELECT d.duel_id, 'killer' AS role
    FROM duel_rows AS d
    JOIN flashes AS f ON f.match_id = d.match_id AND f.map_partition = d.map_partition
         AND f.round_num = d.round_num AND f.round_start_tick = d.round_start_tick
         AND f.flashed_steam_id = d.killer_steam_id AND f.game_time <= d.kill_game_time AND f.ends_at > d.kill_game_time
    UNION ALL
    SELECT d.duel_id, 'victim'
    FROM duel_rows AS d
    JOIN flashes AS f ON f.match_id = d.match_id AND f.map_partition = d.map_partition
         AND f.round_num = d.round_num AND f.round_start_tick = d.round_start_tick
         AND f.flashed_steam_id = d.victim_steam_id AND f.game_time <= d.kill_game_time AND f.ends_at > d.kill_game_time)
GROUP BY duel_id;
"""

_TEAM_SQL = """
CREATE OR REPLACE TEMP TABLE appearances AS
SELECT DISTINCT match_id, map_partition, round_num, side, steam_id FROM (
    SELECT match_id, map_partition, round_num, killer_team AS side, killer_steam_id AS steam_id FROM duel_rows
    UNION ALL
    SELECT match_id, map_partition, round_num, victim_team AS side, victim_steam_id AS steam_id FROM duel_rows);

CREATE OR REPLACE TEMP TABLE side_teams AS
SELECT match_id, map_partition, round_num, side, team_hltv_id FROM (
    SELECT match_id, map_partition, round_num,
           CASE team_id WHEN {side_id_t} THEN 'T' ELSE 'CT' END AS side, team_hltv_id, count(*) AS n
    FROM team_states
    WHERE {window} AND team_id IN ({side_id_t}, {side_id_ct}) AND team_hltv_id IS NOT NULL
    GROUP BY match_id, map_partition, round_num, team_id, team_hltv_id)
QUALIFY row_number() OVER (PARTITION BY match_id, map_partition, round_num, side ORDER BY n DESC, team_hltv_id) = 1;

CREATE OR REPLACE TEMP TABLE team_votes AS
SELECT a.match_id, a.map_partition, a.steam_id, s.team_hltv_id, count(*) AS n
FROM appearances AS a
JOIN side_teams AS s ON s.match_id = a.match_id AND s.map_partition = a.map_partition
     AND s.round_num = a.round_num AND s.side = a.side
LEFT JOIN maps AS m ON m.match_id = a.match_id AND m.map_partition = a.map_partition
WHERE m.match_id IS NULL OR s.team_hltv_id IN (m.team1_hltv_id, m.team2_hltv_id)
GROUP BY a.match_id, a.map_partition, a.steam_id, s.team_hltv_id;

CREATE OR REPLACE TEMP TABLE team_direct AS
SELECT match_id, map_partition, steam_id, team_hltv_id FROM team_votes
QUALIFY row_number() OVER (PARTITION BY match_id, map_partition, steam_id ORDER BY n DESC, team_hltv_id) = 1;

CREATE OR REPLACE TEMP TABLE team_from_teammates AS
SELECT match_id, map_partition, steam_id, team_hltv_id FROM (
    SELECT u.match_id, u.map_partition, u.steam_id, t.team_hltv_id, count(*) AS n
    FROM appearances AS u
    JOIN appearances AS q ON q.match_id = u.match_id AND q.map_partition = u.map_partition
         AND q.round_num = u.round_num AND q.side = u.side AND q.steam_id <> u.steam_id
    JOIN team_direct AS t ON t.match_id = q.match_id AND t.map_partition = q.map_partition AND t.steam_id = q.steam_id
    ANTI JOIN team_direct AS own ON own.match_id = u.match_id AND own.map_partition = u.map_partition
         AND own.steam_id = u.steam_id
    GROUP BY u.match_id, u.map_partition, u.steam_id, t.team_hltv_id)
QUALIFY row_number() OVER (PARTITION BY match_id, map_partition, steam_id ORDER BY n DESC, team_hltv_id) = 1;

CREATE OR REPLACE TEMP TABLE team_from_opponents AS
SELECT match_id, map_partition, steam_id, team_hltv_id FROM (
    SELECT u.match_id, u.map_partition, u.steam_id,
           CASE WHEN t.team_hltv_id = m.team1_hltv_id THEN m.team2_hltv_id ELSE m.team1_hltv_id END AS team_hltv_id,
           count(*) AS n
    FROM appearances AS u
    JOIN appearances AS q ON q.match_id = u.match_id AND q.map_partition = u.map_partition
         AND q.round_num = u.round_num AND q.side <> u.side
    JOIN team_direct AS t ON t.match_id = q.match_id AND t.map_partition = q.map_partition AND t.steam_id = q.steam_id
    JOIN maps AS m ON m.match_id = u.match_id AND m.map_partition = u.map_partition
         AND t.team_hltv_id IN (m.team1_hltv_id, m.team2_hltv_id)
    ANTI JOIN team_direct AS own ON own.match_id = u.match_id AND own.map_partition = u.map_partition
         AND own.steam_id = u.steam_id
    ANTI JOIN team_from_teammates AS mate ON mate.match_id = u.match_id AND mate.map_partition = u.map_partition
         AND mate.steam_id = u.steam_id
    GROUP BY u.match_id, u.map_partition, u.steam_id, 4)
QUALIFY row_number() OVER (PARTITION BY match_id, map_partition, steam_id ORDER BY n DESC, team_hltv_id) = 1;

CREATE OR REPLACE TEMP TABLE team_ranks AS
SELECT ranking_key, snapshot_date, hltv_team_id, hltv_world_rank FROM rankings_raw
WHERE hltv_world_rank IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY hltv_team_id, snapshot_date ORDER BY ranking_key DESC) = 1;

CREATE OR REPLACE TEMP TABLE player_maps_raw AS
SELECT pm.match_id, pm.map_partition, pm.steam_id, pm.match_date, t.team_hltv_id
FROM (SELECT match_id, map_partition, steam_id, any_value(match_date) AS match_date FROM (
          SELECT match_id, map_partition, killer_steam_id AS steam_id, match_date FROM duel_rows
          UNION ALL SELECT match_id, map_partition, victim_steam_id, match_date FROM duel_rows)
      GROUP BY match_id, map_partition, steam_id) AS pm
LEFT JOIN (SELECT * FROM team_direct UNION ALL SELECT * FROM team_from_teammates
           UNION ALL SELECT * FROM team_from_opponents) AS t
     ON t.match_id = pm.match_id AND t.map_partition = pm.map_partition AND t.steam_id = pm.steam_id;

CREATE OR REPLACE TEMP TABLE player_maps_ranked AS
SELECT p.match_id, p.map_partition, p.steam_id, p.match_date, p.team_hltv_id, r.hltv_world_rank AS team_rank
FROM player_maps_raw AS p
ASOF LEFT JOIN team_ranks AS r ON p.team_hltv_id = r.hltv_team_id AND p.match_date > r.snapshot_date;
"""

_MAP_RESULT_SQL = """
CREATE OR REPLACE TEMP TABLE map_round_wins AS
SELECT r.match_id, r.map_partition, s.team_hltv_id, count(*) AS rounds_won
FROM rounds AS r
JOIN side_teams AS s ON s.match_id = r.match_id AND s.map_partition = r.map_partition
     AND s.round_num = r.round_num AND s.side = r.winner_team
GROUP BY r.match_id, r.map_partition, s.team_hltv_id;

CREATE OR REPLACE TEMP TABLE map_results AS
SELECT match_id, map_partition, winner_team_hltv_id FROM (
    SELECT match_id, map_partition, team_hltv_id AS winner_team_hltv_id, rounds_won,
           row_number() OVER w AS place, lead(rounds_won) OVER w AS runner_up
    FROM map_round_wins
    WINDOW w AS (PARTITION BY match_id, map_partition ORDER BY rounds_won DESC, team_hltv_id))
WHERE place = 1 AND (runner_up IS NULL OR rounds_won > runner_up);
"""

_PLAYER_SQL = """
CREATE OR REPLACE TEMP TABLE player_identity AS
SELECT steam_id, min(match_date) AS first_match_date,
       arg_max(hltv_id, order_key) FILTER (WHERE hltv_id IS NOT NULL) AS hltv_id,
       arg_max(name, order_key) FILTER (WHERE name IS NOT NULL) AS name
FROM (SELECT killer_steam_id AS steam_id, killer_hltv_id AS hltv_id, killer_name AS name, match_date,
             struct_pack(d := match_date, m := match_id, p := map_partition, t := tick) AS order_key FROM duel_rows
      UNION ALL
      SELECT victim_steam_id, victim_hltv_id, victim_name, match_date,
             struct_pack(d := match_date, m := match_id, p := map_partition, t := tick) FROM duel_rows)
GROUP BY steam_id;

CREATE OR REPLACE TEMP TABLE players AS
SELECT CAST(row_number() OVER (ORDER BY i.steam_id) - 1 AS INTEGER) AS player_idx, i.steam_id,
       CAST(i.hltv_id AS INTEGER) AS hltv_id, i.name, i.first_match_date,
       CAST(i.first_match_date - DATE '1970-01-01' AS INTEGER) AS first_match_day,
       CAST(f.team_hltv_id AS INTEGER) AS first_team_hltv_id, CAST(f.team_rank AS INTEGER) AS first_team_rank
FROM player_identity AS i
JOIN (SELECT * FROM player_maps_ranked
      QUALIFY row_number() OVER (PARTITION BY steam_id ORDER BY match_date, match_id, map_partition) = 1) AS f
     ON f.steam_id = i.steam_id;
"""


def _window_predicate(column: str = "match_date") -> str:
    return (f"(CAST(? AS DATE) IS NULL OR {column} >= CAST(? AS DATE)) "
            f"AND (CAST(? AS DATE) IS NULL OR {column} <= CAST(? AS DATE))")


def _window_parameters(config: DuelRatingConfig) -> list[str | None]:
    start, end = config.data.window_start, config.data.window_end
    return [start, start, end, end]


def _run_script(connection: duckdb.DuckDBPyConnection, script: str, parameters: list[Any]) -> None:
    """Run ';'-separated statements; each takes the parameters its own placeholders need."""
    for statement in script.split(";\n"):
        statement = statement.strip().rstrip(";")
        if not statement:
            continue
        needed = statement.count("?")
        connection.execute(statement, parameters[:needed] if needed else None)
        parameters = parameters[needed:]


def _validate_features(config: DuelRatingConfig) -> tuple[str, ...]:
    features = config.model.context_features
    unknown = [name for name in features if name not in CONTEXT_FEATURE_NAMES]
    if unknown:
        raise ExtractionError(f"model.context_features names unsupported features: {', '.join(unknown)}.")
    if config.data.post_round_kills == "drop" and "round_decided" in features:
        raise ExtractionError(
            "model.context_features contains round_decided but data.post_round_kills is drop: "
            "the feature would be constant.")
    return features


def _side_map_columns(connection: duckdb.DuckDBPyConnection) -> list[str]:
    rows = connection.execute(
        "SELECT DISTINCT m.map_name FROM duel_rows AS d JOIN maps AS m "
        "ON m.match_id = d.match_id AND m.map_partition = d.map_partition "
        "WHERE m.map_name IS NOT NULL ORDER BY m.map_name").fetchall()
    return [row[0] for row in rows]


def _duel_select(features: tuple[str, ...], map_names: list[str]) -> tuple[str, tuple[str, ...]]:
    columns: list[str] = []
    names: list[str] = []
    for feature in features:
        if feature == "side_map":
            for map_name in map_names:
                name = SIDE_MAP_PREFIX + map_name
                quoted = '"' + name.replace('"', '""') + '"'
                columns.append(
                    f"CAST(CASE WHEN m.map_name = {sql_string_literal(map_name)} "
                    f"THEN (CASE d.killer_team WHEN 'CT' THEN 1.0 ELSE -1.0 END) ELSE 0.0 END AS FLOAT) AS {quoted}")
                names.append(name)
        else:
            columns.append(f"{_FEATURE_EXPRESSIONS[feature]} AS \"{feature}\"")
            names.append(feature)
    select = ",\n       ".join(columns)
    return (", " + select) if select else "", tuple(names)


_DUEL_OUTPUT_SQL = """
SELECT kp.player_idx AS killer_idx, vp.player_idx AS victim_idx,
       CAST(d.match_date - DATE '1970-01-01' AS INTEGER) AS day,
       d.match_id, CAST(d.map_partition AS INTEGER) AS map_partition, CAST(d.round_num AS SMALLINT) AS round_num,
       CAST(d.killer_team = 'CT' AS TINYINT) AS {killer_side_column}{feature_columns}
FROM duel_rows AS d
JOIN players AS kp ON kp.steam_id = d.killer_steam_id
JOIN players AS vp ON vp.steam_id = d.victim_steam_id
LEFT JOIN maps AS m ON m.match_id = d.match_id AND m.map_partition = d.map_partition{context_joins}
ORDER BY d.match_date, d.match_id, d.map_partition, d.round_num, d.tick, d.event_id NULLS FIRST,
         d.victim_steam_id, d.killer_steam_id
"""

_MAP_RESULT_OUTPUT_SQL = """
SELECT r.match_id, CAST(r.map_partition AS INTEGER) AS map_partition,
       CAST(r.winner_team_hltv_id AS INTEGER) AS winner_team_hltv_id
FROM map_results AS r
SEMI JOIN (SELECT DISTINCT match_id, map_partition FROM player_maps_ranked) AS p
     ON p.match_id = r.match_id AND p.map_partition = r.map_partition
ORDER BY r.match_id, r.map_partition
"""

_PLAYER_MAP_OUTPUT_SQL = """
SELECT p.match_id, CAST(p.map_partition AS INTEGER) AS map_partition, pl.player_idx,
       CAST(p.match_date - DATE '1970-01-01' AS INTEGER) AS day,
       CAST(p.team_hltv_id AS INTEGER) AS team_hltv_id, CAST(p.team_rank AS INTEGER) AS team_rank
FROM player_maps_ranked AS p JOIN players AS pl ON pl.steam_id = p.steam_id
ORDER BY p.match_date, p.match_id, p.map_partition, pl.player_idx
"""


def _extract_from_silver(config: DuelRatingConfig, connection: duckdb.DuckDBPyConnection,
                         rankings: pa.Table
                         ) -> tuple[pa.Table, pa.Table, pa.Table, pa.Table, tuple[str, ...], dict[str, Any]]:
    features = _validate_features(config)
    seconds: dict[str, float] = {}
    window = _window_predicate()
    window_parameters = _window_parameters(config)
    excluded = sorted({weapon.lower() for weapon in config.data.excluded_weapons})
    prices = _price_map_sql()

    def stage(name: str, action: Callable[[], Any]) -> Any:
        started = time.perf_counter()
        result = action()
        seconds[name] = round(time.perf_counter() - started, 3)
        return result

    pass_columns = [column for feature in features for column in _PASS_COLUMNS[feature]]
    pass_sql = "".join(column.replace("PRICES", prices) + ",\n       " for column in pass_columns)
    duel_pass_sql = "".join(f"d.{column.rsplit(' AS ', 1)[1]},\n       " for column in pass_columns)

    stage("scope", lambda: _run_script(
        connection,
        _SCOPE_SQL.format(window=window),
        window_parameters * 3))
    stage("silver_kill_events", lambda: connection.execute(
        _KILLS_SQL.format(pass_columns=pass_sql, window=window), window_parameters))
    post_round_filter = "AND NOT (d.final_instance AND d.round_end > 0 AND d.tick > d.round_end)" \
        if config.data.post_round_kills == "drop" else ""
    stage("rule", lambda: _run_script(
        connection,
        _RULE_SQL.format(burst_min=RESTORE_BURST_MIN_SUICIDES, duel_pass_columns=duel_pass_sql,
                         players_per_side=PLAYERS_PER_SIDE, post_round_filter=post_round_filter),
        [excluded]))
    context_joins = ""
    if "armor_difference" in features:
        stage("silver_damage_events", lambda: _run_script(
            connection, _ARMOR_CONTEXT_SQL.format(window=window), window_parameters))
        context_joins += "\nLEFT JOIN duel_armor AS a ON a.duel_id = d.duel_id"
    if "blindness_difference" in features:
        stage("silver_flash_events", lambda: _run_script(
            connection, _BLINDNESS_CONTEXT_SQL.format(window=window), window_parameters))
        context_joins += "\nLEFT JOIN duel_blind AS b ON b.duel_id = d.duel_id"
    connection.register("rankings_raw", rankings)
    try:
        stage("teams", lambda: _run_script(
            connection,
            _TEAM_SQL.format(window=window, side_id_t=SIDE_ID_T, side_id_ct=SIDE_ID_CT),
            window_parameters))
    finally:
        connection.unregister("rankings_raw")
    stage("map_results", lambda: _run_script(connection, _MAP_RESULT_SQL, []))
    stage("players", lambda: _run_script(connection, _PLAYER_SQL, []))
    map_names = _side_map_columns(connection) if "side_map" in features else []
    feature_columns, feature_names = _duel_select(features, map_names)

    def fetch() -> tuple[pa.Table, pa.Table, pa.Table, pa.Table]:
        duels = connection.execute(_DUEL_OUTPUT_SQL.format(
            killer_side_column=KILLER_SIDE_COLUMN, feature_columns=feature_columns,
            context_joins=context_joins)).fetch_arrow_table()
        players = connection.execute("SELECT * FROM players ORDER BY player_idx").fetch_arrow_table()
        player_maps = connection.execute(_PLAYER_MAP_OUTPUT_SQL).fetch_arrow_table()
        map_results = connection.execute(_MAP_RESULT_OUTPUT_SQL).fetch_arrow_table()
        return duels, players, player_maps, map_results

    duels, players, player_maps, map_results = stage("fetch", fetch)
    counts = connection.execute(
        "SELECT (SELECT count(*) FROM duel_rows), "
        "(SELECT count(*) FROM duel_rows WHERE NOT alive_valid), "
        "(SELECT count(*) FROM duel_rows WHERE round_decided), "
        "(SELECT count(*) FROM player_maps_ranked), "
        "(SELECT count(*) FROM player_maps_ranked WHERE team_hltv_id IS NULL), "
        "(SELECT count(*) FROM player_maps_ranked WHERE team_rank IS NULL)").fetchone()
    assert counts is not None
    stats = {"duels": counts[0], "duels_with_invalid_alive_count": counts[1], "post_round_duels": counts[2],
             "player_maps": counts[3], "player_maps_without_team": counts[4], "player_maps_without_rank": counts[5],
             "players": players.num_rows, "stage_seconds": seconds}
    return duels, players, player_maps, map_results, feature_names, stats


# --------------------------------------------------------------------------- cache


def _cache_root(config: DuelRatingConfig) -> Path:
    return Path(config.output.experiment_location) / CACHE_DIRECTORY


def _write_cache(directory: Path, duels: pa.Table, players: pa.Table, player_maps: pa.Table, map_results: pa.Table,
                 manifest: Mapping[str, Any]) -> None:

    def write(staging: Path) -> None:
        pq.write_table(duels, staging / DUEL_TABLE_FILE)
        pq.write_table(players, staging / PLAYER_TABLE_FILE)
        pq.write_table(player_maps, staging / PLAYER_MAP_TABLE_FILE)
        pq.write_table(map_results, staging / MAP_RESULT_TABLE_FILE)
        (staging / MANIFEST_FILE).write_text(json.dumps(manifest, sort_keys=True, indent=2), encoding="utf-8")

    publish_directory(directory, write)


def _read_cache(directory: Path, key: Mapping[str, str]) -> DuelExtraction | None:
    manifest_path = directory / MANIFEST_FILE
    if not manifest_path.is_file():
        return None
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("extraction_hash") != key["extraction_hash"] or manifest.get("snapshot_id") != key["snapshot_id"]:
        return None
    return DuelExtraction(pq.read_table(directory / DUEL_TABLE_FILE), pq.read_table(directory / PLAYER_TABLE_FILE),
                          pq.read_table(directory / PLAYER_MAP_TABLE_FILE), pq.read_table(directory / MAP_RESULT_TABLE_FILE),
                          tuple(manifest["feature_names"]),
                          manifest["stats"], manifest["snapshot_id"], manifest["extraction_hash"], True)


def extract_duels(config: DuelRatingConfig, sources: DuelSources) -> DuelExtraction:
    """Return the duel tables for the current data snapshot, from the cache when it holds them.

    The cache key is the extraction hash (``extraction_settings``) plus the snapshot identity: the Delta
    version of every silver table and a content hash of the team rankings.  Silver is opened only on a miss.
    """
    _validate_features(config)
    # Both lookups wait on the network, so they run side by side; the snapshot is always computed.
    with ThreadPoolExecutor(max_workers=2) as pool:
        silver_versions = pool.submit(sources.silver_snapshot)
        rankings = sources.team_rankings()
        snapshot = {"silver": dict(silver_versions.result()), "team_rankings": rankings_fingerprint(rankings)}
    key = {"extraction_hash": extraction_hash(config), "snapshot_id": _digest(snapshot)}
    directory = _cache_root(config) / f"{key['snapshot_id'][:16]}-{key['extraction_hash'][:16]}"
    cached = _read_cache(directory, key)
    if cached is not None:
        return cached

    connection = sources.open_silver()
    try:
        duels, players, player_maps, map_results, feature_names, stats = _extract_from_silver(
            config, connection, rankings)
    finally:
        connection.close()
    manifest = {**key, "snapshot": snapshot, "feature_names": list(feature_names), "stats": stats,
                "settings": extraction_settings(config)}
    _write_cache(directory, duels, players, player_maps, map_results, manifest)
    return DuelExtraction(duels, players, player_maps, map_results, feature_names, stats, key["snapshot_id"],
                          key["extraction_hash"], False)
