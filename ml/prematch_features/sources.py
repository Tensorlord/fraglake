"""Pre-match source tables, read for a cut into typed frames.

Every frame holds data from before the cut only (``cut`` is a calendar day; "before" means a match start, ranking
snapshot or map date strictly earlier than that day). The frames are the same whatever the reader: the Postgres
reader (production), the reader of a frozen extract directory (the research slice) and test builders all produce
the columns and dtypes below, so the feature code never sees where the data came from.

Frames (columns in order; ``Int64`` is pandas' nullable integer):

==================  ============================================================================================
``matches``         one row per played match of ``dim_matches`` (start before the cut): ``match_key``,
                    ``hltv_match_id``, ``start_time`` (UTC, naive), ``day`` (calendar day of the start),
                    ``hltv_event_id``, ``event_name``, ``best_of``, ``team1_hltv_id``, ``team2_hltv_id``,
                    ``winner_team_hltv_id``, ``team1_score``, ``team2_score``, ``maps`` (tuple of lower-case map
                    names in played order). Sorted by ``(start_time, hltv_match_id)``.
``vetoes``          ``fact_match_veto_process`` rows of those matches: ``match_key``, ``veto_sequence_number``,
                    ``hltv_team_id``, ``action_type``, ``map_name`` (lower case).
``rankings``        ``fact_team_rankings`` snapshots: ``snapshot_date``, ``hltv_team_id``, ``hltv_world_rank``,
                    ``hltv_points``. Snapshots before the cut (``strictly_before``) or up to and including the cut
                    day (``same_day``), see ``RANK_SNAPSHOT_RULES``.
``player_maps``     ``player_map_performances`` rows of those matches: ``match_key``, ``map_order``,
                    ``team_hltv_id``, ``player_hltv_id``.
``identities``      confirmed player identities: ``hltv_player_id``, ``steam_id_64``. A player can have several;
                    the row order is the priority (features use a player's first row). The Postgres reader orders
                    a player's rows by ``updated_at`` descending, then ``steam_id_64`` (the most recently
                    confirmed identity first); a frozen extract keeps its file order (the research's choice).
``rosters``         ``bridge_team_players`` memberships that started before the cut: ``hltv_team_id``,
                    ``hltv_player_id``, ``start_date``, ``end_date`` (missing: still open).
``map_outcomes``    decided demo maps of Gold V2 ``fact_map_outcome`` dated before the cut: ``hltv_match_id``,
                    ``map_name``, ``day``, ``team_a_hltv_id``, ``team_b_hltv_id``, ``a_won_map``,
                    ``a_final_rounds``, ``b_final_rounds``. The map is kept by the rules of the round-projection
                    halftime dataset (``map_round_projection.halftime_dataset.select_decided_maps``), the source
                    of the research's demo maps.
==================  ============================================================================================

Fixtures (``FIXTURE_COLUMNS``): matches to predict, without anything that is known only after they are played:
``hltv_match_id``, ``start_time``, ``day``, ``team1_hltv_id``, ``team2_hltv_id``, ``best_of``, ``hltv_event_id``,
``event_name``. For a past day they come from ``dim_matches`` (``fixtures_from_matches`` on a frame,
``read_played_fixtures`` from the database), for scheduled matches from ``upcoming_matches``
(``read_upcoming_fixtures``, optionally only the rows scraped before a day). ``read_team_names`` gives the names of
``dim_teams`` by HLTV team id.

Rank snapshot rule (spec Q23): ``strictly_before`` uses the latest snapshot dated before the day (production);
``same_day`` also accepts a snapshot dated on the day. ``rank_snapshot_index`` applies it; the readers apply the
matching cut to the rankings table.

SQL. The queries are plain SQL that Postgres and DuckDB both run (tests run them on DuckDB); the cut enters as a
``DATE``/``TIMESTAMP`` literal built from a ``datetime.date``. The Postgres connection is read-only.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

__all__ = [
    "FIXTURE_COLUMNS",
    "FRAME_COLUMNS",
    "RANK_SNAPSHOT_RULES",
    "SourceFrames",
    "SourceError",
    "fixtures_from_matches",
    "map_outcomes_from_halftime_maps",
    "postgres_fetch",
    "rank_snapshot_index",
    "ranks_as_of",
    "read_database_frames",
    "read_extract_directory",
    "read_map_outcomes",
    "read_played_fixtures",
    "read_team_names",
    "read_upcoming_fixtures",
]

STRICTLY_BEFORE = "strictly_before"
SAME_DAY = "same_day"
RANK_SNAPSHOT_RULES = (STRICTLY_BEFORE, SAME_DAY)

BRONZE_SCHEMA = "hltv_metadata_bronze"
IDENTITY_SCHEMA = "identity_resolution"
DATABASE_CONNECT_TIMEOUT_SECONDS = 15

FRAME_COLUMNS: Mapping[str, Mapping[str, str]] = {
    "matches": {"match_key": "int64", "hltv_match_id": "int64", "start_time": "datetime64[ns]",
                "day": "datetime64[ns]", "hltv_event_id": "Int64", "event_name": "object", "best_of": "Int64",
                "team1_hltv_id": "Int64", "team2_hltv_id": "Int64", "winner_team_hltv_id": "Int64",
                "team1_score": "Int64", "team2_score": "Int64", "maps": "object"},
    "vetoes": {"match_key": "int64", "veto_sequence_number": "int64", "hltv_team_id": "int64",
               "action_type": "object", "map_name": "object"},
    "rankings": {"snapshot_date": "datetime64[ns]", "hltv_team_id": "int64", "hltv_world_rank": "int64",
                 "hltv_points": "Int64"},
    "player_maps": {"match_key": "int64", "map_order": "int64", "team_hltv_id": "int64", "player_hltv_id": "int64"},
    "identities": {"hltv_player_id": "int64", "steam_id_64": "int64"},
    "rosters": {"hltv_team_id": "int64", "hltv_player_id": "int64", "start_date": "datetime64[ns]",
                "end_date": "datetime64[ns]"},
    "map_outcomes": {"hltv_match_id": "int64", "map_name": "object", "day": "datetime64[ns]",
                     "team_a_hltv_id": "int64", "team_b_hltv_id": "int64", "a_won_map": "bool",
                     "a_final_rounds": "int64", "b_final_rounds": "int64"},
}
FIXTURE_COLUMNS: Mapping[str, str] = {
    "hltv_match_id": "int64", "start_time": "datetime64[ns]", "day": "datetime64[ns]", "team1_hltv_id": "Int64",
    "team2_hltv_id": "Int64", "best_of": "Int64", "hltv_event_id": "Int64", "event_name": "object"}

# Names of the files of a frozen extract directory (the research extraction's layout, extract_sources.sh).
EXTRACT_FILES = {"matches": "matches.csv", "vetoes": "vetoes.csv", "rankings": "rankings.csv",
                 "player_maps": "pmap.csv", "identities": "steam.csv"}

Fetch = Callable[[str], pd.DataFrame]


class SourceError(RuntimeError):
    """A source cannot produce a valid frame (missing columns, bad values, unknown setting)."""


@dataclass(frozen=True)
class SourceFrames:
    """The source frames of one cut (see the module docstring). ``rosters`` is empty for a frozen extract."""

    cut: date
    rank_snapshot: str
    matches: pd.DataFrame
    vetoes: pd.DataFrame
    rankings: pd.DataFrame
    player_maps: pd.DataFrame
    identities: pd.DataFrame
    rosters: pd.DataFrame
    map_outcomes: pd.DataFrame


# --------------------------------------------------------------------------- typing helpers


def _check_rule(rank_snapshot: str) -> None:
    if rank_snapshot not in RANK_SNAPSHOT_RULES:
        raise SourceError(f"rank_snapshot must be one of {RANK_SNAPSHOT_RULES}, not {rank_snapshot!r}")


def _cut_date(cut: date) -> date:
    if not isinstance(cut, date):
        raise SourceError("cut must be a datetime.date")
    return cut if type(cut) is date else date(cut.year, cut.month, cut.day)


def _timestamp_literal(day: date) -> str:
    return f"TIMESTAMP '{_cut_date(day).isoformat()} 00:00:00'"


def _utc_timestamp_literal(day: date) -> str:
    """Midnight UTC of ``day`` for a comparison with a ``TIMESTAMPTZ`` column, whatever the session time zone."""
    return f"TIMESTAMPTZ '{_cut_date(day).isoformat()} 00:00:00+00'"


def _date_literal(day: date) -> str:
    return f"DATE '{_cut_date(day).isoformat()}'"


def _naive_utc(values: pd.Series) -> pd.Series:
    stamps = pd.to_datetime(values)
    if getattr(stamps.dt, "tz", None) is not None:
        stamps = stamps.dt.tz_convert("UTC").dt.tz_localize(None)
    return stamps.astype("datetime64[ns]")


def _map_list(value: Any) -> tuple[str, ...]:
    """Played maps as a tuple of lower-case names (Postgres array, DuckDB list or ``|``-joined text)."""
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return ()
    items = value.split("|") if isinstance(value, str) else list(value)
    return tuple(str(item).lower() for item in items if item is not None and str(item) != "")


def _typed(frame: pd.DataFrame, name: str) -> pd.DataFrame:
    columns = FRAME_COLUMNS[name] if name in FRAME_COLUMNS else FIXTURE_COLUMNS
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        raise SourceError(f"{name} lacks columns {missing}")
    out = pd.DataFrame(index=range(len(frame)))
    for column, dtype in columns.items():
        values = frame[column].reset_index(drop=True)
        if dtype == "datetime64[ns]":
            out[column] = _naive_utc(values) if len(values) else pd.Series([], dtype="datetime64[ns]")
        elif dtype == "object":
            out[column] = values.astype(object)
        elif dtype == "bool":
            out[column] = values.astype(bool)
        else:
            try:
                out[column] = pd.to_numeric(values).astype(dtype)
            except (TypeError, ValueError) as exc:
                raise SourceError(f"{name}.{column} does not hold {dtype} values: {exc}") from exc
    return out


def _matches(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.copy()
    frame["start_time"] = _naive_utc(frame["match_datetime"]) if len(frame) else pd.Series([], dtype="datetime64[ns]")
    frame["day"] = frame["start_time"].dt.normalize()
    frame["maps"] = [_map_list(v) for v in frame["maps_played"]]
    out = _typed(frame, "matches")
    if out.match_key.duplicated().any() or out.hltv_match_id.duplicated().any():
        raise SourceError("matches has a repeated match_key or hltv_match_id")
    return out.sort_values(["start_time", "hltv_match_id"], kind="stable", ignore_index=True)


def _lower_map(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.copy()
    frame["map_name"] = frame["map_name"].map(lambda v: v.lower() if isinstance(v, str) else v)
    return frame


def rank_snapshot_index(snapshots: np.ndarray, days: np.ndarray, rank_snapshot: str) -> np.ndarray:
    """Position in the sorted ``snapshots`` of the snapshot each of ``days`` uses, -1 when there is none.

    ``strictly_before``: the latest snapshot dated before the day; ``same_day``: the latest dated on or before it.
    """
    _check_rule(rank_snapshot)
    side = "left" if rank_snapshot == STRICTLY_BEFORE else "right"
    return np.searchsorted(np.asarray(snapshots, dtype="datetime64[ns]"), np.asarray(days, dtype="datetime64[ns]"),
                           side=side) - 1


def ranks_as_of(rankings: pd.DataFrame, days: pd.Series | np.ndarray, teams: pd.Series | np.ndarray,
                rank_snapshot: str) -> pd.DataFrame:
    """World rank and points of each ``(day, team)`` from the snapshot ``rank_snapshot_index`` picks.

    Returns columns ``rank`` and ``points`` (float, missing when the team is not in that snapshot or no snapshot
    precedes the day: unranked) and ``snapshot_date``, one row per input pair in input order. A team listed twice
    in one snapshot is an error.
    """
    if rankings.duplicated(["snapshot_date", "hltv_team_id"]).any():
        raise SourceError("rankings lists a team twice in one snapshot")
    day_values = pd.to_datetime(pd.Series(np.asarray(days))).dt.normalize().to_numpy()
    snapshots = np.sort(rankings.snapshot_date.unique()).astype("datetime64[ns]")
    index = rank_snapshot_index(snapshots, day_values, rank_snapshot)
    snapshot = np.where(index >= 0, snapshots[np.clip(index, 0, None)] if len(snapshots) else day_values,
                        np.datetime64("NaT"))
    keyed = rankings.set_index(["snapshot_date", "hltv_team_id"])
    team_values = pd.Series(np.asarray(teams, dtype=object)).astype("Float64").astype("float64").to_numpy()
    key = pd.MultiIndex.from_arrays([pd.to_datetime(snapshot), team_values])
    keyed.index = keyed.index.set_levels(keyed.index.levels[1].astype(float), level=1)
    found = keyed.reindex(key)
    return pd.DataFrame({"rank": found.hltv_world_rank.astype(float).to_numpy(),
                         "points": found.hltv_points.astype(float).to_numpy(),
                         "snapshot_date": pd.to_datetime(snapshot)})


# --------------------------------------------------------------------------- database


def _matches_query(condition: str) -> str:
    return ("SELECT m.match_key, m.hltv_match_id, m.match_datetime, e.hltv_event_id, m.event_name, m.best_of, "
            "m.team1_hltv_id, m.team2_hltv_id, m.winner_team_hltv_id, m.team1_score, m.team2_score, m.maps_played "
            f"FROM {BRONZE_SCHEMA}.dim_matches m LEFT JOIN {BRONZE_SCHEMA}.dim_events e ON e.event_key = m.event_key "
            f"WHERE m.match_datetime {condition}")


def _queries(cut: date, rank_snapshot: str) -> dict[str, str]:
    before = _timestamp_literal(cut)
    snapshot_cut = f"< {_date_literal(cut)}" if rank_snapshot == STRICTLY_BEFORE else f"<= {_date_literal(cut)}"
    match_keys = f"SELECT match_key FROM {BRONZE_SCHEMA}.dim_matches WHERE match_datetime < {before}"
    return {
        "matches": _matches_query(f"< {before}"),
        "vetoes": (
            "SELECT match_key, veto_sequence_number, hltv_team_id, action_type, map_name "
            f"FROM {BRONZE_SCHEMA}.fact_match_veto_process WHERE match_key IN ({match_keys})"),
        "rankings": (
            "SELECT snapshot_date, hltv_team_id, hltv_world_rank, hltv_points "
            f"FROM {BRONZE_SCHEMA}.fact_team_rankings WHERE snapshot_date {snapshot_cut}"),
        "player_maps": (
            "SELECT match_key, map_order, team_hltv_id, player_hltv_id "
            f"FROM {BRONZE_SCHEMA}.player_map_performances WHERE match_key IN ({match_keys})"),
        "identities": (
            f"SELECT hltv_player_id, steam_id_64 FROM {IDENTITY_SCHEMA}.v_confirmed_player_identities "
            "WHERE hltv_player_id IS NOT NULL ORDER BY hltv_player_id, updated_at DESC, steam_id_64"),
        "rosters": (
            "SELECT hltv_team_id, hltv_player_id, start_date, end_date "
            f"FROM {BRONZE_SCHEMA}.bridge_team_players "
            f"WHERE hltv_team_id IS NOT NULL AND start_date < {_date_literal(cut)}"),
    }


def read_database_frames(fetch: Fetch, *, cut: date, rank_snapshot: str) -> dict[str, pd.DataFrame]:
    """The Postgres frames (all but ``map_outcomes``) of ``cut``; ``fetch`` runs one SQL text and returns its rows."""
    _check_rule(rank_snapshot)
    queries = _queries(_cut_date(cut), rank_snapshot)
    frames = {name: fetch(sql) for name, sql in queries.items()}
    rows = frames["player_maps"].dropna(subset=["team_hltv_id", "player_hltv_id", "map_order"])
    return {
        "matches": _matches(frames["matches"]),
        "vetoes": _typed(_lower_map(frames["vetoes"]), "vetoes"),
        "rankings": _typed(frames["rankings"], "rankings"),
        "player_maps": _typed(rows, "player_maps"),
        "identities": _typed(frames["identities"], "identities"),
        "rosters": _typed(frames["rosters"], "rosters"),
    }


def postgres_fetch(options: Mapping[str, Any]) -> Fetch:
    """A ``Fetch`` over a read-only psycopg connection per query.

    ``options`` are libpq keyword arguments, for example ``PlatformPgSettings.libpq_options()`` of
    ``cs_platform_common.platform_pg`` (host, port, dbname, user, password and sslmode; no defaults here).
    """
    import psycopg

    def fetch(sql: str) -> pd.DataFrame:
        with psycopg.connect(**dict(options), options="-c default_transaction_read_only=on",
                             connect_timeout=DATABASE_CONNECT_TIMEOUT_SECONDS) as connection:
            cursor = connection.execute(sql)
            names = [column.name for column in cursor.description]
            return pd.DataFrame(cursor.fetchall(), columns=names)

    return fetch


def read_upcoming_fixtures(fetch: Fetch, *, start_from: date, scraped_before: date | None = None) -> pd.DataFrame:
    """Scheduled matches of ``upcoming_matches`` starting on or after ``start_from`` as fixtures.

    With ``scraped_before``, only rows last scraped before that day (UTC) are read: a job as of a past day does
    not see matches the feed learned of later. Team ids stay missing where the feed has none (never guessed); the
    missing-share gate counts them.
    """
    scraped = "" if scraped_before is None else f" AND scraped_at < {_utc_timestamp_literal(scraped_before)}"
    frame = fetch(
        "SELECT hltv_match_id, start_time, team1_hltv_id, team2_hltv_id, best_of, event_id AS hltv_event_id, "
        f"event_name FROM {BRONZE_SCHEMA}.upcoming_matches WHERE start_time >= {_utc_timestamp_literal(start_from)}"
        f"{scraped}")
    frame = frame.copy()
    frame["start_time"] = _naive_utc(frame["start_time"]) if len(frame) else pd.Series([], dtype="datetime64[ns]")
    frame["day"] = frame["start_time"].dt.normalize()
    return _typed(frame, "fixtures").sort_values(["start_time", "hltv_match_id"], kind="stable", ignore_index=True)


def fixtures_from_matches(matches: pd.DataFrame, *, first_day: date) -> pd.DataFrame:
    """Played matches of ``first_day`` and later reduced to the fixture fields (no scores, maps or winner)."""
    played = matches[matches.day >= pd.Timestamp(first_day)]
    return _typed(played, "fixtures").sort_values(["start_time", "hltv_match_id"], kind="stable", ignore_index=True)


def read_played_fixtures(fetch: Fetch, *, first_day: date) -> pd.DataFrame:
    """Matches of ``dim_matches`` starting on ``first_day`` or later as fixtures (``fixtures_from_matches``)."""
    matches = _matches(fetch(_matches_query(f">= {_timestamp_literal(first_day)}")))
    return fixtures_from_matches(matches, first_day=first_day)


def read_team_names(fetch: Fetch) -> pd.DataFrame:
    """``hltv_team_id``, ``team_name`` of ``dim_teams`` (one row per team id; the first name when repeated)."""
    frame = fetch(f"SELECT hltv_team_id, team_name FROM {BRONZE_SCHEMA}.dim_teams "
                  "WHERE hltv_team_id IS NOT NULL ORDER BY hltv_team_id, team_name")
    out = pd.DataFrame({"hltv_team_id": pd.to_numeric(frame["hltv_team_id"]).astype("int64"),
                        "team_name": frame["team_name"].astype(object)})
    return out.drop_duplicates("hltv_team_id", ignore_index=True)


# --------------------------------------------------------------------------- lake (Gold V2)


def map_outcomes_from_halftime_maps(maps: pd.DataFrame, *, cut: date) -> pd.DataFrame:
    """The ``map_outcomes`` frame from halftime-dataset map rows (``match_id``, ``map_name``, ``match_date``,
    ``team_a_hltv_id``, ``team_b_hltv_id``, ``a_won_map``, ``a_final_rounds``, ``b_final_rounds``) dated before
    ``cut``. A (match, map name) seen twice keeps its first row in ``(match_id, map_partition)`` order."""
    frame = maps.copy()
    if "map_partition" in frame:
        frame = frame.sort_values(["match_id", "map_partition"], kind="stable")
    frame["day"] = pd.to_datetime(frame["match_date"].astype(str))
    frame = frame[frame["day"] < pd.Timestamp(_cut_date(cut))]
    frame = _lower_map(frame.rename(columns={"match_id": "hltv_match_id"}))
    frame = frame.drop_duplicates(["hltv_match_id", "map_name"])
    return _typed(frame, "map_outcomes").sort_values(["hltv_match_id", "day"], kind="stable", ignore_index=True)


def read_map_outcomes(open_gold: Callable[[], Any], *, cut: date) -> pd.DataFrame:
    """Decided demo maps of Gold V2 ``fact_map_outcome`` before ``cut``.

    ``open_gold`` returns a DuckDB connection exposing ``fact_map_outcome`` (as
    ``map_round_projection.halftime_dataset.lake_sources(...).open_gold`` does). Only that table is read; maps
    are kept by the halftime dataset's own rules.
    """
    from map_round_projection.halftime_dataset import MAP_SLOTS_QUERY, map_slots_by_map, select_decided_maps

    connection = open_gold()
    try:
        slots = map_slots_by_map(connection.execute(
            f"{MAP_SLOTS_QUERY} WHERE match_date < {_date_literal(cut)}"))
    finally:
        connection.close()
    kept, _ = select_decided_maps(slots)
    columns = ["match_id", "map_partition", "match_date", "map_name", "team_a_hltv_id", "team_b_hltv_id",
               "a_won_map", "a_final_rounds", "b_final_rounds"]
    return map_outcomes_from_halftime_maps(pd.DataFrame(kept, columns=columns), cut=cut)


# --------------------------------------------------------------------------- frozen extract


def read_extract_directory(directory: str | Path, map_outcomes_path: str | Path, *, cut: date,
                           rank_snapshot: str) -> SourceFrames:
    """The frames of a frozen extract directory (``matches.csv``, ``vetoes.csv``, ``rankings.csv``, ``pmap.csv``,
    ``steam.csv`` as written by the research extraction) and a halftime-dataset ``maps.parquet``, cut at ``cut``.

    The extract has no roster table: ``rosters`` is empty. Its rankings were cut strictly before the extraction
    cut, so ``same_day`` sees no snapshot dated on the cut day.
    """
    _check_rule(rank_snapshot)
    cut = _cut_date(cut)
    root = Path(directory)
    read = {name: pd.read_csv(root / file) for name, file in EXTRACT_FILES.items()}
    matches = _matches(read["matches"])
    matches = matches[matches.start_time < pd.Timestamp(cut)].reset_index(drop=True)
    keys = set(matches.match_key)
    vetoes = _typed(_lower_map(read["vetoes"][read["vetoes"].match_key.isin(keys)]), "vetoes")
    rankings = read["rankings"].copy()
    rankings["snapshot_date"] = pd.to_datetime(rankings.snapshot_date)
    limit = pd.Timestamp(cut)
    rankings = rankings[rankings.snapshot_date < limit if rank_snapshot == STRICTLY_BEFORE
                        else rankings.snapshot_date <= limit]
    pmap = read["player_maps"]
    pmap = pmap[pmap.match_key.isin(keys)].dropna(subset=["team_hltv_id", "player_hltv_id", "map_order"])
    identities = read["identities"].dropna(subset=["hltv_player_id"])
    rosters = pd.DataFrame({c: pd.Series([], dtype=t) for c, t in FRAME_COLUMNS["rosters"].items()})
    return SourceFrames(
        cut=cut, rank_snapshot=rank_snapshot, matches=matches, vetoes=vetoes,
        rankings=_typed(rankings, "rankings"), player_maps=_typed(pmap, "player_maps"),
        identities=_typed(identities, "identities"), rosters=_typed(rosters, "rosters"),
        map_outcomes=map_outcomes_from_halftime_maps(pd.read_parquet(map_outcomes_path), cut=cut))
