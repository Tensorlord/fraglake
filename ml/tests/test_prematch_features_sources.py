"""Pre-match sources: cut-aware reads, typed frames, rank snapshot rule, fixtures, demo map outcomes.

The SQL runs on an in-memory DuckDB database with the Postgres schema and table names; expected rows are worked
out from the cut rule of the spec ("data before the cut"), not from the code.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
import sys

import duckdb
import numpy as np
import pandas as pd
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from prematch_features.sources import (FRAME_COLUMNS, SourceError, fixtures_from_matches,  # noqa: E402
                                       rank_snapshot_index, ranks_as_of, read_database_frames,
                                       read_map_outcomes, read_played_fixtures, read_team_names,
                                       read_upcoming_fixtures)

CUT = date(2026, 3, 10)


def database() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("CREATE SCHEMA hltv_metadata_bronze; CREATE SCHEMA identity_resolution")
    con.execute("""CREATE TABLE hltv_metadata_bronze.dim_events (event_key BIGINT, hltv_event_id INTEGER,
                   event_name VARCHAR)""")
    con.execute("INSERT INTO hltv_metadata_bronze.dim_events VALUES (1, 900, 'Cup')")
    con.execute("""CREATE TABLE hltv_metadata_bronze.dim_matches (match_key BIGINT, hltv_match_id INTEGER,
                   match_datetime TIMESTAMP, event_key BIGINT, event_name VARCHAR, best_of INTEGER,
                   team1_hltv_id INTEGER, team2_hltv_id INTEGER, winner_team_hltv_id INTEGER, team1_score INTEGER,
                   team2_score INTEGER, maps_played VARCHAR[])""")
    con.execute("""INSERT INTO hltv_metadata_bronze.dim_matches VALUES
        (10, 1001, '2026-03-09 23:59:00', 1, 'Cup', 3, 1, 2, 1, 2, 0, ['Mirage', 'Dust']),
        (11, 1002, '2026-03-10 00:00:00', 1, 'Cup', 1, 1, 3, 3, 0, 1, ['Nuke']),
        (12, 1000, '2026-03-01 12:00:00', NULL, 'Other', 1, 2, 3, 2, 1, 0, ['Inferno'])""")
    con.execute("""CREATE TABLE hltv_metadata_bronze.fact_match_veto_process (match_key BIGINT,
                   veto_sequence_number INTEGER, hltv_team_id INTEGER, action_type VARCHAR, map_name VARCHAR)""")
    con.execute("""INSERT INTO hltv_metadata_bronze.fact_match_veto_process VALUES
        (10, 1, 1, 'REMOVED', 'Nuke'), (10, 2, 2, 'PICKED', 'Mirage'), (11, 1, 1, 'REMOVED', 'Dust')""")
    con.execute("""CREATE TABLE hltv_metadata_bronze.fact_team_rankings (snapshot_date DATE, hltv_team_id INTEGER,
                   hltv_world_rank INTEGER, hltv_points INTEGER)""")
    con.execute("""INSERT INTO hltv_metadata_bronze.fact_team_rankings VALUES
        ('2026-03-02', 1, 5, 500), ('2026-03-09', 1, 4, 520), ('2026-03-10', 1, 3, 540)""")
    con.execute("""CREATE TABLE hltv_metadata_bronze.player_map_performances (match_key BIGINT, map_order SMALLINT,
                   team_hltv_id INTEGER, player_hltv_id INTEGER)""")
    con.execute("""INSERT INTO hltv_metadata_bronze.player_map_performances VALUES
        (10, 1, 1, 100), (11, 1, 1, 100), (10, 1, NULL, 101)""")
    con.execute("""CREATE TABLE identity_resolution.v_confirmed_player_identities (steam_id_64 BIGINT,
                   hltv_player_id INTEGER, updated_at TIMESTAMP)""")
    con.execute("""INSERT INTO identity_resolution.v_confirmed_player_identities VALUES
        (76561198000000002, 100, '2026-01-01'), (76561198000000001, 100, '2026-02-01'),
        (76561198000000009, NULL, '2026-02-01')""")
    con.execute("""CREATE TABLE hltv_metadata_bronze.bridge_team_players (hltv_team_id INTEGER,
                   hltv_player_id INTEGER, start_date DATE, end_date DATE)""")
    con.execute("""INSERT INTO hltv_metadata_bronze.bridge_team_players VALUES
        (1, 100, '2026-01-01', NULL), (1, 101, '2026-03-10', NULL), (NULL, 102, '2026-01-01', NULL)""")
    return con


def fetcher(con: duckdb.DuckDBPyConnection):
    return lambda sql: con.execute(sql).df()


def test_reads_only_data_before_the_cut_into_typed_frames():
    frames = read_database_frames(fetcher(database()), cut=CUT, rank_snapshot="strictly_before")
    matches = frames["matches"]
    # 1002 starts exactly at the cut: not before it.
    assert matches.hltv_match_id.tolist() == [1000, 1001]
    assert matches.maps.tolist() == [("inferno",), ("mirage", "dust")]
    assert matches.day.tolist() == [pd.Timestamp("2026-03-01"), pd.Timestamp("2026-03-09")]
    assert matches.hltv_event_id.tolist()[1] == 900 and pd.isna(matches.hltv_event_id.tolist()[0])
    assert sorted(frames["vetoes"].match_key) == [10, 10]
    assert set(frames["vetoes"].map_name) == {"nuke", "mirage"}
    assert frames["player_maps"].to_dict("records") == [
        {"match_key": 10, "map_order": 1, "team_hltv_id": 1, "player_hltv_id": 100}]
    assert frames["rankings"].snapshot_date.max() == pd.Timestamp("2026-03-09")
    assert frames["rosters"].hltv_player_id.tolist() == [100]
    for name, frame in frames.items():
        assert list(frame.columns) == list(FRAME_COLUMNS[name])
        assert {c: str(t) for c, t in frame.dtypes.items()} == dict(FRAME_COLUMNS[name])


def test_identity_rows_are_ordered_most_recently_updated_first():
    frames = read_database_frames(fetcher(database()), cut=CUT, rank_snapshot="strictly_before")
    assert frames["identities"].steam_id_64.tolist() == [76561198000000001, 76561198000000002]


def test_same_day_rule_reads_the_snapshot_of_the_cut_day():
    frames = read_database_frames(fetcher(database()), cut=CUT, rank_snapshot="same_day")
    assert frames["rankings"].snapshot_date.max() == pd.Timestamp("2026-03-10")


@pytest.mark.parametrize("rule, expected", [("strictly_before", [-1, 0, 0, 1]), ("same_day", [0, 0, 1, 1])])
def test_rank_snapshot_index(rule, expected):
    snaps = np.array(["2026-03-02", "2026-03-09"], dtype="datetime64[ns]")
    days = np.array(["2026-03-02", "2026-03-05", "2026-03-09", "2026-03-10"], dtype="datetime64[ns]")
    assert rank_snapshot_index(snaps, days, rule).tolist() == expected


def test_ranks_as_of_takes_the_snapshot_before_the_day_and_leaves_unranked_missing():
    rankings = pd.DataFrame({"snapshot_date": pd.to_datetime(["2026-03-02", "2026-03-09", "2026-03-09"]),
                             "hltv_team_id": [1, 1, 2], "hltv_world_rank": [5, 4, 9],
                             "hltv_points": pd.array([500, 520, None], dtype="Int64")})
    days = pd.to_datetime(["2026-03-09", "2026-03-10", "2026-03-10", "2026-03-01"])
    out = ranks_as_of(rankings, days, pd.array([1, 1, 3, 1], dtype="Int64"), "strictly_before")
    assert out["rank"].tolist()[:2] == [5.0, 4.0]
    assert np.isnan(out["rank"].iloc[2]) and np.isnan(out["rank"].iloc[3])
    same = ranks_as_of(rankings, days[:1], [1], "same_day")
    assert same["rank"].tolist() == [4.0]


def test_ranks_as_of_refuses_a_team_listed_twice_in_a_snapshot():
    rankings = pd.DataFrame({"snapshot_date": pd.to_datetime(["2026-03-02"] * 2), "hltv_team_id": [1, 1],
                             "hltv_world_rank": [5, 6], "hltv_points": [1, 1]})
    with pytest.raises(SourceError):
        ranks_as_of(rankings, pd.to_datetime(["2026-03-03"]), [1], "strictly_before")


def test_unknown_rank_snapshot_rule_is_refused():
    with pytest.raises(SourceError):
        read_database_frames(fetcher(database()), cut=CUT, rank_snapshot="latest")


def test_fixtures_for_past_days_carry_no_outcome():
    frames = read_database_frames(fetcher(database()), cut=date(2026, 3, 11), rank_snapshot="strictly_before")
    fixtures = fixtures_from_matches(frames["matches"], first_day=date(2026, 3, 9))
    assert fixtures.hltv_match_id.tolist() == [1001, 1002]
    assert list(fixtures.columns) == ["hltv_match_id", "start_time", "day", "team1_hltv_id", "team2_hltv_id",
                                      "best_of", "hltv_event_id", "event_name"]


def test_upcoming_fixtures_are_utc_and_keep_missing_team_ids():
    con = duckdb.connect()
    con.execute("SET TimeZone = 'Europe/Warsaw'")
    con.execute("CREATE SCHEMA hltv_metadata_bronze")
    con.execute("""CREATE TABLE hltv_metadata_bronze.upcoming_matches (hltv_match_id INTEGER, start_time TIMESTAMPTZ,
                   team1_hltv_id INTEGER, team2_hltv_id INTEGER, best_of SMALLINT, event_id INTEGER,
                   event_name VARCHAR)""")
    con.execute("""INSERT INTO hltv_metadata_bronze.upcoming_matches VALUES
        (5, '2026-12-11 01:30:00+01', 1, NULL, 3, 7, 'Cup'), (4, '2026-12-09 12:00:00+00', 1, 2, 1, 7, 'Cup')""")
    fixtures = read_upcoming_fixtures(fetcher(con), start_from=date(2026, 12, 10))
    assert fixtures.hltv_match_id.tolist() == [5]
    assert fixtures.start_time.tolist() == [pd.Timestamp("2026-12-11 00:30:00")]
    assert fixtures.day.tolist() == [pd.Timestamp("2026-12-11")]
    assert pd.isna(fixtures.team2_hltv_id.iloc[0])


def test_upcoming_fixtures_scraped_before_a_day_only():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA hltv_metadata_bronze")
    con.execute("""CREATE TABLE hltv_metadata_bronze.upcoming_matches (hltv_match_id INTEGER, start_time TIMESTAMPTZ,
                   team1_hltv_id INTEGER, team2_hltv_id INTEGER, best_of SMALLINT, event_id INTEGER,
                   event_name VARCHAR, scraped_at TIMESTAMPTZ)""")
    con.execute("""INSERT INTO hltv_metadata_bronze.upcoming_matches VALUES
        (5, '2026-12-12 10:00:00+00', 1, 2, 3, 7, 'Cup', '2026-12-10 23:59:00+00'),
        (6, '2026-12-12 12:00:00+00', 1, 2, 3, 7, 'Cup', '2026-12-11 00:00:00+00')""")
    fixtures = read_upcoming_fixtures(fetcher(con), start_from=date(2026, 12, 10), scraped_before=date(2026, 12, 11))
    assert fixtures.hltv_match_id.tolist() == [5]


def test_played_fixtures_from_the_database_start_on_the_day():
    fixtures = read_played_fixtures(fetcher(database()), first_day=date(2026, 3, 10))
    assert fixtures.hltv_match_id.tolist() == [1002]
    assert list(fixtures.columns) == ["hltv_match_id", "start_time", "day", "team1_hltv_id", "team2_hltv_id",
                                      "best_of", "hltv_event_id", "event_name"]


def test_team_names_one_row_per_team():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA hltv_metadata_bronze")
    con.execute("CREATE TABLE hltv_metadata_bronze.dim_teams (hltv_team_id INTEGER, team_name VARCHAR)")
    con.execute("INSERT INTO hltv_metadata_bronze.dim_teams VALUES (2, 'Bravo'), (1, 'Alpha'), (NULL, 'X')")
    names = read_team_names(fetcher(con))
    assert names.to_dict("list") == {"hltv_team_id": [1, 2], "team_name": ["Alpha", "Bravo"]}


def slot(match_id, partition, key, team, half_for, rounds_for, rounds_played=24, decided=1, day="2026-03-01",
         map_name="mirage"):
    return (match_id, partition, key, day, map_name, team, half_for, 12, rounds_for, rounds_played, False, decided)


def test_map_outcomes_keep_decided_maps_before_the_cut_oriented_by_slot_key():
    con = duckdb.connect()
    con.execute("""CREATE TABLE fact_map_outcome (match_id BIGINT, map_partition BIGINT, team_identity_key VARCHAR,
                   match_date DATE, map_name VARCHAR, team_hltv_id INTEGER, first_half_rounds_for INTEGER,
                   first_half_rounds_played INTEGER, rounds_for INTEGER, rounds_played INTEGER,
                   overtime_played BOOLEAN, map_decided INTEGER)""")
    rows = [slot(1, 1, "hltv:9", 9, 5, 11, 24), slot(1, 1, "hltv:10", 10, 7, 13, 24),       # kept, A = hltv:10
            slot(1, 2, "hltv:9", 9, 6, 13, 24, decided=0, map_name="dust"),               # not decided
            slot(1, 2, "hltv:10", 10, 6, 11, 24, decided=0, map_name="dust"),
            slot(2, 1, "hltv:9", 9, 6, 13, 21, day="2026-03-10"),                         # on the cut day
            slot(2, 1, "hltv:10", 10, 6, 8, 21, day="2026-03-10")]
    con.executemany("INSERT INTO fact_map_outcome VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)

    class Unclosable:
        def execute(self, sql):
            return con.execute(sql)

        def close(self):
            pass

    out = read_map_outcomes(Unclosable, cut=CUT)
    assert out.to_dict("records") == [{
        "hltv_match_id": 1, "map_name": "mirage", "day": pd.Timestamp("2026-03-01"), "team_a_hltv_id": 10,
        "team_b_hltv_id": 9, "a_won_map": True, "a_final_rounds": 13, "b_final_rounds": 11}]
