"""The read-only export of the replay's HLTV inputs from the ranking Postgres.

The expected queries are written out in this test, one per file the replay reads.
"""

from __future__ import annotations

from pathlib import Path

import yaml

from silver.groundtruth_replay import hltv_export

REPLAY_CONFIG = Path(__file__).resolve().parents[1] / "groundtruth_replay" / "config.yaml"
DSN = "postgresql://owner:ranking-password@127.0.0.1:5433/cs_platform?sslmode=disable"
EXPECTED_QUERIES = {
    "player_map_performances.csv": (
        "select match_hltv_id, map_order, map_name, team_hltv_id, player_hltv_id, player_nickname, kd "
        "from hltv_metadata_bronze.player_map_performances"
    ),
    "matches.csv": (
        "select hltv_match_id, best_of, team1_hltv_id, team2_hltv_id, team1_score, team2_score, "
        "match_datetime from hltv_metadata_bronze.dim_matches"
    ),
    "player_steam_identities.csv": (
        "select steam_id_64, hltv_player_id, status from identity_resolution.player_steam_identities"
    ),
}


class FakeCursor:
    def __init__(self, events):
        self.events = events

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def copy_expert(self, sql, handle):
        self.events.append(("copy", sql))
        handle.write(f"exported by: {sql}\n".encode())


class FakeConnection:
    def __init__(self):
        self.events = []

    def set_session(self, **options):
        self.events.append(("session", options))

    def cursor(self):
        return FakeCursor(self.events)

    def close(self):
        self.events.append(("close", None))


def run(tmp_path, connection=None, environ=None, connect=None):
    connection = connection or FakeConnection()
    environ = {"IDENTITY_RESOLUTION_POSTGRES_DSN": DSN} if environ is None else environ
    code = hltv_export.main(
        ["--output-dir", str(tmp_path / "hltv")],
        environ=environ,
        connect=connect or (lambda dsn: connection),
    )
    return code, connection


def test_each_replay_input_is_copied_from_its_runbook_query(tmp_path):
    code, _ = run(tmp_path)

    assert code == 0
    for name, query in EXPECTED_QUERIES.items():
        written = (tmp_path / "hltv" / name).read_text(encoding="utf-8")
        assert written == f"exported by: COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)\n"


def test_the_files_are_the_ones_the_replay_config_reads(tmp_path):
    run(tmp_path)

    configured = yaml.safe_load(REPLAY_CONFIG.read_text(encoding="utf-8"))["hltv"]
    assert {Path(value).name for value in configured.values()} == {
        path.name for path in (tmp_path / "hltv").iterdir()
    }


def test_the_session_is_one_read_only_snapshot_before_the_first_query(tmp_path):
    _, connection = run(tmp_path)

    assert connection.events[0] == (
        "session",
        {"readonly": True, "isolation_level": "REPEATABLE READ"},
    )
    assert [kind for kind, _ in connection.events] == ["session", "copy", "copy", "copy", "close"]


def test_the_connection_uses_the_secret_dsn_of_the_environment(tmp_path):
    used = []

    run(tmp_path, connect=lambda dsn: used.append(dsn) or FakeConnection())

    assert used == [DSN]


def test_without_a_dsn_nothing_is_exported(tmp_path, capsys):
    code, connection = run(tmp_path, environ={})

    assert code == 2
    assert "IDENTITY_RESOLUTION_POSTGRES_DSN" in capsys.readouterr().err
    assert connection.events == []


def test_a_failed_connection_reports_the_error_type_without_the_dsn(tmp_path, capsys):
    def refuse(dsn):
        raise ConnectionRefusedError(f"could not connect with {dsn}")

    code, _ = run(tmp_path, connect=refuse)

    output = capsys.readouterr()
    assert code == 2
    assert "ConnectionRefusedError" in output.err
    assert "ranking-password" not in output.out + output.err
