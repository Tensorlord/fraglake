"""Identity dictionary rows keep the state of the newest observation (real Postgres).

``player_steam_identities`` and ``team_aliases`` are ordered by the match date of
``hltv_metadata_bronze.dim_matches``, then match id, then map partition, so a rerun of
an older date never replaces newer state.

Needs ``POSTGRES_TEST_DSN``: a Postgres 15+ server whose role may create databases.
Every test runs in a database of its own (``identity_postgres.identity_database``).
"""

import contextlib
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from cs_data_pipeline.identity_resolution import (  # noqa: E402
    METHOD_MANUAL_OVERRIDE,
    METHOD_NORMALIZED_EXACT,
    METHOD_ROSTER_VOTE,
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    STATUS_UNRESOLVED,
    ExpectedPlayer,
    ExpectedTeam,
    IdentityResolutionResult,
    MatchIdentityContext,
    ObservedPlayer,
    ObservedTeam,
    PlayerResolution,
    PostgresIdentityRepository,
    TeamResolution,
)
from tests.integration.identity_postgres import (  # noqa: E402
    POSTGRES_DSN,
    execute as _execute,
    identity_database,
    rows as _rows,
)

pytestmark = pytest.mark.integration

if not POSTGRES_DSN:
    pytest.skip("POSTGRES_TEST_DSN not set for integration tests", allow_module_level=True)

STEAM_ID = "76561198990000008"
SECOND_STEAM_ID = "76561198990000009"
TEAM_ID = 9100003

# Match ids deliberately run against the dates: the older match has the higher id,
# as HLTV ids are given out when a match is announced, not when it is played.
OLDER = 2399000  # 2026-04-11
MIDDLE = 2395000  # 2026-05-15
NEWER = 2391000  # 2026-06-20
UNDATED = 2398000  # not in dim_matches
MATCH_DATES = {
    OLDER: "2026-04-11 12:00",
    MIDDLE: "2026-05-15 12:00",
    NEWER: "2026-06-20 12:00",
}


@pytest.fixture
def dsn():
    with identity_database(MATCH_DATES) as database_dsn:
        yield database_dsn


@pytest.fixture
def repository(dsn):
    repository = PostgresIdentityRepository(lambda: psycopg2.connect(dsn))
    repository.ensure_schema()
    return repository


def test_older_rerun_leaves_newer_player_state_unchanged(dsn, repository):
    _observe(repository, NEWER, source="parser_dag", players=[_player(nickname="orbit", score=0.9)])
    newer_state = _player_row(dsn)

    _observe(
        repository,
        OLDER,
        source="silver_backfill",
        players=[_player(nickname="Lumen", status=STATUS_AUTO_CONFIDENT, score=1.0)],
    )

    # The only thing the older observation adds is the earlier first sighting.
    assert _player_row(dsn) == {
        **newer_state,
        "first_seen_match_id": OLDER,
        "first_seen_map_partition": 1,
    }
    assert newer_state["last_seen_match_id"] == NEWER
    assert newer_state["canonical_nickname"] == "orbit"
    assert newer_state["status"] == STATUS_CONFIRMED
    assert newer_state["source"] == "parser_dag"


def test_older_rerun_does_not_clear_a_newer_review_status(dsn, repository):
    _observe(repository, MIDDLE, players=[_player(hltv_player_id=100)])
    _observe(repository, NEWER, players=[_player(hltv_player_id=200)])
    flagged = _player_row(dsn)

    _observe(repository, OLDER, players=[_player(hltv_player_id=100)])

    assert flagged["status"] == STATUS_NEEDS_REVIEW
    assert _player_row(dsn) == {**flagged, "first_seen_match_id": OLDER}


def test_older_conflicting_observation_changes_nothing(dsn, repository):
    _observe(repository, NEWER, players=[_player(hltv_player_id=100, nickname=None)])
    newer_state = _player_row(dsn)

    # Another player's sighting: neither a status change, a first sighting nor a name.
    _observe(repository, OLDER, players=[_player(hltv_player_id=200, nickname="other")])

    assert _player_row(dsn) == newer_state


def test_older_rerun_adds_a_nickname_the_row_does_not_have(dsn, repository):
    _observe(repository, NEWER, players=[_player(nickname=None)])
    newer_state = _player_row(dsn)

    _observe(repository, OLDER, players=[_player(nickname="Lumen")])

    assert _player_row(dsn) == {
        **newer_state,
        "canonical_nickname": "Lumen",
        "first_seen_match_id": OLDER,
    }


def test_older_observation_inserts_an_unknown_steam_id(dsn, repository):
    _observe(repository, OLDER, players=[_player(nickname="Lumen")])

    row = _player_row(dsn)
    assert row["canonical_nickname"] == "Lumen"
    assert (row["first_seen_match_id"], row["last_seen_match_id"]) == (OLDER, OLDER)


def test_newer_observation_replaces_player_state(dsn, repository):
    _observe(repository, OLDER, source="parser_dag", players=[_player(nickname="Lumen")])

    _observe(
        repository,
        NEWER,
        source="silver_backfill",
        players=[_player(nickname="orbit", status=STATUS_AUTO_CONFIDENT)],
    )

    row = _player_row(dsn)
    assert row["canonical_nickname"] == "orbit"
    assert row["status"] == STATUS_AUTO_CONFIDENT
    assert row["source"] == "silver_backfill"
    assert row["last_seen_match_id"] == NEWER
    assert row["first_seen_match_id"] == OLDER
    assert row["evidence"]["resolution"]["canonical_nickname"] == "orbit"


def test_rerun_of_the_newest_observation_applies(dsn, repository):
    _observe(repository, NEWER, source="parser_dag", players=[_player(nickname="orbit")])

    _observe(repository, NEWER, source="silver_backfill", players=[_player(nickname="Orbit")])

    row = _player_row(dsn)
    assert (row["canonical_nickname"], row["source"]) == ("Orbit", "silver_backfill")


def test_maps_of_one_match_are_ordered_by_map_partition(dsn, repository):
    _observe(repository, NEWER, map_partition=2, players=[_player(nickname="map-two")])
    second_map_state = _player_row(dsn)

    _observe(repository, NEWER, map_partition=1, players=[_player(nickname="map-one")])

    assert _player_row(dsn) == {**second_map_state, "first_seen_map_partition": 1}


@pytest.mark.parametrize("stored_partition, rerun_partition", [(0, 1), (1, 0), (None, 1), (1, None)])
def test_single_map_demo_partitions_are_one_observation(
    dsn, repository, stored_partition, rerun_partition
):
    _observe(repository, UNDATED, map_partition=stored_partition, players=[_player(nickname="a")])

    # The undated match leaves "same observation" as the only reason to apply.
    _observe(repository, UNDATED, map_partition=rerun_partition, players=[_player(nickname="b")])

    assert _player_row(dsn)["canonical_nickname"] == "b"


def test_undated_observation_does_not_replace_dated_state(dsn, repository):
    _observe(repository, OLDER, players=[_player(nickname="Lumen")])
    dated_state = _player_row(dsn)

    _observe(repository, UNDATED, players=[_player(nickname="orbit")])

    assert _player_row(dsn) == dated_state


@pytest.mark.parametrize(
    "written_at, replaced",
    [("2026-05-01 00:00+00", True), ("2026-07-01 00:00+00", False)],
)
def test_undated_state_is_replaced_only_by_a_match_played_after_it_was_written(
    dsn, repository, written_at, replaced
):
    _observe(repository, UNDATED, players=[_player(nickname="stored")])
    _execute(dsn, "UPDATE identity_resolution.player_steam_identities SET updated_at = %s", (written_at,))

    _observe(repository, MIDDLE, players=[_player(nickname="incoming")])

    row = _player_row(dsn)
    assert row["canonical_nickname"] == ("incoming" if replaced else "stored")
    assert row["last_seen_match_id"] == (MIDDLE if replaced else UNDATED)


def test_older_rerun_leaves_newer_team_alias_unchanged(dsn, repository):
    _observe(repository, NEWER, source="parser_dag", teams=[_team("The Nomadz", score=0.9)])
    newer_state = _team_row(dsn)

    _observe(
        repository,
        OLDER,
        source="silver_backfill",
        teams=[_team("TheNomadz_", status=STATUS_AUTO_CONFIDENT, score=1.0, canonical="Old name")],
    )

    assert _team_row(dsn) == newer_state
    assert newer_state["alias"] == "The Nomadz"
    assert newer_state["source"] == "parser_dag"
    assert (newer_state["last_seen_match_id"], newer_state["last_seen_map_partition"]) == (NEWER, 1)


def test_newer_observation_replaces_team_alias_state(dsn, repository):
    _observe(repository, OLDER, source="parser_dag", teams=[_team("TheNomadz_")])

    _observe(repository, NEWER, source="silver_backfill", teams=[_team("The Nomadz")])

    row = _team_row(dsn)
    assert (row["alias"], row["source"], row["last_seen_match_id"]) == (
        "The Nomadz",
        "silver_backfill",
        NEWER,
    )


def test_older_rerun_adds_a_team_name_the_alias_does_not_have(dsn, repository):
    _observe(repository, NEWER, teams=[_team("The Nomadz", canonical=None)])
    newer_state = _team_row(dsn)

    _observe(repository, OLDER, teams=[_team("TheNomadz_", canonical="The Nomadz")])

    assert _team_row(dsn) == {**newer_state, "canonical_team_name": "The Nomadz"}


@pytest.mark.parametrize(
    "match_id, replaced",
    [(OLDER, False), (NEWER, True), (UNDATED, False)],
)
def test_alias_stored_before_observations_were_recorded(dsn, match_id, replaced):
    """A table from before the columns existed is upgraded in place; its rows were
    written on an unknown observation no later than ``updated_at``."""
    _execute(dsn, "CREATE SCHEMA identity_resolution")
    _execute(
        dsn,
        """
        CREATE TABLE identity_resolution.team_aliases (
            team_alias_id BIGSERIAL PRIMARY KEY,
            alias TEXT NOT NULL,
            alias_normalized TEXT NOT NULL,
            hltv_team_id INTEGER NOT NULL,
            canonical_team_name TEXT,
            confidence NUMERIC(6,4) NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            source TEXT NOT NULL,
            evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_team_aliases_alias_team UNIQUE (alias_normalized, hltv_team_id)
        )
        """,
    )
    _execute(
        dsn,
        """
        INSERT INTO identity_resolution.team_aliases
            (alias, alias_normalized, hltv_team_id, canonical_team_name, status, source, updated_at)
        VALUES ('The Nomadz', 'thenomadz', %s, 'The Nomadz', 'confirmed', 'parser_dag',
                '2026-05-01 00:00+00')
        """,
        (TEAM_ID,),
    )
    repository = PostgresIdentityRepository(lambda: psycopg2.connect(dsn))
    repository.ensure_schema()
    repository.ensure_schema()
    stored_state = _team_row(dsn)

    _observe(repository, match_id, source="silver_backfill", teams=[_team("THENOMADZ")])

    if replaced:
        row = _team_row(dsn)
        assert (row["alias"], row["source"], row["last_seen_match_id"]) == (
            "THENOMADZ",
            "silver_backfill",
            match_id,
        )
    else:
        assert _team_row(dsn) == stored_state
        assert stored_state["last_seen_match_id"] is None


@pytest.mark.parametrize("order", [(NEWER, OLDER), (OLDER, NEWER)])
def test_batch_run_keeps_the_newest_map_whatever_the_processing_order(dsn, repository, order):
    names = {OLDER: ("Lumen", "TheNomadz_"), NEWER: ("orbit", "The Nomadz")}
    requests = {}
    for match_id in order:
        nickname, clan = names[match_id]
        context = MatchIdentityContext(
            match_id=match_id,
            map_partition=1,
            expected_teams=(ExpectedTeam(TEAM_ID, "The Nomadz"),),
            expected_players=(ExpectedPlayer(100, nickname, TEAM_ID),),
        )
        requests[(match_id, 1)] = (
            context,
            (ObservedPlayer(STEAM_ID, aliases=(nickname,), clan_names=(clan,)),),
            (ObservedTeam(clan),),
        )

    repository.run_and_persist_many(requests, "silver_backfill", "v1")

    player_row = _player_row(dsn)
    assert (player_row["canonical_nickname"], player_row["last_seen_match_id"]) == ("orbit", NEWER)
    assert player_row["first_seen_match_id"] == OLDER
    team_row = _team_row(dsn)
    assert (team_row["alias"], team_row["last_seen_match_id"]) == ("The Nomadz", NEWER)


def test_unpromoted_team_resolution_is_not_stored(dsn, repository):
    _observe(repository, NEWER, teams=[_team("The Nomadz", method=METHOD_ROSTER_VOTE)])

    assert _rows(dsn, "SELECT * FROM identity_resolution.team_aliases") == []


# Conflicting observations: a stored steam id that a promotable observation
# gives to another player is listed by v_player_identity_conflicts whatever the order
# the two observations were processed in. The writer keeps the first stored player id,
# so which id is "stored" follows the order; the pair and the age flag do not.
@pytest.mark.parametrize(
    ("first", "second", "observation_is_older"),
    [
        pytest.param((OLDER, 100), (NEWER, 200), False, id="older-then-newer"),
        pytest.param((NEWER, 200), (OLDER, 100), True, id="newer-then-older"),
    ],
)
def test_conflict_view_lists_a_conflict_in_either_processing_order(
    dsn, repository, first, second, observation_is_older
):
    first_match, first_player = first
    second_match, second_player = second
    _observe(repository, first_match, players=[_player(hltv_player_id=first_player)])
    _observe(repository, second_match, players=[_player(hltv_player_id=second_player)])
    stored_state = _player_row(dsn)

    (conflict,) = _conflicts(dsn)

    assert conflict["steam_id_64"] == STEAM_ID
    assert (conflict["stored_hltv_player_id"], conflict["observed_hltv_player_id"]) == (
        first_player,
        second_player,
    )
    assert (conflict["match_id"], conflict["map_partition"]) == (second_match, 1)
    assert conflict["observation_is_older"] is observation_is_older
    assert _player_row(dsn) == stored_state


def test_conflict_view_does_not_change_the_newer_state_an_older_observation_left(
    dsn, repository
):
    _observe(repository, NEWER, players=[_player(hltv_player_id=200)])
    newer_state = _player_row(dsn)
    _observe(repository, OLDER, players=[_player(hltv_player_id=100)])

    assert [row["observed_hltv_player_id"] for row in _conflicts(dsn)] == [100]
    assert _player_row(dsn) == newer_state
    assert newer_state["status"] == STATUS_CONFIRMED


def test_conflict_view_ignores_the_same_player_seen_twice(dsn, repository):
    _observe(repository, NEWER, players=[_player(hltv_player_id=100)])
    _observe(repository, OLDER, players=[_player(hltv_player_id=100)])

    assert _conflicts(dsn) == []


@pytest.mark.parametrize("status", [STATUS_NEEDS_REVIEW, STATUS_UNRESOLVED])
def test_conflict_view_ignores_another_player_in_an_unpromoted_observation(
    dsn, repository, status
):
    _observe(repository, NEWER, players=[_player(hltv_player_id=100)])
    _observe(repository, OLDER, players=[_player(hltv_player_id=200, status=status)])

    assert _conflicts(dsn) == []


def test_conflict_view_drops_a_conflict_once_a_rerun_resolves_the_stored_player(
    dsn, repository
):
    _observe(repository, NEWER, players=[_player(hltv_player_id=100)])
    _observe(repository, OLDER, players=[_player(hltv_player_id=200)])
    assert len(_conflicts(dsn)) == 1

    # The rerun of the same map reuses its run and replaces that run's evidence.
    _observe(repository, OLDER, players=[_player(hltv_player_id=100)])

    assert _conflicts(dsn) == []


def test_mapping_ui_conflict_query_reads_the_view(dsn, repository):
    from tools.identity_mapping_ui import queries

    _observe(repository, NEWER, players=[_player(hltv_player_id=200)])
    _observe(repository, OLDER, players=[_player(hltv_player_id=100)])

    sql, params = queries.build_player_identity_conflicts_query()
    (row,) = _rows(dsn, sql, params)

    assert (row["steam_id_64"], row["observed_hltv_player_id"]) == (STEAM_ID, 100)
    assert row["observation_is_older"] is True


@pytest.mark.parametrize(
    ("include_manual_overrides", "expected_observed_ids"),
    [
        pytest.param(False, [200], id="default-hides-manual-overrides"),
        pytest.param(True, [200, 300], id="shows-manual-overrides-on-request"),
    ],
)
def test_mapping_ui_conflict_query_hides_manual_override_conflicts_unless_asked(
    dsn, repository, include_manual_overrides, expected_observed_ids
):
    from tools.identity_mapping_ui import queries

    _observe(repository, NEWER, players=[_player(hltv_player_id=100)])
    _observe(repository, OLDER, players=[_player(hltv_player_id=200)])
    _observe(
        repository,
        MIDDLE,
        players=[_player(hltv_player_id=300, method=METHOD_MANUAL_OVERRIDE)],
    )
    assert len(_conflicts(dsn)) == 2

    sql, params = queries.build_player_identity_conflicts_query(
        include_manual_overrides=include_manual_overrides
    )
    rows = _rows(dsn, sql, params)

    assert sorted(row["observed_hltv_player_id"] for row in rows) == expected_observed_ids


def test_maps_with_the_same_players_written_at_once_are_both_stored(dsn, repository):
    # The maps of one match are resolved by parallel tasks, each listing the players in its own order.
    # Each writer pauses after its first dictionary row, long enough for the other one to store its own.
    both_hold_a_row = threading.Barrier(2)

    class PausingCursor(psycopg2.extensions.cursor):
        paused = False

        def execute(self, sql, params=None):
            super().execute(sql, params)
            if not self.paused and "player_steam_identities AS stored" in sql:
                self.paused = True
                with contextlib.suppress(threading.BrokenBarrierError):
                    both_hold_a_row.wait(timeout=2)

    concurrent = PostgresIdentityRepository(lambda: psycopg2.connect(dsn, cursor_factory=PausingCursor))
    first = _player()
    second = replace(_player(hltv_player_id=200, nickname="Lumen"), steam_id_64=SECOND_STEAM_ID)

    with ThreadPoolExecutor(max_workers=2) as pool:
        writes = [
            pool.submit(_observe, concurrent, NEWER, map_partition=partition, players=players)
            for partition, players in ((1, [first, second]), (2, [second, first]))
        ]
        for write in writes:
            write.result()

    stored = _rows(
        dsn,
        "SELECT steam_id_64, last_seen_map_partition FROM identity_resolution.player_steam_identities"
        " ORDER BY steam_id_64",
    )
    assert stored == [
        {"steam_id_64": STEAM_ID, "last_seen_map_partition": 2},
        {"steam_id_64": SECOND_STEAM_ID, "last_seen_map_partition": 2},
    ]


def _conflicts(dsn):
    return _rows(
        dsn,
        "SELECT * FROM identity_resolution.v_player_identity_conflicts"
        " ORDER BY match_id, map_partition",
    )


def _player(
    *,
    hltv_player_id=100,
    nickname="orbit",
    status=STATUS_CONFIRMED,
    score=0.95,
    method=METHOD_NORMALIZED_EXACT,
):
    return PlayerResolution(
        steam_id_64=STEAM_ID,
        hltv_player_id=hltv_player_id,
        hltv_team_id=TEAM_ID,
        canonical_nickname=nickname,
        score=score,
        status=status,
        method=method,
    )


def _team(
    spelling,
    *,
    status=STATUS_CONFIRMED,
    score=0.95,
    canonical="The Nomadz",
    method=METHOD_NORMALIZED_EXACT,
):
    return TeamResolution(
        raw_name=spelling,
        hltv_team_id=TEAM_ID,
        canonical_name=canonical,
        score=score,
        status=status,
        method=method,
    )


def _observe(repository, match_id, *, map_partition=1, source="parser_dag", players=(), teams=()):
    run_id = repository.start_run(match_id, map_partition, source, "v1")
    repository.write_resolution_result(
        run_id,
        IdentityResolutionResult(tuple(players), tuple(teams), {}),
        source,
    )


def _player_row(dsn):
    (row,) = _rows(dsn, "SELECT * FROM identity_resolution.player_steam_identities")
    return row


def _team_row(dsn):
    (row,) = _rows(dsn, "SELECT * FROM identity_resolution.team_aliases")
    return row
