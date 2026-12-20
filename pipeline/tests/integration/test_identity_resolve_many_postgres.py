"""Resolving without persisting gives the result of the persisting call (real Postgres).

``resolve_many`` loads the manual overrides and runs the resolver as
``run_and_persist_many`` does, and writes to no identity table.

Needs ``POSTGRES_TEST_DSN`` (see ``identity_postgres``).
"""

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from psycopg2.extensions import make_dsn  # noqa: E402

from cs_data_pipeline.identity_resolution import (  # noqa: E402
    METHOD_MANUAL_OVERRIDE,
    ExpectedPlayer,
    ExpectedTeam,
    MatchIdentityContext,
    ObservedPlayer,
    ObservedTeam,
    PostgresIdentityRepository,
    normalize_team_alias,
)
from tests.integration.identity_postgres import (  # noqa: E402
    POSTGRES_DSN,
    execute,
    identity_database,
    rows,
)

pytestmark = pytest.mark.integration

if not POSTGRES_DSN:
    pytest.skip("POSTGRES_TEST_DSN not set for integration tests", allow_module_level=True)

TEAM_ID = 9100003
CLAN = "Nomadz second roster"

NAMED = "76561190000000001"  # plays under the nickname of an expected player
OVERRIDDEN = "76561190000000002"  # known only through an override
UNKNOWN = "76561190000000003"

OLDER = 2399000
MIDDLE = 2395000
NEWER = 2391000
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
    # A global player override, one for a single match that wins over it, and a team override.
    execute(
        dsn,
        "INSERT INTO identity_resolution.player_identity_overrides"
        " (match_id, steam_id_64, hltv_player_id) VALUES (NULL, %s, 102), (%s, %s, 101)",
        (OVERRIDDEN, NEWER, OVERRIDDEN),
    )
    execute(
        dsn,
        "INSERT INTO identity_resolution.team_identity_overrides"
        " (alias, alias_normalized, hltv_team_id) VALUES (%s, %s, %s)",
        (CLAN, normalize_team_alias(CLAN), TEAM_ID),
    )
    return repository


def test_resolve_many_equals_the_persisting_call_and_writes_nothing(dsn, repository):
    # Rows in the run, log, evidence and dictionary tables, which a write would change.
    repository.run_and_persist_many(_requests(OLDER), "silver_backfill", "v1")
    requests = _requests(MIDDLE, NEWER)
    stored = _identity_tables(dsn)
    # A server that refuses every write of this repository's transactions.
    read_only_dsn = make_dsn(dsn, options="-c default_transaction_read_only=on")
    read_only = PostgresIdentityRepository(lambda: psycopg2.connect(read_only_dsn))

    resolved = read_only.resolve_many(requests)

    assert _identity_tables(dsn) == stored
    persisted = repository.run_and_persist_many(requests, "silver_backfill", "v1")
    assert resolved == persisted
    assert _identity_tables(dsn) != stored
    assert _override_outcome(resolved[(MIDDLE, 1)]) == (102, METHOD_MANUAL_OVERRIDE)
    assert _override_outcome(resolved[(NEWER, 1)]) == (101, METHOD_MANUAL_OVERRIDE)
    (team,) = resolved[(NEWER, 1)].team_resolutions
    assert (team.hltv_team_id, team.method) == (TEAM_ID, METHOD_MANUAL_OVERRIDE)


def _requests(*match_ids):
    players = (
        ObservedPlayer(NAMED, aliases=("orbit",), clan_names=(CLAN,)),
        ObservedPlayer(OVERRIDDEN, aliases=("smurf account",), clan_names=(CLAN,)),
        ObservedPlayer(UNKNOWN, aliases=("nobody",), clan_names=(CLAN,)),
    )
    return {
        (match_id, 1): (
            MatchIdentityContext(
                match_id=match_id,
                map_partition=1,
                expected_teams=(ExpectedTeam(TEAM_ID, "The Nomadz"),),
                expected_players=(
                    ExpectedPlayer(100, "orbit", TEAM_ID),
                    ExpectedPlayer(101, "Lumen", TEAM_ID),
                    ExpectedPlayer(102, "sPark", TEAM_ID),
                ),
            ),
            players,
            (ObservedTeam(CLAN),),
        )
        for match_id in match_ids
    }


def _override_outcome(result):
    (resolution,) = [
        player for player in result.player_resolutions if player.steam_id_64 == OVERRIDDEN
    ]
    return resolution.hltv_player_id, resolution.method


def _identity_tables(dsn):
    tables = rows(
        dsn,
        "SELECT table_name FROM information_schema.tables"
        " WHERE table_schema = 'identity_resolution' AND table_type = 'BASE TABLE'"
        " ORDER BY table_name",
    )
    return {
        name: rows(dsn, f'SELECT t::text AS row FROM identity_resolution."{name}" t ORDER BY 1')
        for name in (table["table_name"] for table in tables)
    }
