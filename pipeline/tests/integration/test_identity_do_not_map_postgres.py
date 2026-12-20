"""The do-not-map list: its table in the schema, and its entries (real Postgres).

``schema_sql()`` creates ``player_do_not_map``. It also runs against databases that
already hold the table, so it must keep the table as it is and take no lock on it.

Needs ``POSTGRES_TEST_DSN`` (see ``identity_postgres``).
"""

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from psycopg2.extensions import make_dsn  # noqa: E402

from cs_data_pipeline.identity_resolution import (  # noqa: E402
    DoNotMapEntry,
    PostgresIdentityRepository,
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

COACH = "76561190000000001"
OBSERVER = "76561190000000002"
ANALYST = "76561190000000003"
UNLISTED = "76561190000000004"

TABLE = "identity_resolution.player_do_not_map"

# The table as databases hold it that had it before it was part of ``schema_sql()``.
EXISTING_TABLE_DDL = """
    CREATE TABLE identity_resolution.player_do_not_map (
        steam_id_64 character varying(17) NOT NULL PRIMARY KEY,
        hltv_person_id integer,
        entity_type character varying(32) NOT NULL,
        reason text NOT NULL,
        author character varying(64) NOT NULL,
        is_active boolean DEFAULT true NOT NULL,
        created_at timestamp with time zone DEFAULT now() NOT NULL
    )
"""

# (name, type, length, nullable, default)
EXPECTED_COLUMNS = [
    ("steam_id_64", "character varying", 17, "NO", None),
    ("hltv_person_id", "integer", None, "YES", None),
    ("entity_type", "character varying", 32, "NO", None),
    ("reason", "text", None, "NO", None),
    ("author", "character varying", 64, "NO", None),
    ("is_active", "boolean", None, "NO", "true"),
    ("created_at", "timestamp with time zone", None, "NO", "now()"),
]


@pytest.fixture
def dsn():
    with identity_database({}) as database_dsn:
        yield database_dsn


@pytest.fixture
def repository(dsn):
    repository = _repository(dsn)
    repository.ensure_schema()
    return repository


# --- schema -------------------------------------------------------------------------


def test_schema_on_an_empty_database_creates_the_table(dsn, repository):
    assert _columns(dsn) == EXPECTED_COLUMNS
    assert _primary_key(dsn) == ["steam_id_64"]


def test_schema_keeps_a_table_that_already_holds_entries(dsn):
    execute(dsn, "CREATE SCHEMA identity_resolution")
    execute(dsn, EXISTING_TABLE_DDL)
    execute(
        dsn,
        f"INSERT INTO {TABLE} (steam_id_64, entity_type, reason, author)"
        " VALUES (%s, 'coach', 'team coach', 'operator')",
        (COACH,),
    )
    before = rows(dsn, f"SELECT * FROM {TABLE}")
    repository = _repository(dsn)

    repository.ensure_schema()
    repository.ensure_schema()

    assert rows(dsn, f"SELECT * FROM {TABLE}") == before
    assert _columns(dsn) == EXPECTED_COLUMNS
    assert repository.load_do_not_map_entries([COACH]) == {
        COACH: DoNotMapEntry(COACH, "coach", "team coach", "operator")
    }


def test_schema_setup_takes_no_lock_on_the_existing_table(dsn, repository):
    holder = psycopg2.connect(dsn)
    try:
        with holder.cursor() as cursor:
            cursor.execute(f"LOCK TABLE {TABLE} IN ACCESS EXCLUSIVE MODE")

        # Any lock request on the table would now fail after the timeout.
        _repository(make_dsn(dsn, options="-c lock_timeout=2s")).ensure_schema()
    finally:
        holder.close()


# --- entries ------------------------------------------------------------------------


def test_batch_read_returns_the_active_entries_of_the_asked_ids(repository):
    coach = DoNotMapEntry(COACH, "coach", "team coach", "operator", hltv_person_id=42)
    repository.add_do_not_map_entry(coach)
    repository.add_do_not_map_entry(DoNotMapEntry(OBSERVER, "observer", "broadcast", "operator"))
    repository.add_do_not_map_entry(DoNotMapEntry(ANALYST, "analyst", "team analyst", "operator"))
    repository.deactivate_do_not_map_entry(OBSERVER)

    assert repository.load_do_not_map_entries([COACH, OBSERVER, UNLISTED, COACH]) == {COACH: coach}
    assert repository.load_do_not_map_entries([]) == {}


def test_deactivate_switches_off_only_an_active_entry(dsn, repository):
    repository.add_do_not_map_entry(DoNotMapEntry(COACH, "coach", "team coach", "operator"))

    assert repository.deactivate_do_not_map_entry(UNLISTED) is False
    assert repository.deactivate_do_not_map_entry(COACH) is True
    assert repository.deactivate_do_not_map_entry(COACH) is False
    assert rows(dsn, f"SELECT steam_id_64, is_active FROM {TABLE}") == [
        {"steam_id_64": COACH, "is_active": False}
    ]


def test_adding_a_deactivated_id_again_activates_it_with_the_new_values(dsn, repository):
    repository.add_do_not_map_entry(DoNotMapEntry(COACH, "coach", "team coach", "operator"))
    (first,) = rows(dsn, f"SELECT created_at FROM {TABLE}")
    repository.deactivate_do_not_map_entry(COACH)
    replacement = DoNotMapEntry(COACH, "observer", "broadcast", "second operator", hltv_person_id=7)

    repository.add_do_not_map_entry(replacement)

    assert repository.load_do_not_map_entries([COACH]) == {COACH: replacement}
    assert rows(dsn, f"SELECT created_at FROM {TABLE}") == [first]


@pytest.mark.parametrize("deactivated", [False, True], ids=["active", "deactivated"])
@pytest.mark.parametrize(
    ("named", "stored"), [(None, 42), (7, 7)], ids=["no person named", "person named"]
)
def test_adding_an_id_again_keeps_its_hltv_person_unless_another_is_named(
    repository, deactivated, named, stored
):
    repository.add_do_not_map_entry(
        DoNotMapEntry(COACH, "coach", "team coach", "operator", hltv_person_id=42)
    )
    if deactivated:
        repository.deactivate_do_not_map_entry(COACH)

    repository.add_do_not_map_entry(
        DoNotMapEntry(COACH, "observer", "broadcast", "second operator", hltv_person_id=named)
    )

    assert repository.load_do_not_map_entries([COACH]) == {
        COACH: DoNotMapEntry(
            COACH, "observer", "broadcast", "second operator", hltv_person_id=stored
        )
    }


def test_a_new_entry_without_an_hltv_person_stores_none(dsn, repository):
    repository.add_do_not_map_entry(DoNotMapEntry(COACH, "coach", "team coach", "operator"))

    assert rows(dsn, f"SELECT hltv_person_id FROM {TABLE}") == [{"hltv_person_id": None}]


# --- helpers ------------------------------------------------------------------------


def _repository(dsn):
    return PostgresIdentityRepository(lambda: psycopg2.connect(dsn))


def _columns(dsn):
    stored = rows(
        dsn,
        "SELECT column_name, data_type, character_maximum_length, is_nullable, column_default"
        " FROM information_schema.columns"
        " WHERE table_schema = 'identity_resolution' AND table_name = 'player_do_not_map'"
        " ORDER BY ordinal_position",
    )
    return [tuple(column.values()) for column in stored]


def _primary_key(dsn):
    stored = rows(
        dsn,
        "SELECT a.attname FROM pg_index i"
        " JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)"
        " WHERE i.indrelid = %s::regclass AND i.indisprimary",
        (TABLE,),
    )
    return [column["attname"] for column in stored]
