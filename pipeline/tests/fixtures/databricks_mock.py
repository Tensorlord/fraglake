"""Mock fixtures for Databricks client and related components."""

import pytest
from unittest.mock import Mock, MagicMock
from datetime import datetime

from cs_data_pipeline.loaders.base_loader import DatabaseClient


@pytest.fixture
def mock_databricks_client():
    """Mock DatabricksClient instance."""
    client = Mock()

    # Mock query_dict method (returns list of dicts)
    def mock_query_dict(query, params=None):
        # Check for "SELECT ... WHERE hltv_team_id = :team_id" pattern
        if "hltv_team_id" in query and "dim_teams" in query:
            # Simulate team not found (return empty list for new inserts)
            return []
        elif "hltv_player_id" in query and "dim_players" in query:
            # Simulate player not found
            return []
        elif "team_player_key" in query and "bridge_team_players" in query:
            # Simulate bridge record not found
            return []
        return []

    client.query_dict = Mock(side_effect=mock_query_dict)

    # Mock execute method (INSERT/UPDATE)
    client.execute = Mock()

    # Mock _generate_surrogate_key method
    def mock_generate_surrogate_key(table_name, key_column):
        # Return incrementing keys
        if not hasattr(mock_generate_surrogate_key, "counter"):
            mock_generate_surrogate_key.counter = 1000
        mock_generate_surrogate_key.counter += 1
        return mock_generate_surrogate_key.counter

    client._generate_surrogate_key = Mock(side_effect=mock_generate_surrogate_key)

    return client


@pytest.fixture
def mock_databricks_client_with_existing_team():
    """Mock DatabricksClient with existing team (for UPDATE tests)."""
    client = Mock()

    # Mock query_dict to return existing team
    def mock_query_dict(query, params=None):
        if "dim_teams" in query and "hltv_team_id" in query:
            # Return existing team
            return [{"team_key": 500}]
        return []

    client.query_dict = Mock(side_effect=mock_query_dict)
    client.execute = Mock()

    # Mock _generate_surrogate_key
    client._generate_surrogate_key = Mock(return_value=1001)

    return client


@pytest.fixture
def mock_databricks_client_with_existing_player():
    """Mock DatabricksClient with existing player (for UPDATE tests)."""
    client = Mock()

    # Mock query_dict to return existing player
    def mock_query_dict(query, params=None):
        if "dim_players" in query and "hltv_player_id" in query:
            # Return existing player
            return [{"player_key": 1001}]
        return []

    client.query_dict = Mock(side_effect=mock_query_dict)
    client.execute = Mock()

    # Mock _generate_surrogate_key
    client._generate_surrogate_key = Mock(return_value=2001)

    return client


@pytest.fixture
def mock_db_client_spec():
    """Spec'd Mock database-client test double (safety-net seam).

    Unlike the unspec'd fixtures above (``mock_databricks_client`` et al.),
    this double is built with ``Mock(spec=DatabaseClient)``: accessing or
    calling any attribute that is not part of ``DatabaseClient`` raises
    ``AttributeError``, exactly as production code would.

    ``DatabaseClient`` (``cs_data_pipeline.loaders.base_loader``) is a
    dependency-free ``typing.Protocol`` -- {``execute``, ``query_dict``,
    ``insert``} -- and is the real contract that every loader in this
    package duck-types against, regardless of which concrete backend is
    wired in. Spec'ing against the Protocol (rather than any one concrete
    client class) means this safety net needs no optional driver package
    to import, so it can't silently no-op just because a particular
    backend's dependency isn't installed in a given environment. It has
    neither ``execute_query`` nor ``_generate_surrogate_key``, so both are
    caught identically.

    (``DatabricksClient`` itself -- the class this fixture module is named
    after -- was removed as dead code from trunk in a commit ("remove
    dead event-stages Databricks DAG + client + loader"); this
    fixture specs the surviving Protocol, not that deleted class.)

    Use this fixture (or migrate existing tests to it, tracked separately)
    to catch code that calls nonexistent client methods (e.g.
    ``execute_query``, ``_generate_surrogate_key``) instead of silently
    accepting any attribute name the way an unspec'd ``Mock()`` does.
    """
    return Mock(spec=DatabaseClient)


@pytest.fixture
def sample_team_record():
    """Sample team record for testing."""
    return {
        "hltv_team_id": 9100004,
        "team_name": "Nova Vista",
        "country_name": "Exampleland",
        "region": None,
        "twitter_url": "https://twitter.com/example_team",
        "facebook_url": "https://facebook.com/example_team",
        "instagram_url": "https://instagram.com/example_team",
        "hltv_team_url": "https://hltv.org/team/9100004/Nova-Vista",
        "data_source": "hltv_web",
    }


@pytest.fixture
def sample_player_record():
    """Sample player record for testing."""
    return {
        "hltv_player_id": 9000006,
        "nickname": "fixture_star",
        "first_name": "Given",
        "last_name": "Family",
        "country_name": "Exampleland",
        "is_retired": False,
        "twitter_url": "https://twitter.com/fixture_star",
        "twitch_url": "https://twitch.tv/fixture_star",
        "instagram_url": "https://instagram.com/fixture_star",
        "youtube_url": None,
        "faceit_url": None,
        "hltv_player_url": "https://hltv.org/player/9000006/fixture_star",
        "data_source": "hltv_web",
    }


@pytest.fixture
def sample_bridge_team_player_record():
    """Sample bridge_team_players record for testing."""
    return {
        "team_key": 500,
        "player_key": 1001,
        "hltv_team_id": 9100004,
        "hltv_player_id": 9000006,
        "team_name": "Nova Vista",
        "player_nickname": "fixture_star",
        "start_date": datetime(2024, 1, 15).date(),
        "end_date": None,
        "is_active": True,
        "is_on_loan": False,
        "is_benched": False,
        "data_source": "hltv_scraper",
    }
