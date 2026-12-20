"""Guard test for the spec'd database-client test double (safety-net seam).

Proves that ``mock_db_client_spec`` (built with ``Mock(spec=DatabaseClient)``)
raises ``AttributeError`` for nonexistent methods exactly as production code
would, and contrasts this with the legacy unspec'd ``mock_databricks_client``
fixture, which silently accepts any attribute name -- including methods that
do not exist on the real contract (e.g. ``execute_query``). This is the
mechanism that would have caught finding #8 / 1.1.

NOTE ON SPEC TARGET: the fixture specs against ``DatabaseClient``
(``cs_data_pipeline.loaders.base_loader``), a dependency-free
``typing.Protocol`` -- {``execute``, ``query_dict``, ``insert``} -- rather
than any single concrete client class. This is the real contract that
every loader in this package duck-types against, and it needs no optional
driver package to import, so the safety net can't silently no-op just
because a particular backend's dependency isn't installed in a given
environment. ``DatabricksClient`` itself
(``cs_data_pipeline/utils/databricks_client.py``) was removed as dead code
in a commit ("remove dead event-stages Databricks DAG + client +
loader", merged 2026-07-06 -- already on ``main`` before this task
branched); this fixture module's name is a naming-cleanup holdover (tracked
separately), but the Protocol it specs against has neither
``execute_query`` nor ``_generate_surrogate_key``, so both are caught
identically.
"""

import pytest

from cs_data_pipeline.loaders.base_loader import DatabaseClient


class TestDatabaseClientSpecDouble:
    """mock_db_client_spec enforces the real DatabaseClient Protocol's API surface."""

    def test_execute_query_raises_attribute_error(self, mock_db_client_spec):
        """execute_query is not part of DatabaseClient -> AttributeError."""
        with pytest.raises(AttributeError):
            mock_db_client_spec.execute_query("SELECT 1")

    def test_generate_surrogate_key_raises_attribute_error(self, mock_db_client_spec):
        """_generate_surrogate_key is not part of DatabaseClient -> AttributeError."""
        with pytest.raises(AttributeError):
            mock_db_client_spec._generate_surrogate_key("dim_teams", "team_key")

    def test_real_method_is_accessible_and_callable(self, mock_db_client_spec):
        """query_dict IS part of DatabaseClient -> accessible, callable, no error."""
        result = mock_db_client_spec.query_dict("SELECT 1", {})

        # Should not raise, and should return a Mock (autospec'd return value)
        assert result is not None

    def test_legacy_unspec_fixture_does_not_raise_on_execute_query(self, mock_databricks_client):
        """BASELINE CONTRAST: the legacy unspec'd fixture does NOT catch this bug.

        This proves mock_db_client_spec is strictly stronger: calling a
        nonexistent method on the legacy Mock() succeeds silently (returns
        another Mock) instead of raising AttributeError, which is exactly how
        the live bug (calling nonexistent execute_query, swallowed by a
        blanket except) went undetected under the legacy fixture.
        """
        # No exception raised here -- unspec'd Mock() accepts any attribute name.
        result = mock_databricks_client.execute_query("SELECT 1")
        assert result is not None

    def test_execute_query_is_not_part_of_database_client_protocol(self):
        """Ground truth: confirm execute_query really is absent from the Protocol."""
        assert not hasattr(DatabaseClient, "execute_query")

    def test_generate_surrogate_key_is_not_part_of_database_client_protocol(self):
        """Ground truth: confirm _generate_surrogate_key really is absent from the Protocol."""
        assert not hasattr(DatabaseClient, "_generate_surrogate_key")
