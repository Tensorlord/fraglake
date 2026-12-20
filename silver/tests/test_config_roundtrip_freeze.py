"""T0.3 - config round-trip / freeze guard (Phase-0 safety net for plan 3.1).

Guards the config-freeze work (task 3.1). Loads the REAL
``silver/pipeline/config.yaml`` through the REAL config loader
(``silver.pipeline.config_loader.load_config``) and asserts:

* the YAML round-trips into a fully-populated ``PipelineConfig`` dataclass and
  attribute access works end-to-end (this exercises ``from_yaml`` + ``_validate``);
* ``get_enabled_entities()`` returns the frozen expected set (order-independent);
* the ``duckdb_runner`` ``postgres.enabled = False`` toggle
  (``duckdb_runner.py:316-319``) is a pure runtime flip that disables Postgres
  enrichment without disturbing the enabled-entity set.

Pure unit test - no Docker / Trino / MinIO / Postgres / Spark are started, and
nothing here touches the network or a Delta table. Deterministic.
"""

from dataclasses import FrozenInstanceError, replace
from pathlib import Path

import pytest

import silver.pipeline.config_loader as config_loader
from silver.pipeline.config_loader import (
    EntityConfig,
    PipelineConfig,
    PostgresConfig,
    load_config,
)

# config.yaml ships next to config_loader.py inside silver/pipeline/.
CONFIG_YAML = Path(config_loader.__file__).parent / "config.yaml"

# The frozen set of entities that config.yaml declares enabled. This is the
# contract task 3.1 (config-freeze) must not silently change; a diff here is a
# loud, reviewable signal rather than a quiet behavioural drift.
EXPECTED_ENABLED_ENTITIES = frozenset(
    {
        "player_states",
        "match_metadata",
        "event_index",
        "player_event_states",
        "team_event_states",
        "event_state_availability",
        "kill_events",
        "damage_events",
        "flash_events",
        "grenade_events",
        "weapon_fire_events",
        "economy_events",
        "team_states",
        "bomb_events",
        "round_events",
        "freeze_events",
        "dq_rejected_maps",
    }
)


@pytest.fixture()
def config() -> PipelineConfig:
    """Load a FRESH PipelineConfig per test.

    Function-scoped on purpose: the toggle test rebinds its local ``config``
    via ``dataclasses.replace`` (the config dataclasses are frozen), so a
    fresh load here keeps each test independent regardless.
    """
    assert CONFIG_YAML.exists(), f"expected shipped config.yaml at {CONFIG_YAML}"
    return load_config(str(CONFIG_YAML))


def test_config_yaml_round_trips_via_loader(config: PipelineConfig) -> None:
    """The shipped config.yaml loads into a fully-typed PipelineConfig."""
    assert isinstance(config, PipelineConfig)

    # Top-level scalar attribute access works.
    assert isinstance(config.name, str) and config.name
    assert isinstance(config.version, str) and config.version
    assert isinstance(config.environment, str) and config.environment

    # Nested dataclasses are materialised (not left as raw dicts).
    assert config.delta.silver_schema == "silver"
    assert config.bronze.schema == "bronze"
    assert isinstance(config.postgres, PostgresConfig)

    # Every entity parsed into an EntityConfig dataclass.
    assert config.entities, "expected at least one configured entity"
    for name, entity in config.entities.items():
        assert isinstance(entity, EntityConfig), f"{name} is not an EntityConfig"


def test_get_enabled_entities_matches_frozen_set(config: PipelineConfig) -> None:
    """get_enabled_entities() returns exactly the frozen expected set."""
    enabled = config.get_enabled_entities()

    # No duplicate names slipped through.
    assert len(enabled) == len(set(enabled))
    # Order-independent equality against the frozen contract.
    assert set(enabled) == set(EXPECTED_ENABLED_ENTITIES)
    assert len(enabled) == len(EXPECTED_ENABLED_ENTITIES)


def test_shipped_config_ships_postgres_disabled(config: PipelineConfig) -> None:
    """The frozen config ships Postgres enrichment disabled (DuckDB engine)."""
    assert config.postgres.enabled is False
    assert config.is_postgres_enrichment_enabled() is False


def test_config_dataclasses_are_frozen(config: PipelineConfig) -> None:
    """The config dataclasses are frozen: in-place field assignment raises.

    This is the POSITIVE guard for the config-freeze work (task 3.1) -- if a
    future change drops ``frozen=True`` from these dataclasses, this test fails
    loudly rather than the freeze silently regressing. Covers both a nested
    config (``PostgresConfig``) and the top-level ``PipelineConfig``.
    """
    with pytest.raises(FrozenInstanceError):
        config.postgres.enabled = True  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        config.delta.silver_base_path = "/tmp/nope"  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        config.use_bronze_round_time = False  # type: ignore[misc]


def test_duckdb_runner_postgres_disable_toggle(config: PipelineConfig) -> None:
    """Mimic the duckdb_runner postgres.enabled=False toggle (duckdb_runner.py:324-326).

    Sets up a config where Postgres enrichment WOULD be active (enabled flag +
    a metadata enrich flag) so the toggle branch is genuinely exercised, then
    mirrors the runner's flag-flip logic and asserts the flip - which rebuilds
    only the raw ``postgres.enabled`` flag via ``dataclasses.replace`` (the
    config dataclasses are frozen; in-place mutation now raises
    ``FrozenInstanceError``) - gates enrichment off without disturbing the
    enabled-entity set.
    """
    # Set up a state where enrichment would actually run. The shipped config
    # ships enabled=False with both enrich flags False, so force both here.
    config = replace(
        config,
        postgres=replace(config.postgres, enabled=True, enrich_with_match_metadata=True),
    )
    assert config.is_postgres_enrichment_enabled() is True
    enabled_before = list(config.get_enabled_entities())

    # --- mirrors the flag-flip logic of duckdb_runner.py:324-326 (WARN print elided) ---
    if config.postgres.enabled:
        config = replace(config, postgres=replace(config.postgres, enabled=False))
    # -----------------------------------------------------------------------------------

    assert config.postgres.enabled is False
    assert config.is_postgres_enrichment_enabled() is False
    # The DuckDB-mode toggle must not change which entities run.
    assert list(config.get_enabled_entities()) == enabled_before
