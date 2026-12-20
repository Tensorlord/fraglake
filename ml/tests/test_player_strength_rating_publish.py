from __future__ import annotations

from pathlib import Path
import re
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating import (  # noqa: E402
    DEFAULT_PLAYER_STRENGTH_HISTORY_MATERIALIZED_SQL_PATH,
    PlayerStrengthPublishConfig,
    PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_RELATION,
    PLAYER_STRENGTH_HISTORY_RELATION,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
    build_player_rating_history,
    load_player_strength_config,
    publish_player_strength_history,
    prepare_published_player_strength_history,
    render_player_strength_history_materialized_sql,
    resolve_player_strength_history_relation,
    resolve_player_strength_history_refresh_relation,
    resolve_player_strength_publish_input_relation,
    resolve_player_strength_publish_schema_name,
)


def _normalized_sql(sql_text: str) -> str:
    return re.sub(r"\s+", " ", sql_text.lower())


def _history_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "rating_version": "player_strength_v1",
        "config_hash": "cfg",
        "match_id": "m1",
        "match_key": "m1",
        "match_date": "2026-01-01",
        "match_datetime": "2026-01-01T12:00:00Z",
        "event_key": "e1",
        "event_name": "event",
        "player_steam_id": "p1",
        "player_hltv_id": 1,
        "player_canonical_name": "player one",
        "player_identity_status": "matched",
        "player_name": "p1",
        "component": "combat",
        "mu": 26.0,
        "sigma": 7.5,
        "dashboard_rating": 52.0,
        "dashboard_uncertainty": 18.0,
        "conservative_rating": 34.0,
        "history_depth": 2,
        "observation_count": 40.0,
        "days_since_update": 3.0,
        "is_provisional": False,
        "last_update_match_datetime": "2026-01-01T12:00:00Z",
        "source_map_count": 1,
        "source_snapshot_row_count": 1,
    }
    base.update(overrides)
    return base


class _RecordingBackend:
    def __init__(self, *, fail_on_replace: bool = False) -> None:
        self.fail_on_replace = fail_on_replace
        self.events: list[str] = []
        self.replace_calls: list[dict[str, object]] = []
        self.executed_sql: list[str] = []

    def replace_rows(
        self,
        relation_name: str,
        rows: pd.DataFrame,
        *,
        schema_name: str,
        column_types,
        chunk_size: int,
    ) -> None:
        if self.fail_on_replace:
            raise RuntimeError("load failed")
        self.events.append("replace_rows")
        self.replace_calls.append(
            {
                "relation_name": relation_name,
                "schema_name": schema_name,
                "rows": rows.copy(),
                "column_types": dict(column_types),
                "chunk_size": chunk_size,
            }
        )

    def execute_sql(self, sql_text: str) -> None:
        self.events.append("execute_sql")
        self.executed_sql.append(sql_text)

    def describe_published_relation(self, relation_name: str) -> str:
        # describe_published_relation is now a
        # required Protocol method. This test double stands in for a generic
        # custom backend, so it mirrors TrinoSqlAlchemyPublisherBackend's own
        # identity behaviour (its clients already address relations in the
        # raw catalog.schema.table shape) -- this keeps every assertion in
        # this file (which expects the unshaped Trino relation strings)
        # unchanged.
        return relation_name


def test_prepare_published_player_strength_history_projects_canonical_relation_contract() -> None:
    publication = prepare_published_player_strength_history(pd.DataFrame([_history_row()]))

    assert publication.relation_name == PLAYER_STRENGTH_HISTORY_RELATION
    assert publication.input_relation_name == PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_RELATION
    assert publication.refresh_relation_name == "main.hltv_ml.player_strength_rating_history__refresh"
    assert publication.materialization_sql_path == DEFAULT_PLAYER_STRENGTH_HISTORY_MATERIALIZED_SQL_PATH
    assert tuple(publication.rows.columns) == PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS
    assert publication.rows.iloc[0]["component"] == "combat"
    assert publication.rows.iloc[0]["history_depth"] == 2


def test_prepare_published_player_strength_history_rejects_missing_required_columns() -> None:
    with pytest.raises(ValueError, match="missing publish columns"):
        prepare_published_player_strength_history(pd.DataFrame([{"match_id": "m1"}]))


def test_build_player_rating_history_includes_published_history_contract() -> None:
    config = load_player_strength_config()
    rows = pd.DataFrame(
        [
            {
                "rating_version": config.rating_version,
                "config_hash": config.config_hash,
                "metric_id": "kills_per_round",
                "component": "combat",
                "match_datetime": "2026-03-01T12:00:00Z",
                "match_id": "m1",
                "match_key": "m1",
                "map_partition": "m1-map1",
                "player_steam_id": "p1",
                "map_name": "mirage",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 0.8,
                "effective_n": 20.0,
            },
            {
                "rating_version": config.rating_version,
                "config_hash": config.config_hash,
                "metric_id": "damage_per_round",
                "component": "combat",
                "match_datetime": "2026-03-01T12:00:00Z",
                "match_id": "m1",
                "match_key": "m1",
                "map_partition": "m1-map1",
                "player_steam_id": "p1",
                "map_name": "mirage",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 82.0,
                "effective_n": 20.0,
            },
            {
                "rating_version": config.rating_version,
                "config_hash": config.config_hash,
                "metric_id": "survival_rate",
                "component": "combat",
                "match_datetime": "2026-03-01T12:00:00Z",
                "match_id": "m1",
                "match_key": "m1",
                "map_partition": "m1-map1",
                "player_steam_id": "p1",
                "map_name": "mirage",
                "side_context": "all",
                "is_observed": True,
                "actual_value": 0.42,
                "effective_n": 20.0,
            },
        ]
    )

    result = build_player_rating_history(rows, rating_config=config)

    assert result.published_history.relation_name == PLAYER_STRENGTH_HISTORY_RELATION
    assert result.published_history.input_relation_name == PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_RELATION
    assert tuple(result.published_history.rows.columns) == PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS
    assert set(result.published_history.rows["component"]) == {"combat", "opening", "trading", "utility", "clutch", "sniping"}


def test_materialized_history_relation_refresh_uses_publish_input_contract_only() -> None:
    normalized = _normalized_sql(
        render_player_strength_history_materialized_sql(PlayerStrengthPublishConfig())
    )

    assert "create schema if not exists main.hltv_ml" in normalized
    assert "create or replace table main.hltv_ml.player_strength_rating_history__refresh as" in normalized
    assert "from main.hltv_ml.player_strength_rating_history__publish_input" in normalized
    assert "create or replace table main.hltv_ml.player_strength_rating_history as" in normalized
    assert "from main.hltv_ml.player_strength_rating_history__refresh" in normalized
    assert "drop table if exists main.hltv_ml.player_strength_rating_history__refresh" in normalized

    for column_name in PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS:
        assert f"as {column_name.lower()}" in normalized


def test_materialized_history_sql_honors_custom_catalog_and_schema() -> None:
    config = PlayerStrengthPublishConfig(catalog="analytics", schema="sandbox_player_strength")
    normalized = _normalized_sql(render_player_strength_history_materialized_sql(config))

    assert "create schema if not exists analytics.sandbox_player_strength" in normalized
    assert "create or replace table analytics.sandbox_player_strength.player_strength_rating_history__refresh as" in normalized
    assert "from analytics.sandbox_player_strength.player_strength_rating_history__publish_input" in normalized
    assert "create or replace table analytics.sandbox_player_strength.player_strength_rating_history as" in normalized
    assert "from analytics.sandbox_player_strength.player_strength_rating_history__refresh" in normalized
    assert "drop table if exists analytics.sandbox_player_strength.player_strength_rating_history__refresh" in normalized
    assert "main.hltv_ml.player_strength_rating_history__publish_input" not in normalized


def test_publish_player_strength_history_loads_publish_input_then_executes_materialization_sql() -> None:
    backend = _RecordingBackend()

    result = publish_player_strength_history(
        pd.DataFrame([_history_row()]),
        backend=backend,
        chunk_size=250,
    )

    assert len(backend.replace_calls) == 1
    replace_call = backend.replace_calls[0]
    assert replace_call["relation_name"] == PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_RELATION
    assert replace_call["schema_name"] == "main.hltv_ml"
    assert tuple(replace_call["rows"].columns) == PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS
    assert replace_call["column_types"] == dict(PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES)
    assert replace_call["chunk_size"] == 250

    assert len(backend.executed_sql) == 1
    assert backend.events == ["replace_rows", "execute_sql"]
    assert backend.executed_sql[0] == render_player_strength_history_materialized_sql(PlayerStrengthPublishConfig())

    assert result.input_relation_name == PLAYER_STRENGTH_HISTORY_PUBLISH_INPUT_RELATION
    assert result.refresh_relation_name == "main.hltv_ml.player_strength_rating_history__refresh"
    assert result.relation_name == PLAYER_STRENGTH_HISTORY_RELATION
    assert result.row_count == 1
    assert result.materialization_sql_path == DEFAULT_PLAYER_STRENGTH_HISTORY_MATERIALIZED_SQL_PATH


def test_publish_player_strength_history_does_not_refresh_when_load_fails() -> None:
    backend = _RecordingBackend(fail_on_replace=True)

    with pytest.raises(RuntimeError, match="load failed"):
        publish_player_strength_history(pd.DataFrame([_history_row()]), backend=backend)

    assert backend.events == []
    assert backend.executed_sql == []


def test_publish_player_strength_history_honors_custom_catalog_and_schema_end_to_end() -> None:
    config = PlayerStrengthPublishConfig(catalog="analytics", schema="sandbox_player_strength", user="tester")
    backend = _RecordingBackend()

    result = publish_player_strength_history(pd.DataFrame([_history_row()]), config=config, backend=backend)

    assert result.input_relation_name == resolve_player_strength_publish_input_relation(config)
    assert result.refresh_relation_name == resolve_player_strength_history_refresh_relation(config)
    assert result.relation_name == resolve_player_strength_history_relation(config)
    assert backend.replace_calls[0]["relation_name"] == resolve_player_strength_publish_input_relation(config)
    assert backend.replace_calls[0]["schema_name"] == resolve_player_strength_publish_schema_name(config)
    assert backend.executed_sql[0] == render_player_strength_history_materialized_sql(config)
