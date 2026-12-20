from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "map_prediction_model"))

from feature_contract import load_top_level_select_output_columns  # noqa: E402
from player_strength_rating import (  # noqa: E402
    DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH,
    DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH,
    load_player_strength_config,
    render_player_strength_metric_observations_sql,
)


VALIDATION_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_metric_observations_validation.sql"


def _read_sql(path: Path = DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH) -> str:
    return path.read_text(encoding="utf-8")


def _normalized_sql(path: Path = DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH) -> str:
    return re.sub(r"\s+", " ", _read_sql(path).lower())


def test_rendered_sql_matches_default_template_and_config_hash() -> None:
    rendered = render_player_strength_metric_observations_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH
    )
    config = load_player_strength_config()
    sql_text = _read_sql()

    assert sql_text == rendered
    assert config.rating_version in sql_text
    assert config.config_hash in sql_text


def test_observation_view_exposes_required_contract_columns() -> None:
    columns = load_top_level_select_output_columns(
        DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH,
        from_marker="FROM metric_rows",
    )
    assert columns == [
        "rating_version",
        "config_hash",
        "match_id",
        "map_partition",
        "match_key",
        "match_date",
        "match_datetime",
        "map_name",
        "event_key",
        "event_name",
        "player_steam_id",
        "player_hltv_id",
        "player_canonical_name",
        "player_identity_status",
        "player_name",
        "component",
        "metric_id",
        "observation_context",
        "side_context",
        "player_team_hltv_id",
        "player_team_name",
        "opponent_team_hltv_id",
        "opponent_team_name",
        "actual_value",
        "opportunities",
        "effective_n",
        "is_observed",
        "availability_reason",
        "team_rank_asof",
        "team_points_asof",
        "team_rank_is_observed",
        "team_rank_availability_reason",
        "opponent_rank_asof",
        "opponent_points_asof",
        "opponent_rank_is_observed",
        "opponent_rank_availability_reason",
    ]


def test_observation_sql_uses_gold_sources_and_rejected_map_filter() -> None:
    normalized = _normalized_sql()

    assert "create or replace view hltv_ml.v_player_strength_metric_observations as" in normalized
    assert "from main.logs.gold_rejected_maps as rm" in normalized
    for required_source in [
        "main.gold.gold_match_player_summary",
        "main.gold.gold_player_round_stats",
        "main.gold.gold_team_round_stats",
        "main.gold.gold_trades",
        "main.gold.gold_utility_impact",
        "main.gold.gold_clutch_events",
        "main.gold.gold_weapon_usage",
    ]:
        assert required_source in normalized
    assert "main.silver" not in normalized
    assert "player_states" not in normalized


def test_observation_sql_covers_enabled_metrics_and_skips_disabled_duel_metric() -> None:
    config = load_player_strength_config()
    normalized = _normalized_sql()

    for metric_id in config.enabled_metric_ids():
        assert f"'{metric_id}' as metric_id" in normalized
    assert "'sniper_duel_win_rate' as metric_id" not in normalized
    assert "'combat' as component" in normalized
    assert "'opening' as component" in normalized
    assert "'trading' as component" in normalized
    assert "'utility' as component" in normalized
    assert "'clutch' as component" in normalized


def test_observation_sql_has_explicit_availability_semantics() -> None:
    normalized = _normalized_sql()

    assert "'all' as side_context" in normalized
    assert "missing_utility_event_state" in normalized
    assert "no_opening_duel_opportunities" in normalized
    assert "no_trade_kill_opportunities" in normalized
    assert "no_trade_death_opportunities" in normalized
    assert "no_clutch_opportunities" in normalized
    assert "case when base.utility_source_rows = 0 then 'missing_utility_event_state'" in normalized
    assert "else cast(null as double) end as actual_value" in normalized


def test_validation_sql_checks_grain_identity_rejected_maps_and_unavailable_behavior() -> None:
    sql_text = VALIDATION_SQL_PATH.read_text(encoding="utf-8").lower()

    for expected in [
        "duplicate_grain",
        "missing_identity_context",
        "rejected_map_leakage",
        "unavailable_semantics",
        "utility_missing_state_semantics",
        "observed_value_contract",
        "from hltv_ml.v_player_strength_metric_observations",
        "inner join main.logs.gold_rejected_maps as rm",
    ]:
        assert expected in sql_text
