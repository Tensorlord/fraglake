from __future__ import annotations

from pathlib import Path
import re
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating import (  # noqa: E402
    DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH,
    DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH,
    PlayerStrengthPublishConfig,
    load_player_strength_config,
    render_player_strength_rating_views_sql,
    resolve_default_player_strength_history_table,
)


VALIDATION_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_views_validation.sql"


def _read_sql(path: Path = DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH) -> str:
    return path.read_text(encoding="utf-8")


def _normalized_sql(path: Path = DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH) -> str:
    return re.sub(r"\s+", " ", _read_sql(path).lower())


def _view_sql(view_name: str) -> str:
    pattern = re.compile(
        rf"create\s+or\s+replace\s+view\s+{re.escape(view_name.lower())}\s+as\s+(?P<body>.*?);",
        flags=re.IGNORECASE | re.DOTALL,
    )
    match = pattern.search(_read_sql().lower())
    if not match:
        raise ValueError(f"Could not find view {view_name}.")
    return match.group("body")


def _split_select_items(select_block: str) -> list[str]:
    items: list[str] = []
    current: list[str] = []
    depth = 0
    in_single = False
    in_double = False
    i = 0
    while i < len(select_block):
        ch = select_block[i]
        nxt = select_block[i + 1] if i + 1 < len(select_block) else ""

        if ch == "'" and not in_double:
            current.append(ch)
            if in_single and nxt == "'":
                current.append(nxt)
                i += 2
                continue
            in_single = not in_single
            i += 1
            continue

        if ch == '"' and not in_single:
            in_double = not in_double
            current.append(ch)
            i += 1
            continue

        if not in_single and not in_double:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth = max(0, depth - 1)
            elif ch == "," and depth == 0:
                item = "".join(current).strip()
                if item:
                    items.append(item)
                current = []
                i += 1
                continue

        current.append(ch)
        i += 1

    tail = "".join(current).strip()
    if tail:
        items.append(tail)
    return items


def _extract_select_output_name(select_item: str) -> str:
    as_match = re.search(r"(?i)\bas\s+([a-z_][a-z0-9_]*)\s*$", select_item)
    if as_match:
        return as_match.group(1)
    tail_match = re.search(r"([a-z_][a-z0-9_]*)\s*$", select_item.strip())
    if not tail_match:
        raise ValueError(f"Could not infer output column name from '{select_item}'.")
    return tail_match.group(1)


def _view_output_columns(view_name: str, from_marker: str) -> list[str]:
    sql_text = _view_sql(view_name)
    lower = sql_text.lower()
    marker_idx = lower.find(from_marker.lower())
    if marker_idx < 0:
        raise ValueError(f"Could not find marker '{from_marker}' in {view_name}.")
    select_idx = lower.rfind("select", 0, marker_idx)
    if select_idx < 0:
        raise ValueError(f"Could not find SELECT before '{from_marker}' in {view_name}.")
    select_block = sql_text[select_idx + len("select") : marker_idx]
    return [_extract_select_output_name(item) for item in _split_select_items(select_block)]


def _latest_snapshots(history: pd.DataFrame) -> pd.DataFrame:
    overall = (
        history[history["component"] == "overall"]
        .drop_duplicates(["player_steam_id", "match_id", "match_key", "match_datetime"])
        .sort_values(
            ["player_steam_id", "match_datetime", "match_key", "match_id"],
            ascending=[True, False, False, False],
            kind="stable",
        )
    )
    return overall.drop_duplicates(["player_steam_id"], keep="first").reset_index(drop=True)


def _latest_prior_snapshots(history: pd.DataFrame, current_rows: pd.DataFrame) -> pd.DataFrame:
    overall = history[history["component"] == "overall"].drop_duplicates(
        ["player_steam_id", "match_id", "match_key", "match_datetime"]
    )
    matches: list[dict[str, object]] = []
    for current in current_rows.to_dict("records"):
        eligible = overall[
            (overall["player_steam_id"] == current["player_steam_id"])
            & (overall["match_datetime"] < current["match_datetime"])
            & (overall["match_id"] != current["match_id"])
        ].sort_values(["match_datetime", "match_key", "match_id"], ascending=[False, False, False], kind="stable")
        selected = eligible.iloc[0] if not eligible.empty else None
        matches.append(
            {
                "match_id": current["match_id"],
                "map_partition": current["map_partition"],
                "player_steam_id": current["player_steam_id"],
                "prior_match_id": None if selected is None else selected["match_id"],
            }
        )
    return pd.DataFrame(matches)


def test_rendered_views_sql_matches_default_template_and_config_hash() -> None:
    rendered = render_player_strength_rating_views_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH
    )
    config = load_player_strength_config()
    sql_text = _read_sql()

    assert sql_text == rendered
    assert config.rating_version in sql_text
    assert config.config_hash in sql_text


def test_rendered_views_sql_no_arg_path_ignores_publish_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_CATALOG", "analytics")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_SCHEMA", "sandbox_player_strength")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_HOST", "remote-host")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_PORT", "18088")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_USER", "worker")

    rendered = render_player_strength_rating_views_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH
    )

    assert resolve_default_player_strength_history_table() == "main.hltv_ml.player_strength_rating_history"
    assert rendered == _read_sql()
    assert "from main.hltv_ml.player_strength_rating_history" in rendered.lower()
    assert "from analytics.sandbox_player_strength.player_strength_rating_history" not in rendered.lower()


def test_rendered_views_sql_honors_custom_publish_catalog_and_schema() -> None:
    publish_config = PlayerStrengthPublishConfig(catalog="analytics", schema="sandbox_player_strength")

    rendered = render_player_strength_rating_views_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH,
        publish_config=publish_config,
    )

    assert resolve_default_player_strength_history_table(publish_config) == (
        "analytics.sandbox_player_strength.player_strength_rating_history"
    )
    assert "from analytics.sandbox_player_strength.player_strength_rating_history" in rendered.lower()
    assert "from main.hltv_ml.player_strength_rating_history" not in rendered.lower()


def test_history_view_exposes_required_contract_columns() -> None:
    assert _view_output_columns(
        "hltv_ml.v_player_strength_ratings_history",
        "from history_rows",
    ) == [
        "rating_version",
        "config_hash",
        "match_id",
        "match_key",
        "match_date",
        "match_datetime",
        "event_key",
        "event_name",
        "player_steam_id",
        "player_hltv_id",
        "player_canonical_name",
        "player_identity_status",
        "player_name",
        "component",
        "mu",
        "sigma",
        "dashboard_rating",
        "dashboard_uncertainty",
        "conservative_rating",
        "history_depth",
        "observation_count",
        "days_since_update",
        "is_provisional",
        "last_update_match_datetime",
        "source_map_count",
        "source_snapshot_row_count",
    ]


def test_current_view_exposes_required_contract_columns() -> None:
    assert _view_output_columns(
        "hltv_ml.v_player_strength_ratings_current",
        "from latest_rows",
    ) == [
        "rating_version",
        "config_hash",
        "player_steam_id",
        "player_hltv_id",
        "player_canonical_name",
        "player_identity_status",
        "player_name",
        "latest_match_id",
        "latest_match_key",
        "latest_match_date",
        "latest_match_datetime",
        "latest_event_key",
        "latest_event_name",
        "overall_rating",
        "overall_uncertainty",
        "overall_conservative_rating",
        "overall_history_depth",
        "overall_is_provisional",
        "combat_rating",
        "combat_uncertainty",
        "combat_conservative_rating",
        "combat_history_depth",
        "combat_is_provisional",
        "opening_rating",
        "opening_uncertainty",
        "opening_conservative_rating",
        "opening_history_depth",
        "opening_is_provisional",
        "trading_rating",
        "trading_uncertainty",
        "trading_conservative_rating",
        "trading_history_depth",
        "trading_is_provisional",
        "utility_rating",
        "utility_uncertainty",
        "utility_conservative_rating",
        "utility_history_depth",
        "utility_is_provisional",
        "clutch_rating",
        "clutch_uncertainty",
        "clutch_conservative_rating",
        "clutch_history_depth",
        "clutch_is_provisional",
        "sniping_rating",
        "sniping_uncertainty",
        "sniping_conservative_rating",
        "sniping_history_depth",
        "sniping_is_provisional",
    ]


def test_ml_asof_view_exposes_required_contract_columns() -> None:
    assert _view_output_columns(
        "hltv_ml.v_player_strength_ratings_ml_asof",
        "from current_with_prior as prior",
    ) == [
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
        "player_team_hltv_id",
        "player_team_name",
        "opponent_team_hltv_id",
        "opponent_team_name",
        "prior_rating_match_id",
        "prior_rating_match_key",
        "prior_rating_match_date",
        "prior_rating_match_datetime",
        "overall_prior_mu",
        "overall_prior_sigma",
        "overall_history_depth",
        "overall_days_since_update",
        "overall_rating_missing",
        "overall_is_provisional",
        "combat_prior_mu",
        "combat_prior_sigma",
        "combat_history_depth",
        "combat_days_since_update",
        "combat_rating_missing",
        "combat_is_provisional",
        "opening_prior_mu",
        "opening_prior_sigma",
        "opening_history_depth",
        "opening_days_since_update",
        "opening_rating_missing",
        "opening_is_provisional",
        "trading_prior_mu",
        "trading_prior_sigma",
        "trading_history_depth",
        "trading_days_since_update",
        "trading_rating_missing",
        "trading_is_provisional",
        "utility_prior_mu",
        "utility_prior_sigma",
        "utility_history_depth",
        "utility_days_since_update",
        "utility_rating_missing",
        "utility_is_provisional",
        "clutch_prior_mu",
        "clutch_prior_sigma",
        "clutch_history_depth",
        "clutch_days_since_update",
        "clutch_rating_missing",
        "clutch_is_provisional",
        "sniping_prior_mu",
        "sniping_prior_sigma",
        "sniping_history_depth",
        "sniping_days_since_update",
        "sniping_rating_missing",
        "sniping_is_provisional",
    ]


def test_views_sql_uses_expected_sources_latest_snapshot_logic_and_strict_prior_match_join() -> None:
    normalized = _normalized_sql()

    assert "create schema if not exists hltv_ml;" in normalized
    assert "create or replace view hltv_ml.v_player_strength_ratings_history as" in normalized
    assert "from main.hltv_ml.player_strength_rating_history" in normalized
    assert "create or replace view hltv_ml.v_player_strength_ratings_current as" in normalized
    assert "where component = 'overall'" in normalized
    assert "row_number() over ( partition by player_steam_id order by match_datetime desc" in normalized
    assert "create or replace view hltv_ml.v_player_strength_ratings_ml_asof as" in normalized
    assert "from main.logs.gold_rejected_maps as rm" in normalized
    assert "from main.gold.gold_match_player_summary as mps" in normalized
    assert "prior_snapshots.match_datetime < current_rows.match_datetime" in normalized
    assert "prior_snapshots.match_id <> current_rows.match_id" in normalized
    assert "coalesce(max(case when prior.component = 'overall' then prior.mu end), 25.000000000000)" in normalized
    assert "as overall_rating_missing" in normalized
    assert "as combat_prior_mu" in normalized
    assert "player_states" not in normalized


def test_validation_sql_checks_current_uniqueness_history_grain_and_ml_leakage_guards() -> None:
    sql_text = VALIDATION_SQL_PATH.read_text(encoding="utf-8").lower()

    for expected in [
        "current_duplicate_players",
        "current_missing_overall_contract",
        "history_duplicate_grain",
        "history_missing_overall_row",
        "ml_duplicate_grain",
        "ml_same_match_leakage",
        "ml_non_prior_timestamp_leakage",
        "ml_initial_state_defaults",
        "from hltv_ml.v_player_strength_ratings_current",
        "from hltv_ml.v_player_strength_ratings_history",
        "from hltv_ml.v_player_strength_ratings_ml_asof",
    ]:
        assert expected in sql_text


def test_latest_snapshot_probe_returns_one_current_row_per_player() -> None:
    history = pd.DataFrame(
        [
            {"player_steam_id": "p1", "match_id": "m1", "match_key": "m1", "match_datetime": "2026-01-01T12:00:00Z", "component": "overall"},
            {"player_steam_id": "p1", "match_id": "m1", "match_key": "m1", "match_datetime": "2026-01-01T12:00:00Z", "component": "combat"},
            {"player_steam_id": "p1", "match_id": "m2", "match_key": "m2", "match_datetime": "2026-01-03T12:00:00Z", "component": "overall"},
            {"player_steam_id": "p1", "match_id": "m2", "match_key": "m2", "match_datetime": "2026-01-03T12:00:00Z", "component": "combat"},
            {"player_steam_id": "p2", "match_id": "m3", "match_key": "m3", "match_datetime": "2026-01-02T12:00:00Z", "component": "overall"},
            {"player_steam_id": "p2", "match_id": "m3", "match_key": "m3", "match_datetime": "2026-01-02T12:00:00Z", "component": "combat"},
        ]
    )
    history["match_datetime"] = pd.to_datetime(history["match_datetime"], utc=True)

    latest = _latest_snapshots(history)

    assert latest["player_steam_id"].tolist() == ["p1", "p2"]
    assert latest["match_id"].tolist() == ["m2", "m3"]
    assert latest["player_steam_id"].nunique() == len(latest)


def test_strict_prior_snapshot_probe_excludes_same_match_for_all_maps_in_a_series() -> None:
    history = pd.DataFrame(
        [
            {"player_steam_id": "p1", "match_id": "m1", "match_key": "m1", "match_datetime": "2026-02-01T12:00:00Z", "component": "overall"},
            {"player_steam_id": "p1", "match_id": "m2", "match_key": "m2", "match_datetime": "2026-02-05T12:00:00Z", "component": "overall"},
        ]
    )
    current_rows = pd.DataFrame(
        [
            {"player_steam_id": "p1", "match_id": "m2", "map_partition": "m2-map1", "match_datetime": "2026-02-05T12:00:00Z"},
            {"player_steam_id": "p1", "match_id": "m2", "map_partition": "m2-map2", "match_datetime": "2026-02-05T12:00:00Z"},
            {"player_steam_id": "p1", "match_id": "m2", "map_partition": "m2-map3", "match_datetime": "2026-02-05T12:00:00Z"},
            {"player_steam_id": "p1", "match_id": "m3", "map_partition": "m3-map1", "match_datetime": "2026-02-10T12:00:00Z"},
        ]
    )
    history["match_datetime"] = pd.to_datetime(history["match_datetime"], utc=True)
    current_rows["match_datetime"] = pd.to_datetime(current_rows["match_datetime"], utc=True)

    latest_prior = _latest_prior_snapshots(history, current_rows)

    assert latest_prior.loc[latest_prior["map_partition"] == "m2-map1", "prior_match_id"].item() == "m1"
    assert latest_prior.loc[latest_prior["map_partition"] == "m2-map2", "prior_match_id"].item() == "m1"
    assert latest_prior.loc[latest_prior["map_partition"] == "m2-map3", "prior_match_id"].item() == "m1"
    assert latest_prior.loc[latest_prior["map_partition"] == "m3-map1", "prior_match_id"].item() == "m2"
