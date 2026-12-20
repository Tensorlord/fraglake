from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_top_level_select_output_columns  # noqa: E402


SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_kills_gold_base.sql"
PROFILE_SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_kills_gold_base_profile.sql"
SNIPER_VALIDATION_SQL_PATH = (
    ROOT_DIR / "player_performance_features" / "player_second_half_kills_gold_base_sniper_validation.sql"
)


def _read_sql(path: Path = SQL_PATH) -> str:
    return path.read_text(encoding="utf-8")


def _normalized_sql(path: Path = SQL_PATH) -> str:
    return re.sub(r"\s+", " ", _read_sql(path).lower())


def test_gold_base_view_exposes_required_halftime_contract_columns() -> None:
    columns = load_top_level_select_output_columns(SQL_PATH, from_marker="FROM eligible_rows")
    column_set = set(columns)

    required = {
        "match_id",
        "map_partition",
        "player_steam_id",
        "prediction_cutoff_round",
        "raw_map_name",
        "map_name",
        "halftime_ct_score",
        "halftime_t_score",
        "first_half_side",
        "second_half_side",
        "first_half_player_rounds",
        "future_round_count",
        "player_future_round_count",
        "future_kills_r13_plus",
        "first_half_kills",
        "first_half_assists",
        "first_half_deaths",
        "first_half_damage_dealt",
        "first_half_kast_rate",
        "first_half_opening_kills",
        "first_half_opening_deaths",
        "first_half_survival_rate",
        "first_half_trade_deaths",
        "first_half_economy_source_rounds",
        "first_half_start_money_observed_rounds",
        "first_half_start_money_null_rounds",
        "first_half_start_equipment_value_observed_rounds",
        "first_half_start_equipment_value_null_rounds",
        "first_half_start_money_available_rate",
        "first_half_start_equipment_value_available_rate",
        "first_half_money_equipment_complete",
        "first_half_avg_start_money",
        "first_half_avg_start_equipment_value",
        "first_half_shots_fired",
        "first_half_headshot_kills",
        "first_half_headshot_kill_rate",
        "first_half_rifle_shots",
        "first_half_sniper_shots",
        "first_half_grenades_thrown",
        "first_half_total_utility_actions",
    }

    missing = sorted(required - column_set)
    assert not missing, f"Gold halftime base is missing required columns: {missing}"
    assert columns[:3] == ["match_id", "map_partition", "player_steam_id"]


def test_gold_base_documents_cutoff_and_leakage_boundary() -> None:
    sql_text = _read_sql().lower()

    assert "prediction cutoff" in sql_text
    assert "leakage boundary" in sql_text
    assert "rounds 1-12" in sql_text
    assert "future_kills_r13_plus" in sql_text


def test_gold_base_uses_only_gold_sources_and_no_player_states() -> None:
    sql_text = _read_sql().lower()

    assert "main.gold.gold_player_round_stats" in sql_text
    assert "main.gold.gold_team_round_stats" in sql_text
    assert "main.gold.gold_weapon_usage" in sql_text
    assert "main.gold.gold_utility_impact" in sql_text
    assert "main.silver" not in sql_text
    assert "player_states" not in sql_text
    assert "tr.start_money" not in sql_text
    assert "tr.start_equipment_value" not in sql_text


def test_gold_base_preserves_nullable_economy_values_and_reports_coverage() -> None:
    normalized = _normalized_sql()

    assert "avg(cast(pr.start_money as double)) as first_half_avg_start_money" in normalized
    assert (
        "avg(cast(pr.start_equipment_value as double)) "
        "as first_half_avg_start_equipment_value"
    ) in normalized
    assert "coalesce(ec.first_half_avg_start_money, 0.0)" not in normalized
    assert "coalesce(ec.first_half_avg_start_equipment_value, 0.0)" not in normalized
    for expected in [
        "first_half_start_money_observed_rounds",
        "first_half_start_money_null_rounds",
        "first_half_start_equipment_value_observed_rounds",
        "first_half_start_equipment_value_null_rounds",
        "first_half_start_money_available_rate",
        "first_half_start_equipment_value_available_rate",
        "first_half_money_equipment_complete",
    ]:
        assert expected in normalized


def test_gold_base_enforces_eligibility_and_active_map_normalization() -> None:
    sql_text = _read_sql()
    normalized = re.sub(r"\s+", " ", sql_text.lower())

    assert "pf.first_half_player_rounds = 12" in normalized
    assert "fmr.future_round_count > 0" in normalized
    assert "fl.player_future_round_count > 0" in normalized
    assert "hs.halftime_ct_score + hs.halftime_t_score = 12" in normalized
    assert "pf.map_name <> 'train'" in normalized
    assert "in ('dust', 'dust2') then 'dust2'" in normalized
    assert "map_name as raw_map_name" in normalized


def test_gold_base_derives_modal_first_half_side_and_second_half_side() -> None:
    normalized = _normalized_sql()

    assert "count(*) as side_round_count" in normalized
    assert "row_number() over ( partition by match_id, map_partition, player_steam_id order by side_round_count desc" in normalized
    assert "when first_half_side = 'ct' then 't'" in normalized
    assert "when first_half_side = 't' then 'ct'" in normalized


def test_gold_base_classifies_canonical_sniper_weapons_and_class_fallback() -> None:
    normalized = _normalized_sql()

    assert "first_half_weapon_usage_source as" in normalized
    assert "lower(trim(weapon)) as normalized_weapon_name" in normalized
    assert "lower(trim(weapon_class_name)) as normalized_weapon_class_name" in normalized
    for weapon_name in ("awp", "ssg 08", "scar-20", "g3sg1"):
        assert f"'{weapon_name}'" in normalized
    assert "or lower(trim(weapon_class_name)) = 'sniper rifle'" in normalized
    assert "end as is_sniper_weapon" in normalized
    assert (
        "sum(case when is_sniper_weapon = 1 then shots_fired else 0 end) "
        "as first_half_sniper_shots"
    ) in normalized


def test_gold_base_excludes_sniper_weapons_from_rifle_shots() -> None:
    normalized = _normalized_sql()

    assert (
        "sum(case when normalized_weapon_class_name = 'rifle' and is_sniper_weapon = 0 "
        "then shots_fired else 0 end) as first_half_rifle_shots"
    ) in normalized


def test_only_label_cte_reads_rounds_13_plus() -> None:
    sql_text = _read_sql()
    clean_without_comments = re.sub(r"--.*?$", "", sql_text, flags=re.MULTILINE).lower()
    occurrences = [match.start() for match in re.finditer(r"round_num\s*>=\s*13", clean_without_comments)]

    assert len(occurrences) == 2
    future_cte_start = clean_without_comments.index("future_player_rounds as")
    future_cte_end = clean_without_comments.index("halftime_scores as")
    assert all(future_cte_start < occurrence < future_cte_end for occurrence in occurrences)


def test_gold_base_splits_map_and_player_future_round_semantics() -> None:
    normalized = _normalized_sql()

    assert "future_map_rounds as" in normalized
    assert "count(distinct round_num) as player_future_round_count" in normalized
    assert "count(distinct round_num) as future_round_count" in normalized
    assert "inner join future_map_rounds fmr" in normalized
    assert "fmr.future_round_count" in normalized
    assert "fl.player_future_round_count" in normalized


def test_profile_query_is_bounded_and_checks_current_contract_shape() -> None:
    sql_text = PROFILE_SQL_PATH.read_text(encoding="utf-8").lower()

    assert "count(*) as eligible_row_count" in sql_text
    assert "count(*) >= 35000 as meets_minimum_eligible_rows" in sql_text
    assert "distinct_grain_count" in sql_text
    assert "train_rows" in sql_text
    assert "dust_not_normalized_rows" in sql_text
    assert "where match_datetime >= timestamp '2022-01-01'" in sql_text


def test_sniper_validation_compares_source_weapon_shots_to_gold_base_feature() -> None:
    normalized = _normalized_sql(SNIPER_VALIDATION_SQL_PATH)

    assert "from main.gold.gold_weapon_usage" in normalized
    assert "from hltv_ml.v_player_second_half_kills_gold_base gb" in normalized
    for weapon_name in ("awp", "ssg 08", "scar-20", "g3sg1"):
        assert f"'{weapon_name}'" in normalized
    assert "or lower(trim(weapon_class_name)) = 'sniper rifle'" in normalized
    assert "source_first_half_sniper_shots" in normalized
    assert "first_half_sniper_shots <= 0" in normalized
    assert "sniper_rows_with_zero_feature" in normalized
    assert "likely_rifle_absorbed_sniper_rows" in normalized
