from __future__ import annotations

from pathlib import Path
import re
import sys

import pytest


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


SQL_DIR = ROOT_DIR / "player_performance_features"
PLAYER_PERFORMANCE_SQL_FILES = tuple(sorted(SQL_DIR.glob("player_second_half_kills*.sql")))
GOLD_BASE_SQL = SQL_DIR / "player_second_half_kills_gold_base.sql"
CONTACT_FEATURES_SQL = SQL_DIR / "player_second_half_kills_contact_features.sql"
CONTACT_HISTORY_ROLLUPS_SQL = SQL_DIR / "player_second_half_kills_contact_history_rollups.sql"
TRAINING_DATASET_SQL = SQL_DIR / "player_second_half_kills_training_dataset.sql"
TRAINING_DATASET_PROFILE_SQL = SQL_DIR / "player_second_half_kills_training_dataset_profile.sql"
MATERIALIZED_SQL = SQL_DIR / "player_second_half_kills_training_dataset_materialized.sql"
MATERIALIZED_VALIDATION_SQL = SQL_DIR / "player_second_half_kills_training_dataset_materialized_validation.sql"
MATERIALIZED_VALIDATION_STAGE_SQLS = tuple(
    sorted(SQL_DIR.glob("player_second_half_kills_training_dataset_materialized_validation_*.sql"))
)
RUNBOOK = ROOT_DIR / "docs" / "runbooks" / "player_second_half_kills_acceptance_demo.md"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _strip_sql_comments(sql_text: str) -> str:
    return re.sub(r"--.*?$", "", sql_text, flags=re.MULTILINE)


def _normalized(path: Path) -> str:
    return re.sub(r"\s+", " ", _strip_sql_comments(_read(path)).lower())


def _assert_no_player_states(paths: tuple[Path, ...]) -> None:
    offenders = []
    for path in paths:
        if "player_states" not in _read(path).lower():
            continue
        try:
            offenders.append(str(path.relative_to(ROOT_DIR)))
        except ValueError:
            offenders.append(str(path))
    assert not offenders, f"player_second_half_kills SQL must not reference player_states: {offenders}"


def test_all_player_performance_sql_files_have_no_player_states_dependency() -> None:
    assert PLAYER_PERFORMANCE_SQL_FILES
    _assert_no_player_states(PLAYER_PERFORMANCE_SQL_FILES)


def test_player_states_probe_fails_the_sql_guard(tmp_path: Path) -> None:
    fake_sql = tmp_path / "player_second_half_kills_bad_probe.sql"
    fake_sql.write_text("SELECT * FROM main.silver.player_states", encoding="utf-8")

    with pytest.raises(AssertionError, match="player_states"):
        _assert_no_player_states((fake_sql,))


def test_label_is_round_13_plus_and_first_half_features_are_cutoff_bounded() -> None:
    gold_sql = _normalized(GOLD_BASE_SQL)

    assert "future_player_rounds as" in gold_sql
    assert "future_map_rounds as" in gold_sql
    assert "where round_num >= 13" in gold_sql
    assert gold_sql.count("round_num >= 13") == 2

    bounded_feature_patterns = [
        "first_half_player_rounds as",
        "first_half_economy as",
        "first_half_weapon_usage_source as",
        "first_half_weapon_usage as",
        "first_half_utility as",
    ]
    for cte_name in bounded_feature_patterns:
        cte_start = gold_sql.index(cte_name)
        cte_end_match = re.search(r" [a-z_]+ as \(", gold_sql[cte_start + len(cte_name) :])
        cte_end = cte_start + len(cte_name) + cte_end_match.start() if cte_end_match else len(gold_sql)
        cte_sql = gold_sql[cte_start:cte_end]
        assert "round_num >= 13" not in cte_sql
        assert "round_num > 12" not in cte_sql
        assert (
            ("between 1 and 12" in cte_sql)
            or ("from first_half_player_rounds" in cte_sql)
            or ("from first_half_weapon_usage_source" in cte_sql)
        )


def test_contact_features_use_prior_history_not_current_or_future_round_features() -> None:
    rollups_sql = _read(CONTACT_HISTORY_ROLLUPS_SQL)
    normalized = _normalized(CONTACT_FEATURES_SQL)
    rollups_normalized = _normalized(CONTACT_HISTORY_ROLLUPS_SQL)

    assert "from hltv_ml.player_second_half_kills_contact_history_rollups chr" in normalized
    assert "main.silver.kill_events" not in normalized
    assert "main.silver.damage_events" not in normalized
    assert "where prs.round_num between 1 and 12" in normalized
    assert "where prs.round_num between 1 and 12" in rollups_normalized
    assert "round_num >= 13" not in normalized
    assert "round_num > 12" not in normalized
    assert "round_num >= 13" not in rollups_normalized
    assert "round_num > 12" not in rollups_normalized

    cte_name = "current_historical_contacts"
    cte_start = rollups_sql.index(f"{cte_name} AS (")
    next_cte_match = re.search(r"\n[a-z_]+ AS \(", rollups_sql[cte_start + len(cte_name) :])
    if next_cte_match:
        cte_end = cte_start + len(cte_name) + next_cte_match.start()
    else:
        cte_end = rollups_sql.index("\nSELECT", cte_start)
    cte_sql = rollups_sql[cte_start:cte_end]

    assert "hist.match_datetime < c.match_datetime" in cte_sql
    assert "hist.match_datetime <= c.match_datetime" not in cte_sql
    assert "hist.match_id <> c.match_id" in cte_sql


def test_contact_features_eliminate_repeated_current_history_joins() -> None:
    rollups_sql = _read(CONTACT_HISTORY_ROLLUPS_SQL)
    normalized = _normalized(CONTACT_FEATURES_SQL)
    rollups_normalized = _normalized(CONTACT_HISTORY_ROLLUPS_SQL)

    assert "from hltv_ml.player_second_half_kills_contact_history_rollups chr" in normalized
    assert "current_historical_contacts as" not in normalized
    assert "main.gold.gold_team_round_stats" not in normalized
    assert "main.silver.kill_events" not in normalized
    assert "main.silver.damage_events" not in normalized

    assert "current_historical_contacts as" in rollups_normalized
    assert "combined_place_distribution as" in normalized
    assert "combined_site_distribution as" in normalized
    assert rollups_sql.count("FROM current_context c\n  INNER JOIN historical_contacts hist") == 1
    assert "group by grouping sets" in rollups_normalized

    removed_ctes = [
        "player_place_distribution as",
        "opponent_t_place_distribution as",
        "player_contact_match_depth as",
        "opponent_t_contact_match_depth as",
        "player_site_distribution as",
        "opponent_t_site_distribution as",
    ]
    for cte_name in removed_ctes:
        assert cte_name not in normalized


def test_training_dataset_profile_covers_row_quality_gates() -> None:
    profile_sql = _normalized(TRAINING_DATASET_PROFILE_SQL)
    dataset_sql = _normalized(TRAINING_DATASET_SQL)

    required_profile_gates = [
        "eligible_row_count",
        "duplicate_final_grain_count",
        "inactive_or_train_rows",
        "required_column_null_rate",
        "economy_readiness",
        "final_dataset_null_rate",
        "source_round_null_rate",
        "complete_row_rate",
        "future_kills_r13_plus",
        "halftime_ct_score",
        "halftime_t_score",
        "first_half_player_rounds",
        "contact_overlap_fallback_used",
    ]
    for gate in required_profile_gates:
        assert gate in profile_sql

    assert "halftime_ct_score + halftime_t_score = 12" in dataset_sql
    assert "active_v1_map_pool_member = 1" in dataset_sql
    assert "first_half_player_rounds = 12" in dataset_sql
    assert "future_round_count > 0" in dataset_sql
    assert "player_future_round_count > 0" in dataset_sql
    assert "map_name = 'train'" in profile_sql


def test_materialized_relation_refresh_and_validation_cover_acceptance_gates() -> None:
    refresh_sql = _normalized(MATERIALIZED_SQL)
    validation_manifest_sql = _normalized(MATERIALIZED_VALIDATION_SQL)
    validation_sql = " ".join(_normalized(path) for path in MATERIALIZED_VALIDATION_STAGE_SQLS)

    assert "create or replace table hltv_ml.player_second_half_kills_training_dataset_materialized__refresh as" in refresh_sql
    assert "from hltv_ml.v_player_second_half_kills_training_dataset" in refresh_sql
    assert "create or replace table hltv_ml.player_second_half_kills_training_dataset_materialized as" in refresh_sql
    assert "from hltv_ml.player_second_half_kills_training_dataset_materialized__refresh" in refresh_sql
    assert "rename to hltv_ml.player_second_half_kills_training_dataset_materialized" not in refresh_sql

    assert len(MATERIALIZED_VALIDATION_STAGE_SQLS) == 7
    assert "from hltv_ml.v_player_second_half_kills_training_dataset" not in validation_manifest_sql
    assert "from hltv_ml.player_second_half_kills_training_dataset_materialized" not in validation_manifest_sql
    assert "source_relation as" not in validation_manifest_sql
    for stage_path in MATERIALIZED_VALIDATION_STAGE_SQLS:
        assert stage_path.name in validation_manifest_sql

    required_validation_gates = [
        "public_column_count",
        "public_column_order_mismatch_count",
        "missing_required_column_count",
        "eligible_row_count",
        "duplicate_final_grain_count",
        "unstable_map_future_round_count",
        "required_column_null_count",
        "train_rows",
        "inactive_map_rows",
        "non_cutoff_round_rows",
        "incomplete_first_half_rows",
        "no_future_round_rows",
        "no_player_future_round_rows",
        "non_halftime_score_rows",
        "wrong_target_rows",
        "label_null_rows",
        "future_kills_r13_plus_rows",
        "player_future_round_count",
        "economy_readiness",
        "source_round_null_count",
        "final_dataset_null_row_count",
        "complete_row_count",
        "rows_by_map",
        "sample_match_future_kills_total",
    ]
    for gate in required_validation_gates:
        assert gate in validation_sql


def test_acceptance_runbook_uses_the_duckdb_loader_without_trino() -> None:
    runbook_text = RUNBOOK.read_text(encoding="utf-8").lower()

    assert "load_player_second_half_kills_training_data.py" in runbook_text
    assert "ovh_s3_*" in runbook_text
    for retired in ["trino --server", "--trino-", "localhost:8088"]:
        assert retired not in runbook_text
