from __future__ import annotations

import sys
from pathlib import Path

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
# Allow importing from gold_pipeline (same repo root)
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

EXPECTED_SILVER_SOURCES = [
    "match_metadata",
    "round_events",
    "freeze_events",
    "kill_events",
    "damage_events",
    "flash_events",
    "economy_events",
    "team_states",
    "player_states",
    "event_index",
    "player_event_states",
    "team_event_states",
    "event_state_availability",
    "grenade_events",
    "weapon_fire_events",
    "bomb_pickup_drop_events",
    "bomb_plant_events",
    "bomb_defuses",
    # SSOT quarantine artifact — computed once at silver write time
    "dq_rejected_maps",
]

# A perf hardening change (commit d410b24) removed column-level not_null source
# tests from every silver source table except dq_rejected_maps (full-history delta_scan
# cost — see test_dbt_silver_sources_have_lightweight_key_tests). dq_rejected_maps is the
# only entry left here; its key columns are still asserted against schema.yml.
EXPECTED_SILVER_SOURCE_KEY_COLUMNS = {
    # SSOT quarantine artifact — grain: (match_id, map_partition, match_date, rejection_reason)
    "dq_rejected_maps": ["match_id", "map_partition", "match_date", "rejection_reason"],
}

EVENT_STATE_STAGING_MODELS = {
    "stg_silver_event_index.sql": "event_index",
    "stg_silver_player_event_states.sql": "player_event_states",
    "stg_silver_team_event_states.sql": "team_event_states",
    "stg_silver_event_state_availability.sql": "event_state_availability",
}


def test_dbt_silver_sources_match_enabled_gold_source_set() -> None:
    source_yml = REPO_ROOT / "models" / "sources" / "silver.yml"
    parsed = yaml.safe_load(source_yml.read_text(encoding="utf-8"))

    [silver_source] = parsed["sources"]
    assert silver_source["name"] == "silver"
    # DuckDB migration: "database" is intentionally omitted.
    # DuckDB's in-memory catalog is "memory" (not "main"); Trino resolves via the
    # connection's default catalog. Pinning "main" here would be wrong for the
    # DuckDB engine now in use. See models/sources/silver.yml header comment.
    assert "database" not in silver_source
    assert silver_source["schema"] == "silver"

    table_names = [table["name"] for table in silver_source["tables"]]
    assert table_names == EXPECTED_SILVER_SOURCES
    assert "bomb_plants" not in table_names
    assert "player_state_events" not in table_names
    assert "team_state_events" not in table_names


def test_dbt_silver_sources_have_lightweight_key_tests() -> None:
    # Perf hardening (d410b24): per-column not_null source tests were
    # removed for the large event-grain silver tables because dbt source tests compile
    # to unpartitioned delta_scan() full-history scans (O(millions of rows) per column).
    # Integrity for those tables is validated instead by the date-scoped staging-layer
    # schema.yml tests. The lone exception is dq_rejected_maps (SSOT artifact,
    # ~397 rows) which is cheap to scan and keeps its not_null column tests.
    source_yml = REPO_ROOT / "models" / "sources" / "silver.yml"
    parsed = yaml.safe_load(source_yml.read_text(encoding="utf-8"))

    [silver_source] = parsed["sources"]
    tables_by_name = {table["name"]: table for table in silver_source["tables"]}

    for table_name, table in tables_by_name.items():
        if table_name != "dq_rejected_maps":
            assert "columns" not in table, (
                f"{table_name}: silver source tables other than dq_rejected_maps must not "
                "carry column-level tests (full-history delta_scan cost)."
            )

    rejected_maps_columns = {
        column["name"]: column for column in tables_by_name["dq_rejected_maps"]["columns"]
    }
    for key_column in EXPECTED_SILVER_SOURCE_KEY_COLUMNS["dq_rejected_maps"]:
        assert "not_null" in rejected_maps_columns[key_column]["tests"]


def test_event_state_staging_models_use_actual_sources_and_reject_legacy_aliases() -> None:
    staging_dir = REPO_ROOT / "models" / "staging" / "silver"

    for file_name, source_name in EVENT_STATE_STAGING_MODELS.items():
        sql = (staging_dir / file_name).read_text(encoding="utf-8")

        assert f"source('silver', '{source_name}')" in sql
        assert "gold_scope_predicate('src')" in sql
        assert "player_state_events" not in sql
        assert "team_state_events" not in sql


def test_stg_silver_player_states_exposes_last_place_name_contract() -> None:
    model_sql = (
        REPO_ROOT / "models" / "staging" / "silver" / "stg_silver_player_states.sql"
    ).read_text(encoding="utf-8")
    schema_yml = REPO_ROOT / "models" / "staging" / "silver" / "schema.yml"
    parsed = yaml.safe_load(schema_yml.read_text(encoding="utf-8"))

    assert "src.player_last_place_name" in model_sql

    models = {model["name"]: model for model in parsed["models"]}
    player_states_columns = {
        column["name"]: column
        for column in models["stg_silver_player_states"]["columns"]
    }
    assert "player_last_place_name" in player_states_columns
    description = player_states_columns["player_last_place_name"]["description"]
    assert "map place" in description
    assert "position sampling" in description


def test_gold_scope_predicate_macro_uses_trino_date_window_and_optional_filters() -> None:
    macro_sql = (
        REPO_ROOT / "macros" / "gold_scope_predicate.sql"
    ).read_text(encoding="utf-8")

    assert "macro gold_scope_predicate(alias=None)" in macro_sql
    # The window comes from the environment (macros/gold_window.sql), not from var().
    assert "gold_window_start_date()" in macro_sql
    assert "gold_window_end_date()" in macro_sql
    assert "var('window_start_date'" not in macro_sql
    assert "var('window_end_date'" not in macro_sql
    assert "var('match_id', none)" in macro_sql
    assert "var('map_partition', none)" in macro_sql
    assert "match_date >= DATE" in macro_sql
    assert "match_date <= DATE" in macro_sql
    assert "match_id =" in macro_sql
    assert "map_partition =" in macro_sql
    assert "bomb_plants" not in macro_sql


def test_dbt_project_yml_dispatch_and_table_replace_materialization() -> None:
    """Renamed from test_trino_table_materialization_uses_s3a_delta_locations.

    The Trino-only assertions (macros/trino_table_properties.sql content) were
    removed when that macro was deleted along with the rest of the retired
    Trino build path. dispatch/+on_table_exists are still live DuckDB-build
    config, so that coverage is kept.
    """
    project_yml = yaml.safe_load((REPO_ROOT / "dbt_project.yml").read_text())
    [dispatch] = project_yml["dispatch"]
    assert dispatch == {
        "macro_namespace": "dbt",
        "search_order": ["gold_layer", "dbt"],
    }
    assert project_yml["models"]["gold_layer"]["staging"]["+on_table_exists"] == "replace"
    assert project_yml["models"]["gold_layer"]["marts"]["+on_table_exists"] == "replace"


# ---------------------------------------------------------------------------
# gold_rejected_maps_cte() macro SSOT tests
#
# After this change the macro reads the shared gold_rejected_maps_keys model,
# which applies the canonical rejection reason list to silver.dq_rejected_maps.
# The model is the one place to add future exclusion reasons.
#
# CLAN_IDENTITY_SOURCE_COLUMNS count: 15 entries across 10 silver tables
# (the task brief said "11 columns / 8 tables" but the Python canonical grew).
#
# Parity guarantee: the silver writer must use CLAN_IDENTITY_SOURCE_COLUMNS
# (verified by test_rejected_maps.py) when producing silver.dq_rejected_maps.
# The tests assert the model reads THAT artifact and consumers share its keys.
# ---------------------------------------------------------------------------

def _macro_sql_body(macro_name: str) -> str:
    """Return macro text with all comments stripped (Jinja block + SQL line).

    Strips:
      {# ... #}  — Jinja block comments (may contain historical table/column refs)
      -- ...     — SQL line comments (leg headers repeat table.column names)

    This ensures coverage assertions test only the live SQL body, not comment
    text that could satisfy a substring check vacuously.
    """
    import re
    raw = (REPO_ROOT / "macros" / f"{macro_name}.sql").read_text(encoding="utf-8")
    # Strip Jinja block comments: {# ... #}
    no_jinja_comments = re.sub(r"\{#.*?#\}", "", raw, flags=re.DOTALL)
    # Strip SQL line comments: -- ... (to end of line)
    no_line_comments = re.sub(r"--[^\n]*", "", no_jinja_comments)
    return no_line_comments


def _normalize_ws(text: str) -> str:
    """Collapse all whitespace runs to a single space for predicate comparison."""
    import re
    return re.sub(r"\s+", " ", text).strip()


def test_gold_rejected_maps_macro_reads_ssot_artifact() -> None:
    """Gold readers share the reason-list-backed rejected-map key set.

    The macro must:
    - Read the shared gold_rejected_maps_keys exclusion set.
    - Have NO references to main.logs (Trino control table).
    - NOT re-derive the 15 silver source column legs inline.
    """
    body = _macro_sql_body("gold_rejected_maps")

    assert "ref('gold_rejected_maps_keys')" in body, (
        "gold_rejected_maps.sql must use the shared rejected-map key set"
    )
    assert "main.logs" not in body, (
        "gold_rejected_maps.sql SQL body must not reference main.logs (Trino control table)"
    )


def test_gold_rejected_maps_macro_is_not_re_deriving_15_legs() -> None:
    """AC: macro body must not contain the 15-leg UNION ALL re-derivation.

    After the SSOT refactor the detection logic lives only in rejected_maps.py;
    the macro reads the pre-computed silver.dq_rejected_maps instead.
    The presence of 'ct_clan_name' or 'UNION ALL' in the live SQL body (comment-
    stripped) would indicate a regression back to the re-derivation pattern.
    """
    body = _macro_sql_body("gold_rejected_maps")

    # Detection predicates must NOT appear in the macro body.
    re_derivation_markers = [
        "ct_clan_name",
        "killer_clan_name",
        "attacker_clan_name",
        "flasher_clan_name",
        "thrower_clan_name",
        "shooter_clan_name",
        "UNION ALL",
    ]
    present = [m for m in re_derivation_markers if m in body]
    assert not present, (
        f"gold_rejected_maps.sql appears to still re-derive 15 legs "
        f"(found markers: {present}). Move detection to the silver writer "
        f"and read silver.dq_rejected_maps here instead."
    )


def test_gold_rejected_maps_ssot_canonical_covers_all_clan_identity_source_columns() -> None:
    """Parity: CLAN_IDENTITY_SOURCE_COLUMNS defines all 15 source columns.

    The detection logic lives exclusively in rejected_maps.py.
    This test guards that the SSOT canonical is NOT trimmed.  The silver writer
    must use CLAN_IDENTITY_SOURCE_COLUMNS (same tuple) to produce silver.dq_rejected_maps.

    Expected coverage: 15 entries across 10 silver tables (grown from original
    11/8 during bomb_defuses + bomb_pickup_drop_events expansion).
    """
    from gold_pipeline.rejected_maps import CLAN_IDENTITY_SOURCE_COLUMNS

    observed_columns = {
        (s.table_name, s.column_name) for s in CLAN_IDENTITY_SOURCE_COLUMNS
    }
    expected_columns = {
        ("round_events", "ct_clan_name"),
        ("round_events", "t_clan_name"),
        ("round_events", "winner_clan_name"),
        ("kill_events", "killer_clan_name"),
        ("kill_events", "victim_clan_name"),
        ("damage_events", "attacker_clan_name"),
        ("damage_events", "victim_clan_name"),
        ("flash_events", "flasher_clan_name"),
        ("flash_events", "flashed_clan_name"),
        ("economy_events", "player_clan_name"),
        ("grenade_events", "thrower_clan_name"),
        ("weapon_fire_events", "shooter_clan_name"),
        ("bomb_plant_events", "player_clan_name"),
        ("bomb_defuses", "player_clan_name"),
        ("bomb_pickup_drop_events", "player_clan_name"),
    }
    missing = expected_columns - observed_columns
    extra = observed_columns - expected_columns

    assert not missing, (
        f"CLAN_IDENTITY_SOURCE_COLUMNS is missing expected columns: {missing}. "
        "The silver writer uses this tuple verbatim — do not trim it."
    )
    assert not extra, (
        f"CLAN_IDENTITY_SOURCE_COLUMNS has unexpected columns: {extra}. "
        "Update this test if new sources are intentionally added."
    )


def test_gold_rejected_maps_ssot_canonical_covers_all_source_tables() -> None:
    """Parity: CLAN_IDENTITY_SOURCE_COLUMNS spans all 10 expected silver tables."""
    from gold_pipeline.rejected_maps import CLAN_IDENTITY_SOURCE_COLUMNS

    expected_tables = {
        "round_events",
        "kill_events",
        "damage_events",
        "flash_events",
        "economy_events",
        "grenade_events",
        "weapon_fire_events",
        "bomb_plant_events",
        "bomb_defuses",
        "bomb_pickup_drop_events",
    }
    observed_tables = {s.table_name for s in CLAN_IDENTITY_SOURCE_COLUMNS}
    missing = expected_tables - observed_tables

    assert not missing, (
        f"CLAN_IDENTITY_SOURCE_COLUMNS is missing table coverage for: {missing}"
    )


# Content snapshot of the canonical eligibility predicates (whitespace-normalised).
# This pins the EXACT text of every required_when_sql in CLAN_IDENTITY_SOURCE_COLUMNS.
# Because the macro is now a thin SSOT reader (it contains NO predicates), this snapshot
# is the only place in the gold repo that guards predicate CONTENT.  An inverted clause
# (e.g. winner_team_id IN (2, 3) -> IN (1, 4)) or a dropped clause (e.g. removing
# COALESCE(is_suicide, false) = false) MUST fail this test.
# The silver port (databricks_cs_transformations pipeline/rejected_maps_dq.py) uses these
# predicates verbatim — keep both in sync (no shared module across repos).
EXPECTED_REQUIRED_WHEN_SQL: dict[tuple[str, str], str] = {
    ("round_events", "ct_clan_name"):
        "winner_team_id IN (2, 3) AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')",
    ("round_events", "t_clan_name"):
        "winner_team_id IN (2, 3) AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')",
    ("round_events", "winner_clan_name"):
        "winner_team_id IN (2, 3) AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')",
    ("kill_events", "killer_clan_name"):
        "killer_steam_id IS NOT NULL AND victim_steam_id IS NOT NULL "
        "AND killer_team_id IN (2, 3) AND victim_team_id IN (2, 3) "
        "AND killer_steam_id <> victim_steam_id AND killer_team_id <> victim_team_id "
        "AND COALESCE(is_suicide, false) = false AND COALESCE(is_team_kill, false) = false "
        "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')",
    ("kill_events", "victim_clan_name"):
        "killer_steam_id IS NOT NULL AND victim_steam_id IS NOT NULL "
        "AND killer_team_id IN (2, 3) AND victim_team_id IN (2, 3) "
        "AND killer_steam_id <> victim_steam_id AND killer_team_id <> victim_team_id "
        "AND COALESCE(is_suicide, false) = false AND COALESCE(is_team_kill, false) = false "
        "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')",
    ("damage_events", "attacker_clan_name"):
        "attacker_steam_id IS NOT NULL AND victim_steam_id IS NOT NULL "
        "AND attacker_team_id IN (2, 3) AND victim_team_id IN (2, 3) "
        "AND attacker_steam_id <> victim_steam_id AND attacker_team_id <> victim_team_id "
        "AND COALESCE(is_world_damage, false) = false AND COALESCE(is_self_damage, false) = false "
        "AND COALESCE(is_team_damage, false) = false",
    ("damage_events", "victim_clan_name"):
        "attacker_steam_id IS NOT NULL AND victim_steam_id IS NOT NULL "
        "AND attacker_team_id IN (2, 3) AND victim_team_id IN (2, 3) "
        "AND attacker_steam_id <> victim_steam_id AND attacker_team_id <> victim_team_id "
        "AND COALESCE(is_world_damage, false) = false AND COALESCE(is_self_damage, false) = false "
        "AND COALESCE(is_team_damage, false) = false",
    ("flash_events", "flasher_clan_name"):
        "flasher_steam_id IS NOT NULL AND flasher_team_id IN (2, 3)",
    ("flash_events", "flashed_clan_name"):
        "flashed_steam_id IS NOT NULL AND flashed_team_id IN (2, 3)",
    ("economy_events", "player_clan_name"):
        "player_steam_id IS NOT NULL AND player_team_id IN (2, 3)",
    ("grenade_events", "thrower_clan_name"):
        "thrower_steam_id IS NOT NULL AND thrower_team_id IN (2, 3)",
    ("weapon_fire_events", "shooter_clan_name"):
        "shooter_steam_id IS NOT NULL AND shooter_team_id IN (2, 3)",
    ("bomb_plant_events", "player_clan_name"):
        "LOWER(COALESCE(event_type, '')) IN ('plant', 'plant_start') "
        "AND player_steam_id IS NOT NULL AND player_team_id IN (2, 3)",
    ("bomb_defuses", "player_clan_name"):
        "LOWER(COALESCE(event_type, '')) IN ('defuse', 'defuse_start') "
        "AND player_steam_id IS NOT NULL AND player_team_id IN (2, 3)",
    ("bomb_pickup_drop_events", "player_clan_name"):
        "LOWER(COALESCE(event_type, '')) IN ('pickup', 'drop') "
        "AND player_steam_id IS NOT NULL AND player_team_id IN (2, 3)",
}


def test_gold_rejected_maps_ssot_canonical_required_when_predicates_exact_content() -> None:
    """Mutation guard: each CLAN_IDENTITY_SOURCE_COLUMNS required_when_sql matches
    the expected snapshot EXACTLY (whitespace-normalised).

    Since the macro is a thin SSOT reader with NO predicates, this snapshot is the sole
    gold-repo guard on predicate CONTENT.  An inverted clause (IN (2, 3) -> IN (1, 4)) or a
    dropped clause (removing COALESCE(is_suicide, false) = false) fails here.

    If the canonical predicates change intentionally, update EXPECTED_REQUIRED_WHEN_SQL
    AND the silver port (databricks_cs_transformations pipeline/rejected_maps_dq.py) in
    the same change set.
    """
    from gold_pipeline.rejected_maps import CLAN_IDENTITY_SOURCE_COLUMNS

    observed: dict[tuple[str, str], str] = {}
    for source in CLAN_IDENTITY_SOURCE_COLUMNS:
        key = (source.table_name, source.column_name)
        assert source.required_when_sql is not None, (
            f"{source.table_name}.{source.column_name} has a NULL required_when_sql — "
            "every quarantine source carries an eligibility predicate."
        )
        observed[key] = _normalize_ws(source.required_when_sql)

    # Every observed key must be in the snapshot and match exactly.
    expected_norm = {k: _normalize_ws(v) for k, v in EXPECTED_REQUIRED_WHEN_SQL.items()}

    assert set(observed) == set(expected_norm), (
        "CLAN_IDENTITY_SOURCE_COLUMNS keys diverged from EXPECTED_REQUIRED_WHEN_SQL.\n"
        f"  only in canonical: {set(observed) - set(expected_norm)}\n"
        f"  only in snapshot:  {set(expected_norm) - set(observed)}"
    )

    mismatches: list[str] = []
    for key, expected_pred in expected_norm.items():
        if observed[key] != expected_pred:
            mismatches.append(
                f"{key[0]}.{key[1]}:\n"
                f"    expected: {expected_pred!r}\n"
                f"    observed: {observed[key]!r}"
            )

    assert not mismatches, (
        "Canonical eligibility predicate(s) changed (inverted/dropped clause?):\n"
        + "\n".join(mismatches)
    )


def test_gold_rejected_maps_macro_uses_unwindowed_shared_keys() -> None:
    """The shared key relation is full-history and unwindowed."""
    body = _macro_sql_body("gold_rejected_maps")

    assert "ref('gold_rejected_maps_keys')" in body
    assert "window_start_date" not in body
    assert "window_end_date" not in body
