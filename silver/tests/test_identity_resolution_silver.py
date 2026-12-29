import sys
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pytest

from silver.pipeline import identity_resolution
from silver.pipeline.config_loader import (
    BronzeConfig,
    CdfConfig,
    DataQualityConfig,
    DeltaConfig,
    EntityConfig,
    IdentityResolutionConfig,
    MonitoringConfig,
    PipelineConfig,
    PostgresConfig,
)
from silver.pipeline.duckdb_base_pipeline import (
    DuckDBBaseEntityPipeline,
)
from silver.pipeline.identity_resolution import (
    _build_event_role_evidence_cte_sql,
    collect_map_names,
    collect_observed_players,
    collect_observed_teams,
    ensure_shared_identity_package_path,
    identity_clan_evidence_normalize_sql,
    identity_clan_name_normalize_sql,
    import_shared_identity_api,
    initialize_duckdb_identity_resolution,
    register_identity_map_tables,
    resolve_and_register_identity_maps,
)


class NoRepairPipeline(DuckDBBaseEntityPipeline):
    def _is_steam_id_repair_enabled(self) -> bool:
        return False


class FakeIdentityRepository:
    def __init__(self, api):
        self.api = api
        self.runs = []

    def load_match_context(self, match_id, map_partition=None):
        return self.api.MatchIdentityContext(
            match_id=match_id,
            map_partition=map_partition,
            expected_teams=(
                self.api.ExpectedTeam(100, "Team Vanguard"),
                self.api.ExpectedTeam(200, "ALPHA.GAME"),
            ),
            expected_players=(
                self.api.ExpectedPlayer(910, "707", 100),
                self.api.ExpectedPlayer(456, "KAYSOPEEK", 200),
            ),
            known_steam_mappings={"111": 910, "222": 456},
        )

    def run_and_persist(
        self,
        context,
        observed_players,
        observed_teams,
        source_layer,
        resolver_version,
    ):
        self.runs.append(
            {
                "context": context,
                "observed_players": observed_players,
                "observed_teams": observed_teams,
                "source_layer": source_layer,
                "resolver_version": resolver_version,
            }
        )
        return self.api.IdentityResolver().resolve(
            context,
            observed_players,
            observed_teams,
        )


class MetadataSummaryRepository(FakeIdentityRepository):
    def run_and_persist(
        self,
        context,
        observed_players,
        observed_teams,
        source_layer,
        resolver_version,
    ):
        result = super().run_and_persist(
            context,
            observed_players,
            observed_teams,
            source_layer,
            resolver_version,
        )
        summary_counts = dict(result.summary_counts)
        summary_counts["roster_source"] = "bridge_team_players"
        summary_counts["roster_expected_players"] = 10
        return SimpleNamespace(
            player_resolutions=result.player_resolutions,
            team_resolutions=result.team_resolutions,
            summary_counts=summary_counts,
        )


class BatchIdentityRepository(FakeIdentityRepository):
    def __init__(self, api):
        super().__init__(api)
        self.context_keys = []
        self.batch_requests = None

    def load_match_contexts(self, keys, map_names=None):
        self.context_keys.append(tuple(keys))
        self.map_names = map_names
        return {
            key: self.load_match_context(*key)
            for key in keys
        }

    def run_and_persist_many(self, requests, source_layer, resolver_version):
        self.batch_requests = requests
        return {
            key: self.run_and_persist(
                context,
                observed_players,
                observed_teams,
                source_layer,
                resolver_version,
            )
            for key, (context, observed_players, observed_teams) in requests.items()
        }


def _config(strict=False, enabled=True):
    entities = {
        name: EntityConfig(enabled=True)
        for name in (
            "bomb_events",
            "damage_events",
            "economy_events",
            "flash_events",
            "grenade_events",
            "kill_events",
            "player_states",
            "team_states",
            "weapon_fire_events",
        )
    }
    return PipelineConfig(
        name="test",
        version="1.0.0",
        environment="test",
        delta=DeltaConfig(silver_schema="silver", silver_base_path="s3a://bucket/silver"),
        bronze=BronzeConfig(schema="bronze", base_path="s3a://bucket/bronze"),
        postgres=PostgresConfig(enabled=False),
        data_quality=DataQualityConfig(enable_framework=False),
        entities=entities,
        monitoring=MonitoringConfig(track_metrics=False),
        cdf=CdfConfig(enabled=False),
        identity_resolution=IdentityResolutionConfig(enabled=enabled, strict=strict),
    )


def _create_identity_sources(con):
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE kill_events_source AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-10' AS match_date,
    2::BIGINT AS round_num,
    111::BIGINT AS killer_steam_id,
    CASE WHEN i <= 20 THEN '707-' ELSE '707' END AS killer_name,
    CASE WHEN i <= 23 THEN 'Team Vanguard' ELSE 'Wrong Clan' END AS killer_clan_name,
    999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'Opponent' AS victim_clan_name
FROM range(1, 27) AS t(i)
UNION ALL
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-10' AS match_date,
    2::BIGINT AS round_num,
    222::BIGINT AS killer_steam_id,
    'KAY$OPEEK' AS killer_name,
    'ALPHA GAME' AS killer_clan_name,
    998::BIGINT AS victim_steam_id,
    'victim-two' AS victim_name,
    'Opponent' AS victim_clan_name
FROM range(1, 26)
UNION ALL
SELECT
    1::BIGINT,
    1::BIGINT,
    DATE '2026-04-10',
    1::BIGINT,
    333::BIGINT,
    'round-one',
    'Round One Clan',
    997::BIGINT,
    'victim-three',
    'Opponent'
UNION ALL
SELECT
    1::BIGINT,
    1::BIGINT,
    DATE '2026-04-10',
    2::BIGINT,
    0::BIGINT,
    'zero',
    'Zero Clan',
    0::BIGINT,
    'victim-four',
    'Opponent'
"""
    )


def _create_damage_identity_source(con):
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE damage_events_source AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-10' AS match_date,
    2::BIGINT AS round_num,
    111::BIGINT AS attacker_steam_id,
    'attacker' AS attacker_name,
    'Alpha Clan' AS attacker_clan_name,
    222::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'Beta Clan' AS victim_clan_name
FROM range(1, 26)
UNION ALL
SELECT
    1::BIGINT,
    1::BIGINT,
    DATE '2026-04-10',
    1::BIGINT,
    333::BIGINT,
    'round-one-attacker',
    'Round One Clan',
    444::BIGINT,
    'round-one-victim',
    'Round One Opponent'
UNION ALL
SELECT
    1::BIGINT,
    1::BIGINT,
    DATE '2026-04-10',
    2::BIGINT,
    0::BIGINT,
    'zero-attacker',
    'Zero Clan',
    0::BIGINT,
    'zero-victim',
    'Zero Opponent'
"""
    )


def _create_flash_identity_source(con):
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE flash_events_source AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-10' AS match_date,
    2::BIGINT AS round_num,
    555::BIGINT AS flasher_steam_id,
    'flasher' AS flasher_name,
    'Flash Clan' AS flasher_clan_name,
    666::BIGINT AS flashed_steam_id,
    'flashed' AS flashed_name,
    'Blinded Clan' AS flashed_clan_name
FROM range(1, 26)
UNION ALL
SELECT
    1::BIGINT,
    1::BIGINT,
    DATE '2026-04-10',
    1::BIGINT,
    777::BIGINT,
    'round-one-flasher',
    'Round One Clan',
    888::BIGINT,
    'round-one-flashed',
    'Round One Opponent'
UNION ALL
SELECT
    1::BIGINT,
    1::BIGINT,
    DATE '2026-04-10',
    2::BIGINT,
    0::BIGINT,
    'zero-flasher',
    'Zero Clan',
    0::BIGINT,
    'zero-flashed',
    'Zero Opponent'
"""
    )


def test_shared_package_path_helper_adds_existing_env_path_and_absent_is_safe(tmp_path, monkeypatch):
    package_root = tmp_path / "shared"
    (package_root / "cs_data_pipeline").mkdir(parents=True)

    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(package_root))
    added = ensure_shared_identity_package_path()
    assert added == str(package_root.resolve())
    assert str(package_root.resolve()) in sys.path

    # When the configured env path is missing and the parent-walk finds no package
    # directory (anchored outside the checkout here), the helper returns None
    # instead of raising or resolving to some other path.
    monkeypatch.setattr(identity_resolution, "__file__", str(tmp_path / "silver" / "pipeline" / "identity_resolution.py"))
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(tmp_path / "missing"))
    assert ensure_shared_identity_package_path() is None


def test_observed_player_extraction_groups_aliases_and_skips_invalid_steam_ids():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)

    grouped = collect_observed_players(con, {"kill_events": "kill_events_source"})

    players = grouped[(1, 1)]
    assert len(players) == 4
    by_steam = {player.steam_id_64: player for player in players}
    assert set(by_steam) == {"111", "222", "998", "999"}
    assert set(by_steam["111"].aliases) == {"707-", "707"}
    assert by_steam["111"].clan_names == ("Team Vanguard",)
    assert by_steam["222"].clan_names == ("ALPHA GAME",)


def test_event_role_evidence_cte_scans_multi_role_table_once():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()

    cte_sql = _build_event_role_evidence_cte_sql(
        con,
        {"kill_events": "kill_events_source"},
        api,
    )

    assert cte_sql is not None
    assert cte_sql.count("FROM kill_events_source AS src") == 1
    assert "CROSS JOIN LATERAL" in cte_sql
    grouped = collect_observed_players(con, {"kill_events": "kill_events_source"}, api=api)
    assert {player.steam_id_64 for player in grouped[(1, 1)]} == {
        "111",
        "222",
        "998",
        "999",
    }


def test_event_role_extraction_scans_damage_once_and_extracts_attacker_victim():
    con = duckdb.connect(":memory:")
    _create_damage_identity_source(con)
    api = import_shared_identity_api()

    cte_sql = _build_event_role_evidence_cte_sql(
        con,
        {"damage_events": "damage_events_source"},
        api,
    )

    assert cte_sql is not None
    assert cte_sql.count("FROM damage_events_source AS src") == 1
    assert "CROSS JOIN LATERAL" in cte_sql
    grouped = collect_observed_players(
        con,
        {"damage_events": "damage_events_source"},
        api=api,
    )
    players = grouped[(1, 1)]
    by_steam = {player.steam_id_64: player for player in players}
    assert set(by_steam) == {"111", "222"}
    assert by_steam["111"].aliases == ("attacker",)
    assert by_steam["111"].clan_names == ("Alpha Clan",)
    assert by_steam["222"].aliases == ("victim",)
    assert by_steam["222"].clan_names == ("Beta Clan",)


def test_event_role_extraction_scans_flash_once_and_extracts_flasher_flashed():
    con = duckdb.connect(":memory:")
    _create_flash_identity_source(con)
    api = import_shared_identity_api()

    cte_sql = _build_event_role_evidence_cte_sql(
        con,
        {"flash_events": "flash_events_source"},
        api,
    )

    assert cte_sql is not None
    assert cte_sql.count("FROM flash_events_source AS src") == 1
    assert "CROSS JOIN LATERAL" in cte_sql
    grouped = collect_observed_players(
        con,
        {"flash_events": "flash_events_source"},
        api=api,
    )
    players = grouped[(1, 1)]
    by_steam = {player.steam_id_64: player for player in players}
    assert set(by_steam) == {"555", "666"}
    assert by_steam["555"].aliases == ("flasher",)
    assert by_steam["555"].clan_names == ("Flash Clan",)
    assert by_steam["666"].aliases == ("flashed",)
    assert by_steam["666"].clan_names == ("Blinded Clan",)


def test_observed_team_extraction_collects_only_dominant_event_role_clans():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)

    grouped = collect_observed_teams(con, {"kill_events": "kill_events_source"})

    raw_names = {team.raw_name for team in grouped[(1, 1)]}
    assert raw_names == {"Team Vanguard", "ALPHA GAME", "Opponent"}


def test_observed_player_extraction_tolerates_missing_optional_event_table():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)

    grouped = collect_observed_players(
        con,
        {
            "kill_events": "kill_events_source",
            "damage_events": "missing_damage_events_source",
        },
    )

    assert (1, 1) in grouped


def test_resolving_registers_identity_map_tables_from_fake_repository():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()
    repository = FakeIdentityRepository(api)

    stats = resolve_and_register_identity_maps(
        con,
        _config(),
        repository,
        {"kill_events": "kill_events_source"},
    )

    assert stats["maps_resolved"] == 1
    assert stats["maps_discovered"] == 1
    assert stats["observed_players"] == 4
    assert stats["observed_teams"] == 3
    assert stats["event_role_sources"] == ["kill_events"]
    assert stats["event_role_source_stats"]["kill_events"]["rows"] == 53
    assert stats["event_role_source_stats"]["kill_events"]["distinct_maps"] == 1
    assert stats["player_map_rows"] == 4
    assert repository.runs[0]["source_layer"] == "silver_backfill"
    assert repository.runs[0]["resolver_version"] == "v1"

    player_rows = con.execute(
        """
SELECT steam_id_64, hltv_player_id, hltv_team_id, canonical_nickname, status
FROM _identity_player_map
ORDER BY steam_id_64
"""
    ).fetchall()
    by_steam = {row[0]: row for row in player_rows}
    assert by_steam[111] == (111, 910, 100, "707", "confirmed")
    assert by_steam[222] == (222, 456, 200, "KAYSOPEEK", "confirmed")
    assert by_steam[998][1:4] == (None, None, None)
    assert by_steam[999][1:4] == (None, None, None)

    team_rows = con.execute(
        """
SELECT raw_name_normalized, hltv_team_id, canonical_team_name
FROM _identity_team_alias_map
WHERE hltv_team_id IS NOT NULL
ORDER BY raw_name_normalized
"""
    ).fetchall()
    assert ("alphagame", 200, "ALPHA.GAME") in team_rows
    assert ("teamvanguard", 100, "Team Vanguard") in team_rows


def test_resolving_returns_warning_stats_for_missing_optional_event_source():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()
    repository = FakeIdentityRepository(api)

    stats = resolve_and_register_identity_maps(
        con,
        _config(),
        repository,
        {
            "kill_events": "kill_events_source",
            "damage_events": "missing_damage_events_source",
        },
    )

    assert stats["maps_resolved"] == 1
    assert stats["event_role_source_stats"]["kill_events"]["rows"] == 53
    assert "error" in stats["event_role_source_stats"]["damage_events"]
    assert "damage_events" in stats["event_role_sources"]


def test_resolving_uses_batch_repository_apis_when_available():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()
    repository = BatchIdentityRepository(api)

    stats = resolve_and_register_identity_maps(
        con,
        _config(),
        repository,
        {"kill_events": "kill_events_source"},
    )

    assert stats["maps_resolved"] == 1
    assert repository.context_keys == [((1, 1),)]
    assert repository.batch_requests is not None
    assert set(repository.batch_requests) == {(1, 1)}


def test_map_names_are_read_per_match_and_partition_and_passed_to_the_repository():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE named_source AS
SELECT *, ' Nuke ' AS map_name FROM kill_events_source
"""
    )
    api = import_shared_identity_api()
    repository = BatchIdentityRepository(api)

    assert collect_map_names(con, {"kill_events": "named_source"}, [(1, 1), (2, 1)]) == {
        (1, 1): "nuke"
    }
    resolve_and_register_identity_maps(
        con,
        _config(),
        repository,
        {"kill_events": "named_source"},
    )

    assert repository.map_names == {(1, 1): "nuke"}


def test_map_names_are_empty_when_the_sources_carry_no_map_name():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)

    assert collect_map_names(con, {"kill_events": "kill_events_source"}, [(1, 1)]) == {}


def test_resolving_merges_non_numeric_summary_metadata():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()
    repository = MetadataSummaryRepository(api)

    stats = resolve_and_register_identity_maps(
        con,
        _config(),
        repository,
        {"kill_events": "kill_events_source"},
    )

    assert stats["summary_counts"]["players_total"] == 4
    assert stats["summary_counts"]["roster_source"] == "bridge_team_players"
    assert stats["summary_counts"]["roster_expected_players"] == 10


def test_player_states_identity_join_fills_ids_and_canonical_fields_preserving_raw_names():
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 111,
                "hltv_player_id": 910,
                "hltv_team_id": 100,
                "canonical_nickname": "707",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            }
        ],
        [],
    )
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE player_source AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    111::BIGINT AS steam_id_64,
    NULL::INT AS player_hltv_id,
    '707-' AS player_name,
    'Vanguard' AS clan_name
"""
    )
    pipeline = NoRepairPipeline(con, _config(), "player_states")

    rows = con.execute(pipeline._build_transform_sql("player_source")).fetchall()
    columns = [column[0] for column in con.description]
    row = dict(zip(columns, rows[0]))

    assert row["player_hltv_id"] == 910
    assert row["player_canonical_name"] == "707"
    assert row["player_team_hltv_id"] == 100
    assert row["player_identity_status"] == "confirmed"
    assert row["player_name"] == "707-"
    assert row["clan_name"] == "Vanguard"


def test_event_identity_map_entry_clears_stale_existing_ids_for_unresolved_player():
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [
            {
                "match_id": 1,
                "map_partition": 2,
                "steam_id_64": 111,
                "hltv_player_id": None,
                "hltv_team_id": None,
                "canonical_nickname": None,
                "status": "needs_review",
                "method": "unresolved",
                "score": 0.17,
            }
        ],
        [],
    )
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE economy_source AS
SELECT *
FROM (
    VALUES
        (1::BIGINT, 2::BIGINT, 111::BIGINT, 15662::INT, 'zorte'::VARCHAR),
        (1::BIGINT, 2::BIGINT, 111::BIGINT, NULL::INT, 'changed-name'::VARCHAR)
) AS t(
    match_id,
    map_partition,
    player_steam_id,
    player_hltv_id,
    player_name
)
"""
    )
    pipeline = NoRepairPipeline(con, _config(), "economy_events")
    transform_sql = pipeline._build_transform_sql("economy_source")

    rows = con.execute(
        f"""
SELECT player_name, player_hltv_id
FROM ({transform_sql}) AS result
ORDER BY player_name
"""
    ).fetchall()

    assert rows == [("changed-name", None), ("zorte", None)]


def test_team_states_identity_join_adds_canonical_fields():
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [],
        [
            {
                "match_id": 1,
                "map_partition": 1,
                "raw_name_normalized": "teamvanguard",
                "hltv_team_id": 100,
                "canonical_team_name": "Team Vanguard",
                "status": "auto_confident",
                "method": "safe_affix",
                "score": 0.93,
            }
        ],
    )
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE team_source AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    'Team Vanguard' AS clan_name
"""
    )
    pipeline = NoRepairPipeline(con, _config(), "team_states")

    rows = con.execute(pipeline._build_transform_sql("team_source")).fetchall()
    columns = [column[0] for column in con.description]
    row = dict(zip(columns, rows[0]))

    assert row["team_hltv_id"] == 100
    assert row["team_canonical_name"] == "Team Vanguard"
    assert row["team_identity_status"] == "auto_confident"
    assert row["clan_name"] == "Team Vanguard"


def test_event_identity_join_fills_all_role_ids_and_uses_map_when_present():
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 111,
                "hltv_player_id": 910,
                "hltv_team_id": 100,
                "canonical_nickname": "707",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 222,
                "hltv_player_id": 456,
                "hltv_team_id": 200,
                "canonical_nickname": "KAYSOPEEK",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 999,
                "hltv_player_id": 911,
                "hltv_team_id": 300,
                "canonical_nickname": "victim",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
        ],
        [],
    )
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE kill_source AS
SELECT *
FROM (
    VALUES
        (1::BIGINT, 1::BIGINT, 111::BIGINT, NULL::INT, 999::BIGINT, 77::INT, 222::BIGINT, NULL::INT),
        (1::BIGINT, 1::BIGINT, 333::BIGINT, NULL::INT, 999::BIGINT, 77::INT, 444::BIGINT, NULL::INT)
) AS t(
    match_id,
    map_partition,
    killer_steam_id,
    killer_hltv_id,
    victim_steam_id,
    victim_hltv_id,
    assister_steam_id,
    assister_hltv_id
)
"""
    )
    pipeline = NoRepairPipeline(con, _config(), "kill_events")
    transform_sql = pipeline._build_transform_sql("kill_source")

    rows = con.execute(
        f"""
SELECT killer_steam_id, killer_hltv_id, victim_hltv_id, assister_hltv_id
FROM ({transform_sql}) AS result
ORDER BY killer_steam_id
"""
    ).fetchall()

    assert rows == [(111, 910, 911, 456), (333, None, 911, None)]
    assert "_identity_player_roles" in transform_sql
    assert "_identity_player_killer_hltv_id" not in transform_sql


def test_damage_events_combined_identity_join_uses_map_when_present_and_preserves_unmapped_ids():
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 111,
                "hltv_player_id": 910,
                "hltv_team_id": 100,
                "canonical_nickname": "attacker",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 222,
                "hltv_player_id": 456,
                "hltv_team_id": 200,
                "canonical_nickname": "victim",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
        ],
        [],
    )
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE damage_source AS
SELECT *
FROM (
    VALUES
        (1::BIGINT, 1::BIGINT, 111::BIGINT, NULL::INT, 222::BIGINT, 77::INT),
        (1::BIGINT, 1::BIGINT, 333::BIGINT, 88::INT, 444::BIGINT, NULL::INT)
) AS t(
    match_id,
    map_partition,
    attacker_steam_id,
    attacker_hltv_id,
    victim_steam_id,
    victim_hltv_id
)
"""
    )
    pipeline = NoRepairPipeline(con, _config(), "damage_events")
    transform_sql = pipeline._build_transform_sql("damage_source")

    rows = con.execute(
        f"""
SELECT attacker_steam_id, attacker_hltv_id, victim_hltv_id
FROM ({transform_sql}) AS result
ORDER BY attacker_steam_id
"""
    ).fetchall()

    assert rows == [(111, 910, 456), (333, 88, None)]
    assert "_identity_player_roles" in transform_sql
    assert "_identity_player_attacker_hltv_id" not in transform_sql


def test_flash_events_combined_identity_join_uses_map_when_present_and_preserves_unmapped_ids():
    con = duckdb.connect(":memory:")
    register_identity_map_tables(
        con,
        [
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 555,
                "hltv_player_id": 1555,
                "hltv_team_id": 500,
                "canonical_nickname": "flasher",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
            {
                "match_id": 1,
                "map_partition": 1,
                "steam_id_64": 666,
                "hltv_player_id": 1666,
                "hltv_team_id": 600,
                "canonical_nickname": "flashed",
                "status": "confirmed",
                "method": "known_steam_id",
                "score": 1.0,
            },
        ],
        [],
    )
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE flash_source AS
SELECT *
FROM (
    VALUES
        (1::BIGINT, 1::BIGINT, 555::BIGINT, NULL::INT, 666::BIGINT, 99::INT),
        (1::BIGINT, 1::BIGINT, 777::BIGINT, 123::INT, 888::BIGINT, NULL::INT)
) AS t(
    match_id,
    map_partition,
    flasher_steam_id,
    flasher_hltv_id,
    flashed_steam_id,
    flashed_hltv_id
)
"""
    )
    pipeline = NoRepairPipeline(con, _config(), "flash_events")
    transform_sql = pipeline._build_transform_sql("flash_source")

    rows = con.execute(
        f"""
SELECT flasher_steam_id, flasher_hltv_id, flashed_hltv_id
FROM ({transform_sql}) AS result
ORDER BY flasher_steam_id
"""
    ).fetchall()

    assert rows == [(555, 1555, 1666), (777, 123, None)]
    assert "_identity_player_roles" in transform_sql
    assert "_identity_player_flasher_hltv_id" not in transform_sql


def test_non_strict_missing_dsn_skips_identity_resolution(monkeypatch):
    con = duckdb.connect(":memory:")
    monkeypatch.delenv("IDENTITY_RESOLUTION_POSTGRES_DSN", raising=False)

    stats = initialize_duckdb_identity_resolution(con, _config(strict=False))

    assert stats["skipped"] is True
    assert stats["reason"] == "missing_dsn:IDENTITY_RESOLUTION_POSTGRES_DSN"


def test_strict_missing_dsn_raises(monkeypatch):
    con = duckdb.connect(":memory:")
    monkeypatch.delenv("IDENTITY_RESOLUTION_POSTGRES_DSN", raising=False)

    with pytest.raises(RuntimeError, match="missing_dsn"):
        initialize_duckdb_identity_resolution(con, _config(strict=True))


def test_non_strict_repository_failure_skips(monkeypatch):
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)

    class FailingRepository:
        def load_match_context(self, match_id, map_partition=None):
            raise RuntimeError("repo unavailable")

    stats = initialize_duckdb_identity_resolution(
        con,
        _config(strict=False),
        repository=FailingRepository(),
        event_relations={"kill_events": "kill_events_source"},
    )

    assert stats["skipped"] is True
    assert "repo unavailable" in stats["reason"]


def test_strict_repository_failure_raises():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)

    class FailingRepository:
        def load_match_context(self, match_id, map_partition=None):
            raise RuntimeError("repo unavailable")

    with pytest.raises(RuntimeError, match="repo unavailable"):
        initialize_duckdb_identity_resolution(
            con,
            _config(strict=True),
            repository=FailingRepository(),
            event_relations={"kill_events": "kill_events_source"},
        )


# Strict identity and audit for every map.
def _create_clanless_map_source(con):
    con.execute(
        """
CREATE OR REPLACE TEMP TABLE clanless_kill_events AS
SELECT
    7::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    2::BIGINT AS round_num,
    111::BIGINT AS killer_steam_id,
    '707' AS killer_name,
    '' AS killer_clan_name,
    999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    NULL AS victim_clan_name
FROM range(1, 6) AS t(i)
"""
    )


def test_map_without_any_clan_evidence_still_gets_an_identity_run_and_audit():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    _create_clanless_map_source(con)
    api = import_shared_identity_api()
    repository = BatchIdentityRepository(api)
    relations = {"kill_events": "(SELECT * FROM kill_events_source UNION ALL "
                 "SELECT 7, 1, DATE '2026-04-10', 2, 111, '707', '', 999, 'victim', NULL "
                 "FROM range(1, 6))"}

    stats = resolve_and_register_identity_maps(
        con, _config(strict=True), repository, relations
    )

    assert stats["maps_resolved"] == 2
    assert stats["maps_audited"] == 2
    assert stats["maps_without_clan_evidence"] == 1
    assert set(repository.batch_requests) == {(1, 1), (7, 1)}
    _, players, teams = repository.batch_requests[(7, 1)]
    assert {p.steam_id_64 for p in players} == {"111", "999"}
    assert all(not p.clan_names for p in players)
    assert teams == ()
    resolved = con.execute(
        "SELECT hltv_player_id FROM _identity_player_map "
        "WHERE match_id = 7 AND steam_id_64 = 111"
    ).fetchall()
    assert resolved == [(910,)]


def test_strict_run_without_a_readable_event_source_raises():
    con = duckdb.connect(":memory:")
    api = import_shared_identity_api()

    with pytest.raises(RuntimeError, match="identity_event_sources_unavailable"):
        resolve_and_register_identity_maps(
            con, _config(strict=True), FakeIdentityRepository(api), {}
        )


def test_strict_run_with_an_unreadable_event_source_raises():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()

    with pytest.raises(RuntimeError, match="identity_event_sources_unreadable:damage_events"):
        resolve_and_register_identity_maps(
            con,
            _config(strict=True),
            FakeIdentityRepository(api),
            {
                "kill_events": "kill_events_source",
                "damage_events": "missing_damage_events_source",
            },
        )


def test_strict_run_raises_when_the_repository_leaves_a_map_unaudited():
    con = duckdb.connect(":memory:")
    _create_identity_sources(con)
    api = import_shared_identity_api()

    class DroppingRepository(BatchIdentityRepository):
        def run_and_persist_many(self, requests, source_layer, resolver_version):
            return {}

    with pytest.raises(RuntimeError, match="identity_audit_missing_maps:1"):
        resolve_and_register_identity_maps(
            con,
            _config(strict=True),
            DroppingRepository(api),
            {"kill_events": "kill_events_source"},
        )


class SharedIdTeamRepository(FakeIdentityRepository):
    """Match 2390483 class: a global alias sends clan 'Fuzos' to ARCTIC's id."""

    def load_match_context(self, match_id, map_partition=None):
        api = self.api
        return api.MatchIdentityContext(
            match_id=match_id,
            map_partition=map_partition,
            expected_teams=(
                api.ExpectedTeam(9100007, "ARCTIC 7XBET"),
                api.ExpectedTeam(9100012, "Fuzos"),
            ),
            expected_players=tuple(
                api.ExpectedPlayer(
                    hltv_player_id=100 + index,
                    canonical_nickname=name,
                    hltv_team_id=9100007 if index < 5 else 9100012,
                )
                for index, name in enumerate(
                    ("arcone", "arctwo", "arcthree", "arcfour", "arcfive",
                     "fuzone", "fuztwo", "fuzthree", "fuzfour", "fuzfive")
                )
            ),
            team_overrides={
                "fuzos": api.ManualTeamOverride(
                    raw_name_normalized="fuzos",
                    hltv_team_id=9100007,
                    canonical_team_name="ARCTIC 7XBET",
                    override_id=41,
                )
            },
        )


def test_silver_team_alias_map_gives_each_clan_its_own_team_id_when_alias_shares_one():
    con = duckdb.connect(":memory:")
    rows = []
    names = (
        ("arcone", "ARCTIC 7XBET"), ("arctwo", "ARCTIC 7XBET"), ("arcthree", "ARCTIC 7XBET"),
        ("arcfour", "ARCTIC 7XBET"), ("arcfive", "ARCTIC 7XBET"),
        ("fuzone", "Fuzos"), ("fuztwo", "Fuzos"), ("fuzthree", "Fuzos"),
        ("fuzfour", "Fuzos"), ("fuzfive", "Fuzos"),
    )
    for index, (name, clan) in enumerate(names):
        rows.append(
            f"SELECT 5::BIGINT AS match_id, 1::BIGINT AS map_partition, 2::BIGINT AS round_num, "
            f"{1000 + index}::BIGINT AS killer_steam_id, '{name}' AS killer_name, "
            f"'{clan}' AS killer_clan_name, 0::BIGINT AS victim_steam_id, "
            f"'' AS victim_name, '' AS victim_clan_name FROM range(1, 30)"
        )
    con.execute("CREATE TEMP TABLE shared_id_kills AS " + " UNION ALL ".join(rows))
    api = import_shared_identity_api()

    resolve_and_register_identity_maps(
        con,
        _config(strict=True),
        SharedIdTeamRepository(api),
        {"kill_events": "shared_id_kills"},
    )

    team_rows = dict(
        con.execute(
            "SELECT raw_name_normalized, hltv_team_id FROM _identity_team_alias_map"
        ).fetchall()
    )
    assert team_rows == {"arctic7xbet": 9100007, "fuzos": 9100012}


# --- Clan name rule ----------------------------------------------------------
# Outer whitespace goes, every inner run becomes one space, lower case. The
# evidence key also maps NULL, blank and placeholder words to the empty key; the
# relabel and stamping expression applies the rule and nothing else.

_CLAN_NAME_CASES = [
    # (raw, evidence key, relabel and stamping value)
    ("Team A B", "team a b", "team a b"),
    ("team   a  b", "team a b", "team a b"),
    ("Team\tA", "team a", "team a"),
    ("Team\nA", "team a", "team a"),
    ("Team \r\n\t A", "team a", "team a"),
    ("Team\u00a0A", "team a", "team a"),
    ("Team\u3000\u2009A", "team a", "team a"),
    ("  Team A  ", "team a", "team a"),
    ("\t\nTeam A\u00a0\r", "team a", "team a"),
    ("Team \\s A", "team \\s a", "team \\s a"),
    ("\u0130stanbul Five", "istanbul five", "istanbul five"),
    ("\u039f\u0394\u039f\u03a3", "\u03bf\u03b4\u03bf\u03c3", "\u03bf\u03b4\u03bf\u03c3"),
    ("None", "", "none"),
    ("nan", "", "nan"),
    ("<NA>", "", "<na>"),
    (" NULL ", "", "null"),
    ("\tnone\n", "", "none"),
    ("", "", ""),
    ("   ", "", ""),
    ("\t\n\u00a0", "", ""),
    (None, "", None),
]


@pytest.mark.parametrize("raw, evidence_key, vote_name", _CLAN_NAME_CASES)
def test_clan_name_rule_is_the_same_in_python_and_sql(raw, evidence_key, vote_name):
    api = import_shared_identity_api()
    con = duckdb.connect(":memory:")

    row = con.execute(
        f"SELECT {identity_clan_evidence_normalize_sql('raw')}, "
        f"{identity_clan_name_normalize_sql('raw')} "
        "FROM (SELECT CAST(? AS VARCHAR) AS raw)",
        [raw],
    ).fetchone()

    assert api.normalize_clan_evidence_key(raw) == evidence_key
    assert row == (evidence_key, vote_name)


def test_clan_name_sql_matches_python_on_every_code_point():
    """Each code point doubled inside a name and once after it: whitespace and
    case mapping must agree between the two engines for all of them."""
    api = import_shared_identity_api()
    code_points = [cp for cp in range(1, 0x110000) if not 0xD800 <= cp <= 0xDFFF]
    names = [f"A{chr(cp) * 2}B{chr(cp)}" for cp in code_points]
    con = duckdb.connect(":memory:")
    con.register("name_sweep", pa.table({"cp": code_points, "raw": names}))

    rows = con.execute(
        f"SELECT cp, raw, {identity_clan_evidence_normalize_sql('raw')}, "
        f"{identity_clan_name_normalize_sql('raw')} FROM name_sweep"
    ).fetchall()

    mismatches = []
    for cp, raw, evidence_key, vote_name in rows:
        expected = api.normalize_clan_evidence_key(raw)
        if (evidence_key, vote_name) != (expected, expected):
            mismatches.append((hex(cp), evidence_key, vote_name, expected))
    assert len(rows) == len(code_points)
    assert mismatches == [], mismatches[:20]


def test_dominant_clan_counts_whitespace_spellings_as_one_clan():
    """Each spelling alone is below the row and share thresholds; together they
    are the player's only clan."""
    con = duckdb.connect(":memory:")
    con.execute(
        """
CREATE TEMP TABLE spelled_kills AS
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    2::BIGINT AS round_num,
    111::BIGINT AS killer_steam_id,
    'killer' AS killer_name,
    CASE WHEN i <= 14 THEN 'Team Big A' ELSE ' Team  Big\tA ' END AS killer_clan_name,
    0::BIGINT AS victim_steam_id,
    '' AS victim_name,
    '' AS victim_clan_name
FROM range(1, 25) AS t(i)
"""
    )

    grouped = collect_observed_players(con, {"kill_events": "spelled_kills"})

    players = grouped[(1, 1)]
    assert [player.clan_names for player in players] == [("Team Big A",)]
