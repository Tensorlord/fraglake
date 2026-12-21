"""Phase-0 characterization ("golden") tests for the DuckDB silver pipeline
run() path.

These pin the CURRENT (pre-refactor, pre-run()-dedup) behavior of the 4
helper-bearing pipeline classes named in the task, so a future run()-dedup or
consolidation refactor (task 2.3) can be checked against a known-good
baseline. They capture what the code DOES today, not what it "should" do.

Re-grepped current locations of the 4 helper-bearing classes in
``silver/pipeline/duckdb_entity_pipelines.py`` (matched the task's cited line
numbers exactly -- no drift had occurred as of this writing):
  * kill_events / damage_events -> ``_ArrowDayChunkedEntityPipeline`` helper, :99
    (kill_events / damage_events both extend ``_ArrowDayBatchEntityPipeline``,
    itself a subclass of ``_ArrowDayChunkedEntityPipeline``)
  * bomb_events    -> ``_ArrowBackedEntityPipeline`` helper, :595
  * player_states  -> ``PlayerStatesDuckDBPipeline``, now on the ``_ArrowDayChunkedEntityPipeline`` helper
  * match_metadata -> ``MatchMetadataDuckDBPipeline`` own helper copy, :2095

FIXTURES: tiny (2-3 row), fully synthetic, single-map, local-filesystem Delta
tables written via the real ``deltalake`` package -- never a real table,
never real player_states data. Everything here runs fully offline: no Spark,
no live MinIO/S3, no live Postgres, no Docker, no Trino. ``map_name_repair``
is explicitly disabled via config (see ``duckdb_golden_helpers.make_local_config``)
because the real implementation attempts a Postgres connection when enabled;
that override is the only way to keep match_metadata's characterization
offline and is documented there.

KEY DISCOVERED BEHAVIOR (this is itself part of what we're characterizing):
``run(write_output=False)`` ALWAYS returns a 0-row Arrow table (a internal
``.slice(0, 0)`` / ``LIMIT 0`` schema preview) for every one of these
pipelines, REGARDLESS of the write_output flag -- the real transformed row
COUNT lives in ``pipeline.stats["silver_record_count"]`` (and, for bomb_events,
the three per-split counts in ``pipeline.stats``), and the real row *content*
is only observable by materializing a write. So each golden here:
  1. Calls ``run(write_output=False)`` once (the literal AC1/AC2 call) and pins
     the returned (0-row) schema + ``pipeline.stats`` counts.
  2. Separately calls ``run(write_output=True, output_path=<local tmp dir>)``
     on a FRESH pipeline instance against the SAME fixture, reads the written
     LOCAL tmp Delta table(s) back, and pins a sha256 content hash of the
     sorted rows -- this is what actually protects the transform logic through
     the run()-dedup refactor.
"""

from __future__ import annotations

import duckdb
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import (
    BombEventsDuckDBPipeline,
    DamageEventsDuckDBPipeline,
    KillEventsDuckDBPipeline,
    MatchMetadataDuckDBPipeline,
    PlayerStatesDuckDBPipeline,
)

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_bomb_events_bronze_table,
    build_damage_events_bronze_table,
    build_kill_events_bronze_table,
    build_player_states_bronze_table,
    build_round_events_bronze_table,
    content_hash,
    make_local_config,
    read_back_sorted_rows,
    write_authoritative_player_states,
    write_bronze_table,
)


# ---------------------------------------------------------------------------
# kill_events -- _ArrowDayChunkedEntityPipeline (via _ArrowDayBatchEntityPipeline)
# ---------------------------------------------------------------------------

def test_kill_events_golden_schema_count_and_content_hash(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "kill_events", build_kill_events_bronze_table())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)

    # 1. The literal AC call: run(write_output=False).
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(con, config)
    result = pipeline.run(write_output=False)

    # Discovered behavior: always a 0-row schema preview, not a lazily-omitted
    # result -- pin both halves of that fact so a refactor that starts
    # returning real rows (or stops returning correct schema) is caught.
    assert result.num_rows == 0
    assert result.schema.names == [
        "tick", "match_id", "match_date", "round_num", "round_start_count", "game_time", "round_start_tick",
        "is_bomb_planted", "bomb_plant_tick", "bomb_time_remaining", "bomb_time_since_plant",
        "killer_name", "killer_clan_name", "killer_view_x", "killer_view_y",
        "victim_steam_id", "victim_name", "victim_clan_name", "victim_view_x", "victim_view_y",
        "assister_name", "is_headshot", "no_scope", "through_smoke", "assisted_flash",
        "attacker_blind", "penetrated_objects", "distance", "map_partition",
        "round_instance_ordinal", "is_aborted_instance", "is_post_round", "is_restored_start",
        "killer_steam_id", "assister_steam_id", "killer_team_id", "killer_team",
        "victim_team_id", "victim_team", "weapon_type_id", "weapon", "weapon_class_id",
        "weapon_class", "is_wallbang", "is_suicide", "is_team_kill", "is_knife_kill",
        "kill_type", "killer_inventory_snapshot", "victim_inventory_snapshot",
        "killer_inventory_snapshot_name", "victim_inventory_snapshot_name",
    ]
    assert pipeline.stats["bronze_record_count"] == 2
    assert pipeline.stats["silver_record_count"] == 2

    # 2. Real content hash via a fresh instance writing to a LOCAL tmp Delta dir.
    con2 = duckdb.connect(":memory:")
    pipeline2 = KillEventsDuckDBPipeline(con2, config)
    output_root = tmp_path / "silver_out"
    pipeline2.run(write_output=True, output_path=str(output_root))

    written = DeltaTable(str(output_root / "kill_events")).to_pyarrow_table()
    assert written.num_rows == 2
    rows = read_back_sorted_rows(
        output_root / "kill_events", ["tick", "killer_steam_id", "victim_steam_id"]
    )
    assert content_hash(rows) == "1421379d19f29e6dc9e7a241d7cf7d878c7f19563b034770185e60537c7cfd51"


def test_kill_events_golden_is_deterministic_across_two_runs(tmp_path):
    """Same fixture run twice end-to-end -> identical stats + content hash."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "kill_events", build_kill_events_bronze_table())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)

    def _run_once(output_dir_name: str):
        con = duckdb.connect(":memory:")
        pipeline = KillEventsDuckDBPipeline(con, config)
        output_root = tmp_path / output_dir_name
        pipeline.run(write_output=True, output_path=str(output_root))
        rows = read_back_sorted_rows(
            output_root / "kill_events", ["tick", "killer_steam_id", "victim_steam_id"]
        )
        return pipeline.stats["silver_record_count"], content_hash(rows)

    count_a, hash_a = _run_once("silver_out_a")
    count_b, hash_b = _run_once("silver_out_b")

    assert count_a == count_b == 2
    assert hash_a == hash_b


# ---------------------------------------------------------------------------
# damage_events -- _ArrowDayChunkedEntityPipeline (via _ArrowDayBatchEntityPipeline)
# ---------------------------------------------------------------------------

def test_damage_events_golden_schema_count_and_content_hash(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "damage_events", build_damage_events_bronze_table())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, config)
    result = pipeline.run(write_output=False)

    assert result.num_rows == 0
    assert result.schema.names == [
        "tick", "match_id", "match_date", "round_num", "round_start_count", "game_time", "round_start_tick",
        "attacker_name", "attacker_clan_name", "victim_steam_id", "victim_name",
        "victim_clan_name", "weapon_type", "weapon_class", "hit_group", "armor_damage",
        "health_remaining", "armor_remaining", "is_bomb_planted", "bomb_plant_tick",
        "bomb_time_remaining", "bomb_time_since_plant", "map_partition",
        "round_instance_ordinal", "is_aborted_instance", "is_post_round", "is_restored_start",
        "attacker_steam_id", "health_damage", "attacker_team_id", "attacker_team",
        "victim_team_id", "victim_team", "hit_group_name", "weapon", "weapon_class_name",
        "is_team_damage", "is_self_damage", "is_world_damage",
    ]
    assert pipeline.stats["bronze_record_count"] == 2
    assert pipeline.stats["silver_record_count"] == 2

    con2 = duckdb.connect(":memory:")
    pipeline2 = DamageEventsDuckDBPipeline(con2, config)
    output_root = tmp_path / "silver_out"
    pipeline2.run(write_output=True, output_path=str(output_root))

    written = DeltaTable(str(output_root / "damage_events")).to_pyarrow_table()
    assert written.num_rows == 2
    rows = read_back_sorted_rows(
        output_root / "damage_events", ["tick", "attacker_steam_id", "victim_steam_id"]
    )
    assert content_hash(rows) == "2307d47b6a66f7c8f94de7415119aed69a329cdbd3bc8da7cd5cb95c51cf3cf1"


# ---------------------------------------------------------------------------
# player_states (PlayerStatesDuckDBPipeline)
# ---------------------------------------------------------------------------

def test_player_states_golden_schema_count_and_content_hash(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "player_states", build_player_states_bronze_table())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    pipeline = PlayerStatesDuckDBPipeline(con, config)
    result = pipeline.run(write_output=False)

    assert result.num_rows == 0
    # Discovered behavior: is_scoped / is_planting / is_defusing are DROPPED
    # from the silver output entirely (excluded, never re-added) -- pinned
    # here so a future refactor that changes this is a visible, deliberate
    # decision rather than a silent regression.
    assert result.schema.names == [
        "match_id", "map_partition", "match_date", "round_num", "tick", "game_time",
        "steam_id_64", "player_name", "clan_name", "health", "armor", "money",
        "equipment_value", "view_x", "view_y", "is_alive", "is_ducking",
        "action_status", "source_system", "pipeline_version", "pipeline_environment",
        "round_start_tick", "round_instance_ordinal", "is_aborted_instance", "is_post_round", "is_restored_start",
        "team_id", "team", "inventory", "is_non_player",
    ]
    assert "is_scoped" not in result.schema.names
    assert "is_planting" not in result.schema.names
    assert "is_defusing" not in result.schema.names
    assert pipeline.stats["bronze_record_count"] == 2
    assert pipeline.stats["silver_record_count"] == 2

    con2 = duckdb.connect(":memory:")
    pipeline2 = PlayerStatesDuckDBPipeline(con2, config)
    output_root = tmp_path / "silver_out"
    pipeline2.run(write_output=True, output_path=str(output_root))

    written = DeltaTable(str(output_root / "player_states")).to_pyarrow_table()
    assert written.num_rows == 2
    rows = read_back_sorted_rows(output_root / "player_states", ["tick", "steam_id_64"])
    assert content_hash(rows) == "02d8d6647323d78eb6560ab5906dcacccc1c88d6508dac71cdbd93a40bb60f6f"


# ---------------------------------------------------------------------------
# match_metadata -- own helper copy (MatchMetadataDuckDBPipeline)
# ---------------------------------------------------------------------------

def test_match_metadata_golden_schema_count_and_content_hash(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", build_round_events_bronze_table())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    pipeline = MatchMetadataDuckDBPipeline(con, config)
    result = pipeline.run(write_output=False)

    assert result.num_rows == 0
    assert result.schema.names == [
        "match_id", "map_partition", "match_date", "map_name", "match_key",
        "match_date_key", "match_datetime", "event_key", "event_name", "team1_key",
        "team2_key", "team1_name", "team2_name", "team1_hltv_id", "team2_hltv_id",
        "ingest_date", "live_start_tick", "tick_base_reset",
        "transformation_timestamp", "pipeline_version", "pipeline_environment",
    ]
    assert pipeline.stats["bronze_record_count"] == 2
    # Discovered behavior: 2 bronze rows for the same (match_id, map_partition)
    # dedup down to exactly 1 silver row (highest round_num wins the tiebreak).
    assert pipeline.stats["silver_record_count"] == 1

    con2 = duckdb.connect(":memory:")
    pipeline2 = MatchMetadataDuckDBPipeline(con2, config)
    output_root = tmp_path / "silver_out"
    pipeline2.run(write_output=True, output_path=str(output_root))

    written = DeltaTable(str(output_root / "match_metadata")).to_pyarrow_table()
    assert written.num_rows == 1
    # Drop the non-deterministic transformation_timestamp column before hashing.
    stable_rows = [
        {k: v for k, v in row.items() if k != "transformation_timestamp"}
        for row in read_back_sorted_rows(output_root / "match_metadata", ["match_id", "map_partition"])
    ]
    assert content_hash(stable_rows) == "43546c1c7e588b85d2957b6854e7995735acfb8b002a31e2d466ea0928dd7ee2"


# ---------------------------------------------------------------------------
# bomb_events -- _ArrowBackedEntityPipeline, 3-table split (T0.2)
# ---------------------------------------------------------------------------

def test_bomb_events_golden_three_way_split_stats(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "bomb_events", build_bomb_events_bronze_table())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    pipeline = BombEventsDuckDBPipeline(con, config)
    result = pipeline.run(write_output=False)

    assert result.num_rows == 0

    # T0.2: event_type partitioning + per-table stats keys.
    # Fixture: plant_start + plant -> bomb_plant_events (2); defuse -> bomb_defuses (1);
    # no pickup/drop rows -> bomb_pickup_drop_events (0, genuinely-empty split).
    assert pipeline.stats["bomb_pickup_drop_events"] == 0
    assert pipeline.stats["bomb_plant_events"] == 2
    assert pipeline.stats["bomb_defuses"] == 1
    assert pipeline.stats["silver_record_count"] == 3
    assert pipeline.stats["bronze_record_count"] == 3


def test_bomb_events_golden_split_table_content_hashes(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "bomb_events", build_bomb_events_bronze_table())
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    pipeline = BombEventsDuckDBPipeline(con, config)
    output_root = tmp_path / "silver_out"
    pipeline.run(write_output=True, output_path=str(output_root))

    plant_events_rows = read_back_sorted_rows(
        output_root / "bomb_plant_events", ["tick", "player_steam_id", "event_type"]
    )
    defuses_rows = read_back_sorted_rows(
        output_root / "bomb_defuses", ["tick", "player_steam_id", "event_type"]
    )
    # bomb_pickup_drop_events: no rows matched -> nothing was written at all
    # (BombEventsDuckDBPipeline only calls _write_split_table when count > 0).
    assert not (output_root / "bomb_pickup_drop_events").exists()

    assert len(plant_events_rows) == 2
    assert len(defuses_rows) == 1
    assert content_hash(plant_events_rows) == "5b414b50249f47ee0c6dd80e6764f7c95b339b7e94a05ad6b1c14af3a2039991"
    assert content_hash(defuses_rows) == "441f049a0b89b6a63e30b58c3935fd1b110d5d65246d5667eee55edc88c566ec"
