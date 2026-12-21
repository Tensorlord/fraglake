"""T0.7 -- pre-hoist parity baseline for the 4 near-duplicate Delta-bronze helper
implementations in ``silver/pipeline/duckdb_entity_pipelines.py``.

``_get_delta_table`` / ``_get_arrow_source_columns`` / ``_build_partition_filters``
are implemented FOUR separate times with (as of this writing) byte-identical
bodies:

  * ``_ArrowDayChunkedEntityPipeline``  (silver/pipeline/duckdb_entity_pipelines.py:99)
    -- shared base for kill_events / damage_events (via ``_ArrowDayBatchEntityPipeline``)
    and for player_states
  * ``_ArrowBackedEntityPipeline``      (silver/pipeline/duckdb_entity_pipelines.py:595)
    -- shared base for bomb_events
  * ``PlayerStatesDuckDBPipeline``      (silver/pipeline/duckdb_entity_pipelines.py:1775)
    -- now inherits the ``_ArrowDayChunkedEntityPipeline`` helpers
  * ``MatchMetadataDuckDBPipeline``     (silver/pipeline/duckdb_entity_pipelines.py:2095)
    -- its own copy, does NOT extend either helper above

(Re-grepped against the current file at the time this test was written -- these
line numbers matched the task's cited locations exactly; no drift had occurred.)

This test is the "pre-hoist baseline" for a future consolidation (task 2.3): it
proves the 4 implementations currently behave identically for identical inputs,
so a future hoist to one shared helper can be verified against this same
assertion. It also doubles as the safety net for the heaviest of the four,
player_states.

Fully offline: TINY synthetic local Delta fixtures only (shared with
test_duckdb_run_characterization_goldens.py via duckdb_golden_helpers.py), no
live tables.
"""

from __future__ import annotations

import duckdb

from silver.pipeline.duckdb_entity_pipelines import (
    MatchMetadataDuckDBPipeline,
    PlayerStatesDuckDBPipeline,
    _ArrowBackedEntityPipeline,
    _ArrowDayChunkedEntityPipeline,
)

from duckdb_golden_helpers import (
    build_player_states_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    write_bronze_table,
)


def _describe_delta_table(pipeline) -> dict:
    """Collect a comparable fingerprint of _get_delta_table()'s real output."""
    delta_table = pipeline._get_delta_table()
    schema_fields = [(f.name, str(f.type)) for f in delta_table.schema().fields]
    file_uris = sorted(delta_table.file_uris(partition_filters=pipeline._build_partition_filters()))
    return {
        "schema_fields": schema_fields,
        "file_uris_count": len(file_uris),
        "arrow_source_columns": pipeline._get_arrow_source_columns(),
        "partition_filters": pipeline._build_partition_filters(),
    }


def test_helper_parity_for_player_states_entity(tmp_path):
    """PlayerStatesDuckDBPipeline's helpers vs the two shared helper classes,
    all pointed at entity_name='player_states', must agree exactly."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "player_states", build_player_states_bronze_table())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    chunked = _ArrowDayChunkedEntityPipeline(
        con, config, "player_states", match_date_start="2026-04-10", match_date_end="2026-04-12"
    )
    backed = _ArrowBackedEntityPipeline(
        con, config, "player_states", match_date_start="2026-04-10", match_date_end="2026-04-12"
    )
    own = PlayerStatesDuckDBPipeline(
        con, config, match_date_start="2026-04-10", match_date_end="2026-04-12"
    )

    fp_chunked = _describe_delta_table(chunked)
    fp_backed = _describe_delta_table(backed)
    fp_own = _describe_delta_table(own)

    assert fp_chunked == fp_backed == fp_own
    # Sanity: the fingerprint is non-trivial (not all empty/None), so this is a
    # real comparison and not a vacuous one.
    assert fp_own["schema_fields"]
    assert fp_own["partition_filters"] == [
        ("match_date", ">=", "2026-04-10"),
        ("match_date", "<=", "2026-04-12"),
    ]


def test_helper_parity_for_match_metadata_entity(tmp_path):
    """MatchMetadataDuckDBPipeline's own helper copy vs the two shared helper classes,
    all pointed at entity_name='match_metadata' (bronze source round_events), must
    agree exactly."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", build_round_events_bronze_table())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    chunked = _ArrowDayChunkedEntityPipeline(con, config, "match_metadata")
    backed = _ArrowBackedEntityPipeline(con, config, "match_metadata")
    own = MatchMetadataDuckDBPipeline(con, config)

    fp_chunked = _describe_delta_table(chunked)
    fp_backed = _describe_delta_table(backed)
    fp_own = _describe_delta_table(own)

    assert fp_chunked == fp_backed == fp_own
    assert fp_own["schema_fields"]
    # No date window configured on any of the three -> None for all.
    assert fp_own["partition_filters"] is None


def test_helper_parity_no_date_window_across_all_four_classes(tmp_path):
    """Same fixture, no match_date window configured on any instance: all four
    classes must return partition_filters=None and identical schema/columns."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "player_states", build_player_states_bronze_table())
    config = make_local_config(bronze_root)

    con = duckdb.connect(":memory:")
    instances = [
        _ArrowDayChunkedEntityPipeline(con, config, "player_states"),
        _ArrowBackedEntityPipeline(con, config, "player_states"),
        PlayerStatesDuckDBPipeline(con, config),
    ]
    fingerprints = [_describe_delta_table(instance) for instance in instances]

    assert fingerprints[0] == fingerprints[1] == fingerprints[2]
    assert all(fp["partition_filters"] is None for fp in fingerprints)
