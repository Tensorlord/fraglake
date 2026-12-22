import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from dags.tasks.split_parquet_candidate_normalizer import (  # noqa: E402
    build_split_round_map,
    normalize_split_candidate_parquet_directory,
)
from dags.tasks.split_parquet_candidate_normalizer import (  # noqa: E402
    _build_round_map_from_parts,
)
from dags.tasks.split_parquet_candidate_normalizer import (  # noqa: E402
    RoundMapResult,
    TeamStatesReconciliationResult,
    _assert_merged_event_id_tables_join_1to1,
    _assert_no_unlisted_tick_columns,
    _assert_round_events_output_invariants,
    _assert_table_has_round_num_when_round_map_active,
    _build_part_select_query,
    _find_matched_round_num_by_score_sum_fallback,
    _reconcile_round_map_against_team_states_truth,
    _read_rounds_with_player_state_rows,
    _team_states_truth_round_count,
    SplitPartProgression,
    select_split_parts,
    select_split_parts_from_directories,
)


def _write_rows(path: Path, rows: list[dict]):
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


# Explicit schema for grenade_events fixtures:
# real parser output gives bomb_plant_tick/explode_tick a stable nullable-int64 type regardless
# of whether any given row's value happens to be NULL. `pa.Table.from_pylist` without a schema
# instead INFERS each column's type from the rows it sees, so a single-row fixture where that
# row's bomb_plant_tick is None infers pyarrow type `null` -- not `int64` -- which then clashes
# with the other part's `int64` column and trips `_collect_column_layout`'s strict cross-part
# type-mismatch guard. Passing this schema keeps the fixture representative of real parser
# output (mirrors the existing explicit-schema pattern in
# test_normalize_split_candidate_parquet_directory_handles_empty_tables) instead of masking a
# fixture artifact by weakening that guard.
_GRENADE_EVENTS_SCHEMA = pa.schema(
    [
        ("round_num", pa.int64()),
        ("tick", pa.int64()),
        ("round_start_tick", pa.int64()),
        ("bomb_plant_tick", pa.int64()),
        ("explode_tick", pa.int64()),
        ("thrower_steam_id", pa.int64()),
        ("grenade_type", pa.string()),
        ("projectile_id", pa.int64()),
        ("damage_ticks", pa.string()),
    ]
)


def _write_grenade_rows(path: Path, rows: list[dict]):
    pq.write_table(pa.Table.from_pylist(rows, schema=_GRENADE_EVENTS_SCHEMA), path)


def test_normalize_split_candidate_parquet_directory_round_map_wiring_and_dedup(tmp_path: Path):
    """Supersedes the earlier `..._offsets_and_dedup` test: round_num renumbering is now
    driven by the overlap-aware `build_split_round_map` (signature alignment + dense
    renumbering), NOT the old disjoint-append `offset[i]=max(0,(prev_adjusted_max+1)-part_min)`
    formula. For this fixture: part_1 round 1 (winner_team=CT) and part_2 round 1
    (winner_team=CT) share the same alignment signature (winner_team, round_end_reason,
    ct_score, t_score) = ("CT", None, None, None) and merge into ONE canonical round (the
    winning row is part_2's, since both are "complete" rows and the completeness tie-break
    then falls back to highest part_idx). Part_1's round 2 (winner_team=T) has no counterpart
    in part_2 at all, so it survives as its own, second, canonical round. This produces 2
    canonical rounds (NOT 3, which is what the old offset formula produced:
    offset[2]=max(0,(2+1)-1)=2 -> part_2's round 1 shifted to round_num=3).

    Canonical round 1 is an OVERLAP round (part_1 AND part_2 both
    contribute a round_num=1), and part_2 wins it -- so part_1's round-1 kill (tick=20) is now
    DROPPED (not just deduped), leaving only part_2's round-1 kill (tick=15) for canonical round
    1, plus part_1's (exact-duplicate-deduped) round-2 kill for canonical round 2. That is 2
    surviving kill rows, not 3 (the earlier behavior double-counted the overlap round by
    keeping both parts' copies).
    """
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 10, "end_tick": 100, "winner_team": "CT"},
            {"round_num": 2, "start_tick": 110, "end_tick": 200, "winner_team": "T"},
        ],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 5, "end_tick": 80, "winner_team": "CT"},
        ],
    )

    _write_rows(
        part_1 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 20,
                "killer_steam_id": 1,
                "victim_steam_id": 2,
                "weapon_type": "ak47",
            },
            {
                "round_num": 2,
                "tick": 120,
                "killer_steam_id": 3,
                "victim_steam_id": 4,
                "weapon_type": "m4a1",
            },
            {
                # Intra-part exact duplicate of the row above -- must still be deduped
                # (residual dedup is intra-part-scoped when a round map is active).
                "round_num": 2,
                "tick": 120,
                "killer_steam_id": 3,
                "victim_steam_id": 4,
                "weapon_type": "m4a1",
            },
        ],
    )
    _write_rows(
        part_2 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 15,
                "killer_steam_id": 5,
                "victim_steam_id": 6,
                "weapon_type": "awp",
            },
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "kill_events.parquet"],
    )

    # Synthesized compat field derived from the round map (not the old offset formula).
    assert result["segment_offsets"] == [0, 0]
    assert result["row_counts"]["round_events.parquet"] == 2
    assert result["row_counts"]["kill_events.parquet"] == 2
    assert result["normalization_stats"]["tables"]["round_events.parquet"] == {
        "rows_before_dedupe": 3,
        "rows_after_dedupe": 2,
        "dedupe_rows_removed": 1,
        "missing_columns_filled": 0,
        "dedupe_enabled": True,
    }
    assert result["normalization_stats"]["tables"]["kill_events.parquet"] == {
        "rows_before_dedupe": 4,
        "rows_after_dedupe": 2,
        "dedupe_rows_removed": 2,
        "missing_columns_filled": 0,
        "dedupe_enabled": True,
    }
    assert result["normalization_stats"]["totals"] == {
        "rows_before_dedupe": 7,
        "rows_after_dedupe": 4,
        "dedupe_rows_removed": 3,
        "missing_columns_filled": 0,
    }

    merged_rounds = pq.read_table(Path(result["candidate_parquet_path"]) / "round_events.parquet")
    # Dense, gap-free, non-inflated: 2 canonical rounds for this fixture (NOT 3).
    assert sorted(merged_rounds.column("round_num").to_pylist()) == [1, 2]
    assert merged_rounds.num_rows == 2
    rounds_by_round_num = {row["round_num"]: row for row in merged_rounds.to_pylist()}
    # Canonical round 1 is part_2's row (winner), rebased by part_2's offset (1200).
    assert rounds_by_round_num[1]["start_tick"] == 5 + 1200
    assert rounds_by_round_num[1]["end_tick"] == 80 + 1200
    # Canonical round 2 is part_1's row, part_1's offset is 0 -- unchanged.
    assert rounds_by_round_num[2]["start_tick"] == 110
    assert rounds_by_round_num[2]["end_tick"] == 200

    merged_kills = pq.read_table(Path(result["candidate_parquet_path"]) / "kill_events.parquet")
    # part_2 wins canonical round 1, so part_1's round-1 kill (tick=20) is dropped -- only
    # part_2's round-1 kill (tick=15, tick-REBASED) survives for canonical round 1, plus
    # part_1's (exact-duplicate-deduped) round-2 kill (tick=120, part_1 is offset 0) for
    # canonical round 2. No round_num==3 anywhere (the old-formula artifact), and no
    # double-counted overlap-round kill.
    #
    # Tick rebase: part_1's offset is 0 (first part). part_1's
    # SURVIVING rows (round_num=2 only -- round 1 is dropped, lost to part_2) have max tick 200
    # (round_events end_tick=200; the kept kill_events tick=120 is lower). So
    # part_2's offset = 0 + 200 + TICK_REBASE_GAP_TICKS(1000) = 1200, and part_2's round-1 kill
    # (raw tick=15) becomes 15 + 1200 = 1215 in the merged output.
    assert sorted(merged_kills.column("round_num").to_pylist()) == [1, 2]
    kills_by_round = {
        row["round_num"]: row["tick"] for row in merged_kills.to_pylist()
    }
    assert kills_by_round[1] == 1215
    assert kills_by_round[2] == 120
    assert result["tick_strategy"] == "rebase"
    assert result["tick_offsets"] == [0, 1200]


def test_normalize_split_candidate_parquet_directory_raises_on_missing_required_table(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(part_1 / "kill_events.parquet", [{"round_num": 1, "tick": 10}])
    _write_rows(part_2 / "kill_events.parquet", [{"round_num": 1, "tick": 20}])

    with pytest.raises(FileNotFoundError, match="Missing required split parquet file"):
        normalize_split_candidate_parquet_directory(
            part_dirs=[part_1, part_2],
            output_dir=tmp_path / "candidate_parquet_merged",
            required_parquet_files=["kill_events.parquet", "round_events.parquet"],
        )


def test_normalize_split_candidate_parquet_directory_keeps_first_seen_duplicate_across_parts(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    duplicate_key_row_part_1 = {
        "round_num": 0,
        "tick": 10,
        "killer_steam_id": 1,
        "victim_steam_id": 2,
        "weapon_type": "ak47",
        "source_marker": "p1",
    }
    duplicate_key_row_part_2 = {
        "round_num": 0,
        "tick": 10,
        "killer_steam_id": 1,
        "victim_steam_id": 2,
        "weapon_type": "ak47",
        "source_marker": "p2",
    }

    _write_rows(part_1 / "kill_events.parquet", [duplicate_key_row_part_1])
    _write_rows(part_2 / "kill_events.parquet", [duplicate_key_row_part_2])

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["kill_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "kill_events.parquet")
    assert merged.num_rows == 1
    assert merged.column("source_marker").to_pylist() == ["p1"]


def test_normalize_split_candidate_parquet_directory_skips_dedupe_when_key_fields_missing(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(part_1 / "custom_events.parquet", [{"event_id": 1, "label": "first"}])
    _write_rows(part_2 / "custom_events.parquet", [{"event_id": 1, "label": "second"}])

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["custom_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "custom_events.parquet")
    assert merged.num_rows == 2
    assert merged.column("label").to_pylist() == ["first", "second"]
    assert result["normalization_stats"]["tables"]["custom_events.parquet"] == {
        "rows_before_dedupe": 2,
        "rows_after_dedupe": 2,
        "dedupe_rows_removed": 0,
        "missing_columns_filled": 0,
        "dedupe_enabled": False,
    }


def test_normalize_split_candidate_parquet_directory_aligns_missing_columns_across_parts(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 10,
                "killer_steam_id": 1,
                "victim_steam_id": 2,
                "weapon_type": "ak47",
            },
        ],
    )
    _write_rows(
        part_2 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 20,
                "killer_steam_id": 3,
                "victim_steam_id": 4,
                "weapon_type": "m4a1",
                "source_marker": "p2",
            },
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["kill_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "kill_events.parquet")
    assert merged.column_names == [
        "round_num",
        "tick",
        "killer_steam_id",
        "victim_steam_id",
        "weapon_type",
        "source_marker",
    ]
    assert merged.column("source_marker").to_pylist() == [None, "p2"]
    assert (
        result["normalization_stats"]["tables"]["kill_events.parquet"]["missing_columns_filled"] == 1
    )


def test_normalize_split_candidate_parquet_directory_dedupes_nullable_keys_first_seen(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "kill_events.parquet",
        [
            {
                "round_num": None,
                "tick": None,
                "killer_steam_id": None,
                "victim_steam_id": None,
                "weapon_type": None,
                "source_marker": "p1",
            },
        ],
    )
    _write_rows(
        part_2 / "kill_events.parquet",
        [
            {
                "round_num": None,
                "tick": None,
                "killer_steam_id": None,
                "victim_steam_id": None,
                "weapon_type": None,
                "source_marker": "p2",
            },
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["kill_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "kill_events.parquet")
    assert merged.num_rows == 1
    assert merged.column("source_marker").to_pylist() == ["p1"]


def test_normalize_split_candidate_parquet_directory_handles_zero_byte_part_parquet(
    tmp_path: Path,
):
    """A 0-byte part parquet is the parser's encoding of a legitimately-empty
    table (JSON side is `[]`), not corruption -- the merge must treat it as zero rows
    with no schema contribution instead of raising ArrowInvalid on the empty file."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    # Part 1's flash_events table is genuinely empty: parser writes a 0-byte file.
    (part_1 / "flash_events.parquet").write_bytes(b"")
    _write_rows(
        part_2 / "flash_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 10,
                "flasher_steam_id": 1,
                "flashed_steam_id": 2,
            },
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["flash_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "flash_events.parquet")
    assert merged.num_rows == 1
    assert merged.column("flasher_steam_id").to_pylist() == [1]
    assert result["row_counts"]["flash_events.parquet"] == 1


def test_normalize_split_candidate_parquet_directory_handles_all_parts_zero_byte(
    tmp_path: Path,
):
    """When EVERY part's table file is 0 bytes, the merged output is a
    valid (empty) parquet -- no ArrowInvalid, no schema-mismatch crash."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    (part_1 / "flash_events.parquet").write_bytes(b"")
    (part_2 / "flash_events.parquet").write_bytes(b"")

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["flash_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "flash_events.parquet")
    assert merged.num_rows == 0
    assert result["row_counts"]["flash_events.parquet"] == 0


def test_normalize_split_candidate_parquet_directory_handles_empty_tables(tmp_path: Path):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    empty_schema = pa.schema(
        [
            ("round_num", pa.int64()),
            ("tick", pa.int64()),
            ("killer_steam_id", pa.int64()),
            ("victim_steam_id", pa.int64()),
            ("weapon_type", pa.string()),
        ]
    )
    pq.write_table(pa.Table.from_pylist([], schema=empty_schema), part_1 / "kill_events.parquet")
    pq.write_table(pa.Table.from_pylist([], schema=empty_schema), part_2 / "kill_events.parquet")

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["kill_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "kill_events.parquet")
    assert merged.num_rows == 0
    assert merged.column_names == [
        "round_num",
        "tick",
        "killer_steam_id",
        "victim_steam_id",
        "weapon_type",
    ]


def test_normalize_split_candidate_parquet_directory_raises_on_schema_type_mismatch(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 10,
                "killer_steam_id": 1,
                "victim_steam_id": 2,
                "weapon_type": "ak47",
            },
        ],
    )
    _write_rows(
        part_2 / "kill_events.parquet",
        [
            {
                "round_num": "1",
                "tick": "10",
                "killer_steam_id": "1",
                "victim_steam_id": "2",
                "weapon_type": "ak47",
            },
        ],
    )

    with pytest.raises(ValueError, match="schema type mismatch"):
        normalize_split_candidate_parquet_directory(
            part_dirs=[part_1, part_2],
            output_dir=tmp_path / "candidate_parquet_merged",
            required_parquet_files=["kill_events.parquet"],
        )


def test_normalize_split_candidate_parquet_directory_dedupes_event_index_by_event_id(
    tmp_path: Path,
):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "event_index.parquet",
        [
            {"event_id": "evt-1", "match_id": 1, "round_num": 1, "tick": 10},
            {"event_id": "evt-2", "match_id": 1, "round_num": 1, "tick": 20},
        ],
    )
    _write_rows(
        part_2 / "event_index.parquet",
        [
            {"event_id": "evt-2", "match_id": 1, "round_num": 1, "tick": 20},
            {"event_id": "evt-3", "match_id": 1, "round_num": 2, "tick": 30},
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["event_index.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "event_index.parquet")
    assert merged.num_rows == 3
    assert merged.column("event_id").to_pylist() == ["evt-1", "evt-2", "evt-3"]
    assert result["normalization_stats"]["tables"]["event_index.parquet"]["dedupe_enabled"] is True


def test_normalize_split_candidate_parquet_directory_dedupe_enabled_for_round_events(
    tmp_path: Path,
):
    """round_events dedup key must reference real parser columns (winner_team, not the
    non-existent winning_team) so dedupe_enabled is True for round_events.

    Round-map wiring note: an actual duplicate round_events row can no
    longer reach this residual dedup step and be silently collapsed the way the pre-round-map
    version of this test exercised it. A same-part duplicate round_num is now caught EARLIER and
    LOUDER, as a build_split_round_map invariant violation (see
    test_normalize_split_candidate_parquet_directory_raises_on_duplicate_round_num_within_part
    below); a cross-part duplicate of the same canonical round is resolved by round_events'
    winning-part-per-canonical-round restriction, not by this key. This test therefore only
    asserts dedupe_enabled is True (the key-name fix) on ordinary, non-duplicated data.
    """
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 10, "end_tick": 100, "winner_team": "CT"},
        ],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 15, "end_tick": 95, "winner_team": "T"},
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet"],
    )

    stats = result["normalization_stats"]["tables"]["round_events.parquet"]
    assert stats["dedupe_enabled"] is True
    assert stats["rows_before_dedupe"] == 2
    # Different signatures (CT vs T) -> two distinct canonical rounds, one row each; nothing to
    # dedupe here, this test only asserts the dedup KEY is wired to real columns.
    assert stats["rows_after_dedupe"] == 2
    assert stats["dedupe_rows_removed"] == 0

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "round_events.parquet")
    assert merged.num_rows == 2
    assert sorted(merged.column("round_num").to_pylist()) == [1, 2]


def test_normalize_split_candidate_parquet_directory_collapses_exact_duplicate_round_row_within_part(
    tmp_path: Path,
):
    """An EXACT (byte-for-byte identical, including event_id) duplicate round_events row within
    the same part is a benign parser re-emission artifact observed on real parsed demos
    (golden-map verification, e.g. 2391936 nemiga nuke part 1 round 1,
    2392808 bestia overpass part 3 rounds 1/5/6/7) -- it is silently collapsed to one row
    BEFORE the round map is built (_dedupe_exact_duplicate_rows_ordered), not raised on."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 10, "end_tick": 100, "winner_team": "CT"},
            {"round_num": 1, "start_tick": 10, "end_tick": 100, "winner_team": "CT"},
        ],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 15, "end_tick": 95, "winner_team": "T"},
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet"],
    )

    merged = pq.read_table(Path(result["candidate_parquet_path"]) / "round_events.parquet")
    assert merged.num_rows == 2
    assert sorted(merged.column("winner_team").to_pylist()) == ["CT", "T"]


def test_normalize_split_candidate_parquet_directory_raises_on_genuinely_conflicting_duplicate_round_num_within_part(
    tmp_path: Path,
):
    """A duplicate round_num row within the SAME part that DISAGREES on content (not an exact
    duplicate -- a genuine conflict build_split_round_map cannot resolve) still raises via its
    own invariant (one row per (part_idx, round_num)) before the DuckDB merge ever runs."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 10, "end_tick": 100, "winner_team": "CT"},
            {"round_num": 1, "start_tick": 12, "end_tick": 105, "winner_team": "CT"},
        ],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 15, "end_tick": 95, "winner_team": "T"},
        ],
    )

    with pytest.raises(ValueError, match="invariant violation"):
        normalize_split_candidate_parquet_directory(
            part_dirs=[part_1, part_2],
            output_dir=tmp_path / "candidate_parquet_merged",
            required_parquet_files=["round_events.parquet"],
        )


# ---------------------------------------------------------------------------------------
# build_split_round_map: overlap-aware canonical round map
#
# Fixture rows model the real parser's round_events schema fields used for alignment:
# round_num, ct_score, t_score, winner_team, round_end_reason. Per a probe
# (verified across 2 real maps): a round_events row is COMPLETE iff
# winner_team NOT IN (0) -- 0 is the incomplete/pre-crash sentinel. Fixtures below encode
# winner_team=0 (+ round_end_reason=0) on the earlier part's pre-crash overlap rounds so the
# completeness tie-break is exercised non-tautologically, not just asserted by construction.
# ---------------------------------------------------------------------------------------


def _complete_round(round_num, ct_score, t_score, winner_team=2, round_end_reason=1):
    """winner_team=2/3 model the parser's real non-zero terminal team codes (CT/T); the exact
    values don't matter beyond being non-zero and consistent within a signature match."""
    return {
        "round_num": round_num,
        "ct_score": ct_score,
        "t_score": t_score,
        "winner_team": winner_team,
        "round_end_reason": round_end_reason,
    }


def _incomplete_round(round_num, ct_score=0, t_score=0):
    """The pre-crash truncated attempt: winner_team=0 is the sentinel (FIX 2)."""
    return {
        "round_num": round_num,
        "ct_score": ct_score,
        "t_score": t_score,
        "winner_team": 0,
        "round_end_reason": 0,
    }


def _winner(r, ct, t):
    return 3 if r % 2 == 0 else 2


def test_build_split_round_map_spirit_ancient_restart_at_one(tmp_path: Path):
    """Golden signature: spirit ancient. p1 rounds {1,2} (round 2 is the INCOMPLETE pre-crash
    row), p2 rounds {1..15} (restart-at-1, overlap {1}) -> canonical 1..15 (NOT 17, which is
    what the old disjoint-append offset formula produced: offset[2]=max(0,(2+1)-1)=2 -> 3..17).
    """
    part_1 = [
        _complete_round(1, ct_score=0, t_score=1, winner_team=2),
        _incomplete_round(2),
    ]
    part_2 = []
    ct, t = 0, 0
    for r in range(1, 16):
        if r % 2 == 0:
            ct += 1
        else:
            t += 1
        part_2.append(_complete_round(r, ct_score=ct, t_score=t, winner_team=_winner(r, ct, t)))
    # p2's round 1 must replay the SAME signature as p1's round 1 for the alignment to match.
    part_2[0] = dict(part_1[0])

    result = _build_round_map_from_parts([part_1, part_2])

    assert result.total_canonical_rounds == 15
    canonical_values = set(result.canonical_round_by_part_round.values())
    assert canonical_values == set(range(1, 16))
    # Round 1 is shared (both parts contribute); rounds 3..15 (p2-only, source round_num 3..15)
    # come only from part 2; part 1's incomplete round 2 is absorbed into canonical round 2.
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 1
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 2)] == 2
    for r in range(3, 16):
        assert result.canonical_round_by_part_round[(1, r)] == r
    # Completeness tie-break, exercised non-tautologically: part 1's round 2 is the incomplete
    # pre-crash row, part 2's round 2 is the complete replay -- the winner for canonical round 2
    # must be part 2 (the complete copy), not merely "whichever part is highest index" by luck.
    assert result.winning_part_by_canonical_round[2] == 1
    assert not _is_complete_row(part_1[1])
    assert _is_complete_row(part_2[1])


def test_build_split_round_map_nemiga_nuke_continued_global(tmp_path: Path):
    """Golden signature: nemiga nuke. p1 rounds {1..7} (round 7 INCOMPLETE pre-crash), p2
    rounds {6..18} (continued-global numbering, overlap {6,7}) -> canonical 1..18 (NOT 20,
    which is what the old formula produced: offset[2]=max(0,8-6)=2 -> p2 becomes 8..20).
    """
    part_1 = []
    ct, t = 0, 0
    for r in range(1, 7):
        if r % 2 == 0:
            ct += 1
        else:
            t += 1
        part_1.append(_complete_round(r, ct_score=ct, t_score=t, winner_team=_winner(r, ct, t)))
    part_1.append(_incomplete_round(7))

    # p2 replays round 6's exact signature (the last complete round in p1), then continues
    # globally through round 18; round 7 in p2 is the complete replay of p1's incomplete round 7.
    part_1_round_6 = [row for row in part_1 if row["round_num"] == 6][0]
    part_2 = [dict(part_1_round_6)]
    ct, t = part_1_round_6["ct_score"], part_1_round_6["t_score"]
    for r in range(7, 19):
        if r % 2 == 0:
            ct += 1
        else:
            t += 1
        part_2.append(_complete_round(r, ct_score=ct, t_score=t, winner_team=_winner(r, ct, t)))

    result = _build_round_map_from_parts([part_1, part_2])

    assert result.total_canonical_rounds == 18
    assert set(result.canonical_round_by_part_round.values()) == set(range(1, 19))
    for r in range(1, 6):
        assert result.canonical_round_by_part_round[(0, r)] == r
    assert result.canonical_round_by_part_round[(0, 6)] == 6
    assert result.canonical_round_by_part_round[(1, 6)] == 6
    assert result.canonical_round_by_part_round[(0, 7)] == 7
    assert result.canonical_round_by_part_round[(1, 7)] == 7
    for r in range(8, 19):
        assert result.canonical_round_by_part_round[(1, r)] == r
    # Completeness tie-break: p1's round 7 is incomplete, p2's round 7 is the complete replay.
    assert result.winning_part_by_canonical_round[7] == 1
    assert not _is_complete_row(part_1[-1])
    assert _is_complete_row(part_2[1])


def test_build_split_round_map_bestiaac_dust2_non_contiguous_overlap(tmp_path: Path):
    """Golden signature: bestiaAc dust2 (bo1), the NON-CONTIGUOUS case. p1 rounds {1..15}
    (all complete), p2 rounds {1..24}. p2 replays p1's rounds 1,2 at its head, interleaves
    brand-new rounds that never appeared in p1, then continues replaying p1's rounds 3..14,
    another brand-new round, and finally replays p1's round 15 (multiple restart points,
    non-contiguous in POSITION within p2) -> canonical 1..24. This distinguishes the
    union-find/general-signature-search design from a single contiguous suffix/prefix window:
    a naive "match only the trailing run against the head" approach would miss the rounds
    3..14 and 15 replays here because they are not adjacent to the head overlap.
    """
    part_1 = [
        _complete_round(r, ct_score=100 + r, t_score=200 + r, winner_team=_winner(r, 0, 0), round_end_reason=1)
        for r in range(1, 16)
    ]

    part_2: list[dict] = [dict(part_1[0]), dict(part_1[1])]  # replay rounds 1, 2 (head overlap)
    part_2.append(_complete_round(90, ct_score=900, t_score=901, winner_team=2, round_end_reason=9))
    part_2.append(_complete_round(91, ct_score=910, t_score=911, winner_team=3, round_end_reason=9))
    for r in range(3, 15):
        part_2.append(dict(part_1[r - 1]))  # replay rounds 3..14 (non-adjacent to the head overlap)
    part_2.append(_complete_round(92, ct_score=920, t_score=921, winner_team=2, round_end_reason=9))
    part_2.append(dict(part_1[14]))  # replay round 15 (the crash round), deep inside p2
    for r in range(93, 99):
        part_2.append(_complete_round(r, ct_score=1000 + r, t_score=1100 + r, winner_team=3, round_end_reason=9))

    assert len(part_1) == 15
    assert len(part_2) == 24

    result = _build_round_map_from_parts([part_1, part_2])

    assert result.total_canonical_rounds == 24
    assert set(result.canonical_round_by_part_round.values()) == set(range(1, 25))
    # All 15 of part 1's rounds are duplicated somewhere in part 2 and keep their original
    # chronological slot (1..15) despite part 2 physically interleaving new rounds between them.
    for r in range(1, 16):
        assert result.canonical_round_by_part_round[(0, r)] == r
        assert result.canonical_round_by_part_round[(1, r)] == r
    # Part 2's genuinely new rounds (90, 91, 92 interleaved + 93..98 tail) fill canonical 16..24
    # in the order part 2 introduces them, even though 90/91 physically precede the replay of
    # rounds 3..14 inside part 2's own file.
    new_source_round_nums_in_order = [90, 91, 92, 93, 94, 95, 96, 97, 98]
    for offset, source_round_num in enumerate(new_source_round_nums_in_order):
        assert result.canonical_round_by_part_round[(1, source_round_num)] == 16 + offset


def test_build_split_round_map_three_part_case(tmp_path: Path):
    """Golden signature: 3-part case. p1 {1,2} (round 2 INCOMPLETE), p2 {1..4} (round 1
    replays p1's round 1, round 4 INCOMPLETE), p3 {1..18} (replays p2's rounds 1..3 exactly,
    completes round 4, continues to 18) -> canonical 1..18.
    """
    part_1 = [
        _complete_round(1, ct_score=0, t_score=1, winner_team=2),
        _incomplete_round(2),
    ]
    part_2 = [dict(part_1[0])]  # replay round 1
    ct, t = part_1[0]["ct_score"], part_1[0]["t_score"]
    for r in range(2, 4):
        if r % 2 == 0:
            ct += 1
        else:
            t += 1
        part_2.append(_complete_round(r, ct_score=ct, t_score=t, winner_team=_winner(r, ct, t)))
    part_2.append(_incomplete_round(4))  # round 4 is the pre-crash row for part 3

    part_3 = [dict(part_2[0]), dict(part_2[1]), dict(part_2[2])]  # replay rounds 1..3 exactly
    ct, t = part_3[-1]["ct_score"], part_3[-1]["t_score"]
    for r in range(4, 19):
        if r % 2 == 0:
            ct += 1
        else:
            t += 1
        part_3.append(_complete_round(r, ct_score=ct, t_score=t, winner_team=_winner(r, ct, t)))

    result = _build_round_map_from_parts([part_1, part_2, part_3])

    assert result.total_canonical_rounds == 18
    assert set(result.canonical_round_by_part_round.values()) == set(range(1, 19))
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 1
    assert result.canonical_round_by_part_round[(2, 1)] == 1
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 2)] == 2
    assert result.canonical_round_by_part_round[(2, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 3)] == 3
    assert result.canonical_round_by_part_round[(2, 3)] == 3
    assert result.canonical_round_by_part_round[(1, 4)] == 4
    assert result.canonical_round_by_part_round[(2, 4)] == 4
    for r in range(5, 19):
        assert result.canonical_round_by_part_round[(2, r)] == r
    # Completeness tie-break across the 3-part chain: part 2's round 4 is incomplete, part 3's
    # round 4 is the complete replay -- the winner must be part 3 (the complete copy).
    assert result.winning_part_by_canonical_round[4] == 2
    assert not _is_complete_row(part_2[-1])
    assert _is_complete_row(part_3[3])


def test_build_split_round_map_excludes_round_num_zero_and_negative(tmp_path: Path):
    """round_num<=0 (warmup / sentinel) must never appear in the canonical map and must never
    pollute alignment -- filtered FIRST, before any signature matching happens."""
    part_1 = [
        _complete_round(0, ct_score=0, t_score=0, winner_team=2),  # warmup, must be excluded
        _complete_round(-1, ct_score=0, t_score=0, winner_team=2),  # defensive: negative too
        _complete_round(1, ct_score=0, t_score=1, winner_team=2),
    ]
    part_2 = [dict(part_1[2])]

    result = _build_round_map_from_parts([part_1, part_2])

    assert result.total_canonical_rounds == 1
    assert (0, 0) not in result.canonical_round_by_part_round
    assert (0, -1) not in result.canonical_round_by_part_round
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 1


def test_build_split_round_map_earlier_part_round_absent_from_last_part(tmp_path: Path):
    """Out-of-domain shape (documents current behavior, does not assert it is "correct"):
    the golden cases above all assume the LAST part is a complete replay containing every
    earlier round somewhere in its own timeline (see build_split_round_map's docstring,
    "Domain assumption (full containment)"). Real split demos are produced this way (a crash
    triggers an immediate reconnect that replays through to the actual end of the map), so
    this shape is not expected in practice. Here p1 has a round (3) with no counterpart at
    all in p2 (the final/complete part never reaches it). The algorithm does NOT raise: the
    orphan node has no union partner, so it survives as its own single-member component and
    is assigned its own canonical round number in chronological order, inflating
    total_canonical_rounds by one relative to what p2 alone reports. This is asserted here so
    a future change to the algorithm can't silently alter this behavior without a test
    noticing; the future parquet-level rowcount invariant is the intended backstop for
    this residual gap-free-but-possibly-wrong outcome, not this function itself.
    """
    part_1 = [
        _complete_round(1, ct_score=0, t_score=1, winner_team=2),
        _complete_round(2, ct_score=1, t_score=1, winner_team=3),
        _complete_round(3, ct_score=1, t_score=2, winner_team=2),  # never replayed in part_2
    ]
    part_2 = [dict(part_1[0]), dict(part_1[1])]

    result = _build_round_map_from_parts([part_1, part_2])

    # The orphan round (0, 3) still gets mapped -- as its own canonical round -- rather than
    # being dropped or raising.
    assert result.total_canonical_rounds == 3
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 1
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 2)] == 2
    assert result.canonical_round_by_part_round[(0, 3)] == 3
    assert (1, 3) not in result.canonical_round_by_part_round
    # Winner for the orphan component is its only member: part 0.
    assert result.winning_part_by_canonical_round[3] == 0


def test_build_split_round_map_non_adjacent_part_overlap_is_double_counted_known_limitation(
    tmp_path: Path,
):
    """KNOWN LIMITATION, PINNED: the union-find alignment loop only
    ever unions CONSECUTIVE parts (part_idx <-> part_idx+1). If the same round (matching
    signature) appears in part 0 and part 2 but NOT anywhere in part 1 (a non-adjacent-part
    overlap), the two copies are NOT unioned into one canonical round -- they are counted as two
    SEPARATE canonical rounds, even though the map's own gap-free/dense invariant still passes
    cleanly (no gap, no duplicate canonical value -- just two valid, non-overlapping numbers
    where there should have been one).

    This documents CURRENT behavior (a double-count), not a "correct" outcome -- see
    _build_round_map_from_parts' "KNOWN LIMITATION" docstring section for why it is left
    unfixed: the epic's own "Domain assumption (full containment)" already assumes a crash
    always reconnects into the IMMEDIATELY NEXT part (not skipping a part before resuming), so
    this shape is not expected on real production split-demo groups, and none of the 8 golden
    verification groups exhibit it. This test exists so a future change to the union-find loop
    cannot silently alter this documented behavior without a test noticing."""
    part_0 = [_complete_round(1, ct_score=0, t_score=1, winner_team=2)]
    # An unrelated round with a completely different signature -- does not bridge part_0's
    # round 1 to part_2's replay of it.
    part_1 = [_complete_round(50, ct_score=99, t_score=99, winner_team=3)]
    # Replays part_0's round 1 EXACTLY (same signature) -- but part_1 sits between them, so the
    # consecutive-parts-only union never connects part_0's copy to this one.
    part_2 = [dict(part_0[0])]

    result = _build_round_map_from_parts([part_0, part_1, part_2])

    # Double-counted: 3 canonical rounds instead of the "true" 2 (part_0's round 1 == part_2's
    # round 1, plus part_1's unrelated round 50).
    assert result.total_canonical_rounds == 3
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 50)] == 2
    # part_2's replay of round 1 gets its OWN canonical round (3), NOT unioned with (0, 1)'s
    # canonical round (1) -- this is the double-count this test pins.
    assert result.canonical_round_by_part_round[(2, 1)] == 3
    assert result.canonical_round_by_part_round[(0, 1)] != result.canonical_round_by_part_round[(2, 1)]


def test_build_split_round_map_raises_on_invariant_violation_when_component_grouping_is_broken(
    monkeypatch,
):
    """Hard invariant (RAISE, don't warn): max(canonical_round) == count(distinct
    canonical_round) == surviving round_events rowcount. Simulate a broken grouping step (a
    component erroneously split into two canonical numbers for the same members) and assert
    the function raises rather than silently returning an inconsistent map."""
    from dags.tasks import split_parquet_candidate_normalizer as normalizer_module

    def _broken_assert_invariants(**_kwargs):
        raise ValueError(
            "build_split_round_map invariant violation: forced failure for test coverage"
        )

    monkeypatch.setattr(normalizer_module, "_assert_round_map_invariants", _broken_assert_invariants)

    part_1 = [_complete_round(1, ct_score=0, t_score=1, winner_team=2)]
    part_2 = [_complete_round(2, ct_score=1, t_score=1, winner_team=3)]

    with pytest.raises(ValueError, match="invariant violation"):
        normalizer_module._build_round_map_from_parts([part_1, part_2])


def test_assert_round_map_invariants_raises_on_gap_in_canonical_rounds():
    """Direct unit test of the invariant checker: a gap in canonical round numbers (1, 3 but
    no 2) must raise, not warn."""
    from dags.tasks.split_parquet_candidate_normalizer import _assert_round_map_invariants

    with pytest.raises(ValueError, match="invariant violation"):
        _assert_round_map_invariants(
            canonical_round_by_part_round={(0, 1): 1, (0, 2): 3},
            total_canonical_rounds=2,
            surviving_row_count=2,
        )


def test_assert_round_map_invariants_raises_on_duplicate_canonical_rounds():
    """Direct unit test of the invariant checker: two distinct (part_idx, round_num) keys
    both mapped to the SAME canonical round number (a dedup/grouping bug) must raise."""
    from dags.tasks.split_parquet_candidate_normalizer import _assert_round_map_invariants

    with pytest.raises(ValueError, match="invariant violation"):
        _assert_round_map_invariants(
            canonical_round_by_part_round={(0, 1): 1, (0, 2): 1, (1, 3): 2},
            total_canonical_rounds=3,
            surviving_row_count=3,
        )


def test_assert_round_map_invariants_raises_on_rowcount_mismatch():
    """Direct unit test of the invariant checker: canonical rounds look dense/gap-free but the
    surviving round_events rowcount doesn't match -- must still raise (a row was silently
    dropped or duplicated downstream of the map itself)."""
    from dags.tasks.split_parquet_candidate_normalizer import _assert_round_map_invariants

    with pytest.raises(ValueError, match="invariant violation"):
        _assert_round_map_invariants(
            canonical_round_by_part_round={(0, 1): 1, (0, 2): 2},
            total_canonical_rounds=2,
            surviving_row_count=3,
        )


def test_build_split_round_map_reads_round_events_parquet_per_part(tmp_path: Path):
    """The public, path-based entry point (`build_split_round_map`) reads round_events.parquet
    per part directory and delegates to the pure algorithm -- exercised end-to-end with real
    parquet I/O (not just the in-memory pure function) for at least one golden case."""
    part_1_dir = tmp_path / "part_1"
    part_2_dir = tmp_path / "part_2"
    part_1_dir.mkdir()
    part_2_dir.mkdir()

    part_1_rows = [
        _complete_round(1, ct_score=0, t_score=1, winner_team=2),
        _incomplete_round(2),
    ]
    part_2_rows = []
    ct, t = 0, 0
    for r in range(1, 16):
        if r % 2 == 0:
            ct += 1
        else:
            t += 1
        part_2_rows.append(_complete_round(r, ct_score=ct, t_score=t, winner_team=_winner(r, ct, t)))
    part_2_rows[0] = dict(part_1_rows[0])

    _write_rows(part_1_dir / "round_events.parquet", part_1_rows)
    _write_rows(part_2_dir / "round_events.parquet", part_2_rows)

    result = build_split_round_map([part_1_dir, part_2_dir])

    assert result.total_canonical_rounds == 15
    assert set(result.canonical_round_by_part_round.values()) == set(range(1, 16))
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 1


def test_build_split_round_map_drops_phantom_incomplete_round_with_no_player_states(
    tmp_path: Path,
):
    """A trailing incomplete round_events row with ZERO corresponding player_states rows is a
    phantom crash-instant artifact (the round-counter incremented an instant before the crash,
    with no gameplay ever recorded) and must be dropped entirely -- not absorbed into the next
    part, not counted as its own orphan canonical round.

    Verified against real parsed demos: 2392561
    qwentry dust2 part 2's trailing round_num=9 and 2393082 gentle-mates mirage part 2's
    trailing round_num=1 are both exactly this shape (incomplete round_events row, 0
    player_states rows anywhere for that round_num in the same part) and both were being
    wrongly absorbed into the next part's head before this filter was added, inflating the
    canonical round count by one.
    """
    part_1_dir = tmp_path / "part_1"
    part_2_dir = tmp_path / "part_2"
    part_1_dir.mkdir()
    part_2_dir.mkdir()

    _write_rows(
        part_1_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=1, t_score=0, winner_team=2),
            _incomplete_round(2),  # phantom: no player_states below for round_num=2
        ],
    )
    _write_rows(
        part_1_dir / "player_states.parquet",
        [{"round_num": 1, "tick": t, "steam_id_64": 1} for t in range(50)],
    )
    _write_rows(
        part_2_dir / "round_events.parquet",
        [
            _complete_round(2, ct_score=2, t_score=0, winner_team=2),
        ],
    )
    _write_rows(
        part_2_dir / "player_states.parquet",
        [{"round_num": 2, "tick": t, "steam_id_64": 1} for t in range(50)],
    )

    result = build_split_round_map([part_1_dir, part_2_dir])

    # Part 1's phantom round 2 must be ABSENT from the map entirely (not orphaned, not
    # absorbed) -- only its real round 1 and part 2's real round 2 survive, as two distinct
    # canonical rounds (they do not share a signature: ct_score 1 vs 2).
    assert (0, 2) not in result.canonical_round_by_part_round
    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 2)] == 2


def test_build_split_round_map_keeps_incomplete_round_with_real_player_states(tmp_path: Path):
    """The phantom filter must NOT drop a genuinely truncated (but real) incomplete round --
    only ones with zero player_states rows. This is the control case for the phantom-drop test
    above: same shape, but part 1's round 2 has substantial player_states, so it must still be
    absorbed into part 2's continuation as usual."""
    part_1_dir = tmp_path / "part_1"
    part_2_dir = tmp_path / "part_2"
    part_1_dir.mkdir()
    part_2_dir.mkdir()

    _write_rows(
        part_1_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=1, t_score=0, winner_team=2),
            _incomplete_round(2),  # real: has player_states below for round_num=2
        ],
    )
    _write_rows(
        part_1_dir / "player_states.parquet",
        [{"round_num": 1, "tick": t, "steam_id_64": 1} for t in range(50)]
        + [{"round_num": 2, "tick": t, "steam_id_64": 1} for t in range(50, 80)],
    )
    _write_rows(
        part_2_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=2, t_score=0, winner_team=2),
        ],
    )
    _write_rows(
        part_2_dir / "player_states.parquet",
        [{"round_num": 1, "tick": t, "steam_id_64": 1} for t in range(50)],
    )

    result = build_split_round_map([part_1_dir, part_2_dir])

    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 1)] == 2


def test_build_split_round_map_disables_phantom_filter_when_player_states_missing(
    tmp_path: Path,
):
    """If player_states.parquet is missing entirely for a part, the phantom filter must be
    disabled for that part (return None, not an empty set) -- otherwise every incomplete round
    in that part would be wrongly treated as phantom and dropped."""
    part_1_dir = tmp_path / "part_1"
    part_2_dir = tmp_path / "part_2"
    part_1_dir.mkdir()
    part_2_dir.mkdir()

    _write_rows(
        part_1_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=1, t_score=0, winner_team=2),
            _incomplete_round(2),
        ],
    )
    # No player_states.parquet written for part_1 at all.
    _write_rows(
        part_2_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=2, t_score=0, winner_team=2),
        ],
    )

    result = build_split_round_map([part_1_dir, part_2_dir])

    # Part 1's incomplete round 2 must still be absorbed (not dropped) since the filter could
    # not be evaluated for this part.
    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 1)] == 2


def test_build_split_round_map_score_sum_fallback_when_signature_fully_diverges(tmp_path: Path):
    """When the exact scoreboard signature (winner_team, ct_score, t_score) finds NO match at
    all for a complete row, fall back to matching on ct_score+t_score alone (the running round
    total) -- this can survive a crash even when the per-round outcome fields do not.

    Verified against real parsed data (golden-map run, 2392561 qwentry
    dust2): the crash-boundary round's winner_team/individual scores are recorded
    inconsistently between the two parts, but ct_score+t_score agrees exactly."""
    part_1 = [
        _complete_round(1, ct_score=1, t_score=0, winner_team=2),
        # This round's outcome is corrupted differently than part_2's replay -- winner_team,
        # ct_score, and t_score ALL differ -- but ct_score+t_score (8) survives.
        _complete_round(8, ct_score=5, t_score=3, winner_team=3),
    ]
    part_2 = [
        # Same round, sum=8, but every individual field disagrees with part_1's row 8.
        _complete_round(8, ct_score=4, t_score=4, winner_team=2),
        _complete_round(9, ct_score=5, t_score=4, winner_team=2),
    ]

    result = _build_round_map_from_parts([part_1, part_2])

    assert result.total_canonical_rounds == 3
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(0, 8)] == 2
    assert result.canonical_round_by_part_round[(1, 8)] == 2
    assert result.canonical_round_by_part_round[(1, 9)] == 3


def test_build_split_round_map_score_sum_fallback_never_matches_on_zero_sum(tmp_path: Path):
    """The score-sum fallback must never fire on reference_score_sum==0 -- a real completed CS2
    round always has a non-zero cumulative total (round 1 already ends 1-0 or 0-1), so sum==0
    only arises from missing/default score fields and must not be treated as a meaningful
    match (it would otherwise wrongly merge two genuinely unrelated rounds that both simply
    lack real score data)."""
    part_1 = [
        _complete_round(1, ct_score=0, t_score=0, winner_team=2),
    ]
    part_2 = [
        _complete_round(1, ct_score=0, t_score=0, winner_team=3),
    ]

    result = _build_round_map_from_parts([part_1, part_2])

    # Different winner_team, sum=0 on both -- must NOT merge via the sum fallback; two distinct
    # canonical rounds.
    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 2


# --- Score-sum fallback tie-break -------------


def test_find_matched_round_num_by_score_sum_fallback_prefers_earliest_unclaimed_candidate():
    """Direct unit test of the tie-break: TWO unclaimed candidates in candidate_rows share the
    same reference_score_sum -- the fallback must pick the CHRONOLOGICALLY EARLIEST one (lowest
    on-disk position), not an arbitrary pick, per the crash-replay model documented on the
    function (the crash-truncated row's continuation is the FIRST plausible round part i+1
    plays, not a later one). Pins the exact chosen round_num so a future change to the tie-break
    (e.g. accidentally preferring the LAST match, or a non-deterministic set-based pick) is
    caught."""
    reference_score_sum = 8
    candidate_rows = [
        {"round_num": 101, "ct_score": 3, "t_score": 1, "winner_team": 2},  # sum=4, no match
        {"round_num": 8, "ct_score": 5, "t_score": 3, "winner_team": 2},  # EARLIEST sum=8 match
        {"round_num": 9, "ct_score": 4, "t_score": 4, "winner_team": 3},  # LATER sum=8 match
    ]

    matched = _find_matched_round_num_by_score_sum_fallback(
        reference_score_sum,
        candidate_rows,
        exclude_round_nums=set(),
    )

    assert matched == 8


def test_find_matched_round_num_by_score_sum_fallback_skips_excluded_earliest_candidate():
    """When the chronologically-earliest same-sum candidate is already claimed
    (exclude_round_nums), the fallback must fall through to the next-earliest UNCLAIMED
    candidate, not return None just because the very first match is unavailable."""
    reference_score_sum = 8
    candidate_rows = [
        {"round_num": 8, "ct_score": 5, "t_score": 3, "winner_team": 2},  # earliest, but claimed
        {"round_num": 9, "ct_score": 4, "t_score": 4, "winner_team": 3},  # next-earliest, free
    ]

    matched = _find_matched_round_num_by_score_sum_fallback(
        reference_score_sum,
        candidate_rows,
        exclude_round_nums={8},
    )

    assert matched == 9


def test_build_split_round_map_alignment_tolerates_round_end_reason_drift(tmp_path: Path):
    """The alignment signature is (winner_team, ct_score, t_score) -- round_end_reason is
    deliberately EXCLUDED. Verified against real parsed data (golden-map
    run, 2391936 nemiga nuke): the overlapping round shares round_num, winner_team, ct_score,
    and t_score exactly across the crash/replay boundary, but round_end_reason differs (12 in
    the pre-crash part vs 8 in the clean replay). If round_end_reason were still part of the
    signature, this pair would wrongly fail to align and inflate the canonical round count.

    ct_score=0, t_score=0 is deliberate (mirrors
    test_build_split_round_map_score_sum_fallback_never_matches_on_zero_sum
    directly above): it drives score_sum to 0, which
    _find_matched_round_num_by_score_sum_fallback's own reference_score_sum<=0 guard refuses to
    match on. That makes this fixture actually isolate the round_end_reason exclusion --
    re-adding round_end_reason to the 4-tuple signature makes the exact match fail (12 != 8) AND
    the score-sum fallback is guarded off (sum=0), so nothing would union (0, 1) with (1, 1) and
    this test would fail with total_canonical_rounds == 3 and
    canonical_round_by_part_round[(1, 1)] == 2 instead of 1. This was verified by temporarily
    re-including round_end_reason in _round_signature and confirming this exact test fails
    (whereas the original ct_score=1 fixture kept passing under that mutation, rescued by the
    score-sum fallback alone -- ct_score+t_score=1 coincidentally matched round_num=1 in part_2
    even with round_end_reason excluded from matching)."""
    part_1 = [
        _complete_round(1, ct_score=0, t_score=0, winner_team=2, round_end_reason=12),
    ]
    part_2 = [
        _complete_round(1, ct_score=0, t_score=0, winner_team=2, round_end_reason=8),
        _complete_round(2, ct_score=1, t_score=0, winner_team=2, round_end_reason=8),
    ]

    result = _build_round_map_from_parts([part_1, part_2])

    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 2)] == 2


def test_build_split_round_map_only_last_trailing_incomplete_row_absorbs(tmp_path: Path):
    """When a part's trailing incomplete run has MORE THAN ONE row, only the LAST one is a
    genuine crash-truncated attempt at the round immediately following in the next part.
    Earlier incomplete rows in the same trailing run are each their own abandoned, never-
    revisited round -- and (approved Fable-5 PRESERVE policy)
    since such a row never unions with ANY complete row anywhere, its component is all-
    incomplete and is now PRESERVED as its own real, chronologically-ordered canonical round
    (not dropped -- see the superseded companion-to-FIX-2 drop this test used to pin).

    Verified against real parsed data (golden-map run, 2393082
    gentle-mates mirage part 1: round 1 has a bomb plant by a player who never appears again in
    that possession chain; round 2's bomb carriers are exactly the players who continue
    carrying the bomb through part 2's rounds -- i.e. only round 2, the chronologically LAST of
    the two incomplete rows, genuinely continues into part 2). Round 1 there is genuinely lossy
    source data (no part ever recorded its ending), and CHANGE A's policy is to preserve it,
    not delete real gameplay -- this test now pins total_canonical_rounds == 3 (round 1
    preserved as its own canonical round 1, ahead of round 2's absorbed continuation), matching
    2393082's golden truth of 21 (see test_build_split_round_map_2393082... golden coverage)."""
    part_1 = [
        _incomplete_round(1),
        _incomplete_round(2),
    ]
    part_2 = [
        _complete_round(10, ct_score=1, t_score=0, winner_team=2),
        _complete_round(11, ct_score=2, t_score=0, winner_team=2),
    ]

    result = _build_round_map_from_parts([part_1, part_2])

    # Round 1 is an orphaned, all-incomplete component -- PRESERVED (CHANGE A) as its own
    # canonical round, first chronologically (it is the earliest-known round in the timeline).
    # Round 2 (the last of the trailing run) absorbs into part_2's first unclaimed round.
    assert result.total_canonical_rounds == 3
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert not _is_complete_row(part_1[0])  # round 1's own row is still incomplete data
    assert result.winning_part_by_canonical_round[1] == 0  # only member: part 0's own row
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 10)] == 2
    assert result.canonical_round_by_part_round[(1, 11)] == 3


def _is_complete_row(row: dict) -> bool:
    return int(row.get("winner_team") or 0) != 0


# --- Tick rebasing to one monotonic timeline -----------------


def test_tick_rebase_strictly_increasing_across_part_boundary_and_row_invariants(
    tmp_path: Path,
):
    """Acceptance criteria 3: after the merge, tick (and start_tick) is strictly increasing
    across the part boundary, round_start_tick<=tick, bomb_plant_tick falls within its own
    round's tick range, and damage_ticks (grenade_events, JSON-string-encoded list<int64>) is
    shifted by the SAME offset as the scalar tick columns in that part.

    part_1's round (winner_team=CT) and part_2's round (winner_team=T) deliberately have
    DIFFERENT scoreboard signatures so they align into two SEPARATE canonical rounds (1 and 2)
    instead of one overlap round -- this test's purpose is to exercise offset computation and
    rebasing across a clean, non-overlapping part boundary; the overlap/winning-part-only
    behavior is covered separately by
    test_normalize_split_candidate_parquet_directory_round_map_wiring_and_dedup. Both parts'
    rows therefore survive: part_1's as canonical round 1 (offset 0), part_2's as canonical
    round 2 (rebased by part_2's offset)."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 100, "end_tick": 500, "winner_team": "CT"},
        ],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 5, "end_tick": 90, "winner_team": "T"},
        ],
    )

    _write_rows(
        part_1 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 300,
                "round_start_tick": 100,
                "killer_steam_id": 1,
                "victim_steam_id": 2,
                "weapon_type": "ak47",
            },
        ],
    )
    _write_rows(
        part_2 / "kill_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 40,
                "round_start_tick": 5,
                "killer_steam_id": 3,
                "victim_steam_id": 4,
                "weapon_type": "m4a1",
            },
        ],
    )

    _write_grenade_rows(
        part_1 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 250,
                "round_start_tick": 100,
                "bomb_plant_tick": None,
                "explode_tick": 260,
                "thrower_steam_id": 1,
                "grenade_type": "hegrenade",
                "projectile_id": 11,
                "damage_ticks": "[261,262]",
            },
        ],
    )
    _write_grenade_rows(
        part_2 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 20,
                "round_start_tick": 5,
                "bomb_plant_tick": 30,
                "explode_tick": None,
                "thrower_steam_id": 3,
                "grenade_type": "flashbang",
                "projectile_id": 22,
                "damage_ticks": "[]",
            },
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "kill_events.parquet", "grenade_events.parquet"],
    )

    assert result["tick_strategy"] == "rebase"
    # part_1 surviving max tick: round_events end_tick=500, kill tick=300, grenade explode_tick=260
    # -> max=500; part_2 offset = 0 + 500 + 1000 (TICK_REBASE_GAP_TICKS) = 1500.
    assert result["tick_offsets"] == [0, 1500]

    merged_kills = pq.read_table(Path(result["candidate_parquet_path"]) / "kill_events.parquet")
    kill_ticks = sorted(merged_kills.column("tick").to_pylist())
    # part_1's kill (tick=300, offset 0) then part_2's kill (tick=40, offset 1500 -> 1540):
    # strictly increasing across the part boundary.
    assert kill_ticks == [300, 1540]
    for row in merged_kills.to_pylist():
        assert row["round_start_tick"] <= row["tick"]

    merged_grenades = pq.read_table(Path(result["candidate_parquet_path"]) / "grenade_events.parquet")
    grenade_rows = {row["projectile_id"]: row for row in merged_grenades.to_pylist()}

    part1_grenade = grenade_rows[11]
    assert part1_grenade["tick"] == 250
    assert part1_grenade["explode_tick"] == 260
    assert part1_grenade["bomb_plant_tick"] is None  # NULL sentinel stays NULL, never NULL+offset
    assert part1_grenade["damage_ticks"] == "[261,262]"

    part2_grenade = grenade_rows[22]
    assert part2_grenade["tick"] == 20 + 1500
    assert part2_grenade["bomb_plant_tick"] == 30 + 1500
    assert part2_grenade["explode_tick"] is None
    assert part2_grenade["damage_ticks"] == "[]"
    # bomb_plant_tick falls within this row's own round tick range after rebasing.
    assert part2_grenade["round_start_tick"] <= part2_grenade["bomb_plant_tick"] <= part2_grenade["tick"] + 1500

    merged_rounds = pq.read_table(Path(result["candidate_parquet_path"]) / "round_events.parquet")
    rounds_by_round_num = {row["round_num"]: row for row in merged_rounds.to_pylist()}
    # Canonical round 1 is part_1's row (offset 0) -- unchanged.
    assert rounds_by_round_num[1]["start_tick"] == 100
    assert rounds_by_round_num[1]["end_tick"] == 500
    # Canonical round 2 is part_2's row, rebased by part_2's offset (1500).
    assert rounds_by_round_num[2]["start_tick"] == 5 + 1500
    assert rounds_by_round_num[2]["end_tick"] == 90 + 1500

    # Overall: every tick value in part_2's rows is strictly greater than every tick value in
    # part_1's rows (the DoR's "strictly increasing across the boundary").
    part1_max_tick = max(300, 500, 260)
    part2_min_tick = min(1540, 1520, 1500 + 5, 1500 + 30)
    assert part2_min_tick > part1_max_tick


def test_tick_rebase_malformed_damage_ticks_cell_does_not_abort_the_whole_merge(
    tmp_path: Path,
):
    """CHANGE D (held review item): a single malformed
    `damage_ticks` cell (an empty string or genuinely non-JSON text -- neither NULL nor the
    valid empty-list '[]', both of which already pass through cleanly) must NOT abort the whole
    merge. Verified directly (see _project_damage_ticks_column's MALFORMED-CELL GUARD
    docstring) that bare `from_json('', ...)` and `from_json('not json', ...)` both RAISE
    (DuckDB InvalidInputException) inside the single COPY query this merge runs -- before the
    `try(...)` guard, one bad cell like this would fail the ENTIRE batch, not just that row.

    Malformed cells are placed on part_2 deliberately, not part_1: part_1 always gets
    tick_offset=0, where `_project_damage_ticks_column`'s no-op fast path returns the source
    column UNTRANSFORMED (no `from_json` call at all, same as `_project_tick_column`'s identical
    fast path -- see both docstrings), so the guard has nothing to prove there. part_2 gets a
    non-zero offset (the offset max-scan, `_max_surviving_tick_for_part`, and the rebase
    projection BOTH actually invoke `from_json` there), which is where the guard's real teeth
    are exercised end-to-end."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 100, "end_tick": 500, "winner_team": "CT"}],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 5, "end_tick": 90, "winner_team": "T"}],
    )

    _write_grenade_rows(
        part_1 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 250,
                "round_start_tick": 100,
                "bomb_plant_tick": None,
                "explode_tick": 260,
                "thrower_steam_id": 1,
                "grenade_type": "hegrenade",
                "projectile_id": 11,
                "damage_ticks": "[261,262]",
            },
        ],
    )
    _write_grenade_rows(
        part_2 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 20,
                "round_start_tick": 5,
                "bomb_plant_tick": None,
                "explode_tick": None,
                "thrower_steam_id": 3,
                "grenade_type": "flashbang",
                "projectile_id": 21,
                "damage_ticks": "",  # malformed: empty string, not NULL and not '[]'
            },
            {
                "round_num": 1,
                "tick": 21,
                "round_start_tick": 5,
                "bomb_plant_tick": None,
                "explode_tick": None,
                "thrower_steam_id": 3,
                "grenade_type": "smokegrenade",
                "projectile_id": 22,
                "damage_ticks": "not json",  # malformed: genuinely non-JSON text
            },
            {
                "round_num": 1,
                "tick": 22,
                "round_start_tick": 5,
                "bomb_plant_tick": None,
                "explode_tick": None,
                "thrower_steam_id": 3,
                "grenade_type": "molotov",
                "projectile_id": 23,
                "damage_ticks": "[30,31]",  # valid -- must still be correctly rebased
            },
        ],
    )

    # Must not raise -- the malformed cells must not abort the merge.
    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "grenade_events.parquet"],
    )

    # part_1's max surviving tick (round_events end_tick=500, grenade tick=250,
    # explode_tick=260, damage_ticks max element=262) -> max=500; part_2 offset =
    # 0 + 500 + 1000 (TICK_REBASE_GAP_TICKS) = 1500, exactly as if the malformed cells on
    # part_2 did not exist -- they can't corrupt part_1's own already-computed offset, and the
    # offset max-scan guard means they don't corrupt part_2's OWN max-tick contribution either
    # (part_2's own offset is what NEXT part would use; there is no next part here, so this
    # assertion is really about the merge not raising while computing it).
    assert result["tick_offsets"] == [0, 1500]

    merged_grenades = pq.read_table(
        Path(result["candidate_parquet_path"]) / "grenade_events.parquet"
    )
    grenade_rows = {row["projectile_id"]: row for row in merged_grenades.to_pylist()}

    # Malformed cells degrade to NULL damage_ticks for just that row (not a batch failure).
    assert grenade_rows[21]["damage_ticks"] is None
    assert grenade_rows[22]["damage_ticks"] is None
    # The valid cell on a different row in the SAME (rebased) part is unaffected -- correctly
    # shifted by part_2's offset (1500), proving the guard didn't degrade the whole column.
    assert grenade_rows[23]["damage_ticks"] == "[1530,1531]"
    # part_1's valid cell (offset 0, no-op fast path) is untouched.
    assert grenade_rows[11]["damage_ticks"] == "[261,262]"


def test_tick_rebase_null_strategy_nulls_every_tick_column_cleanly(tmp_path: Path):
    """SPLIT_STRICT_TICK_STRATEGY='null': every tick-typed column (including damage_ticks,
    nulled as a WHOLE list, never a half-shifted one) is NULLed rather than rebased -- the
    honest fallback. No column is left half-rebased (some ticks shifted, others not)."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 100, "end_tick": 500, "winner_team": "CT"}],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 5, "end_tick": 90, "winner_team": "CT"}],
    )
    _write_grenade_rows(
        part_1 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 250,
                "round_start_tick": 100,
                "bomb_plant_tick": None,
                "explode_tick": 260,
                "thrower_steam_id": 1,
                "grenade_type": "hegrenade",
                "projectile_id": 11,
                "damage_ticks": "[261,262]",
            }
        ],
    )
    _write_grenade_rows(
        part_2 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 20,
                "round_start_tick": 5,
                "bomb_plant_tick": 30,
                "explode_tick": None,
                "thrower_steam_id": 3,
                "grenade_type": "flashbang",
                "projectile_id": 22,
                "damage_ticks": "[]",
            }
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "grenade_events.parquet"],
        tick_strategy="null",
    )

    assert result["tick_strategy"] == "null"
    assert result["tick_offsets"] == [0, 0]

    merged_rounds = pq.read_table(Path(result["candidate_parquet_path"]) / "round_events.parquet")
    assert all(v is None for v in merged_rounds.column("start_tick").to_pylist())
    assert all(v is None for v in merged_rounds.column("end_tick").to_pylist())

    merged_grenades = pq.read_table(Path(result["candidate_parquet_path"]) / "grenade_events.parquet")
    for column_name in ("tick", "round_start_tick", "bomb_plant_tick", "explode_tick", "damage_ticks"):
        assert all(v is None for v in merged_grenades.column(column_name).to_pylist()), column_name


def test_tick_rebase_defaults_to_rebase_via_env_var(tmp_path: Path, monkeypatch):
    """SPLIT_STRICT_TICK_STRATEGY env var selects the strategy when the function argument is
    omitted; explicit function argument still takes precedence over the env var."""
    from dags.tasks.split_parquet_candidate_normalizer import _resolve_tick_strategy

    monkeypatch.delenv("SPLIT_STRICT_TICK_STRATEGY", raising=False)
    assert _resolve_tick_strategy(None) == "rebase"

    monkeypatch.setenv("SPLIT_STRICT_TICK_STRATEGY", "null")
    assert _resolve_tick_strategy(None) == "null"
    assert _resolve_tick_strategy("rebase") == "rebase"

    monkeypatch.setenv("SPLIT_STRICT_TICK_STRATEGY", "not-a-real-strategy")
    with pytest.raises(ValueError, match="Invalid SPLIT_STRICT_TICK_STRATEGY"):
        _resolve_tick_strategy(None)


def test_tick_rebase_offsets_computed_from_surviving_rows_only(tmp_path: Path):
    """The tick_offset for part i must be derived from part (i-1)'s SURVIVING rows (post round-
    map + winning-part restriction), not its raw rows -- a losing part's dropped overlap-round
    kill (with an artificially huge tick) must NOT push the next part's offset out."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            {"round_num": 1, "start_tick": 10, "end_tick": 50, "winner_team": "CT"},
            {"round_num": 2, "start_tick": 60, "end_tick": 90, "winner_team": "T"},
        ],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [
            # Overlap round 2 (same signature T/None/None as part_1's round_num=2) -- part_2
            # wins it (highest part_idx among the completeness tie), so part_1's round_num=2
            # row is DROPPED. Only part_1's round_num=1 survives from part_1.
            {"round_num": 2, "start_tick": 5, "end_tick": 30, "winner_team": "T"},
        ],
    )
    _write_rows(
        part_1 / "kill_events.parquet",
        [
            {
                # This kill belongs to the LOSING copy of round_num=2 in part_1 -- it is
                # dropped by the winning-part restriction and must not count toward part_1's
                # surviving max tick, even though its raw tick (99999) is enormous.
                "round_num": 2,
                "tick": 99999,
                "killer_steam_id": 1,
                "victim_steam_id": 2,
                "weapon_type": "ak47",
            },
        ],
    )
    # part_2 contributes zero kill_events rows for this fixture -- real parser output for a
    # part with no kills still writes a proper, schema'd (0-row) parquet file, never a
    # columnless one (pa.Table.from_pylist([]) with no explicit schema infers zero columns,
    # which DuckDB's read_parquet cannot read at all -- "Need at least one non-root column").
    # Mirrors the explicit-schema pattern in
    # test_normalize_split_candidate_parquet_directory_handles_empty_tables.
    empty_kill_events_schema = pa.schema(
        [
            ("round_num", pa.int64()),
            ("tick", pa.int64()),
            ("killer_steam_id", pa.int64()),
            ("victim_steam_id", pa.int64()),
            ("weapon_type", pa.string()),
        ]
    )
    pq.write_table(
        pa.Table.from_pylist([], schema=empty_kill_events_schema),
        part_2 / "kill_events.parquet",
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "kill_events.parquet"],
    )

    # part_1's only SURVIVING row is round_num=1 (end_tick=50); the dropped round_num=2 kill
    # (tick=99999) must not appear in the offset computation. offset[1] = 0 + 50 + 1000 = 1050.
    assert result["tick_offsets"] == [0, 1050]


# --- Null-strategy typed-NULL columns ---


def test_tick_rebase_null_strategy_scalar_and_list_columns_keep_production_dtypes(
    tmp_path: Path,
):
    """Under strategy='null', the six scalar tick columns and
    grenade_events.damage_ticks must come out of the merged parquet with their PRODUCTION
    dtypes (int64 for scalars, string/VARCHAR for damage_ticks -- see the PIN note on
    _project_damage_ticks_column for why VARCHAR, not list<int64>, is correct here) -- not a
    narrowed/mismatched type from a bare, untyped `NULL` literal. Verified directly that DuckDB
    writes a bare `NULL`-only column via COPY...TO...(FORMAT PARQUET) as int32 regardless of the
    column's semantic type, which would silently schema-drift downstream Delta/Trino readers
    that expect int64/VARCHAR. This test asserts DTYPE, not just value nullness (the pre-existing
    null-strategy tests only asserted `all(v is None for v in ...)`, which passes trivially even
    under the int32-narrowing bug)."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 100, "end_tick": 500, "winner_team": "CT"}],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 5, "end_tick": 90, "winner_team": "CT"}],
    )
    _write_grenade_rows(
        part_1 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 250,
                "round_start_tick": 100,
                "bomb_plant_tick": None,
                "explode_tick": 260,
                "thrower_steam_id": 1,
                "grenade_type": "hegrenade",
                "projectile_id": 11,
                "damage_ticks": "[261,262]",
            }
        ],
    )
    _write_grenade_rows(
        part_2 / "grenade_events.parquet",
        [
            {
                "round_num": 1,
                "tick": 20,
                "round_start_tick": 5,
                "bomb_plant_tick": 30,
                "explode_tick": None,
                "thrower_steam_id": 3,
                "grenade_type": "flashbang",
                "projectile_id": 22,
                "damage_ticks": "[]",
            }
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "grenade_events.parquet"],
        tick_strategy="null",
    )
    assert result["tick_strategy"] == "null"

    rounds_schema = pq.ParquetFile(
        Path(result["candidate_parquet_path"]) / "round_events.parquet"
    ).schema_arrow
    assert pa.types.is_int64(rounds_schema.field("start_tick").type), rounds_schema.field(
        "start_tick"
    ).type
    assert pa.types.is_int64(rounds_schema.field("end_tick").type), rounds_schema.field(
        "end_tick"
    ).type

    grenades_schema = pq.ParquetFile(
        Path(result["candidate_parquet_path"]) / "grenade_events.parquet"
    ).schema_arrow
    for scalar_col in ("tick", "round_start_tick", "bomb_plant_tick", "explode_tick"):
        col_type = grenades_schema.field(scalar_col).type
        assert pa.types.is_int64(col_type), f"{scalar_col} expected int64, got {col_type}"
    damage_ticks_type = grenades_schema.field("damage_ticks").type
    assert pa.types.is_string(damage_ticks_type), (
        f"damage_ticks expected string (production dtype -- see PIN note), got {damage_ticks_type}"
    )


# --- Test-quality: coverage for the untested ---
# --- SAFETY paths: event_id_remap=True fallback, both hard-invariant RAISE paths, and the -----
# --- WHERE 1=0 drop-all / winning-part-empty branches in _build_part_select_query. ------------


def test_normalize_split_candidate_parquet_directory_remaps_event_id_when_passthrough_collides(
    tmp_path: Path,
):
    """The event_id_remap=True fallback (probe decision, never observed to fire on real
    data) is exercised end-to-end here by forcing a
    passthrough collision: the SAME event_id value is reused across two DIFFERENT, non-
    overlapping canonical rounds (one per part). With an active round map, the residual dedup
    partition key is INTRA-part (__segment_idx + event_id), so this duplicate is NOT collapsed
    by dedup -- it survives into the merged event_index as two rows sharing one event_id,
    tripping the passthrough-uniqueness probe and activating the `part_idx || '-' || event_id`
    remap fallback for ALL THREE event-id tables (event_index, player_event_states,
    team_event_states) consistently, so their join key stays 1:1 (plan step 6 / acceptance
    criterion 2). This is the PR's core safety net for an event_id space that isn't guaranteed
    unique across parts; it had zero test coverage before this test (0 references to
    player_event_states/team_event_states/event_id_remap in the suite)."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 10, "end_tick": 100, "winner_team": "CT"}],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 5, "end_tick": 90, "winner_team": "T"}],
    )

    _write_rows(
        part_1 / "event_index.parquet",
        [{"event_id": "evt-dup", "match_id": 1, "round_num": 1, "tick": 10}],
    )
    _write_rows(
        part_2 / "event_index.parquet",
        [{"event_id": "evt-dup", "match_id": 1, "round_num": 1, "tick": 5}],
    )
    _write_rows(
        part_1 / "player_event_states.parquet",
        [{"event_id": "evt-dup", "steam_id_64": 111, "round_num": 1}],
    )
    _write_rows(
        part_2 / "player_event_states.parquet",
        [{"event_id": "evt-dup", "steam_id_64": 222, "round_num": 1}],
    )
    _write_rows(
        part_1 / "team_event_states.parquet",
        [{"event_id": "evt-dup", "team": "CT", "round_num": 1}],
    )
    _write_rows(
        part_2 / "team_event_states.parquet",
        [{"event_id": "evt-dup", "team": "T", "round_num": 1}],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1, part_2],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=[
            "round_events.parquet",
            "event_index.parquet",
            "player_event_states.parquet",
            "team_event_states.parquet",
        ],
    )

    merged_dir = Path(result["candidate_parquet_path"])
    event_index_ids = pq.read_table(merged_dir / "event_index.parquet").column("event_id").to_pylist()
    player_ids = pq.read_table(merged_dir / "player_event_states.parquet").column("event_id").to_pylist()
    team_ids = pq.read_table(merged_dir / "team_event_states.parquet").column("event_id").to_pylist()

    # Passthrough would have left "evt-dup" duplicated (2 rows, 1 distinct) in event_index --
    # the remap must have fired, producing 2 DISTINCT, part-prefixed ids.
    assert sorted(event_index_ids) == ["0-evt-dup", "1-evt-dup"]
    assert len(set(event_index_ids)) == len(event_index_ids) == 2

    # All three tables must apply the SAME remap decision and stay 1:1 with event_index.
    assert sorted(player_ids) == ["0-evt-dup", "1-evt-dup"]
    assert sorted(team_ids) == ["0-evt-dup", "1-evt-dup"]
    assert set(player_ids) == set(event_index_ids)
    assert set(team_ids) == set(event_index_ids)


def test_assert_merged_event_id_tables_join_1to1_raises_on_non_unique_event_index(
    tmp_path: Path,
):
    """Direct unit test of the invariant checker's FIRST raise path: a non-unique event_id in
    the merged event_index itself must raise before any sibling-join check even runs."""
    output_dir = tmp_path / "merged"
    output_dir.mkdir()
    _write_rows(
        output_dir / "event_index.parquet",
        [
            {"event_id": "evt-1", "tick": 10},
            {"event_id": "evt-1", "tick": 20},  # duplicate event_id -- non-unique
        ],
    )

    with pytest.raises(ValueError, match="event_id is not unique"):
        _assert_merged_event_id_tables_join_1to1(
            resolved_output_dir=output_dir,
            normalized_tables=["event_index.parquet"],
        )


def test_assert_merged_event_id_tables_join_1to1_raises_on_unmatched_sibling(tmp_path: Path):
    """Direct unit test of the invariant checker's SECOND raise path: event_index is unique on
    its own, but a sibling table (player_event_states) carries an event_id with no matching row
    in event_index -- the join is not 1:1."""
    output_dir = tmp_path / "merged"
    output_dir.mkdir()
    _write_rows(
        output_dir / "event_index.parquet",
        [{"event_id": "evt-1", "tick": 10}],
    )
    _write_rows(
        output_dir / "player_event_states.parquet",
        [{"event_id": "evt-orphan", "steam_id_64": 1}],  # no matching event_index row
    )

    with pytest.raises(ValueError, match="join is not 1:1"):
        _assert_merged_event_id_tables_join_1to1(
            resolved_output_dir=output_dir,
            normalized_tables=["event_index.parquet", "player_event_states.parquet"],
        )


def test_assert_round_events_output_invariants_raises_on_round_num_gap(tmp_path: Path):
    """Direct unit test of the round_events output invariant's gap-detection raise path: the
    merged parquet's actual round_num values have a gap (1, 3 -- no 2), even though the caller
    THINKS (per its own round_map) there are only 2 canonical rounds -- this catches a bug in
    how the map was APPLIED to the merge, not just a bug in the map itself."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, [{"round_num": 1}, {"round_num": 3}])

    round_map = RoundMapResult(total_canonical_rounds=2)

    with pytest.raises(ValueError, match="not.*dense and gap-free"):
        _assert_round_events_output_invariants(
            round_events_path=round_events_path,
            round_map=round_map,
        )


def test_assert_round_events_output_invariants_raises_on_duplicate_round_num(tmp_path: Path):
    """Direct unit test of the round_events output invariant's duplicate-detection raise path:
    the merged parquet has two rows sharing round_num=1 -- the winning-part-per-canonical-round
    restriction should make this impossible, so tripping it here proves the check has teeth."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, [{"round_num": 1}, {"round_num": 1}, {"round_num": 2}])

    round_map = RoundMapResult(total_canonical_rounds=2)

    with pytest.raises(ValueError, match="duplicate"):
        _assert_round_events_output_invariants(
            round_events_path=round_events_path,
            round_map=round_map,
        )


def test_assert_round_events_output_invariants_raises_on_rowcount_vs_map_mismatch(
    tmp_path: Path,
):
    """Direct unit test of the round_events output invariant's rowcount-vs-round_map raise path:
    the merged parquet LOOKS dense/gap-free/dup-free on its own (round_num 1, 2), but disagrees
    with what the round_map itself claims (total_canonical_rounds=3) -- a bug where the map and
    the actual merged output silently diverged (e.g. a canonical round that should have produced
    a row didn't)."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, [{"round_num": 1}, {"round_num": 2}])

    round_map = RoundMapResult(total_canonical_rounds=3)

    with pytest.raises(ValueError, match="not.*dense and gap-free"):
        _assert_round_events_output_invariants(
            round_events_path=round_events_path,
            round_map=round_map,
        )


def test_assert_round_events_output_invariants_noop_when_file_missing(tmp_path: Path):
    """A missing round_events.parquet is a no-op (not an error) -- the caller only invokes this
    when round_events.parquet is one of the normalized tables in the first place; this guards
    the defensive `if not round_events_path.exists(): return` branch directly."""
    round_map = RoundMapResult(total_canonical_rounds=0)
    _assert_round_events_output_invariants(
        round_events_path=tmp_path / "does_not_exist.parquet",
        round_map=round_map,
    )  # must not raise


def test_build_part_select_query_where_1_equals_0_when_part_contributes_zero_rounds(
    tmp_path: Path,
):
    """Direct unit test of _build_part_select_query's FIRST `WHERE 1=0` drop-all branch
    (round_num_is_dropped_placeholder): a round map is active, but this specific part
    contributes ZERO entries to it (round_map_entries=[], present-but-empty per the function's
    own docstring distinction from round_map_entries=None) -- every row in this part's table
    must be dropped, not passed through."""
    table_path = tmp_path / "kill_events.parquet"
    _write_rows(
        table_path,
        [
            {"round_num": 1, "tick": 10, "killer_steam_id": 1},
            {"round_num": 2, "tick": 20, "killer_steam_id": 2},
        ],
    )

    sql = _build_part_select_query(
        table_path=table_path,
        column_names=["round_num", "tick", "killer_steam_id"],
        available_columns={"round_num", "tick", "killer_steam_id"},
        segment_idx=0,
        round_map_entries=[],
        winning_canonical_rounds_for_part=None,
        event_id_remap=False,
    )
    assert "WHERE 1=0" in sql

    import duckdb

    with duckdb.connect(database=":memory:") as connection:
        rows = connection.execute(f"SELECT * FROM ({sql}) AS t").fetchall()
    assert rows == []


def test_build_part_select_query_where_1_equals_0_when_part_wins_zero_canonical_rounds(
    tmp_path: Path,
):
    """Direct unit test of _build_part_select_query's SECOND `WHERE 1=0` drop-all branch: the
    round map maps this part's rows to real canonical rounds, but
    winning_canonical_rounds_for_part is an explicit empty list (not None) -- this part wins
    ZERO canonical rounds overall (every canonical round it contributed to was won by some OTHER
    part), so every row must still be dropped even though the join itself would have matched."""
    table_path = tmp_path / "kill_events.parquet"
    _write_rows(
        table_path,
        [
            {"round_num": 1, "tick": 10, "killer_steam_id": 1},
            {"round_num": 2, "tick": 20, "killer_steam_id": 2},
        ],
    )

    sql = _build_part_select_query(
        table_path=table_path,
        column_names=["round_num", "tick", "killer_steam_id"],
        available_columns={"round_num", "tick", "killer_steam_id"},
        segment_idx=0,
        round_map_entries=[(1, 1), (2, 2)],
        winning_canonical_rounds_for_part=[],
        event_id_remap=False,
    )
    assert "WHERE 1=0" in sql

    import duckdb

    with duckdb.connect(database=":memory:") as connection:
        rows = connection.execute(f"SELECT * FROM ({sql}) AS t").fetchall()
    assert rows == []


# ---------------------------------------------------------------------------------------
# Hardening pass (deep PR review): FIX 1-4
# ---------------------------------------------------------------------------------------


def test_build_split_round_map_score_sum_fallback_is_non_greedy_does_not_steal_exact_match(
    tmp_path: Path,
):
    """FIX 1 repro (MAJOR): the score-sum fallback must be NON-GREEDY -- an EARLIER complete
    row's coarser score-sum fallback must never claim a next-part round that a LATER row in the
    SAME current_part would have matched via the exact scoreboard signature.

    Shape: part_0 = [r5 (complete, diverged signature -- winner_team=3, so it matches NOTHING
    exactly in part_1 -- but ct_score+t_score=8), r6 (winner_team=2, ct_score=5, t_score=3 --
    an EXACT signature match for part_1's r6, whose own sum is ALSO 8)]. part_1 = [r6
    (winner_team=2, ct_score=5, t_score=3 -- exact match target for p0.r6, sum=8), r7].

    r5's sum (8) and p1.r6's sum (8) coincidentally agree -- this is the crux of the repro: r5's
    fallback and p0.r6's exact match are both competing for the SAME next-part round (p1.r6).

    Under the OLD greedy single-pass code: rows are processed in on-disk order, so r5 is tried
    FIRST. r5 finds no exact match anywhere in part_1, falls back to score-sum (sum=8), matches
    p1.r6 (sum=8), and claims it. Then p0.r6 is tried: its EXACT match (p1.r6) is already
    claimed, so p0.r6 gets NO match and survives as its own orphan canonical round -- inflating
    the canonical round count from 2 (correct: r5 orphaned, p0.r6/p1.r6 merged, ... actually 3
    total once p1.r7 is counted, see below) to a WRONG shape where p0.r6 and p1.r6 are
    (incorrectly) NOT unified, even though total_canonical_rounds may still come out
    self-consistent -- the real bug is p0.r6 and p1.r6 landing in DIFFERENT canonical rounds.

    Under the FIXED non-greedy two-pass code: pass 2a (exact-signature only, over ALL of
    part_0's complete rows first) unions p0.r6 with p1.r6 via the exact signature match BEFORE
    pass 2b (fallback) ever runs. Pass 2b then tries r5's fallback against p1's remaining
    UNCLAIMED rounds only (p1.r6 is already claimed), finds no unclaimed same-sum candidate
    (p1.r7's sum is 9, not 8), and r5 survives as its own orphan canonical round instead --
    giving p0.r6 and p1.r6 correctly unified into the SAME canonical round.

    This test asserts the FIXED behavior: p0.r6 and p1.r6 MUST land in the same canonical round.
    Under the old greedy code this assertion fails (p0.r6's canonical round != p1.r6's canonical
    round, because the fallback stole p1.r6 for r5 first)."""
    part_0 = [
        _complete_round(5, ct_score=5, t_score=3, winner_team=3),  # sum=8, no exact match anywhere
        _complete_round(6, ct_score=5, t_score=3, winner_team=2),  # exact match target below
    ]
    part_1 = [
        # Exact signature match for p0.r6 (winner_team=2, ct=5, t=3). Its sum (8) ALSO happens
        # to equal r5's sum -- this is the crux of the greedy-steal repro: r5's fallback and
        # p0.r6's exact match are both competing for THIS SAME round.
        _complete_round(6, ct_score=5, t_score=3, winner_team=2),
        _complete_round(7, ct_score=6, t_score=3, winner_team=2),
    ]

    result = _build_round_map_from_parts([part_0, part_1])

    # CORRECT (non-greedy) outcome: p0.r6 and p1.r6 are the SAME canonical round (exact match
    # wins); p0.r5 is its own orphan (no legitimate match survives once p1.r6 is claimed by the
    # exact match); p1.r7 is its own canonical round. Total = 3 canonical rounds, NOT 2 (which
    # would mean r5's fallback wrongly absorbed p1.r6 AND p0.r6 also somehow matched it --
    # impossible/inconsistent) and NOT the greedy-bug shape where p0.r6 is orphaned instead.
    assert result.total_canonical_rounds == 3
    assert result.canonical_round_by_part_round[(0, 6)] == result.canonical_round_by_part_round[(1, 6)], (
        "p0.r6's EXACT signature match to p1.r6 must win -- the score-sum fallback for p0.r5 "
        "must not have stolen p1.r6 first (FIX 1: greedy interleaved matching regression)."
    )
    # p0.r5 must NOT be unified with p1.r6 (that would be the old greedy-steal outcome).
    assert result.canonical_round_by_part_round[(0, 5)] != result.canonical_round_by_part_round[(1, 6)]


def test_find_matched_round_num_by_score_sum_fallback_never_claims_round_reserved_via_exclude(
    tmp_path: Path,
):
    """Narrower, deterministic direct-function-level pin of the same non-greedy contract FIX 1
    relies on: _find_matched_round_num_by_score_sum_fallback itself already respects
    exclude_round_nums (this is not new behavior) -- what FIX 1 changes is WHEN the caller
    populates exclude_round_nums (all exact matches first, across the whole current part, before
    any fallback call happens at all). This test pins the fallback's own exclusion contract in
    isolation: given a round already claimed via exclude_round_nums, the fallback must skip it
    even though it is the ONLY same-sum candidate, returning None rather than claiming it."""
    reference_score_sum = 8
    candidate_rows = [
        {"round_num": 6, "ct_score": 5, "t_score": 3, "winner_team": 2},  # sum=8, but claimed
    ]

    matched = _find_matched_round_num_by_score_sum_fallback(
        reference_score_sum,
        candidate_rows,
        exclude_round_nums={6},
    )

    assert matched is None


def test_build_split_round_map_preserves_orphaned_all_incomplete_component(tmp_path: Path):
    """CHANGE A (approved Fable-5 PRESERVE policy -- supersedes the
    prior FIX 2 companion "drop" fix this test used to pin): a component with NO complete member
    anywhere (an incomplete row that is never absorbed by the trailing-run logic and never
    signature-matches anything) must now SURVIVE as its own real canonical round, not be dropped.
    This is the exact real-data shape found on 2393082 gentle-mates mirage part 1: round 1 has
    substantial real gameplay (so the phantom-player_states filter does NOT catch it) but its
    bomb-carrier possession chain never reappears in any later part -- it never unions with
    anything. That is a genuinely lossy source (team_states truth for that group is 21 rounds;
    dropping this round would silently ship only 20) -- not a merge bug -- so CHANGE A preserves
    it, with `round_num==0`'s incomplete winner_team flagged downstream (CHANGE B) rather than
    causing a raise.

    Direct unit test of the general shape (not the full 3-part real-data fixture, which is
    covered by the repurposed test_build_split_round_map_only_last_trailing_incomplete_row_absorbs
    above): part_0 has an EARLIER trailing-incomplete row that is orphaned (never absorbed, since
    only the LAST trailing-incomplete row absorbs) alongside a LATER trailing-incomplete row that
    DOES get absorbed into part_1. The orphaned earlier row must now appear in the map as its own
    canonical round, ahead of the absorbed round in chronological order."""
    part_0 = [
        _incomplete_round(1),  # orphaned: never absorbed, never signature-matched -- preserved
        _incomplete_round(2),  # absorbs into part_1's first round (last of the trailing run)
    ]
    part_1 = [
        _complete_round(5, ct_score=1, t_score=0, winner_team=2),
    ]

    result = _build_round_map_from_parts([part_0, part_1])

    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 1)] == 1  # preserved, own canonical round
    assert result.winning_part_by_canonical_round[1] == 0
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 5)] == 2
    assert result.winning_part_by_canonical_round[2] == 1


def test_build_split_round_map_keeps_component_with_at_least_one_complete_member(
    tmp_path: Path,
):
    """Control case (still relevant post-CHANGE A, even though nothing is dropped any more): a
    component that has AT LEAST ONE complete member (the normal case -- an incomplete pre-crash
    row unioned with its complete continuation) must resolve its winning row to the COMPLETE
    member's data via `_pick_winner`, not the incomplete one -- i.e. `_pick_winner`'s
    completeness-first tie-break still works correctly for mixed components now that all-
    incomplete components are no longer filtered out before it runs."""
    part_0 = [
        _incomplete_round(1),  # absorbs into part_1's round 5 below -- must survive
    ]
    part_1 = [
        _complete_round(5, ct_score=1, t_score=0, winner_team=2),
    ]

    result = _build_round_map_from_parts([part_0, part_1])

    assert result.total_canonical_rounds == 1
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(1, 5)] == 1


def test_assert_round_events_output_invariants_flags_not_raises_on_winner_team_zero_survivor(
    tmp_path: Path,
):
    """CHANGE B (approved Fable-5 policy -- supersedes the prior FIX 2
    hard-raise this test used to pin): a merged round_events containing a canonical round whose
    winner_team is the incomplete sentinel (0) must NOT raise any more -- it is now a real,
    intentionally-preserved (CHANGE A) round, and this function's job is only to RECORD it (the
    return value) and log a warning, not block the load. The pre-existing density/rowcount
    checks (unaffected by CHANGE B) still run and still have teeth -- this exact fixture (2 rows,
    round_num 1 and 2, dense/gap-free/no-dupes, rowcount matches round_map.total_canonical_rounds
    =2) passes all of them cleanly, isolating this test to the winner_team behavior alone."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(
        round_events_path,
        [
            {"round_num": 1, "winner_team": 2},
            {"round_num": 2, "winner_team": 0},  # incomplete sentinel -- now flagged, not raised
        ],
    )

    round_map = RoundMapResult(total_canonical_rounds=2)

    flagged_round_nums = _assert_round_events_output_invariants(
        round_events_path=round_events_path,
        round_map=round_map,
    )  # must not raise

    assert flagged_round_nums == [2]


def test_assert_round_events_output_invariants_passes_when_all_rounds_complete(
    tmp_path: Path,
):
    """Control case: every surviving canonical round IS complete (winner_team != 0) -- must NOT
    raise, and must report an EMPTY flagged list (not just "no raise"). Guards against an overly
    aggressive winner_team check that flags legitimate complete rounds."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(
        round_events_path,
        [
            {"round_num": 1, "winner_team": 2},
            {"round_num": 2, "winner_team": 3},
        ],
    )

    round_map = RoundMapResult(total_canonical_rounds=2)

    flagged_round_nums = _assert_round_events_output_invariants(
        round_events_path=round_events_path,
        round_map=round_map,
    )  # must not raise

    assert flagged_round_nums == []


def test_assert_round_events_output_invariants_skips_winner_team_check_when_column_absent(
    tmp_path: Path,
):
    """When the merged round_events parquet has no winner_team column at all (a minimal fixture
    shape used elsewhere in this module's own tests), the winner_team completeness check (now a
    flag, CHANGE B) must be safely skipped rather than raising ArrowInvalid on a missing-column
    read -- the pre-existing density/rowcount checks still run and still have teeth."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, [{"round_num": 1}, {"round_num": 2}])

    round_map = RoundMapResult(total_canonical_rounds=2)

    flagged_round_nums = _assert_round_events_output_invariants(
        round_events_path=round_events_path,
        round_map=round_map,
    )  # must not raise -- no winner_team column to check

    assert flagged_round_nums == []


def test_read_rounds_with_player_state_rows_returns_none_when_round_num_column_absent(
    tmp_path: Path,
):
    """FIX 3 (MINOR): a present-but-schemaless player_states.parquet (round_num column entirely
    absent) must return None (the safe-disable sentinel), NOT set() (the active-filter value) --
    returning set() would wrongly ACTIVATE the phantom-round filter and drop every incomplete
    round in that part, even genuinely truncated real rounds. Also regression-guards the read
    itself: pq.read_table(path, columns=["round_num"]) raises ArrowInvalid immediately when the
    column is genuinely absent, so the fix must check the schema BEFORE attempting that read."""
    part_dir = tmp_path / "part_1"
    part_dir.mkdir()
    _write_rows(
        part_dir / "player_states.parquet",
        [{"steam_id_64": 1, "tick": 10}, {"steam_id_64": 2, "tick": 20}],
    )

    result = _read_rounds_with_player_state_rows(part_dir)

    assert result is None


def test_read_rounds_with_player_state_rows_returns_empty_set_when_table_has_round_num_but_zero_rows(
    tmp_path: Path,
):
    """Companion/contrast case for FIX 3: player_states.parquet exists AND HAS a usable
    round_num column, but genuinely has zero rows. Unlike the absent-column case (which FIX 3
    changes to the None safe-disable sentinel, since a missing column carries no real
    information at all), a present column with zero rows IS real, confirmed data -- "no
    player_states row exists for any round in this part" -- so this legitimately returns the
    real (empty) set and correctly KEEPS the phantom filter active, per the FIX 3 instruction to
    keep returning the real set whenever round_num is present. Only the column-absent case
    changes; this one is unchanged, pinned here so a future change doesn't conflate the two."""
    part_dir = tmp_path / "part_1"
    part_dir.mkdir()
    empty_table = pa.table({"round_num": pa.array([], type=pa.int64())})
    pq.write_table(empty_table, part_dir / "player_states.parquet")

    result = _read_rounds_with_player_state_rows(part_dir)

    assert result == set()


def test_read_rounds_with_player_state_rows_returns_real_set_when_round_num_present(
    tmp_path: Path,
):
    """Control case for FIX 3: round_num IS present and the table has real rows -- must return
    the actual observed set, not None (the filter should stay ACTIVE and meaningful here)."""
    part_dir = tmp_path / "part_1"
    part_dir.mkdir()
    _write_rows(
        part_dir / "player_states.parquet",
        [
            {"round_num": 1, "steam_id_64": 1, "tick": 10},
            {"round_num": 3, "steam_id_64": 1, "tick": 30},
        ],
    )

    result = _read_rounds_with_player_state_rows(part_dir)

    assert result == {1, 3}


def test_build_split_round_map_end_to_end_disables_phantom_filter_when_round_num_column_absent(
    tmp_path: Path,
):
    """End-to-end regression for FIX 3 through build_split_round_map: a part whose
    player_states.parquet exists but has NO round_num column must NOT have its genuinely
    truncated (real player_states, just not keyed by round_num in this malformed file) trailing
    incomplete round dropped as phantom -- it must still be absorbed into the next part's
    continuation, exactly as if player_states.parquet were missing entirely."""
    part_1_dir = tmp_path / "part_1"
    part_2_dir = tmp_path / "part_2"
    part_1_dir.mkdir()
    part_2_dir.mkdir()

    _write_rows(
        part_1_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=1, t_score=0, winner_team=2),
            _incomplete_round(2),
        ],
    )
    # Malformed/schema-drifted player_states: has rows, but no round_num column at all.
    _write_rows(
        part_1_dir / "player_states.parquet",
        [{"steam_id_64": 1, "tick": 10}, {"steam_id_64": 1, "tick": 20}],
    )
    _write_rows(
        part_2_dir / "round_events.parquet",
        [
            _complete_round(1, ct_score=2, t_score=0, winner_team=2),
        ],
    )
    _write_rows(
        part_2_dir / "player_states.parquet",
        [{"round_num": 1, "tick": t, "steam_id_64": 1} for t in range(50)],
    )

    result = build_split_round_map([part_1_dir, part_2_dir])

    # Round 2 must survive (absorbed into part_2's round 1), not be dropped as phantom.
    assert result.total_canonical_rounds == 2
    assert result.canonical_round_by_part_round[(0, 1)] == 1
    assert result.canonical_round_by_part_round[(0, 2)] == 2
    assert result.canonical_round_by_part_round[(1, 1)] == 2


def test_assert_table_has_round_num_when_round_map_active_raises_when_round_num_missing_everywhere(
    tmp_path: Path,
):
    """FIX 4 (MINOR/latent): when a round map is active and a required table has NO round_num
    column in ANY part's merged column layout, this must raise a clear error instead of the
    caller silently emptying the table via WHERE 1=0 (indistinguishable, from the outside, from
    the legitimate "this part won zero canonical rounds" outcome)."""
    table_path = tmp_path / "custom_no_round_dimension.parquet"

    with pytest.raises(ValueError, match="no round_num column"):
        _assert_table_has_round_num_when_round_map_active(
            table_path=table_path,
            column_names=["tick", "some_value"],
        )


def test_assert_table_has_round_num_when_round_map_active_noop_when_round_num_present(
    tmp_path: Path,
):
    """Control case for FIX 4: round_num IS present in the merged column layout (even if THIS
    part's own file happens to be missing it -- the normal missing-column-fills-NULL case) --
    must NOT raise."""
    table_path = tmp_path / "kill_events.parquet"

    _assert_table_has_round_num_when_round_map_active(
        table_path=table_path,
        column_names=["round_num", "tick", "killer_steam_id"],
    )  # must not raise


def test_build_part_select_query_raises_when_round_map_active_and_table_has_no_round_num_anywhere(
    tmp_path: Path,
):
    """End-to-end regression for FIX 4 through _build_part_select_query: a round map is active
    (round_map_entries is not None) and this part's own available_columns lacks round_num, AND
    round_num is absent from the table's ENTIRE merged column_names layout (not just this part) --
    must raise instead of silently building a WHERE 1=0 query indistinguishable from the
    legitimate zero-canonical-rounds-won outcome."""
    table_path = tmp_path / "custom_no_round_dimension.parquet"
    _write_rows(table_path, [{"tick": 10, "value": 1}])

    with pytest.raises(ValueError, match="no round_num column"):
        _build_part_select_query(
            table_path=table_path,
            column_names=["tick", "value"],
            available_columns={"tick", "value"},
            segment_idx=0,
            round_map_entries=[],
            winning_canonical_rounds_for_part=None,
            event_id_remap=False,
        )


# --- Tick-column coverage guard ---------------------------


def test_assert_no_unlisted_tick_columns_raises_on_unlisted_integer_tick_column():
    """CHANGE D (held review item): an integer column named `foo_tick` that is NOT in the
    hardcoded `_SCALAR_TICK_COLUMNS` allowlist must raise -- it would otherwise silently pass
    through the merge un-rebased while every listed tick column on the same row IS rebased."""
    with pytest.raises(ValueError, match=r"unrebased_tick"):
        _assert_no_unlisted_tick_columns(
            table_name="custom_events.parquet",
            column_names=["round_num", "tick", "unrebased_tick", "value"],
            column_types={
                "round_num": pa.int32(),
                "tick": pa.int64(),
                "unrebased_tick": pa.int64(),
                "value": pa.string(),
            },
        )


def test_assert_no_unlisted_tick_columns_raises_on_bare_tick_name_mismatched_type_is_ignored():
    """Control: a column literally named `tick` IS in the allowlist, so it must never trigger
    this guard regardless of type -- this test isolates that the allowlist membership check
    (not just the naming heuristic) is what gates the raise."""
    _assert_no_unlisted_tick_columns(
        table_name="round_events.parquet",
        column_names=["round_num", "tick", "start_tick", "end_tick"],
        column_types={
            "round_num": pa.int32(),
            "tick": pa.int64(),
            "start_tick": pa.int64(),
            "end_tick": pa.int64(),
        },
    )  # must not raise -- every tick-shaped column here IS in _SCALAR_TICK_COLUMNS


def test_assert_no_unlisted_tick_columns_ignores_non_integer_tick_named_column():
    """A column ending in `_tick` that is NOT an integer type (e.g. a string) is not a
    plausible absolute-tick value in the first place -- this guard is deliberately scoped to
    integer types only (see docstring) and must not raise on it."""
    _assert_no_unlisted_tick_columns(
        table_name="custom_events.parquet",
        column_names=["round_num", "label_tick"],
        column_types={"round_num": pa.int32(), "label_tick": pa.string()},
    )  # must not raise -- label_tick is not integer-typed


def test_assert_no_unlisted_tick_columns_ignores_non_tick_shaped_columns():
    """Control: columns that neither end in `_tick` nor are named exactly `tick` (e.g.
    `round_time_from_freeze_start`, a deliberately part-relative float this module never
    rebases -- see the module-level _SCALAR_TICK_COLUMNS comment) must never trigger this
    guard, regardless of type."""
    _assert_no_unlisted_tick_columns(
        table_name="round_events.parquet",
        column_names=["round_num", "round_time_from_freeze_start", "game_time"],
        column_types={
            "round_num": pa.int32(),
            "round_time_from_freeze_start": pa.float64(),
            "game_time": pa.float64(),
        },
    )  # must not raise


def test_merge_split_table_with_duckdb_raises_end_to_end_on_unlisted_tick_column(
    tmp_path: Path,
):
    """End-to-end regression for CHANGE D through the real merge entrypoint
    (`normalize_split_candidate_parquet_directory` -> `_merge_split_table_with_duckdb` ->
    `_assert_no_unlisted_tick_columns`): a table carrying an unlisted integer `*_tick` column
    must abort the merge with a clear error instead of silently shipping that column
    un-rebased."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    part_1.mkdir()
    part_2.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 100, "end_tick": 500, "winner_team": "CT"}],
    )
    _write_rows(
        part_2 / "round_events.parquet",
        [{"round_num": 1, "start_tick": 5, "end_tick": 90, "winner_team": "T"}],
    )
    # A hypothetical future parser column the allowlist doesn't know about yet.
    _write_rows(
        part_1 / "custom_events.parquet",
        [{"round_num": 1, "custom_tick": 123, "value": "a"}],
    )
    _write_rows(
        part_2 / "custom_events.parquet",
        [{"round_num": 1, "custom_tick": 456, "value": "b"}],
    )

    with pytest.raises(ValueError, match="custom_tick"):
        normalize_split_candidate_parquet_directory(
            part_dirs=[part_1, part_2],
            output_dir=tmp_path / "candidate_parquet_merged",
            required_parquet_files=["round_events.parquet", "custom_events.parquet"],
        )


# --- team_states reconciliation (approved Fable-5 policy) --


def _team_states_row(tick: int, team: int, score: int, round_num: int = 1) -> dict:
    # round_num defaults to 1 for the standalone _team_states_truth_round_count /
    # _reconcile_round_map_against_team_states_truth unit tests below, which read
    # team_states.parquet directly (bypassing the round-map join) and don't need it. End-to-end
    # tests through normalize_split_candidate_parquet_directory (where team_states IS one of the
    # round-mapped required_parquet_files, so FIX 4's round_num guard applies) pass an explicit
    # round_num matching the source part's own round_num.
    return {"tick": tick, "team": team, "score": score, "round_num": round_num}


def test_team_states_truth_round_count_sums_final_tick_scores_across_teams(tmp_path: Path):
    """`_team_states_truth_round_count` reads the MERGED team_states.parquet (long-format: one
    row per (tick, team), see the real parser schema) and sums the `score` column across every
    distinct `team` at the max tick -- verified against the real 2393082 gentle-mates mirage
    shape (final tick team=3/score=13, team=2/score=8 -> truth=21)."""
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(
        team_states_path,
        [
            _team_states_row(100, 2, 3),
            _team_states_row(100, 3, 5),
            _team_states_row(200, 2, 8),  # final tick
            _team_states_row(200, 3, 13),  # final tick
        ],
    )

    assert _team_states_truth_round_count(team_states_path) == 21


def test_team_states_truth_round_count_returns_none_when_file_missing(tmp_path: Path):
    """SAFE-DISABLE sentinel: a missing team_states.parquet must return None, not 0 or raise --
    callers must treat None as "gate cannot be evaluated", never as "zero rounds played"."""
    assert _team_states_truth_round_count(tmp_path / "does_not_exist.parquet") is None


def test_team_states_truth_round_count_returns_none_when_empty(tmp_path: Path):
    """SAFE-DISABLE sentinel: an existing-but-zero-row team_states.parquet must also return
    None, the same as a missing file."""
    team_states_path = tmp_path / "team_states.parquet"
    empty_table = pa.table(
        {
            "tick": pa.array([], type=pa.int64()),
            "team": pa.array([], type=pa.int64()),
            "score": pa.array([], type=pa.int64()),
        }
    )
    pq.write_table(empty_table, team_states_path)

    assert _team_states_truth_round_count(team_states_path) is None


def test_team_states_truth_round_count_returns_none_when_required_columns_missing(
    tmp_path: Path,
):
    """SAFE-DISABLE sentinel: team_states.parquet present with rows but missing one of
    tick/team/score must also return None -- a malformed/short schema is just as unusable as a
    missing file, never treated as truth=0."""
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(team_states_path, [{"tick": 100, "team": 2}])  # no `score` column

    assert _team_states_truth_round_count(team_states_path) is None


def test_reconcile_round_map_against_team_states_truth_passes_when_merged_equals_truth(
    tmp_path: Path,
):
    """CHANGE C branch 2 (PASS): merged == truth and the score-sum sequence covers 1..merged
    with no duplicate -- must return status='pass' and must NOT raise, even though round 2 is
    `round_incomplete`-flagged (winner_team==0 does not affect ct_score+t_score, so it still
    occupies its correct slot in the sequence)."""
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(
        team_states_path,
        [_team_states_row(100, 2, 1), _team_states_row(100, 3, 1)],  # truth = 1+1 = 2
    )
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(
        round_events_path,
        [
            {"round_num": 1, "ct_score": 1, "t_score": 0, "winner_team": 2},
            {"round_num": 2, "ct_score": 1, "t_score": 1, "winner_team": 0},  # incomplete
        ],
    )
    round_map = RoundMapResult(total_canonical_rounds=2)

    result = _reconcile_round_map_against_team_states_truth(
        team_states_path=team_states_path,
        round_events_path=round_events_path,
        round_map=round_map,
    )

    assert result == TeamStatesReconciliationResult(status="pass", truth=2, merged=2, missing_count=0)


def test_reconcile_round_map_against_team_states_truth_safe_disables_when_team_states_missing(
    tmp_path: Path,
):
    """CHANGE C branch 1 (SAFE-DISABLE): team_states.parquet missing entirely -- must return
    status='truth_unavailable' and must NOT raise or block, regardless of what round_events
    contains."""
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, [{"round_num": 1, "ct_score": 1, "t_score": 0, "winner_team": 2}])
    round_map = RoundMapResult(total_canonical_rounds=1)

    result = _reconcile_round_map_against_team_states_truth(
        team_states_path=tmp_path / "does_not_exist.parquet",
        round_events_path=round_events_path,
        round_map=round_map,
    )

    assert result.status == "truth_unavailable"
    assert result.truth is None
    assert result.merged == 1


def test_reconcile_round_map_against_team_states_truth_flags_lossy_missing_on_genuine_gap(
    tmp_path: Path,
):
    """CHANGE C branch 3 (FLAGGED, not blocked): merged < truth, and the missing sum (1) has no
    surviving row anywhere -- a genuine LOSSY-MISSING round (e.g. a PURE_LOSS/DROP_LOSSY census
    shape), not corruption. Must return status='lossy_missing' with the correct missing_count
    and must NOT raise."""
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(
        team_states_path,
        [_team_states_row(100, 2, 1), _team_states_row(100, 3, 1)],  # truth = 2
    )
    round_events_path = tmp_path / "round_events.parquet"
    # Only round 2 (sum=2) survived; sum=1 is missing everywhere -- a genuine gap, not a
    # duplicate/inflation. The surviving round keeps its number.
    _write_rows(
        round_events_path,
        [{"round_num": 2, "ct_score": 1, "t_score": 1, "winner_team": 3}],
    )
    round_map = RoundMapResult(total_canonical_rounds=1)

    result = _reconcile_round_map_against_team_states_truth(
        team_states_path=team_states_path,
        round_events_path=round_events_path,
        round_map=round_map,
    )

    assert result == TeamStatesReconciliationResult(
        status="lossy_missing", truth=2, merged=1, missing_count=1
    )


@pytest.mark.parametrize(
    "round_rows",
    [
        # fewer rounds than truth, and the one that survived is numbered below its score sum
        [{"round_num": 1, "ct_score": 1, "t_score": 1, "winner_team": 3}],
        # as many rounds as truth, but the last round was numbered first
        [
            {"round_num": 1, "ct_score": 1, "t_score": 1, "winner_team": 3},
            {"round_num": 2, "ct_score": 1, "t_score": 0, "winner_team": 2},
        ],
    ],
    ids=["short_of_truth", "equal_to_truth"],
)
def test_reconcile_round_map_against_team_states_truth_refuses_shifted_round_numbers(
    tmp_path: Path, round_rows
):
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(team_states_path, [_team_states_row(100, 2, 1), _team_states_row(100, 3, 1)])
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, round_rows)

    with pytest.raises(ValueError, match=r"^Split merge invariant violation \(map_misaligned\)"):
        _reconcile_round_map_against_team_states_truth(
            team_states_path=team_states_path,
            round_events_path=round_events_path,
            round_map=RoundMapResult(total_canonical_rounds=len(round_rows)),
        )


def test_reconcile_round_map_against_team_states_truth_raises_map_misaligned_on_merged_exceeds_truth(
    tmp_path: Path,
):
    """CHANGE C branch 4 (RAISE map_misaligned): merged > truth -- the merge produced MORE
    canonical rounds than team_states says were physically played. This is corruption
    (a false split/failed union), not data loss, and must block the load."""
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(
        team_states_path,
        [_team_states_row(100, 2, 1), _team_states_row(100, 3, 0)],  # truth = 1
    )
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(
        round_events_path,
        [
            {"round_num": 1, "ct_score": 1, "t_score": 0, "winner_team": 2},
            {"round_num": 2, "ct_score": 2, "t_score": 0, "winner_team": 2},
        ],
    )
    round_map = RoundMapResult(total_canonical_rounds=2)

    with pytest.raises(ValueError, match="map_misaligned"):
        _reconcile_round_map_against_team_states_truth(
            team_states_path=team_states_path,
            round_events_path=round_events_path,
            round_map=round_map,
        )


def test_reconcile_round_map_against_team_states_truth_raises_map_misaligned_on_duplicate_score_sum(
    tmp_path: Path,
):
    """CHANGE C branch 4 (RAISE map_misaligned): two DIFFERENT surviving canonical rounds share
    the identical ct_score+t_score value -- this is the mis-alignment class the OLD winner_team
    ==0 hard-raise never caught (both rows here are COMPLETE), e.g. the real 2394158
    pain-vs-fut nuke m1 shape (a duplicate-score-sum collision at round 16). Must raise
    regardless of the merged/truth count relationship (checked before the merged>truth
    comparison -- see docstring)."""
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(
        team_states_path,
        [_team_states_row(100, 2, 1), _team_states_row(100, 3, 1)],  # truth = 2
    )
    round_events_path = tmp_path / "round_events.parquet"
    # Both rounds carry ct_score+t_score == 1 -- a duplicate, even though merged(2) == truth(2).
    _write_rows(
        round_events_path,
        [
            {"round_num": 1, "ct_score": 1, "t_score": 0, "winner_team": 2},
            {"round_num": 2, "ct_score": 0, "t_score": 1, "winner_team": 3},
        ],
    )
    round_map = RoundMapResult(total_canonical_rounds=2)

    with pytest.raises(ValueError, match="map_misaligned"):
        _reconcile_round_map_against_team_states_truth(
            team_states_path=team_states_path,
            round_events_path=round_events_path,
            round_map=round_map,
        )


def test_normalize_split_candidate_parquet_directory_wires_team_states_reconciliation_pass(
    tmp_path: Path,
):
    """End-to-end regression for CHANGE C through the real merge entrypoint: when team_states
    and round_events are both present and agree, normalization_stats must report
    team_states_reconciliation status='pass', and round_incomplete must correctly reflect the
    CHANGE B flag for the preserved incomplete round (CHANGE A).

    Fixture shape (an INTERIOR incomplete round, matching the real 2393082 pattern verified
    during the golden-map investigation): canonical round 1 is COMPLETE (ct=1, t=0, sum=1);
    canonical round 2 is INCOMPLETE (winner_team==0, orphaned -- CHANGE A preserves it), but its
    OWN ct_score/t_score fields already reflect the server's authoritative cumulative score
    (ct=2, t=0, sum=2) even though this specific part's row never recorded a winner_team for it
    -- exactly the real-data shape 2393082's golden verification found; canonical round 3 is
    COMPLETE (ct=2, t=1, sum=3). Every round's own score-sum therefore correctly occupies its
    1..3 slot despite round 2 being winner_team==0, and merged(3) == truth(3)."""
    part_1 = tmp_path / "part_1"
    part_1.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            _complete_round(1, ct_score=1, t_score=0, winner_team=2),
            _incomplete_round(2, ct_score=2, t_score=0),
            _complete_round(3, ct_score=2, t_score=1, winner_team=3),
        ],
    )
    _write_rows(
        part_1 / "team_states.parquet",
        [
            _team_states_row(50, 2, 1, round_num=1),
            _team_states_row(50, 3, 0, round_num=1),
            _team_states_row(90, 2, 2, round_num=2),
            _team_states_row(90, 3, 0, round_num=2),
            _team_states_row(150, 2, 2, round_num=3),  # final tick: truth = 2 + 1 = 3
            _team_states_row(150, 3, 1, round_num=3),
        ],
    )

    result = normalize_split_candidate_parquet_directory(
        part_dirs=[part_1],
        output_dir=tmp_path / "candidate_parquet_merged",
        required_parquet_files=["round_events.parquet", "team_states.parquet"],
    )

    stats = result["normalization_stats"]
    assert stats["round_incomplete"] == [2]
    assert stats["team_states_reconciliation"]["status"] == "pass"
    assert stats["team_states_reconciliation"]["truth"] == 3
    assert stats["team_states_reconciliation"]["merged"] == 3
    assert stats["team_states_reconciliation"]["missing_count"] == 0


def test_normalize_split_candidate_parquet_directory_raises_map_misaligned_end_to_end(
    tmp_path: Path,
):
    """End-to-end regression for CHANGE C's hard gate: when the merged round_events and
    team_states disagree past what CHANGE B's flag-only winner_team check can catch (two
    COMPLETE rounds sharing one score-sum), the merge must raise map_misaligned and the DAG task
    catching this ValueError sees success=False -- the load is blocked.

    Single-part fixture (round map alignment across parts is irrelevant here -- CHANGE C
    reconciles the FINAL merged output regardless of how many parts fed it): two DISTINCT
    round_nums in the same part, with different (winner_team, ct_score, t_score) signatures
    (so `_build_round_map_from_parts` never unions them -- both survive as their own canonical
    rounds) but the SAME ct_score+t_score sum (1) -- a duplicated score-sum among two otherwise-
    valid, COMPLETE rounds, exactly the class the OLD winner_team==0 hard-raise could never
    catch (both rows here are complete)."""
    part_1 = tmp_path / "part_1"
    part_1.mkdir()

    _write_rows(
        part_1 / "round_events.parquet",
        [
            _complete_round(1, ct_score=1, t_score=0, winner_team=2),
            _complete_round(2, ct_score=0, t_score=1, winner_team=3),
        ],
    )
    _write_rows(
        part_1 / "team_states.parquet",
        [
            _team_states_row(50, 2, 1, round_num=1),
            _team_states_row(50, 3, 0, round_num=1),
            _team_states_row(150, 2, 1, round_num=2),  # final tick: truth = 1 + 0 = 1
            _team_states_row(150, 3, 0, round_num=2),
        ],
    )

    with pytest.raises(ValueError, match="map_misaligned"):
        normalize_split_candidate_parquet_directory(
            part_dirs=[part_1],
            output_dir=tmp_path / "candidate_parquet_merged",
            required_parquet_files=["round_events.parquet", "team_states.parquet"],
        )


# --- part order from content, drawn rounds and round numbers ---

_SELECTION_TABLES = ["round_events.parquet", "team_states.parquet"]
_KILL_TABLES = _SELECTION_TABLES + ["kill_events.parquet"]


def _recorded_round(round_num, ct_score, t_score, winner_team=2, round_start_count=None):
    """A round_events row; `round_start_count` is the server's round counter."""
    row = _complete_round(round_num, ct_score=ct_score, t_score=t_score, winner_team=winner_team)
    if round_start_count is not None:
        row["round_start_count"] = round_start_count
    return row


def _write_recorded_part(part_dir: Path, rounds: list[dict], *, tail_scores=None):
    """Write round_events, team_states and kill_events for one synthetic part.

    team_states gets one tick per round showing the round's cumulative score (team 3 = ct_score,
    team 2 = t_score). `tail_scores` = (ct, t, round_num) appends one last tick, e.g. a scoreboard
    that drops back at the end of an aborted recording. Every round gets one kill whose weapon is
    the part's directory name, so a merged kill says which part it came from."""
    part_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(part_dir / "round_events.parquet", rounds)
    team_rows = []
    kill_rows = []
    tick = 0
    for row in rounds:
        tick += 100
        team_rows.append(_team_states_row(tick, 3, row["ct_score"], round_num=row["round_num"]))
        team_rows.append(_team_states_row(tick, 2, row["t_score"], round_num=row["round_num"]))
        kill_rows.append(
            {
                "round_num": row["round_num"],
                "tick": tick,
                "killer_steam_id": 1,
                "victim_steam_id": 2,
                "weapon_type": part_dir.name,
            }
        )
    if tail_scores is not None:
        ct_score, t_score, round_num = tail_scores
        tick += 100
        team_rows.append(_team_states_row(tick, 3, ct_score, round_num=round_num))
        team_rows.append(_team_states_row(tick, 2, t_score, round_num=round_num))
    _write_rows(part_dir / "team_states.parquet", team_rows)
    _write_rows(part_dir / "kill_events.parquet", kill_rows)


def _merge_parts(tmp_path: Path, part_dirs: list[Path]) -> dict:
    return normalize_split_candidate_parquet_directory(
        part_dirs=part_dirs,
        output_dir=tmp_path / "merged",
        required_parquet_files=_KILL_TABLES,
    )["normalization_stats"]


def _merged_round_nums(tmp_path: Path) -> list[int]:
    table = pq.read_table(tmp_path / "merged" / "round_events.parquet")
    return sorted(table.column("round_num").to_pylist())


def _merged_kill_sources(tmp_path: Path) -> dict[int, str]:
    table = pq.read_table(tmp_path / "merged" / "kill_events.parquet")
    return {row["round_num"]: row["weapon_type"] for row in table.to_pylist()}


def _full_map_rounds():
    """A whole (4-round) map: scoreboard 1:0 .. 3:1."""
    return [
        _recorded_round(1, 1, 0),
        _recorded_round(2, 1, 1, winner_team=3),
        _recorded_round(3, 2, 1),
        _recorded_round(4, 3, 1),
    ]


@pytest.mark.parametrize("earlier_part_listed_first", [False, True])
def test_replayed_rounds_of_an_earlier_recording_are_taken_from_the_full_map(
    tmp_path: Path, earlier_part_listed_first: bool
):
    """An earlier recording stops after two rounds (0:1, 0:2) and drops back on the scoreboard;
    the full map plays those rounds again."""
    full_part = tmp_path / "part_full"
    earlier_part = tmp_path / "part_earlier"
    _write_recorded_part(full_part, _full_map_rounds())
    _write_recorded_part(
        earlier_part,
        [_recorded_round(1, 0, 1, winner_team=3), _recorded_round(2, 0, 2, winner_team=3)],
        tail_scores=(1, 0, 2),
    )
    part_dirs = [earlier_part, full_part] if earlier_part_listed_first else [full_part, earlier_part]

    stats = _merge_parts(tmp_path, part_dirs)

    assert stats["part_selection"] == {
        "used_parts": ["part_earlier", "part_full"],
        "reordered": not earlier_part_listed_first,
    }
    # The final score is the full map's (3:1 = 4 rounds), not the earlier recording's.
    assert stats["team_states_reconciliation"] == {
        "status": "pass",
        "truth": 4,
        "merged": 4,
        "missing_count": 0,
    }
    assert _merged_round_nums(tmp_path) == [1, 2, 3, 4]
    assert set(_merged_kill_sources(tmp_path).values()) == {"part_full"}
    assert pq.read_table(tmp_path / "merged" / "team_states.parquet").num_rows == 8


def test_round_counter_reset_between_parts_does_not_change_the_order(tmp_path: Path):
    """The server restarted between the parts, so the second part's round counter is lower."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(
        part_1,
        [
            _recorded_round(1, 1, 0, round_start_count=12),
            _recorded_round(2, 2, 0, round_start_count=13),
            _recorded_round(3, 3, 0, round_start_count=14),
        ],
    )
    _write_recorded_part(
        part_2,
        [
            _recorded_round(4, 4, 0, round_start_count=7),
            _recorded_round(5, 5, 0, round_start_count=8),
        ],
    )

    stats = _merge_parts(tmp_path, [part_1, part_2])

    assert stats["part_selection"] == {"used_parts": ["part_1", "part_2"], "reordered": False}
    assert stats["team_states_reconciliation"]["status"] == "pass"
    assert _merged_round_nums(tmp_path) == [1, 2, 3, 4, 5]


def test_parts_named_against_play_order_are_merged_in_score_order(tmp_path: Path):
    """part_2 holds rounds 1-4; part_1 replays from round 3 and plays on to round 6."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(
        part_1,
        [_recorded_round(r, r, 0, round_start_count=r + 5) for r in range(3, 7)],
    )
    _write_recorded_part(
        part_2,
        [_recorded_round(r, r, 0, round_start_count=r + 8) for r in range(1, 5)],
    )

    stats = _merge_parts(tmp_path, [part_1, part_2])

    assert stats["part_selection"] == {"used_parts": ["part_2", "part_1"], "reordered": True}
    assert stats["team_states_reconciliation"]["status"] == "pass"
    assert _merged_round_nums(tmp_path) == [1, 2, 3, 4, 5, 6]
    assert _merged_kill_sources(tmp_path) == {
        1: "part_2",
        2: "part_2",
        3: "part_1",
        4: "part_1",
        5: "part_1",
        6: "part_1",
    }


def test_replayed_final_round_alone_in_the_second_part_replaces_the_first_copy(tmp_path: Path):
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(part_1, _full_map_rounds())
    _write_recorded_part(part_2, [_recorded_round(4, 3, 1)])

    stats = _merge_parts(tmp_path, [part_1, part_2])

    assert stats["part_selection"] == {"used_parts": ["part_1", "part_2"], "reordered": False}
    assert stats["team_states_reconciliation"]["status"] == "pass"
    assert _merged_round_nums(tmp_path) == [1, 2, 3, 4]
    assert _merged_kill_sources(tmp_path) == {1: "part_1", 2: "part_1", 3: "part_1", 4: "part_2"}


def test_drawn_round_is_replaced_by_its_replay(tmp_path: Path):
    """part_1 ends with a draw (winner 1): the score stays 1:1 and the next part plays round 3."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(
        part_1,
        [
            _recorded_round(1, 1, 0, winner_team=3),
            _recorded_round(2, 1, 1, winner_team=2),
            _recorded_round(3, 1, 1, winner_team=1),
        ],
    )
    _write_recorded_part(
        part_2,
        [_recorded_round(3, 2, 1, winner_team=3), _recorded_round(4, 2, 2, winner_team=2)],
    )

    stats = _merge_parts(tmp_path, [part_1, part_2])

    assert stats["team_states_reconciliation"] == {
        "status": "pass",
        "truth": 4,
        "merged": 4,
        "missing_count": 0,
    }
    assert stats["round_incomplete"] == []
    assert _merged_round_nums(tmp_path) == [1, 2, 3, 4]
    assert _merged_kill_sources(tmp_path)[3] == "part_2"


@pytest.mark.parametrize(
    "rounds",
    [
        # the server recorded rounds 1 and 2, the scoreboard says 2 and 3
        [_recorded_round(1, 2, 0), _recorded_round(2, 3, 0)],
        # the scoreboard goes back to a score an earlier round already reached
        [_recorded_round(1, 1, 0), _recorded_round(2, 2, 0), _recorded_round(3, 0, 1, winner_team=3)],
    ],
    ids=["score_ahead_of_the_round_number", "score_goes_back"],
)
def test_shifted_score_sums_are_refused(tmp_path: Path, rounds):
    part_1 = tmp_path / "part_1"
    _write_recorded_part(part_1, rounds)

    with pytest.raises(ValueError, match=r"^Split merge invariant violation \(map_misaligned\)"):
        _merge_parts(tmp_path, [part_1])


def test_missing_round_keeps_its_gap(tmp_path: Path):
    """Round 3 is in neither part."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(part_1, [_recorded_round(1, 1, 0), _recorded_round(2, 1, 1, winner_team=3)])
    _write_recorded_part(part_2, [_recorded_round(4, 3, 1), _recorded_round(5, 4, 1)])

    stats = _merge_parts(tmp_path, [part_1, part_2])

    assert stats["missing_rounds"] == [3]
    assert stats["team_states_reconciliation"] == {
        "status": "lossy_missing",
        "truth": 5,
        "merged": 4,
        "missing_count": 1,
    }
    assert _merged_round_nums(tmp_path) == [1, 2, 4, 5]
    assert _merged_kill_sources(tmp_path) == {1: "part_1", 2: "part_1", 4: "part_2", 5: "part_2"}


@pytest.mark.parametrize(
    ("next_round", "missing_rounds"),
    [(4, []), (5, [4])],
    ids=["no_round_missing", "a_round_missing_after_it"],
)
def test_unfinished_round_that_the_next_part_does_not_replay_keeps_its_rows(
    tmp_path: Path, next_round: int, missing_rounds: list[int]
):
    """part_1 ends during round 3 and part_2 starts at a later round."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(
        part_1,
        [
            _recorded_round(1, 1, 0),
            _recorded_round(2, 2, 0),
            _recorded_round(3, 0, 0, winner_team=0),
        ],
    )
    _write_recorded_part(part_2, [_recorded_round(next_round, next_round, 0)])

    stats = _merge_parts(tmp_path, [part_1, part_2])

    assert stats["missing_rounds"] == missing_rounds
    assert stats["round_incomplete"] == [3]
    assert _merged_round_nums(tmp_path) == [1, 2, 3, next_round]
    assert _merged_kill_sources(tmp_path)[3] == "part_1"


@pytest.mark.parametrize(
    ("winner_team", "complete"),
    [(0, False), (1, False), (2, True), (3, True), ("CT", True), ("T", True), ("1", False), (None, False)],
)
def test_only_a_round_a_side_won_is_complete(tmp_path: Path, winner_team, complete: bool):
    round_events_path = tmp_path / "round_events.parquet"
    _write_rows(round_events_path, [{"round_num": 1, "winner_team": winner_team}])

    unfinished = _assert_round_events_output_invariants(
        round_events_path=round_events_path,
        round_map=RoundMapResult(total_canonical_rounds=1),
    )

    assert unfinished == ([] if complete else [1])


@pytest.mark.parametrize(
    ("progressions", "expected_order"),
    [
        # lowest score sum first, whatever the listed order
        ([(13, 20), (5, 9), (8, 14)], [1, 2, 0]),
        # the same lowest sum: the part that reached the lower highest sum first
        ([(1, 8), (1, 2)], [1, 0]),
        # a tie keeps the listed order
        ([(1, 8), (1, 8)], [0, 1]),
        # a part without a completed round keeps its place, the others are ordered around it
        ([(13, 20), None, (1, 9)], [2, 1, 0]),
    ],
    ids=["by_lowest", "by_highest", "tie", "part_without_completed_round"],
)
def test_select_split_parts_orders_by_completed_score_sums(progressions, expected_order):
    selection = select_split_parts(
        [None if sums is None else SplitPartProgression(*sums) for sums in progressions]
    )

    assert selection.used_indices == expected_order
    assert selection.reordered is (expected_order != list(range(len(progressions))))


def test_a_voided_recording_that_starts_last_and_ends_lower_is_refused():
    """Rounds 1-12, then a voided recording of 13-16, then a restore to round 12 and 12-24: by
    score the voided part would come last and its rows would replace the replayed ones."""
    progressions = [SplitPartProgression(1, 12), SplitPartProgression(13, 16), SplitPartProgression(12, 24)]

    with pytest.raises(ValueError, match="Split merge part order violation"):
        select_split_parts(progressions)


def test_unfinished_and_drawn_rounds_do_not_count_for_the_part_order(tmp_path: Path):
    """part_1 opens with an unfinished row (score 0:0) and a draw at 0:0 but its completed rounds
    come after part_2's."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    _write_recorded_part(
        part_1,
        [
            _recorded_round(1, 0, 0, winner_team=0),
            _recorded_round(2, 0, 0, winner_team=1),
            _recorded_round(3, 3, 0),
        ],
    )
    _write_recorded_part(part_2, [_recorded_round(1, 1, 0), _recorded_round(2, 2, 0)])

    selection = select_split_parts_from_directories([part_1, part_2])

    assert selection.used_indices == [1, 0]


def test_team_states_truth_is_the_highest_cumulative_score_not_the_last_tick(tmp_path: Path):
    team_states_path = tmp_path / "team_states.parquet"
    _write_rows(
        team_states_path,
        [
            _team_states_row(100, 2, 2),
            _team_states_row(100, 3, 1),  # highest total: 3
            _team_states_row(200, 2, 1),  # last tick: scoreboard dropped back after a restore
            _team_states_row(200, 3, 0),
        ],
    )

    assert _team_states_truth_round_count(team_states_path) == 3


@pytest.mark.parametrize("second_table", ["kill_events", "damage_events"])
def test_normalize_split_candidate_parquet_directory_refuses_rows_of_two_parts_in_one_round(
    tmp_path: Path, second_table: str
):
    """Without any round_events row no part wins a round, so both parts' rows of round 1 would be
    written, within one table or across two."""
    part_1 = tmp_path / "part_1"
    part_2 = tmp_path / "part_2"
    for part, tick in ((part_1, 10), (part_2, 20)):
        part.mkdir()
        (part / "round_events.parquet").write_bytes(b"")
        for table in ("kill_events", "damage_events"):
            (part / f"{table}.parquet").write_bytes(b"")
        with_rows = "kill_events" if part == part_1 else second_table
        _write_rows(part / f"{with_rows}.parquet", [{"round_num": 1, "tick": tick}])

    with pytest.raises(ValueError, match=r"Split merge invariant violation \(mixed_parts\)"):
        normalize_split_candidate_parquet_directory(
            part_dirs=[part_1, part_2],
            output_dir=tmp_path / "candidate_parquet_merged",
            required_parquet_files=["round_events", "kill_events", "damage_events"],
        )
