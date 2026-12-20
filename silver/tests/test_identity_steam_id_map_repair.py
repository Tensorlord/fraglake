"""Identity evidence reads steam ids repaired by map.

Expected values come from the spec of the rounding: a float64 column
turns the id 7656119xxxxxxxxxx into the nearest multiple of 16, so a ghost is a
multiple of 16 within 8 of the real id of the same map. Ids are written out in
the tests; none is computed with the code under test.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from silver.pipeline.identity_resolution import (
    PLAYER_IDENTITY_MAP_TABLE,
    import_shared_identity_api,
    initialize_duckdb_identity_resolution,
)
from silver.pipeline.steam_id_map_repair import (
    create_steam_id_repaired_view,
    register_map_steam_id_repair_lookup,
)
from silver.tests.duckdb_golden_helpers import (
    arrow_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)

# Real ids and the ghost the float64 rounding made of them (all verified by hand:
# every ghost is a multiple of 16 and 1..8 away from its real id).
REAL = 76561198990000875
GHOST = 76561198990000880  # REAL + 5
TWIN_REAL = 76561198990000878  # another player, 3 above REAL, same ghost
TIE_LOW = 76561198990000872  # 8 below 880
TIE_HIGH = 76561198990000888  # 8 above 880


def _lookup(reference_rows):
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE reference (match_id BIGINT, map_partition BIGINT, steam_id_64 BIGINT)"
    )
    for row in reference_rows:
        con.execute("INSERT INTO reference VALUES (?, ?, ?)", row)
    register_map_steam_id_repair_lookup(con, "reference")
    return con


def _repair(con, observed_rows, column_type="BIGINT"):
    con.execute(
        f"CREATE OR REPLACE TABLE events (match_id BIGINT, map_partition BIGINT, "
        f"killer_steam_id {column_type}, victim_steam_id {column_type}, tag VARCHAR)"
    )
    for row in observed_rows:
        con.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)", row)
    columns = create_steam_id_repaired_view(
        con, "events", ["killer_steam_id", "victim_steam_id"], "events_repaired"
    )
    rows = con.execute(
        "SELECT tag, killer_steam_id, victim_steam_id FROM events_repaired ORDER BY tag"
    ).fetchall()
    return columns, rows


def test_ghost_is_repaired_to_the_real_twin_of_its_own_map():
    con = _lookup([(1, 1, REAL), (1, 1, 999)])

    columns, rows = _repair(con, [(1, 1, GHOST, 999, "kill")])

    assert columns == ["killer_steam_id", "victim_steam_id"]
    assert rows == [("kill", REAL, 999)]


def test_twin_ids_within_16_in_different_maps_repair_to_their_own_map():
    # Map 1 holds REAL, map 2 holds TWIN_REAL (3 above). Both rounded to GHOST.
    con = _lookup([(1, 1, REAL), (2, 1, TWIN_REAL)])

    _columns, rows = _repair(
        con,
        [
            (1, 1, GHOST, 7, "a"),
            (2, 1, GHOST, 7, "b"),
        ],
    )

    assert rows == [("a", REAL, 7), ("b", TWIN_REAL, 7)]


def test_ghost_of_a_player_missing_from_the_map_reference_takes_the_unique_window_candidate():
    # Match 2389913 case: the planter is in no player_states row of his map. The
    # reference of the window holds his real id (map 2) and nothing else near.
    con = _lookup([(1, 1, 111), (2, 1, REAL)])

    _columns, rows = _repair(con, [(1, 1, GHOST, 111, "kill")])

    assert rows == [("kill", REAL, 111)]


def test_ghost_with_two_window_candidates_in_other_maps_stays_unchanged():
    # REAL (map 2) and TWIN_REAL (map 3) are both within 8 of GHOST and map 1 holds
    # neither: nothing says which one the ghost is, so it is not repaired.
    con = _lookup([(1, 1, 111), (2, 1, REAL), (3, 1, TWIN_REAL)])

    _columns, rows = _repair(con, [(1, 1, GHOST, 111, "kill")])

    assert rows == [("kill", GHOST, 111)]


def test_window_fallback_never_overrides_the_map_reference():
    # The ghost appears in map 1 (REAL) and in map 3 (TWIN_REAL): each map wins.
    con = _lookup([(1, 1, REAL), (3, 1, TWIN_REAL)])

    _columns, rows = _repair(
        con, [(1, 1, GHOST, 7, "a"), (3, 1, GHOST, 7, "b")]
    )

    assert rows == [("a", REAL, 7), ("b", TWIN_REAL, 7)]


def test_two_real_ids_16_apart_in_one_map_leave_the_equidistant_ghost_unchanged():
    con = _lookup([(1, 1, TIE_LOW), (1, 1, TIE_HIGH)])

    _columns, rows = _repair(con, [(1, 1, GHOST, TIE_LOW, "kill")])

    assert rows == [("kill", GHOST, TIE_LOW)]


def test_a_real_id_that_is_a_multiple_of_16_is_never_repaired_to_its_neighbour():
    # GHOST is itself a real id of this map, REAL a second one 5 below it.
    con = _lookup([(1, 1, GHOST), (1, 1, REAL)])

    _columns, rows = _repair(con, [(1, 1, GHOST, REAL, "kill")])

    assert rows == [("kill", GHOST, REAL)]


def test_ids_that_are_not_multiples_of_16_and_nulls_are_left_alone():
    con = _lookup([(1, 1, REAL)])

    _columns, rows = _repair(
        con,
        [
            (1, 1, REAL + 2, None, "odd"),  # 877: not a multiple of 16
            (1, 1, None, GHOST, "null-killer"),
        ],
    )

    assert rows == [("null-killer", None, REAL), ("odd", REAL + 2, None)]


def test_column_type_is_preserved():
    con = _lookup([(1, 1, REAL)])

    _repair(con, [(1, 1, GHOST, GHOST, "kill")], column_type="UBIGINT")

    types = dict(
        (row[0], row[1]) for row in con.execute("DESCRIBE events_repaired").fetchall()
    )
    assert types["killer_steam_id"] == "UBIGINT"
    assert types["victim_steam_id"] == "UBIGINT"


def test_relation_without_map_keys_is_not_repaired():
    con = _lookup([(1, 1, REAL)])
    con.execute("CREATE TABLE loose (killer_steam_id BIGINT)")
    con.execute("INSERT INTO loose VALUES (?)", [GHOST])

    columns = create_steam_id_repaired_view(con, "loose", ["killer_steam_id"], "loose_v")

    assert columns == []
    assert con.execute("SELECT killer_steam_id FROM loose_v").fetchall() == [(GHOST,)]


# --- evidence end to end on tiny local Delta bronze ---------------------------------


MATCH_DATE = date(2026, 3, 20)
CLAN = "Team Real"
NAME = "realplayer"
OPPONENT = 424242  # not a multiple of 16 and not rounded: a clean id


def _player_state_rows(match_id, steam_ids):
    return [
        {
            "match_id": match_id,
            "map_partition": 1,
            "match_date": MATCH_DATE,
            "player_name": f"p{steam_id}",
            "clan_name": CLAN,
            "steam_id_64": steam_id,
        }
        for steam_id in steam_ids
    ]


def _write_kill_events(bronze_root: Path, killer_id: int, rows: int = 30):
    types = {
        "match_id": pa.int64(),
        "map_partition": pa.int64(),
        "match_date": pa.date32(),
        "round_num": pa.int64(),
        "killer_steam_id": pa.int64(),
        "killer_name": pa.string(),
        "killer_clan_name": pa.string(),
        "victim_steam_id": pa.int64(),
        "victim_name": pa.string(),
        "victim_clan_name": pa.string(),
    }
    columns = {
        "match_id": [2391560] * rows,
        "map_partition": [1] * rows,
        "match_date": [MATCH_DATE] * rows,
        "round_num": [2] * rows,
        "killer_steam_id": [killer_id] * rows,
        "killer_name": [NAME] * rows,
        "killer_clan_name": [CLAN] * rows,
        "victim_steam_id": [OPPONENT] * rows,
        "victim_name": ["opponent"] * rows,
        "victim_clan_name": ["Other Clan"] * rows,
    }
    write_bronze_table(bronze_root, "kill_events", arrow_table(columns, types))


class RecordingRepository:
    """Resolves by the known steam mapping only; records what evidence it was given."""

    def __init__(self, api, known_steam_mappings):
        self.api = api
        self.known = known_steam_mappings
        self.observed_steam_ids = []

    def load_match_context(self, match_id, map_partition=None):
        return self.api.MatchIdentityContext(
            match_id=match_id,
            map_partition=map_partition,
            expected_teams=(self.api.ExpectedTeam(100, CLAN),),
            expected_players=(self.api.ExpectedPlayer(13670, NAME, 100),),
            known_steam_mappings=self.known,
        )

    def run_and_persist(self, context, observed_players, observed_teams, source_layer, resolver_version):
        self.observed_steam_ids.extend(player.steam_id_64 for player in observed_players)
        return self.api.IdentityResolver().resolve(context, observed_players, observed_teams)


def _identity_config(bronze_root, strict=False):
    config = make_local_config(bronze_root)
    return replace(
        config,
        identity_resolution=replace(
            config.identity_resolution, enabled=True, strict=strict
        ),
    )


def test_evidence_of_a_map_with_rounded_killer_ids_names_the_real_player(tmp_path, monkeypatch):
    # Map 2391560 m1: the killer column holds the rounded id.
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(_pipeline_package_root()))
    bronze_root = tmp_path / "bronze"
    write_authoritative_player_states(
        bronze_root, _player_state_rows(2391560, [REAL, OPPONENT])
    )
    _write_kill_events(bronze_root, killer_id=GHOST)
    api = import_shared_identity_api()
    repository = RecordingRepository(api, {str(REAL): 13670})
    con = duckdb.connect(":memory:")

    stats = initialize_duckdb_identity_resolution(
        con, _identity_config(bronze_root), repository=repository
    )

    assert stats["skipped"] is False
    assert sorted(repository.observed_steam_ids) == sorted([str(REAL), str(OPPONENT)])
    assert str(GHOST) not in repository.observed_steam_ids
    resolved = con.execute(
        f"SELECT steam_id_64, hltv_player_id FROM {PLAYER_IDENTITY_MAP_TABLE} "
        "WHERE hltv_player_id IS NOT NULL"
    ).fetchall()
    assert resolved == [(REAL, 13670)]
    assert stats["steam_id_repair"]["repaired_columns"]["kill_events"] == [
        "killer_steam_id",
        "victim_steam_id",
    ]
    # One possible rounded id per real id of the map (880 for REAL, 424240 for OPPONENT).
    assert stats["steam_id_repair"]["lookup_rows"] == 2


def test_evidence_without_player_states_reference_is_skipped_not_built_from_ghosts(tmp_path, monkeypatch):
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(_pipeline_package_root()))
    bronze_root = tmp_path / "bronze"
    _write_kill_events(bronze_root, killer_id=GHOST)
    api = import_shared_identity_api()
    repository = RecordingRepository(api, {})
    con = duckdb.connect(":memory:")

    stats = initialize_duckdb_identity_resolution(
        con, _identity_config(bronze_root), repository=repository
    )

    assert stats["skipped"] is True
    assert "steam_id_reference_unavailable" in stats["reason"]
    assert repository.observed_steam_ids == []

    with pytest.raises(RuntimeError, match="steam_id_reference_unavailable"):
        initialize_duckdb_identity_resolution(
            duckdb.connect(":memory:"),
            _identity_config(bronze_root, strict=True),
            repository=repository,
        )


def _pipeline_package_root() -> Path:
    # The shared identity package lives in this repository under pipeline/.
    return Path(__file__).resolve().parents[2] / "pipeline"


# --- strict mode and an unreadable event-role source (epic review S3) ---------------


def _write_other_event_sources(bronze_root: Path, api, skip: set):
    """Write every configured event-role table except kill_events and `skip`."""

    roles_by_table = {}
    for source in api.EVENT_ROLE_IDENTITY_SOURCES:
        roles_by_table.setdefault(source.table_name, []).append(source)
    for table_name, sources in roles_by_table.items():
        if table_name == "kill_events" or table_name in skip:
            continue
        types = {
            "match_id": pa.int64(),
            "map_partition": pa.int64(),
            "match_date": pa.date32(),
        }
        columns = {"match_id": [2391560], "map_partition": [1], "match_date": [MATCH_DATE]}
        for source in sources:
            types[source.steam_id_column] = pa.int64()
            types[source.player_name_column] = pa.string()
            types[source.clan_name_column] = pa.string()
            columns[source.steam_id_column] = [REAL]
            columns[source.player_name_column] = [NAME]
            columns[source.clan_name_column] = [CLAN]
        write_bronze_table(bronze_root, table_name, arrow_table(columns, types))


def _bronze_with_event_sources(tmp_path, monkeypatch, skip):
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(_pipeline_package_root()))
    bronze_root = tmp_path / "bronze"
    write_authoritative_player_states(
        bronze_root, _player_state_rows(2391560, [REAL, OPPONENT])
    )
    _write_kill_events(bronze_root, killer_id=REAL)
    api = import_shared_identity_api()
    _write_other_event_sources(bronze_root, api, skip)
    return bronze_root, api


def test_strict_run_with_every_event_source_readable_resolves(tmp_path, monkeypatch):
    bronze_root, api = _bronze_with_event_sources(tmp_path, monkeypatch, skip=set())

    stats = initialize_duckdb_identity_resolution(
        duckdb.connect(":memory:"),
        _identity_config(bronze_root, strict=True),
        repository=RecordingRepository(api, {str(REAL): 13670}),
    )

    assert stats["skipped"] is False
    assert stats["event_role_missing_sources"] == []


def test_strict_run_raises_when_one_configured_event_source_cannot_be_opened(
    tmp_path, monkeypatch
):
    bronze_root, api = _bronze_with_event_sources(
        tmp_path, monkeypatch, skip={"damage_events"}
    )
    repository = RecordingRepository(api, {str(REAL): 13670})

    with pytest.raises(RuntimeError, match="identity_event_sources_unreadable:damage_events"):
        initialize_duckdb_identity_resolution(
            duckdb.connect(":memory:"),
            _identity_config(bronze_root, strict=True),
            repository=repository,
        )
    assert repository.observed_steam_ids == []


def test_non_strict_run_resolves_without_the_unreadable_event_source(tmp_path, monkeypatch):
    bronze_root, api = _bronze_with_event_sources(
        tmp_path, monkeypatch, skip={"damage_events"}
    )

    stats = initialize_duckdb_identity_resolution(
        duckdb.connect(":memory:"),
        _identity_config(bronze_root, strict=False),
        repository=RecordingRepository(api, {str(REAL): 13670}),
    )

    assert stats["skipped"] is False
    assert stats["event_role_missing_sources"] == ["damage_events"]
