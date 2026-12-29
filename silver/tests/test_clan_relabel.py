"""Clan cleaning relabels minority-clan rows instead of deleting them.

Expected values come from the spec (silver-data-integrity-spec.md, story 20 and
the clan-cleaning requirement): a row whose clan disagrees with the player's
majority clan on the map keeps its place and gets the majority clan; relabel and
drop counts are reported per map; a stand-in is never moved to a team by a tie.
"""

from pathlib import Path

import duckdb
import pytest

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import (
    DamageEventsDuckDBPipeline,
    EconomyEventsDuckDBPipeline,
)

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def _config():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["scope_columns"] = ["match_id", "map_partition"]
    return config


def _sql_str(value):
    return "NULL::VARCHAR" if value is None else f"'{value}'"


def _damage_view(con, rows):
    """rows: dicts with tick, attacker, attacker_clan, victim, victim_clan and
    optional match_id, map_partition, round_num."""
    selects = []
    for row in rows:
        selects.append(
            f"""
SELECT
    {row["tick"]}::BIGINT AS tick,
    {row.get("match_id", 1)}::BIGINT AS match_id,
    {row.get("map_partition", 1)}::BIGINT AS map_partition,
    {row.get("round_num", 1)}::INT AS round_num,
    1::INT AS round_start_count,
    5.0::DOUBLE AS game_time,
    0::BIGINT AS round_start_tick,
    {row.get("attacker_steam_id", 111)}::BIGINT AS attacker_steam_id,
    {_sql_str(row["attacker"])} AS attacker_name,
    2::INT AS attacker_team,
    {_sql_str(row["attacker_clan"])} AS attacker_clan_name,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS attacker_pos,
    123::INT AS attacker_hltv_id,
    222::BIGINT AS victim_steam_id,
    {_sql_str(row["victim"])} AS victim_name,
    3::INT AS victim_team,
    {_sql_str(row["victim_clan"])} AS victim_clan_name,
    struct_pack(x := 1.0, y := 1.0, z := 1.0) AS victim_pos,
    456::INT AS victim_hltv_id,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    20::INT AS health_damage,
    0::INT AS armor_damage,
    80::INT AS health_remaining,
    50::INT AS armor_remaining,
    1::INT AS hit_group,
    DATE '2026-04-11' AS match_date,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260411::INT AS match_date_key,
    TIMESTAMP '2026-04-11 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-12' AS ingest_date,
    FALSE AS is_bomb_planted,
    NULL::BIGINT AS bomb_plant_tick,
    NULL::DOUBLE AS bomb_time_remaining,
    NULL::DOUBLE AS bomb_time_since_plant
""".strip()
        )
    con.execute(
        "CREATE OR REPLACE TEMP VIEW source_view AS " + "\nUNION ALL\n".join(selects)
    )


def _run_damage(rows, *, shared):
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, _config())
    _damage_view(con, rows)
    if shared:
        pipeline._prepare_shared_pre_transform_state("source_view")
    sql = pipeline._build_transform_sql("source_view")
    result = con.execute(
        f"SELECT tick, attacker_name, attacker_clan_name, victim_name, victim_clan_name "
        f"FROM ({sql}) ORDER BY tick"
    ).fetchall()
    return result, pipeline


def _row(tick, attacker, attacker_clan, victim="v", victim_clan="ClanB", **extra):
    return {
        "tick": tick,
        "attacker": attacker,
        "attacker_clan": attacker_clan,
        "victim": victim,
        "victim_clan": victim_clan,
        **extra,
    }


# A slot changer: ten rows with the right clan, four rows after the side swap that
# carry the opponent's clan (the round-13 mislabel). All fourteen rows must stay.
SLOT_CHANGER_ROWS = [_row(t, "slot", "ClanA") for t in range(10, 20)] + [
    _row(t, "slot", "ClanB") for t in range(20, 24)
]


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_minority_clan_rows_are_relabeled_not_deleted(shared):
    result, _ = _run_damage(SLOT_CHANGER_ROWS, shared=shared)

    assert len(result) == len(SLOT_CHANGER_ROWS)
    assert [row[2] for row in result] == ["ClanA"] * 14


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_stand_in_with_equal_clan_counts_keeps_both_clans(shared):
    # Tied top counts have no majority: relabelling either way could move the
    # stand-in to the wrong team, so every row keeps the clan it carries.
    rows = [_row(10, "standin", "ClanA"), _row(11, "standin", "ClanA"),
            _row(12, "standin", "ClanB"), _row(13, "standin", "ClanB")]

    result, _ = _run_damage(rows, shared=shared)

    assert [row[2] for row in result] == ["ClanA", "ClanA", "ClanB", "ClanB"]


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_each_player_gets_own_majority_clan(shared):
    # A stand-in on ClanB with one mislabelled row must not be pulled to the
    # clan of the regular player next to them on the map.
    rows = (
        [_row(t, "regular", "ClanA") for t in range(10, 15)]
        + [_row(t, "standin", "ClanB") for t in range(20, 24)]
        + [_row(24, "standin", "ClanA")]
    )

    result, _ = _run_damage(rows, shared=shared)

    by_player = {}
    for _, name, clan, _, _ in result:
        by_player.setdefault(name, set()).add(clan)
    assert by_player == {"regular": {"ClanA"}, "standin": {"ClanB"}}
    assert len(result) == 10


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_majority_is_per_map_not_per_match(shared):
    # The same player name sits on different clans on map 1 and map 2.
    rows = [_row(t, "p", "ClanA", map_partition=1) for t in range(10, 13)] + [
        _row(t, "p", "ClanB", map_partition=2) for t in range(20, 23)
    ]

    result, _ = _run_damage(rows, shared=shared)

    assert [row[2] for row in result] == ["ClanA"] * 3 + ["ClanB"] * 3


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_rows_with_null_clan_or_null_player_are_kept_unchanged(shared):
    rows = [
        _row(10, "p", "ClanA"),
        _row(11, "p", "ClanA"),
        _row(12, "p", None),
        _row(13, None, "ClanB"),
        _row(14, None, None),
    ]

    result, _ = _run_damage(rows, shared=shared)

    assert [(r[1], r[2]) for r in result] == [
        ("p", "ClanA"),
        ("p", "ClanA"),
        ("p", None),
        (None, "ClanB"),
        (None, None),
    ]


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_spelling_variants_of_the_majority_clan_are_not_relabeled(shared):
    rows = [_row(10, "p", "Team A"), _row(11, "p", "Team A"), _row(12, "p", "team  a")]

    result, pipeline = _run_damage(rows, shared=shared)

    assert [row[2] for row in result] == ["Team A", "Team A", "team  a"]
    if shared:
        assert pipeline.stats["clan_cleaning"]["rows_relabeled"] == 0


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_whitespace_spellings_of_a_clan_vote_together(shared):
    # Six rows of one clan in two spellings outvote four rows of the other clan;
    # the rows that already carry either spelling keep it.
    spaced = "Team Big\u00a0 A"
    rows = (
        [_row(t, "p", "Team Big A") for t in range(10, 13)]
        + [_row(t, "p", spaced) for t in range(13, 16)]
        + [_row(t, "p", "ClanB") for t in range(16, 20)]
    )

    result, _ = _run_damage(rows, shared=shared)

    assert [row[2] for row in result] == ["Team Big A"] * 3 + [spaced] * 3 + ["Team Big A"] * 4


def test_relabel_counts_are_reported_per_map():
    rows = (
        SLOT_CHANGER_ROWS  # map 1: 4 attacker rows relabeled
        + [_row(t, "other", "ClanA", map_partition=2) for t in range(10, 15)]
        + [_row(15, "other", "ClanB", map_partition=2)]  # map 2: 1 row relabeled
        + [_row(t, "clean", "ClanA", map_partition=3) for t in range(10, 13)]  # map 3: none
    )

    _, pipeline = _run_damage(rows, shared=True)

    maps = pipeline.stats["clan_cleaning"]["maps"]
    assert maps["1:1"]["rows_relabeled"] == {"attacker_clan_name": 4}
    assert maps["1:2"]["rows_relabeled"] == {"attacker_clan_name": 1}
    assert maps["1:3"]["rows_relabeled"] == {}
    assert all(entry["rows_dropped"] == 0 for entry in maps.values())
    assert maps["1:1"]["rows_in"] == maps["1:1"]["rows_out"] == 14
    assert pipeline.stats["clan_cleaning"]["rows_relabeled"] == 5
    assert pipeline.stats["clan_cleaning"]["maps_with_relabels"] == 2


def test_cleaning_step_drops_no_rows_from_a_clean_run():
    # round_num <= 0 rows are removed by the entity's DQ filter before cleaning;
    # the cleaning step itself drops nothing.
    rows = [_row(10, "p", "ClanA"), _row(11, "p", "ClanA"), _row(12, "p", "ClanA", round_num=-1)]

    result, pipeline = _run_damage(rows, shared=True)

    assert len(result) == 2
    assert pipeline.stats["clan_cleaning"]["rows_dropped"] == 0


def test_drops_between_two_relations_are_reported_per_map():
    con = duckdb.connect(":memory:")
    pipeline = DamageEventsDuckDBPipeline(con, _config())
    con.execute(
        "CREATE TEMP TABLE before AS SELECT * FROM (VALUES (1, 1), (1, 1), (1, 1), (1, 2)) t(match_id, map_partition)"
    )
    con.execute(
        "CREATE TEMP TABLE after AS SELECT * FROM (VALUES (1, 1), (1, 1), (1, 2)) t(match_id, map_partition)"
    )

    pipeline._record_clan_cleaning_stats(
        "before", "after", ["match_id", "map_partition"], {}, {}
    )

    maps = pipeline.stats["clan_cleaning"]["maps"]
    assert (maps["1:1"]["rows_in"], maps["1:1"]["rows_out"], maps["1:1"]["rows_dropped"]) == (3, 2, 1)
    assert maps["1:2"]["rows_dropped"] == 0
    assert pipeline.stats["clan_cleaning"]["rows_dropped"] == 1


def test_players_without_majority_are_reported_per_map():
    rows = [_row(10, "standin", "ClanA"), _row(11, "standin", "ClanB")]

    _, pipeline = _run_damage(rows, shared=True)

    entry = pipeline.stats["clan_cleaning"]["maps"]["1:1"]
    assert entry["players_without_majority"] == 1


# One player in both roles: three rows as attacker under ClanA, five rows as victim
# under ClanB. Majority over both columns is ClanB (5 of 8).
ROLE_SWITCHER_ROWS = [
    _row(t, "switcher", "ClanA", victim="foe", victim_clan="ClanF") for t in range(10, 13)
] + [
    _row(t, "friend", "ClanB", victim="switcher", victim_clan="ClanB") for t in range(20, 25)
]


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_majority_clan_applies_across_attacker_and_victim_columns(shared):
    result, _ = _run_damage(ROLE_SWITCHER_ROWS, shared=shared)

    assert len(result) == len(ROLE_SWITCHER_ROWS)
    clans_of_switcher = {
        clan
        for _, attacker, attacker_clan, victim, victim_clan in result
        for name, clan in ((attacker, attacker_clan), (victim, victim_clan))
        if name == "switcher"
    }
    assert clans_of_switcher == {"ClanB"}
    # Other players are untouched.
    assert {(r[1], r[2]) for r in result if r[1] == "friend"} == {("friend", "ClanB")}
    assert {(r[3], r[4]) for r in result if r[3] == "foe"} == {("foe", "ClanF")}


@pytest.mark.parametrize("shared", [False, True], ids=["cte_only", "shared_state"])
def test_stand_in_tied_across_attacker_and_victim_columns_keeps_both_clans(shared):
    # Two rows as attacker under ClanA, two as victim under ClanB: tied over all
    # columns, so no majority and every row keeps the clan it carries.
    rows = [_row(t, "standin", "ClanA", victim="foe", victim_clan="ClanF") for t in (10, 11)] + [
        _row(t, "friend", "ClanB", victim="standin", victim_clan="ClanB") for t in (20, 21)
    ]

    result, _ = _run_damage(rows, shared=shared)

    assert [(r[1], r[2], r[3], r[4]) for r in result] == [
        ("standin", "ClanA", "foe", "ClanF"),
        ("standin", "ClanA", "foe", "ClanF"),
        ("friend", "ClanB", "standin", "ClanB"),
        ("friend", "ClanB", "standin", "ClanB"),
    ]


def test_relabel_counts_are_reported_per_clan_column():
    # Majority ClanA over attacker and victim columns (4 of 6); the two victim-side
    # rows under ClanB are relabeled and counted under the victim column.
    rows = [
        _row(t, "switcher", "ClanA", victim="foe", victim_clan="ClanF") for t in (10, 11)
    ] + [
        _row(t, "friend", "ClanA", victim="switcher", victim_clan="ClanA") for t in (20, 21)
    ] + [
        _row(t, "friend", "ClanA", victim="switcher", victim_clan="ClanB") for t in (30, 31)
    ]

    result, pipeline = _run_damage(rows, shared=True)

    entry = pipeline.stats["clan_cleaning"]["maps"]["1:1"]
    assert entry["rows_relabeled"] == {"victim_clan_name": 2}
    assert entry["rows_in"] == entry["rows_out"] == len(rows)
    assert [r[4] for r in result if r[3] == "switcher"] == ["ClanA"] * 4


def test_round_13_freeze_purchases_survive_clan_cleaning():
    # Spec: 47 % of round-13 purchases were lost because the side swap left the
    # previous side's clan on the row. Same shape on economy_events: one player,
    # twelve rounds under ClanA, the round-13 purchases carry ClanB.
    config = _config()
    con = duckdb.connect(":memory:")
    pipeline = EconomyEventsDuckDBPipeline(con, config)
    selects = []
    for tick, round_num, clan in [
        *[(100 + r, r, "ClanA") for r in range(1, 13)],
        *[(200 + i, 13, "ClanB") for i in range(5)],  # five purchases in round 13
    ]:
        selects.append(
            f"""
SELECT
    1::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-11' AS match_date,
    {round_num}::INT AS round_num,
    1::INT AS round_start_count,
    {tick}::BIGINT AS tick,
    0::BIGINT AS round_start_tick,
    111::BIGINT AS player_steam_id,
    'buyer' AS player_name,
    '{clan}' AS player_clan_name,
    2::INT AS player_team,
    {tick}::INT AS item_type,
    1::INT AS item_class,
    'pickup' AS event_type,
    map([1], [1]) AS inventory_snapshot
""".strip()
        )
    con.execute("CREATE OR REPLACE TEMP VIEW source_view AS " + "\nUNION ALL\n".join(selects))

    pipeline._prepare_shared_pre_transform_state("source_view")
    sql = pipeline._build_transform_sql("source_view")
    rows = con.execute(
        f"SELECT round_num, player_clan_name FROM ({sql}) WHERE round_num = 13"
    ).fetchall()

    assert rows == [(13, "ClanA")] * 5


# ---------------------------------------------------------------------------
# Pooled vote over all tables of a map
#
# Built maps: local Delta bronze tables for kill_events and damage_events. Expected
# values are written down from the task: one vote per player and map over the clan
# columns of ALL tables, applied to every column of every table; a tie over the pooled
# counts has no majority and every row keeps its clan; row counts never change.
# ---------------------------------------------------------------------------

import pyarrow as pa
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import (
    DUCKDB_PIPELINE_REGISTRY,
    TeamStatesDuckDBPipeline,
)

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_damage_events_bronze_table,
    build_kill_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)

_STEAM_IDS = {}


def _steam_id(name):
    return _STEAM_IDS.setdefault(name, 5000 + len(_STEAM_IDS))


def _expand_table(table, n):
    return table.take(pa.array([i % table.num_rows for i in range(n)]))


def _set_columns(table, **columns):
    for name, values in columns.items():
        idx = table.column_names.index(name)
        table = table.set_column(idx, name, pa.array(list(values), type=table.schema.field(name).type))
    return table


def _with_map(row):
    return tuple(row) + (1,) * (6 - len(row))


def _kill_bronze(rows):
    """rows: (tick, killer, killer_clan, victim, victim_clan[, map_partition])."""
    rows = [_with_map(r) for r in rows]
    table = _expand_table(build_kill_events_bronze_table(), len(rows))
    return _set_columns(
        table,
        tick=[r[0] for r in rows],
        map_partition=[r[5] for r in rows],
        killer_name=[r[1] for r in rows],
        killer_clan_name=[r[2] for r in rows],
        killer_steam_id=[_steam_id(r[1]) for r in rows],
        victim_name=[r[3] for r in rows],
        victim_clan_name=[r[4] for r in rows],
        victim_steam_id=[_steam_id(r[3]) for r in rows],
    )


def _damage_bronze(rows):
    """rows: (tick, attacker, attacker_clan, victim, victim_clan[, map_partition])."""
    rows = [_with_map(r) for r in rows]
    table = _expand_table(build_damage_events_bronze_table(), len(rows))
    return _set_columns(
        table,
        tick=[r[0] for r in rows],
        map_partition=[r[5] for r in rows],
        attacker_name=[r[1] for r in rows],
        attacker_clan_name=[r[2] for r in rows],
        attacker_steam_id=[_steam_id(r[1]) for r in rows],
        victim_name=[r[3] for r in rows],
        victim_clan_name=[r[4] for r in rows],
        victim_steam_id=[_steam_id(r[3]) for r in rows],
    )


def _pooled_config(bronze_root):
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["scope_columns"] = ["match_id", "map_partition"]
    return config


def _write_map(bronze_root, kills, damages):
    write_bronze_table(bronze_root, "kill_events", _kill_bronze(kills))
    write_bronze_table(bronze_root, "damage_events", _damage_bronze(damages))
    # SteamID repair authority (bronze player_states with its minimal columns). It lacks the
    # columns the player_states data quality filters read, so it does not vote.
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())


def _run_tables(bronze_root, silver_root, order=("kill_events", "damage_events")):
    """Run the entities in *order* on one connection (one run); read the silver rows back."""
    con = duckdb.connect(":memory:")
    config = _pooled_config(bronze_root)
    pipelines = {}
    for entity in order:
        pipelines[entity] = DUCKDB_PIPELINE_REGISTRY[entity](con, config)
        pipelines[entity].run(write_output=True, output_path=str(silver_root))
    rows = {
        entity: sorted(
            DeltaTable(str(silver_root / entity)).to_pyarrow_table().to_pylist(),
            key=lambda r: (r["map_partition"], r["tick"]),
        )
        for entity in order
    }
    return rows, pipelines


def _clans(rows, name_col, clan_col, name):
    return [r[clan_col] for r in rows if r[name_col] == name]


def _transform_rows(bronze_root, entity, shared):
    """Silver rows of one entity from a bronze delta through the per-chunk CTE path
    (``shared=False``) or with the shared day state prepared first (``shared=True``)."""
    con = duckdb.connect(":memory:")
    pipeline = DUCKDB_PIPELINE_REGISTRY[entity](con, _pooled_config(bronze_root))
    path = (bronze_root / entity).as_posix()
    con.execute(f"CREATE OR REPLACE TEMP VIEW source_view AS SELECT * FROM delta_scan('{path}')")
    if shared:
        pipeline._prepare_shared_pre_transform_state("source_view")
    sql = pipeline._build_transform_sql("source_view")
    cursor = con.execute(f"SELECT * FROM ({sql}) ORDER BY map_partition, tick")
    columns = [d[0] for d in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()], pipeline


# "pooler" is killer with ClanA in 4 kill rows and attacker with ClanB in 6 damage rows.
POOLER_KILLS = [(10 + i, "pooler", "ClanA", f"foe{i}", "ClanF") for i in range(4)]
POOLER_DAMAGES = [(100 + i, "pooler", "ClanB", f"foe{i}", "ClanF") for i in range(6)]


def test_pooled_majority_is_applied_to_every_table(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_map(bronze_root, POOLER_KILLS, POOLER_DAMAGES)

    rows, pipelines = _run_tables(bronze_root, tmp_path / "silver")

    # ClanB has 6 of the 10 pooled votes: kill_events alone would keep ClanA.
    assert _clans(rows["kill_events"], "killer_name", "killer_clan_name", "pooler") == ["ClanB"] * 4
    assert _clans(rows["damage_events"], "attacker_name", "attacker_clan_name", "pooler") == ["ClanB"] * 6
    # Other players keep their clan; no row is added or lost.
    assert {r["victim_clan_name"] for r in rows["kill_events"]} == {"ClanF"}
    assert len(rows["kill_events"]) == len(POOLER_KILLS)
    assert len(rows["damage_events"]) == len(POOLER_DAMAGES)
    registry = pipelines["kill_events"].stats["clan_cleaning"]["registry"]
    assert registry["enabled"] and registry["tables"] == ["damage_events", "kill_events"]
    assert "player_states" in registry["skipped_tables"]


def test_stand_in_tied_over_the_pooled_counts_is_unchanged_in_all_tables(tmp_path):
    # standin: 2 kill rows under ClanA, 2 damage rows under ClanB. Each table alone has
    # a one-clan "majority", the pool is tied: nothing moves.
    kills = [(10, "standin", "ClanA", "foe", "ClanF"), (11, "standin", "ClanA", "foe", "ClanF")]
    damages = [(100, "standin", "ClanB", "foe", "ClanF"), (101, "standin", "ClanB", "foe", "ClanF")]
    bronze_root = tmp_path / "bronze"
    _write_map(bronze_root, kills, damages)

    rows, pipelines = _run_tables(bronze_root, tmp_path / "silver")

    assert _clans(rows["kill_events"], "killer_name", "killer_clan_name", "standin") == ["ClanA"] * 2
    assert _clans(rows["damage_events"], "attacker_name", "attacker_clan_name", "standin") == ["ClanB"] * 2
    entry = pipelines["damage_events"].stats["clan_cleaning"]["maps"]["1:1"]
    assert entry["players_without_majority"] == 1
    assert entry["rows_relabeled"] == {}


def test_stand_in_tied_in_one_table_takes_the_strict_pooled_majority_everywhere(tmp_path):
    # kill_events alone is tied (2 ClanA, 2 ClanB); damage_events adds 3 ClanA rows, so
    # the pool is ClanA 5 against ClanB 2 and the ClanB kill rows are relabelled.
    kills = [
        (10, "standin", "ClanA", "foe", "ClanF"),
        (11, "standin", "ClanA", "foe", "ClanF"),
        (12, "standin", "ClanB", "foe", "ClanF"),
        (13, "standin", "ClanB", "foe", "ClanF"),
    ]
    damages = [(100 + i, "standin", "ClanA", "foe", "ClanF") for i in range(3)]
    bronze_root = tmp_path / "bronze"
    _write_map(bronze_root, kills, damages)

    rows, _ = _run_tables(bronze_root, tmp_path / "silver")

    assert _clans(rows["kill_events"], "killer_name", "killer_clan_name", "standin") == ["ClanA"] * 4
    assert _clans(rows["damage_events"], "attacker_name", "attacker_clan_name", "standin") == ["ClanA"] * 3


def test_each_table_has_a_majority_but_the_pool_is_tied(tmp_path):
    kills = [(10 + i, "standin", "ClanA", "foe", "ClanF") for i in range(3)]
    damages = [(100 + i, "standin", "ClanB", "foe", "ClanF") for i in range(3)]
    bronze_root = tmp_path / "bronze"
    _write_map(bronze_root, kills, damages)

    rows, _ = _run_tables(bronze_root, tmp_path / "silver")

    assert _clans(rows["kill_events"], "killer_name", "killer_clan_name", "standin") == ["ClanA"] * 3
    assert _clans(rows["damage_events"], "attacker_name", "attacker_clan_name", "standin") == ["ClanB"] * 3


def test_table_order_does_not_change_the_output(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_map(
        bronze_root,
        POOLER_KILLS + [(40, "slot", "ClanA", "foe", "ClanF"), (41, "slot", "ClanB", "foe", "ClanF")],
        POOLER_DAMAGES + [(140, "slot", "ClanA", "foe", "ClanF"), (141, "slot", "ClanA", "foe", "ClanF")],
    )

    forward, _ = _run_tables(bronze_root, tmp_path / "silver_a", ("kill_events", "damage_events"))
    backward, _ = _run_tables(bronze_root, tmp_path / "silver_b", ("damage_events", "kill_events"))

    assert forward == backward
    assert _clans(forward["kill_events"], "killer_name", "killer_clan_name", "slot") == ["ClanA"] * 2


@pytest.mark.parametrize("entity", ["kill_events", "damage_events"])
def test_per_chunk_path_and_shared_state_path_give_identical_rows(tmp_path, entity):
    bronze_root = tmp_path / "bronze"
    _write_map(
        bronze_root,
        POOLER_KILLS + [(40, "tied", "ClanA", "foe", "ClanF"), (41, "tied", "ClanB", "foe", "ClanF")],
        POOLER_DAMAGES + [(140, "tied", "ClanA", "foe", "ClanF"), (141, "tied", "ClanB", "foe", "ClanF")],
    )

    per_chunk, _ = _transform_rows(bronze_root, entity, shared=False)
    shared, pipeline = _transform_rows(bronze_root, entity, shared=True)

    assert per_chunk == shared
    name_col, clan_col = (
        ("killer_name", "killer_clan_name")
        if entity == "kill_events"
        else ("attacker_name", "attacker_clan_name")
    )
    assert set(_clans(per_chunk, name_col, clan_col, "pooler")) == {"ClanB"}
    assert sorted(_clans(per_chunk, name_col, clan_col, "tied")) == ["ClanA", "ClanB"]
    assert pipeline.stats["clan_cleaning"]["registry"]["enabled"]


def test_pool_is_per_map_and_counts_are_reported_per_map(tmp_path):
    kills = POOLER_KILLS + [(10 + i, "pooler", "ClanA", f"foe{i}", "ClanF", 2) for i in range(4)]
    damages = POOLER_DAMAGES  # map 2 has no damage rows: pooler stays ClanA there
    bronze_root = tmp_path / "bronze"
    _write_map(bronze_root, kills, damages)

    rows, pipelines = _run_tables(bronze_root, tmp_path / "silver")

    by_map = {}
    for r in rows["kill_events"]:
        by_map.setdefault(r["map_partition"], set()).add(r["killer_clan_name"])
    assert by_map == {1: {"ClanB"}, 2: {"ClanA"}}
    maps = pipelines["kill_events"].stats["clan_cleaning"]["maps"]
    assert maps["1:1"]["rows_relabeled"] == {"killer_clan_name": 4}
    assert maps["1:2"]["rows_relabeled"] == {}
    assert pipelines["damage_events"].stats["clan_cleaning"]["maps"]["1:1"]["rows_relabeled"] == {}


def test_registry_is_built_once_per_run_and_reused(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_map(bronze_root, POOLER_KILLS, POOLER_DAMAGES)

    _, pipelines = _run_tables(bronze_root, tmp_path / "silver")

    first = pipelines["kill_events"].stats["clan_cleaning"]["registry"]
    second = pipelines["damage_events"].stats["clan_cleaning"]["registry"]
    assert (first["reused"], second["reused"]) == (False, True)
    # one vote per (player, clan) column pair and row, in both tables
    assert first["vote_rows"] == 2 * len(POOLER_KILLS) + 2 * len(POOLER_DAMAGES)


def test_table_without_readable_bronze_falls_back_to_its_own_vote():
    # The tests above the pooled section feed a view: the registry cannot cover the
    # table, which then relabels from its own rows (the behaviour).
    result, pipeline = _run_damage(ROLE_SWITCHER_ROWS, shared=True)

    assert pipeline.stats["clan_cleaning"]["registry"]["enabled"] is False
    switcher_clans = {r[2] for r in result if r[1] == "switcher"} | {
        r[4] for r in result if r[3] == "switcher"
    }
    assert switcher_clans == {"ClanB"}


def test_team_rows_are_outside_the_pooled_relabel():
    # Team stamping (test_team_stamping.py) is the only writer of the clan of
    # team rows; the pooled relabel covers player-and-clan tables only.
    pipeline = TeamStatesDuckDBPipeline(duckdb.connect(":memory:"), _config())
    assert not pipeline._is_clan_cleaning_enabled()
