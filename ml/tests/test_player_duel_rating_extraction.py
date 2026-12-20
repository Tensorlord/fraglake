"""Duel extraction on hand-written in-memory silver tables.

Expectations come from the extraction rule and from hand-counted rounds, not from the code under test.
Every test starts from one valid map (``Silver``) and changes one thing.
"""
from __future__ import annotations

import re
import sys
import threading
from copy import deepcopy
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating.config import DuelRatingConfig, load_config_from_mapping  # noqa: E402

MATCH_DATE = date(2026, 3, 10)
TEAM_A, TEAM_B = 1000, 2000
A_PLAYERS = [101, 102, 103, 104, 105]  # CT in every fixture round unless a test says otherwise
B_PLAYERS = [201, 202, 203, 204, 205]  # T
EXTRA_T_PLAYER = 206  # a sixth T, only used to build an impossible alive count
SIDE_OF = {**{p: "CT" for p in A_PLAYERS}, **{p: "T" for p in B_PLAYERS + [EXTRA_T_PLAYER]}}
# Round start ticks of the valid map; round 1 is the live round 1.
ROUND_START = {1: 1000, 2: 10000, 3: 20000, 4: 30000}
ROUND_END = {1: 8000, 2: 12000, 3: 28000, 4: 38000}


def _config(**overrides: Any) -> DuelRatingConfig:
    payload: dict[str, Any] = {
        "version": 2,
        "data": {
            "silver_prefix": "silver",
            "excluded_weapons": ["C4", "HE Grenade", "Molotov", "Incendiary Grenade", "Inferno", "Zeus x27",
                                 "Smoke Grenade", "Flashbang", "Unknown"],
            "window_start": None, "window_end": None, "post_round_kills": "keep",
            "team_rankings": {"host": "ranking-db", "port": 5432, "database": "metadata",
                              "schema": "bronze", "table": "team_rankings"},
        },
        "model": {
            "half_life_days": 90,
            "context_features": ["equipment_difference", "armor_difference", "side_map",
                                 "alive_difference", "blindness_difference", "is_bomb_planted", "round_decided"],
            "prior_source": "first_match_team_rank", "prior_strength": 1.0, "context_ridge": 0.01,
        },
        "optimizer": {"device": "cpu", "dtype": "float64", "iterations": 500, "tolerance": 1e-6},
        "ranking": {"k": 1.0, "display_min": 0.0, "display_max": 100.0, "min_maps": 20,
                    "map_window_days": 180, "max_days_since_match": 60,
                    "first_as_of": "2026-03-16", "last_as_of": "2026-03-30", "as_of_step_days": 7},
        "evaluation": {"step_days": 30, "horizon_days": 30, "lockbox_start": "2026-05-01",
                       "lockbox_end": "2026-06-30", "max_calibration_error": 0.02,
                       "min_top20_from_top30_teams": 16,
                       "strength_spread_min_duels": 20, "map_auc_margin": 0.0},
        "comparison": {"player_strength": {"schema": "ml", "relation": "legacy_history"},
                       "hltv_ratings": {"schema": "bronze", "performances_table": "map_ratings",
                                        "matches_table": "matches"},
                       "legacy_top_n": 10,
                       "sensitivity": {"half_life_days": [60, 120], "prior_strength": [0.5, 2.0]}},
        "output": {"experiment_location": "C:/placeholder"},
    }
    for path, value in overrides.items():
        section, _, key = path.partition(".")
        target = payload[section]
        if "." in key:
            sub, _, key = key.partition(".")
            target = target[sub]
        target[key] = value
    return load_config_from_mapping(payload)


class Silver:
    """Builds the silver tables of a fixture lake; ``connection()`` exposes them by table name."""

    def __init__(self) -> None:
        self.kills: list[dict[str, Any]] = []
        self.rounds: list[dict[str, Any]] = []
        self.states: list[dict[str, Any]] = []
        self.maps: list[dict[str, Any]] = []
        self.rejected: list[dict[str, Any]] = []
        self.damage: list[dict[str, Any]] = []
        self.flashes: list[dict[str, Any]] = []
        self.add_map(1, 1)
        for round_num in (1, 2, 3, 4):
            self.add_round(1, 1, round_num)

    def add_map(self, match_id: int, map_partition: int, map_name: str = "de_mirage",
                match_date: date = MATCH_DATE, teams: tuple[int, int] | None = (TEAM_A, TEAM_B)) -> None:
        self.maps.append({"match_id": match_id, "map_partition": map_partition, "match_date": match_date,
                          "map_name": map_name, "team1_hltv_id": teams[0] if teams else None,
                          "team2_hltv_id": teams[1] if teams else None})

    def add_round(self, match_id: int, map_partition: int, round_num: int, *, start: int | None = None,
                  end: int | None = None, team_states: dict[str, int | None] | None = None,
                  match_date: date = MATCH_DATE, winner: str | None = "CT",
                  map_incomplete: bool | None = None) -> None:
        self.rounds.append({"match_id": match_id, "map_partition": map_partition, "round_num": round_num,
                            "start_tick": start if start is not None else ROUND_START[round_num],
                            "end_tick": end if end is not None else ROUND_END[round_num], "match_date": match_date,
                            "winner_team": winner, "map_incomplete": map_incomplete})
        for side_id, side in ((2, "T"), (3, "CT")):
            team = (team_states or {"T": TEAM_B, "CT": TEAM_A})[side]
            self.states.append({"match_id": match_id, "map_partition": map_partition, "round_num": round_num,
                                "team_id": side_id, "team_hltv_id": team, "match_date": match_date})

    def kill(self, round_num: int, tick: int, killer: int | None, victim: int, weapon: str = "AK-47", *,
             match_id: int = 1, map_partition: int = 1, round_start_tick: int | None = None, event_id: str | None = None,
             inventory: dict[str, int] | None = None, killer_inventory: dict[str, int] | None = None,
             killer_armor: int = 100, victim_armor: int = 0, game_time: float | None = None, bomb: bool = False,
             suicide: bool = False, team_kill: bool | None = None, match_date: date = MATCH_DATE,
             killer_team: str | None = None) -> None:
        """One kill row.  The killer's inventory defaults to the kill weapon alone, the victim's to a Glock-18;
        ``game_time`` defaults to the tick over 100 (seconds)."""
        if team_kill is None:
            team_kill = killer is not None and SIDE_OF.get(killer) == SIDE_OF.get(victim)
        self.kills.append({
            "match_date": match_date, "match_id": match_id, "map_partition": map_partition, "round_num": round_num,
            "tick": tick, "event_id": event_id if event_id is not None else f"e{len(self.kills):05d}",
            "round_start_tick": round_start_tick if round_start_tick is not None else ROUND_START[round_num],
            "killer_steam_id": killer, "victim_steam_id": victim,
            "killer_name": f"name{killer}" if killer else None, "victim_name": f"name{victim}",
            "killer_hltv_id": killer + 5000 if killer else None, "victim_hltv_id": victim + 5000,
            "killer_team": killer_team or (SIDE_OF[killer] if killer else "Unassigned"),
            "victim_team": SIDE_OF[victim], "weapon": weapon, "is_suicide": suicide, "is_team_kill": team_kill,
            "game_time": game_time if game_time is not None else tick / 100.0,
            "is_bomb_planted": bomb, "killer_armor": killer_armor, "victim_armor": victim_armor,
            "killer_inventory_snapshot_name": killer_inventory if killer_inventory is not None else {weapon: 1},
            "victim_inventory_snapshot_name": inventory if inventory is not None else {"Glock-18": 1},
        })

    def damage_dealt(self, round_num: int, tick: int, attacker: int, victim: int, armor_damage: int, *,
                     match_id: int = 1, map_partition: int = 1, round_start_tick: int | None = None,
                     match_date: date = MATCH_DATE) -> None:
        self.damage.append({
            "match_date": match_date, "match_id": match_id, "map_partition": map_partition, "round_num": round_num,
            "round_start_tick": round_start_tick if round_start_tick is not None else ROUND_START[round_num],
            "tick": tick, "attacker_steam_id": attacker, "victim_steam_id": victim, "armor_damage": armor_damage,
            "health_damage": 20})

    def flash(self, round_num: int, game_time: float, flashed: int, seconds: float, *, match_id: int = 1,
              map_partition: int = 1, round_start_tick: int | None = None, match_date: date = MATCH_DATE) -> None:
        """``flashed`` is blind from ``game_time`` for ``seconds``."""
        self.flashes.append({
            "match_date": match_date, "match_id": match_id, "map_partition": map_partition, "round_num": round_num,
            "round_start_tick": round_start_tick if round_start_tick is not None else ROUND_START[round_num],
            "game_time": game_time, "flashed_steam_id": flashed, "flash_duration_seconds": seconds})

    def restore_burst(self, round_num: int, tick: int, **kwargs: Any) -> None:
        for player in A_PLAYERS + B_PLAYERS:
            self.kill(round_num, tick, None, player, "World", suicide=True, team_kill=False, **kwargs)

    def valid_round(self) -> None:
        """Round 2, hand-computed.  Alive counts are 5 per side at the start.

        tick 10100  A1 kills B1  AK-47 vs Glock-18   alive A5 B5 -> diff 0   equipment (2700-200)/1000 = 2.5
        tick 10200  B2 kills A1  Glock-18 vs AK-47   alive B4 A5 -> diff -1  equipment (200-2700)/1000 = -2.5
        tick 10300  A2 kills B2  AWP                 alive A4 B4 -> diff 0   (A1 and B1 are dead already)
        tick 10400  A3 kills B3  AK-47               alive A4 B3 -> diff 1
        """
        self.kill(2, 10100, 101, 201, "AK-47", inventory={"Glock-18": 1, "Flashbang": 2})
        self.kill(2, 10200, 202, 101, "Glock-18", inventory={"AK-47": 1, "USP-S": 1}, killer_armor=0, victim_armor=100)
        self.kill(2, 10300, 102, 202, "AWP", inventory={"Glock-18": 1})
        self.kill(2, 10400, 103, 203, "AK-47", inventory={"P250": 1, "Smoke Grenade": 1}, bomb=True)
        self.flash(2, 103.0, 103, 2.0)  # A3 is blind at 104.00 s

    def connection(self) -> duckdb.DuckDBPyConnection:
        connection = duckdb.connect()
        inventory = pa.map_(pa.string(), pa.int64())
        kills = pa.Table.from_pylist(self.kills, schema=pa.schema([
            ("match_date", pa.date32()), ("match_id", pa.int64()), ("map_partition", pa.int64()),
            ("round_num", pa.int32()), ("tick", pa.int64()), ("event_id", pa.string()), ("round_start_tick", pa.int64()),
            ("killer_steam_id", pa.int64()), ("victim_steam_id", pa.int64()), ("killer_name", pa.string()),
            ("victim_name", pa.string()), ("killer_hltv_id", pa.int32()), ("victim_hltv_id", pa.int32()),
            ("killer_team", pa.string()), ("victim_team", pa.string()), ("weapon", pa.string()),
            ("is_suicide", pa.bool_()), ("is_team_kill", pa.bool_()), ("game_time", pa.float64()),
            ("is_bomb_planted", pa.bool_()), ("killer_armor", pa.int32()), ("victim_armor", pa.int32()),
            ("killer_inventory_snapshot_name", inventory), ("victim_inventory_snapshot_name", inventory)]))
        damage = pa.Table.from_pylist(self.damage, schema=pa.schema([
            ("match_date", pa.date32()), ("match_id", pa.int64()), ("map_partition", pa.int64()),
            ("round_num", pa.int32()), ("round_start_tick", pa.int64()), ("tick", pa.int64()),
            ("attacker_steam_id", pa.int64()), ("victim_steam_id", pa.int64()), ("armor_damage", pa.int32()),
            ("health_damage", pa.int32())]))
        flashes = pa.Table.from_pylist(self.flashes, schema=pa.schema([
            ("match_date", pa.date32()), ("match_id", pa.int64()), ("map_partition", pa.int64()),
            ("round_num", pa.int32()), ("round_start_tick", pa.int64()), ("game_time", pa.float64()),
            ("flashed_steam_id", pa.int64()), ("flash_duration_seconds", pa.float64())]))
        rounds = pa.Table.from_pylist(self.rounds, schema=pa.schema([
            ("match_id", pa.int64()), ("map_partition", pa.int64()), ("round_num", pa.int32()),
            ("start_tick", pa.int64()), ("end_tick", pa.int64()), ("match_date", pa.date32()),
            ("winner_team", pa.string()), ("map_incomplete", pa.bool_())]))
        states = pa.Table.from_pylist(self.states, schema=pa.schema([
            ("match_id", pa.int64()), ("map_partition", pa.int64()), ("round_num", pa.int32()),
            ("team_id", pa.int32()), ("team_hltv_id", pa.int32()), ("match_date", pa.date32())]))
        maps = pa.Table.from_pylist(self.maps, schema=pa.schema([
            ("match_id", pa.int64()), ("map_partition", pa.int64()), ("match_date", pa.date32()),
            ("map_name", pa.string()), ("team1_hltv_id", pa.int32()), ("team2_hltv_id", pa.int32())]))
        rejected = pa.Table.from_pylist(self.rejected, schema=pa.schema([
            ("match_id", pa.int64()), ("map_partition", pa.int64()), ("match_date", pa.date32()),
            ("rejection_reason", pa.string())]))
        for name, table in (("kill_events", kills), ("round_events", rounds), ("team_states", states),
                            ("match_metadata", maps), ("dq_rejected_maps", rejected), ("damage_events", damage),
                            ("flash_events", flashes)):
            connection.register(f"{name}_arrow", table)
            connection.execute(f"CREATE TABLE {name} AS SELECT * FROM {name}_arrow")
            connection.unregister(f"{name}_arrow")
        return connection


def _rankings(rows: list[tuple[int, date, int, int | None]]) -> pa.Table:
    """Rows are (ranking_key, snapshot_date, hltv_team_id, hltv_world_rank)."""
    return pa.table({"ranking_key": pa.array([r[0] for r in rows], pa.int64()),
                     "snapshot_date": pa.array([r[1] for r in rows], pa.date32()),
                     "hltv_team_id": pa.array([r[2] for r in rows], pa.int64()),
                     "hltv_world_rank": pa.array([r[3] for r in rows], pa.int64())})


DEFAULT_RANKINGS = _rankings([(1, date(2026, 3, 1), TEAM_A, 5), (2, date(2026, 3, 1), TEAM_B, 20)])


def _sources(silver: Silver, rankings: pa.Table = DEFAULT_RANKINGS, version: str = "1") -> de.DuelSources:
    return de.DuelSources(silver.connection, lambda: {table: version for table in de.SILVER_TABLES}, lambda: rankings)


@pytest.fixture
def config(tmp_path: Path) -> DuelRatingConfig:
    return _with_output(_config(), tmp_path)


def _with_output(base: DuelRatingConfig, tmp_path: Path) -> DuelRatingConfig:
    payload = deepcopy(base.to_dict())
    payload["output"]["experiment_location"] = str(tmp_path)
    return load_config_from_mapping(payload)


def _modified(base: DuelRatingConfig, **changes: Any) -> DuelRatingConfig:
    payload = deepcopy(base.to_dict())
    for path, value in changes.items():
        parts = path.split("__")
        target = payload
        for part in parts[:-1]:
            target = target[part]
        target[parts[-1]] = value
    return load_config_from_mapping(payload)


def _duels(result: de.DuelExtraction) -> list[dict[str, Any]]:
    """Duels as rows with the real SteamIDs, ordered by round, tick order of extraction."""
    steam = result.players.column("steam_id").to_pylist()
    rows = result.duels.to_pylist()
    for row in rows:
        row["killer"], row["victim"] = steam[row["killer_idx"]], steam[row["victim_idx"]]
    return rows


def _pairs(result: de.DuelExtraction) -> list[tuple[int, int, int]]:
    return [(r["round_num"], r["killer"], r["victim"]) for r in _duels(result)]


def _extract(silver: Silver, config: DuelRatingConfig, rankings: pa.Table = DEFAULT_RANKINGS) -> de.DuelExtraction:
    return de.extract_duels(config, _sources(silver, rankings))


# ------------------------------------------------------------------ the valid round


def test_valid_round_yields_the_expected_duels_with_hand_computed_features(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()

    result = _extract(silver, config)

    assert _pairs(result) == [(2, 101, 201), (2, 202, 101), (2, 102, 202), (2, 103, 203)]
    assert result.feature_names == (
        "equipment_difference", "armor_difference", "side_map:de_mirage",
        "alive_difference", "blindness_difference", "is_bomb_planted", "round_decided")
    expected = {
        "equipment_difference": [2.5, -2.5, (4750 - 200) / 1000, (2700 - 300) / 1000],
        "armor_difference": [1.0, -1.0, 1.0, 1.0],
        "side_map:de_mirage": [1.0, -1.0, 1.0, 1.0],  # +1 killer CT, -1 killer T
        "alive_difference": [0.0, -1.0, 0.0, 1.0],
        "blindness_difference": [0.0, 0.0, 0.0, 1.0],
        "is_bomb_planted": [0.0, 0.0, 0.0, 1.0],
        "round_decided": [0.0, 0.0, 0.0, 0.0],
    }
    for name, values in expected.items():
        assert result.duels.column(name).to_pylist() == pytest.approx(values), name
    assert result.duels.column("killer_is_ct").to_pylist() == [1, 0, 1, 1]
    assert result.duels.schema.field("equipment_difference").type == pa.float32()
    assert result.duels.schema.field("day").type == pa.int32()
    assert result.duels.column("day").to_pylist() == [(MATCH_DATE - date(1970, 1, 1)).days] * 4
    assert result.stats["duels_with_invalid_alive_count"] == 0


def test_context_features_follow_the_configuration(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()

    result = _extract(silver, _modified(config, model__context_features=["blindness_difference", "alive_difference"]))

    assert result.feature_names == ("blindness_difference", "alive_difference")
    assert [n for n in result.duels.column_names if n not in ("killer_idx", "victim_idx", "day", "match_id",
            "map_partition", "round_num", "killer_is_ct")] == ["blindness_difference", "alive_difference"]
    assert result.feature_matrix().shape == (4, 2)
    assert result.feature_matrix().dtype.name == "float32"


def test_side_map_has_one_column_per_map_with_zero_on_other_maps(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_map(2, 1, "de_nuke")
    silver.add_round(2, 1, 2)
    silver.kill(2, 10100, 201, 101, "AK-47", match_id=2)

    result = _extract(silver, _modified(config, model__context_features=["side_map"]))

    assert result.feature_names == ("side_map:de_mirage", "side_map:de_nuke")
    last = _duels(result)[-1]
    assert (last["killer"], last["side_map:de_mirage"], last["side_map:de_nuke"]) == (201, 0.0, -1.0)


# ------------------------------------------------------------------ excluded categories


@pytest.mark.parametrize("change", [
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "HE Grenade"), id="grenade"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "Molotov"), id="molotov"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "Incendiary Grenade"), id="incendiary"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "C4"), id="c4"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "Zeus x27"), id="zeus"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "Smoke Grenade"), id="smoke"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "Flashbang"), id="flashbang"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 204, "Unknown"), id="unknown-weapon"),
    pytest.param(lambda s: s.kill(2, 10500, 104, 105, "AK-47"), id="team-kill"),
    pytest.param(lambda s: s.kill(2, 10500, None, 204, "World", suicide=True, team_kill=False), id="world-suicide"),
    pytest.param(lambda s: s.kill(2, 10500, 204, 204, "AK-47", suicide=True, team_kill=False), id="self-kill"),
    pytest.param(lambda s: s.kill(1, 1100, 104, 204, "Knife"), id="round-1-knife"),
])
def test_each_excluded_category_is_absent(config: DuelRatingConfig, change) -> None:
    silver = Silver()
    silver.valid_round()
    baseline = _pairs(_extract(silver, config))
    change(silver)

    assert _pairs(_extract(silver, _with_output(config, Path(config.output.experiment_location) / "again"))) == baseline


def test_knife_kill_after_round_one_is_a_duel(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.kill(2, 10500, 104, 204, "Knife")

    assert (2, 104, 204) in _pairs(_extract(silver, config))


def test_rejected_map_is_absent_but_other_map_of_the_series_stays(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_map(1, 2)
    silver.add_round(1, 2, 2)
    silver.kill(2, 10100, 104, 204, match_id=1, map_partition=2)
    silver.rejected.append({"match_id": 1, "map_partition": 2, "match_date": MATCH_DATE,
                            "rejection_reason": "blank_clan_identity"})

    result = _extract(silver, config)

    assert {(r["match_id"], r["map_partition"]) for r in result.duels.to_pylist()} == {(1, 1)}


# The rejection reasons of dq_rejected_maps. Gold v2 excludes a map for any of them and so
# does the duel rating (user decision).
SILVER_REJECTION_REASONS = ("partition_out_of_range", "no_usable_round", "foreign_demo", "overlapping_recordings",
                            "no_state_tables", "duplicate_recording", "blank_clan_identity", "mislabelled_map_name")


@pytest.mark.parametrize("reason", SILVER_REJECTION_REASONS)
def test_a_map_rejected_for_any_reason_is_absent(config: DuelRatingConfig, reason: str) -> None:
    silver = Silver()
    silver.valid_round()
    silver.rejected.append({"match_id": 1, "map_partition": 1, "match_date": MATCH_DATE, "rejection_reason": reason})

    assert _pairs(_extract(silver, config)) == []


def test_maps_rejected_for_blank_clan_identity_and_mislabelled_map_name_are_both_absent(
        config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    for map_partition in (2, 3):
        silver.add_map(1, map_partition, map_name="de_nuke")
        silver.add_round(1, map_partition, 2)
        silver.kill(2, 10100, 104, 204, match_id=1, map_partition=map_partition)
    silver.rejected.append({"match_id": 1, "map_partition": 2, "match_date": MATCH_DATE,
                            "rejection_reason": "blank_clan_identity"})
    silver.rejected.append({"match_id": 1, "map_partition": 3, "match_date": MATCH_DATE,
                            "rejection_reason": "mislabelled_map_name"})

    result = _extract(silver, config)

    assert {(r["match_id"], r["map_partition"]) for r in result.duels.to_pylist()} == {(1, 1)}


def test_rejection_is_not_limited_by_the_extraction_window(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.rejected.append({"match_id": 1, "map_partition": 1, "match_date": date(2025, 1, 1),
                            "rejection_reason": "blank_clan_identity"})

    assert _pairs(_extract(silver, _modified(config, data__window_start="2026-03-01"))) == []


def test_map_with_an_incomplete_round_is_absent_but_other_map_of_the_series_stays(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_map(1, 2)
    silver.add_round(1, 2, 2, map_incomplete=True)
    silver.kill(2, 10100, 104, 204, match_id=1, map_partition=2)

    result = _extract(silver, config)

    assert {(r["match_id"], r["map_partition"]) for r in result.duels.to_pylist()} == {(1, 1)}


def test_one_incomplete_round_row_among_complete_ones_excludes_the_whole_map(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_round(1, 1, 5, start=40000, end=41000, map_incomplete=True)  # the map's other rounds carry NULL
    silver.add_round(1, 1, 6, start=50000, end=51000, map_incomplete=False)

    assert _pairs(_extract(silver, config)) == []


def test_incomplete_flag_on_a_superseded_round_instance_still_excludes_the_map(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_round(1, 1, 2, start=ROUND_START[2] - 500, map_incomplete=True)  # older row of round 2, deduplicated away

    assert _pairs(_extract(silver, config)) == []


@pytest.mark.parametrize("flag", [None, False])
def test_a_map_without_an_incomplete_flag_is_kept(config: DuelRatingConfig, flag: bool | None) -> None:
    silver = Silver()
    silver.valid_round()
    for round_num, start in ((5, 40000), (6, 50000)):
        silver.add_round(1, 1, round_num, start=start, end=start + 1000, map_incomplete=flag)

    assert _pairs(_extract(silver, config)) != []


def test_an_incomplete_map_is_absent_inside_an_extraction_window(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_round(1, 1, 5, start=40000, end=41000, map_incomplete=True)

    assert _pairs(_extract(silver, _modified(config, data__window_start="2026-03-01"))) == []


def test_round_missing_from_round_events_is_out_of_scope(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.kill(0, 500, 104, 204, "AK-47", round_start_tick=0)  # warm-up round 0 is not in round_events

    assert len(_pairs(_extract(silver, config))) == 4


def test_window_limits_the_match_dates(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()

    assert _pairs(_extract(silver, _modified(config, data__window_end="2026-03-09"))) == []
    assert len(_pairs(_extract(silver, _modified(config, data__window_start="2026-03-10",
                                                  data__window_end="2026-03-10")))) == 4


# ------------------------------------------------------------------ reset handling


def test_restore_burst_cuts_everything_before_it_and_restarts_the_alive_count(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(3, 20050, 101, 201, "AK-47")           # before the backup restore: cut
    silver.restore_burst(3, 20100)                     # 10 World suicides at one tick
    silver.kill(3, 20500, 102, 202, "AK-47")           # first live kill after the restore
    silver.kill(3, 20600, 203, 103, "AK-47")           # second

    result = _extract(silver, config)

    assert _pairs(result) == [(3, 102, 202), (3, 203, 103)]
    # five alive per side again at the restore: 5v5 then B alive 5, A alive 4 for the second kill
    assert result.duels.column("alive_difference").to_pylist() == [0.0, -1.0]


def test_fewer_than_five_suicides_at_one_tick_is_not_a_restore(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(3, 20050, 101, 201, "AK-47")
    for player in B_PLAYERS[1:5]:  # four suicides at one tick
        silver.kill(3, 20100, None, player, "World", suicide=True, team_kill=False)

    assert _pairs(_extract(silver, config)) == [(3, 101, 201)]


def test_replayed_round_keeps_both_instances_with_separate_alive_counts(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.rounds = [r for r in silver.rounds if r["round_num"] != 4]
    silver.states = [s for s in silver.states if s["round_num"] != 4]
    silver.add_round(1, 1, 4, start=31000)             # final instance of round 4 starts at 31000
    silver.kill(4, 30100, 101, 201, "AK-47", round_start_tick=30000)   # aborted attempt (after live round 1)
    silver.kill(4, 30200, 202, 102, "AK-47", round_start_tick=30000)
    silver.kill(4, 31100, 101, 201, "AK-47", round_start_tick=31000)   # replay: same duel, new instance

    result = _extract(silver, config)

    assert _pairs(result) == [(4, 101, 201), (4, 202, 102), (4, 101, 201)]
    assert result.duels.column("alive_difference").to_pylist() == [0.0, -1.0, 0.0]


def test_pre_live_attempts_are_dropped(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(1, 600, 101, 201, "AK-47", round_start_tick=500)       # earlier instance of round 1
    silver.kill(2, 700, 102, 202, "AK-47", round_start_tick=650)       # round 2 instance before live round 1 starts
    silver.kill(1, 1100, 103, 203, "AK-47")                             # final instance of round 1

    assert _pairs(_extract(silver, config)) == [(1, 103, 203)]


def test_last_death_of_a_victim_counts(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 10100, 101, 201, "AK-47")
    silver.kill(2, 10900, 102, 201, "AWP")             # the same victim dies again in the instance: this one counts
    silver.kill(2, 10950, 202, 103, "AK-47")

    result = _extract(silver, config)

    assert _pairs(result) == [(2, 102, 201), (2, 202, 103)]
    # the first death was removed from the order too, so A is still at five alive when B's player dies at 10900
    assert result.duels.column("alive_difference").to_pylist() == [0.0, -1.0]


def test_victim_whose_last_death_is_a_suicide_has_no_duel(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 10100, 101, 201, "AK-47")
    silver.kill(2, 10900, None, 201, "World", suicide=True, team_kill=False)

    assert _pairs(_extract(silver, config)) == []


def test_post_round_kill_is_kept_and_flagged_or_dropped_by_policy(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.kill(2, 12500, 104, 204, "AK-47")           # after the round ended (end_tick 12000)

    kept = _duels(_extract(silver, config))
    dropped = _pairs(_extract(silver, _modified(config, data__post_round_kills="drop",
                                                model__context_features=["alive_difference"])))

    assert [(d["killer"], d["round_decided"]) for d in kept] == [(101, 0.0), (202, 0.0), (102, 0.0), (103, 0.0),
                                                                  (104, 1.0)]
    assert (2, 104, 204) not in dropped and len(dropped) == 4


def test_round_decided_cannot_be_selected_when_post_round_kills_are_dropped(config: DuelRatingConfig) -> None:
    # The loader rejects this combination; the guard protects configurations built without it.
    invalid = replace(config, data=replace(config.data, post_round_kills="drop"))
    with pytest.raises(de.ExtractionError, match="round_decided"):
        _extract(Silver(), invalid)


def test_kill_after_the_next_round_started_still_belongs_to_its_instance(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.kill(2, 25000, 104, 204, "AK-47")           # tick base of another demo part: beyond round 3's start tick

    assert (2, 104, 204) in _pairs(_extract(silver, config))


def test_kill_before_its_instance_started_is_dropped(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 9000, 101, 201, "AK-47")

    assert _pairs(_extract(silver, config)) == []


def test_impossible_alive_count_keeps_the_duel_with_zero_difference(config: DuelRatingConfig) -> None:
    silver = Silver()
    for index, victim in enumerate(B_PLAYERS + [EXTRA_T_PLAYER]):   # six different Ts die in one instance
        silver.kill(2, 10100 + index * 10, 101, victim, "AK-47")

    result = _extract(silver, config)

    # victims were alive 5, 4, 3, 2, 1 against five killers alive; the sixth death has no valid count
    assert result.duels.column("alive_difference").to_pylist() == [0.0, 1.0, 2.0, 3.0, 4.0, 0.0]
    assert result.stats["duels_with_invalid_alive_count"] == 1
    assert result.duels.num_rows == 6


# ------------------------------------------------------------------ orientation


ALL_FEATURE_COLUMNS = ["side_map:de_mirage" if name == "side_map" else name for name in sorted(de.CONTEXT_FEATURE_NAMES)]
A, B = 101, 201  # the duelling CT and T of the pre-duel scenarios


def _pre_duel_silver(*, a_wins: bool, post_round: bool) -> Silver:
    """One duel, A (CT) against B (T), from one fixed state before it; only the winner differs between worlds.

    State before the duel (round 2, CT wins it, ends at tick 12000): A has 90 armour and an AK-47, B has 70 armour
    and an AWP plus a Glock-18; A is blind, B is not.  One CT (102) died earlier, so 4 CT and 5 T are alive.  A
    third player (202) had already taken 10 armour from A.
    * A wins: A shoots 30 armour off B (B has 40 at the kill) and kills with the AK-47.
    * B wins: B shoots 60 armour off A (A has 30 at the kill) and kills with the Glock-18.
    ``post_round`` moves the kill after the round's end, so ``round_decided`` is not 0.
    """
    silver = Silver()
    tick = 12500 if post_round else 10500
    game_time = tick / 100.0
    silver.kill(2, 10100, 202, 102, "AK-47")                  # an earlier duel: CT 102 dies
    silver.damage_dealt(2, 10050, 202, A, 10)                 # a third player's damage stays on A
    silver.flash(2, game_time - 1.0, A, 2.0)                  # A is blind at the kill
    a_gun, b_guns = {"AK-47": 1}, {"AWP": 1, "Glock-18": 1}
    if a_wins:
        silver.damage_dealt(2, tick - 50, A, B, 30)
        silver.kill(2, tick, A, B, "AK-47", killer_inventory=a_gun, inventory=b_guns, killer_armor=90,
                    victim_armor=40, game_time=game_time, bomb=True)
    else:
        silver.damage_dealt(2, tick - 50, B, A, 60)
        silver.kill(2, tick, B, A, "Glock-18", killer_inventory=b_guns, inventory=a_gun, killer_armor=70,
                    victim_armor=30, game_time=game_time, bomb=True)
    return silver


def _last_duel(silver: Silver, config: DuelRatingConfig, name: str) -> dict[str, Any]:
    own_cache = _with_output(config, Path(config.output.experiment_location) / name)
    result = _extract(silver, _modified(own_cache, model__context_features=sorted(de.CONTEXT_FEATURE_NAMES)))
    return _duels(result)[-1]


@pytest.mark.parametrize("post_round", [False, True], ids=["in-round", "after-the-round"])
@pytest.mark.parametrize("feature", ALL_FEATURE_COLUMNS)
def test_swap_test_every_context_feature_is_negated_when_the_other_player_wins_the_same_duel(
        config: DuelRatingConfig, feature: str, post_round: bool) -> None:
    a_won = _last_duel(_pre_duel_silver(a_wins=True, post_round=post_round), config, "a-wins")
    b_won = _last_duel(_pre_duel_silver(a_wins=False, post_round=post_round), config, "b-wins")

    assert (a_won["killer"], b_won["killer"]) == (A, B)
    if feature != "round_decided" or post_round:
        assert a_won[feature] != 0.0, "the scenario must exercise the feature"
    assert b_won[feature] == pytest.approx(-a_won[feature])


def test_swap_test_scenario_values_are_the_hand_computed_pre_duel_state(config: DuelRatingConfig) -> None:
    row = _last_duel(_pre_duel_silver(a_wins=True, post_round=False), config, "values")

    assert row["equipment_difference"] == pytest.approx((2700 - 4750) / 1000)  # AK-47 against the AWP
    assert row["armor_difference"] == pytest.approx((90 - 70) / 100)           # 90 against 40 + 30 restored
    assert row["blindness_difference"] == 1.0
    assert row["alive_difference"] == -1.0                                      # 4 CT against 5 T
    assert (row["side_map:de_mirage"], row["is_bomb_planted"], row["round_decided"]) == (1.0, 1.0, 0.0)


# ------------------------------------------------------------------ pre-duel armour


def _armor_difference(config: DuelRatingConfig, silver: Silver) -> float:
    """armor_difference of the one duel A (CT, 100 armour) kills B (T, 40 armour) at tick 10500 of round 2."""
    silver.kill(2, 10500, A, B, "AK-47", killer_armor=100, victim_armor=40)
    result = _extract(silver, _modified(config, model__context_features=["armor_difference"]))
    return result.duels.column("armor_difference").to_pylist()[-1]


@pytest.mark.parametrize("damage, expected", [
    pytest.param([], (100 - 40) / 100, id="no-damage-events"),
    pytest.param([(10400, A, B, 60)], (100 - 100) / 100, id="killer-took-100-down-to-40-restored-to-100"),
    pytest.param([(10200, A, B, 30), (10400, A, B, 30)], 0.0, id="several-hits-add-up"),
    pytest.param([(10400, 102, B, 60)], (100 - 40) / 100, id="third-player-loss-stays-lost"),
    pytest.param([(10400, A, B, 60), (10400, 102, B, 30)], 0.0, id="only-the-killers-share-is-restored"),
    pytest.param([(10500, A, B, 60)], 0.0, id="damage-at-the-kill-tick-counts"),
    pytest.param([(10501, A, B, 60)], (100 - 40) / 100, id="damage-after-the-kill-tick-does-not"),
    pytest.param([(9999, A, B, 60)], (100 - 40) / 100, id="damage-before-the-round-instance-does-not"),
    pytest.param([(10400, A, B, 90)], 0.0, id="capped-at-100"),
    pytest.param([(10400, B, A, 30)], (100 - 40) / 100, id="killer-armour-restored-above-100-is-capped"),
    pytest.param([(10400, A, 202, 60)], (100 - 40) / 100, id="killers-damage-to-another-player-is-not-the-duel"),
])
def test_pre_duel_armour_adds_back_only_the_other_duelists_armour_damage(
        config: DuelRatingConfig, damage: list[tuple[int, int, int, int]], expected: float) -> None:
    silver = Silver()
    for tick, attacker, victim, armor in damage:
        silver.damage_dealt(2, tick, attacker, victim, armor)

    assert _armor_difference(config, silver) == pytest.approx(expected)


def test_armour_damage_of_another_round_instance_or_round_is_not_added_back(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.damage_dealt(2, 10400, A, B, 60, round_start_tick=9000)      # an aborted attempt of the same round
    silver.damage_dealt(3, 20400, A, B, 60)                              # another round
    silver.damage_dealt(2, 10400, A, B, 60, match_id=2)                  # another match
    silver.damage_dealt(2, 10400, A, B, 60, map_partition=2)             # another demo part

    assert _armor_difference(config, silver) == pytest.approx(0.6)


def test_killer_armour_is_restored_by_the_victims_damage_in_the_same_unit(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.damage_dealt(2, 10400, B, A, 30)
    silver.kill(2, 10500, A, B, "AK-47", killer_armor=50, victim_armor=0)

    result = _extract(silver, _modified(config, model__context_features=["armor_difference"]))

    assert result.duels.column("armor_difference").to_pylist() == pytest.approx([0.8])  # (50 + 30) against 0


# ------------------------------------------------------------------ blindness


def _blindness(config: DuelRatingConfig, silver: Silver) -> float:
    """blindness_difference of A (CT) killing B (T) at 105.0 s of round 2."""
    silver.kill(2, 10500, A, B, "AK-47", game_time=105.0)
    result = _extract(silver, _modified(config, model__context_features=["blindness_difference"]))
    return result.duels.column("blindness_difference").to_pylist()[-1]


@pytest.mark.parametrize("flashes, expected", [
    pytest.param([], 0.0, id="no-flash"),
    pytest.param([(104.0, A, 2.0)], 1.0, id="killer-blind"),
    pytest.param([(104.0, B, 2.0)], -1.0, id="victim-blind"),
    pytest.param([(104.0, A, 2.0), (104.5, B, 2.0)], 0.0, id="both-blind"),
    pytest.param([(100.0, B, 2.0)], 0.0, id="flash-ended-before-the-kill"),
    pytest.param([(103.0, B, 2.0)], 0.0, id="flash-ends-exactly-at-the-kill"),
    pytest.param([(105.0, B, 2.0)], -1.0, id="flash-starts-exactly-at-the-kill"),
    pytest.param([(105.5, B, 2.0)], 0.0, id="flash-starts-after-the-kill"),
    pytest.param([(104.0, 102, 2.0)], 0.0, id="a-third-player-is-blind"),
    pytest.param([(103.0, A, 3.0), (104.0, A, 2.0)], 1.0, id="overlapping-flashes-count-once"),
    pytest.param([(104.0, A, 0.0)], 0.0, id="zero-duration-flash"),
])
def test_blindness_difference_follows_the_flash_windows(
        config: DuelRatingConfig, flashes: list[tuple[float, int, float]], expected: float) -> None:
    silver = Silver()
    for game_time, flashed, seconds in flashes:
        silver.flash(2, game_time, flashed, seconds)

    assert _blindness(config, silver) == expected


def test_a_flash_of_another_round_instance_does_not_blind(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.flash(2, 104.0, B, 2.0, round_start_tick=9000)    # an aborted attempt of the same round
    silver.flash(3, 104.0, B, 2.0)                           # another round
    silver.flash(2, 104.0, B, 2.0, match_id=2)               # another match
    silver.flash(2, 104.0, B, 2.0, map_partition=2)          # another demo part

    assert _blindness(config, silver) == 0.0


# ------------------------------------------------------------------ equipment


def test_equipment_difference_compares_the_best_gun_in_both_inventories_not_the_kill_weapon(
        config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 10500, A, B, "Glock-18", killer_inventory={"AWP": 1, "Glock-18": 1, "Flashbang": 2, "Knife": 1},
                inventory={"AK-47": 1, "USP-S": 1, "Smoke Grenade": 1})

    result = _extract(silver, _modified(config, model__context_features=["equipment_difference"]))

    assert result.duels.column("equipment_difference").to_pylist() == pytest.approx([(4750 - 2700) / 1000])


def test_a_player_holding_no_gun_has_best_price_zero_on_either_side(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 10500, A, B, "Knife", killer_inventory={"Knife": 1}, inventory={"Flashbang": 1})

    result = _extract(silver, _modified(config, model__context_features=["equipment_difference"]))

    assert result.duels.column("equipment_difference").to_pylist() == [0.0]


def test_helmet_has_no_feature_and_no_column(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()

    result = _extract(silver, config)

    assert not [name for name in result.duels.column_names if "helmet" in name]
    assert "helmet_difference" not in de.CONTEXT_FEATURE_NAMES and "attacker_blind" not in de.CONTEXT_FEATURE_NAMES


def test_signed_indicators_are_zero_without_their_event_fact(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 10100, 201, 101, "AK-47", killer_armor=0, victim_armor=0, inventory={"AK-47": 1})

    row = _duels(_extract(silver, config))[0]

    assert (row["blindness_difference"], row["is_bomb_planted"], row["round_decided"]) == (0.0, 0.0, 0.0)


def test_round_decided_is_signed_by_the_round_winner(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.rounds = [{**r, "winner_team": "T"} if r["round_num"] == 2 else r for r in silver.rounds]
    silver.kill(2, 12500, 201, 101, "AK-47")           # T killer after a T win
    silver.kill(2, 12600, 102, 202, "AK-47")           # CT killer after a T win
    silver.rounds = [{**r, "winner_team": "Unassigned"} if r["round_num"] == 3 else r for r in silver.rounds]
    silver.kill(3, 28500, 103, 203, "AK-47")           # unknown winner

    rows = _duels(_extract(silver, config))

    assert [(r["killer"], r["round_decided"]) for r in rows] == [(201, 1.0), (102, -1.0), (103, 0.0)]


# ------------------------------------------------------------------ map_partition


def test_maps_of_one_series_do_not_mix(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    silver.add_map(1, 2)
    silver.add_round(1, 2, 2)
    # same match, same round number, same victim as the first map's first duel
    silver.kill(2, 10100, 104, 201, "AK-47", map_partition=2)
    silver.restore_burst(2, 10050, map_partition=2)

    result = _extract(silver, config)

    by_map: dict[Any, list[tuple[Any, Any, Any]]] = {}
    for row in _duels(result):
        by_map.setdefault(row["map_partition"], []).append((row["killer"], row["victim"], row["alive_difference"]))
    assert by_map[1] == [(101, 201, 0.0), (202, 101, -1.0), (102, 202, 0.0), (103, 203, 1.0)]
    assert by_map[2] == [(104, 201, 0.0)]


def test_every_partition_clause_in_the_extraction_sql_keys_on_map_partition() -> None:
    scripts = [de._SCOPE_SQL, de._KILLS_SQL, de._RULE_SQL, de._TEAM_SQL, de._PLAYER_SQL]
    clauses = [m.group(1) for script in scripts for m in re.finditer(r"PARTITION BY ([^\n]*)", script)]
    keyed = [c for c in clauses if "match_id" in c]
    assert keyed and all("map_partition" in c for c in keyed)
    joins = [m.group(0) for script in scripts for m in re.finditer(r"JOIN \w+ AS \w+ ON [^\n]*", script)
             if "match_id" in m.group(0)]
    assert joins and all("map_partition" in j for j in joins)


# ------------------------------------------------------------------ team and rank


def test_players_and_player_maps_carry_team_and_as_of_rank(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    rankings = _rankings([
        (1, date(2026, 3, 1), TEAM_A, 5),
        (2, date(2026, 3, 10), TEAM_A, 3),     # same day as the match: not before it
        (3, date(2026, 3, 15), TEAM_A, 1),     # later
        (4, date(2026, 3, 15), TEAM_B, 7),     # team B is ranked only after the match
    ])

    result = _extract(silver, config, rankings)

    players = {p["steam_id"]: p for p in result.players.to_pylist()}
    assert players[101]["first_team_hltv_id"] == TEAM_A and players[101]["first_team_rank"] == 5
    assert players[201]["first_team_hltv_id"] == TEAM_B and players[201]["first_team_rank"] is None
    assert players[101]["hltv_id"] == 5101 and players[101]["name"] == "name101"
    assert players[101]["first_match_date"] == MATCH_DATE
    maps = result.player_maps.to_pylist()
    assert {(m["team_hltv_id"], m["team_rank"]) for m in maps if m["player_idx"] == players[101]["player_idx"]} == {(TEAM_A, 5)}
    assert all(m["team_rank"] is None for m in maps if m["team_hltv_id"] == TEAM_B)


def test_snapshot_before_the_match_with_the_highest_key_wins_a_tie(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    rankings = _rankings([(1, date(2026, 2, 20), TEAM_A, 30), (5, date(2026, 3, 2), TEAM_A, 9),
                          (6, date(2026, 3, 2), TEAM_A, 8)])

    result = _extract(silver, config, rankings)

    assert {p["first_team_rank"] for p in result.players.to_pylist() if p["steam_id"] in A_PLAYERS} == {8}


def test_first_match_defines_the_player_rank_while_later_maps_use_their_own_snapshot(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    later = date(2026, 3, 20)
    silver.add_map(7, 1, "de_mirage", later)
    silver.add_round(7, 1, 2, match_date=later)
    silver.kill(2, 10100, 101, 201, "AK-47", match_id=7, match_date=later)
    rankings = _rankings([(1, date(2026, 3, 1), TEAM_A, 5), (2, date(2026, 3, 15), TEAM_A, 2)])

    result = _extract(silver, config, rankings)

    player = next(p for p in result.players.to_pylist() if p["steam_id"] == 101)
    assert (player["first_match_date"], player["first_team_rank"]) == (MATCH_DATE, 5)
    ranks = {(m["match_id"], m["team_rank"]) for m in result.player_maps.to_pylist()
             if m["player_idx"] == player["player_idx"]}
    assert ranks == {(1, 5), (7, 2)}


def test_team_vote_outside_the_map_pair_falls_back_to_teammates(config: DuelRatingConfig) -> None:
    silver = Silver()
    # Round 2 reports foreign team ids for both sides; round 3 reports the right ones.
    silver.states = [s for s in silver.states if s["round_num"] != 2]
    for side_id, team in ((2, 8888), (3, 9999)):
        silver.states.append({"match_id": 1, "map_partition": 1, "round_num": 2, "team_id": side_id,
                              "team_hltv_id": team, "match_date": MATCH_DATE})
    silver.valid_round()                                # 101-103 and 201-203 appear in round 2 only
    silver.kill(2, 10500, 104, 204, "AK-47")            # 104 and 204 also appear in round 3
    silver.kill(3, 20100, 104, 204, "AK-47")

    result = _extract(silver, config)

    teams = {p["steam_id"]: p["first_team_hltv_id"] for p in result.players.to_pylist()}
    assert teams[104] == TEAM_A and teams[204] == TEAM_B          # resolved from their round-3 team state
    assert teams[101] == TEAM_A and teams[103] == TEAM_A          # round-2 CT teammates of 104
    assert teams[201] == TEAM_B and teams[203] == TEAM_B          # round-2 T teammates of 204


def test_team_resolved_from_the_opposing_cohort_when_no_team_state_exists(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.states = [s for s in silver.states if not (s["round_num"] == 2 and s["team_id"] == 3)]  # no CT team in round 2
    silver.valid_round()

    result = _extract(silver, config)

    teams = {p["steam_id"]: p["first_team_hltv_id"] for p in result.players.to_pylist()}
    assert teams[101] == TEAM_A and teams[201] == TEAM_B


def test_player_without_any_team_evidence_has_no_team_and_no_rank(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.states = []
    silver.maps = [{**silver.maps[0], "team1_hltv_id": None, "team2_hltv_id": None}]
    silver.valid_round()

    result = _extract(silver, config)

    assert all(p["first_team_hltv_id"] is None and p["first_team_rank"] is None for p in result.players.to_pylist())
    assert result.stats["player_maps_without_team"] == 6


# ------------------------------------------------------------------ cache


class _SilverMustNotBeOpened(AssertionError):
    pass


def _forbidden_silver() -> duckdb.DuckDBPyConnection:
    raise _SilverMustNotBeOpened("silver was read")


def _cached_sources(silver: Silver, *, rankings: pa.Table = DEFAULT_RANKINGS, version: str = "1",
                    forbidden: bool = False) -> de.DuelSources:
    return de.DuelSources(_forbidden_silver if forbidden else silver.connection,
                          lambda: {table: version for table in de.SILVER_TABLES}, lambda: rankings)


def test_map_results_credit_rounds_to_the_team_that_held_the_winning_side(config: DuelRatingConfig) -> None:
    silver = Silver()  # match 1: four rounds won by CT, which team A holds throughout -> A wins 4-0
    silver.valid_round()
    swapped: dict[str, int | None] = {"T": TEAM_A, "CT": TEAM_B}
    cases: list[tuple[int, list[str], dict[str, int | None] | None]] = [
            (2, ["CT", "T", "T", "T"], None),       # A holds CT: B wins 3-1
            (3, ["CT", "T"], None),                 # 1-1: no winner
            (4, ["CT", "CT", "T", "T"], swapped)]  # sides swap after round 2: A wins 4-0 although CT and T won 2 each
    for match_id, winners, sides_after_two in cases:
        silver.add_map(match_id, 1)
        for round_num, winner in enumerate(winners, start=1):
            silver.add_round(match_id, 1, round_num, winner=winner,
                             team_states=sides_after_two if sides_after_two and round_num > 2 else None)
        silver.kill(2, 10100, 101, 201, match_id=match_id)

    result = _extract(silver, config)

    assert result.map_results.to_pylist() == [
        {"match_id": 1, "map_partition": 1, "winner_team_hltv_id": TEAM_A},
        {"match_id": 2, "map_partition": 1, "winner_team_hltv_id": TEAM_B},
        {"match_id": 4, "map_partition": 1, "winner_team_hltv_id": TEAM_A}]


def test_second_call_with_the_same_snapshot_reads_the_cache_not_silver(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    first = de.extract_duels(config, _cached_sources(silver))

    second = de.extract_duels(config, _cached_sources(silver, forbidden=True))

    assert (first.from_cache, second.from_cache) == (False, True)
    assert second.duels.equals(first.duels) and second.players.equals(first.players)
    assert second.player_maps.equals(first.player_maps) and second.feature_names == first.feature_names
    assert second.map_results.equals(first.map_results)


@pytest.mark.parametrize("changes", [
    {"model__half_life_days": 30},
    {"model__prior_strength": 2.0},
    {"optimizer__device": "cuda", "optimizer__iterations": 10},
    {"ranking__k": 2.0},
    {"evaluation__step_days": 7},
    {"data__team_rankings__host": "tunnel-host", "data__team_rankings__port": 15433},
], ids=["half-life", "prior-strength", "optimizer", "ranking", "evaluation", "rankings-location"])
def test_fit_only_and_location_changes_still_read_the_cache(config: DuelRatingConfig, changes) -> None:
    silver = Silver()
    silver.valid_round()
    de.extract_duels(config, _cached_sources(silver))

    changed = de.extract_duels(_modified(config, **changes), _cached_sources(silver, forbidden=True))

    assert changed.from_cache


@pytest.mark.parametrize("changes", [
    {"data__excluded_weapons": ["C4"]},
    {"data__post_round_kills": "drop", "model__context_features": ["alive_difference"]},
    {"data__window_start": "2026-01-01"},
    {"data__silver_prefix": "other-silver"},
    {"data__team_rankings__table": "other_rankings"},
    {"model__context_features": ["alive_difference"]},
], ids=["weapons", "post-round", "window", "silver-prefix", "rankings-table", "features"])
def test_extraction_setting_changes_miss_the_cache(config: DuelRatingConfig, changes) -> None:
    silver = Silver()
    silver.valid_round()
    de.extract_duels(config, _cached_sources(silver))

    with pytest.raises(_SilverMustNotBeOpened):
        de.extract_duels(_modified(config, **changes), _cached_sources(silver, forbidden=True))


def test_a_cache_built_under_an_older_rules_version_is_a_miss(
        config: DuelRatingConfig, monkeypatch: pytest.MonkeyPatch) -> None:
    silver = Silver()
    silver.valid_round()
    with monkeypatch.context() as older:
        older.setattr(de, "EXTRACTION_RULES_VERSION", de.EXTRACTION_RULES_VERSION - 1)
        de.extract_duels(config, _cached_sources(silver))
    assert de.extract_duels(config, _cached_sources(silver)).from_cache is False  # the older entry is not reused
    assert de.extract_duels(config, _cached_sources(silver, forbidden=True)).from_cache is True


def test_new_silver_version_or_changed_rankings_miss_the_cache(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    de.extract_duels(config, _cached_sources(silver))

    with pytest.raises(_SilverMustNotBeOpened):
        de.extract_duels(config, _cached_sources(silver, version="2", forbidden=True))
    with pytest.raises(_SilverMustNotBeOpened):
        moved = _rankings([(1, date(2026, 3, 1), TEAM_A, 6)])
        de.extract_duels(config, _cached_sources(silver, rankings=moved, forbidden=True))


@pytest.mark.parametrize("table", de.SILVER_TABLES)
def test_a_new_delta_version_of_any_single_silver_table_misses_the_cache(config: DuelRatingConfig, table: str) -> None:
    silver = Silver()
    silver.valid_round()
    de.extract_duels(config, _cached_sources(silver))
    bumped = de.DuelSources(_forbidden_silver, lambda: {t: "2" if t == table else "1" for t in de.SILVER_TABLES},
                            lambda: DEFAULT_RANKINGS)

    with pytest.raises(_SilverMustNotBeOpened):
        de.extract_duels(config, bumped)


def test_a_cache_hit_still_computes_the_snapshot_and_does_not_open_silver(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    de.extract_duels(config, _cached_sources(silver))
    calls: list[str] = []

    def snapshot() -> dict[str, str]:
        calls.append("snapshot")
        return {t: "1" for t in de.SILVER_TABLES}

    hit = de.extract_duels(config, de.DuelSources(_forbidden_silver, snapshot, lambda: DEFAULT_RANKINGS))

    assert hit.from_cache and calls == ["snapshot"]


def test_the_snapshot_and_the_rankings_are_looked_up_side_by_side(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    meeting = threading.Barrier(2, timeout=10)  # releases only when both lookups are running at once

    def snapshot() -> dict[str, str]:
        meeting.wait()
        return {t: "1" for t in de.SILVER_TABLES}

    def rankings() -> pa.Table:
        meeting.wait()
        return DEFAULT_RANKINGS

    result = de.extract_duels(config, de.DuelSources(silver.connection, snapshot, rankings))

    assert not result.from_cache


def test_rankings_fingerprint_ignores_row_order_and_detects_content_changes() -> None:
    rows: list[tuple[int, date, int, int | None]] = [
        (1, date(2026, 3, 1), TEAM_A, 5), (2, date(2026, 3, 8), TEAM_A, 6), (3, date(2026, 3, 1), TEAM_B, 20)]

    assert de.rankings_fingerprint(_rankings(rows)) == de.rankings_fingerprint(_rankings(rows[::-1]))
    assert de.rankings_fingerprint(_rankings(rows)) != de.rankings_fingerprint(_rankings(rows[:2] + [(3, date(2026, 3, 1), TEAM_B, 21)]))


def test_extraction_hash_covers_exactly_the_extraction_settings(config: DuelRatingConfig) -> None:
    baseline = de.extraction_hash(config)
    assert de.extraction_hash(_modified(config, model__half_life_days=1)) == baseline
    assert de.extraction_hash(_modified(config, data__excluded_weapons=["Molotov", "C4", "HE Grenade",
                                        "Incendiary Grenade", "Inferno", "Zeus x27", "Smoke Grenade", "Flashbang",
                                        "Unknown"])) == baseline  # order is irrelevant
    assert de.extraction_hash(_modified(config, data__window_end="2026-04-01")) != baseline


# ------------------------------------------------------------------ credentials and rankings access


def test_rankings_credentials_come_from_the_given_environment_without_fallback() -> None:
    with pytest.raises(de.ExtractionError, match="PLATFORM_PG_PASSWORD"):
        de.database_credentials_from_environment({"PLATFORM_PG_USER": "u"})
    database = de.database_credentials_from_environment({"PLATFORM_PG_USER": "u", "PLATFORM_PG_PASSWORD": "topsecret"})
    assert "topsecret" not in repr(database)


def test_rankings_are_read_through_a_read_only_connection(monkeypatch: pytest.MonkeyPatch, config: DuelRatingConfig) -> None:
    calls: dict[str, Any] = {}

    class FakeConnection:
        def __enter__(self) -> "FakeConnection":
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

        def execute(self, query: Any) -> "FakeConnection":
            calls["query"] = query.as_string()
            return self

        def fetchall(self) -> list[tuple[Any, ...]]:
            return [(1, date(2026, 3, 1), TEAM_A, 5), (2, date(2026, 3, 1), TEAM_B, None)]

    def fake_connect(**kwargs: Any) -> FakeConnection:
        calls["kwargs"] = kwargs
        return FakeConnection()

    monkeypatch.setattr(de.psycopg, "connect", fake_connect)

    table = de.read_team_rankings(config.data.team_rankings, de.DatabaseCredentials("reader", "pw"))

    assert calls["kwargs"]["host"] == "ranking-db" and calls["kwargs"]["port"] == 5432
    assert calls["kwargs"]["dbname"] == "metadata" and calls["kwargs"]["user"] == "reader"
    assert "default_transaction_read_only=on" in calls["kwargs"]["options"]
    assert '"bronze"."team_rankings"' in calls["query"]
    assert table.to_pylist()[1]["hltv_world_rank"] is None and table.num_rows == 2
