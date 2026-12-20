"""Halftime dataset from fixture Gold V2 tables, through ``build_halftime_dataset``.

Expected rows are written by hand from the dataset rules (spec criterion 10, ``halftime_dataset`` docstring) and from
CS2 rules: sides swap before round 13 and before rounds 28, 34, ...; a legal final score is 13 + 3n for the winner.
The lake is never reached: the Gold tables are in-memory DuckDB tables with the columns the dataset reads.
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path
from typing import Any, Sequence

import duckdb
import pyarrow.parquet as pq

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from map_round_projection import halftime_dataset as hd  # noqa: E402
from map_round_projection.config import ProjectionConfig, load_config_from_mapping  # noqa: E402
from test_map_round_projection_config import valid_payload  # noqa: E402

T, CT = 2, 3  # side ids of the Gold tables
SIDE_NAME = {T: "T", CT: "CT"}
DAY = dt.date(2026, 9, 1)
SNAPSHOT = {hd.SNAPSHOT_BUCKET_KEY: "bucket", "fact_map_outcome": "11", "fact_team_round": "12",
            "fact_player_round": "13"}

MAP_COLUMNS = ("match_id", "map_partition", "team_identity_key", "match_date", "map_name", "team_hltv_id",
               "first_half_rounds_for", "first_half_rounds_played", "rounds_for", "rounds_played",
               "overtime_played", "map_decided")
TEAM_ROUND_COLUMNS = ("match_id", "map_partition", "round_num", "team_id", "team_identity_key", "team_side",
                      "team_world_rank", "round_won")
PLAYER_ROUND_COLUMNS = ("match_id", "map_partition", "round_num", "player_steam_id", "player_hltv_id",
                        "player_team_id")


def _side_id_in_round(first_half_side: int, round_num: int) -> int:
    """Side id of a team that holds ``first_half_side`` in round 1: swaps before 13 and 28, 34, 40, ..."""
    swaps = (round_num >= 13) + (0 if round_num < 28 else (round_num - 28) // 6 + 1)
    return 5 - first_half_side if swaps % 2 else first_half_side


class Gold:
    """Fixture Gold V2: three in-memory tables plus helpers that write the rows of whole maps."""

    def __init__(self) -> None:
        self.maps: list[tuple[Any, ...]] = []
        self.team_rounds: list[tuple[Any, ...]] = []
        self.player_rounds: list[tuple[Any, ...]] = []

    def slot_row(self, match_id: int, key: str | None, *, hltv: int | None = 1, half: tuple[int | None, int | None],
                 final: int | None, played: int | None, decided: int | None = 1, overtime: int = 0,
                 partition: int = 1, map_name: str = "de_mirage") -> None:
        self.maps.append((match_id, partition, key, DAY, map_name, hltv, half[0], half[1], final, played, overtime,
                          decided))

    def team_round(self, match_id: int, round_num: int, key: str, side_id: int, *, rank: int | None = None,
                   won: int | None = 0, partition: int = 1) -> None:
        self.team_rounds.append((match_id, partition, round_num, side_id, key, SIDE_NAME[side_id], rank, won))

    def player_round(self, match_id: int, round_num: int, steam_id: int, side_id: int, *, hltv: int | None = None,
                     partition: int = 1) -> None:
        self.player_rounds.append((match_id, partition, round_num, steam_id, hltv, side_id))

    def play_map(self, match_id: int, *, keys: tuple[str, str], a_won_rounds: Sequence[bool],
                 first_sides: tuple[int, int] = (CT, T), ranks: dict[tuple[str, int], int] | None = None,
                 players: dict[str, dict[int, tuple[int, int]]] | None = None, partition: int = 1,
                 insert_second_first: bool = False) -> None:
        """A complete decided map between ``keys`` = (first slot, second slot), slot one winning the rounds listed.

        ``ranks[(key, round)]`` stamps a world rank on that slot's team round; ``players[key]`` maps a steam id to the
        (first, last) round it played for the slot.  Writes the team rounds, the player rounds and the two map rows.
        """
        ranks = ranks or {}
        played = len(a_won_rounds)
        half_one = sum(a_won_rounds[:12])
        final_one = sum(a_won_rounds)
        final_two = played - final_one
        overtime = int(played > 24)
        slots = [(keys[0], first_sides[0], half_one, final_one), (keys[1], first_sides[1], 12 - half_one, final_two)]
        for key, first_side, half, final in (slots[::-1] if insert_second_first else slots):
            self.slot_row(match_id, key, half=(half, 12), final=final, played=played, overtime=overtime,
                          partition=partition)
        for round_num in range(1, played + 1):
            for index, (key, first_side, _, _) in enumerate(slots):
                won = a_won_rounds[round_num - 1] if index == 0 else not a_won_rounds[round_num - 1]
                self.team_round(match_id, round_num, key, _side_id_in_round(first_side, round_num),
                                rank=ranks.get((key, round_num)), won=int(won), partition=partition)
        for key, first_side, _, _ in slots:
            for steam_id, (first, last) in (players or {}).get(key, {}).items():
                for round_num in range(first, min(last, played) + 1):
                    self.player_round(match_id, round_num, steam_id, _side_id_in_round(first_side, round_num),
                                      hltv=steam_id % 1000, partition=partition)

    def connection(self) -> duckdb.DuckDBPyConnection:
        connection = duckdb.connect(":memory:")
        for name, columns, rows, types in (
                ("fact_map_outcome", MAP_COLUMNS, self.maps,
                 "BIGINT, BIGINT, VARCHAR, DATE, VARCHAR, INTEGER, BIGINT, BIGINT, BIGINT, BIGINT, INTEGER, INTEGER"),
                ("fact_team_round", TEAM_ROUND_COLUMNS, self.team_rounds,
                 "BIGINT, BIGINT, INTEGER, INTEGER, VARCHAR, VARCHAR, INTEGER, INTEGER"),
                ("fact_player_round", PLAYER_ROUND_COLUMNS, self.player_rounds,
                 "BIGINT, BIGINT, INTEGER, BIGINT, INTEGER, INTEGER")):
            definition = ", ".join(f"{c} {t}" for c, t in zip(columns, types.split(", ")))
            connection.execute(f"CREATE TABLE {name} ({definition})")
            if rows:
                connection.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * len(columns))})", rows)
        return connection

    def sources(self) -> hd.GoldSources:
        return hd.GoldSources(self.connection, lambda: SNAPSHOT)


def _config(tmp_path: Path) -> ProjectionConfig:
    return load_config_from_mapping(valid_payload(str(tmp_path)))


def _build(gold: Gold, tmp_path: Path) -> hd.HalftimeDataset:
    return hd.build_halftime_dataset(_config(tmp_path), gold.sources())


def _rows(table: Any) -> list[dict[str, Any]]:
    return table.to_pylist()


def _first(table: Any, **match: Any) -> dict[str, Any]:
    found = [row for row in _rows(table) if all(row[k] == v for k, v in match.items())]
    assert len(found) == 1, (match, found)
    return found[0]


# A regulation map of 22 rounds.  Slot "tm-a" (the lower key, so team A; its row is inserted second) wins 5 of the
# first 12 rounds and 4 of the last 10: it loses 9-13 after trailing 5-7 at halftime.
A_WON = [True] * 5 + [False] * 7 + [True] * 4 + [False] * 6


def _regulation_gold() -> Gold:
    gold = Gold()
    gold.play_map(
        101, keys=("tm-a", "tm-b"), a_won_rounds=A_WON, first_sides=(CT, T), insert_second_first=True,
        # tm-b: no rank in round 1, 20 in round 2 (the first stamped value), 18 later; tm-a is never stamped.
        ranks={("tm-b", 2): 20, ("tm-b", 3): 18, ("tm-b", 15): 17},
        players={"tm-a": {1001: (1, 22), 1002: (1, 22), 1003: (1, 22), 1004: (1, 22), 1005: (1, 5),
                          1006: (6, 22)},
                 "tm-b": {2001: (1, 22), 2002: (1, 22), 2003: (1, 22), 2004: (1, 22), 2005: (1, 14),
                          2006: (15, 22)}})
    return gold


def test_a_regulation_map_has_the_hand_written_halftime_row(tmp_path: Path) -> None:
    dataset = _build(_regulation_gold(), tmp_path)

    assert dataset.maps.num_rows == 1
    assert _rows(dataset.maps)[0] == {
        "match_id": 101, "map_partition": 1, "match_date": DAY, "map_name": "de_mirage",
        "team_a_key": "tm-a", "team_b_key": "tm-b", "team_a_hltv_id": 1, "team_b_hltv_id": 1,
        "a_halftime_rounds": 5, "b_halftime_rounds": 7,
        # A held CT in the first half, so it holds T from round 13.
        "a_second_half_side": "T",
        "a_world_rank": None, "b_world_rank": 20,
        "rounds_played": 22, "remaining_rounds": 10, "a_final_rounds": 9, "b_final_rounds": 13,
        "a_won_map": False, "overtime_played": False}


def test_orientation_is_the_lower_key_whatever_the_row_order(tmp_path: Path) -> None:
    ascending = _regulation_gold()
    descending = Gold()
    descending.play_map(101, keys=("tm-b", "tm-a"), a_won_rounds=[not won for won in A_WON], first_sides=(T, CT),
                        ranks={("tm-b", 2): 20, ("tm-b", 3): 18, ("tm-b", 15): 17},
                        players={"tm-b": {2001: (1, 22)}, "tm-a": {1001: (1, 22)}})

    first = _first(_build(ascending, tmp_path).maps, match_id=101)
    second = _first(_build(descending, tmp_path).maps, match_id=101)

    assert first["team_a_key"] == second["team_a_key"] == "tm-a"
    assert {k: first[k] for k in ("a_halftime_rounds", "a_second_half_side", "a_final_rounds", "a_world_rank",
                                  "b_world_rank")} == \
           {k: second[k] for k in ("a_halftime_rounds", "a_second_half_side", "a_final_rounds", "a_world_rank",
                                   "b_world_rank")}


def test_second_half_rounds_are_a_rounds_13_and_later_with_a_side_and_result(tmp_path: Path) -> None:
    dataset = _build(_regulation_gold(), tmp_path)

    # A (tm-a) holds T in rounds 13-22; it wins rounds 13-16 and loses 17-22 (A_WON[12:]).
    expected = [{"match_id": 101, "map_partition": 1, "round_num": 13 + i, "a_side": "T", "a_won": won}
                for i, won in enumerate([True] * 4 + [False] * 6)]
    assert _rows(dataset.second_half_rounds) == expected


def test_halftime_rosters_hold_the_players_of_rounds_1_to_12_by_slot(tmp_path: Path) -> None:
    dataset = _build(_regulation_gold(), tmp_path)

    # 1005 leaves after round 5 and 1006 joins in round 6 (both first-half players); 2005 plays through round 14,
    # so 12 first-half rounds; 2006 joins in round 15, after halftime, and is not in the roster.
    assert [(r["team"], r["team_key"], r["player_steam_id"], r["player_hltv_id"], r["first_half_rounds"])
            for r in _rows(dataset.rosters)] == [
        ("A", "tm-a", 1001, 1, 12), ("A", "tm-a", 1002, 2, 12), ("A", "tm-a", 1003, 3, 12),
        ("A", "tm-a", 1004, 4, 12), ("A", "tm-a", 1005, 5, 5), ("A", "tm-a", 1006, 6, 7),
        ("B", "tm-b", 2001, 1, 12), ("B", "tm-b", 2002, 2, 12), ("B", "tm-b", 2003, 3, 12),
        ("B", "tm-b", 2004, 4, 12), ("B", "tm-b", 2005, 5, 12)]


def test_a_player_row_whose_side_id_matches_no_slot_round_is_not_on_a_roster(tmp_path: Path) -> None:
    gold = _regulation_gold()
    gold.player_round(101, 3, 9999, 1)  # a spectator: side id 1 is neither T nor CT

    dataset = _build(gold, tmp_path)

    assert 9999 not in dataset.rosters.column("player_steam_id").to_pylist()


# An overtime map: 12-12 after regulation, then slot "tm-a" wins the first overtime segment 4-2... final 16-14.
OT_A_WON = ([True] * 6 + [False] * 6        # first half 6-6
            + [True] * 6 + [False] * 6      # second half: 12-12 after round 24
            + [True, True, False, True, False, True]  # rounds 25-30: A wins 4 of 6
            )


def test_an_overtime_map_keeps_overtime_rounds_with_swapped_sides(tmp_path: Path) -> None:
    gold = Gold()
    gold.play_map(202, keys=("tm-a", "tm-b"), a_won_rounds=OT_A_WON, first_sides=(T, CT))

    dataset = _build(gold, tmp_path)

    row = _rows(dataset.maps)[0]
    assert (row["a_halftime_rounds"], row["b_halftime_rounds"], row["a_second_half_side"]) == (6, 6, "CT")
    assert (row["rounds_played"], row["remaining_rounds"], row["overtime_played"]) == (30, 18, True)
    assert (row["a_final_rounds"], row["b_final_rounds"], row["a_won_map"]) == (16, 14, True)
    # A: T in rounds 1-12, CT in 13-24, CT in 25-27 (round 25 starts overtime without a swap), T in 28-30.
    sides = {r["round_num"]: r["a_side"] for r in _rows(dataset.second_half_rounds)}
    assert [sides[n] for n in (13, 24, 25, 27, 28, 30)] == ["CT", "CT", "CT", "CT", "T", "T"]
    assert sorted(sides) == list(range(13, 31))
    assert [r["a_won"] for r in _rows(dataset.second_half_rounds)][12:] == OT_A_WON[24:]


def test_a_map_without_any_stamped_world_rank_keeps_both_ranks_null(tmp_path: Path) -> None:
    gold = Gold()
    gold.play_map(303, keys=("tm-a", "tm-b"), a_won_rounds=A_WON, ranks={("tm-a", 20): 5})  # only after halftime

    row = _rows(_build(gold, tmp_path).maps)[0]

    assert (row["a_world_rank"], row["b_world_rank"]) == (None, None)


def test_nothing_after_round_12_changes_a_halftime_feature(tmp_path: Path) -> None:
    base = _regulation_gold()
    changed = _regulation_gold()
    # Different later rank stamps and a different late roster change no halftime column.
    changed.team_rounds = [r[:6] + (99 if r[2] > 12 else r[6], r[7]) for r in changed.team_rounds]
    changed.player_rounds = [r for r in changed.player_rounds if not (r[2] > 12 and r[3] == 1001)]

    first, second = _build(base, tmp_path), _build(changed, tmp_path)

    assert first.maps == second.maps
    assert first.rosters == second.rosters


# ------------------------------------------------------------------ exclusions


def _excluded_gold() -> Gold:
    gold = Gold()
    gold.play_map(101, keys=("tm-a", "tm-b"), a_won_rounds=A_WON)  # kept
    # not_two_team_slots: three slots (identity flicker); a single slot; a null key.
    for key in ("tm-a", "tm-b", "tm-c"):
        gold.slot_row(401, key, half=(4, 12), final=9, played=22)
    gold.slot_row(402, "tm-a", half=(7, 12), final=13, played=22)
    gold.slot_row(403, "tm-a", half=(7, 12), final=13, played=22)
    gold.slot_row(403, None, half=(5, 12), final=9, played=22)
    # first_half_not_12_rounds: only 11 rounds played in the first half; and 12 played but 11 won in total.
    gold.slot_row(411, "tm-a", half=(6, 11), final=13, played=24)
    gold.slot_row(411, "tm-b", half=(5, 11), final=11, played=24)
    gold.slot_row(412, "tm-a", half=(6, 12), final=13, played=24)
    gold.slot_row(412, "tm-b", half=(5, 12), final=11, played=24)
    # map_not_decided: 12-12 after 24 rounds, decided 0 (the score alone would also be illegal: counted here first).
    gold.slot_row(421, "tm-a", half=(6, 12), final=12, played=24, decided=0)
    gold.slot_row(421, "tm-b", half=(6, 12), final=12, played=24, decided=0)
    # illegal_final_score: 14-9 is no legal score; 13-9 over 23 played rounds does not add up.
    gold.slot_row(431, "tm-a", half=(6, 12), final=14, played=23)
    gold.slot_row(431, "tm-b", half=(6, 12), final=9, played=23)
    gold.slot_row(432, "tm-a", half=(7, 12), final=13, played=23)
    gold.slot_row(432, "tm-b", half=(5, 12), final=9, played=23)
    # a map that fails two rules is counted once, under the first: first half 11 rounds and an illegal score.
    gold.slot_row(441, "tm-a", half=(6, 11), final=14, played=23, decided=0)
    gold.slot_row(441, "tm-b", half=(5, 11), final=9, played=23, decided=0)
    return gold


def test_the_four_exclusion_rules_exclude_exactly_their_maps_and_count_them(tmp_path: Path) -> None:
    dataset = _build(_excluded_gold(), tmp_path)

    assert dataset.maps.column("match_id").to_pylist() == [101]
    assert dataset.maps_read == 10
    assert dict(dataset.exclusions) == {"not_two_team_slots": 3, "first_half_not_12_rounds": 3,
                                        "map_not_decided": 1, "illegal_final_score": 2}
    assert dataset.maps.num_rows + sum(dataset.exclusions.values()) == dataset.maps_read


def test_an_excluded_map_leaves_no_row_in_any_table(tmp_path: Path) -> None:
    gold = _excluded_gold()
    for round_num in range(1, 23):  # rounds and players of an excluded map (match 431) exist in the other tables
        gold.team_round(431, round_num, "tm-a", CT)
        gold.player_round(431, round_num, 7001, CT)

    dataset = _build(gold, tmp_path)

    for table in (dataset.maps, dataset.second_half_rounds, dataset.rosters):
        assert 431 not in table.column("match_id").to_pylist()


# ------------------------------------------------------------------ snapshot and output


def test_the_snapshot_is_read_before_the_tables_and_named_in_the_result(tmp_path: Path) -> None:
    order: list[str] = []
    gold = _regulation_gold()

    def snapshot() -> dict[str, str]:
        order.append("snapshot")
        return dict(SNAPSHOT)

    def open_gold() -> duckdb.DuckDBPyConnection:
        order.append("open")
        return gold.connection()

    dataset = hd.build_halftime_dataset(_config(tmp_path), hd.GoldSources(open_gold, snapshot))

    assert order == ["snapshot", "open"]
    assert dataset.snapshot_id == "fact_map_outcome=11;fact_player_round=13;fact_team_round=12;lake_bucket=bucket"
    assert dataset.config_hash == _config(tmp_path).config_hash


def test_write_dataset_replaces_a_directory_named_by_the_hash_and_tags_every_file(tmp_path: Path) -> None:
    config = _config(tmp_path)
    dataset = _build(_regulation_gold(), tmp_path)

    directory = hd.write_dataset(config, dataset)
    again = hd.write_dataset(config, dataset)

    assert directory == again == tmp_path / "datasets" / config.config_hash
    assert sorted(p.name for p in directory.iterdir()) == sorted(
        [hd.MANIFEST_FILE, hd.MAPS_FILE, hd.ROSTERS_FILE, hd.SECOND_HALF_ROUNDS_FILE])
    assert sorted(p.name for p in tmp_path.joinpath("datasets").iterdir()) == [config.config_hash]
    written = pq.read_table(directory / hd.MAPS_FILE)
    assert written.equals(dataset.maps)
    assert written.schema.metadata[b"data_snapshot"] == dataset.snapshot_id.encode()
    assert written.schema.metadata[b"config_hash"] == config.config_hash.encode()


def test_the_fingerprint_changes_with_the_data(tmp_path: Path) -> None:
    base = _regulation_gold()
    other = _regulation_gold()
    other.player_rounds = [r for r in other.player_rounds if r[3] != 1001]

    assert hd.dataset_fingerprint(_build(base, tmp_path)) == hd.dataset_fingerprint(_build(_regulation_gold(), tmp_path))
    assert hd.dataset_fingerprint(_build(base, tmp_path)) != hd.dataset_fingerprint(_build(other, tmp_path))
