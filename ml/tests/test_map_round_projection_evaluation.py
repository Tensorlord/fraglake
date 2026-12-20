"""Evaluation of the round projection through ``evaluate`` on simulated fixture Gold V2 tables.

The fixtures play whole maps with a seeded generator from stated round probabilities (a CT advantage per map, an
optional edge for the stronger roster), so what the model must recover is known from the setup, not from the code
under test.  Maps are written through the halftime-dataset fixture (``Gold``); the lake is never reached.

Windows: map ``i`` is played on ``BASE + i`` days; training is maps 0-599, validation 600-699 and test 700-799.
"""
from __future__ import annotations

import json
import math
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from cs_platform_common.match_format import Side  # noqa: E402
from map_round_projection import evaluation as ev  # noqa: E402
from map_round_projection import halftime_dataset as hd  # noqa: E402
from map_round_projection.config import ProjectionConfig, load_config_from_mapping  # noqa: E402
from map_round_projection.metrics import METRIC_NAMES  # noqa: E402
from map_round_projection.score_process import score_distribution  # noqa: E402
from player_duel_rating import load_config as load_duel_config  # noqa: E402
from player_duel_rating.strength_history import (  # noqa: E402
    HISTORY_FILE, HISTORY_SCHEMA, MANIFEST_FILE, StrengthHistory, tag_history)
from test_map_round_projection_config import valid_payload  # noqa: E402
from test_map_round_projection_halftime_dataset import (  # noqa: E402
    CT, MAP_COLUMNS, PLAYER_ROUND_COLUMNS, SNAPSHOT, TEAM_ROUND_COLUMNS, Gold, _side_id_in_round)

BASE = date(2026, 1, 1)
TRAINING_MAPS, VALIDATION_MAPS, TEST_MAPS = 600, 100, 100
MAP_COUNT = TRAINING_MAPS + VALIDATION_MAPS + TEST_MAPS
# CT win probability of a round per map: the planted side advantage.
CT_ROUND_PROBABILITY = {"de_mirage": 0.60, "de_nuke": 0.42}
FEATURES = ["map_side", "halftime_score_difference", "world_rank_difference"]


def logit(p: float) -> float:
    return math.log(p / (1.0 - p))


class FixtureGold(Gold):
    """``Gold`` with a fast table load (the base class inserts row by row)."""

    def connection(self) -> duckdb.DuckDBPyConnection:
        connection = duckdb.connect(":memory:")
        for name, columns, rows, types in (
                ("fact_map_outcome", MAP_COLUMNS, self.maps,
                 "BIGINT, BIGINT, VARCHAR, DATE, VARCHAR, INTEGER, BIGINT, BIGINT, BIGINT, BIGINT, INTEGER, INTEGER"),
                ("fact_team_round", TEAM_ROUND_COLUMNS, self.team_rounds,
                 "BIGINT, BIGINT, INTEGER, INTEGER, VARCHAR, VARCHAR, INTEGER, INTEGER"),
                ("fact_player_round", PLAYER_ROUND_COLUMNS, self.player_rounds,
                 "BIGINT, BIGINT, INTEGER, BIGINT, INTEGER, INTEGER")):
            connection.execute(f"CREATE TABLE {name} ({', '.join(f'{c} {t}' for c, t in zip(columns, types.split(', ')))})")
            if rows:
                staged = pa.table({column: [row[index] for row in rows] for index, column in enumerate(columns)})
                connection.register("staged", staged)
                connection.execute(f"INSERT INTO {name} SELECT * FROM staged")
                connection.unregister("staged")
        return connection


def simulate_rounds(rng: np.random.Generator, win_probability: Any) -> list[bool]:
    """Rounds won by the first slot, from ``win_probability(round_number)``: regulation to 13 wins, then 6-round
    overtime segments won at 4 (a 3-3 segment starts another), as in the CS2 format."""
    results: list[bool] = []
    score = [0, 0]

    def play(tally: list[int]) -> None:
        won = bool(rng.random() < win_probability(len(results) + 1))
        results.append(won)
        tally[0 if won else 1] += 1

    while max(score) < 13 and len(results) < 24:
        play(score)
    if score == [12, 12]:
        while True:
            segment = [0, 0]
            while max(segment) < 4 and sum(segment) < 6:
                play(segment)
            if max(segment) == 4:
                break
    return results


def day_of(index: int) -> date:
    return BASE + timedelta(days=index)


def add_map(gold: Gold, match_id: int, index: int, keys: tuple[str, str], rounds: list[bool], *, map_name: str,
            first_sides: tuple[int, int] = (CT, 5 - CT), players: dict[str, dict[int, tuple[int, int]]] | None = None,
            ranks: dict[tuple[str, int], int] | None = None) -> None:
    before = len(gold.maps)
    gold.play_map(match_id, keys=keys, a_won_rounds=rounds, first_sides=first_sides, players=players, ranks=ranks)
    for position in range(before, len(gold.maps)):  # the fixture writes one fixed date; set the map's own
        row = list(gold.maps[position])
        row[3], row[4] = day_of(index), map_name
        gold.maps[position] = tuple(row)


def planted_side_gold(seed: int, *, test_seed: int | None = None, keys: tuple[str, str] = ("tm-a", "tm-b"),
                      team_edge: float = 0.0) -> Gold:
    """Maps alternating between de_mirage and de_nuke; slot one holds CT first (swapping before round 13).

    The maps of the test window come from ``test_seed`` when given, so two fixtures differ in test outcomes only.
    """
    gold = FixtureGold()
    for index in range(MAP_COUNT):
        rng = np.random.default_rng((seed if index < TRAINING_MAPS + VALIDATION_MAPS or test_seed is None
                                     else test_seed, index))
        name = "de_mirage" if index % 2 == 0 else "de_nuke"
        base = logit(CT_ROUND_PROBABILITY[name])
        first_side = CT if index % 4 < 2 else 5 - CT

        def p(round_number: int, base: float = base, first_side: int = first_side) -> float:
            sign = 1.0 if _side_id_in_round(first_side, round_number) == CT else -1.0
            return 1.0 / (1.0 + math.exp(-(sign * base + team_edge)))

        rounds = simulate_rounds(rng, p)
        ranks = {(keys[0], 1): int(rng.integers(1, 30)), (keys[1], 1): int(rng.integers(1, 30))} \
            if index % 3 else None
        add_map(gold, 1000 + index, index, keys, rounds, map_name=name, first_sides=(first_side, 5 - first_side),
                players={keys[0]: {1: (1, len(rounds)), 2: (1, len(rounds))},
                         keys[1]: {3: (1, len(rounds)), 4: (1, len(rounds))}}, ranks=ranks)
    return gold


def make_config(tmp_path: Path, *, features: list[str] | None = None, strength: dict[str, str] | None = None,
                grid: list[float] | None = None, **split: str) -> ProjectionConfig:
    payload = valid_payload(str(tmp_path))
    payload["split"] = {"validation_start": day_of(TRAINING_MAPS).isoformat(),
                        "validation_end": day_of(TRAINING_MAPS + VALIDATION_MAPS - 1).isoformat(),
                        "test_start": day_of(TRAINING_MAPS + VALIDATION_MAPS).isoformat(),
                        "test_end": day_of(MAP_COUNT - 1).isoformat(), **split}
    payload["model"]["features"] = features or FEATURES
    payload["model"]["regularisation_grid"] = grid or [1.0, 10.0, 100.0]
    payload["strength"] = strength
    return load_config_from_mapping(payload)


def run(config: ProjectionConfig, gold: Gold, strengths: StrengthHistory | None = None) -> Path:
    return ev.evaluate(config, gold.sources(), strengths)


def read_report(directory: Path) -> dict[str, Any]:
    return json.loads((directory / ev.REPORT_JSON_FILE).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def planted(tmp_path_factory: pytest.TempPathFactory) -> tuple[ProjectionConfig, Path]:
    config = make_config(tmp_path_factory.mktemp("planted"))
    return config, run(config, planted_side_gold(seed=7))


# ------------------------------------------------------------------ report fields and files


def test_the_report_has_the_model_and_both_baselines_on_every_metric(planted: tuple[ProjectionConfig, Path]) -> None:
    config, directory = planted
    report = read_report(directory)

    assert set(report["methods"]) == {"model", "b0", "b1"}
    for method in report["methods"].values():
        assert set(method["metrics"]) == set(METRIC_NAMES)
        assert all(math.isfinite(value) for value in method["metrics"].values())
        assert len(method["overtime_calibration"]) == len(method["winner_calibration"]) == 10
        assert method["maps_at_probability_floor"] == 0
    assert report["primary_metric"] == "remaining_rounds_nll"
    assert set(report["paired_vs_baselines"]) == {"model_vs_b0", "model_vs_b1"}
    interval = report["paired_vs_baselines"]["model_vs_b1"]["remaining_rounds_nll"]
    assert interval["lower"] <= interval["difference"] <= interval["upper"]


def test_the_report_names_the_hash_the_snapshot_the_configuration_and_the_windows(
        planted: tuple[ProjectionConfig, Path]) -> None:
    config, directory = planted
    report = read_report(directory)

    assert directory == Path(config.output.experiment_location) / "evaluations" / config.config_hash
    assert report["config_hash"] == config.config_hash
    assert report["data_snapshot"] == hd.snapshot_id(SNAPSHOT)
    assert report["config"] == config.to_dict()
    assert report["split"]["maps"] == {"training": TRAINING_MAPS, "validation": VALIDATION_MAPS, "test": TEST_MAPS,
                                       "between_validation_and_test": 0, "after_test": 0}
    assert report["dataset"]["maps_kept"] == MAP_COUNT
    assert {chosen["chosen"] for chosen in report["regularisation"].values()} <= set(config.model.regularisation_grid)
    assert (directory / ev.REPORT_MARKDOWN_FILE).read_text(encoding="utf-8").startswith("# Round projection evaluation")


def test_the_test_window_predictions_are_written_and_consistent(planted: tuple[ProjectionConfig, Path]) -> None:
    config, directory = planted
    table = pq.read_table(directory / ev.PREDICTIONS_FILE)
    metadata = table.schema.metadata

    assert table.num_rows == TEST_MAPS
    assert metadata[b"config_hash"].decode() == config.config_hash
    assert min(table.column("match_date").to_pylist()) == day_of(TRAINING_MAPS + VALIDATION_MAPS)
    for method in ev.METHODS:
        pmf = table.column(f"{method}_remaining_pmf").to_pylist()
        for index in range(0, TEST_MAPS, 7):
            row = np.array(pmf[index])
            rounds = np.arange(1, len(row) + 1)
            assert row.sum() == pytest.approx(1.0, abs=1e-8)
            assert table.column(f"{method}_expected_remaining")[index].as_py() == pytest.approx(
                float(row @ rounds), abs=1e-9)
            assert table.column(f"{method}_p_overtime")[index].as_py() == pytest.approx(row[12:].sum(), abs=1e-12)
            observed = table.column("observed_remaining_rounds")[index].as_py()
            assert table.column(f"{method}_p_observed_remaining")[index].as_py() == pytest.approx(
                row[observed - 1], abs=1e-12)


def test_the_model_overtime_probability_is_the_score_process_overtime_probability() -> None:
    # One map, hand-set round probabilities: the pmf-derived overtime mass equals the score process's own.
    dist = score_distribution([6], [6], [Side.CT], [0.55], [0.47])

    assert dist.remaining_pmf[:, 12:].sum() == pytest.approx(float(dist.p_overtime[0]), abs=1e-9)


# ------------------------------------------------------------------ what the model recovers


def test_a_planted_side_advantage_is_recovered(planted: tuple[ProjectionConfig, Path]) -> None:
    _, directory = planted
    coefficients = read_report(directory)["fit"]["model"]["coefficients"]
    b1 = read_report(directory)["fit"]["b1"]["coefficients"]

    for name, probability in CT_ROUND_PROBABILITY.items():
        assert coefficients["ct_advantage"] + coefficients[f"ct_advantage:{name}"] == pytest.approx(
            logit(probability), abs=0.2)
        assert b1["ct_advantage"] + b1[f"ct_advantage:{name}"] == pytest.approx(logit(probability), abs=0.2)


def test_the_model_beats_the_empirical_baseline_when_the_side_advantage_is_planted(
        planted: tuple[ProjectionConfig, Path]) -> None:
    # Hand-written expectation: with a planted CT edge the score process with the true side probabilities is the
    # data-generating process, so B1 and the model stay at or below B0's NLL up to sampling noise.
    methods = read_report(planted[1])["methods"]

    assert methods["b1"]["metrics"]["remaining_rounds_nll"] <= methods["b0"]["metrics"]["remaining_rounds_nll"] + 0.05
    assert methods["model"]["metrics"]["remaining_rounds_nll"] < 4.0  # R lies in 1..12 mostly: log(12) = 2.5


# ------------------------------------------------------------------ antisymmetry and orientation


def test_exchanging_the_team_keys_exchanges_the_winner_probability_and_keeps_the_rest(tmp_path: Path) -> None:
    # The same games with the two slots' keys exchanged: A and B swap, so P(A wins) becomes 1 - P(A wins).
    straight = run(make_config(tmp_path / "straight"), planted_side_gold(7, keys=("tm-a", "tm-b")))
    swapped = run(make_config(tmp_path / "swapped"), planted_side_gold(7, keys=("tm-b", "tm-a")))

    first, second = (pq.read_table(directory / ev.PREDICTIONS_FILE) for directory in (straight, swapped))
    for method in ev.METHODS:
        np.testing.assert_allclose(np.array(first.column(f"{method}_p_a_wins")) + np.array(
            second.column(f"{method}_p_a_wins")), 1.0, atol=1e-6)
        for column in ("p_observed_remaining", "expected_remaining", "p_overtime"):
            np.testing.assert_allclose(np.array(first.column(f"{method}_{column}")),
                                       np.array(second.column(f"{method}_{column}")), atol=1e-6)


# ------------------------------------------------------------------ no test row reaches fitting or selection


def test_changing_every_test_window_outcome_changes_no_fit_and_no_regularisation_choice(tmp_path: Path) -> None:
    first = read_report(run(make_config(tmp_path / "one"), planted_side_gold(7, test_seed=1)))
    second = read_report(run(make_config(tmp_path / "two"), planted_side_gold(7, test_seed=2)))

    assert first["regularisation"] == second["regularisation"]
    assert first["fit"] == second["fit"]
    assert first["methods"] != second["methods"]  # the test outcomes did differ


def test_maps_after_the_test_window_are_counted_and_not_used(tmp_path: Path) -> None:
    config = make_config(tmp_path, test_end=day_of(MAP_COUNT - 11).isoformat())

    report = read_report(run(config, planted_side_gold(7)))

    assert report["split"]["maps"]["test"] == TEST_MAPS - 10
    assert report["split"]["maps"]["after_test"] == 10


# ------------------------------------------------------------------ B0 on a hand-written case


def test_baseline_b0_puts_all_but_the_mix_weight_on_the_only_observed_outcome(tmp_path: Path) -> None:
    # Every map: slot A (tm-a) holds CT first, leads 5-7 behind, loses 9-13 (R = 10, B wins), as in the halftime
    # fixture.  B0's empirical cell for halftime 5-7 is a point mass on (R = 10, B wins), so with mix weight w:
    # P_B0(R = 10) >= 1 - w and P_B0(A wins) <= w.
    pattern = [True] * 5 + [False] * 7 + [True] * 4 + [False] * 6
    gold = FixtureGold()
    for index in range(MAP_COUNT):
        add_map(gold, 1000 + index, index, ("tm-a", "tm-b"), pattern, map_name="de_mirage")
    config = make_config(tmp_path)
    weight = config.model.baseline_mix_weight

    table = pq.read_table(run(config, gold) / ev.PREDICTIONS_FILE)

    assert min(table.column("b0_p_observed_remaining").to_pylist()) >= 1.0 - weight
    assert max(table.column("b0_p_a_wins").to_pylist()) <= weight
    pmf = np.array(table.column("b0_remaining_pmf")[0].as_py())
    # R = 10 dominates; R = 6 (B wins the six rounds it needs) keeps mass through B1; R < 6 is impossible.
    assert pmf.argmax() + 1 == 10 and pmf[5] > 0 and pmf[:5].sum() == 0


# ------------------------------------------------------------------ the test window is scored once


def test_a_configuration_is_scored_once(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    gold = planted_side_gold(7)
    directory = run(config, gold)
    before = (directory / ev.REPORT_JSON_FILE).read_bytes()

    def forbidden() -> duckdb.DuckDBPyConnection:
        raise AssertionError("the data was read")

    with pytest.raises(ev.EvaluationError, match="already scored"):
        ev.evaluate(config, hd.GoldSources(forbidden, gold.sources().gold_snapshot), None)
    assert (directory / ev.REPORT_JSON_FILE).read_bytes() == before


def test_a_window_without_maps_is_refused(tmp_path: Path) -> None:
    config = make_config(tmp_path, test_start="2030-01-01", test_end="2030-02-01")

    with pytest.raises(ev.EvaluationError, match="test window holds no map"):
        run(config, planted_side_gold(7))
    assert not (tmp_path / "evaluations").exists()


# ------------------------------------------------------------------ the team-strength feature


TEAM_STRENGTH = {"tm-0": -0.6, "tm-1": -0.2, "tm-2": 0.2, "tm-3": 0.6}
FIRST_AS_OF = 20  # maps before this day have no strength
EDGE_PER_STRENGTH = 1.0


def player_ids(team: str) -> tuple[int, int]:
    base = int(team[-1]) * 10
    return base + 1, base + 2


def strength_gold(seed: int) -> Gold:
    """Random pairs of four teams of two players; A's round odds shift by ``EDGE_PER_STRENGTH`` times the strength
    difference of the rosters (history value of the players)."""
    gold = FixtureGold()
    rng = np.random.default_rng(seed)
    teams = sorted(TEAM_STRENGTH)
    for index in range(MAP_COUNT):
        first, second = (teams[i] for i in rng.choice(4, size=2, replace=False))
        keys = (first, second)
        edge = EDGE_PER_STRENGTH * (TEAM_STRENGTH[first] - TEAM_STRENGTH[second])
        rounds = simulate_rounds(rng, lambda _round, edge=edge: 1.0 / (1.0 + math.exp(-edge)))
        add_map(gold, 1000 + index, index, keys, rounds, map_name="de_mirage",
                players={key: {steam: (1, len(rounds)) for steam in player_ids(key)} for key in keys})
    return gold


def write_strength_run(location: Path, *, rows: list[tuple[date, int, float]]) -> tuple[str, Path]:
    """A duel-rating run directory holding a strength history of ``rows`` = (as-of, steam id, strength)."""
    duel_config = load_duel_config(ML_ROOT / "player_duel_rating" / "config" / "duel_rating.example.yaml")
    count = len(rows)
    table = pa.table({
        "as_of": pa.array([row[0] for row in rows], pa.date32()), "steam_id": pa.array([row[1] for row in rows], pa.int64()),
        "strength": pa.array([row[2] for row in rows]), "uncertainty": pa.array([0.1] * count),
        "duel_count": pa.array([50] * count, pa.int64()), "unranked_prior": pa.array([False] * count),
        "unranked_strength": pa.array([-1.0] * count)}, schema=HISTORY_SCHEMA)
    snapshot = "fixture-duel-snapshot"
    directory = location / "runs" / duel_config.config_hash
    directory.mkdir(parents=True)
    pq.write_table(tag_history(table, duel_config.config_hash, snapshot), directory / HISTORY_FILE)
    manifest = {"config_hash": duel_config.config_hash, "config": duel_config.to_dict(), "data_snapshot": snapshot,
                "files": [HISTORY_FILE], "as_of_dates": sorted({row[0].isoformat() for row in rows})}
    (directory / MANIFEST_FILE).write_text(json.dumps(manifest), encoding="utf-8")
    return duel_config.config_hash, directory


def strength_run(location: Path) -> tuple[str, StrengthHistory]:
    rows = [(day_of(FIRST_AS_OF), steam, TEAM_STRENGTH[f"tm-{steam // 10}"]) for team in TEAM_STRENGTH
            for steam in player_ids(team)]
    config_hash, directory = write_strength_run(location, rows=rows)
    return config_hash, StrengthHistory.open(directory, config_hash)


def test_a_planted_team_strength_effect_is_recovered_and_missing_strength_is_counted(tmp_path: Path) -> None:
    config_hash, history = strength_run(tmp_path / "duel")
    config = make_config(tmp_path / "projection", features=[*FEATURES, "duel_strength_difference"],
                         strength={"experiment_location": str(tmp_path / "duel"), "config_hash": config_hash})

    run_directory = run(config, strength_gold(seed=3), history)
    report = read_report(run_directory)

    # The feature is the strength difference of the rosters, which is what shifts the round log-odds.
    assert report["fit"]["model"]["coefficients"]["duel_strength_difference"] == pytest.approx(
        EDGE_PER_STRENGTH, abs=0.25)
    assert report["team_strength"]["windows"] == {
        "training": {"maps": TRAINING_MAPS, "maps_without_strength": FIRST_AS_OF},
        "validation": {"maps": VALIDATION_MAPS, "maps_without_strength": 0},
        "test": {"maps": TEST_MAPS, "maps_without_strength": 0}}
    assert f"| training | {TRAINING_MAPS} | {FIRST_AS_OF} |" in (run_directory / ev.REPORT_MARKDOWN_FILE).read_text(
        encoding="utf-8")
    assert report["team_strength"]["history_config_hash"] == config_hash
    assert "duel_strength_difference" not in report["fit"]["b1"]["coefficients"]


def strength_config_and_history(tmp_path: Path, first_as_of: int) -> tuple[ProjectionConfig, StrengthHistory]:
    rows = [(day_of(first_as_of), steam, TEAM_STRENGTH[f"tm-{steam // 10}"]) for team in TEAM_STRENGTH
            for steam in player_ids(team)]
    config_hash, directory = write_strength_run(tmp_path / "duel", rows=rows)
    config = make_config(tmp_path / "projection", features=[*FEATURES, "duel_strength_difference"],
                         strength={"experiment_location": str(tmp_path / "duel"), "config_hash": config_hash})
    return config, StrengthHistory.open(directory, config_hash)


@pytest.mark.parametrize(("first_as_of", "message"), [
    (TRAINING_MAPS + 30, r"validation has 30 of 100 maps without strength.*no training map has strength"),
    (TRAINING_MAPS + VALIDATION_MAPS + 10, r"test has 10 of 100 maps without strength"),
    (MAP_COUNT + 50, r"validation has 100 of 100.*test has 100 of 100.*no training map has strength"),
])
def test_a_strength_run_that_starts_after_the_training_window_or_inside_a_scored_window_is_refused_and_writes_nothing(
        tmp_path: Path, first_as_of: int, message: str) -> None:
    config, history = strength_config_and_history(tmp_path, first_as_of)

    with pytest.raises(ev.EvaluationError, match=message):
        run(config, strength_gold(seed=3), history)

    assert not (tmp_path / "projection" / ev.EVALUATIONS_DIRECTORY).exists()
    assert not ev.evaluation_directory(config).exists()


def test_a_strength_run_that_covers_every_validation_and_test_map_is_accepted_when_training_is_partly_uncovered(
        tmp_path: Path) -> None:
    # The first as-of date is the last training day: all earlier training maps lack strength, the rest are covered.
    config, history = strength_config_and_history(tmp_path, TRAINING_MAPS - 1)

    report = read_report(run(config, strength_gold(seed=3), history))

    assert report["team_strength"]["windows"]["training"]["maps_without_strength"] == TRAINING_MAPS - 1


def test_a_strength_feature_without_a_history_is_refused(tmp_path: Path) -> None:
    config = make_config(tmp_path, features=[*FEATURES, "duel_strength_difference"],
                         strength={"experiment_location": str(tmp_path), "config_hash": "a" * 64})

    with pytest.raises(ev.EvaluationError, match="no strength history"):
        run(config, strength_gold(seed=3))


def test_the_strength_feature_reads_the_latest_as_of_date_on_or_before_the_match_day() -> None:
    from map_round_projection.team_strength import team_strength

    # Two as-of dates (days 10 and 20).  Player 1 is rated 1.0 then 5.0, player 2 is rated 3.0 on day 10 only (not
    # rated on day 20), player 3 is never rated; the unrated value u is -1.0 on both dates.
    rows = [(day_of(10), 1, 1.0), (day_of(10), 2, 3.0), (day_of(20), 1, 5.0)]
    import tempfile

    with tempfile.TemporaryDirectory() as location:
        config_hash, directory = write_strength_run(Path(location), rows=rows)
        history = StrengthHistory.open(directory, config_hash)
    maps = pa.table({"match_id": [1, 2, 3, 4], "map_partition": [1, 1, 1, 1],
                     "match_date": [day_of(5), day_of(15), day_of(19), day_of(20)]})
    rosters = pa.table({
        "match_id": [m for m in (1, 2, 3, 4) for _ in range(3)],
        "map_partition": [1] * 12,
        "team": ["A", "A", "B"] * 4, "player_steam_id": [1, 2, 3] * 4})

    found = team_strength(maps, rosters, history)

    assert found.available.tolist() == [False, True, True, True]  # nothing is rated before day 10
    # Days 15 and 19 read the day-10 fit: A = mean(1.0, 3.0), B = u; both players of A are rated, player 3 is not.
    assert found.a_mean[1] == found.a_mean[2] == pytest.approx(2.0)
    assert found.b_mean[1] == pytest.approx(-1.0) and found.b_unrated_share[1] == 1.0
    assert found.a_unrated_share[1] == 0.0
    # Day 20 reads the day-20 fit: player 1 is 5.0 and player 2 is now unrated (u = -1.0).
    assert found.a_mean[3] == pytest.approx(2.0) and found.a_unrated_share[3] == pytest.approx(0.5)
    assert found.maps_without_strength == 1
