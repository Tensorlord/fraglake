"""``evaluate`` and the ``evaluate`` command, end to end on a synthetic lake drawn from a known model.

The world: four teams of five players with planted strengths, 450 maps over 150 days, 25 rounds a map.
Each round is one duel between a random player of each team; the winner is drawn from the true model
``sigmoid(s_A - s_B + side_effect)`` where the side effect is the planted CT advantage of the map.  The
winner of the duel wins the round, so the stronger team tends to win the map.  Expectations come from
this plant (true log-loss, true side effects, planted team order), not from the code under test.

Timeline (day 0 = START): walk-forward dates at day 60 and 90 with a 30-day horizon, the lockbox is
days 120 to 149 (one lockbox date, day 120).
"""
from __future__ import annotations

import dataclasses
import json
import math
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import evaluation as evaluation_module  # noqa: E402
from player_duel_rating.comparison_baselines import HLTV_SCHEMA, LEGACY_SCHEMA, ComparisonSources  # noqa: E402
from player_duel_rating.__main__ import EXIT_INVALID_CONFIGURATION, EXIT_OK, EXIT_RUN_FAILED, main  # noqa: E402
from player_duel_rating.config import DuelRatingConfig, load_config_from_mapping  # noqa: E402
from player_duel_rating.evaluation import EvaluationError, EvaluationReport, evaluate  # noqa: E402
from test_player_duel_rating_extraction import Silver, _config, _rankings, _with_output  # noqa: E402

START = date(2026, 1, 5)
DAYS = 150
MAPS_PER_DAY = 3
ROUNDS = 25  # odd: a map never ends level
TEAM_IDS = (1000, 2000, 3000, 4000)
TEAM_MEAN = (0.9, 0.3, -0.3, -0.9)
PLAYER_SPREAD = 0.3
SIDE_EFFECT = {"de_mirage": 0.4, "de_inferno": -0.3}  # logit advantage of a CT killer
FIRST_AS_OF = START + timedelta(days=60)
LOCKBOX_START = START + timedelta(days=120)
LOCKBOX_END = START + timedelta(days=149)
DAY_ONE = (START - date(1970, 1, 1)).days
RANKINGS = _rankings([(i + 1, START - timedelta(days=10), TEAM_IDS[i], i + 1) for i in range(4)])
CHANCE = math.log(2.0)


def player_id(team: int, slot: int) -> int:
    return 100 * (team + 1) + slot + 1


@dataclass
class World:
    silver: Silver
    day: np.ndarray  # day of every duel, in generation order
    true_logit: np.ndarray  # killer-side logit of the planted model
    map_day: np.ndarray  # day of every map
    map_true_gap: np.ndarray  # planted mean strength of the team with the smaller HLTV id minus the other's
    map_low_id_won: np.ndarray  # whether that team won the map
    strength: np.ndarray  # planted strength of every player, indexed [team, slot]
    map_teams: list[tuple[int, int]]  # team indexes (first, second) of every map


def build_world(seed: int = 7, flip_from: date | None = None, drop: tuple[int, int] | None = None,
                newcomer_from: date | None = None, no_signal: bool = False) -> World:
    """The synthetic lake.

    ``flip_from``: every duel on or after that date is won by the other player (a planted signal that
    contradicts the true model).  ``drop``: (slot, map index) - the first team's player in that slot skips the map.
    ``newcomer_from``: from that date player 105 is replaced by a debutant (steam id 905) of equal strength.
    ``no_signal``: every duel is a fair coin (no player and no side effect), so nothing can be learned.
    """
    rng = np.random.default_rng(seed)
    maps = DAYS * MAPS_PER_DAY
    strength = np.array(TEAM_MEAN)[:, None] + PLAYER_SPREAD * rng.standard_normal((4, 5))
    pair = np.array([rng.permutation(4)[:2] for _ in range(maps)])
    pick = rng.integers(0, 5, size=(maps, 2, ROUNDS))
    pick[:, 0, :5] = np.arange(5)  # every player fights in every map, so every map has ten players
    pick[:, 1, :5] = [rng.permutation(5) for _ in range(maps)]
    draw = rng.random((maps, ROUNDS))
    silver = Silver()
    silver.maps, silver.rounds, silver.states = [], [], []
    days: list[int] = []
    logits: list[float] = []
    map_days: list[int] = []
    gaps: list[float] = []
    map_teams: list[tuple[int, int]] = []
    low_won: list[bool] = []
    for m in range(maps):
        day = START + timedelta(days=m // MAPS_PER_DAY)
        map_name = "de_mirage" if (m // 2) % 2 == 0 else "de_inferno"
        first_is_ct = m % 2 == 0
        teams = (int(pair[m, 0]), int(pair[m, 1]))
        map_teams.append(teams)
        match_id = 100 + m
        silver.add_map(match_id, 1, map_name, match_date=day, teams=(TEAM_IDS[teams[0]], TEAM_IDS[teams[1]]))
        ct_team = TEAM_IDS[teams[0]] if first_is_ct else TEAM_IDS[teams[1]]
        t_team = TEAM_IDS[teams[1]] if first_is_ct else TEAM_IDS[teams[0]]
        flipped = flip_from is not None and day >= flip_from
        low = 0 if TEAM_IDS[teams[0]] < TEAM_IDS[teams[1]] else 1
        gaps.append(float(strength[teams[low]].mean() - strength[teams[1 - low]].mean()))
        map_days.append((day - date(1970, 1, 1)).days)
        rounds_won = [0, 0]
        for r in range(ROUNDS):
            slots = (int(pick[m, 0, r]), int(pick[m, 1, r]))
            if drop is not None and drop[1] == m and drop[0] == slots[0]:
                continue
            ids = [player_id(teams[i], slots[i]) for i in range(2)]
            if newcomer_from is not None and day >= newcomer_from:
                ids = [905 if p == player_id(0, 4) else p for p in ids]
            side_sign = (1.0 if first_is_ct else -1.0)  # first player's side: +1 CT, -1 T
            s = [strength[teams[i], slots[i]] for i in range(2)]
            p_first = 0.5 if no_signal else 1.0 / (1.0 + math.exp(-(s[0] - s[1] + SIDE_EFFECT[map_name] * side_sign)))
            first_wins = (draw[m, r] < p_first) != flipped
            killer_index = 0 if first_wins else 1
            killer_is_ct = (first_is_ct if killer_index == 0 else not first_is_ct)
            rounds_won[killer_index] += 1
            killer, victim = ids[killer_index], ids[1 - killer_index]
            start = 1000 * (r + 1)
            silver.add_round(match_id, 1, r + 1, start=start, end=start + 500, match_date=day,
                             winner="CT" if killer_is_ct else "T", team_states={"T": t_team, "CT": ct_team})
            silver.kills.append({
                "match_date": day, "match_id": match_id, "map_partition": 1, "round_num": r + 1,
                "tick": start + 100, "event_id": f"e{len(silver.kills):06d}", "round_start_tick": start,
                "killer_steam_id": killer, "victim_steam_id": victim, "killer_name": f"name{killer}",
                "victim_name": f"name{victim}", "killer_hltv_id": killer + 5000, "victim_hltv_id": victim + 5000,
                "killer_team": "CT" if killer_is_ct else "T", "victim_team": "T" if killer_is_ct else "CT",
                "weapon": "Glock-18", "is_suicide": False, "is_team_kill": False,
                "is_bomb_planted": False, "killer_armor": 100, "victim_armor": 100,
                "killer_inventory_snapshot_name": {"Glock-18": 1}, "victim_inventory_snapshot_name": {"Glock-18": 1}})
            days.append((day - date(1970, 1, 1)).days)
            ks, vs = s[killer_index], s[1 - killer_index]
            logits.append(0.0 if no_signal else ks - vs + SIDE_EFFECT[map_name] * (1.0 if killer_is_ct else -1.0))
        low_won.append(rounds_won[low] > rounds_won[1 - low])
    return World(silver, np.array(days), np.array(logits), np.array(map_days), np.array(gaps), np.array(low_won),
                 strength, map_teams)


def sources(silver: Silver, version: str = "1") -> de.DuelSources:
    return de.DuelSources(silver.connection, lambda: {t: version for t in de.SILVER_TABLES}, lambda: RANKINGS)


LEGACY_FIRST_DAY = 30
LEGACY_STEP = 7


def comparison_sources(world: World, *, legacy_from_day: int = 0, hltv_from_day: int = 0) -> ComparisonSources:
    """The outside inputs of a world: player_strength_v1 ratings and HLTV 3.0 ratings that follow the planted strengths.

    Weekly legacy snapshots from day 30 (rating 50 + 20 * planted strength, conservative 5 below); one HLTV 3.0 row per
    player and map (rating 1 + 0.3 * planted strength).  ``*_from_day`` drops rows dated before that day, so tests can
    build sources that agree on a suffix and differ earlier.
    """
    legacy_rows = []
    for team in range(4):
        for slot in range(5):
            for day in range(LEGACY_FIRST_DAY, DAYS, LEGACY_STEP):
                if day < legacy_from_day:
                    continue
                moment = START + timedelta(days=day)
                legacy_rows.append((player_id(team, slot), f"name{player_id(team, slot)}", moment,
                                    datetime(moment.year, moment.month, moment.day, 12),
                                    50.0 + 20.0 * world.strength[team, slot], 45.0 + 20.0 * world.strength[team, slot],
                                    False))
    hltv_rows = []
    for m, teams in enumerate(world.map_teams):
        map_date = START + timedelta(days=m // MAPS_PER_DAY)
        if (map_date - START).days < hltv_from_day:
            continue
        for team in teams:
            for slot in range(5):
                hltv_rows.append((100 + m, 1, player_id(team, slot) + 5000, TEAM_IDS[team], map_date,
                                  1.0 + 0.3 * world.strength[team, slot]))
    return ComparisonSources(lambda: _table(legacy_rows, LEGACY_SCHEMA), lambda: _table(hltv_rows, HLTV_SCHEMA))


def _table(rows: list[tuple[Any, ...]], schema: pa.Schema) -> pa.Table:
    columns = list(zip(*rows)) if rows else [()] * len(schema)
    return pa.table({f.name: pa.array(c, f.type) for f, c in zip(schema, columns)})


def make_config(output: Path, **overrides: Any) -> DuelRatingConfig:
    base: dict[str, Any] = {
        "ranking.first_as_of": FIRST_AS_OF.isoformat(), "ranking.last_as_of": FIRST_AS_OF.isoformat(),
        "evaluation.step_days": 30, "evaluation.horizon_days": 30,
        "evaluation.lockbox_start": LOCKBOX_START.isoformat(), "evaluation.lockbox_end": LOCKBOX_END.isoformat()}
    return _with_output(_config(**{**base, **overrides}), output)


def run_evaluation(world: World, output: Path, overrides: dict[str, Any] | None = None, *,
                   lockbox: bool = False, comparison: ComparisonSources | None = None) -> EvaluationReport:
    return evaluate(make_config(output, **(overrides or {})), sources(world.silver),
                    comparison or comparison_sources(world), lockbox=lockbox)


@pytest.fixture(scope="module")
def world() -> World:
    return build_world()


@pytest.fixture(scope="module")
def baseline(world: World, tmp_path_factory: pytest.TempPathFactory) -> EvaluationReport:
    return run_evaluation(world, tmp_path_factory.mktemp("baseline"))


@pytest.fixture(scope="module")
def baseline_lockbox(world: World, tmp_path_factory: pytest.TempPathFactory) -> EvaluationReport:
    return run_evaluation(world, tmp_path_factory.mktemp("baseline_lockbox"), lockbox=True)


def walk_forward(report: EvaluationReport) -> dict[str, Any]:
    return report.document["walk_forward"]


def fits(report: EvaluationReport, section: str = "walk_forward") -> list[dict[str, Any]]:
    source = report.document[section] if section == "walk_forward" else report.document["lockbox"]["results"]
    return [row["fit"] for row in source["per_date"]]


# ------------------------------------------------------------------ the rating on data from the true model


def test_calibration_error_is_near_zero_and_the_rating_beats_the_context_only_baseline(
        baseline: EvaluationReport) -> None:
    duel = walk_forward(baseline)["duel"]

    assert duel["model"]["calibration_error"] < 0.02
    assert duel["model"]["log_loss"] < duel["context_only"]["log_loss"] - 0.05
    assert duel["beats_context_only"] is True
    assert duel["context_only"]["log_loss"] < CHANCE  # the side effects are worth something
    bins = [b for b in duel["model"]["calibration_bins"] if b["count"] >= 500]
    assert len(bins) >= 4
    assert all(abs(b["predicted"] - b["observed"]) < 0.04 for b in bins)


def test_the_rating_is_close_to_the_planted_model_on_the_horizons(world: World, baseline: EvaluationReport) -> None:
    horizon = np.zeros(len(world.day), dtype=bool)
    for offset in (60, 90):
        low = DAY_ONE + offset
        horizon |= (world.day >= low) & (world.day < low + 30)
    true_loss = float(np.logaddexp(0.0, -world.true_logit[horizon]).mean())

    model_loss = walk_forward(baseline)["duel"]["model"]["log_loss"]

    assert walk_forward(baseline)["duel"]["model"]["duels"] == int(horizon.sum())
    assert true_loss - 0.005 < model_loss < true_loss + 0.03


def test_map_outcome_is_predicted_from_the_mean_strength_of_five_players(world: World, baseline: EvaluationReport) -> None:
    maps = walk_forward(baseline)["map"]
    chosen = np.zeros(len(world.map_day), dtype=bool)
    for offset in (60, 90):
        chosen |= (world.map_day >= DAY_ONE + offset) & (world.map_day < DAY_ONE + offset + 30)
    gap, won = world.map_true_gap[chosen], world.map_low_id_won[chosen]
    greater = (gap[won][:, None] > gap[~won][None, :]).sum() + 0.5 * (gap[won][:, None] == gap[~won][None, :]).sum()
    oracle_auc = float(greater / (won.sum() * (~won).sum()))  # ranking the maps by the planted strengths

    assert maps["maps_scored"] == maps["maps_in_horizons"] == 180  # 60 days, 3 maps a day, all scorable
    assert 0.7 < oracle_auc and maps["model"]["auc"] > oracle_auc - 0.05
    assert maps["model"]["log_loss"] < CHANCE - 0.1
    assert maps["context_only"]["auc"] == pytest.approx(0.5)  # equal teams: every score ties
    assert maps["context_only"]["log_loss"] == pytest.approx(CHANCE)


def test_fitted_context_weights_are_reported_with_the_planted_signs(baseline: EvaluationReport) -> None:
    weights = walk_forward(baseline)["context_weights"]
    by_name = dict(zip(weights["names"], zip(weights["mean"], weights["sign"])))

    assert by_name["side_map:de_mirage"][1] == "+" and by_name["side_map:de_mirage"][0] == pytest.approx(0.4, abs=0.1)
    assert by_name["side_map:de_inferno"][1] == "-" and by_name["side_map:de_inferno"][0] == pytest.approx(-0.3, abs=0.1)
    assert weights["dates"] == 2
    for name in ("equipment_difference", "alive_difference", "blindness_difference"):  # constant columns: ridge keeps them at 0
        assert by_name[name][0] == pytest.approx(0.0, abs=1e-6)
    context_only = baseline.document["walk_forward"]["per_date"][0]["fit"]["context_only_weights"]
    # Without strengths the side effect is diluted by the unexplained skill gaps, but keeps its sign.
    assert 0.0 < context_only["side_map:de_mirage"] < by_name["side_map:de_mirage"][0]
    assert context_only["side_map:de_inferno"] < 0.0


def test_dates_follow_the_step_and_every_horizon_ends_before_the_lockbox(world: World, tmp_path: Path) -> None:
    report = run_evaluation(world, tmp_path, {"evaluation.step_days": 15})

    assert walk_forward(report)["as_of_dates"] == [
        (START + timedelta(days=d)).isoformat() for d in (60, 75, 90)]
    ends = [row["horizon_end"] for row in walk_forward(report)["per_date"]]
    assert all(end <= LOCKBOX_START.isoformat() for end in ends[:2]) and ends[2] == (START + timedelta(days=120)).isoformat()


# The optimizer stops inside its first 20-iteration block on this world.  Its exact iteration count (14 to 17
# measured with 1 to 8 BLAS threads, CPU and GPU) depends on float summation order, so the count is bounded by
# that block, not compared with the count of a fit of a different date.
FIRST_BLOCK_ITERATIONS = 20


def test_the_as_of_loop_is_warm_started_and_converges(
        world: World, baseline: EvaluationReport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = fits(baseline)
    assert [row["warm_started"] for row in rows] == [False, True]
    assert all(row["converged"] and row["iterations"] <= FIRST_BLOCK_ITERATIONS for row in rows)
    assert rows[1]["duels_used"] > rows[0]["duels_used"]

    calls: list[tuple[int, Any, Any]] = []
    real_fit = evaluation_module.fit

    def recording_fit(duels: Any, config: Any, as_of: int, warm_start: Any = None) -> Any:
        result = real_fit(duels, config, as_of, warm_start=warm_start)
        calls.append((as_of, warm_start, result))
        return result

    monkeypatch.setattr(evaluation_module, "fit", recording_fit)
    run_evaluation(world, tmp_path)

    assert len(calls) == 2
    assert calls[0][1] is None
    assert calls[1][1] is calls[0][2]  # the second date starts from the first date's fit
    assert calls[0][0] < calls[1][0]


def test_players_without_history_are_scored_with_the_unranked_prior(tmp_path: Path) -> None:
    # Player 105 is replaced by a debutant from day 75: unseen at the first date, seen at the second.
    debut = build_world(newcomer_from=START + timedelta(days=75))

    report = run_evaluation(debut, tmp_path)

    section = walk_forward(report)
    assert section["duel"]["duels_with_unseen_player"] > 0
    assert section["map"]["maps_with_unseen_player"] > 0
    assert section["map"]["maps_scored"] == 180
    assert section["duel"]["model"]["log_loss"] < section["duel"]["context_only"]["log_loss"]


def test_a_map_without_five_players_on_a_team_is_not_scored(tmp_path: Path) -> None:
    # Map 200 lies on day 66, inside the first horizon; one team fields only four players there.
    report = run_evaluation(build_world(drop=(2, 200)), tmp_path)

    maps = walk_forward(report)["map"]
    assert (maps["maps_in_horizons"], maps["maps_scored"]) == (180, 179)


# ------------------------------------------------------------------ leakage


@pytest.mark.parametrize("flip_day, later_fit_changes", [(90, False), (60, True)])
def test_a_signal_planted_after_an_as_of_date_does_not_change_its_fit(
        world: World, baseline: EvaluationReport, tmp_path: Path, flip_day: int, later_fit_changes: bool) -> None:
    flipped = build_world(flip_from=START + timedelta(days=flip_day))

    report = run_evaluation(flipped, tmp_path)

    before, after = fits(baseline), fits(report)
    keys = ("iterations", "converged", "duels_used", "players_rated", "prior_a", "prior_b", "prior_u",
            "context_weights", "context_only_weights")
    assert {k: after[0][k] for k in keys} == {k: before[0][k] for k in keys}  # day 60 never sees day >= 60
    second_same = {k: after[1][k] for k in keys} == {k: before[1][k] for k in keys}
    assert second_same is not later_fit_changes  # day 90 sees [60, 90) only when that part is flipped
    # The planted signal is real: it ruins the horizons it falls in.
    assert walk_forward(report)["duel"]["model"]["log_loss"] > walk_forward(baseline)["duel"]["model"]["log_loss"] + 0.1


def test_the_report_of_the_first_date_does_not_depend_on_later_data(
        baseline: EvaluationReport, tmp_path: Path) -> None:
    flipped = build_world(flip_from=START + timedelta(days=90))

    report = run_evaluation(flipped, tmp_path)

    assert walk_forward(report)["per_date"][0] == walk_forward(baseline)["per_date"][0]


# ------------------------------------------------------------------ lockbox


def test_the_lockbox_is_not_scored_unless_requested_and_its_data_has_no_effect(
        baseline: EvaluationReport, tmp_path: Path) -> None:
    ruined = build_world(flip_from=LOCKBOX_START)

    report = run_evaluation(ruined, tmp_path)

    assert walk_forward(report) == walk_forward(baseline)
    assert report.document["lockbox"] == baseline.document["lockbox"]
    assert report.document["lockbox"]["scored"] is False and report.document["lockbox"]["results"] is None
    assert report.lockbox_scored is False
    assert "not scored" in report.markdown
    directory = report.json_path.parent
    assert sorted(p.name for p in directory.iterdir()) == ["report.json", "report.md"]


def test_scoring_the_lockbox_is_explicit_recorded_and_leaves_the_walk_forward_untouched(
        baseline: EvaluationReport, baseline_lockbox: EvaluationReport) -> None:
    lockbox = baseline_lockbox.document["lockbox"]

    assert baseline_lockbox.lockbox_scored is True and lockbox["requested"] is True and lockbox["scored"] is True
    assert (lockbox["start"], lockbox["end"]) == (LOCKBOX_START.isoformat(), LOCKBOX_END.isoformat())
    assert lockbox["results"]["as_of_dates"] == [LOCKBOX_START.isoformat()]
    assert lockbox["results"]["duel"]["model"]["calibration_error"] < 0.02
    assert lockbox["results"]["duel"]["model"]["log_loss"] < lockbox["results"]["duel"]["context_only"]["log_loss"]
    assert walk_forward(baseline_lockbox) == walk_forward(baseline)
    assert "SCORED in this run" in baseline_lockbox.markdown
    assert baseline_lockbox.json_path.name == "report_lockbox.json"
    assert json.loads(baseline_lockbox.json_path.read_text(encoding="utf-8"))["lockbox"]["scored"] is True
    sections = [c["section"] for c in baseline_lockbox.document["acceptance"]["checks"]
                if c["threshold"] == "max_calibration_error"]
    assert sections == ["walk_forward", "lockbox"]


def test_a_lockbox_run_does_not_replace_the_walk_forward_report(world: World, tmp_path: Path) -> None:
    first = run_evaluation(world, tmp_path)
    before = first.json_path.read_text(encoding="utf-8")

    second = run_evaluation(world, tmp_path, lockbox=True)

    assert second.json_path != first.json_path
    assert first.json_path.read_text(encoding="utf-8") == before
    assert json.loads(before)["lockbox"]["scored"] is False


def test_the_lockbox_is_judged_on_its_own_data_with_the_walk_forward_map_scale(tmp_path: Path) -> None:
    ruined = build_world(flip_from=LOCKBOX_START)

    report = run_evaluation(ruined, tmp_path, lockbox=True)

    results = report.document["lockbox"]["results"]
    assert results["duel"]["model"]["calibration_error"] > 0.1
    assert results["map"]["score_scale"] == walk_forward(report)["map"]["score_scale"]
    assert results["map"]["model"]["auc"] < 0.3  # the planted reversal shows up
    assert results["duel"]["beats_context_only"] is False and results["duel"]["gain"]["upper"] < 0
    assert walk_forward(report)["duel"]["beats_context_only"] is True
    checks = {c["section"]: c["passed"] for c in report.document["acceptance"]["checks"]
              if c["threshold"] == "max_calibration_error"}
    assert checks == {"walk_forward": True, "lockbox": False}
    assert report.passed is False


@pytest.mark.parametrize("value", ["yes", 1, None])
def test_the_lockbox_flag_must_be_a_real_boolean(world: World, tmp_path: Path, value: Any) -> None:
    with pytest.raises(TypeError):
        evaluate(make_config(tmp_path), sources(world.silver), comparison_sources(world), lockbox=value)  # type: ignore[arg-type]
    assert not (tmp_path / "evaluations").exists()


def test_a_lockbox_shorter_than_the_horizon_cannot_be_scored(world: World, tmp_path: Path) -> None:
    with pytest.raises(EvaluationError, match="lockbox"):
        run_evaluation(world, tmp_path, {"evaluation.horizon_days": 31}, lockbox=True)


# ------------------------------------------------------------------ the gain with its noise

PLANTED_MAPS_PER_DATE = 30 * MAPS_PER_DAY


@pytest.fixture(scope="module")
def no_signal_report(tmp_path_factory: pytest.TempPathFactory) -> EvaluationReport:
    return run_evaluation(build_world(no_signal=True), tmp_path_factory.mktemp("no_signal"))


def test_clustered_standard_error_of_the_gain_matches_a_hand_computation() -> None:
    # Three maps with duel gains [0.2, 0.0], [0.1] and [-0.1, 0.3, 0.2]: mean 0.7 / 6, map sums 0.2, 0.1, 0.4 against
    # n_g * mean = 0.23333, 0.11667, 0.35, deviations -1/30, -1/60, 1/20, squares sum to 7/1800,
    # se = sqrt(3 / 2 * 7 / 1800) / 6.
    gain = np.array([0.2, 0.0, 0.1, -0.1, 0.3, 0.2])
    maps = np.array([7, 7, 3, 9, 9, 9])

    interval = evaluation_module._cluster_gain(gain, maps)

    expected_se = math.sqrt(1.5 * 7 / 1800) / 6
    assert interval["maps"] == 3 and interval["duels"] == 6
    assert interval["gain"] == pytest.approx(0.7 / 6)
    assert interval["standard_error"] == pytest.approx(expected_se)
    assert interval["standard_error"] == pytest.approx(0.0127294, abs=1e-7)
    assert interval["lower"] == pytest.approx(0.7 / 6 - 1.959964 * expected_se, abs=1e-6)
    assert interval["upper"] == pytest.approx(0.7 / 6 + 1.959964 * expected_se, abs=1e-6)
    assert interval["level"] == 0.95
    assert interval["standard_error"] != pytest.approx(gain.std(ddof=1) / math.sqrt(6), abs=1e-4)  # not per duel


def test_one_map_or_no_duel_gives_no_interval_and_no_win() -> None:
    one_map = evaluation_module._cluster_gain(np.array([0.1, 0.2]), np.array([4, 4]))
    nothing = evaluation_module._cluster_gain(np.zeros(0), np.zeros(0, dtype=np.int64))

    for interval in (one_map, nothing):
        assert interval["standard_error"] is None and interval["lower"] is None and interval["upper"] is None
        assert evaluation_module._beats(interval) is False
    assert one_map["gain"] == pytest.approx(0.15) and nothing["gain"] is None


def test_the_interval_rule_needs_the_lower_end_above_zero() -> None:
    clear = evaluation_module._cluster_gain(np.array([0.1, 0.1, 0.1, 0.3, 0.3, 0.3]), np.arange(6))
    noisy = evaluation_module._cluster_gain(np.array([0.3, -0.3, 0.3, -0.2, 0.3, 0.2]), np.arange(6))

    assert clear["lower"] > 0 and evaluation_module._beats(clear) is True
    assert noisy["gain"] > 0 and noisy["lower"] < 0 and evaluation_module._beats(noisy) is False


def test_a_planted_signal_gives_an_interval_above_zero_and_a_win(baseline: EvaluationReport) -> None:
    duel = walk_forward(baseline)["duel"]
    gain = duel["gain"]

    assert gain["lower"] > 0 and gain["lower"] < gain["gain"] < gain["upper"]
    assert gain["gain"] == pytest.approx(duel["context_only"]["log_loss"] - duel["model"]["log_loss"])
    assert gain["standard_error"] > 0 and gain["level"] == 0.95
    assert gain["duels"] == duel["model"]["duels"]
    assert duel["beats_context_only"] is True
    (check,) = [c for c in baseline.document["acceptance"]["checks"]
                if c["threshold"] == "rating beats context-only" and c["section"] == "walk_forward"]
    assert check["passed"] is True and check["value"] == gain["lower"] and check["limit"] == 0.0
    for row in walk_forward(baseline)["per_date"]:
        assert row["gain"]["lower"] > 0 and row["gain"]["duels"] == row["duels_scored"]


def test_the_gain_is_clustered_by_map_not_by_duel(baseline: EvaluationReport) -> None:
    duel = walk_forward(baseline)["duel"]

    assert duel["gain"]["maps"] == 2 * PLANTED_MAPS_PER_DATE  # one cluster per map, however many duels it holds
    assert duel["gain"]["duels"] > 20 * duel["gain"]["maps"]
    assert [row["gain"]["maps"] for row in walk_forward(baseline)["per_date"]] == [PLANTED_MAPS_PER_DATE] * 2


def test_the_map_of_every_duel_survives_an_extraction_in_another_order(
        world: World, baseline: EvaluationReport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real = evaluation_module.extract_duels

    def shuffled(config: DuelRatingConfig, source: de.DuelSources) -> Any:
        extraction = real(config, source)
        order = np.random.default_rng(3).permutation(extraction.duels.num_rows)
        return dataclasses.replace(extraction, duels=extraction.duels.take(order))

    monkeypatch.setattr(evaluation_module, "extract_duels", shuffled)

    report = run_evaluation(world, tmp_path)

    before, after = walk_forward(baseline)["duel"]["gain"], walk_forward(report)["duel"]["gain"]
    assert after["maps"] == before["maps"] and after["duels"] == before["duels"]
    assert after["gain"] == pytest.approx(before["gain"], abs=1e-6)
    assert after["standard_error"] == pytest.approx(before["standard_error"], abs=1e-6)


def test_without_a_player_signal_the_rating_does_not_beat_the_context_only_baseline(
        no_signal_report: EvaluationReport) -> None:
    duel = walk_forward(no_signal_report)["duel"]

    assert duel["gain"]["lower"] <= 0
    assert duel["beats_context_only"] is False
    (check,) = [c for c in no_signal_report.document["acceptance"]["checks"]
                if c["threshold"] == "rating beats context-only"]
    assert check["passed"] is False
    assert no_signal_report.passed is False
    assert "does not beat" in no_signal_report.markdown


def test_a_weak_prior_fits_noise_so_the_in_sample_gain_exceeds_the_out_of_sample_gain(
        no_signal_report: EvaluationReport) -> None:
    duel = walk_forward(no_signal_report)["duel"]

    assert duel["in_sample"]["gain"] > 0
    assert duel["in_sample"]["gain"] > duel["gain"]["upper"]
    assert duel["in_sample"]["gain"] == pytest.approx(
        duel["in_sample"]["context_only_log_loss"] - duel["in_sample"]["model_log_loss"])
    assert all(row["in_sample"]["gain"] > row["gain"]["gain"] for row in walk_forward(no_signal_report)["per_date"])


def test_the_in_sample_gain_is_measured_on_the_duels_each_fit_was_trained_on(
        world: World, baseline: EvaluationReport) -> None:
    rows = walk_forward(baseline)["per_date"]

    trained = [int((world.day < DAY_ONE + offset).sum()) for offset in (60, 90)]
    assert [row["in_sample"]["duels"] for row in rows] == trained == [row["fit"]["duels_used"] for row in rows]
    assert walk_forward(baseline)["duel"]["in_sample"]["duels"] == sum(trained)


def test_the_context_only_calibration_and_bins_are_reported(baseline: EvaluationReport) -> None:
    context_only = walk_forward(baseline)["duel"]["context_only"]

    assert 0 <= context_only["calibration_error"] < 1
    assert len(context_only["calibration_bins"]) == evaluation_module.CALIBRATION_BINS
    assert sum(b["count"] for b in context_only["calibration_bins"]) == 2 * context_only["duels"]
    assert "Context-only observed" in baseline.markdown


def test_the_strength_spread_is_reported_next_to_the_prior_sd(world: World, tmp_path: Path) -> None:
    report = run_evaluation(world, tmp_path, {"model.prior_strength": 4.0, "evaluation.strength_spread_min_duels": 50})

    spread = walk_forward(report)["strength_spread"]
    planted = float(np.std(world.strength, ddof=1))
    assert spread["prior_sd"] == pytest.approx(0.5)  # prior_strength is a Gaussian precision: sd = 4 ** -0.5
    assert spread["min_duels"] == 50
    assert [row["players"] for row in spread["per_date"]] == [20, 20]
    assert all(abs(row["sd"] - planted) < 0.12 for row in spread["per_date"])
    assert spread["mean_sd"] == pytest.approx(np.mean([row["sd"] for row in spread["per_date"]]))
    assert "Prior sd" in report.markdown


def test_the_strength_spread_counts_only_players_with_enough_duels(world: World, tmp_path: Path) -> None:
    report = run_evaluation(world, tmp_path, {"evaluation.strength_spread_min_duels": 10_000})

    spread = walk_forward(report)["strength_spread"]
    assert [row["players"] for row in spread["per_date"]] == [0, 0]
    assert [row["sd"] for row in spread["per_date"]] == [None, None]
    assert spread["mean_sd"] is None


def test_every_section_of_a_lockbox_report_carries_the_new_numbers(baseline_lockbox: EvaluationReport) -> None:
    sections = [walk_forward(baseline_lockbox), baseline_lockbox.document["lockbox"]["results"]]

    for section in sections:
        duel = section["duel"]
        assert {"gain", "in_sample", "beats_context_only"} <= set(duel)
        assert duel["gain"]["duels"] == duel["model"]["duels"]
        assert section["strength_spread"]["per_date"] and section["per_date"][0]["gain"]["maps"] > 0
    assert baseline_lockbox.document["lockbox"]["results"]["duel"]["gain"]["maps"] == PLANTED_MAPS_PER_DATE
    assert [c["section"] for c in baseline_lockbox.document["acceptance"]["checks"]
            if c["threshold"] == "rating beats context-only"] == ["walk_forward", "lockbox"]


# ------------------------------------------------------------------ report and acceptance


def test_the_report_is_tagged_with_the_configuration_hash_and_the_data_snapshot(
        world: World, baseline: EvaluationReport) -> None:
    config = load_config_from_mapping(baseline.document["config"])
    snapshot = de.extract_duels(config, sources(world.silver)).snapshot_id

    written = json.loads(baseline.json_path.read_text(encoding="utf-8"))

    assert written["config_hash"] == baseline.config_hash == baseline.document["config_hash"]
    assert baseline.config_hash == config.config_hash and baseline.json_path.parent.name == config.config_hash
    assert written["data_snapshot"] == baseline.data_snapshot == snapshot
    assert written["config"]["evaluation"]["max_calibration_error"] == 0.02
    markdown = baseline.markdown_path.read_text(encoding="utf-8")
    assert markdown == baseline.markdown
    assert config.config_hash in markdown and snapshot in markdown
    assert "## Walk-forward" in markdown and "Calibration bins" in markdown


def test_acceptance_thresholds_come_from_the_configuration_and_report_pass_or_fail(
        world: World, baseline: EvaluationReport, tmp_path: Path) -> None:
    strict = run_evaluation(world, tmp_path, {"evaluation.max_calibration_error": 1e-6})

    (passing,) = [c for c in baseline.document["acceptance"]["checks"] if c["threshold"] == "max_calibration_error"]
    (failing,) = [c for c in strict.document["acceptance"]["checks"] if c["threshold"] == "max_calibration_error"]
    assert (passing["threshold"], passing["limit"], passing["passed"]) == ("max_calibration_error", 0.02, True)
    assert (failing["limit"], failing["passed"]) == (1e-6, False)
    assert baseline.passed is True and strict.passed is False
    assert "FAIL" in strict.markdown and "PASS" in baseline.markdown
    assert baseline.document["acceptance"]["not_evaluated"] == []
    assert strict.config_hash != baseline.config_hash  # a different threshold is a different configuration


def test_a_null_top_20_threshold_reports_the_count_without_judging_it(world: World, tmp_path: Path) -> None:
    report = run_evaluation(world, tmp_path, {"evaluation.min_top20_from_top30_teams": None}, lockbox=True)

    acceptance = report.document["acceptance"]
    assert [c for c in acceptance["checks"] if c["threshold"] == "min_top20_from_top30_teams"] == []
    assert [(r["section"], r["name"], r["value"]) for r in acceptance["reported"]] == [
        ("walk_forward", "top20_from_top30_teams", 20), ("lockbox", "top20_from_top30_teams", 20)]
    assert report.passed is True and "Reported, not judged" in report.markdown


def test_a_numeric_top_20_threshold_still_gates_and_reports_nothing_aside(world: World, tmp_path: Path) -> None:
    report = run_evaluation(world, tmp_path, {"evaluation.min_top20_from_top30_teams": 20})

    (check,) = [c for c in report.document["acceptance"]["checks"] if c["threshold"] == "min_top20_from_top30_teams"]
    assert (check["limit"], check["value"], check["passed"]) == (20, 20, True)
    assert report.document["acceptance"]["reported"] == []


def test_evaluation_settings_reuse_the_cached_duel_table(world: World, tmp_path: Path) -> None:
    opened: list[int] = []

    def counting() -> Any:
        opened.append(1)
        return world.silver.connection()

    counted = de.DuelSources(counting, lambda: {t: "1" for t in de.SILVER_TABLES}, lambda: RANKINGS)
    first = evaluate(make_config(tmp_path), counted, comparison_sources(world))
    second = evaluate(make_config(tmp_path, **{"evaluation.max_calibration_error": 0.05}), counted,
                      comparison_sources(world))

    assert opened == [1]
    assert first.document["run"]["duel_table_from_cache"] is False
    assert second.document["run"]["duel_table_from_cache"] is True
    assert walk_forward(second) == walk_forward(first)


def test_no_walk_forward_date_before_the_lockbox_is_an_error(world: World, tmp_path: Path) -> None:
    late = (START + timedelta(days=100)).isoformat()

    with pytest.raises(EvaluationError, match="walk-forward"):
        run_evaluation(world, tmp_path, {"ranking.first_as_of": late, "ranking.last_as_of": late})


def test_a_first_date_before_any_duel_is_an_error(world: World, tmp_path: Path) -> None:
    early = START.isoformat()

    with pytest.raises(EvaluationError, match="No duels before"):
        run_evaluation(world, tmp_path, {"ranking.first_as_of": early, "ranking.last_as_of": early,
                                           "evaluation.horizon_days": 10})


# ------------------------------------------------------------------ command line


def write_yaml(config: DuelRatingConfig, path: Path) -> Path:
    import yaml
    path.write_text(yaml.safe_dump(config.to_dict()), encoding="utf-8")
    return path


def test_the_command_scores_the_lockbox_only_with_the_flag(
        world: World, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = write_yaml(make_config(tmp_path / "out"), tmp_path / "config.yaml")

    assert main(["evaluate", "--config", str(path)], lambda config: sources(world.silver),
                lambda config: comparison_sources(world)) == EXIT_OK
    plain = capsys.readouterr().out
    assert main(["evaluate", "--config", str(path), "--lockbox"], lambda config: sources(world.silver),
                lambda config: comparison_sources(world)) == EXIT_OK
    boxed = capsys.readouterr().out

    assert "lockbox_scored=false" in plain and "walk_forward.max_calibration_error=pass" in plain
    assert "lockbox_scored=true" in boxed and "lockbox.max_calibration_error=pass" in boxed
    assert "report_lockbox.json" in boxed and "report_lockbox.json" not in plain


def test_the_command_rejects_an_invalid_configuration_before_building_sources(tmp_path: Path) -> None:
    import yaml
    payload = make_config(tmp_path / "out").to_dict()
    payload["evaluation"]["lockbox_start"] = "2026-07-01"  # after lockbox_end

    path = tmp_path / "bad.yaml"
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")

    def fail(config: DuelRatingConfig) -> Any:
        raise AssertionError("sources must not be built for an invalid configuration")

    assert main(["evaluate", "--config", str(path)], fail, fail) == EXIT_INVALID_CONFIGURATION


def test_the_command_reports_an_impossible_evaluation_as_a_failed_run(
        world: World, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    late = (START + timedelta(days=100)).isoformat()
    path = write_yaml(make_config(tmp_path / "out", **{"ranking.first_as_of": late, "ranking.last_as_of": late}),
                      tmp_path / "late.yaml")

    assert main(["evaluate", "--config", str(path)], lambda config: sources(world.silver),
                lambda config: comparison_sources(world)) == EXIT_RUN_FAILED
    assert "walk-forward" in capsys.readouterr().err

