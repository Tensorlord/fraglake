"""``evaluate --grid``: the selection rule, the evaluation dates, the shipped grid, and the guarantee that no grid path reaches the lockbox.

The data is the synthetic lake of ``test_player_duel_rating_evaluation`` (planted strengths, lockbox on days 120 to
149).  Expected selections come from the rule of the specification (drop failing calibration or a map AUC below
``player_strength_v1``'s, rank by pooled walk-forward duel log-loss, break ties by hash) applied by hand to numbers
the single-variant ``evaluate`` reports, not to the output of the code under test.
"""
from __future__ import annotations

import json
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import evaluation as evaluation_module  # noqa: E402
from player_duel_rating import pipeline as pipeline_module  # noqa: E402
from player_duel_rating.__main__ import EXIT_INVALID_CONFIGURATION, EXIT_OK, main  # noqa: E402
from player_duel_rating.comparison_baselines import ComparisonSources  # noqa: E402
from player_duel_rating.config import (ConfigurationError, DuelRatingConfig, check_evaluation_grid,  # noqa: E402
                                       expand_grid, load_config_from_mapping, load_grid)
from player_duel_rating.evaluation import EPOCH, evaluate, lockbox_days, ranking_days, walk_forward_days  # noqa: E402
from player_duel_rating.grid_evaluation import DROP_CALIBRATION, DROP_MAP_AUC, evaluate_grid, select_variant  # noqa: E402
from test_player_duel_rating_config import _valid_configuration  # noqa: E402
from test_player_duel_rating_evaluation import (LOCKBOX_START, RANKINGS, World, build_world,  # noqa: E402
                                                comparison_sources, make_config, sources, write_yaml)

SHIPPED_GRID_PATH = ML_ROOT / "player_duel_rating" / "config" / "tuning_grid.yaml"
GRID: dict[str, Any] = {"model.prior_strength": [1.0, 4.0]}
# The synthetic player_strength_v1 ratings are the planted strengths, an oracle no fit reaches: open the AUC guardrail.
OPEN_AUC = {"evaluation.map_auc_margin": 1.0}
LOCKBOX_DAY = (LOCKBOX_START - date(1970, 1, 1)).days


def iso(days: list[int]) -> list[str]:
    return [(EPOCH + timedelta(days=d)).isoformat() for d in days]


# ------------------------------------------------------------------ the evaluation dates and the shipped grid


def monthly_evaluation_config() -> DuelRatingConfig:
    """The evaluation dates of the rating's decision: monthly steps and horizons, a two-month lockbox."""
    payload = _valid_configuration()
    payload["ranking"].update(first_as_of="2026-03-31", last_as_of="2026-07-28", as_of_step_days=7)
    payload["evaluation"].update(step_days=30, horizon_days=30, lockbox_start="2026-07-29", lockbox_end="2026-09-27",
                                 min_top20_from_top30_teams=None)
    return load_config_from_mapping(payload)


def test_monthly_steps_yield_four_gap_free_walk_forward_dates_and_two_lockbox_dates() -> None:
    config = monthly_evaluation_config()

    assert iso(walk_forward_days(config)) == ["2026-03-31", "2026-04-30", "2026-05-30", "2026-06-29"]
    assert iso(lockbox_days(config)) == ["2026-07-29", "2026-08-28"]
    # The last horizon ends on the lockbox start, so 2026-03-31 to 2026-07-28 is scored without a gap.
    assert (EPOCH + timedelta(days=walk_forward_days(config)[-1] + config.evaluation.horizon_days)).isoformat() \
        == config.evaluation.lockbox_start == "2026-07-29"
    assert config.evaluation.lockbox_end == "2026-09-27"
    days = ranking_days(config, False)
    assert len(days) == 18
    assert iso(days)[0] == "2026-03-31" and iso(days)[-1] == "2026-07-28"
    assert {b - a for a, b in zip(days, days[1:])} == {7}
    assert config.evaluation.min_top20_from_top30_teams is None


def test_the_shipped_grid_is_six_variants_of_prior_strength_and_half_life() -> None:
    config = monthly_evaluation_config()
    grid = load_grid(SHIPPED_GRID_PATH)

    check_evaluation_grid(grid)
    variants = expand_grid(config, grid)

    assert {(v.model.prior_strength, v.model.half_life_days) for v in variants} == {
        (p, h) for p in (10, 30, 100) for h in (90, 180)}
    assert len({v.config_hash for v in variants}) == 6
    assert {v.evaluation for v in variants} == {config.evaluation}  # one rule, one set of dates for all


@pytest.mark.parametrize("field", ["evaluation.lockbox_start", "evaluation.max_calibration_error",
                                   "evaluation.map_auc_margin", "ranking.first_as_of", "data.window_end",
                                   "output.experiment_location"])
def test_a_grid_cannot_vary_the_dates_the_lockbox_or_the_selection_rule(field: str) -> None:
    with pytest.raises(ConfigurationError, match="cannot be varied by an evaluation grid"):
        check_evaluation_grid({"model.prior_strength": [1.0, 2.0], field: ["x"]})


# ------------------------------------------------------------------ the selection rule


def row(config_hash: str, log_loss: float, calibration: float | None = 0.01, auc: float | None = 0.7,
        reference: float | None = 0.65) -> dict[str, Any]:
    return {"config_hash": config_hash, "duel_log_loss": log_loss, "calibration_error": calibration,
            "map_auc": auc, "reference_map_auc": reference}


def test_the_lowest_pooled_duel_log_loss_among_the_surviving_variants_is_chosen() -> None:
    table, chosen = select_variant([row("b", 0.60), row("a", 0.62), row("c", 0.58)], 0.02, 0.0)

    assert chosen == "c"
    assert [(r["config_hash"], r["rank"], r["chosen"]) for r in table] == [("c", 1, True), ("b", 2, False), ("a", 3, False)]


def test_a_variant_above_the_calibration_limit_is_dropped_even_with_the_best_log_loss() -> None:
    table, chosen = select_variant([row("a", 0.50, calibration=0.0201), row("b", 0.60), row("c", 0.55, calibration=0.02)],
                                   0.02, 0.0)

    assert chosen == "c"  # the limit itself passes
    dropped = [r for r in table if r["dropped"]]
    assert [(r["config_hash"], r["drop_reasons"], r["rank"]) for r in dropped] == [("a", [DROP_CALIBRATION], None)]


def test_a_variant_with_a_map_auc_below_player_strength_v1_is_dropped() -> None:
    table, chosen = select_variant([row("a", 0.50, auc=0.649, reference=0.65), row("b", 0.60, auc=0.65, reference=0.65)],
                                   0.02, 0.0)

    assert chosen == "b"
    assert [(r["config_hash"], r["drop_reasons"]) for r in table if r["dropped"]] == [("a", [DROP_MAP_AUC])]


def test_the_map_auc_margin_lets_a_variant_fall_that_far_below_the_reference() -> None:
    rows = [row("a", 0.50, auc=0.645, reference=0.65), row("b", 0.60, auc=0.70, reference=0.65)]

    assert select_variant(rows, 0.02, 0.0)[1] == "b"
    assert select_variant(rows, 0.02, 0.006)[1] == "a"


def test_a_variant_failing_both_guardrails_names_both_reasons() -> None:
    table, chosen = select_variant([row("a", 0.5, calibration=0.5, auc=0.1)], 0.02, 0.0)

    assert chosen is None
    assert table[0]["drop_reasons"] == [DROP_CALIBRATION, DROP_MAP_AUC]


def test_a_missing_calibration_or_auc_fails_its_guardrail() -> None:
    table, chosen = select_variant([row("a", 0.5, calibration=None), row("b", 0.5, auc=None),
                                    row("c", 0.5, reference=None)], 0.02, 0.0)

    assert chosen is None and all(r["dropped"] for r in table)


def test_equal_log_losses_are_ordered_by_configuration_hash() -> None:
    table, chosen = select_variant([row("f" * 8, 0.60), row("2" * 8, 0.60), row("9" * 8, 0.60 + 1e-15)], 0.02, 0.0)

    assert chosen == "2" * 8  # all three agree to 12 decimals: the smallest hash wins
    assert [r["config_hash"] for r in table] == ["2" * 8, "9" * 8, "f" * 8]


def test_a_real_difference_in_log_loss_outranks_the_hash() -> None:
    assert select_variant([row("0" * 8, 0.600001), row("f" * 8, 0.6)], 0.02, 0.0)[1] == "f" * 8


# ------------------------------------------------------------------ the command on the synthetic lake


@pytest.fixture(scope="module")
def world() -> World:
    return build_world()


class Counting:
    """Sources and comparison inputs that count how often each is read."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.silver_opened = 0
        self.rankings_read = 0
        self.legacy_read = 0
        self.hltv_read = 0

    def duel_sources(self) -> de.DuelSources:
        def open_silver() -> Any:
            self.silver_opened += 1
            return self.world.silver.connection()

        def rankings() -> Any:
            self.rankings_read += 1
            return RANKINGS

        return de.DuelSources(open_silver, lambda: {t: "1" for t in de.SILVER_TABLES}, rankings)

    def comparison(self) -> ComparisonSources:
        inner = comparison_sources(self.world)

        def legacy() -> Any:
            self.legacy_read += 1
            return inner.player_strength_history()

        def hltv() -> Any:
            self.hltv_read += 1
            return inner.hltv_map_ratings()

        return ComparisonSources(legacy, hltv)


@pytest.fixture(scope="module")
def output(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One output location for the grid and the single evaluations, so a variant has the same hash in both."""
    return tmp_path_factory.mktemp("output")


@pytest.fixture(scope="module")
def single_reports(world: World, output: Path) -> dict[float, Any]:
    """Each variant of ``GRID`` evaluated alone: the independent expectation for the grid."""
    return {strength: evaluate(make_config(output, **{"model.prior_strength": strength, **OPEN_AUC}), sources(world.silver),
                               comparison_sources(world)) for strength in GRID["model.prior_strength"]}


@pytest.fixture(scope="module")
def grid_run(world: World, output: Path, single_reports: dict[float, Any]) -> tuple[Any, Counting]:
    counting = Counting(world)
    result = evaluate_grid(make_config(output, **OPEN_AUC), GRID, counting.duel_sources(),
                           counting.comparison())
    return result, counting


def test_every_variant_report_equals_the_report_of_evaluating_that_variant_alone(
        grid_run: tuple[Any, Counting], single_reports: dict[float, Any]) -> None:
    result, _ = grid_run

    assert len(result.reports) == 2
    for report, strength in zip(result.reports, GRID["model.prior_strength"]):
        alone = single_reports[strength]
        assert report.config_hash == alone.config_hash
        assert report.document["walk_forward"] == alone.document["walk_forward"]
        assert report.document["lockbox"] == alone.document["lockbox"]
        assert report.json_path.exists()


def test_variants_share_one_extraction_and_one_read_of_the_outside_inputs(
        world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    extractions: list[str] = []
    real = pipeline_module.extract_duels

    def recording(config: Any, sources_: Any) -> Any:
        extractions.append(config.config_hash)
        return real(config, sources_)

    monkeypatch.setattr(pipeline_module, "extract_duels", recording)
    counting = Counting(world)

    result = evaluate_grid(make_config(tmp_path), {"model.prior_strength": [1.0, 2.0, 4.0]}, counting.duel_sources(),
                           counting.comparison())

    assert len(result.reports) == 3 and len(extractions) == 1
    assert counting.silver_opened == 1
    assert (counting.legacy_read, counting.hltv_read) == (1, 1)
    assert result.document["run"]["extractions"] == 1


def test_the_variants_of_a_context_feature_grid_extract_once_per_distinct_setting(
        world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    extractions: list[str] = []
    real = pipeline_module.extract_duels

    def recording(config: Any, sources_: Any) -> Any:
        extractions.append(config.config_hash)
        return real(config, sources_)

    monkeypatch.setattr(pipeline_module, "extract_duels", recording)
    features = make_config(tmp_path).model.context_features
    grid: dict[str, Any] = {"model.context_features": [list(features), list(features[:-1])], "model.prior_strength": [1.0, 4.0]}

    result = evaluate_grid(make_config(tmp_path), grid, sources(world.silver), comparison_sources(world))

    assert len(result.reports) == 4
    assert len(extractions) == 2  # two feature sets; the prior strength does not change the extraction


def test_the_selection_table_names_the_variant_the_rule_implies(
        grid_run: tuple[Any, Counting], single_reports: dict[float, Any]) -> None:
    result, _ = grid_run
    losses = {strength: report.document["walk_forward"]["duel"]["model"]["log_loss"]
              for strength, report in single_reports.items()}
    assert len(set(losses.values())) == 2
    best = min(losses, key=losses.get)  # type: ignore[arg-type]

    document = result.document
    survivors = [r for r in document["variants"] if not r["dropped"]]

    assert [r["rank"] for r in survivors] == list(range(1, len(survivors) + 1))
    # Neither variant fails a guardrail on this lake when the AUC margin is fully open, so the best log-loss wins.
    assert len(survivors) == 2
    assert result.chosen_config_hash == single_reports[best].config_hash == document["chosen"]["config_hash"]
    assert survivors[0]["config_hash"] == result.chosen_config_hash


def test_the_selection_table_carries_every_number_the_choice_rests_on(
        grid_run: tuple[Any, Counting], single_reports: dict[float, Any]) -> None:
    result, _ = grid_run
    by_hash = {r["config_hash"]: r for r in result.document["variants"]}

    for strength, alone in single_reports.items():
        section = alone.document["walk_forward"]
        entry = by_hash[alone.config_hash]
        assert entry["grid_values"] == {"model.prior_strength": strength}
        assert entry["duel_log_loss"] == section["duel"]["model"]["log_loss"]
        assert entry["gain"] == section["duel"]["gain"]["gain"]
        assert (entry["gain_lower"], entry["gain_upper"]) == (section["duel"]["gain"]["lower"],
                                                              section["duel"]["gain"]["upper"])
        assert entry["calibration_error"] == section["duel"]["model"]["calibration_error"]
        assert entry["map_auc"] == section["map"]["model"]["auc"]
        assert entry["reference_map_auc"] == section["baselines"]["predictors"]["player_strength_v1"]["auc"]
        assert entry["top20_from_top30_teams"] == 20  # four teams of five: every listed player is from a top team
        assert entry["in_sample_gain"] == section["duel"]["in_sample"]["gain"]
    written = json.loads(result.json_path.read_text(encoding="utf-8"))
    assert written == json.loads(json.dumps(result.document))
    assert result.markdown_path.read_text(encoding="utf-8") == result.markdown
    assert "Selection table" in result.markdown and result.chosen_config_hash[:12] in result.markdown  # type: ignore[index]


def test_a_calibration_limit_between_the_variants_drops_the_worse_calibrated_one(
        world: World, tmp_path: Path, single_reports: dict[float, Any]) -> None:
    errors = {strength: r.document["walk_forward"]["duel"]["model"]["calibration_error"]
              for strength, r in single_reports.items()}
    low, high = sorted(errors.values())
    assert low < high
    worse = max(errors, key=errors.get)  # type: ignore[arg-type]
    better = min(errors, key=errors.get)  # type: ignore[arg-type]

    result = evaluate_grid(make_config(tmp_path, **{"evaluation.max_calibration_error": (low + high) / 2, **OPEN_AUC}),
                           GRID, sources(world.silver), comparison_sources(world))

    by_strength = {r["grid_values"]["model.prior_strength"]: r for r in result.document["variants"]}
    assert {k for k, r in by_strength.items() if r["dropped"]} == {worse}
    assert by_strength[worse]["drop_reasons"] == [DROP_CALIBRATION]
    assert by_strength[better]["chosen"] is True and result.chosen_config_hash == by_strength[better]["config_hash"]


def test_nothing_is_chosen_when_no_variant_passes_the_guardrails(world: World, tmp_path: Path) -> None:
    result = evaluate_grid(make_config(tmp_path, **{"evaluation.max_calibration_error": 1e-9}), GRID,
                           sources(world.silver), comparison_sources(world))

    assert result.chosen_config_hash is None and result.document["chosen"] is None
    assert all(r["dropped"] and r["rank"] is None for r in result.document["variants"])
    assert "nothing is chosen" in result.markdown


# ------------------------------------------------------------------ never the lockbox


def test_no_fit_or_score_of_a_grid_sees_a_duel_from_the_lockbox(
        world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fitted_until: list[int] = []
    scored_until: list[int] = []
    real_fit, real_score = evaluation_module.fit, evaluation_module._score_date

    def fit(duels: Any, config: Any, as_of: int, warm_start: Any = None) -> Any:
        fitted_until.append(int(duels.day.max()))
        return real_fit(duels, config, as_of, warm_start=warm_start)

    def score(table: Any, *args: Any, **kwargs: Any) -> Any:
        scored_until.append(int(table.day.max()))
        return real_score(table, *args, **kwargs)

    monkeypatch.setattr(evaluation_module, "fit", fit)
    monkeypatch.setattr(evaluation_module, "_score_date", score)

    result = evaluate_grid(make_config(tmp_path), GRID, sources(world.silver), comparison_sources(world))

    assert fitted_until and scored_until
    assert max(fitted_until) < LOCKBOX_DAY and max(scored_until) < LOCKBOX_DAY
    assert result.document["lockbox"]["scored"] is False
    assert all(report.lockbox_scored is False and report.document["lockbox"]["results"] is None
               for report in result.reports)
    assert not list(tmp_path.rglob("report_lockbox*"))


def test_outcomes_planted_inside_the_lockbox_do_not_change_any_grid_number(world: World, tmp_path: Path) -> None:
    flipped = build_world(flip_from=LOCKBOX_START)  # every lockbox duel is won by the other player

    plain = evaluate_grid(make_config(tmp_path / "plain", **OPEN_AUC), GRID, sources(world.silver), comparison_sources(world))
    other = evaluate_grid(make_config(tmp_path / "flipped", **OPEN_AUC), GRID, sources(flipped.silver), comparison_sources(flipped))

    def numbers(result: Any) -> dict[float, dict[str, Any]]:
        return {r["grid_values"]["model.prior_strength"]: {k: v for k, v in r.items() if k not in ("report", "config_hash")}
                for r in result.document["variants"]}

    assert numbers(plain) == numbers(other)
    assert plain.document["chosen"]["grid_values"] == other.document["chosen"]["grid_values"]


# ------------------------------------------------------------------ the command


def write_grid(path: Path, grid: dict[str, Any]) -> Path:
    import yaml
    path.write_text(yaml.safe_dump(grid), encoding="utf-8")
    return path


def test_the_command_prints_the_choice_and_where_the_table_is(
        world: World, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config_path = write_yaml(make_config(tmp_path / "out", **OPEN_AUC), tmp_path / "config.yaml")
    grid_path = write_grid(tmp_path / "grid.yaml", GRID)

    status = main(["evaluate", "--config", str(config_path), "--grid", str(grid_path)],
                  lambda config: sources(world.silver), lambda config: comparison_sources(world))
    out = capsys.readouterr().out

    assert status == EXIT_OK
    lines = dict(line.split("=", 1) for line in out.splitlines() if "=" in line and " " not in line)
    selection = json.loads(Path(lines["selection"]).read_text(encoding="utf-8"))
    assert lines["chosen_config_hash"] == selection["chosen"]["config_hash"]
    assert out.count("variant=") == 2 and "chosen" in out
    assert "lockbox" not in out


def test_the_command_refuses_grid_together_with_lockbox_before_building_sources(tmp_path: Path) -> None:
    config_path = write_yaml(make_config(tmp_path / "out"), tmp_path / "config.yaml")
    grid_path = write_grid(tmp_path / "grid.yaml", GRID)

    def fail(config: Any) -> Any:
        raise AssertionError("sources must not be built")

    assert main(["evaluate", "--config", str(config_path), "--grid", str(grid_path), "--lockbox"], fail,
                fail) == EXIT_INVALID_CONFIGURATION


@pytest.mark.parametrize("grid", [{"evaluation.lockbox_start": ["2026-01-01"]}, {"model.no_such_field": [1, 2]},
                                  {"model.prior_strength": []}, {"model.prior_strength": [-1.0]}])
def test_the_command_rejects_an_invalid_grid_before_building_sources(tmp_path: Path, grid: dict[str, Any]) -> None:
    config_path = write_yaml(make_config(tmp_path / "out"), tmp_path / "config.yaml")
    grid_path = write_grid(tmp_path / "grid.yaml", grid)

    def fail(config: Any) -> Any:
        raise AssertionError("sources must not be built")

    assert main(["evaluate", "--config", str(config_path), "--grid", str(grid_path)], fail,
                fail) == EXIT_INVALID_CONFIGURATION
