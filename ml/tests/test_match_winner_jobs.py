"""The match winner jobs on a tiny synthetic history with a fake store and a recording publisher.

Expected behaviour from the spec ("Jobs", "Gates", "Artifact store and registry"): ``daily`` stores its inputs,
ratings, features, predictions and gate report and publishes exactly the stored prediction set; history rows use
only models fitted before their month and fixtures use ``model@production``; history never uses a model newer than
the production model, so a rollback covers history (user decision 2026-12-13); a fail-closed gate stores
its report,
publishes nothing and exits 3; staleness withholds fixture predictions but not ratings and history; equal inputs
give equal content ids; ``fit-monthly`` stores a candidate and a gate report that ``promote`` requires; the
not-worse gate scores the stored candidate itself against ``model@production`` on the same evaluation-month rows;
``gc`` never deletes the state ``daily`` continues, so a run after a long pause keeps the published
history.
"""
from __future__ import annotations

import json
import shutil
import sys
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from match_winner_jobs_support import (NOW, HistorySource, MemoryObjectClient, Strengths,  # noqa: E402
                                       SyntheticHistory, make_config, make_world, unknown_team_fixtures, write_config)
from match_winner_model import jobs  # noqa: E402
from match_winner_model.__main__ import EXIT_GATE_FAILED, EXIT_INVALID_CONFIGURATION, EXIT_OK, main  # noqa: E402
from match_winner_model.design import training_rows  # noqa: E402
from match_winner_model.model import MatchWinnerModel, fit_model  # noqa: E402
from match_winner_model.scoring import evaluate, score  # noqa: E402
from match_winner_model.versions import (FEATURE_SET, GATE_REPORT, GATE_REPORT_FILE, INPUT_SNAPSHOT,  # noqa: E402
                                         MODEL_FILE, PREDICTION_SET, RATING_HISTORY, RegisteredModel,
                                         model_for_month, read_json, read_tables)

KINDS = (INPUT_SNAPSHOT, RATING_HISTORY, FEATURE_SET, PREDICTION_SET, GATE_REPORT, "model")
MARCH_MODEL_DAY, APRIL_MODEL_DAY = date(2026, 3, 5), date(2026, 4, 5)


@pytest.fixture(scope="module")
def history() -> SyntheticHistory:
    return SyntheticHistory()


@pytest.fixture(scope="module")
def promoted(history, tmp_path_factory):
    """A store and registry holding two promoted models: fitted before March (1.0.0) and before April (1.1.0,
    production)."""
    directory = tmp_path_factory.mktemp("promoted")
    world = make_world(directory, history)
    march = jobs.run_fit_monthly(world.ctx, MARCH_MODEL_DAY)
    jobs.run_promote(world.ctx, march.model_id, "1.0.0")
    april = jobs.run_fit_monthly(world.ctx, APRIL_MODEL_DAY)
    jobs.run_promote(world.ctx, april.model_id, "1.1.0")
    return {"objects": dict(world.client.objects), "registry": directory / "registry", "march": march.model_id,
            "april": april.model_id}


def seeded(directory: Path, history, promoted, **kwargs):
    client = MemoryObjectClient()
    client.objects.update(promoted["objects"])
    shutil.copytree(promoted["registry"], directory / "registry")
    return make_world(directory, history, client=client, **kwargs)


def cli(world, *argv: str) -> int:
    path = write_config(world.ctx.config.base_directory)
    return main([*argv, "--config", str(path)], context_factory=lambda config, command: replace(world.ctx,
                                                                                               config=config))


def stored(world, kind: str):
    return sorted(world.ctx.store.versions([kind]), key=lambda m: (m.facts["as_of"], m.content_id))


def frame(table) -> pd.DataFrame:
    return table.to_pandas()


# --------------------------------------------------------------------------- daily


def test_daily_publishes_exactly_the_stored_prediction_set(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "daily", "--as-of", "2026-04-10") == EXIT_OK

    for kind in (INPUT_SNAPSHOT, RATING_HISTORY, FEATURE_SET, PREDICTION_SET, GATE_REPORT):
        assert [m.facts["as_of"] for m in stored(world, kind)].count("2026-04-10") == 1, kind
    (prediction_set,) = stored(world, PREDICTION_SET)
    tables = read_tables(world.ctx.store, prediction_set, tmp_path / "check")
    (content,) = world.publisher.published
    assert content.match_winner_predictions.equals(tables["match_winner_predictions.parquet"])
    assert content.map_winner_predictions.equals(tables["map_winner_predictions.parquet"])
    assert content.record.model_release == "1.1.0"
    assert content.record.model_content_id == promoted["april"]
    assert {v.release: v.aliases for v in content.model_versions} == {"1.0.0": (), "1.1.0": ("production",)}
    assert world.rill_calls == [1]

    rows = frame(content.match_winner_predictions)
    fixtures = rows[~rows.played]
    expected = history.matches[(history.matches.day >= "2026-04-10") & (history.matches.day < "2026-04-13")]
    assert set(fixtures.hltv_match_id) == set(expected.hltv_match_id)
    assert (fixtures.as_of_day == date(2026, 4, 10)).all() and fixtures.team1_won.isna().all()
    assert set(fixtures.predictor) == {"model", "rank", "elo"}
    assert (fixtures.status == "predicted").all() and fixtures.p_team1_win.between(0, 1).all()
    assert (fixtures.model_content_id == promoted["april"]).all()
    past = rows[rows.played]
    played_0409 = history.matches[history.matches.day == "2026-04-09"]
    assert set(past.hltv_match_id) == set(played_0409.hltv_match_id)
    winners = dict(zip(played_0409.hltv_match_id, played_0409.winner_team_hltv_id == played_0409.team1_hltv_id))
    assert all(won == winners[m] for m, won in zip(past.hltv_match_id, past.team1_won))
    ratings = frame(content.team_rating_history)
    assert set(ratings.day) == {date(2026, 4, 9), date(2026, 4, 10)}


def test_history_uses_only_models_fitted_before_its_month(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "backfill", "--from", "2026-03-30", "--to", "2026-04-02") == EXIT_OK

    assert len(world.publisher.published) == 1  # one publication after the last day
    rows = frame(world.publisher.published[0].match_winner_predictions)
    used = rows.groupby(["as_of_day", "played"]).model_content_id.unique().map(tuple).to_dict()
    assert used == {(date(2026, 3, 29), True): (promoted["march"],), (date(2026, 3, 30), True): (promoted["march"],),
                    (date(2026, 3, 31), True): (promoted["march"],), (date(2026, 4, 1), True): (promoted["april"],),
                    (date(2026, 4, 2), False): (promoted["april"],)}
    assert [m.facts["as_of"] for m in stored(world, PREDICTION_SET)] == [
        "2026-03-30", "2026-03-31", "2026-04-01", "2026-04-02"]


def test_a_month_without_an_earlier_model_gets_no_predictions(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "daily", "--as-of", "2026-03-01") == EXIT_OK
    rows = frame(world.publisher.published[0].match_winner_predictions)
    # 02-28 has no model fitted on or before 02-01; fixtures of 03-01 use the model fitted on 03-01.
    assert set(rows.as_of_day) == {date(2026, 3, 1)} and set(rows.model_content_id) == {promoted["march"]}


def _rollback_to_march(world, promoted) -> None:
    assert cli(world, "promote", promoted["march"], "--release", "1.0.0") == EXIT_OK


def test_daily_after_a_rollback_predicts_history_with_the_rolled_back_model(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    _rollback_to_march(world, promoted)
    assert cli(world, "daily", "--as-of", "2026-04-10") == EXIT_OK

    content = world.publisher.published[0]
    rows = frame(content.match_winner_predictions)
    assert set(rows.as_of_day) == {date(2026, 4, 9), date(2026, 4, 10)}
    assert set(rows.model_content_id) == {promoted["march"]}
    assert set(frame(content.map_winner_predictions).model_content_id) == {promoted["march"]}
    assert content.record.model_content_id == promoted["march"]


def test_backfill_after_a_rollback_replaces_the_stored_rows_of_the_withdrawn_model(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "backfill", "--from", "2026-03-30", "--to", "2026-04-05") == EXIT_OK
    before = frame(world.publisher.published[0].match_winner_predictions)
    assert set(before[before.as_of_day >= date(2026, 4, 1)].model_content_id) == {promoted["april"]}

    _rollback_to_march(world, promoted)
    world.ctx.now = lambda: NOW + timedelta(hours=1)  # a later run: of two states of a day the newer one is continued
    assert cli(world, "backfill", "--from", "2026-04-01", "--to", "2026-04-05") == EXIT_OK

    rows = frame(world.publisher.published[-1].match_winner_predictions)
    assert set(rows.as_of_day) == set(before.as_of_day)
    assert set(rows.model_content_id) == {promoted["march"]}


def _registered(name: str, fit_cut: date, release: str, production: str) -> RegisteredModel:
    entry = SimpleNamespace(content_id=name, release=release, aliases=("production",) if name == production else ())
    return RegisteredModel(entry, fit_cut, NOW, manifest=None)


@pytest.mark.parametrize("production, day, expected", [
    ("april_refit", date(2026, 3, 9), "march"),  # fitted before the month of the day
    ("april_refit", date(2026, 5, 9), "april_refit"),  # equal fit cuts: the highest release
    ("april", date(2026, 5, 9), "april"),  # rolled back from the refit of the same month
    ("march", date(2026, 4, 9), "march"),  # rolled back to the month before
    ("march", date(2026, 2, 9), "february"),
    ("march", date(2026, 1, 9), None),  # no model fitted before the month
])
def test_history_model_is_never_newer_than_production(production, day, expected):
    models = [_registered(name, fit_cut, release, production) for name, fit_cut, release in (
        ("february", date(2026, 2, 1), "1.0.0"), ("march", date(2026, 3, 1), "1.1.0"),
        ("april", date(2026, 4, 1), "1.2.0"), ("april_refit", date(2026, 4, 1), "1.3.0"))]
    chosen = model_for_month(models, day)
    assert (None if chosen is None else chosen.entry.content_id) == expected


def test_daily_continues_the_stored_history(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "daily", "--as-of", "2026-04-05") == EXIT_OK
    first = frame(world.publisher.published[0].match_winner_predictions)
    assert cli(world, "daily", "--as-of", "2026-04-08") == EXIT_OK
    second = frame(world.publisher.published[1].match_winner_predictions)

    kept = first[first.as_of_day == date(2026, 4, 4)].reset_index(drop=True)
    assert second[second.as_of_day == date(2026, 4, 4)].reset_index(drop=True).equals(kept)
    for day in ("2026-04-05", "2026-04-06", "2026-04-07"):  # recomputed as history, the old fixtures replaced
        on_day = second[second.as_of_day == date.fromisoformat(day)]
        assert on_day.played.all()
        assert set(on_day.hltv_match_id) == set(history.matches[history.matches.day == day].hltv_match_id)
    assert not second[second.as_of_day == date(2026, 4, 8)].played.any()
    ratings = frame(world.publisher.published[1].team_rating_history)
    assert set(ratings.day) == {date(2026, 4, d) for d in range(4, 9)}
    pred = stored(world, PREDICTION_SET)[-1]
    assert stored(world, PREDICTION_SET)[0].as_input() in pred.inputs


@pytest.mark.parametrize("as_of", [date(2026, 4, 2), date(2026, 3, 31)], ids=["next_day", "rerun_latest_day"])
def test_daily_after_gc_past_retention_keeps_the_published_history(tmp_path, history, promoted, as_of):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "backfill", "--from", "2026-03-20", "--to", "2026-03-31") == EXIT_OK
    before = frame(world.publisher.published[0].match_winner_predictions)

    world.ctx.now = lambda: NOW + timedelta(days=world.ctx.config.store.retention_daily_days + 1)
    assert cli(world, "gc", "--apply") == EXIT_OK
    # Only the latest day's state and the one a rerun of that day continues survive the retention.
    assert [m.facts["as_of"] for m in stored(world, PREDICTION_SET)] == ["2026-03-30", "2026-03-31"]
    assert [m.facts["as_of"] for m in stored(world, RATING_HISTORY)] == ["2026-03-30", "2026-03-31"]
    assert cli(world, "daily", "--as-of", as_of.isoformat()) == EXIT_OK

    content = world.publisher.published[-1]
    published_days = {date(2026, 3, 19) + timedelta(days=i) for i in range((as_of - date(2026, 3, 19)).days + 1)}
    rows = frame(content.match_winner_predictions)
    assert set(rows.as_of_day) == published_days
    assert set(frame(content.team_rating_history).day) == published_days
    untouched = date(2026, 3, 30)  # days before the continued state's are carried over as published
    assert rows[rows.as_of_day < untouched].reset_index(drop=True).equals(
        before[before.as_of_day < untouched].reset_index(drop=True))


def test_rerun_on_the_same_inputs_gives_the_same_content_ids(tmp_path, history, promoted):
    ids = []
    for name in ("one", "two"):
        world = seeded(tmp_path / name, history, promoted)
        assert cli(world, "daily", "--as-of", "2026-04-10") == EXIT_OK
        ids.append({m.content_id for m in world.ctx.store.versions(KINDS)})
        objects = dict(world.client.objects)
        assert cli(world, "daily", "--as-of", "2026-04-10") == EXIT_OK
        assert world.client.objects == objects  # nothing new: every version already stored
    assert ids[0] == ids[1]


def test_stale_data_withholds_fixtures_but_publishes_ratings_and_history(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "daily", "--as-of", "2026-04-05") == EXIT_OK
    world.source.data_until = date(2026, 4, 5)  # nothing loaded after 04-05; 04-10 is 5 days later (> 3)
    assert cli(world, "daily", "--as-of", "2026-04-10") == EXIT_OK

    content = world.publisher.published[-1]
    rows = frame(content.match_winner_predictions)
    assert rows.played.all()  # no fixture prediction
    assert set(rows.as_of_day) == {date(2026, 4, 4), date(2026, 4, 5)}
    assert date(2026, 4, 10) in set(frame(content.team_rating_history).day)
    assert content.record.gate_results["gates"]["staleness"]["passed"] is False
    assert "fixture predictions withheld" in world.out.getvalue()


def _printed_report(output: str) -> dict:
    return json.loads(output[output.index("{"):])


def test_row_count_drop_fails_closed(tmp_path, history, promoted, capsys):
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "daily", "--as-of", "2026-04-05") == EXIT_OK
    capsys.readouterr()
    world.source.drop_share = 0.1  # a tenth of the matches lost from the load
    assert cli(world, "daily", "--as-of", "2026-04-06") == EXIT_GATE_FAILED
    _check_nothing_published(world, "2026-04-06", "row_count_drop", capsys)


def test_missing_share_fails_closed(tmp_path, history, promoted, capsys):
    world = seeded(tmp_path, history, promoted)
    world.source.extra_fixtures = unknown_team_fixtures(date(2026, 4, 6), 5)  # 5 of 14 fixtures: share > 0.10
    assert cli(world, "daily", "--as-of", "2026-04-06") == EXIT_GATE_FAILED
    _check_nothing_published(world, "2026-04-06", "missing_share", capsys)


def test_sanity_fails_closed(tmp_path, history, promoted, capsys, monkeypatch):
    def broken(*args, **kwargs):
        match_rows, map_rows = score(*args, **kwargs)
        return match_rows.assign(p_team2_win=match_rows.p_team2_win + 1e-6), map_rows  # p1 + p2 != 1

    monkeypatch.setattr(jobs, "score", broken)
    world = seeded(tmp_path, history, promoted)
    assert cli(world, "daily", "--as-of", "2026-04-06") == EXIT_GATE_FAILED
    _check_nothing_published(world, "2026-04-06", "sanity", capsys)


def _check_nothing_published(world, as_of: str, gate: str, capsys) -> None:
    assert all(c.record.as_of_day != date.fromisoformat(as_of) for c in world.publisher.published)
    assert len(world.rill_calls) == len(world.publisher.published)
    (report,) = [m for m in stored(world, GATE_REPORT) if m.facts["as_of"] == as_of]
    assert report.facts["passed"] is False and report.facts["failed"] == [gate]
    assert [m.facts["as_of"] for m in stored(world, PREDICTION_SET) if m.facts["as_of"] == as_of] == []
    assert [m for m in stored(world, RATING_HISTORY) if m.facts["as_of"] == as_of] == []
    document = read_json(world.ctx.store, report, GATE_REPORT_FILE, world.ctx.workdir / "check")
    assert document["gates"][gate]["passed"] is False
    printed = capsys.readouterr()
    assert _printed_report(printed.out)["gates"][gate]["passed"] is False
    assert gate in printed.err


def test_invalid_configuration_exits_2_before_any_service(tmp_path, history):
    path = write_config(tmp_path, gates={"max_row_drop_share": 2})

    def no_services(config, command):
        raise AssertionError("no service may be set up for an invalid configuration")

    assert main(["daily", "--config", str(path)], context_factory=no_services) == EXIT_INVALID_CONFIGURATION


# --------------------------------------------------------------------------- fit-monthly and promote


def test_worse_candidate_fails_not_worse_and_cannot_be_promoted(tmp_path, history, promoted, capsys):
    world = seeded(tmp_path, history, promoted)
    weak = {"map_features": ["duel_mean_na"], "pool_map_features": ["duel_mean_na"],
            "map_free_features": ["duel_mean_na"]}  # always 0 here: a coin
    world.ctx.config = make_config(tmp_path, model=weak)
    write_config(tmp_path, model=weak)
    path = tmp_path / "match_winner.yaml"
    factory = lambda config, command: replace(world.ctx, config=config)  # noqa: E731
    assert main(["fit-monthly", "--as-of", "2026-05-03", "--config", str(path)], context_factory=factory) \
        == EXIT_GATE_FAILED
    report = stored(world, GATE_REPORT)[-1]
    assert report.facts["command"] == "fit-monthly" and report.facts["passed"] is False
    (candidate_ref,) = [ref for ref in report.inputs if ref.kind == "model"]
    registry = sorted(p.name for p in (tmp_path / "registry").iterdir())
    assert main(["promote", candidate_ref.content_id, "--release", "1.2.0", "--config", str(path)],
                context_factory=factory) == EXIT_GATE_FAILED
    assert sorted(p.name for p in (tmp_path / "registry").iterdir()) == registry
    assert "not_worse" in capsys.readouterr().err


def test_candidate_worse_within_the_tolerance_is_promoted(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    weak = {"map_features": ["duel_mean_na"], "pool_map_features": ["duel_mean_na"],
            "map_free_features": ["duel_mean_na"]}  # the coin of the test above
    world.ctx.config = make_config(tmp_path, model=weak, gates={"not_worse_tolerance": 1.0})
    registry = sorted(p.name for p in (tmp_path / "registry").iterdir())

    result = jobs.run_fit_monthly(world.ctx, date(2026, 5, 3))
    report = world.ctx.store.require_version(result.gate_report_id)
    document = read_json(world.ctx.store, report, GATE_REPORT_FILE, tmp_path / "check")
    evaluation = document["evaluation"]
    for level in ("series", "map"):  # worse than production, but by less than the tolerance
        assert evaluation["production"][level]["model"] < evaluation["candidate"][level]["model"] \
            <= evaluation["production"][level]["model"] + 1.0
    assert report.facts["passed"] is True
    assert cli(world, "promote", result.model_id, "--release", "1.2.0") == EXIT_OK
    assert sorted(p.name for p in (tmp_path / "registry").iterdir()) == sorted([*registry, f"{result.model_id}.json"])


def test_not_worse_evaluates_the_stored_candidate_against_production_without_a_refit(tmp_path, history, promoted,
                                                                                     monkeypatch):
    world = seeded(tmp_path, history, promoted)
    fits = []

    def counting_fit(*args, **kwargs):
        fits.append(args[-2])  # the cut (training rows..., cut, settings)
        return fit_model(*args, **kwargs)

    monkeypatch.setattr(jobs, "fit_model", counting_fit)
    models_before = {m.content_id for m in world.ctx.store.versions(["model"])}
    result = jobs.run_fit_monthly(world.ctx, date(2026, 5, 2))

    assert fits == [date(2026, 5, 1)]  # the candidate only: no fit cut at the evaluation month
    assert {m.content_id for m in world.ctx.store.versions(["model"])} - models_before == {result.model_id}
    report = world.ctx.store.require_version(result.gate_report_id)
    evaluation = read_json(world.ctx.store, report, GATE_REPORT_FILE, tmp_path / "check")["evaluation"]
    assert evaluation["month"] == "2026-04" and evaluation["production_model"] == promoted["april"]

    # The scores are those of the stored candidate and of production on the same rows of April.
    loaded = {}
    for name, content_id in (("candidate", result.model_id), ("production", promoted["april"])):
        version = world.ctx.store.require_version(content_id)
        loaded[name] = MatchWinnerModel.from_dict(read_json(world.ctx.store, version, MODEL_FILE,
                                                            tmp_path / "models" / name))
    frames = world.ctx.data.frames(date(2026, 5, 1))
    design = jobs.history_design(frames, world.ctx.strengths.for_day(date(2026, 4, 30)), jobs._settings(
        world.ctx.config), world.ctx.config.model.train_start, date(2026, 4, 30))
    match, maps = jobs._window(design, date(2026, 4, 1), date(2026, 4, 30))
    for name, model in loaded.items():
        expected = evaluate(model, match, maps)
        for level in ("series", "map"):
            assert evaluation[name][level]["rows"] == expected[level]["rows"] > 0
            assert evaluation[name][level]["model"] == pytest.approx(expected[level]["model"], abs=1e-12)


def test_fit_monthly_stores_a_candidate_that_promote_accepts(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    result = jobs.run_fit_monthly(world.ctx, date(2026, 5, 2))
    model = world.ctx.store.require_version(result.model_id)
    assert model.facts["fit_cut"] == "2026-05-01"
    report = world.ctx.store.require_version(result.gate_report_id)
    assert model.as_input() in report.inputs and report.facts["passed"] is True
    assert report.facts["metrics"]["evaluation_month"] == "2026-04"
    assert set(report.facts["metrics"]["references"]) == {"rank", "elo", "production"}
    assert cli(world, "promote", result.model_id, "--release", "1.2.0") == EXIT_OK
    entry = json.loads((tmp_path / "registry" / f"{result.model_id}.json").read_text(encoding="utf-8"))
    assert entry["release"] == "1.2.0" and entry["aliases"] == ["production"]
    assert cli(world, "daily", "--as-of", "2026-05-03") == EXIT_OK
    assert world.publisher.published[-1].record.model_content_id == result.model_id


# --------------------------------------------------------------------------- parity


def _write_reference(world, history) -> dict[str, pd.DataFrame]:
    """A T1-shaped reference of the synthetic slice, produced by the production pipeline itself."""
    config = world.ctx.config
    frames = HistorySource(history).frames(config.parity.cut)
    design = jobs.history_design(frames, Strengths(history), jobs._settings(config, config.parity.rank_snapshot,
                                                                              config.parity.min_n_eff),
                                 config.model.train_start, date(2026, 3, 31))
    root = config.path(config.parity.reference_directory) / "predictions"
    root.mkdir(parents=True)
    written = {}
    for name, window in config.parity.windows.items():
        model = fit_model(*training_rows(design), window.start, config.model)
        match, maps = jobs._window(design, window.start, window.end)
        match_rows, map_rows = score(model, None, match, maps)
        for level, rows, design_rows, keys, columns in (
                ("series", match_rows, match, ["hltv_match_id"], jobs.REFERENCE_COLUMNS["series"]),
                ("map", map_rows, maps, ["hltv_match_id", "map_name"], jobs.REFERENCE_COLUMNS["map"])):
            wide = rows.pivot_table(index=keys, columns="predictor", values="p_team1_win").reset_index()
            known = design_rows[design_rows.team1_won.notna()][[*keys, "team1_won"]]
            out = known.merge(wide, on=keys).rename(columns={"team1_won": "y", **columns})
            out.to_parquet(root / f"{name}_{level}.parquet")
            written[f"{name}_{level}"] = out
    return written


def test_parity_passes_on_its_reference_and_fails_on_a_perturbed_one(tmp_path, history, capsys):
    world = make_world(tmp_path, history)
    written = _write_reference(world, history)
    assert cli(world, "parity") == EXIT_OK
    (report,) = stored(world, GATE_REPORT)
    data = read_json(world.ctx.store, report, "data_parity.json", tmp_path / "check")
    assert data["matches"]["only_production"] == 0 and data["matches"]["only_reference"] == 0
    assert all(v["rows"] == 0 for v in data["matches"]["differing"].values())

    test_series = written["test_series"]
    test_series.loc[0, "B5u_RE"] += 0.01  # beyond the 1e-3 tolerance
    test_series.to_parquet(world.ctx.config.path("reference") / "predictions" / "test_series.parquet")
    capsys.readouterr()
    assert cli(world, "parity") == EXIT_GATE_FAILED
    assert _printed_report(capsys.readouterr().out)["gates"]["code_parity"]["passed"] is False


def test_publication_failure_exits_1_and_keeps_the_stored_versions(tmp_path, history, promoted):
    world = seeded(tmp_path, history, promoted)
    world.publisher.fail = True
    assert cli(world, "daily", "--as-of", "2026-04-10") == 1
    assert [m.facts["as_of"] for m in stored(world, PREDICTION_SET)] == ["2026-04-10"]
    assert world.rill_calls == []
