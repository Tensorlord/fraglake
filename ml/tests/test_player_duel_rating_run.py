"""Ranking, ``run`` and the command line, end to end on in-memory silver with planted strengths.

The fixture is ten players, five per team, who duel across the two teams on ten maps.  The planted
strength order is ``STRENGTH_ORDER`` (strongest first); the stronger player of a pair wins its duels
except for the upsets listed in ``upsets``.  Expectations come from that plant, not from the fit.
"""
from __future__ import annotations

import json
import sys
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
import yaml
from cs_platform_common.lake_access import REQUIRED_VARS

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import pipeline  # noqa: E402
from player_duel_rating.__main__ import EXIT_INVALID_CONFIGURATION, EXIT_OK, main  # noqa: E402
from player_duel_rating.config import DuelRatingConfig, load_config_from_mapping  # noqa: E402
from player_duel_rating.duel_strength_fit import FitResult  # noqa: E402
from player_duel_rating.ranking import RANKING_SCHEMA, RankingEvidence, rank_players  # noqa: E402
from test_player_duel_rating_extraction import (  # noqa: E402
    A_PLAYERS, B_PLAYERS, TEAM_A, TEAM_B, Silver, _config, _rankings, _with_output)

STRENGTH_ORDER = [101, 201, 102, 202, 103, 203, 104, 204, 105, 205]  # planted, strongest first
FIRST_MAP_DAY = date(2026, 3, 1)
MAP_SPACING_DAYS = 4
MAPS = 10
ROUNDS_PER_MAP = 25  # one cross-team pair per round
RANKINGS = _rankings([(1, date(2026, 2, 20), TEAM_A, 5), (2, date(2026, 2, 20), TEAM_B, 20)])
FIRST_AS_OF, LAST_AS_OF = date(2026, 3, 16), date(2026, 4, 13)  # three dates, 14 days apart


def map_day(index: int) -> date:
    return FIRST_MAP_DAY + timedelta(days=MAP_SPACING_DAYS * index)


def upsets(gap: int, map_index: int) -> bool:
    """Whether the weaker player of two players ``gap`` places apart wins on this map."""
    if gap == 1:
        return map_index % 5 == 0
    return gap in (2, 3) and map_index == 0


def planted_silver(plays: Callable[[int, int], bool] = lambda player, index: True) -> Silver:
    """Ten maps, one duel per cross-team pair and map, in neutral circumstances.

    ``plays(player, map_index)`` removes a player from a map (their duels are not generated).
    """
    silver = Silver()
    neutral: dict[str, Any] = {"killer_armor": 100, "victim_armor": 100}
    for index in range(MAPS):
        match_id, day = 10 + index, map_day(index)
        silver.add_map(match_id, 1, match_date=day)
        round_num = 0
        for a in A_PLAYERS:
            for b in B_PLAYERS:
                if not (plays(a, index) and plays(b, index)):
                    continue
                round_num += 1
                start = 1000 * round_num
                silver.add_round(match_id, 1, round_num, start=start, end=start + 500, match_date=day)
                gap = abs(STRENGTH_ORDER.index(a) - STRENGTH_ORDER.index(b))
                stronger_is_a = STRENGTH_ORDER.index(a) < STRENGTH_ORDER.index(b)
                a_wins = stronger_is_a != upsets(gap, index)
                killer, victim = (a, b) if a_wins else (b, a)
                silver.kill(round_num, start + 100, killer, victim, "Glock-18", match_id=match_id, match_date=day,
                            round_start_tick=start, inventory={"Glock-18": 1}, **neutral)
    return silver


def sources(silver: Silver, version: str = "1") -> de.DuelSources:
    return de.DuelSources(silver.connection, lambda: {table: version for table in de.SILVER_TABLES},
                          lambda: RANKINGS)


def counting_sources(silver: Silver, opened: list[int]) -> de.DuelSources:
    """Sources that record each time silver is opened."""
    def open_silver() -> Any:
        opened.append(1)
        return silver.connection()

    return de.DuelSources(open_silver, lambda: {t: "1" for t in de.SILVER_TABLES}, lambda: RANKINGS)


def make_config(tmp_path: Path, **overrides: Any) -> DuelRatingConfig:
    base = {"ranking.min_maps": 3, "ranking.first_as_of": FIRST_AS_OF.isoformat(),
            "ranking.last_as_of": LAST_AS_OF.isoformat(), "ranking.as_of_step_days": 14}
    return _with_output(_config(**{**base, **overrides}), tmp_path / "experiments")


def listed(table: pa.Table, as_of: date) -> list[int]:
    rows = table.filter(pc.equal(table.column("as_of"), pa.scalar(as_of, pa.date32())))
    return rows.sort_by("rank").column("steam_id").to_pylist()


# ------------------------------------------------------------------ run end to end


def test_run_lists_players_in_the_planted_order_on_every_date(tmp_path: Path) -> None:
    result = pipeline.run(make_config(tmp_path), sources(planted_silver()))

    for as_of in (FIRST_AS_OF, FIRST_AS_OF + timedelta(days=14), LAST_AS_OF):
        assert listed(result.ranking, as_of) == STRENGTH_ORDER, as_of


def test_listed_scores_are_anchored_ordered_and_scaled(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    ranking = pipeline.run(config, sources(planted_silver())).ranking
    last = ranking.filter(pc.equal(ranking.column("as_of"), pa.scalar(LAST_AS_OF, pa.date32())))

    strength = np.array(last.column("strength"))
    conservative = np.array(last.column("conservative_score"))
    display = np.array(last.column("display_score"))
    assert strength.mean() == pytest.approx(0.0, abs=1e-9)
    np.testing.assert_allclose(conservative, strength - config.ranking.k * np.array(last.column("uncertainty")))
    assert (np.diff(conservative) < 0).all()
    assert (display.max(), display.min()) == (pytest.approx(100.0), pytest.approx(0.0))
    assert last.column("rank").to_pylist() == list(range(1, 11))


def test_rows_carry_identity_and_evidence_counts(tmp_path: Path) -> None:
    ranking = pipeline.run(make_config(tmp_path), sources(planted_silver())).ranking
    first = ranking.filter(pc.equal(ranking.column("as_of"), pa.scalar(FIRST_AS_OF, pa.date32())))
    top = first.sort_by("rank").to_pylist()[0]

    # Maps on 03-01, 03-05, 03-09, 03-13 precede 03-16; player 101 has five duels in each.
    assert (top["steam_id"], top["hltv_id"], top["name"]) == (101, 5101, "name101")
    assert (top["map_count"], top["maps_in_window"], top["duel_count"]) == (4, 4, 20)
    assert top["last_match_date"] == date(2026, 3, 13)


def test_players_below_the_map_minimum_are_rated_but_not_listed(tmp_path: Path) -> None:
    # 105 and 205 play only the first two maps; min_maps is 3.
    result = pipeline.run(make_config(tmp_path), sources(planted_silver(plays=lambda player, index: not (player in (105, 205) and index >= 2))))

    expected = [p for p in STRENGTH_ORDER if p not in (105, 205)]
    assert listed(result.ranking, LAST_AS_OF) == expected
    assert result.fits.column("players_rated").to_pylist()[-1] == 10  # still rated: they are others' opponents


def test_players_whose_last_match_is_too_old_are_not_listed(tmp_path: Path) -> None:
    # 104 and 204 stop after map 3 (03-13); on 04-13 that is 31 days ago, on 03-16 it is 3.
    config = make_config(tmp_path, **{"ranking.max_days_since_match": 30})
    result = pipeline.run(config, sources(planted_silver(plays=lambda p, i: not (p in (104, 204) and i > 3))))

    assert listed(result.ranking, FIRST_AS_OF) == STRENGTH_ORDER
    assert listed(result.ranking, LAST_AS_OF) == [p for p in STRENGTH_ORDER if p not in (104, 204)]


def test_excluded_duels_and_rejected_maps_do_not_change_the_ranking(tmp_path: Path) -> None:
    baseline = pipeline.run(make_config(tmp_path), sources(planted_silver()))
    silver = planted_silver()
    # Reversed evidence that every rule must drop: grenade kills, team kills, a rejected map.
    for round_num, (killer, victim, weapon) in enumerate(
            [(205, 101, "HE Grenade"), (204, 102, "Molotov"), (203, 103, "C4"), (101, 102, "AK-47")], start=30):
        start = 1000 * round_num
        silver.add_round(10, 1, round_num, start=start, end=start + 500, match_date=map_day(0))
        silver.kill(round_num, start + 100, killer, victim, weapon, match_id=10, match_date=map_day(0),
                    round_start_tick=start)
    silver.add_map(99, 1, match_date=map_day(2))
    for round_num, (killer, victim) in enumerate([(205, 101), (204, 102), (203, 103)] * 5, start=1):
        start = 1000 * round_num
        silver.add_round(99, 1, round_num, start=start, end=start + 500, match_date=map_day(2))
        silver.kill(round_num, start + 100, killer, victim, "AK-47", match_id=99, match_date=map_day(2),
                    round_start_tick=start)
    silver.rejected.append({"match_id": 99, "map_partition": 1, "match_date": map_day(2),
                            "rejection_reason": "blank_clan_identity"})

    changed = pipeline.run(make_config(tmp_path), sources(silver, version="2"))

    drop = ["data_snapshot"]
    assert changed.ranking.drop(drop).equals(baseline.ranking.drop(drop))


# ------------------------------------------------------------------ warm start and outputs


def test_dates_after_the_first_are_warm_started_and_agree_with_a_cold_fit(tmp_path: Path) -> None:
    silver = planted_silver()
    history = pipeline.run(make_config(tmp_path), sources(silver))
    cold = pipeline.run(make_config(tmp_path, **{"ranking.first_as_of": LAST_AS_OF.isoformat()}), sources(silver))

    assert history.fits.column("warm_started").to_pylist() == [False, True, True]
    assert history.fits.column("converged").to_pylist() == [True, True, True]
    assert history.fits.column("iterations").to_pylist()[-1] < cold.fits.column("iterations").to_pylist()[0]
    warm_last = history.ranking.filter(pc.equal(history.ranking.column("as_of"), pa.scalar(LAST_AS_OF, pa.date32())))
    np.testing.assert_allclose(np.array(warm_last.column("strength")), np.array(cold.ranking.column("strength")), atol=5e-3)
    assert listed(cold.ranking, LAST_AS_OF) == STRENGTH_ORDER


def test_outputs_carry_the_configuration_hash_and_data_snapshot(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    result = pipeline.run(config, sources(planted_silver()))

    directory = Path(config.output.experiment_location) / "runs" / config.config_hash
    assert result.output_directory == directory
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["config_hash"] == config.config_hash
    assert manifest["data_snapshot"] == result.data_snapshot
    assert manifest["config"] == config.to_dict()
    for name in ("ranking.parquet", "fits.parquet"):
        table = pq.read_table(directory / name)
        assert set(table.column("config_hash").to_pylist()) == {config.config_hash}
        assert set(table.column("data_snapshot").to_pylist()) == {result.data_snapshot}
        metadata = pq.read_schema(directory / name).metadata
        assert metadata[b"config_hash"].decode() == config.config_hash
        assert metadata[b"data_snapshot"].decode() == result.data_snapshot
    assert pq.read_table(directory / "ranking.parquet").schema.names[:len(RANKING_SCHEMA)] == RANKING_SCHEMA.names


def test_a_fit_only_change_reads_the_cache_and_writes_a_second_output(tmp_path: Path) -> None:
    silver = planted_silver()
    opened: list[int] = []
    counting = counting_sources(silver, opened)

    first = pipeline.run(make_config(tmp_path), counting)
    second = pipeline.run(make_config(tmp_path, **{"model.half_life_days": 45}), counting)

    assert (first.from_cache, second.from_cache) == (False, True)
    assert len(opened) == 1
    assert first.config_hash != second.config_hash
    assert first.output_directory != second.output_directory


def test_run_writes_only_below_the_experiment_location(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = tmp_path / "cwd"
    work.mkdir()
    monkeypatch.chdir(work)
    config = make_config(tmp_path)

    pipeline.run(config, sources(planted_silver()))

    assert list(work.iterdir()) == []
    assert {p.name for p in tmp_path.iterdir()} == {"cwd", "experiments"}
    experiments = Path(config.output.experiment_location)
    assert {p.name for p in experiments.iterdir()} == {"duel_cache", "runs"}
    assert [p.name for p in (experiments / "runs").iterdir()] == [config.config_hash]  # no staging leftovers


def test_a_date_before_any_duel_fails_with_the_date(tmp_path: Path) -> None:
    config = make_config(tmp_path, **{"ranking.first_as_of": "2026-02-01", "ranking.last_as_of": "2026-02-01"})

    with pytest.raises(pipeline.PipelineError, match="2026-02-01"):
        pipeline.run(config, sources(planted_silver()))


# ------------------------------------------------------------------ grid


def test_two_variant_grid_yields_two_outputs_and_a_comparison_table(tmp_path: Path) -> None:
    silver = planted_silver()
    opened: list[int] = []
    counting = counting_sources(silver, opened)
    config = make_config(tmp_path)

    grid = pipeline.run_grid(config, {"model.half_life_days": [60, 120]}, counting)

    assert len(opened) == 1  # both variants share one extraction
    hashes = [variant.config_hash for variant in grid.variants]
    assert len(set(hashes)) == 2
    for variant in grid.variants:
        assert (variant.output_directory / "ranking.parquet").is_file()
    table = grid.comparison.to_pydict()
    assert table["model.half_life_days"] == [60, 120]
    assert table["config_hash"] == hashes
    assert table["all_converged"] == [True, True]
    assert table["listed_players_last_as_of"] == [10, 10]
    assert table["top_player_steam_id"] == [101, 101]
    assert pq.read_table(grid.comparison_directory / "comparison.parquet").num_rows == 2


def test_parallel_variants_give_the_results_they_give_alone(tmp_path: Path) -> None:
    silver = planted_silver()
    alone = pipeline.run(make_config(tmp_path, **{"model.half_life_days": 60}), sources(silver))

    grid = pipeline.run_grid(make_config(tmp_path), {"model.half_life_days": [60, 120, 240]}, sources(silver))

    assert grid.variants[0].ranking.equals(alone.ranking)
    assert grid.variants[0].ranking.column("strength") != grid.variants[1].ranking.column("strength")


def test_grid_with_duplicate_variants_is_rejected_before_reading_data(tmp_path: Path) -> None:
    def forbidden() -> Any:
        raise AssertionError("data was read")

    refusing = de.DuelSources(forbidden, forbidden, forbidden)

    with pytest.raises(pipeline.PipelineError, match="same configuration hash"):
        pipeline.run_grid(make_config(tmp_path), {"model.half_life_days": [60, 60]}, refusing)


# ------------------------------------------------------------------ command line


@pytest.mark.parametrize("arguments", [["run"], ["grid", "--grid", "grid.yaml"], ["evaluate"]],
                         ids=lambda arguments: arguments[0])
def test_every_experiment_command_requires_a_configuration(arguments: list[str],
                                                           capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(arguments)

    assert exit_info.value.code == EXIT_INVALID_CONFIGURATION
    assert "required: --config" in capsys.readouterr().err


def write_config(path: Path, config: DuelRatingConfig, **changes: Any) -> Path:
    payload = deepcopy(config.to_dict())
    for dotted, value in changes.items():
        section, key = dotted.split(".")
        payload[section][key] = value
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")
    return path


@pytest.mark.parametrize("change", [
    pytest.param({"ranking.min_maps": 0}, id="out-of-range"),
    pytest.param({"ranking.first_as_of": "2026-05-01"}, id="first-after-last"),
    pytest.param({"model.half_life_days": "ninety"}, id="wrong-type"),
])
def test_invalid_configuration_exits_nonzero_before_credentials_or_data(
        tmp_path: Path, change: dict[str, Any], capsys: pytest.CaptureFixture[str]) -> None:
    path = write_config(tmp_path / "bad.yaml", make_config(tmp_path), **change)

    def forbidden(config: DuelRatingConfig) -> de.DuelSources:
        raise AssertionError("sources were built")

    assert main(["run", "--config", str(path)], sources_factory=forbidden) == EXIT_INVALID_CONFIGURATION
    assert next(iter(change)).split(".")[1] in capsys.readouterr().err
    assert not (tmp_path / "experiments").exists()


@pytest.mark.parametrize("old_name", [
    pytest.param({"version": 1}, id="version-1"),
    pytest.param({"model.context_features": ["attacker_blind", "alive_difference"]}, id="attacker-blind"),
    pytest.param({"model.context_features": ["helmet_difference", "alive_difference"]}, id="helmet-difference"),
])
def test_an_old_configuration_exits_2_naming_the_replacement(
        tmp_path: Path, old_name: dict[str, Any], capsys: pytest.CaptureFixture[str]) -> None:
    payload = deepcopy(make_config(tmp_path).to_dict())
    for dotted, value in old_name.items():
        section, _, key = dotted.partition(".")
        if key:
            payload[section][key] = value
        else:
            payload[section] = value
    path = tmp_path / "old.yaml"
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")

    def forbidden(config: DuelRatingConfig) -> de.DuelSources:
        raise AssertionError("sources were built")

    assert main(["run", "--config", str(path)], sources_factory=forbidden) == EXIT_INVALID_CONFIGURATION
    error = capsys.readouterr().err
    assert "blindness_difference" in error or "remove it" in error


def test_cli_run_uses_the_given_configuration_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = make_config(tmp_path)
    path = write_config(tmp_path / "environment.yaml", config)
    seen: list[DuelRatingConfig] = []

    def factory(loaded: DuelRatingConfig) -> de.DuelSources:
        seen.append(loaded)
        return sources(planted_silver())

    assert main(["run", "--config", str(path)], sources_factory=factory) == EXIT_OK

    assert seen[0].config_hash == config.config_hash
    assert f"config_hash={config.config_hash}" in capsys.readouterr().out
    assert (Path(config.output.experiment_location) / "runs" / config.config_hash / "ranking.parquet").is_file()


def test_cli_grid_writes_one_output_per_variant_and_a_comparison(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = make_config(tmp_path)
    path = write_config(tmp_path / "environment.yaml", config)
    grid = tmp_path / "grid.yaml"
    grid.write_text(yaml.safe_dump({"model.half_life_days": [60, 120]}), encoding="utf-8")

    code = main(["grid", "--config", str(path), "--grid", str(grid)],
                sources_factory=lambda loaded: sources(planted_silver()))

    assert code == EXIT_OK
    out = capsys.readouterr().out
    assert out.count("config_hash=") == 2 and "comparison=" in out
    runs = Path(config.output.experiment_location) / "runs"
    assert len(list(runs.iterdir())) == 2
    assert len(list((Path(config.output.experiment_location) / "grids").glob("*/comparison.parquet"))) == 1


def test_cli_grid_with_an_unknown_field_exits_before_building_sources(tmp_path: Path) -> None:
    path = write_config(tmp_path / "environment.yaml", make_config(tmp_path))
    grid = tmp_path / "grid.yaml"
    grid.write_text(yaml.safe_dump({"model.no_such_field": [1, 2]}), encoding="utf-8")

    def forbidden(config: DuelRatingConfig) -> de.DuelSources:
        raise AssertionError("sources were built")

    assert main(["grid", "--config", str(path), "--grid", str(grid)],
                sources_factory=forbidden) == EXIT_INVALID_CONFIGURATION


def test_cli_grid_with_dropped_post_round_kills_and_round_decided_exits_before_building_sources(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = write_config(tmp_path / "environment.yaml", make_config(tmp_path))
    grid = tmp_path / "grid.yaml"
    grid.write_text(yaml.safe_dump({"data.post_round_kills": ["keep", "drop"]}), encoding="utf-8")

    def forbidden(config: DuelRatingConfig) -> de.DuelSources:
        raise AssertionError("sources were built")

    assert main(["grid", "--config", str(path), "--grid", str(grid)],
                sources_factory=forbidden) == EXIT_INVALID_CONFIGURATION
    error = capsys.readouterr().err
    assert "model.context_features" in error and "data.post_round_kills" in error
    assert not (tmp_path / "experiments").exists()


def test_cli_without_credentials_fails_before_reading(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    for name in (*REQUIRED_VARS, de.DATABASE_USER_VARIABLE, de.DATABASE_PASSWORD_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    path = write_config(tmp_path / "environment.yaml", make_config(tmp_path))

    assert main(["run", "--config", str(path)]) == 1
    error = capsys.readouterr().err
    assert all(name in error for name in REQUIRED_VARS)
    assert not (tmp_path / "experiments").exists()


# ------------------------------------------------------------------ eligibility edges


def evidence(maps: list[tuple[int, int]], players: int = 1) -> RankingEvidence:
    """Evidence of player-maps ``(player, day)`` and no duels beyond one per map against player ``players``."""
    days = np.array([day for _, day in maps], dtype=np.int32)
    who = np.array([player for player, _ in maps], dtype=np.int32)
    ids = pa.array(range(1000, 1000 + players + 1), pa.int64())
    return RankingEvidence(who, np.full(len(maps), players, dtype=np.int32), days, who, days, ids,
                           pa.array([None] * (players + 1), pa.int32()), pa.array(["p"] * (players + 1)))


def fit_result(players: int) -> FitResult:
    strengths = np.linspace(1, 0, players + 1)
    return FitResult(strengths, np.full(players + 1, 0.1), np.zeros(0), 0.0, 0.0, 0.0, 1, True, (), 0)


def ranking_config(**changes: Any) -> Any:
    payload = deepcopy(_config().to_dict())
    payload["ranking"].update(min_maps=3, map_window_days=10, max_days_since_match=5, **changes)
    return load_config_from_mapping(payload).ranking


AS_OF = 100


@pytest.mark.parametrize(("maps", "is_listed"), [
    pytest.param([(0, 99), (0, 98), (0, 97)], True, id="exactly-the-minimum"),
    pytest.param([(0, 99), (0, 98)], False, id="one-map-short"),
    pytest.param([(0, 99), (0, 98), (0, 100)], False, id="map-on-the-as-of-day-is-not-counted"),
    pytest.param([(0, 99), (0, 98), (0, 90)], True, id="map-on-the-window-edge-counts"),
    pytest.param([(0, 99), (0, 98), (0, 89)], False, id="map-outside-the-window"),
    pytest.param([(0, 95), (0, 94), (0, 93)], True, id="last-match-on-the-recency-edge"),
    pytest.param([(0, 94), (0, 93), (0, 92)], False, id="last-match-too-old"),
])
def test_eligibility_edges(maps: list[tuple[int, int]], is_listed: bool) -> None:
    ranking = rank_players(fit_result(1), evidence(maps), ranking_config(), AS_OF)

    assert (0 in [i - 1000 for i in ranking.column("steam_id").to_pylist()]) is is_listed


def test_unrated_players_are_not_listed_and_the_empty_list_has_the_schema() -> None:
    result = fit_result(1)
    result = FitResult(np.array([np.nan, np.nan]), result.uncertainties, result.context_weights, 0.0, 0.0, 0.0, 1,
                       True, (), 0)

    ranking = rank_players(result, evidence([(0, 99), (0, 98), (0, 97)]), ranking_config(), AS_OF)

    assert ranking.num_rows == 0 and ranking.schema == RANKING_SCHEMA


def test_equal_scores_are_ordered_by_steam_id_and_display_uses_the_midpoint() -> None:
    result = FitResult(np.zeros(4), np.full(4, 0.1), np.zeros(0), 0.0, 0.0, 0.0, 1, True, (), 0)
    maps = [(player, day) for player in (2, 0, 1) for day in (99, 98, 97)]

    ranking = rank_players(result, evidence(maps, players=3), ranking_config(), AS_OF)

    assert ranking.column("steam_id").to_pylist() == [1000, 1001, 1002]
    assert ranking.column("display_score").to_pylist() == [50.0] * 3

