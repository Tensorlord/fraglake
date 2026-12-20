"""Strength history: written by ``run`` for every rated player and date, read back by ``StrengthHistory``.

The run seam uses the planted ten-player fixture of the run tests (three as-of dates, 14 days apart,
2026-03-16, 03-30, 04-13).  Expected values come from the documented rules of the format, or from the
fit's own output for the scale check; the unseen player is a steam id absent from the fixture.
"""
from __future__ import annotations

import json
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Callable

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import pipeline  # noqa: E402
from player_duel_rating.strength_history import (  # noqa: E402
    HISTORY_FILE, HISTORY_SCHEMA, StrengthHistory, StrengthHistoryError, read_strengths)
from test_player_duel_rating_extraction import A_PLAYERS, B_PLAYERS, TEAM_A, _rankings  # noqa: E402
from test_player_duel_rating_run import (  # noqa: E402
    FIRST_AS_OF, LAST_AS_OF, STRENGTH_ORDER, make_config, planted_silver, sources)

MIDDLE_AS_OF = FIRST_AS_OF + timedelta(days=14)
UNSEEN = 999_999


@pytest.fixture(scope="module")
def finished_run(tmp_path_factory: pytest.TempPathFactory) -> pipeline.VariantRun:
    return pipeline.run(make_config(tmp_path_factory.mktemp("history")), sources(planted_silver()))


@pytest.fixture
def run_copy(finished_run: pipeline.VariantRun, tmp_path: Path) -> Path:
    """A private copy of the finished run's directory that a test may damage."""
    target = tmp_path / "run"
    shutil.copytree(finished_run.output_directory, target)
    return target


def rewrite(directory: Path, change: Callable[[pa.Table], pa.Table]) -> None:
    table = pq.read_table(directory / HISTORY_FILE)
    metadata = table.schema.metadata
    pq.write_table(change(table).replace_schema_metadata(metadata), directory / HISTORY_FILE)


def replaced(table: pa.Table, name: str, values: list) -> pa.Table:
    return table.set_column(table.schema.get_field_index(name), name, pa.array(values, table.schema.field(name).type))


# ------------------------------------------------------------------ run seam


def test_run_writes_every_rated_player_for_every_date_and_lists_the_file(finished_run: pipeline.VariantRun) -> None:
    directory = finished_run.output_directory
    table = pq.read_table(directory / HISTORY_FILE)
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))

    assert HISTORY_FILE in manifest["files"]
    assert table.schema.remove_metadata().names[:len(HISTORY_SCHEMA)] == HISTORY_SCHEMA.names
    assert set(table.column("as_of").to_pylist()) == {FIRST_AS_OF, MIDDLE_AS_OF, LAST_AS_OF}
    for as_of in (FIRST_AS_OF, MIDDLE_AS_OF, LAST_AS_OF):
        rows = table.filter(pc.equal(table.column("as_of"), pa.scalar(as_of, pa.date32())))
        assert sorted(rows.column("steam_id").to_pylist()) == sorted(STRENGTH_ORDER), as_of
    assert set(table.column("config_hash").to_pylist()) == {finished_run.config_hash}
    assert set(table.column("data_snapshot").to_pylist()) == {finished_run.data_snapshot}
    metadata = pq.read_schema(directory / HISTORY_FILE).metadata
    assert metadata[b"config_hash"].decode() == finished_run.config_hash
    assert metadata[b"data_snapshot"].decode() == finished_run.data_snapshot
    assert table.equals(finished_run.strength_history)


def test_history_strengths_are_the_fit_scale_not_the_listed_anchoring(tmp_path: Path) -> None:
    """The ranking re-anchors the listed players to mean 0; the history keeps the fit's own scale.

    The weakest player (205) plays two maps only, so the fit rates them but the list (three maps minimum)
    does not.  The history then holds all ten players; for the nine listed, history minus ranking is one
    constant: the mean of those nine history values, which is not zero because the listed set is not
    symmetric around the fit's mean.
    """
    silver = planted_silver(lambda player, index: player != 205 or index < 2)
    result = pipeline.run(make_config(tmp_path), sources(silver))
    history, ranking = result.strength_history, result.ranking
    last = pa.scalar(LAST_AS_OF, pa.date32())
    h = history.filter(pc.equal(history.column("as_of"), last)).sort_by("steam_id")
    r = ranking.filter(pc.equal(ranking.column("as_of"), last)).sort_by("steam_id")
    assert 205 in h.column("steam_id").to_pylist() and 205 not in r.column("steam_id").to_pylist()
    listed_history = h.filter(pc.is_in(h.column("steam_id"), r.column("steam_id")))
    assert listed_history.column("steam_id").to_pylist() == r.column("steam_id").to_pylist()
    strength = np.array(listed_history.column("strength"))
    shift = strength - np.array(r.column("strength"))
    np.testing.assert_allclose(shift, shift[0], atol=1e-9)
    assert shift[0] == pytest.approx(strength.mean(), abs=1e-9) and abs(shift[0]) > 1e-3
    np.testing.assert_allclose(np.array(listed_history.column("uncertainty")), np.array(r.column("uncertainty")))
    np.testing.assert_array_equal(np.array(listed_history.column("duel_count")), np.array(r.column("duel_count")))


def test_players_of_an_unranked_team_carry_the_unranked_prior_flag(tmp_path: Path) -> None:
    """Only team A has a rank at the first match; team B's players use the constant ``u``."""
    silver = planted_silver()
    only_team_a = de.DuelSources(silver.connection, lambda: {t: "1" for t in de.SILVER_TABLES},
                                 lambda: _rankings([(1, date(2026, 2, 20), TEAM_A, 5)]))

    result = pipeline.run(make_config(tmp_path), only_team_a)

    flags = {row["steam_id"]: row["unranked_prior"] for row in result.strength_history.to_pylist()}
    assert flags == {**{p: False for p in A_PLAYERS}, **{p: True for p in B_PLAYERS}}


def test_unranked_flag_and_u_of_the_date(finished_run: pipeline.VariantRun) -> None:
    """Both fixture teams have a rank at the first match, so no player uses ``u``; ``u`` is the fit's."""
    history, fits = finished_run.strength_history, finished_run.fits
    assert not any(history.column("unranked_prior").to_pylist())
    for as_of, u in zip(fits.column("as_of").to_pylist(), fits.column("prior_u").to_pylist()):
        rows = history.filter(pc.equal(history.column("as_of"), pa.scalar(as_of, pa.date32())))
        assert set(rows.column("unranked_strength").to_pylist()) == {u}


# ------------------------------------------------------------------ reader


def test_a_seen_player_gets_the_fits_values_of_the_date(finished_run: pipeline.VariantRun) -> None:
    history = StrengthHistory.open(finished_run.output_directory, finished_run.config_hash)
    table = finished_run.strength_history
    row = table.filter(pc.and_(pc.equal(table.column("as_of"), pa.scalar(LAST_AS_OF, pa.date32())),
                               pc.equal(table.column("steam_id"), 101))).to_pylist()[0]

    found = history.strengths([101], LAST_AS_OF)

    assert found is not None and found.as_of == LAST_AS_OF
    (player,) = found.players
    assert (player.strength, player.uncertainty, player.duel_count, player.unranked_prior, player.seen) == (
        row["strength"], row["uncertainty"], row["duel_count"], False, True)


def test_between_dates_the_earlier_fit_answers(finished_run: pipeline.VariantRun) -> None:
    history = StrengthHistory.open(finished_run.output_directory, finished_run.config_hash)
    on_date = history.strengths(STRENGTH_ORDER, MIDDLE_AS_OF)
    between = history.strengths(STRENGTH_ORDER, MIDDLE_AS_OF + timedelta(days=13))
    after_last = history.strengths(STRENGTH_ORDER, LAST_AS_OF + timedelta(days=300))

    assert on_date is not None and between is not None and after_last is not None
    assert between == on_date and on_date.as_of == MIDDLE_AS_OF
    assert after_last.as_of == LAST_AS_OF
    assert [p.steam_id for p in on_date.players] == STRENGTH_ORDER
    assert on_date.players != after_last.players


def test_before_the_first_date_there_is_nothing(finished_run: pipeline.VariantRun) -> None:
    history = StrengthHistory.open(finished_run.output_directory, finished_run.config_hash)

    assert history.strengths([101], FIRST_AS_OF - timedelta(days=1)) is None
    assert history.strengths([101], FIRST_AS_OF) is not None
    assert history.as_of_dates == (FIRST_AS_OF, MIDDLE_AS_OF, LAST_AS_OF)


def test_an_unseen_player_gets_u_of_the_date_without_uncertainty(finished_run: pipeline.VariantRun) -> None:
    fits = finished_run.fits
    u_by_date = dict(zip(fits.column("as_of").to_pylist(), fits.column("prior_u").to_pylist()))
    history = StrengthHistory.open(finished_run.output_directory, finished_run.config_hash)

    for day in (MIDDLE_AS_OF, MIDDLE_AS_OF + timedelta(days=5)):
        found = history.strengths([UNSEEN, 101], day)
        assert found is not None
        unseen, seen = found.players
        assert (unseen.strength, unseen.uncertainty, unseen.duel_count, unseen.unranked_prior, unseen.seen) == (
            u_by_date[MIDDLE_AS_OF], None, None, None, False)
        assert found.unseen_strength == u_by_date[MIDDLE_AS_OF]
        assert seen.seen


def test_read_strengths_is_the_one_shot_form(finished_run: pipeline.VariantRun) -> None:
    once = read_strengths(finished_run.output_directory, finished_run.config_hash, [101], LAST_AS_OF)
    opened = StrengthHistory.open(finished_run.output_directory, finished_run.config_hash).strengths([101], LAST_AS_OF)

    assert once == opened


# ------------------------------------------------------------------ rejection


def test_a_foreign_hash_is_rejected(finished_run: pipeline.VariantRun) -> None:
    with pytest.raises(StrengthHistoryError, match="does not belong"):
        StrengthHistory.open(finished_run.output_directory, "0" * 64)


def test_a_history_file_of_another_run_is_rejected(tmp_path: Path) -> None:
    """Two real runs; the second one's history copied into the first one's directory is a foreign file."""
    first = pipeline.run(make_config(tmp_path / "a"), sources(planted_silver()))
    second = pipeline.run(make_config(tmp_path / "b", **{"model.half_life_days": 30}), sources(planted_silver()))
    assert first.config_hash != second.config_hash
    shutil.copy(second.output_directory / HISTORY_FILE, first.output_directory / HISTORY_FILE)

    with pytest.raises(StrengthHistoryError, match="not tagged"):
        StrengthHistory.open(first.output_directory, first.config_hash)


@pytest.mark.parametrize("damage, message", [
    ("rows_of_another_hash", "another configuration"),
    ("dropped_date", "as-of dates"),
    ("duplicated_row", "twice"),
    ("missing_strength", "non-finite"),
    ("negative_uncertainty", "negative"),
    ("other_column_type", "not a strength history"),
])
def test_a_tampered_history_is_rejected(run_copy: Path, finished_run: pipeline.VariantRun,
                                        damage: str, message: str) -> None:
    def change(table: pa.Table) -> pa.Table:
        if damage == "rows_of_another_hash":
            return replaced(table, "config_hash", ["f" * 64] * table.num_rows)
        if damage == "dropped_date":
            return table.filter(pc.not_equal(table.column("as_of"), pa.scalar(MIDDLE_AS_OF, pa.date32())))
        if damage == "duplicated_row":
            return pa.concat_tables([table, table.slice(0, 1)])
        if damage == "missing_strength":
            values = table.column("strength").to_pylist()
            values[0] = float("nan")
            return replaced(table, "strength", values)
        if damage == "negative_uncertainty":
            values = table.column("uncertainty").to_pylist()
            values[0] = -0.5
            return replaced(table, "uncertainty", values)
        return table.set_column(table.schema.get_field_index("duel_count"), "duel_count",
                                table.column("duel_count").cast(pa.float64()))

    rewrite(run_copy, change)

    with pytest.raises(StrengthHistoryError, match=message):
        StrengthHistory.open(run_copy, finished_run.config_hash)


def test_a_history_with_other_metadata_is_rejected(run_copy: Path, finished_run: pipeline.VariantRun) -> None:
    table = pq.read_table(run_copy / HISTORY_FILE)
    pq.write_table(table.replace_schema_metadata({b"config_hash": b"x" * 64, b"data_snapshot": b"s"}),
                   run_copy / HISTORY_FILE)

    with pytest.raises(StrengthHistoryError, match="not tagged"):
        StrengthHistory.open(run_copy, finished_run.config_hash)


def test_a_manifest_that_does_not_list_the_history_is_rejected(run_copy: Path,
                                                               finished_run: pipeline.VariantRun) -> None:
    manifest_path = run_copy / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["files"].remove(HISTORY_FILE)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(StrengthHistoryError, match="does not list"):
        StrengthHistory.open(run_copy, finished_run.config_hash)


def test_a_manifest_with_an_edited_configuration_is_rejected(run_copy: Path,
                                                             finished_run: pipeline.VariantRun) -> None:
    manifest_path = run_copy / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["config"]["model"]["half_life_days"] += 1
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(StrengthHistoryError, match="does not belong"):
        StrengthHistory.open(run_copy, finished_run.config_hash)


def test_a_missing_file_is_a_history_error(run_copy: Path, finished_run: pipeline.VariantRun) -> None:
    (run_copy / HISTORY_FILE).unlink()

    with pytest.raises(StrengthHistoryError, match="No readable"):
        StrengthHistory.open(run_copy, finished_run.config_hash)


def test_every_grid_variant_writes_a_history_that_reads_back_under_its_own_hash(tmp_path: Path) -> None:
    grid = pipeline.run_grid(make_config(tmp_path), {"model.half_life_days": [60, 120]}, sources(planted_silver()))

    for variant in grid.variants:
        history = StrengthHistory.open(variant.output_directory, variant.config_hash)
        assert history.as_of_dates == (FIRST_AS_OF, MIDDLE_AS_OF, LAST_AS_OF)
    first, second = grid.variants
    with pytest.raises(StrengthHistoryError):
        StrengthHistory.open(first.output_directory, second.config_hash)
    strengths = [StrengthHistory.open(v.output_directory, v.config_hash).strengths([101], LAST_AS_OF) for v in grid.variants]
    assert strengths[0] != strengths[1]
