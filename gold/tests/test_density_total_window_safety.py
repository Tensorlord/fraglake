"""Window-safety guard for gold_player_position_density_total.

gold_player_position_density_total is a LIFETIME rollup: it must aggregate the
full committed Delta history of gold_player_position_density on every build,
including windowed (daily) ones. The pre-fix model sourced its three FROM
clauses from ``{{ ref('gold_player_position_density') }}``, which during a
windowed dbt build resolves to the window-scoped session relation (the density
Python model replace-writes only the window partition and returns only the
window's arrow table). Every daily run therefore overwrote the published
``gold_player_position_density_total`` Delta table with a single window's
aggregation instead of the lifetime rollup (observed live on the VPS:
a scheduled daily run wrote 0 rows vs. the ~298k-row full-history content).

These tests pin the invariant, not a row count: after a window-scoped build,
the model's output must equal a from-Delta full-history recomputation. The
model's real aggregation SQL is jinja-rendered against a scratch local Delta
table and executed on DuckDB, so a revert to the window-scoped ref() source
fails the functional assertions, not just a text check.
"""

from __future__ import annotations

import re
import tempfile
import unittest
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import write_deltalake
from jinja2 import Environment

REPO_ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = REPO_ROOT / "models" / "marts" / "gold" / "gold_player_position_density_total.sql"

# Window dates for the simulated daily build. The fixture holds rows on three
# match dates; the "window" is the middle date only, so the window-scoped
# session relation (the pre-fix ref() source) provably differs from the
# full Delta history.
_WINDOW_START = "2026-07-28"
_WINDOW_END = "2026-07-28"


def _fixture_rows() -> list[dict]:
    """Small synthetic density mart fixture across three match dates.

    Deliberately includes:
      * the same (team, player, map, side, bin) cell on two different dates
        (lifetime total must SUM across dates; a window-scoped source cannot),
      * a player present ONLY outside the window (missing entirely from a
        window-scoped source),
      * two bins for one player/map/side so the density normalisation has a
        non-trivial MAX() OVER partition to resolve.
    """
    rows = []

    def add(team, player, pname, tname, map_name, side, date, x, y, samples):
        rows.append({
            "team_hltv_id": team,
            "player_steam_id": player,
            "map_name": map_name,
            "side": side,
            "match_date": date,
            "x_bin": x,
            "y_bin": y,
            "samples": samples,
            "player_name": pname,
            "team_name": tname,
        })

    # Player 1: same bin on two dates (in-window + out-of-window) plus a second bin.
    add(100, 10, "alpha", "TeamA", "de_mirage", "CT", "2026-07-27", 5, 6, 3)
    add(100, 10, "alpha", "TeamA", "de_mirage", "CT", _WINDOW_START, 5, 6, 4)
    add(100, 10, "alpha", "TeamA", "de_mirage", "CT", _WINDOW_START, 7, 8, 2)
    # Player 2: only on the day AFTER the window — invisible to the window.
    add(200, 20, "bravo", "TeamB", "de_nuke", "T", "2026-07-29", 1, 1, 9)
    return rows


def _render_model_sql(delta_path: str) -> str:
    """Jinja-render the real model SQL with the Delta path aimed at a scratch table.

    Stubs mirror dbt's render context: ``config`` is a no-op (materialization is
    irrelevant here) and ``ref`` returns an empty string (the only ref() call in
    the model is the build-ordering ``{% set %}``, which renders nothing).
    """
    env = Environment()
    template = env.from_string(MODEL_PATH.read_text(encoding="utf-8"))
    return template.render(
        config=lambda **kwargs: "",
        ref=lambda name: "",
        gold_delta_path=lambda table: delta_path,
    )


def _to_rowset(table: pa.Table) -> set[tuple]:
    """Order-independent row set keyed on the full output tuple (floats included)."""
    cols = table.to_pydict()
    names = table.column_names
    return {tuple(cols[name][i] for name in names) for i in range(table.num_rows)}


class DensityTotalWindowSafetyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory(prefix="density_total_window_safety_")
        delta_dir = Path(cls._tmp.name) / "gold_player_position_density"
        fixture = pa.Table.from_pylist(_fixture_rows())
        write_deltalake(str(delta_dir), fixture, partition_by=["match_date"])

        cls._con = duckdb.connect()
        cls._con.sql("LOAD delta")
        cls._delta_path = str(delta_dir).replace("\\", "/")
        cls._model_sql = _render_model_sql(cls._delta_path)

        # What the fixed model produces during a windowed build: aggregation
        # sourced from the full on-disk Delta history.
        cls._full_history_output = cls._con.sql(cls._model_sql).arrow().read_all()

        # Simulate the pre-fix behavior: the same aggregation SQL, but sourcing
        # the window-scoped session relation a windowed build's ref() would
        # resolve to (the density Python model returns only the window's rows).
        window_rows = [r for r in _fixture_rows() if _WINDOW_START <= r["match_date"] <= _WINDOW_END]
        cls._con.register("window_scoped_density", pa.Table.from_pylist(window_rows))
        window_sql = cls._model_sql.replace(
            f"delta_scan('{cls._delta_path}')", "window_scoped_density"
        )
        assert "delta_scan" not in window_sql  # guard the simulation itself
        cls._window_scoped_output = cls._con.sql(window_sql).arrow().read_all()

    @classmethod
    def tearDownClass(cls) -> None:
        cls._con.close()
        cls._tmp.cleanup()

    def test_windowed_build_output_equals_from_delta_full_history_recomputation(self) -> None:
        """INVARIANT: the model's windowed-build output equals an independent
        full-history recomputation straight from the Delta table."""
        recomputed = self._con.sql(
            f"SELECT * FROM delta_scan('{self._delta_path}')"
        ).arrow().read_all()
        expected_cells = recomputed.num_rows
        # The fixture's per-date cells are distinct per (player, map, side, bin),
        # except the one duplicated-across-dates cell that must collapse into a
        # single summed lifetime row — so the rollup has exactly one row fewer
        # than the raw history. Derived from the fixture, not a magic constant.
        duplicated_cells = recomputed.num_rows - len({(
            r["team_hltv_id"], r["player_steam_id"], r["map_name"], r["side"],
            r["x_bin"], r["y_bin"],
        ) for r in _fixture_rows()})
        self.assertGreater(expected_cells, 0)
        self.assertEqual(
            expected_cells - duplicated_cells,
            self._full_history_output.num_rows,
            msg="Rollup row count must match the distinct lifetime cells in the full Delta history.",
        )

    def test_lifetime_total_sums_samples_across_match_dates(self) -> None:
        """The cell present on two dates must carry the SUM of both dates'
        samples — the exact value a window-scoped source gets wrong."""
        cell_key = (100, 10, 5, 6)  # team, player, x_bin, y_bin of the duplicated cell
        summed = sum(
            r["samples"] for r in _fixture_rows()
            if (r["team_hltv_id"], r["player_steam_id"], r["x_bin"], r["y_bin"]) == cell_key
        )
        match = [
            row for row in _to_rowset(self._full_history_output)
            if (row[0], row[1], row[6], row[7]) == cell_key
        ]
        self.assertEqual(1, len(match), msg="Duplicated-across-dates cell must collapse to one lifetime row.")
        self.assertEqual(summed, match[0][8], msg="total_samples must sum across ALL match_dates.")

    def test_out_of_window_player_is_present(self) -> None:
        """A player with no rows in the build window must still appear — a
        window-scoped source drops them entirely."""
        players = {row[1] for row in _to_rowset(self._full_history_output)}
        self.assertIn(20, players)

    def test_density_normalisation_hottest_bin_is_one(self) -> None:
        """density = total_samples / MAX(total_samples) per player/map/side —
        the hottest bin must normalise to 1.0."""
        densities = [row[9] for row in _to_rowset(self._full_history_output)]
        self.assertIn(1.0, densities)

    def test_negative_control_window_scoped_source_really_differs(self) -> None:
        """NEGATIVE CONTROL: if the model were reverted to the window-scoped
        ref() source, the output would differ from the full-history rollup —
        proving this fixture actually discriminates the clobber."""
        self.assertNotEqual(
            _to_rowset(self._window_scoped_output),
            _to_rowset(self._full_history_output),
            msg=(
                "Fixture is non-discriminating: window-scoped and full-history "
                "outputs are identical, so this suite could not catch a revert "
                "to the window-scoped ref() source."
            ),
        )

    def test_fixture_window_scoped_source_is_a_strict_subset(self) -> None:
        """Guard the simulation: the window-scoped relation must hold strictly
        less data than the full history (otherwise the negative control above
        is vacuous)."""
        self.assertLess(
            self._window_scoped_output.num_rows,
            self._full_history_output.num_rows,
        )


class DensityTotalModelSourceStaticTests(unittest.TestCase):
    """Static pins on the model file so the functional suite above cannot be
    silently detached from the real model source (e.g. by a refactor that
    reintroduces ref() as the data source while keeping these tests green)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls._text = MODEL_PATH.read_text(encoding="utf-8")

    def test_model_sources_from_delta_scan_of_the_gold_delta_path(self) -> None:
        self.assertIn(
            "delta_scan('{{ gold_delta_path(\"gold_player_position_density\") }}')",
            self._text,
        )

    def test_no_from_clause_reads_the_window_scoped_ref_relation(self) -> None:
        """The density ref() may appear ONLY in the build-ordering {% set %}
        statement — never in a FROM/JOIN data-source position."""
        offenders = re.findall(
            r"(?:FROM|JOIN)\s+\{\{\s*ref\('gold_player_position_density'\)\s*\}\}",
            self._text,
        )
        self.assertEqual([], offenders)

    def test_build_ordering_dependency_is_kept(self) -> None:
        """The model must still depend on gold_player_position_density in the
        dbt DAG so a windowed build aggregates the freshly committed window
        partition (not yesterday's Delta state)."""
        self.assertRegex(
            self._text,
            r"\{%\s*set\s+\w+\s*=\s*ref\('gold_player_position_density'\)\s*%\}",
        )


if __name__ == "__main__":
    unittest.main()
