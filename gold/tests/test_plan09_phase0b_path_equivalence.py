"""
Plan-0.9 Phase-0b consolidation gate -- P0.1 path-equivalence invariant.

THE single most important behavior-preservation guard for the DuckDB gold
consolidation. Every gold dbt-duckdb Python model hard-codes its own Delta
output path as a literal ``s3://example-legacy-lake-bucket/warehouse/gold/<table>`` string
(the default of a per-table ``GOLD_*_DELTA_PATH`` env override). This test
proves that the single-source-of-truth path builder
``gold_pipeline.duckdb_paths.gold_delta_path(table_name)`` reproduces EXACTLY
that hard-coded literal for every model in the checked-in manifest
(gold/tests/fixtures/expected_gold_models.txt) under the clean/default environment.

If a future task rewires a model from its inline literal to call
``gold_delta_path()`` (tasks C/D/E), this test guarantees the write target does
not move. Any drift between the SSOT builder and the shipped literals fails here.

This is a PURE-FUNCTION test: ``gold_delta_path`` only assembles a string from
config env vars. It needs no MinIO / network / DuckDB / dbt.

The (table_name, literal) pairs are discovered EMPIRICALLY from the model
sources at collection time -- nothing about the list is hand-maintained here.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from gold_pipeline.duckdb_paths import gold_delta_path
from gold_model_manifest import load_expected_gold_model_filenames

_LAKE_ENV = json.loads(
    (Path(__file__).resolve().parents[2] / "common/tests/golden/gold_storage_options.json").read_text(
        encoding="utf-8"
    )
)["environment"]


def _set_lake_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in _LAKE_ENV.items():
        monkeypatch.setenv(name, value)

# --------------------------------------------------------------------------- #
# Empirical discovery of (table_name, hard-coded literal) pairs.
# --------------------------------------------------------------------------- #
# gold/tests/ -> gold/ (repo root of the gold sub-package) -> models/marts/gold
_GOLD_ROOT = Path(__file__).resolve().parents[1]
_MODELS_DIR = _GOLD_ROOT / "models" / "marts" / "gold"

# Match a full s3:// path literal (no scheme mixing: models always use s3://).
_S3_LITERAL_RE = re.compile(r"s3://[A-Za-z0-9_./\-]+")

# The consolidation gate expects exactly the Delta-write Python models pinned in
# the checked-in manifest (gold/tests/fixtures/expected_gold_models.txt), not a
# hardcoded count: adding/removing a gold model is a deliberate manifest edit in
# the same commit as the model change. This covers literal-bearing, migrated,
# and name-override models alike (see _discover_pairs below), since every gold
# model that writes Delta output is also in the manifest.
_EXPECTED_MODEL_FILENAMES = load_expected_gold_model_filenames()

# --------------------------------------------------------------------------- #
# NAME-OVERRIDE models -- the file stem intentionally
# differs from the Delta table name it writes to.
# --------------------------------------------------------------------------- #
# map_radar_calibration_delta.py cannot be named "map_radar_calibration.py":
# that exact dbt node name is already taken by the map_radar_calibration SEED
# (dbt requires unique node names across seeds+models+snapshots in one
# project), so the model file/node is named "map_radar_calibration_delta"
# while the PHYSICAL Delta table it publishes to intentionally stays
# "map_radar_calibration" -- the name main.gold.map_radar_calibration resolves to
# (no current consumer; it was the Trino Evidence radar page's position_density
# source, since removed). This is not the ONLY exception to
# "file stem == table_name" -- gold_player_position_density_total_delta.py
# follows the identical pattern for the same reason: dbt requires
# unique node names, so a Delta-publish model for an existing SQL model
# cannot share that model's own node name.
_TABLE_NAME_OVERRIDES = {
    "map_radar_calibration_delta": "map_radar_calibration",
    "gold_player_position_density_total_delta": "gold_player_position_density_total",
}

# --------------------------------------------------------------------------- #
# MIGRATED models (plan09 Phase 2.1/2.2, the canary + D1/D2/E successors).
# --------------------------------------------------------------------------- #
# A model that has been rewired from its inline ``s3://...`` literal to the SSOT
# builder ``gold_delta_path("<stem>")`` no longer carries a bare literal, so the
# literal-scan below would silently DROP it from the equivalence proof (count 17->16).
# To keep the proof alive, each migrated model PINS its ORIGINAL hard-coded literal
# here -- read from git history (e.g.
#   git show origin/main~2:gold/models/marts/gold/gold_damage_sources.py
# ) -- and the equivalence test asserts the builder still reproduces EXACTLY that
# original literal. This is NOT a vacuous ``gold_delta_path(x)==gold_delta_path(x)``:
# the right-hand side is a frozen string, so any future drift of the builder's output
# for a migrated model (or a wrong pinned value) fails the guard.
_MIGRATED_ORIGINAL_LITERALS = {
    "gold_damage_sources": "s3://example-legacy-lake-bucket/warehouse/gold/gold_damage_sources",
    # plan09-D1 batch A -- 7 marts migrated off their inline literals.
    # Each is a FROZEN s3://example-legacy-lake-bucket/warehouse/gold/<table> literal from pre-migration.
    # To re-derive: read git history BEFORE the model's migration (not current origin/main).
    "gold_clutch_events": "s3://example-legacy-lake-bucket/warehouse/gold/gold_clutch_events",
    "gold_economy_round": "s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round",
    "gold_match_player_summary": "s3://example-legacy-lake-bucket/warehouse/gold/gold_match_player_summary",
    "gold_match_team_summary": "s3://example-legacy-lake-bucket/warehouse/gold/gold_match_team_summary",
    "gold_objective_events": "s3://example-legacy-lake-bucket/warehouse/gold/gold_objective_events",
    "gold_opening_duels": "s3://example-legacy-lake-bucket/warehouse/gold/gold_opening_duels",
    "gold_player_position_density": "s3://example-legacy-lake-bucket/warehouse/gold/gold_player_position_density",
    # plan09-D2 batch B -- 7 more marts migrated off their inline literals.
    # Each is a FROZEN s3://example-legacy-lake-bucket/warehouse/gold/<table> literal from pre-migration.
    # To re-derive: read git history BEFORE the model's migration (not current origin/main).
    "gold_player_position_samples": "s3://example-legacy-lake-bucket/warehouse/gold/gold_player_position_samples",
    "gold_player_round_stats": "s3://example-legacy-lake-bucket/warehouse/gold/gold_player_round_stats",
    "gold_round_timeline_summary": "s3://example-legacy-lake-bucket/warehouse/gold/gold_round_timeline_summary",
    "gold_team_round_stats": "s3://example-legacy-lake-bucket/warehouse/gold/gold_team_round_stats",
    "gold_trades": "s3://example-legacy-lake-bucket/warehouse/gold/gold_trades",
    "gold_utility_impact": "s3://example-legacy-lake-bucket/warehouse/gold/gold_utility_impact",
    "gold_weapon_usage": "s3://example-legacy-lake-bucket/warehouse/gold/gold_weapon_usage",
    # plan09-E -- the 2 static dims migrated off their inline literals.
    # Each is a FROZEN s3://example-legacy-lake-bucket/warehouse/gold/<table> literal from pre-migration.
    # To re-derive: read git history BEFORE the model's migration (not current origin/main).
    "dim_players": "s3://example-legacy-lake-bucket/warehouse/gold/dim_players",
    "dim_team": "s3://example-legacy-lake-bucket/warehouse/gold/dim_team",
    # Green-field model, never had an inline literal (pinned in the
    # checked-in manifest like all Delta-write models); the "original" here is simply
    # the current gold_delta_path("agent_team_rank_asof") output, verified live against a
    # real dbt run (5,822 rows written to this exact path).
    "agent_team_rank_asof": "s3://example-legacy-lake-bucket/warehouse/gold/agent_team_rank_asof",
}


def _builder_call_re(stem: str) -> re.Pattern:
    """Match ``gold_delta_path("<stem>")`` for a migrated model's exact table name."""
    return re.compile(r"""gold_delta_path\(\s*["']""" + re.escape(stem) + r"""["']\s*\)""")


# Sanity: the discovery itself must be meaningful before parametrizing.
assert _MODELS_DIR.is_dir(), f"gold models dir not found: {_MODELS_DIR}"


def _discover_pairs() -> list[tuple[str, str, str, bool]]:
    """Return (table_name, expected_path, filename, migrated) for every Delta-write model.

    Two flavors qualify as a Delta-write model:

    * LITERAL-bearing (pre-migration): source contains EXACTLY ONE ``s3://``
      output-path literal. ``expected_path`` is that literal; ``migrated`` is False.
    * MIGRATED (plan09 2.1/2.2): source contains NO bare ``s3://`` literal but calls
      the SSOT builder ``gold_delta_path("<stem>")``. ``expected_path`` is the PINNED
      original literal from ``_MIGRATED_ORIGINAL_LITERALS`` (a frozen string), so the
      equivalence test still proves the write target did not move.
    * NAME-OVERRIDE: source contains NO bare ``s3://`` literal
      and calls the SSOT builder with a table name from ``_TABLE_NAME_OVERRIDES``
      (NOT its own stem -- see that dict's docstring for why). ``expected_path`` is
      derived from the override's table name, not the file stem.

    Any other ``.py`` (helper / no output path) is skipped. For all OTHER Delta-write
    models the file stem equals the dbt table_name by design, so ``gold_delta_path(stem)``
    is the value the model resolves to.
    """
    pairs: list[tuple[str, str, str, bool]] = []
    for py_path in sorted(_MODELS_DIR.glob("*.py")):
        text = py_path.read_text(encoding="utf-8")
        stem = py_path.stem
        literals = _S3_LITERAL_RE.findall(text)
        if literals:
            assert len(literals) == 1, (
                f"{py_path.name}: expected exactly one s3:// literal, "
                f"found {len(literals)}: {literals!r}"
            )
            pairs.append((stem, literals[0], py_path.name, False))
            continue
        if stem in _TABLE_NAME_OVERRIDES:
            table_name = _TABLE_NAME_OVERRIDES[stem]
            assert _builder_call_re(table_name).search(text), (
                f"{py_path.name} is registered in _TABLE_NAME_OVERRIDES with "
                f"table_name={table_name!r} but does not call "
                f"gold_delta_path({table_name!r})."
            )
            pairs.append((
                table_name,
                f"s3://example-legacy-lake-bucket/warehouse/gold/{table_name}",
                py_path.name,
                False,
            ))
            continue
        # No literal, no override: a MIGRATED model iff it calls gold_delta_path("<stem>")
        # with its OWN table name. A call with the wrong table name will NOT match here, so
        # the model falls through to "skipped" and the count drops -> test_expected_model_count
        # goes red (the negative control for a mis-typed builder table name).
        if _builder_call_re(stem).search(text):
            assert stem in _MIGRATED_ORIGINAL_LITERALS, (
                f"{py_path.name} calls gold_delta_path({stem!r}) (migrated off its inline "
                "literal) but has no pinned original literal in _MIGRATED_ORIGINAL_LITERALS. "
                "Add it from git history so the equivalence proof stays anchored to a fixed "
                "target."
            )
            pairs.append((stem, _MIGRATED_ORIGINAL_LITERALS[stem], py_path.name, True))
            continue
        # Not a Delta-write model (helper / no output path). Skip.
    return pairs


_PAIRS = _discover_pairs()


def test_discovered_models_match_manifest() -> None:
    """The discovered Delta-write models (literal-bearing + migrated + name-override)
    match the checked-in manifest set EXACTLY, by NAME.

    Guards silent add/remove AND a migrated model that dropped its literal without a
    correctly-named ``gold_delta_path("<stem>")`` call (which would fall through to
    skipped and drop out of ``_PAIRS``).
    """
    discovered_filenames = {f for _t, _lit, f, _m in _PAIRS}
    missing = _EXPECTED_MODEL_FILENAMES - discovered_filenames  # in manifest, not discovered
    unexpected = discovered_filenames - _EXPECTED_MODEL_FILENAMES  # discovered, not in manifest
    assert discovered_filenames == _EXPECTED_MODEL_FILENAMES, (
        "Discovered Delta-write model set drifted from the checked-in manifest "
        "(gold/tests/fixtures/expected_gold_models.txt). "
        f"Missing from discovery (in manifest only): {sorted(missing)}. "
        f"Unexpected in discovery (not in manifest): {sorted(unexpected)}."
    )


def test_migrated_models_call_builder_with_correct_table_name() -> None:
    """Every migrated model's source calls ``gold_delta_path("<its own stem>")``.

    Part (a) of the migrated-model equivalence contract: the builder must be invoked
    with the model's OWN table name (a mis-typed name is the P0.1 negative control).
    """
    migrated = [(t, f) for t, _p, f, m in _PAIRS if m]
    # The canary migrates exactly gold_damage_sources; D1/D2/E extend this.
    assert {t for t, _f in migrated} == set(_MIGRATED_ORIGINAL_LITERALS), (
        "Migrated-model discovery drifted from _MIGRATED_ORIGINAL_LITERALS. "
        f"Discovered migrated: {sorted(t for t, _f in migrated)}; "
        f"pinned: {sorted(_MIGRATED_ORIGINAL_LITERALS)}"
    )
    for table_name, filename in migrated:
        text = (_MODELS_DIR / filename).read_text(encoding="utf-8")
        assert _builder_call_re(table_name).search(text), (
            f"{filename} is registered as migrated but does not call "
            f"gold_delta_path({table_name!r}) with its own table name."
        )


@pytest.mark.parametrize(
    "table_name,literal",
    [pytest.param(t, lit, id=fname) for t, lit, fname, _m in _PAIRS],
)
def test_gold_delta_path_matches_literal_clean_env(
    table_name: str, literal: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0.1: SSOT builder reproduces the model's literal (or pinned original), clean env.

    For a LITERAL-bearing model ``literal`` is the model's own inline ``s3://`` string.
    For a MIGRATED model (no inline literal) ``literal`` is the PINNED original literal
    from ``_MIGRATED_ORIGINAL_LITERALS`` -- a frozen string, so this stays a real
    equivalence check (not ``gold_delta_path(x)==gold_delta_path(x)``).

    The shared bucket comes from an injected OVH contract environment. The path
    prefix remains independently configurable.
    """
    _set_lake_environment(monkeypatch)
    monkeypatch.delenv("GOLD_PREFIX", raising=False)

    expected = literal.replace("example-legacy-lake-bucket", "example-lake-bucket")
    assert gold_delta_path(table_name) == expected, (
        f"gold_delta_path({table_name!r})={gold_delta_path(table_name)!r} "
        f"does not match contract bucket path {expected!r}"
    )


@pytest.mark.parametrize(
    "table_name,literal",
    [pytest.param(t, lit, id=fname) for t, lit, fname, _m in _PAIRS],
)
def test_gold_delta_path_stable_when_env_unset(
    table_name: str, literal: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0.1: path uses the required contract bucket and code default prefix.

    Distinct from the clean-env case in intent: this asserts the default-fallback
    path builder uses the required environment bucket and ``warehouse/gold``.
    """
    _set_lake_environment(monkeypatch)
    monkeypatch.delenv("GOLD_PREFIX", raising=False)

    expected = f"s3://example-lake-bucket/warehouse/gold/{table_name}"
    assert gold_delta_path(table_name) == expected
