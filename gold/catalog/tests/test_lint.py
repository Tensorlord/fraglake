"""Tests for the gold_v2 catalog linter.

Three layers:

1. The REAL catalog (gold/catalog/policies.yaml + the per-target YAMLs) must
   lint clean.
2. Negative controls: each seeded fixture under ``fixtures/`` is linted
   TOGETHER with the real catalog and must fail for its intended rule id —
   matched by name in the lint output, never as a bare nonzero exit. Because
   the baseline (real catalog) is asserted clean first, every violation in a
   fixture run is attributable to the fixture, and asserting the fired rule-id
   set equals exactly the intended rule proves the control is non-vacuous.
3. Unknown-key tolerance: a fixture containing never-seen keys must not raise
   any violation (lint.py loads raw dicts).

Runnable under both unittest (CI) and pytest (local).
"""

from __future__ import annotations

import copy
import sys
import unittest
from pathlib import Path

import yaml

CATALOG_DIR = Path(__file__).resolve().parents[1]
FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(CATALOG_DIR))

import lint  # noqa: E402

# fixture filename -> the single rule id it must trip
NEGATIVE_CONTROLS = {
    "zz_lint_fixture_undeclared_cross_mart.yaml": "R5",
    "zz_lint_fixture_avg_of_avg.yaml": "R7",
    "zz_lint_fixture_missing_identity_policy.yaml": "R4",
    "zz_lint_fixture_second_rating_proxy.yaml": "R8",
    "zz_lint_fixture_graduated_band_filter_key.yaml": "R10",
    "zz_lint_fixture_bad_fold_target.yaml": "R12",
    "zz_lint_fixture_folded_into_scalar_non_string.yaml": "R12",
    "zz_lint_fixture_folded_into_ambiguous_bare.yaml": "R12",
    "zz_lint_fixture_alias_of_nonexistent.yaml": "R12",
    "zz_lint_fixture_alias_of_ambiguous_bare.yaml": "R12",
    "zz_lint_fixture_alias_of_scalar_non_string.yaml": "R12",
}


def _load_fixture(path: Path) -> lint.TargetDoc:
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    return lint.TargetDoc(name=doc["target"]["name"], path=path, doc=doc)


class RealCatalogLintTest(unittest.TestCase):
    def test_real_catalog_is_clean(self) -> None:
        policies, targets = lint.load_catalog(CATALOG_DIR)
        violations = lint.lint_catalog(policies, targets)
        self.assertEqual(
            [],
            [v.render() for v in violations],
            "the real gold_v2 catalog must lint clean",
        )


class NegativeControlTest(unittest.TestCase):
    def test_fixtures_fail_for_their_intended_rule(self) -> None:
        policies, real_targets = lint.load_catalog(CATALOG_DIR)
        # Baseline: clean, so any violation below comes from the fixture.
        self.assertEqual([], lint.lint_catalog(policies, real_targets))
        for filename, expected_rule in NEGATIVE_CONTROLS.items():
            with self.subTest(fixture=filename, rule=expected_rule):
                fixture = _load_fixture(FIXTURES_DIR / filename)
                violations = lint.lint_catalog(policies, [*real_targets, fixture])
                fired_rules = {v.rule_id for v in violations}
                self.assertEqual(
                    {expected_rule},
                    fired_rules,
                    f"{filename} must trip exactly {expected_rule}; got: "
                    + str([v.render() for v in violations]),
                )
                self.assertTrue(
                    any(v.target == fixture.name for v in violations),
                    f"{filename}: the {expected_rule} violation must name the fixture target",
                )

    def test_all_declared_fixtures_exist(self) -> None:
        for filename in NEGATIVE_CONTROLS:
            self.assertTrue((FIXTURES_DIR / filename).is_file(), filename)


BAND_NAME = "team_tier"
BAND_DIM_TARGET = "dim_team_rank_asof"


def _r10(policies: dict, targets: list[lint.TargetDoc]) -> list[lint.Violation]:
    return lint.check_r10_graduated_band_not_filter_key(policies, targets)


def _target(targets: list[lint.TargetDoc], name: str) -> lint.TargetDoc:
    return next(t for t in targets if t.name == name)


class GraduatedBandFilterKeyAmendmentTest(unittest.TestCase):
    """WP0.3 / locked decision (a): R10 permits the as-of band as a
    filter key ONLY on the dim that owns it (policies.yaml graduated_bands
    .<band>.source_relation); everywhere else it stays banned.

    Each negative case is the real (clean) catalog with exactly one change.
    """

    def setUp(self) -> None:
        self.policies, self.targets = lint.load_catalog(CATALOG_DIR)
        self.assertEqual([], _r10(self.policies, self.targets), "baseline must be R10-clean")

    def test_band_is_filterable_on_its_owning_dim_in_the_real_catalog(self) -> None:
        # Non-vacuity of the positive case: the real dim really declares the
        # band as a filter key and the policy really allows it.
        self.assertIs(self.policies["graduated_bands"][BAND_NAME]["filter_key_allowed"], True)
        self.assertEqual(
            BAND_DIM_TARGET, self.policies["graduated_bands"][BAND_NAME]["source_relation"]
        )
        dim = _target(self.targets, BAND_DIM_TARGET)
        band_dims = [d for d in dim.dimensions if d.get("type") == "graduated_band"]
        self.assertEqual([BAND_NAME], [d["name"] for d in band_dims])
        self.assertIs(band_dims[0]["filter_key_allowed"], True)

    def test_band_stays_non_filterable_on_every_other_target(self) -> None:
        others = [
            (t.name, d["name"], d.get("filter_key_allowed"))
            for t in self.targets
            if t.name != BAND_DIM_TARGET
            for d in t.dimensions
            if d.get("type") == "graduated_band"
        ]
        self.assertTrue(others, "facts must still carry the baked band (non-vacuous)")
        self.assertEqual([False], sorted({flag for _, _, flag in others}))

    def test_band_filter_on_dim_is_rejected_when_policy_does_not_allow_it(self) -> None:
        policies = copy.deepcopy(self.policies)
        policies["graduated_bands"][BAND_NAME]["filter_key_allowed"] = False
        violations = _r10(policies, self.targets)
        self.assertEqual(
            [(BAND_DIM_TARGET, BAND_NAME)], [(v.target, v.object_name) for v in violations]
        )

    def test_band_filter_on_a_fact_is_rejected_even_though_the_policy_allows_it(self) -> None:
        targets = copy.deepcopy(self.targets)
        fact = _target(targets, "fact_team_round")
        band_dim = next(d for d in fact.dimensions if d.get("type") == "graduated_band")
        band_dim["filter_key_allowed"] = True
        violations = _r10(self.policies, targets)
        self.assertEqual(
            [("fact_team_round", BAND_NAME)], [(v.target, v.object_name) for v in violations]
        )

    def test_band_dimension_must_declare_the_flag_explicitly(self) -> None:
        targets = copy.deepcopy(self.targets)
        dim = _target(targets, BAND_DIM_TARGET)
        band_dim = next(d for d in dim.dimensions if d.get("type") == "graduated_band")
        del band_dim["filter_key_allowed"]
        violations = _r10(self.policies, targets)
        self.assertEqual([BAND_DIM_TARGET], [v.target for v in violations])

    def test_allowing_a_band_requires_a_resolvable_owning_dim(self) -> None:
        policies = copy.deepcopy(self.policies)
        policies["graduated_bands"][BAND_NAME]["source_relation"] = "no_such_dim"
        violations = _r10(policies, self.targets)
        # The policy is flagged, and the former owner no longer owns the band.
        self.assertEqual(
            [("policies.yaml", BAND_NAME), (BAND_DIM_TARGET, BAND_NAME)],
            [(v.target, v.object_name) for v in violations],
        )

    def test_band_stays_banned_from_shared_filter_scopes(self) -> None:
        policies = copy.deepcopy(self.policies)
        policies["filter_scopes"]["team_basic"]["filter_keys"].append(BAND_NAME)
        violations = _r10(policies, self.targets)
        self.assertEqual(
            [("policies.yaml", "team_basic")], [(v.target, v.object_name) for v in violations]
        )


class BandProvenanceTest(unittest.TestCase):
    """Provenance of every baked band on the facts resolves to the dim."""

    def test_fact_band_provenance_resolves_to_the_catalog_dim(self) -> None:
        policies, targets = lint.load_catalog(CATALOG_DIR)
        by_name = {t.name: t for t in targets}
        baked = [
            (t.name, d)
            for t in targets
            if t.name != BAND_DIM_TARGET
            for d in t.dimensions
            if d.get("type") == "graduated_band"
        ]
        self.assertGreaterEqual(len(baked), 4)  # fact_team_round/player_round/match_team/match_player
        for target_name, dimension in baked:
            with self.subTest(target=target_name):
                provenance = policies["provenance"][dimension["provenance"]]
                self.assertEqual(BAND_DIM_TARGET, provenance["source_relation"])
                self.assertIn(provenance["source_relation"], by_name)
                self.assertEqual(
                    provenance["source_relation"],
                    policies["graduated_bands"][dimension["as_of"]]["source_relation"],
                )

    def test_unresolvable_provenance_source_relation_is_rejected(self) -> None:
        policies, targets = lint.load_catalog(CATALOG_DIR)
        policies = copy.deepcopy(policies)
        policies["provenance"]["team_rank_asof_bake"]["source_relation"] = "no_such_dim"
        violations = lint.check_r11_dual_source_provenance(policies, targets)
        self.assertEqual(
            [("R11", "policies.yaml", "team_rank_asof_bake")],
            [(v.rule_id, v.target, v.object_name) for v in violations],
        )


class UnknownKeyToleranceTest(unittest.TestCase):
    def test_unknown_keys_do_not_cause_violations(self) -> None:
        policies, real_targets = lint.load_catalog(CATALOG_DIR)
        self.assertEqual([], lint.lint_catalog(policies, real_targets))
        fixture = _load_fixture(FIXTURES_DIR / "zz_lint_fixture_unknown_keys.yaml")
        violations = lint.lint_catalog(policies, [*real_targets, fixture])
        self.assertEqual(
            [],
            [v.render() for v in violations],
            "unknown keys anywhere in a catalog_target must be tolerated",
        )


if __name__ == "__main__":
    unittest.main()
