"""Catalog linter for the gold_v2 semantic catalog (plan M3.3/M3.4).

Validates ``gold/catalog/policies.yaml`` plus the per-target ``catalog_target``
YAMLs against the 12 catalog rules:

  R1  grain uniqueness per target
  R2  name collisions (within a target; the C3 unlabeled-`buy_type` ban is R11)
  R3  additivity flag consistent with agg (non-additive distinct-count is a
      declared first-class class, NOT a violation)
  R4  identity_policy required per measure (no linter-side default; the
      per-target ``defaults.identity_policy`` is the only allowed fallback)
  R5  ratio discipline: known filter_scope, local measures OR a declared
      cross_mart block (DD15), consistent identity_policy
  R6  maps_played = count_distinct(map_key) (N1; count(distinct map_partition)
      is banned because match_id is per-series, not per-map)
  R7  no avg-of-avg except the named C1-V1 legacy variant (N2)
  R8  exactly one rating_proxy-shaped metric catalog-wide (N5)
  R9  weapon literals only from the policies.yaml N6 enum
  R10 graduated_band is a filter key only on its owning dim (decision (a))
  R11 provenance required on the C3 dual-source dims; all provenance refs valid
  R12 folded_into / alias_of targets resolve to existing catalog atoms

Exit code 0 = clean, 1 = at least one violation. Violations are reported by
rule id + target + object name, never as bare counts.

Usage:  python gold/catalog/lint.py [--catalog-dir PATH]
Deps:   stdlib + PyYAML (gold/requirements.txt).
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable

import yaml

DEFAULT_CATALOG_DIR = Path(__file__).resolve().parent

# ---------------------------------------------------------------------------
# Named constants (config-driven rule: every literal here carries a rationale).
# ---------------------------------------------------------------------------

# R3: the declared additivity classes and the agg values each is consistent
# with, derived from the catalog's own vocabulary:
#   additive                    — plain SUM/COUNT rollups; count_distinct_union is
#                                 the C2 killer-union-victim attempts class whose
#                                 union construction keeps it additive.
#   semi_additive               — fact_pistol_followup team atoms: additive only
#                                 after dedup to the pistol-win key.
#   non_additive                — per-row snapshots (agg none); agg sum is allowed
#                                 for opponent-relative atoms (rounds_against /
#                                 round_diff) that exist only to be summed over
#                                 un-flagged rows and must never be re-summed
#                                 across flicker-flagged maps.
#   non_additive_distinct_count — first-class distinct-count class (maps_played,
#                                 trade pair ends); explicitly NOT a violation.
#   distinct_count_at_source    — atoms pre-distincted upstream (fact_trade keys)
#                                 and stored as additive-safe sums at this grain.
ADDITIVITY_AGG_CLASSES: dict[str, frozenset[str]] = {
    "additive": frozenset({"sum", "count", "count_distinct_union"}),
    "semi_additive": frozenset({"sum", "count", "count_distinct"}),
    "non_additive": frozenset({"none", "sum"}),
    "non_additive_distinct_count": frozenset({"count_distinct"}),
    "distinct_count_at_source": frozenset({"sum"}),
}

# R6 (N1): the canonical maps-played shape. map_key is the string-concat key
# cast(match_id as varchar) || '-' || cast(map_partition as varchar); a bare
# count(distinct map_partition) under-counts because match_id is per-series.
MAPS_PLAYED_MEASURE_NAME = "maps_played"
MAP_KEY_COLUMN = "map_key"
BANNED_DISTINCT_MAP_PARTITION_COLUMN = "map_partition"

# R7 (N2): avg-of-avg expression shape for ratio-family metrics. The single
# sanctioned exception is the C1-V1 legacy pistol next-3 unweighted average,
# declared legacy-only on fact_pistol_followup.yaml so the retired-page number
# stays reconstructible for parity triage.
AVG_OF_AVG_SHAPE = re.compile(r"\bavg\b\s*(\(|over)", re.IGNORECASE)
AVG_OF_AVG_LEGACY_ALLOWLIST = frozenset({"next3_rate_avg_of_avg"})
LEGACY_STATUS_PREFIX = "legacy"

# R8 (N5): rating_proxy is declared exactly once (fact_match_player.yaml). Any
# metric whose expression references the rating_proxy constants IS a
# rating_proxy-shaped metric and must therefore be that one declaration.
RATING_PROXY_METRIC_NAME = "rating_proxy"
RATING_PROXY_CONSTANT_REFERENCES = (
    "rating_proxy_assist_weight",
    "rating_proxy_kast_weight",
    "rating_proxy_scale",
    "rating_proxy_offset",
)

# R9 (N6): policies.yaml weapon_vocabulary_n6 keys that hold weapon LITERALS.
# grenade_name_classification is deliberately excluded: those are lowercase
# LIKE patterns for the utility merge, not weapon literals.
# weapon_class_name_enum is likewise excluded: those are title-case weapon
# CLASS names, not weapon literals.
WEAPON_LITERAL_ENUM_KEYS = (
    "sniper_weapons",
    "grenade_kill_weapons",
    "kills_clean_hygiene_excluded_weapons",
    "opening_duel_excluded_weapons",
    "weapon_enum",
)

# R11 (C3): the dual-source buy-type axes. Every column carrying one of them
# must declare an explicit provenance reference, and the economy axis (column
# `buy_type`) must never be exposed under the bare label `buy_type` — the two
# axes differ by source column and NULL policy and must stay labeled apart
# (policies.yaml C3 notes). Besides the two base columns (fact_economy_round
# `buy_type`, fact_team_round `own_buy_type`), the team-round buy type is
# carried per participant: role-named own_buy_type columns on the
# player/event facts (equipment-state axis) and the economy-axis opponent.
C3_DUAL_SOURCE_COLUMNS = frozenset(
    {
        "buy_type",
        "own_buy_type",
        "opponent_buy_type",
        "opponent_own_buy_type",
        "clutch_team_own_buy_type",
        "opening_killer_own_buy_type",
        "opening_victim_own_buy_type",
        "trade_killer_own_buy_type",
        "original_killer_own_buy_type",
    }
)
UNLABELED_BUY_TYPE_LABEL = "buy_type"

# DD15: keys a declared cross-mart ratio must populate.
CROSS_MART_REQUIRED_KEYS = ("join_target", "join_keys", "shared_scope")


# ---------------------------------------------------------------------------
# Data model + loading.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Violation:
    rule_id: str
    target: str
    object_name: str
    message: str

    def render(self) -> str:
        return f"[{self.rule_id}] {self.target} :: {self.object_name}: {self.message}"


@dataclass(frozen=True)
class TargetDoc:
    name: str
    path: Path
    doc: dict[str, Any]

    @property
    def dimensions(self) -> list[dict[str, Any]]:
        return self.doc.get("dimensions") or []

    @property
    def measures(self) -> list[dict[str, Any]]:
        return self.doc.get("measures") or []

    @property
    def metrics(self) -> list[dict[str, Any]]:
        return self.doc.get("metrics") or []

    @property
    def default_identity_policy(self) -> str | None:
        defaults = self.doc.get("defaults") or {}
        return defaults.get("identity_policy")


def load_catalog(catalog_dir: Path) -> tuple[dict[str, Any], list[TargetDoc]]:
    """Load policies.yaml and every catalog_target YAML under catalog_dir."""
    policies: dict[str, Any] | None = None
    targets: list[TargetDoc] = []
    for path in sorted(catalog_dir.glob("*.yaml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(doc, dict):
            continue
        kind = doc.get("kind")
        if kind == "catalog_policies":
            if policies is not None:
                raise ValueError(f"multiple catalog_policies files under {catalog_dir}")
            policies = doc
        elif kind == "catalog_target":
            name = (doc.get("target") or {}).get("name") or path.stem
            targets.append(TargetDoc(name=name, path=path, doc=doc))
    if policies is None:
        raise FileNotFoundError(f"no catalog_policies YAML under {catalog_dir}")
    return policies, targets


# ---------------------------------------------------------------------------
# Small shared helpers.
# ---------------------------------------------------------------------------


def _duplicates(names: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    dupes: list[str] = []
    for name in names:
        if name in seen and name not in dupes:
            dupes.append(name)
        seen.add(name)
    return dupes


def _measure_names(target: TargetDoc) -> set[str]:
    return {m.get("name") for m in target.measures if m.get("name")}


def _resolved_measure_policy(measure: dict[str, Any], target: TargetDoc) -> str | None:
    return measure.get("identity_policy") or target.default_identity_policy


# ---------------------------------------------------------------------------
# Rules. Each returns Violations; ids are stable and matched by the tests.
# ---------------------------------------------------------------------------


def check_r1_grain_uniqueness(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    violations: list[Violation] = []
    for name in _duplicates(t.name for t in targets):
        violations.append(Violation("R1", name, "target", "duplicate target name in the catalog"))
    for target in targets:
        grain = target.doc.get("grain") or {}
        key_columns = grain.get("key_columns")
        if not key_columns:
            violations.append(Violation("R1", target.name, "grain", "grain.key_columns missing or empty"))
            continue
        for column in _duplicates(key_columns):
            violations.append(
                Violation("R1", target.name, "grain", f"duplicate grain key column '{column}'")
            )
    return violations


def check_r2_name_collisions(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    violations: list[Violation] = []
    for target in targets:
        for section, entries in (
            ("dimension", target.dimensions),
            ("measure", target.measures),
            ("metric", target.metrics),
        ):
            for name in _duplicates(e.get("name") for e in entries if e.get("name")):
                violations.append(
                    Violation("R2", target.name, name, f"duplicate {section} name within the target")
                )
        shared = _measure_names(target) & {m.get("name") for m in target.metrics if m.get("name")}
        for name in sorted(shared):
            violations.append(
                Violation(
                    "R2",
                    target.name,
                    name,
                    "name shared between a measure and a metric; the two namespaces must stay distinct",
                )
            )
    return violations


def check_r3_additivity_agg_consistency(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    violations: list[Violation] = []
    for target in targets:
        for measure in target.measures:
            name = measure.get("name", "<unnamed>")
            additivity = measure.get("additivity")
            agg = measure.get("agg")
            allowed_aggs = ADDITIVITY_AGG_CLASSES.get(additivity)
            if allowed_aggs is None:
                violations.append(
                    Violation(
                        "R3",
                        target.name,
                        name,
                        f"unknown additivity class '{additivity}'; declared classes: "
                        + ", ".join(sorted(ADDITIVITY_AGG_CLASSES)),
                    )
                )
            elif agg not in allowed_aggs:
                violations.append(
                    Violation(
                        "R3",
                        target.name,
                        name,
                        f"agg '{agg}' is inconsistent with additivity '{additivity}'",
                    )
                )
    return violations


def check_r4_identity_policy_required(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    known_policies = set((policies.get("identity_policies") or {}).keys())
    violations: list[Violation] = []
    for target in targets:
        default = target.default_identity_policy
        if default is not None and default not in known_policies:
            violations.append(
                Violation(
                    "R4", target.name, "defaults.identity_policy",
                    f"unknown identity_policy '{default}' (not declared in policies.yaml)",
                )
            )
        for measure in target.measures:
            name = measure.get("name", "<unnamed>")
            policy = _resolved_measure_policy(measure, target)
            if policy is None:
                violations.append(
                    Violation(
                        "R4",
                        target.name,
                        name,
                        "measure has no identity_policy and the target declares no "
                        "defaults.identity_policy; identity_policy is required per measure (no default)",
                    )
                )
            elif policy not in known_policies:
                violations.append(
                    Violation(
                        "R4", target.name, name,
                        f"unknown identity_policy '{policy}' (not declared in policies.yaml)",
                    )
                )
    return violations


def check_r5_ratio_discipline(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    known_scopes = set((policies.get("filter_scopes") or {}).keys())
    known_policies = set((policies.get("identity_policies") or {}).keys())
    known_targets = {t.name for t in targets}
    violations: list[Violation] = []
    for target in targets:
        local_measures = _measure_names(target)
        for metric in target.metrics:
            metric_name = metric.get("name", "<unnamed>")
            scope = metric.get("filter_scope")
            if scope is not None and scope not in known_scopes:
                violations.append(
                    Violation(
                        "R5", target.name, metric_name,
                        f"unknown filter_scope '{scope}' (not declared in policies.yaml)",
                    )
                )
            if metric.get("family") != "ratio":
                continue
            cross_mart = metric.get("cross_mart")
            referenced = [m for m in (metric.get("measures") or [])]
            non_local = [m for m in referenced if m not in local_measures]
            if cross_mart is None:
                for measure_name in non_local:
                    violations.append(
                        Violation(
                            "R5",
                            target.name,
                            metric_name,
                            f"references measure '{measure_name}' not declared on this target; "
                            "a cross-mart ratio must declare a cross_mart block (DD15)",
                        )
                    )
            else:
                for key in CROSS_MART_REQUIRED_KEYS:
                    if not cross_mart.get(key):
                        violations.append(
                            Violation(
                                "R5", target.name, metric_name,
                                f"cross_mart block missing '{key}' (DD15 shared contract scope)",
                            )
                        )
                join_target = cross_mart.get("join_target")
                if join_target and join_target not in known_targets:
                    violations.append(
                        Violation(
                            "R5", target.name, metric_name,
                            f"cross_mart join_target '{join_target}' is not a catalog target",
                        )
                    )
            metric_policy = metric.get("identity_policy")
            if metric_policy is not None and metric_policy not in known_policies:
                violations.append(
                    Violation(
                        "R5", target.name, metric_name,
                        f"unknown identity_policy '{metric_policy}' (not declared in policies.yaml)",
                    )
                )
            measures_by_name = {m.get("name"): m for m in target.measures}
            local_refs = [measures_by_name[m] for m in referenced if m in measures_by_name]
            if metric_policy is not None:
                for measure in local_refs:
                    resolved = _resolved_measure_policy(measure, target)
                    if resolved is not None and resolved != metric_policy:
                        violations.append(
                            Violation(
                                "R5",
                                target.name,
                                metric_name,
                                f"ratio identity_policy '{metric_policy}' differs from measure "
                                f"'{measure.get('name')}' policy '{resolved}'; numerator and "
                                "denominator must share one identity policy",
                            )
                        )
            else:
                explicit = {
                    m["identity_policy"] for m in local_refs if m.get("identity_policy")
                }
                if len(explicit) > 1:
                    violations.append(
                        Violation(
                            "R5",
                            target.name,
                            metric_name,
                            "ratio references measures with conflicting explicit identity_policies "
                            + "(" + ", ".join(sorted(explicit)) + ") and declares no metric-level policy",
                        )
                    )
    return violations


def check_r6_maps_played_n1(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    violations: list[Violation] = []
    for target in targets:
        for measure in target.measures:
            name = measure.get("name", "<unnamed>")
            if name == MAPS_PLAYED_MEASURE_NAME:
                if measure.get("agg") != "count_distinct" or measure.get("column") != MAP_KEY_COLUMN:
                    violations.append(
                        Violation(
                            "R6",
                            target.name,
                            name,
                            "maps_played must be count_distinct(map_key) — the N1 string-concat key "
                            "over (match_id, map_partition) materialized by the mart",
                        )
                    )
            if (
                measure.get("agg") == "count_distinct"
                and measure.get("column") == BANNED_DISTINCT_MAP_PARTITION_COLUMN
            ):
                violations.append(
                    Violation(
                        "R6",
                        target.name,
                        name,
                        "count(distinct map_partition) is banned (N1): match_id is per-series, "
                        "not per-map; use the map_key concat column",
                    )
                )
    return violations


def check_r7_no_avg_of_avg(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    violations: list[Violation] = []
    for target in targets:
        for metric in target.metrics:
            name = metric.get("name", "<unnamed>")
            if metric.get("family") != "ratio":
                continue
            expression = metric.get("expression") or ""
            if not AVG_OF_AVG_SHAPE.search(expression):
                continue
            if name in AVG_OF_AVG_LEGACY_ALLOWLIST:
                status = metric.get("status") or ""
                if not status.startswith(LEGACY_STATUS_PREFIX):
                    violations.append(
                        Violation(
                            "R7",
                            target.name,
                            name,
                            "the named C1-V1 avg-of-avg exception must be declared legacy-only",
                        )
                    )
                continue
            violations.append(
                Violation(
                    "R7",
                    target.name,
                    name,
                    "avg-of-avg ratio shape is banned (N2); ratios are SUM-of-atoms / "
                    "NULLIF(SUM-of-atoms, 0) over identical populations",
                )
            )
    return violations


def check_r8_single_rating_proxy(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    violations: list[Violation] = []
    declarations: list[tuple[str, str]] = []  # (target, metric name)
    for target in targets:
        for metric in target.metrics:
            name = metric.get("name", "<unnamed>")
            expression = metric.get("expression") or ""
            references_constants = any(
                const in expression for const in RATING_PROXY_CONSTANT_REFERENCES
            )
            if name == RATING_PROXY_METRIC_NAME:
                declarations.append((target.name, name))
            elif references_constants:
                violations.append(
                    Violation(
                        "R8",
                        target.name,
                        name,
                        "expression is rating_proxy-shaped (references the N5 constants) but is "
                        "not the single catalog rating_proxy declaration",
                    )
                )
    if not declarations:
        violations.append(
            Violation(
                "R8", "<catalog>", RATING_PROXY_METRIC_NAME,
                "no rating_proxy metric declared; exactly one must exist catalog-wide (N5)",
            )
        )
    for target_name, metric_name in declarations[1:]:
        violations.append(
            Violation(
                "R8",
                target_name,
                metric_name,
                "second rating_proxy declaration; N5 allows exactly one catalog-wide",
            )
        )
    return violations


def _weapon_literal_enum(policies: dict[str, Any]) -> set[str]:
    vocabulary = (policies.get("conventions") or {}).get("weapon_vocabulary_n6") or {}
    literals: set[str] = set()
    for key in WEAPON_LITERAL_ENUM_KEYS:
        literals.update(vocabulary.get(key) or [])
    return literals


def check_r9_weapon_literals(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    enum = _weapon_literal_enum(policies)
    violations: list[Violation] = []
    for target in targets:
        for dimension in target.dimensions:
            name = dimension.get("name", "<unnamed>")
            column = dimension.get("column") or ""
            if "weapon" not in name.lower() and "weapon" not in column.lower():
                continue
            for value in dimension.get("values") or []:
                if value not in enum:
                    violations.append(
                        Violation(
                            "R9",
                            target.name,
                            name,
                            f"weapon literal '{value}' is not in the catalog weapon enum "
                            "(policies.yaml weapon_vocabulary_n6)",
                        )
                    )
    return violations


def check_r10_graduated_band_not_filter_key(
    policies: dict[str, Any], targets: list[TargetDoc]
) -> list[Violation]:
    """A graduated_band is an as-of descriptive attribute; it is a filter key
    ONLY on the dim that owns it (locked decision (a)).

    The band's policies.yaml definition opts in with ``filter_key_allowed: true``
    and names the owning dim in ``source_relation``, which must resolve to a
    catalog target. A band dimension may then declare ``filter_key_allowed: true``
    only on that target; on every other target (the facts carry the band baked at
    build) it must stay ``false``. Filtering the owning dim means "as of the
    match date" (same-day-inclusive [valid_from, valid_to)), never "current
    tier". Shared ``filter_scopes`` apply across many targets and therefore can
    never list a band key.
    """
    band_defs = policies.get("graduated_bands") or {}
    target_names = {t.name for t in targets}
    violations: list[Violation] = []
    for band_name, band in band_defs.items():
        flag = (band or {}).get("filter_key_allowed")
        if not isinstance(flag, bool):
            violations.append(
                Violation(
                    "R10", "policies.yaml", band_name,
                    "graduated_band definition must set filter_key_allowed to true or false",
                )
            )
        elif flag and (band or {}).get("source_relation") not in target_names:
            violations.append(
                Violation(
                    "R10", "policies.yaml", band_name,
                    "graduated_band with filter_key_allowed: true must name its owning dim in "
                    "source_relation, and that dim must be a catalog target",
                )
            )
    for scope_name, scope in (policies.get("filter_scopes") or {}).items():
        for key in (scope or {}).get("filter_keys") or []:
            if key in band_defs:
                violations.append(
                    Violation(
                        "R10", "policies.yaml", scope_name,
                        f"filter_scope includes graduated_band '{key}' as a filter key",
                    )
                )
    for target in targets:
        for dimension in target.dimensions:
            if dimension.get("type") != "graduated_band":
                continue
            name = dimension.get("name", "<unnamed>")
            as_of = dimension.get("as_of")
            band = band_defs.get(as_of) if as_of is not None else None
            if as_of is not None and as_of not in band_defs:
                violations.append(
                    Violation(
                        "R10", target.name, name,
                        f"as_of references unknown graduated_band '{as_of}'",
                    )
                )
            flag = dimension.get("filter_key_allowed")
            if not isinstance(flag, bool):
                violations.append(
                    Violation(
                        "R10", target.name, name,
                        "graduated_band dimension must declare filter_key_allowed explicitly",
                    )
                )
            elif flag:
                owns_band = (
                    band is not None
                    and band.get("filter_key_allowed") is True
                    and band.get("source_relation") == target.name
                )
                if not owns_band:
                    violations.append(
                        Violation(
                            "R10",
                            target.name,
                            name,
                            "graduated_band dimension may be a filter key only on the dim that "
                            "owns the band (policies.yaml graduated_bands.<band>.source_relation, "
                            "with filter_key_allowed: true); elsewhere it must declare "
                            "filter_key_allowed: false (a band is an as-of descriptive attribute)",
                        )
                    )
    return violations


def check_r11_dual_source_provenance(policies: dict[str, Any], targets: list[TargetDoc]) -> list[Violation]:
    provenance_defs = policies.get("provenance") or {}
    known_provenance = set(provenance_defs.keys())
    target_names = {t.name for t in targets}
    violations: list[Violation] = []
    for key, definition in provenance_defs.items():
        source_relation = (definition or {}).get("source_relation")
        if source_relation is not None and source_relation not in target_names:
            violations.append(
                Violation(
                    "R11", "policies.yaml", key,
                    f"provenance source_relation '{source_relation}' is not a catalog target",
                )
            )

    def _check_provenance_ref(target: str, object_name: str, ref: Any) -> None:
        if ref is not None and ref not in known_provenance:
            violations.append(
                Violation(
                    "R11", target, object_name,
                    f"unknown provenance '{ref}' (not declared in policies.yaml)",
                )
            )

    for target in targets:
        for dimension in target.dimensions:
            name = dimension.get("name", "<unnamed>")
            column = dimension.get("column")
            _check_provenance_ref(target.name, name, dimension.get("provenance"))
            if column in C3_DUAL_SOURCE_COLUMNS and not dimension.get("provenance"):
                violations.append(
                    Violation(
                        "R11",
                        target.name,
                        name,
                        f"C3 dual-source axis (column '{column}') must declare provenance; the two "
                        "buy-type axes differ by source column and NULL policy",
                    )
                )
            if name == UNLABELED_BUY_TYPE_LABEL and column == UNLABELED_BUY_TYPE_LABEL:
                violations.append(
                    Violation(
                        "R11",
                        target.name,
                        name,
                        "unlabeled 'buy_type' is banned (C3): the economy axis must carry a "
                        "distinguishing label (e.g. buy_type_economy)",
                    )
                )
        for measure in target.measures:
            _check_provenance_ref(
                target.name, measure.get("name", "<unnamed>"), measure.get("provenance")
            )
    return violations


def _atom_index(targets: list[TargetDoc]) -> tuple[set[str], dict[str, set[str]]]:
    """Return (dotted_atom_names, bare_name -> target_names) for all atoms."""
    dotted: set[str] = set()
    bare: dict[str, set[str]] = {}
    for target in targets:
        for section in (target.dimensions, target.measures, target.metrics):
            for entry in section:
                name = entry.get("name")
                if not name:
                    continue
                dotted.add(f"{target.name}.{name}")
                bare.setdefault(name, set()).add(target.name)
    return dotted, bare


def check_r12_annotation_references(
    policies: dict[str, Any], targets: list[TargetDoc]
) -> list[Violation]:
    """Every folded_into / alias_of reference must resolve to an existing catalog atom.

    A bare atom name is accepted only when it is unique across the catalog; the
    ``bare`` map holds name -> target_names, so a singleton set means unique.
    """
    dotted, bare = _atom_index(targets)
    violations: list[Violation] = []
    for target in targets:
        for _section, entries in (
            ("dimension", target.dimensions),
            ("measure", target.measures),
            ("metric", target.metrics),
        ):
            for entry in entries:
                for annotation_key in ("folded_into", "alias_of"):
                    raw_refs = entry.get(annotation_key)
                    if raw_refs is None:
                        continue
                    name = entry.get("name", "<unnamed>")
                    if isinstance(raw_refs, str):
                        refs = [raw_refs]
                    elif isinstance(raw_refs, list):
                        refs = raw_refs
                    else:
                        violations.append(
                            Violation(
                                "R12",
                                target.name,
                                name,
                                f"{annotation_key} must be a string or list of strings, got {type(raw_refs).__name__}",
                            )
                        )
                        continue
                    for ref in refs:
                        if not isinstance(ref, str):
                            violations.append(
                                Violation(
                                    "R12",
                                    target.name,
                                    name,
                                    f"{annotation_key} reference must be a string, got {type(ref).__name__}",
                                )
                            )
                            continue
                        is_dotted = "." in ref
                        if is_dotted:
                            resolved = ref in dotted
                        else:
                            resolved = ref in bare and len(bare[ref]) == 1
                        if not resolved:
                            if is_dotted:
                                message = f"{annotation_key} target '{ref}' does not resolve to an existing atom"
                            else:
                                targets_with_name = bare.get(ref, set())
                                if not targets_with_name:
                                    message = f"{annotation_key} target '{ref}' does not resolve to an existing atom"
                                else:
                                    message = (
                                        f"{annotation_key} bare name '{ref}' is ambiguous across targets "
                                        f"{sorted(targets_with_name)}; use dotted form 'target_name.{ref}'"
                                    )
                            violations.append(
                                Violation(
                                    "R12",
                                    target.name,
                                    name,
                                    message,
                                )
                            )
    return violations


RULES: list[tuple[str, Callable[[dict[str, Any], list[TargetDoc]], list[Violation]]]] = [
    ("R1", check_r1_grain_uniqueness),
    ("R2", check_r2_name_collisions),
    ("R3", check_r3_additivity_agg_consistency),
    ("R4", check_r4_identity_policy_required),
    ("R5", check_r5_ratio_discipline),
    ("R6", check_r6_maps_played_n1),
    ("R7", check_r7_no_avg_of_avg),
    ("R8", check_r8_single_rating_proxy),
    ("R9", check_r9_weapon_literals),
    ("R10", check_r10_graduated_band_not_filter_key),
    ("R11", check_r11_dual_source_provenance),
    ("R12", check_r12_annotation_references),
]


def lint_catalog(
    policies: dict[str, Any], targets: list[TargetDoc]
) -> list[Violation]:
    violations: list[Violation] = []
    for _rule_id, check in RULES:
        violations.extend(check(policies, targets))
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lint the gold_v2 semantic catalog.")
    parser.add_argument(
        "--catalog-dir",
        type=Path,
        default=DEFAULT_CATALOG_DIR,
        help="directory holding policies.yaml + the per-target YAMLs (default: this script's directory)",
    )
    args = parser.parse_args(argv)

    policies, targets = load_catalog(args.catalog_dir)
    violations = lint_catalog(policies, targets)
    if violations:
        print(f"catalog lint FAILED ({len(violations)} violation(s)):", file=sys.stderr)
        for violation in violations:
            print("  " + violation.render(), file=sys.stderr)
        return 1
    print(
        f"catalog lint OK: {len(targets)} targets, {len(RULES)} rules, 0 violations "
        f"({args.catalog_dir})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
