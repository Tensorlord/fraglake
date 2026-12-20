"""Approved v1 semantic metric catalog.

The catalog contains references to governed views and template identifiers only.
It intentionally does not contain executable SQL or warehouse-browsing metadata.

DEFAULT_METRICS and DEFAULT_SEMANTIC_MODELS are externalized to
packaged YAML data files under ``cs2_semantic_registry/data/registry/`` (loaded
package-relative, following the precedent set by ``prompt_data.py`` /
``evals/datasets.py``) rather than living as inline Python dict/tuple literals.
Both module-level tuples are still loaded ONCE at import time and exported by
name -- ``registry.py`` keys its cache-identity fast path on
``id(DEFAULT_METRICS)`` (see ``get_registry()``), and several test files import
the raw tuples directly (e.g. ``len(DEFAULT_METRICS) == 25``,
``DEFAULT_SEMANTIC_MODELS[0]["id"] == "player_round"``) -- both invariants hold
identically whether the tuples are built from Python literals or loaded from
YAML, since ``yaml.safe_load`` produces the same nested dict/list/str/int/bool/
None structures that ``SemanticMetricRegistry.from_raw`` already validates via
``MetricDefinition.model_validate`` / ``SemanticModel.model_validate``.

YAML authoring rule (load-bearing): every scalar value in
``data/registry/*.yaml`` MUST be a JSON-native type after ``yaml.safe_load`` --
quote any version-like (``"1"``), date-like (``"2026-03-01"``), or YAML-1.1
bool-keyword-like (``no``/``yes``/``on``/``off``/``true``/``false``) scalar so
it round-trips as a ``str`` rather than an ``int``/``float``/``bool``/
``datetime.date``. This is enforced by ``tests/test_registry_checksum_pin.py``:
the checksum computed from the loaded YAML must exactly match the ``checksum``
pinned in ``data/registry/registry.lock.json`` (a non-JSON-native scalar would
either silently shift the checksum or crash the cheap raw-dict
``_compute_default_checksum()`` cache-invalidation fast path in ``registry.py``,
which uses bare ``json.dumps`` with no ``default=`` handler).

The registry pin lives in ``data/registry/registry.lock.json``
(``registry_version`` / ``checksum`` / ``metric_count`` / ``accepted_count``),
loaded ONCE at import time by ``_load_registry_lock()`` below with the same
fail-closed boot contract as the YAML data files: a missing/corrupt/structurally
invalid lock file raises at IMPORT TIME, before any surface can serve a request.
The lock ships as package data by the same mechanism as the YAML (it sits in the
same packaged ``data/registry/`` directory). Regenerate it ONLY via the opt-in
``cs2-agent registry pin --write`` command after an intentional catalog change.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, NamedTuple

import yaml

# Bumped 2026.05.v1 -> 2026.07.v1 for the governed semantic
# (measures/metrics) layer.  Adding the optional MetricDefinition.composition
# field serializes as "composition": null for every legacy metric (no
# exclude_none in the contract base), so registry_checksum shifts for ALL
# metrics -- it feeds the cache key + provenance, so the module-level registry
# cache self-misses exactly once on first build after this change, by design.
# The version bump makes that shift intentional and auditable.  Only
# REGISTRY_VERSION is bumped here.
# Bumped 2026.07.v1 -> 2026.07.v2: adding the optional
# MetricDefinition.window field (ordered-window / last-N primitive) serializes
# as "window": null for every pre-existing metric, so registry_checksum shifts
# for ALL metrics again, for the same reason as the C3 bump above.
# Bumped 2026.07.v2 -> 2026.07.v3: adding the optional
# MetricComposition.dispersion field (dispersion primitive) and
# SemanticModel.period_keys serialize as "dispersion": null / "period_keys": []
# for every pre-existing metric/model, so registry_checksum shifts for ALL
# metrics again, for the same reason as the C3 and ordered-window bumps above.
REGISTRY_VERSION = "2026.07.v3"

# Phase 8: catalog.py now sits directly inside the extracted
# cs2_semantic_registry package with data/registry/ as package data beside it,
# so the data dir is one parent level up from this file, not two.
_DATA_DIR = Path(__file__).resolve().parent / "data" / "registry"


def _load_yaml_records(filename: str) -> tuple[dict[str, Any], ...]:
    """Load a package-relative YAML file of dict records, once at import time.

    Boot-failure contract: called only from the module-level assignments below
    (``DEFAULT_SEMANTIC_MODELS`` / ``DEFAULT_METRICS``). A missing or corrupt
    data file raises ``FileNotFoundError`` / ``yaml.YAMLError`` at IMPORT TIME.
    Invalid structure (YAML root is not a list, list contains non-dict elements,
    or list is empty) raises ``ValueError`` at IMPORT TIME -- before the API app,
    CLI, or MCP server can serve a single request. There is no silent fallback to
    an inline default.
    """
    path = _DATA_DIR / filename
    with path.open(encoding="utf-8") as handle:
        records = yaml.safe_load(handle)
    if not isinstance(records, list):
        raise ValueError(
            f"{path}: expected YAML root to be a list of dict records, "
            f"got {type(records).__name__}"
        )
    if not all(isinstance(r, dict) for r in records):
        raise ValueError(
            f"{path}: all records must be dicts, found non-dict elements"
        )
    if not records:
        raise ValueError(
            f"{path}: expected non-empty list of records"
        )
    return tuple(records)


class RegistryLock(NamedTuple):
    """The shipped registry pin, loaded from registry.lock.json.

    ``checksum`` is the MODEL-BASED registry checksum
    (``SemanticMetricRegistry.checksum``) the boot-time pin in ``registry.py``
    compares against; ``metric_count`` / ``accepted_count`` are the catalog
    cardinality invariants that let a drift be diagnosed BY NAME instead of
    through an opaque hash alone.
    """

    registry_version: str
    checksum: str
    metric_count: int
    accepted_count: int


# Path to the shipped lock file. Consumers (load_registry_lock /
# write_registry_lock) dereference this module attribute AT CALL TIME instead
# of copying the Path by value into their own local constants, so a test can
# point the CLI's verify/write paths at a tmp file by monkeypatching this name.
REGISTRY_LOCK_PATH = _DATA_DIR / "registry.lock.json"

_LOCK_STRING_FIELDS = ("registry_version", "checksum")
_LOCK_INT_FIELDS = ("metric_count", "accepted_count")


def load_registry_lock(path: Path | None = None) -> RegistryLock:
    """Load and validate the registry lock file, fail-closed.

    Same boot-failure contract as ``_load_yaml_records``: a missing file
    raises ``FileNotFoundError``, corrupt JSON raises
    ``json.JSONDecodeError``, and any structural problem (root not an object,
    missing/extra keys, wrong-typed values, a non-64-hex checksum, non-positive
    counts) raises ``ValueError``. Called once at import time for the
    module-level ``REGISTRY_LOCK`` below, and re-called by `cs2-agent
    registry pin` so the verify path reads the CURRENT file contents. There
    is no silent fallback.
    """
    resolved = path if path is not None else REGISTRY_LOCK_PATH
    with resolved.open(encoding="utf-8") as handle:
        raw = json.load(handle)
    if not isinstance(raw, dict):
        raise ValueError(
            f"{resolved}: expected JSON root to be an object, got {type(raw).__name__}"
        )
    expected_keys = {*_LOCK_STRING_FIELDS, *_LOCK_INT_FIELDS}
    if set(raw) != expected_keys:
        raise ValueError(
            f"{resolved}: expected exactly the keys {sorted(expected_keys)}, "
            f"got {sorted(raw)}"
        )
    for key in _LOCK_STRING_FIELDS:
        if not isinstance(raw[key], str):
            raise ValueError(f"{resolved}: '{key}' must be a str, got {type(raw[key]).__name__}")
    for key in _LOCK_INT_FIELDS:
        # bool is a subclass of int -- reject it explicitly so `true` cannot
        # silently satisfy a count field.
        if not isinstance(raw[key], int) or isinstance(raw[key], bool):
            raise ValueError(f"{resolved}: '{key}' must be an int, got {type(raw[key]).__name__}")
        if raw[key] < 1:
            raise ValueError(f"{resolved}: '{key}' must be positive, got {raw[key]}")
    checksum = raw["checksum"]
    if len(checksum) != 64 or any(c not in "0123456789abcdef" for c in checksum):
        raise ValueError(
            f"{resolved}: 'checksum' must be a 64-char lowercase hex sha256, got {checksum!r}"
        )
    return RegistryLock(
        registry_version=raw["registry_version"],
        checksum=checksum,
        metric_count=raw["metric_count"],
        accepted_count=raw["accepted_count"],
    )


# The shipped pin, loaded ONCE at import time. This is the
# value the container's boot-time check actually enforces -- the import-time
# load means a missing/corrupt lock fails the boot before any request is
# served, exactly like a missing/corrupt catalog YAML.
REGISTRY_LOCK: RegistryLock = load_registry_lock()


# Approved semantic models for composed metrics.  Phase-1a authors the
# first REAL model -- `player_round` over the whitelisted, per-map-identity-safe
# view `main.evidence_views.v_player_round_combat` (never raw
# gold_player_round_stats).  Every measure is an ADDITIVE round-grain primitive
# (a plain SUM of an integer/flag column, or the COUNT(*) round counter), so the
# load-time additivity + single-model gates pass and the compiler can wrap each in
# its declared aggregation.  Dimensions map user-facing names to physical columns
# (all VERIFIED present in the view SQL).  buy_type is intentionally DROPPED per
# [C8] (structurally NULL pre-2026-02-17 + ~58% post-03-17 coverage loss -> MNAR;
# deferred to a Phase-2 team_round economy model).  Each entry is a raw
# SemanticModel dict validated by SemanticMetricRegistry.from_raw.
DEFAULT_SEMANTIC_MODELS: tuple[dict[str, Any], ...] = _load_yaml_records("semantic_models.yaml")

# The full approved v1 metric catalog: 11 legacy metrics
# (player combat / opening / entrying / trading / clutching / sniping / utility
# and team pistol-follow-up / combat / economy / objective) plus the 13 + 1
# composed `player_round_combat` family metrics -- 25
# total (see test_semantic_registry.py / test_sql_compiler.py).
DEFAULT_METRICS: tuple[dict[str, Any], ...] = _load_yaml_records("metrics.yaml")

# Pinned MODEL-BASED registry checksum: registry.py's
# SemanticMetricRegistry._calculate_checksum() / `.checksum` property, which
# hashes `model_dump(mode="json")` of the VALIDATED MetricDefinition /
# SemanticModel objects (never the cheap raw-dict `_compute_default_checksum()`
# cache-invalidation fast path, which round-trips raw YAML-loaded dicts through
# bare `json.dumps` with no `default=` handler and would crash on a
# non-JSON-native scalar). `get_registry()` refuses to boot (raises
# RuntimeError) if the freshly-built default registry's checksum does not match
# this value -- guarding against an unreviewed catalog edit (including a silent
# acceptance.status flip) shipping without a conscious pin bump.
#
# The 14 player_round_combat metrics below graduated
# staged -> accepted under the R1 graduation gate: mocked eval/golden
# coverage (cs2-agent eval run --mode mocked --suite all), dual-dialect
# (Trino/DuckDB) compiled-SQL parity (test_sql_compiler.py /
# test_duckdb_governed_parity.py, workloads W09-W23), and a stable source
# view (main.evidence_views.v_player_round_combat, unchanged since the
# semantic-layer Phase-1a / Phase-1b work). Each
# metric's per-metric acceptance summary/evidence (cs2_analytics_agent/
# data/registry/metrics.yaml) cites the concrete golden case(s) and
# dual-dialect parity workload id that proves it.
# To update after an INTENTIONAL catalog change: edit the YAML file(s),
# regenerate the pin with `cs2-agent registry pin --write` (which recomputes
# checksum + metric_count + accepted_count into registry.lock.json), then
# re-run `cs2-agent eval run --mode mocked --suite all` to confirm the change
# did not silently affect eval outcomes.
#
# Re-anchored for the new `team_map` semantic model (agent-marts w1:
# agent_team_map outcome mart) + 6 new team.* metrics (team.maps_played,
# team.map_win_rate accepted; team.round_win_rate_per_map,
# team.first_half_win_rate, team.second_half_win_rate,
# team.pistol_round_win_rate staged) -- 25 -> 31 metrics, 1 -> 2 semantic
# models. A conscious, reviewed content change, confirmed via
# `cs2-agent eval run --mode mocked --suite all`.
#
# Re-anchored for the opponent-tier bridge (agent_team_rank_asof):
# added `opponent_tier` to the `team_map` semantic model's dimensions +
# allowed_filters, added `opponent_tier` to the allowed_dimensions/
# allowed_filters of team.combat_round_win_rate, team.economy_buy_
# conversion_rate, and all 6 team_map metrics, and added 1 new staged metric
# (team.map_win_rate_vs_tier) -- 31 -> 32 metrics, semantic model count
# unchanged at 2. A conscious, reviewed content change, confirmed via
# `cs2-agent eval run --mode mocked --suite all`.
#
# Re-anchored on main for the ordered-window / last-N primitive:
# new optional MetricDefinition.window field + the staged player.form_last_5
# metric -- REGISTRY_VERSION 2026.07.v1 -> 2026.07.v2.
#
# Re-anchored on main for the dispersion primitive: new optional
# MetricComposition.dispersion field + SemanticModel.period_keys + 3 new staged
# dispersion metrics (player.adr_consistency / player.kd_volatility /
# player.adr_cv) -- REGISTRY_VERSION 2026.07.v2 -> 2026.07.v3.
#
# Re-anchored for the merge of the epic
# integration branch into main. The two branches added DISJOINT metric sets --
# the 7 team.* metrics and the 4 staged player.* metrics -- so the
# merged catalog is their union: 36 metrics (25 accepted / 11 staged) over 2
# semantic models. Neither side's checksum survives the union, so this pin is
# recomputed from the merged catalog rather than taken from either parent.
# KNOWN MERGE ARTIFACT (deliberately NOT fixed here): the merged catalog splits
# the player_round grain across two source views -- the epic branch repointed 14
# player_round metrics to the governed main.agent.agent_player_round alias,
# while main's 4 window/dispersion metrics (player.form_last_5, player.adr_consistency,
# player.kd_volatility, player.adr_cv) still name
# main.evidence_views.v_player_round_combat. _require_template_compatibility
# therefore refuses any multi-metric query mixing one of those 4 metrics with a
# repointed one ("requires shared source mapping and grain") -- a
# regression neither branch could observe alone. It is dev-only: all 4 of those
# metrics are STAGED, so the production planner never sees them
# (include_staged_metrics defaults to false), and the failure is a loud
# MetricCompilationError, not a silent wrong answer. Repointing them is
# column-identical (the alias is a bare `SELECT *`) but rewrites main's golden
# SQL and DuckDB execution fixtures across 9 tests, which is a semantic change
# well beyond this merge's remit. Tracked separately; must be resolved before
# any of those 4 metrics graduates to accepted.
# REGISTRY_VERSION is deliberately NOT bumped: it tracks SCHEMA changes (a new
# optional contract field reserializes every metric -- see the C3
# bumps above), not catalog CONTENT. This merge adds only metrics, the
# same reason the epic's tasks re-anchored the pin six times without a bump. It
# stays at main's 2026.07.v3, which the merge already resolved to.
#
# The pin VALUE moved out of this module into
# ``data/registry/registry.lock.json`` (loaded above as ``REGISTRY_LOCK``).
# This name is now a READ VIEW of that lock file, kept so the frozen boot-time
# check in ``registry.py`` (``_verify_default_registry_checksum_pin``) and its
# tests keep working unchanged. NEVER edit this line or the lock file by hand:
# after an INTENTIONAL catalog change, regenerate the lock with the opt-in
# `cs2-agent registry pin --write` command (in the same commit as the YAML
# edit), then re-run `cs2-agent eval run --mode mocked --suite all` to confirm
# the change did not silently affect eval outcomes.
EXPECTED_REGISTRY_CHECKSUM = REGISTRY_LOCK.checksum
