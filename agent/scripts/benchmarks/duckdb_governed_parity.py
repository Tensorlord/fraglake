#!/usr/bin/env python3
"""DuckDB governed W01-W08 parity via Phase-C bootstrap replay.

This runner replaces the earlier 1:1 ``delta_scan``-surface / materialized-fallback
model (which pre-dated the T3/T4 DuckDB view surface) with **Phase-C bootstrap
replay**: it replays the merged T3/T4 bootstrap manifest
(``dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json``) against a live
OVH-wired DuckDB connection (OVH_S3_* contract), then executes the governed, compiler-produced
W01-W08 metric SQL and captures acceptance evidence.

Two gate phases (see ``evaluate_gate``):

1. DuckDB-side gate (runs now, no Trino):
   - window is pinned ``>= 2026-03-17`` (the event-state completeness boundary);
     an earlier window is refused (never a vacuous pass).
   - every governed workload executes with no error;
   - the populated leaderboard workloads (W01-W06) return > 0 rows
     (anti-vacuous guard: a 0-row workload provides NO value-parity evidence and
     is never scored as a pass);
   - the W08 semantic-contract summary returns all-pass.

2. Full parity gate (DEFERRED to a paired Trino maintenance window):
   PRIMARY = row-count parity + column-level value parity (incl. every
   ``max_by``-derived identity column); hash parity is SECONDARY, computed by
   ``_hash_stable`` over **tie-stable canonical** rows. Sorting alone does not
   suffice: a top-N ``ORDER BY metric_value LIMIT N`` with ties at the Nth value
   truncates an ARBITRARY subset of the tied pool, so the returned row
   *membership* (not just order) differs across runs/engines. ``_stable_tokens``
   therefore compares determined (above-boundary) rows verbatim and reduces the
   truncated boundary tie to ``(value, count)`` -- deterministic across cold
   processes while still catching any real per-column (incl. max_by) difference.
   The Trino side is produced by ``trino_governed_parity_baseline.py`` through the
   *identical* ``_json_safe_value`` / ``_stable_tokens`` / ``_hash_stable`` path
   and consumed here via ``--trino-paired-baseline``. Numeric metric cells are
   normalized to a canonical IEEE-754 float (``_canonical_cell``) before hashing
   and comparison, so the same double returned as a DuckDB DOUBLE (float) and a
   Trino DECIMAL (text) compares equal, while integers stay exact and two
   genuinely different doubles still differ.
"""
# ruff: noqa: E402,I001

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]  # agent/
SRC_ROOT = PROJECT_ROOT / "src"
REPO_ROOT = PROJECT_ROOT.parent  # cs-platform monorepo root
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))
# Extracted distributions: contracts, registry, and
# compiler all left src/ for packages/*, so a standalone run needs every
# first-party src root on sys.path (L4 imports L2/L3 at module import time).
for _pkg_src in (
    REPO_ROOT / "common" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-contracts" / "src",
    PROJECT_ROOT / "packages" / "cs2-semantic-registry" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-compiler" / "src",
):
    if str(_pkg_src) not in sys.path:
        sys.path.insert(0, str(_pkg_src))

from cs2_metric_compiler.compiler import compile_metric_query
from cs2_metric_contracts.contracts import (
    Dimension,
    FilterOperator,
    MetricFilter,
    MetricQuery,
    QueryDialect,
    SafetyClassification,
    SortDirection,
    SortSpec,
    TimeWindow,
)
from cs2_analytics_agent.query_engine import _semantic_contract_sql
from cs2_analytics_agent.settings import lake_settings_from_environment
from cs_platform_common.lake_access import LakeSettings
from cs2_analytics_agent.query_engine import (
    replay_duckdb_bootstrap_manifest_index as _replay_duckdb_bootstrap_manifest_index,
)
from cs2_semantic_registry import get_registry
from scripts.benchmarks.query_engine_benchmark_manifest import (
    METRIC_WORKLOAD_SPECS,
    build_workload_manifest,
    sha256_text,
    write_json,
)

TASK_ID = "duckdb-governed-parity"

# Bucket-relative prefix of the gold Delta tables, as carried by the committed
# bootstrap DDL (dashboards/sql/evidence_views_duckdb); reported in the summary.
GOLD_PREFIX = "warehouse/gold"

# ---------------------------------------------------------------------------
# Window pin: the governed parity window must start on/after the event-state
# completeness boundary. Before this date the silver event_states are a fallback
# (see memory: "event states unavailable pre-2026-03-17 (fallback)"), so a parity
# run over an earlier window would compare fallback-derived columns and could
# "match" without exercising the real event-state path. The harness refuses an
# earlier window rather than emit a vacuous pass.
# ---------------------------------------------------------------------------
EVENT_STATE_WINDOW_START = date(2026, 3, 17)
DEFAULT_WINDOW_START = date(2026, 3, 17)
DEFAULT_WINDOW_END = date(2026, 3, 31)

# Bootstrap layers replayed for a full W01-W08 serving surface. ``views`` is the
# evidence_views layer (W01-W04/W06/W07); the gold_powerbi + contract
# layers cover W05/W08. The gold_ml-gated layers are EXCLUDED (the
# ``warehouse/gold_ml/*`` sniper marts are not materialized locally).
BOOTSTRAP_LAYERS: tuple[str, ...] = (
    "gold",
    "views",
    # Thin agent-marts alias layer over "views".
    "agent_views",
    "gold_powerbi_base",
    "gold_powerbi_views",
    "contract_views",
)

PORTED_ROOT = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"
BOOTSTRAP_MANIFEST_PATH = PORTED_ROOT / "bootstrap_manifest.json"
# Repo-relative form for committed artifacts/reports (machine-path independent).
BOOTSTRAP_MANIFEST_REL = "dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json"

# Workloads that MUST be populated for the pinned window; a 0-row result here is a
# blocker (anti-vacuous guard), never an accepted pass. W07 is intentionally
# excluded: its per-day ``date`` dimension combined with the governed >= 100-round
# HAVING floor makes it structurally 0 in BOTH engines (matches the Trino
# baseline of 0), so it can never contribute positive value-parity evidence.
# The composed player_round_combat leaderboards (W09-W21) are unfiltered
# per-(player, team) aggregates over the event-safe window, so they MUST populate
# to give value-parity evidence. W22 is intentionally excluded: it carries a
# ``min_rounds >= 20`` sample guard, which can legitimately thin the result on a
# short window, so a 0-row W22 is not treated as a vacuous-pass blocker.
# W23 (avg_flash_duration) starts OUT of the required set (promote-after-
# live-confirmation). Like W09-W21 it is an unfiltered per-(player, team) aggregate
# over the event-safe window with NO min_rounds / COUNT HAVING guard (unlike W22),
# and flashes occur on essentially every map/round, so it SHOULD populate. But its
# physical primitive ``enemy_flash_duration_seconds`` is brand-new
# (Phase-1b) and its LIVE population for the parity window is UNVERIFIED. If W23 were
# required, a 0-row W23 would block the ENTIRE DuckDB-side gate
# (``duckdb_side_accepted=False``) and mask the status of all 22 established
# workloads on an expensive owner Trino run. Starting it OUT means a 0-row W23
# records as ``structural_zero_rows_expected`` (not a blocker) while W01-W22 still
# evaluate. The owner PROMOTES W23 into this set once they confirm the primitive
# populates live -- see the Stage-2 Trino maintenance-window runbook
# (``deferred_commands`` / docs/reports).
NON_VACUOUS_REQUIRED: tuple[str, ...] = (
    "W01",
    "W02",
    "W03",
    "W04",
    "W05",
    "W06",
    "W09",
    "W10",
    "W11",
    "W12",
    "W13",
    "W14",
    "W15",
    "W16",
    "W17",
    "W18",
    "W19",
    "W20",
    "W21",
)

# Output columns known to be ``max_by(<col>, match_datetime)``-derived identity
# columns in the source evidence_views (the tie-break-risk columns whose value
# parity the primary gate must check explicitly). Surfaced as workload dimensions.
MAX_BY_IDENTITY_COLUMNS: frozenset[str] = frozenset({"player", "team"})

# Documented Trino pilot row counts, kept ONLY as a weak local cross-check
# of DuckDB row shape. Real value/hash parity requires the paired Trino artifact.
TRINO_ROWCOUNT_REFERENCE: dict[str, int] = {
    "W01": 25,
    "W02": 100,
    "W03": 25,
    "W04": 100,
    "W05": 100,
    "W06": 100,
    "W07": 0,
    "W08": 7,
}


@dataclass(frozen=True)
class PinnedWorkload:
    """One governed workload rendered for a specific dialect + pinned window."""

    workload_id: str
    family: str
    dialect: str
    sql: str
    bind_parameters: dict[str, Any]
    sql_hash: str
    source_views: tuple[str, ...]
    limit: int
    # Output column the workload ORDER BYs on (the metric value). None for the
    # W08 semantic-contract passthrough. Used for tie-stable canonicalization: a
    # top-N ORDER BY with ties at the Nth value truncates an arbitrary subset of
    # the tied pool, so boundary membership is not deterministic across runs or
    # engines -- see ``_stable_tokens``.
    sort_key_column: str | None
    # ORDER BY direction ("DESC"/"ASC") that governs the LIMIT truncation. The
    # truncation boundary is the MIN returned value for DESC (top-N) and the MAX
    # for ASC (bottom-N); ``_stable_tokens`` fails loud on any other value.
    sort_key_direction: str | None
    # True when the workload's metric reduces to integer-domain aggregation (only
    # SUM over integer columns / SUM(1) / COUNT, plus float CONSTANTS and a single
    # final division) -- so cross-engine value comparison by exact IEEE-754
    # equality is reproducible. False flags an order-sensitive float aggregate
    # (AVG / SUM over a float cast / a bare SUM over a fractional-DOUBLE
    # physical column) whose cross-engine equality is NOT guaranteed; such a
    # workload is compared with the absolute+relative TOLERANCE path in ``_pair``.
    float_exact_safe: bool
    # True when the metric expression carries a decimal literal (e.g. ``2.0 *``)
    # that makes the metric DECIMAL-typed in Trino but DOUBLE in DuckDB. The value
    # canonicalization collapses the DECIMAL-text vs DOUBLE-float serialization of
    # the same number; this flag surfaces the type-domain difference as a warning.
    decimal_typed: bool


# ---------------------------------------------------------------------------
# Workload construction (window-pinned, per dialect)
# ---------------------------------------------------------------------------
def build_pinned_workloads(
    *,
    window_start: date,
    window_end: date,
    dialect: QueryDialect,
) -> list[PinnedWorkload]:
    """Compile the governed W01-W08 workloads with a PINNED time window.

    W01-W07 are compiled through the real registry/compiler path (governed metric
    SQL, unchanged semantics) with the METRIC_WORKLOAD_SPECS metric/dimension/limit
    definitions but with ``time_window`` overridden to the pinned parity window.
    W08 is the semantic-contract passthrough resolved for the target engine
    (``main.`` stripped for DuckDB, kept for Trino) via the SAME
    ``_semantic_contract_sql`` helper the production health check uses.
    """
    registry = get_registry()
    workload_meta = {w["id"]: w for w in build_workload_manifest()}
    workloads: list[PinnedWorkload] = []
    for spec in METRIC_WORKLOAD_SPECS:
        query = MetricQuery(
            metric_ids=list(spec["metric_ids"]),
            metric_versions={metric_id: "1" for metric_id in spec["metric_ids"]},
            dimensions=[Dimension(name=name) for name in spec["dimensions"]],
            filters=[
                MetricFilter(
                    field=item["field"],
                    operator=FilterOperator(item["operator"]),
                    value=item["value"],
                )
                for item in spec["filters"]
            ],
            time_window=TimeWindow(start=window_start, end=window_end),
            grain=spec["grain"],
            limit=spec["limit"],
            sort=[
                SortSpec(field=item["field"], direction=SortDirection(item["direction"]))
                for item in spec["sort"]
            ],
            registry_checksum=registry.checksum,
            # Pinned benchmark workloads are governed queries; classify
            # SAFE explicitly now that the contract default is fail-closed.
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        # Phase-1a composed metrics ship STAGED; the governed
        # compiler needs include_staged to render them. Accepted metrics (W01-W07)
        # carry no flag and ignore it, so their rendering is unchanged.
        compiled = compile_metric_query(
            query,
            dialect=dialect,
            include_staged_metrics=bool(spec.get("include_staged", False)),
        )
        sql = compiled.compiled_query.internal_sql.get_secret_value()
        # The LIMIT-governing sort key is carried STRUCTURALLY on the
        # compiled-query contract (populated by the compiler at render time --
        # see MetricSqlCompiler._limit_governing_sort_key) instead of being
        # re-derived here by regex-parsing the rendered SQL the compiler
        # itself just produced. Every workload compiled through THIS loop
        # (all of METRIC_WORKLOAD_SPECS: W01-W07 accepted + W09-W23 composed)
        # goes through compile_metric_query, so it always carries a
        # non-None sort key here -- W08 is the sole PinnedWorkload with
        # sort_key_column=None, and it is built separately below, OUTSIDE
        # this loop and outside the compiler entirely (a semantic-contract
        # passthrough with no metric/ORDER BY to key on).
        sort_key_column = compiled.compiled_query.sort_key_column
        sort_key_direction = compiled.compiled_query.sort_key_direction
        workloads.append(
            PinnedWorkload(
                workload_id=str(spec["id"]),
                family=str(workload_meta[spec["id"]]["family"]),
                dialect=dialect.value,
                sql=sql,
                bind_parameters=dict(compiled.compiled_query.bind_parameters),
                sql_hash=compiled.compiled_query.sql_hash,
                source_views=tuple(compiled.metric_provenance.source_views),
                limit=int(spec["limit"]),
                sort_key_column=sort_key_column,
                sort_key_direction=sort_key_direction,
                float_exact_safe=_is_float_exact_safe(sql, sort_key_column),
                decimal_typed=_is_decimal_typed(sql, sort_key_column),
            )
        )

    surface = "main.gold_powerbi.v_semantic_contract_validation_summary"
    engine = "duckdb" if dialect is QueryDialect.DUCKDB else "trino"
    w08_sql = _semantic_contract_sql(surface, engine=engine)
    workloads.append(
        PinnedWorkload(
            workload_id="W08",
            family="semantic_contract",
            dialect=dialect.value,
            sql=w08_sql,
            bind_parameters={},
            sql_hash=sha256_text(w08_sql),
            source_views=(surface,),
            limit=1000,
            sort_key_column=None,
            sort_key_direction=None,
            float_exact_safe=True,
            decimal_typed=False,
        )
    )
    return workloads


# Order-sensitive float aggregation whose cross-engine equality is NOT guaranteed
# (IEEE-754 addition is non-associative, so a different engine aggregation order
# rounds differently). SUM over integer columns / SUM(1) is exact + order-free, as
# is a float CONSTANT (e.g. ``2.0 * SUM(int)``) or a single final division, so
# those do NOT trip the flag. AVG or SUM over a float cast DO.
_FLOAT_AGG_REDFLAG = re.compile(
    r"\bAVG\s*\(|\bSTDDEV|\bVAR(IANCE|_POP|_SAMP)?\s*\(|\bCORR\s*\("
    r"|\bSUM\s*\(\s*CAST\([^)]*\bAS\s+(DOUBLE|REAL|FLOAT|DECIMAL)",
    re.IGNORECASE,
)

# Physical columns that are FRACTIONAL DOUBLEs at the source grain, so a
# bare ``SUM(<col>)`` over them is an order-sensitive float aggregation: IEEE-754
# addition is non-associative, so DuckDB and Trino accumulate the SUM in different
# orders and diverge in the last bits (unlike the integer-domain W01-W22 SUMs --
# kills / deaths / damage_dealt / round flags -- which are exact integers and stay
# bit-reproducible). ``_FLOAT_AGG_REDFLAG`` only catches SUM over an INLINE cast
# (``SUM(CAST(... AS DOUBLE))``); the compiled avg_flash_duration metric instead
# puts the cast OUTSIDE the sum (``CAST(SUM("enemy_flash_duration_seconds") AS
# DOUBLE)``), so the redflag never sees it -- this allowlist closes that gap.
#
# This is an EXPLICIT ALLOWLIST OF UNSAFE COLUMNS, deliberately NOT a dtype field
# on the registry ``Measure`` model (that would be a registry-schema change and
# mint a new REGISTRY_VERSION -- out of scope for this harness follow-up). Only a
# column KNOWN to be a fractional double is listed, so a bare ``SUM(kills)`` /
# ``SUM(damage_dealt)`` / ``SUM(1)`` can never be flipped to unsafe by this set
# (they are absent by construction); the no-false-positive regression test asserts
# every integer-domain W01-W22 workload stays ``float_exact_safe=True``.
#
# Each entry ties to its gold source column:
#   enemy_flash_duration_seconds -- projected onto v_player_round_combat from
#       gold_player_round_stats as a SUM(flash_duration_seconds)-derived DOUBLE
#       (fractional blind seconds); backs player.avg_flash_duration.
_FRACTIONAL_DOUBLE_SUM_COLUMNS: frozenset[str] = frozenset({"enemy_flash_duration_seconds"})

# ``SUM(<col>)`` (optionally quoted, whitespace-tolerant) where <col> is a known
# fractional-double physical column. Only the exact bare-column SUM is flagged, so
# an integer SUM whose argument merely *contains* one of these names as a substring
# is not caught (word-anchored via the closing paren + quote handling).
_FRACTIONAL_DOUBLE_SUM_RE = re.compile(
    r'\bSUM\s*\(\s*"?(?:'
    + "|".join(re.escape(col) for col in sorted(_FRACTIONAL_DOUBLE_SUM_COLUMNS))
    + r')"?\s*\)',
    re.IGNORECASE,
)


def _is_float_exact_safe(sql: str, sort_key_column: str | None) -> bool:
    """True when a workload's value comparison is safe under exact float equality.

    The integer-domain governed metrics reduce to integer sums (with float
    constants and a single final division), which are bit-reproducible across
    engines. Returns False when an order-sensitive float aggregate is present:

      - ``_FLOAT_AGG_REDFLAG``: AVG / STDDEV / VAR* / CORR / SUM over an INLINE cast.
      - ``_FRACTIONAL_DOUBLE_SUM_RE``: a bare ``SUM(<fractional-double-col>)``
        (cast OUTSIDE the SUM, e.g. avg_flash_duration's
        ``CAST(SUM("enemy_flash_duration_seconds") AS DOUBLE)``), which the inline-cast
        arm above cannot see.

    A False here routes the cross-engine comparison to the absolute+relative
    TOLERANCE path (``_tolerant_value_diff``) instead of exact/quantized equality.
    W08 (no metric sort) is always safe.
    """
    if sort_key_column is None:
        return True
    if _FLOAT_AGG_REDFLAG.search(sql):
        return False
    return not _FRACTIONAL_DOUBLE_SUM_RE.search(sql)


# A bare decimal literal (e.g. ``2.0``) in the metric expression. In Trino such a
# literal is DECIMAL, which promotes the whole metric to DECIMAL (serialized as
# text) while DuckDB keeps DOUBLE. The value canonicalization collapses that
# serialization difference; this pattern surfaces the type-domain difference so
# the class is caught going forward (review MINOR 3 follow-up).
_DECIMAL_LITERAL_RE = re.compile(r"\d+\.\d+")


def _metric_expression(sql: str, sort_key_column: str) -> str:
    """The SELECT expression aliased to ``sort_key_column`` (the metric value)."""
    match = re.search(
        r'\n\s*(.+?)\s+AS\s+"' + re.escape(sort_key_column) + r'"', sql
    )
    return match.group(1) if match else ""


def _is_decimal_typed(sql: str, sort_key_column: str | None) -> bool:
    """True when the metric expression carries a decimal literal (DECIMAL in Trino).

    Warning-only: the value canonicalization already makes the same double compare
    equal across a DuckDB DOUBLE and a Trino DECIMAL, but the DECIMAL vs DOUBLE
    arithmetic domains differ, so the class is flagged. W08 (no metric) is False.
    """
    if sort_key_column is None:
        return False
    return bool(_DECIMAL_LITERAL_RE.search(_metric_expression(sql, sort_key_column)))


# ---------------------------------------------------------------------------
# Phase-C bootstrap replay
# ---------------------------------------------------------------------------
def replay_bootstrap_manifest(
    connection: Any,
    *,
    lake_bucket: str,
    layers: Sequence[str] = BOOTSTRAP_LAYERS,
    manifest_path: Path = BOOTSTRAP_MANIFEST_PATH,
    ported_root: Path = PORTED_ROOT,
) -> list[dict[str, str]]:
    """Replay the T3/T4 DuckDB bootstrap manifest onto ``connection``, per file.

    Thin wrapper around ``cs2_analytics_agent.query_engine``'s
    ``replay_duckdb_bootstrap_manifest_index`` -- the SAME hardened, per-file,
    comment-aware primitive the production ``DuckDbQueryClient`` bootstrap now
    uses, so this harness and the production replay path cannot drift.
    Replaying per-file means a missing trailing ';' in one file can never merge
    into the next file's DDL, and a ';' inside a '--' comment (e.g.
    v_clutch_events.sql) is never a false statement boundary. gold_ml-gated
    entries are skipped. Signature/return shape preserved for existing callers.
    """
    return _replay_duckdb_bootstrap_manifest_index(
        connection,
        manifest_path,
        lake_bucket=lake_bucket,
        layers=layers,
        ported_root=ported_root,
    )


# ---------------------------------------------------------------------------
# Row canonicalization + sort-before-hash
# ---------------------------------------------------------------------------
def _json_safe_value(value: object) -> object:
    if value is None or isinstance(value, str | int | float | bool):
        return value
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return str(isoformat())
    return str(value)


_NUMERIC_STR_RE = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


def _as_canonical_float(value: object) -> float | None:
    """The IEEE-754 double a value represents, or None if it is not a real number.

    Recognizes Python floats and real-number STRINGS carrying a fractional or
    exponent part -- e.g. a Trino DECIMAL that arrives as text
    ``'1.9045643153526971'`` for the same double DuckDB returns as the float
    ``1.904564315352697``. Integers (counts / ids) and integer-looking strings
    return None so they stay EXACT: two distinct large integers can never be
    lossily widened into one float, so this cannot manufacture a false pass.
    Bools are not numeric here.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        return value
    if isinstance(value, int):
        return None
    if isinstance(value, str):
        stripped = value.strip()
        if ("." in stripped or "e" in stripped or "E" in stripped) and _NUMERIC_STR_RE.fullmatch(
            stripped
        ):
            try:
                return float(stripped)
            except ValueError:
                return None
    return None


# Significant figures for the SCOPED quantization applied only to DECIMAL-typed
# metrics (``quantize=True``). It collapses the ~1e-16 (last-ULP) divergence
# between Trino DECIMAL and DuckDB DOUBLE arithmetic of the SAME governed formula,
# while staying ~9 orders of magnitude tighter than any real metric difference
# (rates are ratios of small integers, so distinct values differ by >= ~1e-3).
# Integer-ratio metrics are compared WITHOUT quantization (bit-exact), so their
# tokens/hashes are byte-identical to the un-quantized path.
_QUANTIZE_SIG_FIGS = 12


def _quantize_float(value: float) -> float:
    return float(f"{value:.{_QUANTIZE_SIG_FIGS}g}")


def _canonical_cell(value: object, *, quantize: bool = False) -> object:
    """Canonicalize one JSON-safe cell: real numbers -> canonical float, else as-is.

    ``json.dumps(float(...))`` renders the shortest round-trip repr, so the same
    double from different engines/serializations produces the same token while any
    two genuinely different doubles still differ. When ``quantize`` is True (only
    for DECIMAL-typed metrics), the real value is additionally rounded to
    ``_QUANTIZE_SIG_FIGS`` significant figures so the DECIMAL/DOUBLE arithmetic
    last-ULP divergence collapses; integers/strings are never quantized.
    """
    real = _as_canonical_float(value)
    if real is None:
        return value
    return _quantize_float(real) if quantize else real


def _canonical_row(row: Mapping[str, object], *, quantize: bool = False) -> str:
    """Deterministic, key-sorted, numeric-canonical JSON string for one result row.

    Numeric metric cells are normalized to their canonical IEEE-754 float via
    ``_canonical_cell`` so a DuckDB DOUBLE (``1.904564315352697``) and a Trino
    DECIMAL text (``"1.9045643153526971"``) that are the SAME double collapse to
    one token, while integers stay exact and integer-ratio metric floats are
    unchanged (``float(x) is x`` for a float, so those tokens are byte-stable).
    ``quantize`` is applied only for DECIMAL-typed metrics (see ``_canonical_cell``).
    """
    safe = {
        str(key): _canonical_cell(_json_safe_value(value), quantize=quantize)
        for key, value in row.items()
    }
    return json.dumps(safe, sort_keys=True, separators=(",", ":"))


def _hash_rows_sorted(rows: Sequence[Mapping[str, object]]) -> str:
    """Order-insensitive FULL-ROW hash: canonicalize each row, then SORT before hash.

    Removes engine-return-order sensitivity (the governed metric SQL orders only
    by ``metric_value`` and carries no deterministic total ORDER BY). This digest
    is INFORMATIONAL: it is NOT order-stable at a truncated tie boundary -- a
    top-N ``LIMIT`` cuts an arbitrary subset of rows that tie at the Nth value, so
    the returned row *membership* (not just order) differs across runs/engines.
    Use ``_hash_stable`` for the deterministic gate/parity digest.
    """
    return sha256_text("\n".join(sorted(_canonical_row(row) for row in rows)))


def _rows_to_safe(rows: Sequence[Mapping[str, object]]) -> list[dict[str, object]]:
    return [{str(k): _json_safe_value(v) for k, v in row.items()} for row in rows]


def _stable_tokens(
    rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str | None,
    sort_key_direction: str | None,
    limit: int,
    quantize: bool = False,
) -> tuple[list[str], dict[str, Any]]:
    """Tie-stable canonical tokens for a top-N result (deterministic across runs).

    The multiset of metric VALUES in a top-N result is deterministic (the Nth
    value is well defined), but the row MEMBERSHIP at that boundary value is not
    when the tied pool exceeds the remaining slots. So:

      - rows on the determined side of the boundary value (strictly greater for a
        DESC top-N, strictly less for an ASC bottom-N) are always included and
        compared verbatim;
      - the boundary bucket is reduced to ``(sort_key=value, count=k)`` when the
        result is LIMIT-truncated (``len(rows) >= limit`` and the bucket is
        non-empty), discarding the arbitrary boundary identities;
      - when the result fit under LIMIT (nothing truncated), every row is compared
        verbatim.

    ``meta['weak_identity_evidence']`` is True when the whole result collapses to
    one boundary tie bucket (``determined_row_count == 0``): row-count + boundary
    value still agree cross-engine, but per-row identities are NOT comparable.

    Fails loud (``ValueError``) if a metric-sorted result carries a direction
    other than DESC/ASC, since the truncation boundary would be mis-derived.
    """
    safe = _rows_to_safe(rows)
    if not safe or sort_key_column is None or sort_key_column not in safe[0]:
        return sorted(_canonical_row(r, quantize=quantize) for r in safe), {
            "boundary_tie": False,
            "weak_identity_evidence": False,
        }

    def _key(value: object) -> float | None:
        real = _as_canonical_float(value)
        if real is None:
            return None
        return _quantize_float(real) if quantize else real

    # Detect the metric column's real values via _as_canonical_float so a Trino
    # DECIMAL serialized as text is recognized as numeric on the SAME footing as a
    # DuckDB DOUBLE float (else the two engines would take different code paths).
    reals = [key for r in safe if (key := _key(r.get(sort_key_column))) is not None]
    if not reals:
        return sorted(_canonical_row(r, quantize=quantize) for r in safe), {
            "boundary_tie": False,
            "weak_identity_evidence": False,
        }

    direction = (sort_key_direction or "DESC").upper()
    if direction == "DESC":
        boundary_value: float = min(reals)

        def _at_boundary(row: Mapping[str, object]) -> bool:
            value = _key(row.get(sort_key_column))
            return value is None or value <= boundary_value
    elif direction == "ASC":
        boundary_value = max(reals)

        def _at_boundary(row: Mapping[str, object]) -> bool:
            value = _key(row.get(sort_key_column))
            return value is None or value >= boundary_value
    else:  # pragma: no cover - guard against a future undirected/other sort
        raise ValueError(
            f"tie-stable canonicalization requires a DESC/ASC top-N; got {direction!r}"
        )

    above = [r for r in safe if not _at_boundary(r)]
    at = [r for r in safe if _at_boundary(r)]
    truncated = len(safe) >= limit and len(at) > 0
    tokens = sorted(_canonical_row(r, quantize=quantize) for r in above)
    if truncated:
        tokens.append(f"__BOUNDARY_TIE__:{sort_key_column}={boundary_value!r}:count={len(at)}")
    else:
        tokens.extend(sorted(_canonical_row(r, quantize=quantize) for r in at))
    return tokens, {
        "boundary_tie": truncated,
        "boundary_value": boundary_value,
        "boundary_count": len(at),
        "determined_row_count": len(above),
        # Whole result is one tie bucket -> identities not cross-engine comparable.
        "weak_identity_evidence": truncated and len(above) == 0,
    }


def _hash_stable(
    rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str | None,
    sort_key_direction: str | None,
    limit: int,
    quantize: bool = False,
) -> str:
    tokens, _ = _stable_tokens(
        rows,
        sort_key_column=sort_key_column,
        sort_key_direction=sort_key_direction,
        limit=limit,
        quantize=quantize,
    )
    return sha256_text("\n".join(tokens))


def _stable_value_diff(
    duckdb_rows: Sequence[Mapping[str, object]],
    trino_rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str | None,
    sort_key_direction: str | None,
    limit: int,
    quantize: bool = False,
) -> dict[str, Any]:
    """Tie-stable, full-column value parity (incl. every max_by identity column).

    Compares the deterministic tie-stable token sets: rows on the determined side
    of the truncated boundary are compared verbatim (so a max_by identity flip in
    a determined row is caught), and the arbitrary boundary tie is compared by
    (value, count).
    """
    duck_tok, _ = _stable_tokens(
        duckdb_rows,
        sort_key_column=sort_key_column,
        sort_key_direction=sort_key_direction,
        limit=limit,
        quantize=quantize,
    )
    trino_tok, _ = _stable_tokens(
        trino_rows,
        sort_key_column=sort_key_column,
        sort_key_direction=sort_key_direction,
        limit=limit,
        quantize=quantize,
    )
    if duck_tok == trino_tok:
        return {"value_parity": "pass", "differing_row_count": 0}
    only_duck = sorted(set(duck_tok) - set(trino_tok))
    only_trino = sorted(set(trino_tok) - set(duck_tok))
    differing_columns: set[str] = set()
    for token in (only_duck + only_trino)[:50]:
        if token.startswith("__BOUNDARY_TIE__"):
            continue
        differing_columns.update(json.loads(token).keys())
    return {
        "value_parity": "fail",
        "differing_row_count": len(only_duck) + len(only_trino),
        "duckdb_only_sample": only_duck[:5],
        "trino_only_sample": only_trino[:5],
        "differing_columns": sorted(differing_columns),
        "max_by_columns_differ": bool(differing_columns & MAX_BY_IDENTITY_COLUMNS),
    }


# ---------------------------------------------------------------------------
# Tolerance value comparison for float_exact_safe=False workloads
# ---------------------------------------------------------------------------
# Absolute+relative tolerance for cross-engine comparison of an order-sensitive
# float aggregate (``float_exact_safe=False``), e.g. SUM over the fractional-DOUBLE
# ``enemy_flash_duration_seconds`` backing avg_flash_duration. IEEE-754 addition is
# non-associative, so DuckDB and Trino accumulate a SUM of N fractional doubles in
# different orders; the worst-case accumulated rounding is ~N*eps (eps=2.22e-16).
# For N~1e5 rows that is ~2e-11 relative. ``rel_tol=1e-9`` keeps a ~50x margin over
# that worst case yet stays >= ~6 orders of magnitude TIGHTER than any real metric
# difference (durations/rates are ratios that differ by >= ~1e-3), so a genuine data
# discrepancy STILL FAILS. ``abs_tol=1e-12`` guards the near-zero regime where
# ``rel_tol*max(|a|,|b|)`` underflows below the absolute accumulation noise floor.
#
# This is SEPARATE from and LOOSER than the DECIMAL-typed ``_QUANTIZE_SIG_FIGS``
# 12-sig-fig quantize (which handles the exact-arithmetic DECIMAL-vs-DOUBLE last-ULP
# class): precedence is that a ``float_exact_safe=False`` workload takes THIS path.
_FLOAT_TOLERANCE_REL = 1e-9
_FLOAT_TOLERANCE_ABS = 1e-12


def _is_float_close(
    a: float,
    b: float,
    *,
    rel_tol: float = _FLOAT_TOLERANCE_REL,
    abs_tol: float = _FLOAT_TOLERANCE_ABS,
) -> bool:
    """math.isclose-style symmetric closeness: |a-b| <= max(rel_tol*max(|a|,|b|), abs_tol)."""
    return abs(a - b) <= max(rel_tol * max(abs(a), abs(b)), abs_tol)


def _boundary_partition(
    rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str | None,
    sort_key_direction: str | None,
    limit: int,
) -> tuple[list[dict[str, object]], list[dict[str, object]], float | None, bool]:
    """(above, at_boundary, boundary_value, truncated) split of a top-N result.

    Mirrors the determined/boundary split ``_stable_tokens`` uses (DESC boundary =
    MIN returned value, ASC = MAX), but returns the ROW lists (not tokens) so the
    tolerance comparator can pair determined rows by identity and reduce the
    arbitrary LIMIT-truncated tie to (value, count). No quantization: the tolerance
    path compares the metric with an absolute+relative tolerance, not a grid.
    """
    safe = _rows_to_safe(rows)
    reals = (
        [
            real
            for row in safe
            if (real := _as_canonical_float(row.get(sort_key_column))) is not None
        ]
        if sort_key_column is not None
        else []
    )
    if not safe or sort_key_column is None or not reals:
        return list(safe), [], None, False
    direction = (sort_key_direction or "DESC").upper()
    if direction == "DESC":
        boundary_value: float = min(reals)

        def _at_boundary(value: float | None) -> bool:
            return value is None or value <= boundary_value
    elif direction == "ASC":
        boundary_value = max(reals)

        def _at_boundary(value: float | None) -> bool:
            return value is None or value >= boundary_value
    else:  # pragma: no cover - guard against a future undirected/other sort
        raise ValueError(
            f"tolerance canonicalization requires a DESC/ASC top-N; got {direction!r}"
        )
    above = [r for r in safe if not _at_boundary(_as_canonical_float(r.get(sort_key_column)))]
    at = [r for r in safe if _at_boundary(_as_canonical_float(r.get(sort_key_column)))]
    truncated = len(safe) >= limit and len(at) > 0
    return above, at, boundary_value, truncated


def _tolerant_determined_mismatches(
    duck_rows: Sequence[Mapping[str, object]],
    trino_rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str,
    rel_tol: float,
    abs_tol: float,
) -> list[str]:
    """Identity-keyed determined-row mismatches under tolerance.

    Identity = the row's NON-metric cells (exact dimension strings), which uniquely
    key a per-(dimension) leaderboard row. A determined identity present in only one
    engine (a row-membership difference or a max_by/dimension identity flip) fails;
    a matched identity whose metric differs beyond tolerance fails. Non-metric cells
    are thus compared EXACTLY -- tolerance is applied to the metric value only.
    """

    def _identity(row: Mapping[str, object]) -> str:
        return json.dumps(
            {str(k): v for k, v in row.items() if k != sort_key_column},
            sort_keys=True,
            separators=(",", ":"),
        )

    def _metric_sort_key(value: object) -> tuple[bool, Any]:
        real = _as_canonical_float(value)
        # None sorts first (bool True); within a group the second element is
        # homogeneous (all str for the None group, all float otherwise), so the
        # tuple sort never compares a float against a str.
        return (real is None, str(value) if real is None else real)

    duck_idx: dict[str, list[object]] = {}
    for row in duck_rows:
        duck_idx.setdefault(_identity(row), []).append(row.get(sort_key_column))
    trino_idx: dict[str, list[object]] = {}
    for row in trino_rows:
        trino_idx.setdefault(_identity(row), []).append(row.get(sort_key_column))

    problems: list[str] = []
    for identity in sorted(set(duck_idx) | set(trino_idx)):
        dvals = duck_idx.get(identity, [])
        tvals = trino_idx.get(identity, [])
        if len(dvals) != len(tvals):
            problems.append(
                f"identity {identity}: {len(dvals)} duckdb rows vs {len(tvals)} trino rows"
            )
            continue
        for dval, tval in zip(
            sorted(dvals, key=_metric_sort_key),
            sorted(tvals, key=_metric_sort_key),
            strict=True,
        ):
            dreal = _as_canonical_float(dval)
            treal = _as_canonical_float(tval)
            if dreal is None or treal is None:
                if _json_safe_value(dval) != _json_safe_value(tval):
                    problems.append(f"identity {identity}: metric {dval!r} != {tval!r}")
            elif not _is_float_close(dreal, treal, rel_tol=rel_tol, abs_tol=abs_tol):
                problems.append(f"identity {identity}: metric {dreal!r} not ~= {treal!r}")
    return problems


# NOTE: tolerance is applied ONLY to the metric/sort-key cell; every other
# output cell (identity string OR any additional numeric output column) is compared
# EXACTLY via the identity signature. A future float-unsafe workload with a SECOND
# fractional-double OUTPUT column would thus have that column compared bit-exact
# (fails closed -- a spurious mismatch, never a masked real diff). Moot for W23
# (its sort key is the only float output); revisit if such a workload is added.
def _tolerant_value_diff(
    duckdb_rows: Sequence[Mapping[str, object]],
    trino_rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str | None,
    sort_key_direction: str | None,
    limit: int,
    rel_tol: float = _FLOAT_TOLERANCE_REL,
    abs_tol: float = _FLOAT_TOLERANCE_ABS,
) -> dict[str, Any]:
    """Cross-engine value parity under an absolute+relative TOLERANCE.

    Used ONLY for a ``float_exact_safe=False`` workload (an order-sensitive float
    aggregate, e.g. SUM over the fractional-DOUBLE ``enemy_flash_duration_seconds``),
    where DuckDB and Trino legitimately diverge at ~N*eps in the last bits so exact /
    12-sig-fig equality would spuriously fail. Applied SYMMETRICALLY to both engines:

      - Non-metric (identity/dimension/max_by) cells are compared EXACTLY.
      - The metric cell is compared with ``_is_float_close`` so last-ULP / ~1e-11
        accumulation noise passes while a real >= ~1e-3 metric difference fails.
      - Determined (above-boundary) rows are paired by exact identity; the arbitrary
        LIMIT-truncated boundary tie is reduced to (boundary value within tolerance,
        count) -- the same tie-stable treatment as the exact path.
    """
    duck = _rows_to_safe(duckdb_rows)
    trino = _rows_to_safe(trino_rows)
    # No numeric metric column (e.g. the W08 passthrough): tolerance is undefined,
    # so fall back to the exact tie-stable comparison.
    if sort_key_column is None or not duck or sort_key_column not in duck[0]:
        return _stable_value_diff(
            duck,
            trino,
            sort_key_column=sort_key_column,
            sort_key_direction=sort_key_direction,
            limit=limit,
        )
    d_above, d_at, d_bv, d_trunc = _boundary_partition(
        duck, sort_key_column=sort_key_column, sort_key_direction=sort_key_direction, limit=limit
    )
    t_above, t_at, t_bv, t_trunc = _boundary_partition(
        trino, sort_key_column=sort_key_column, sort_key_direction=sort_key_direction, limit=limit
    )
    truncated = d_trunc or t_trunc
    determined_duck = d_above if truncated else duck
    determined_trino = t_above if truncated else trino
    problems = _tolerant_determined_mismatches(
        determined_duck,
        determined_trino,
        sort_key_column=sort_key_column,
        rel_tol=rel_tol,
        abs_tol=abs_tol,
    )
    if truncated:
        if len(d_at) != len(t_at):
            problems.append(
                f"boundary-tie count differs: duckdb={len(d_at)} trino={len(t_at)}"
            )
        elif (
            d_bv is not None
            and t_bv is not None
            and not _is_float_close(d_bv, t_bv, rel_tol=rel_tol, abs_tol=abs_tol)
        ):
            problems.append(f"boundary value {d_bv!r} not ~= {t_bv!r}")
    if not problems:
        return {"value_parity": "pass", "differing_row_count": 0, "comparison_mode": "tolerance"}
    return {
        "value_parity": "fail",
        "differing_row_count": len(problems),
        "comparison_mode": "tolerance",
        "tolerance_mismatch_sample": problems[:5],
    }


# ---------------------------------------------------------------------------
# DuckDB execution
# ---------------------------------------------------------------------------
def run_duckdb_workloads(
    *,
    workloads: Sequence[PinnedWorkload],
    memory_limit: str,
    threads: int,
    temp_directory: Path,
    lake_settings: LakeSettings,
    timeout_seconds: int,
    output_dir: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    """Bootstrap an OVH-wired DuckDB client, replay the manifest, run W01-W08.

    Uses the REAL production ``DuckDbQueryClient`` (T2) for the S3
    secret/memory bootstrap (connection from ``lake_settings``, the OVH_S3_*
    contract) and per-query execution; the T3/T4 manifest is
    replayed per-file on the base connection (the sibling acceptance scripts use
    the same ``client._connection`` bootstrap idiom).
    """
    from cs2_analytics_agent.query_engine import DuckDbQueryClient
    from cs2_analytics_agent.settings import QueryEngineSettings

    settings = QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        duckdb_memory_limit=memory_limit,
        duckdb_threads=threads,
        duckdb_temp_directory=temp_directory,
        duckdb_bootstrap_manifest=None,
        timeout_seconds=timeout_seconds,
    )
    import duckdb

    engine_version = getattr(duckdb, "__version__", None)
    client = DuckDbQueryClient(settings, lake_settings=lake_settings)
    results: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    bootstrap_started = time.perf_counter()
    try:
        replayed = replay_bootstrap_manifest(client._connection, lake_bucket=lake_settings.bucket)
        bootstrap_ms = round((time.perf_counter() - bootstrap_started) * 1000, 2)
        for workload in workloads:
            started = time.perf_counter()
            try:
                response = client.execute(
                    workload.sql,
                    workload.bind_parameters,
                    timeout_seconds=timeout_seconds,
                    max_rows=max(workload.limit, 1000),
                )
                rows = _rows_to_safe(response.rows)
                elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
                columns = list(rows[0].keys()) if rows else []
                _, boundary_meta = _stable_tokens(
                    rows,
                    sort_key_column=workload.sort_key_column,
                    sort_key_direction=workload.sort_key_direction,
                    limit=workload.limit,
                    quantize=workload.decimal_typed,
                )
                results.append(
                    {
                        "workload_id": workload.workload_id,
                        "family": workload.family,
                        "status": "pass",
                        "row_count": len(rows),
                        "columns": columns,
                        "max_by_columns_present": sorted(
                            set(columns) & MAX_BY_IDENTITY_COLUMNS
                        ),
                        "sort_key_column": workload.sort_key_column,
                        "sort_key_direction": workload.sort_key_direction,
                        "float_exact_safe": workload.float_exact_safe,
                        "decimal_typed": workload.decimal_typed,
                        "result_hash_stable": _hash_stable(
                            rows,
                            sort_key_column=workload.sort_key_column,
                            sort_key_direction=workload.sort_key_direction,
                            limit=workload.limit,
                            quantize=workload.decimal_typed,
                        ),
                        "result_hash_sorted": _hash_rows_sorted(rows),
                        "boundary_tie": boundary_meta,
                        "rows": rows,
                        "elapsed_ms": elapsed_ms,
                        "sql_hash": workload.sql_hash,
                        "engine": "duckdb",
                        "engine_version": engine_version,
                    }
                )
            except Exception as exc:  # pragma: no cover - runtime diagnostic path
                failures.append(
                    {
                        "workload_id": workload.workload_id,
                        "status": "error",
                        "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
                        "sql_hash": workload.sql_hash,
                        "error_class": exc.__class__.__name__,
                        "detail": str(exc)[:500],
                    }
                )
    finally:
        close = getattr(client._connection, "close", None)
        if callable(close):
            close()

    execution_evidence = {
        "engine_version": engine_version,
        "bootstrap_ms": bootstrap_ms,
        "bootstrap_manifest": BOOTSTRAP_MANIFEST_REL,
        "bootstrap_layers": list(BOOTSTRAP_LAYERS),
        "replayed_views": replayed,
        "replayed_view_count": len(replayed),
    }
    # Persist rows separately (evidence goldens) but keep summary lean.
    _write_jsonl(
        output_dir / "duckdb_workload_results.jsonl",
        [{k: v for k, v in r.items() if k != "rows"} for r in results],
    )
    _write_jsonl(output_dir / "failures_duckdb.jsonl", failures)
    write_json(
        output_dir / "duckdb_result_rows.json",
        {r["workload_id"]: r["rows"] for r in results},
    )
    return results, failures, execution_evidence


# ---------------------------------------------------------------------------
# Paired Trino baseline consumption
# ---------------------------------------------------------------------------
def load_trino_paired_baseline(path: Path | None) -> dict[str, dict[str, Any]] | None:
    """Load the paired Trino baseline artifact produced by the Trino runner.

    Returns None when the artifact is absent (the DEFERRED maintenance-window
    case), which keeps the full parity comparison ``pending`` rather than failing.
    Workloads the Trino runner recorded as FAILURES (e.g. a broken Trino stored
    view) are folded in with a ``_trino_failed`` marker so the gate can report
    ``trino_execution_failed`` instead of the misleading ``pending``.
    """
    if path is None or not path.exists():
        return None
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    workloads = payload.get("workloads")
    if not isinstance(workloads, Mapping):
        return None
    loaded = {str(wid): dict(record) for wid, record in workloads.items()}
    for failure in payload.get("failures", []):
        if not isinstance(failure, Mapping):
            continue
        workload_id = str(failure.get("workload_id") or "")
        if workload_id and workload_id not in loaded:
            loaded[workload_id] = {
                "_trino_failed": True,
                "error_class": failure.get("error_class"),
                "detail": str(failure.get("detail"))[:300],
            }
    return loaded


# ---------------------------------------------------------------------------
# Gate
# ---------------------------------------------------------------------------
def evaluate_gate(
    *,
    window_start: date,
    duckdb_results: Sequence[Mapping[str, Any]],
    duckdb_failures: Sequence[Mapping[str, Any]],
    duckdb_rows_by_id: Mapping[str, Sequence[Mapping[str, object]]],
    workloads_by_id: Mapping[str, PinnedWorkload],
    trino_paired: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, Any]:
    """Two-phase gate: DuckDB-side (runs now) + full parity (needs Trino artifact)."""
    results_by_id = {str(r["workload_id"]): r for r in duckdb_results}
    failures_by_id = {str(f["workload_id"]): f for f in duckdb_failures}
    blockers: list[str] = []
    warnings: list[str] = []

    # Guard A: window pin.
    if window_start < EVENT_STATE_WINDOW_START:
        blockers.append(
            f"window start {window_start.isoformat()} precedes the "
            f"{EVENT_STATE_WINDOW_START.isoformat()} event-state completeness boundary; "
            "an earlier window is refused (would be a vacuous parity pass)"
        )

    comparisons: list[dict[str, Any]] = []
    # The workload id set is derived from what actually executed (results
    # + failures) rather than a hard-coded W01-W08 range, so the composed
    # player_round_combat workloads (W09-W22) are scored on the same footing. The
    # ids are zero-padded (W01..W22), so lexical sort == numeric order and W08
    # sorts before W09. When nothing executed (deferred / skip / refused window),
    # this is empty and ``duckdb_side_accepted`` is False via ``executed`` below.
    all_ids = sorted(set(results_by_id) | set(failures_by_id))
    for workload_id in all_ids:
        result = results_by_id.get(workload_id)
        failure = failures_by_id.get(workload_id)
        reference_rows = TRINO_ROWCOUNT_REFERENCE.get(workload_id)
        comparison: dict[str, Any] = {
            "workload_id": workload_id,
            "duckdb_row_count": result.get("row_count") if result else None,
            "duckdb_result_hash_stable": (
                result.get("result_hash_stable") if result else None
            ),
            "duckdb_result_hash_sorted": (
                result.get("result_hash_sorted") if result else None
            ),
            "boundary_tie": result.get("boundary_tie") if result else None,
            "duckdb_columns": result.get("columns") if result else None,
            "max_by_columns_present": (
                result.get("max_by_columns_present") if result else None
            ),
            "float_exact_safe": result.get("float_exact_safe") if result else None,
            "decimal_typed": result.get("decimal_typed") if result else None,
            "duckdb_sql_hash": result.get("sql_hash") if result else None,
            "trino_rowcount_reference": reference_rows,
            "duckdb_failure": failure,
        }

        # WARNINGS (do not block the DuckDB-side gate; they scope the DEFERRED
        # cross-engine pairing's confidence -- see review MINOR 2 + MINOR 3).
        boundary_meta = (result or {}).get("boundary_tie") or {}
        if boundary_meta.get("weak_identity_evidence"):
            warnings.append(
                f"{workload_id}: whole top-N collapses to one tie bucket at "
                f"{boundary_meta.get('boundary_value')!r} (determined_row_count=0); "
                "row-count + boundary value are cross-engine comparable but per-row "
                "identities are NOT -- a same-count identity difference would be masked. "
                "A deterministic tie-breaker/raised LIMIT would change the governed top-N "
                "contract, so it is intentionally not applied; flagged for the pairing."
            )
        if result is not None and result.get("float_exact_safe") is False:
            warnings.append(
                f"{workload_id}: metric uses an order-sensitive float aggregate (e.g. SUM over a "
                "fractional-DOUBLE column), so exact IEEE-754 equality is NOT guaranteed across "
                f"engines. Its cross-engine value parity uses the absolute+relative TOLERANCE path "
                f"(rel_tol={_FLOAT_TOLERANCE_REL}, abs_tol={_FLOAT_TOLERANCE_ABS}) instead -- "
                "identity/dimension cells still compared exactly; a real >= ~1e-3 metric "
                "difference still fails."
            )
        if result is not None and result.get("decimal_typed") is True:
            warnings.append(
                f"{workload_id}: metric is DECIMAL-typed in Trino (a decimal literal such as "
                "'2.0') but DOUBLE in DuckDB, so the SAME governed formula rounds its last "
                "bit differently between the two arithmetic domains (observed ~1e-16 / 1-ULP "
                f"divergence). This class is compared with a scoped {_QUANTIZE_SIG_FIGS}-sig-fig "
                "quantization (integer-ratio metrics stay bit-exact) that collapses the ULP "
                "noise while remaining ~9 orders tighter than any real metric difference -- so "
                "a genuine data discrepancy would still fail."
            )

        # DuckDB-side status.
        if failure is not None:
            comparison["duckdb_side_status"] = "error"
            blockers.append(f"{workload_id}: DuckDB execution error ({failure['error_class']})")
        elif result is None:
            comparison["duckdb_side_status"] = "not_run"
        elif result["row_count"] == 0:
            if workload_id in NON_VACUOUS_REQUIRED:
                comparison["duckdb_side_status"] = "vacuous_zero_rows"
                blockers.append(
                    f"{workload_id}: 0 rows for the pinned window -- anti-vacuous guard "
                    "refuses to score a 0-row workload as a pass"
                )
            else:
                # W07: structurally 0 in both engines (matches baseline). Recorded,
                # not a blocker, but never counted as value-parity evidence.
                comparison["duckdb_side_status"] = "structural_zero_rows_expected"
        else:
            comparison["duckdb_side_status"] = "ran"

        # Full parity status (needs the paired Trino artifact).
        paired = trino_paired.get(workload_id) if trino_paired else None
        if paired is None:
            comparison["full_parity_status"] = "pending_trino_pairing"
        elif paired.get("_trino_failed"):
            # Trino could not produce this workload (e.g. a broken Trino stored
            # view) -- record honestly instead of the misleading 'pending'.
            comparison["full_parity_status"] = "trino_execution_failed"
            comparison["trino_failure"] = {
                "error_class": paired.get("error_class"),
                "detail": paired.get("detail"),
            }
        elif result is None:
            comparison["full_parity_status"] = "duckdb_not_run"
        else:
            workload = workloads_by_id.get(workload_id)
            comparison.update(
                _pair(
                    result,
                    paired,
                    duckdb_rows_by_id.get(workload_id, []),
                    sort_key_column=workload.sort_key_column if workload else None,
                    sort_key_direction=workload.sort_key_direction if workload else None,
                    limit=workload.limit if workload else 1000,
                )
            )
        comparisons.append(comparison)

    # W08 semantic-contract pass check (all rows pass).
    w08_rows = duckdb_rows_by_id.get("W08", [])
    w08_status = _semantic_contract_pass(w08_rows)
    if "W08" in results_by_id and w08_status != "pass":
        blockers.append(f"W08: semantic contract did not return all-pass rows ({w08_status})")

    executed = bool(duckdb_results)
    duckdb_side_accepted = executed and not blockers
    full_ready = trino_paired is not None
    full_accepted = duckdb_side_accepted and full_ready and all(
        c.get("full_parity_status") in {"pass", "row_count_parity_vacuous"}
        for c in comparisons
    )
    return {
        "window_start": window_start.isoformat(),
        "window_pinned_ok": window_start >= EVENT_STATE_WINDOW_START,
        "semantic_contract_status": w08_status,
        "blockers": blockers,
        "warnings": warnings,
        "duckdb_side_accepted": duckdb_side_accepted,
        "trino_pairing_present": full_ready,
        "full_parity_accepted": full_accepted,
        "workload_comparisons": comparisons,
    }


def _pair(
    duckdb_result: Mapping[str, Any],
    trino_paired: Mapping[str, Any],
    duckdb_rows: Sequence[Mapping[str, object]],
    *,
    sort_key_column: str | None,
    sort_key_direction: str | None,
    limit: int,
) -> dict[str, Any]:
    duck_n = int(duckdb_result["row_count"])
    trino_n = int(trino_paired.get("row_count", -1))
    trino_rows = list(trino_paired.get("rows", []))
    # Comparison-mode precedence:
    #   1. float_exact_safe=False -> absolute+relative TOLERANCE path (an
    #      order-sensitive float aggregate whose DuckDB/Trino last bits legitimately
    #      diverge, e.g. SUM over the fractional-DOUBLE enemy_flash_duration_seconds).
    #   2. else decimal_typed -> scoped 12-sig-fig quantize (exact-arithmetic
    #      DECIMAL-vs-DOUBLE last-ULP class).
    #   3. else -> exact IEEE-754 equality (integer-domain sums + a final division).
    # Tolerance is LOOSER than quantize, so it takes priority and the two are never
    # combined for one workload.
    tolerant = duckdb_result.get("float_exact_safe") is False
    quantize = (not tolerant) and bool(duckdb_result.get("decimal_typed"))
    comparison_mode = "tolerance" if tolerant else ("quantize" if quantize else "exact")
    # Recompute the Trino stable hash from its ROWS under the CURRENT
    # canonicalization, rather than trusting the hash stored in the (possibly
    # older-code) baseline artifact -- so a value-canonicalization change (e.g.
    # the DECIMAL/DOUBLE numeric normalization) is applied symmetrically to both
    # engines and a stale stored digest cannot spuriously trip hash_mismatch.
    trino_stable = _hash_stable(
        trino_rows,
        sort_key_column=sort_key_column,
        sort_key_direction=sort_key_direction,
        limit=limit,
        quantize=quantize,
    )
    out: dict[str, Any] = {
        "trino_row_count": trino_n,
        "trino_result_hash_stable": trino_stable,
        "trino_result_hash_stable_stored": trino_paired.get("result_hash_stable"),
        "trino_query_id": trino_paired.get("query_id"),
        "comparison_mode": comparison_mode,
    }
    if duck_n != trino_n:
        out["full_parity_status"] = "row_count_mismatch"
        return out
    if duck_n == 0:
        # 0 == 0: row-count parity holds but there is NO value evidence.
        out["full_parity_status"] = "row_count_parity_vacuous"
        return out
    if tolerant:
        # PRIMARY (tolerance): identity-exact + metric-within-tolerance value parity.
        out["tolerance"] = {"rel_tol": _FLOAT_TOLERANCE_REL, "abs_tol": _FLOAT_TOLERANCE_ABS}
        diff = _tolerant_value_diff(
            duckdb_rows,
            trino_rows,
            sort_key_column=sort_key_column,
            sort_key_direction=sort_key_direction,
            limit=limit,
        )
        out["value_parity"] = diff
        if diff["value_parity"] == "fail":
            out["full_parity_status"] = "value_mismatch"
            return out
        # SECONDARY hash check is SKIPPED under tolerance: two tolerance-equal
        # doubles have different exact bytes -> different stable hashes, so gating on
        # the hash would spuriously fail a tolerance-passing pairing. The tolerance
        # value parity (identity-exact + metric-within-tolerance) is authoritative.
        out["full_parity_status"] = "pass"
        out["hash_secondary_check"] = "skipped_tolerance_mode"
        return out
    # PRIMARY: tie-stable, full-column value parity (incl. every max_by column).
    diff = _stable_value_diff(
        duckdb_rows,
        trino_rows,
        sort_key_column=sort_key_column,
        sort_key_direction=sort_key_direction,
        limit=limit,
        quantize=quantize,
    )
    out["value_parity"] = diff
    if diff["value_parity"] == "fail":
        out["full_parity_status"] = "value_mismatch"
        return out
    # SECONDARY: the tie-stable hashes MUST agree once value parity holds.
    if duckdb_result.get("result_hash_stable") != trino_stable:
        out["full_parity_status"] = "hash_mismatch"
        return out
    out["full_parity_status"] = "pass"
    return out


def _semantic_contract_pass(rows: Sequence[Mapping[str, object]]) -> str:
    if not rows:
        return "not_run"
    statuses = []
    for row in rows:
        lowered = {str(k).lower(): v for k, v in row.items()}
        statuses.append(str(lowered.get("status", "")).lower())
    if not statuses:
        return "unknown"
    return "pass" if all(status == "pass" for status in statuses) else "fail"


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------
def render_report(summary: Mapping[str, Any]) -> str:
    gate = summary["gate"]
    lines = [
        "# DuckDB W01-W23 Governed Parity Evidence (Phase-C bootstrap replay)",
        "",
        f"Task: `{summary['task_id']}`",
        "",
        f"Status: **{summary['status']}**.",
        "",
        "## Model",
        "",
        "- Source surface: **Phase-C bootstrap replay** of the merged T3/T4 manifest",
        f"  `{summary['execution']['bootstrap_manifest']}`",
        f"  (layers: {', '.join(summary['execution']['bootstrap_layers'])}; "
        f"{summary['execution']['replayed_view_count']} views replayed).",
        f"- Gold root: live OVH Object Storage `{summary['gold_root']['s3_endpoint_host']}` "
        f"bucket `{summary['gold_root']['s3_bucket']}` "
        f"prefix `{summary['gold_root']['gold_prefix']}`.",
        f"- Pinned window: `{gate['window_start']}` .. `{summary['window_end']}` "
        f"(>= {EVENT_STATE_WINDOW_START.isoformat()} event-state boundary: "
        f"{str(gate['window_pinned_ok']).lower()}).",
        "- Compiler emits 2-part DuckDB names (catalog-drop); the legacy "
        "`rewrite_duckdb_catalog_references` hop is retired.",
        "",
        "## Gate",
        "",
        f"- DuckDB-side accepted: **{str(gate['duckdb_side_accepted']).lower()}**",
        f"- Semantic contract (W08): {gate['semantic_contract_status']}",
        f"- Trino pairing present: {str(gate['trino_pairing_present']).lower()} "
        "(PRIMARY row-count + column value parity, SECONDARY tie-stable hash)",
        f"- Full parity accepted: {str(gate['full_parity_accepted']).lower()} "
        f"{_full_parity_reason(gate)}",
        "",
        "## Workloads",
        "",
        "| Workload | Family | DuckDB rows | Ref rows | max_by cols | DuckDB-side | Full parity |",
        "| --- | --- | ---: | ---: | --- | --- | --- |",
    ]
    for comparison in gate["workload_comparisons"]:
        lines.append(
            "| {wid} | {fam} | {drows} | {ref} | {mb} | {dss} | {fps} |".format(
                wid=comparison["workload_id"],
                fam=_family_for(summary, comparison["workload_id"]),
                drows=_fmt(comparison["duckdb_row_count"]),
                ref=_fmt(comparison["trino_rowcount_reference"]),
                mb=", ".join(comparison.get("max_by_columns_present") or []) or "-",
                dss=comparison["duckdb_side_status"],
                fps=comparison["full_parity_status"],
            )
        )
    lines.extend(
        [
            "",
            "## Blockers",
            "",
        ]
    )
    if gate["blockers"]:
        lines.extend(f"- {blocker}" for blocker in gate["blockers"])
    else:
        lines.append("- none (DuckDB-side gate clean).")
    lines.extend(["", "## Warnings (scope the deferred cross-engine pairing)", ""])
    if gate.get("warnings"):
        lines.extend(f"- {warning}" for warning in gate["warnings"])
    else:
        lines.append("- none.")
    lines.extend(
        [
            "",
            "## Deferred to the Trino maintenance window",
            "",
            "The paired Trino baseline (PRIMARY row-count + column-value parity, "
            "SECONDARY tie-stable hash) is NOT run here (Trino heap is co-scheduling-unsafe "
            "on this host). Run, in a cleared window with the gold refresh PAUSED:",
            "",
            "```powershell",
            *summary["deferred_commands"],
            "```",
            "",
            f"then re-run this harness with `--trino-paired-baseline "
            f"{summary['expected_trino_artifact']}` to close the full parity gate.",
            "",
            "- Live golden evals (`cs2-agent eval run --mode live --suite golden`) also "
            "DEFERRED (needs Ollama creds + the window).",
            "",
            "## Guardrails",
            "",
            "- A 0-row workload is never scored as a pass (anti-vacuous guard).",
            "- Result hashing is deterministic across cold processes/engines via "
            "**tie-stable canonicalization** (determined rows verbatim; the LIMIT-truncated "
            "boundary tie reduced to value+count) -- NOT a plain sorted hash, which still "
            "flickers at a truncated tie boundary. Governed metric SQL/semantics are unchanged.",
            "- Cross-engine value parity uses exact IEEE-754 equality for the integer-domain "
            "metrics (integer sums + a single final division, reproducible). An order-sensitive "
            "float aggregate (AVG / SUM over a float cast / bare SUM over a fractional-DOUBLE "
            "physical column such as avg_flash_duration's enemy_flash_duration_seconds) is "
            "flagged `float_exact_safe=False` and compared with an absolute+relative TOLERANCE "
            f"(rel_tol={_FLOAT_TOLERANCE_REL}, abs_tol={_FLOAT_TOLERANCE_ABS}): identity/dimension "
            "cells stay exact, only the metric is tolerance-compared, and the secondary hash check "
            "is skipped for it (tolerance-equal doubles hash differently). The tolerance is >= ~6 "
            "orders tighter than any real metric difference, so a genuine data discrepancy still "
            "fails.",
        ]
    )
    return "\n".join(lines) + "\n"


def _full_parity_reason(gate: Mapping[str, Any]) -> str:
    """Human-readable reason for the full-parity verdict on the report."""
    if not gate.get("trino_pairing_present"):
        return "(pending the Trino maintenance window)"
    if gate.get("full_parity_accepted"):
        return "(all workloads paired and parity holds)"
    non_pass = [
        f"{c['workload_id']}:{c['full_parity_status']}"
        for c in gate["workload_comparisons"]
        if c.get("full_parity_status") not in {"pass", "row_count_parity_vacuous"}
    ]
    return "(not accepted -- " + ", ".join(non_pass) + ")" if non_pass else "()"


def _family_for(summary: Mapping[str, Any], workload_id: str) -> str:
    for result in summary["execution"].get("families", []):
        if result["workload_id"] == workload_id:
            return str(result["family"])
    return ""


def _fmt(value: Any) -> str:
    return "" if value is None else str(value)


def _write_jsonl(path: Path, records: Sequence[Mapping[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = "\n".join(json.dumps(record, sort_keys=True) for record in records)
    path.write_text(payload + ("\n" if payload else ""), encoding="utf-8")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="DuckDB W01-W08 governed parity via Phase-C bootstrap replay.",
    )
    parser.add_argument(
        "--output-dir",
        default="artifacts/benchmarks/duckdb_w01_w08_parity",
    )
    parser.add_argument(
        "--report-output",
        default="docs/reports/duckdb_governed_parity.md",
    )
    parser.add_argument("--window-start", default=DEFAULT_WINDOW_START.isoformat())
    parser.add_argument("--window-end", default=DEFAULT_WINDOW_END.isoformat())
    parser.add_argument("--memory-limit", default="1200MB")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument(
        "--temp-directory",
        default=str(REPO_ROOT / "tmp_duckdb"),
    )
    parser.add_argument("--timeout-seconds", type=int, default=180)
    parser.add_argument(
        "--trino-paired-baseline",
        default=None,
        help="Path to the paired Trino baseline artifact (DEFERRED maintenance window).",
    )
    parser.add_argument(
        "--expected-trino-artifact",
        default="artifacts/benchmarks/trino_w01_w08_pilot/paired_baseline.json",
        help="Documented path the Trino runner will write (for the report + manifest).",
    )
    parser.add_argument(
        "--skip-execution",
        action="store_true",
        help="Skip live DuckDB execution (window/config guards + artifacts only).",
    )
    parser.add_argument("--fail-on-blockers", action="store_true")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    output_dir = Path(args.output_dir)
    window_start = date.fromisoformat(args.window_start)
    window_end = date.fromisoformat(args.window_end)
    temp_directory = Path(args.temp_directory)

    workloads = build_pinned_workloads(
        window_start=window_start, window_end=window_end, dialect=QueryDialect.DUCKDB
    )

    duckdb_results: list[dict[str, Any]] = []
    duckdb_failures: list[dict[str, Any]] = []
    execution_evidence: dict[str, Any] = {
        "engine_version": None,
        "bootstrap_manifest": BOOTSTRAP_MANIFEST_REL,
        "bootstrap_layers": list(BOOTSTRAP_LAYERS),
        "replayed_view_count": 0,
        "families": [{"workload_id": w.workload_id, "family": w.family} for w in workloads],
    }

    # Guard A short-circuits execution: never touch the lake for a refused window.
    # The connection comes from the OVH_S3_* environment contract, read only
    # when the run actually executes (a guard-only run needs no credentials).
    window_ok = window_start >= EVENT_STATE_WINDOW_START
    lake_settings: LakeSettings | None = None
    if window_ok and not args.skip_execution:
        lake_settings = lake_settings_from_environment()
        temp_directory.mkdir(parents=True, exist_ok=True)
        duckdb_results, duckdb_failures, exec_ev = run_duckdb_workloads(
            workloads=workloads,
            memory_limit=args.memory_limit,
            threads=args.threads,
            temp_directory=temp_directory,
            lake_settings=lake_settings,
            timeout_seconds=args.timeout_seconds,
            output_dir=output_dir,
        )
        execution_evidence.update(exec_ev)

    duckdb_rows_by_id = {str(r["workload_id"]): r.get("rows", []) for r in duckdb_results}
    trino_paired = load_trino_paired_baseline(
        Path(args.trino_paired_baseline) if args.trino_paired_baseline else None
    )

    gate = evaluate_gate(
        window_start=window_start,
        duckdb_results=duckdb_results,
        duckdb_failures=duckdb_failures,
        duckdb_rows_by_id=duckdb_rows_by_id,
        workloads_by_id={w.workload_id: w for w in workloads},
        trino_paired=trino_paired,
    )

    accepted = (
        gate["full_parity_accepted"]
        if gate["trino_pairing_present"]
        else gate["duckdb_side_accepted"]
    )
    status = "accepted" if accepted else "blocked"
    if duckdb_failures:
        status = "failed"

    deferred_commands = [
        "# 1) bring Trino up briefly with the gold refresh PAUSED (operator/orchestrator):",
        "#    docker compose -f deploy/compose.yml up -d trino   # heap 2-3 GB; nothing else heavy",
        "# 2) run the paired Trino baseline through the identical hash path:",
        (
            "python scripts\\benchmarks\\trino_governed_parity_baseline.py "
            f"--window-start {window_start.isoformat()} --window-end {window_end.isoformat()} "
            f"--output {args.expected_trino_artifact}"
        ),
        "# 3) stop Trino:",
        "#    docker compose -f deploy/compose.yml stop trino",
        "# 4) close the full parity gate against the paired artifact:",
        (
            "python scripts\\benchmarks\\duckdb_governed_parity.py --fail-on-blockers "
            f"--window-start {window_start.isoformat()} --window-end {window_end.isoformat()} "
            f"--trino-paired-baseline {args.expected_trino_artifact}"
        ),
    ]

    summary = {
        "task_id": TASK_ID,
        "status": status,
        "generated_at_epoch": int(time.time()),
        "model": "phase_c_bootstrap_replay",
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "gold_root": {
            "s3_endpoint_host": lake_settings.endpoint_host if lake_settings else None,
            "s3_bucket": lake_settings.bucket if lake_settings else None,
            "gold_prefix": GOLD_PREFIX,
        },
        "execution": execution_evidence,
        "gate": gate,
        "trino_paired_baseline_path": args.trino_paired_baseline,
        "expected_trino_artifact": args.expected_trino_artifact,
        "deferred_commands": deferred_commands,
    }

    write_json(output_dir / "summary.json", summary)
    write_json(output_dir / "parity_duckdb_vs_trino.json", gate["workload_comparisons"])
    report_path = Path(args.report_output)
    if not report_path.is_absolute():
        report_path = PROJECT_ROOT / report_path
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(render_report(summary), encoding="utf-8")

    # Keep summary print lean (drop bulky rows already persisted to their own file).
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 2 if args.fail_on_blockers and not accepted else 0


if __name__ == "__main__":
    raise SystemExit(main())
