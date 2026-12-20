"""Version-pinned Delta reads + parity snapshot manifest.

Why this module exists
----------------------
DuckDB's ``delta_scan`` has **no version parameter** (verified DuckDB 1.4.3),
so the M4.3 parity harness cannot pin a snapshot through DuckDB
alone. The pinned-read mechanism here is:

    delta-rs ``DeltaTable(path, version=N)``
        -> ``to_pyarrow_dataset()``          (lazy — no bulk materialization)
        -> ``con.register(view, dataset)``   (into the harness DuckDB process)

Chosen over versioned scratch copies because the registered pyarrow dataset
is lazy/streaming (a ``COUNT(*)`` or a single-column aggregate never pulls
``player_round_stats``' ~2.1M rows into memory), needs zero extra storage on
the READ-ONLY frozen layer, and gives gold and gold_v2 one identical code
path.

What is pinned
--------------
Per the 08-18 re-scope, legacy ``warehouse/gold/`` is FROZEN (ML reads it
directly), which makes its current head versions a valid parity baseline.
The snapshot manifest pins, per table: Delta version, row count, and
``max(match_date)`` (``None`` for tables without a ``match_date`` column,
e.g. dims). ``warehouse/gold_v2/`` tables are pinned by the same mechanism
as proof it works on the new prefix.

Credential/bucket posture
-------------------------
Pinned reads target the contract bucket (``OVH_S3_BUCKET``, required, no
default) and take their credentials only from the shared lake contract
(``cs_platform_common.lake_access``; raises naming the variable when absent).
Storage options and credentials are never logged or printed here.

Heavy imports (``deltalake``, ``duckdb``, ``boto3``, ``pyarrow``) are lazy
inside functions so importing this module — and the driver scripts that
import it — stays CI-safe with only stdlib + ``gold_pipeline.duckdb_paths``.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from cs_platform_common.lake_access import LakeSettings, boto3_client_kwargs, storage_options

from .duckdb_paths import gold_prefix, lake_bucket, gold_v2_prefix

# ---------------------------------------------------------------------------
# Layers and identifiers
# ---------------------------------------------------------------------------

LEGACY_GOLD_LAYER = "gold"
GOLD_V2_LAYER = "gold_v2"
KNOWN_LAYERS = (LEGACY_GOLD_LAYER, GOLD_V2_LAYER)

# Table names and DuckDB view names are interpolated into SQL as identifiers,
# which cannot be parameter-bound — so they are restricted to a strict
# whitelist charset instead (lowercase snake_case only).
_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]*$")

# Fixed view name for the canonical determinism probe so the probe SQL below
# carries zero interpolated identifiers.
DEFAULT_VIEW_NAME = "pinned_src"

GROUPED_PROBE_SQL = (
    f"SELECT match_date, COUNT(*) AS n FROM {DEFAULT_VIEW_NAME} "
    "GROUP BY match_date ORDER BY match_date"
)
COUNT_PROBE_SQL = f"SELECT COUNT(*) AS n FROM {DEFAULT_VIEW_NAME}"

# 2: the manifest names no bucket and no table location. A pinned read resolves
# (layer, table) in the OVH_S3_BUCKET of the run.
MANIFEST_SCHEMA_VERSION = 2


def validate_identifier(name: str, *, kind: str = "table") -> str:
    """Return ``name`` unchanged if it is a safe snake_case identifier.

    Raises ``ValueError`` otherwise — these names end up inside S3 paths and
    SQL identifier positions, so anything outside the whitelist fails fast at
    the boundary instead of surfacing as an opaque storage/SQL error.
    """
    if not isinstance(name, str) or not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(
            f"invalid {kind} name {name!r}: must match {_IDENTIFIER_RE.pattern}"
        )
    return name


def validate_version(version: int) -> int:
    """Return ``version`` if it is a valid Delta version (int >= 0).

    ``bool`` is rejected explicitly — it is an ``int`` subclass and
    ``version=True`` silently meaning version 1 is exactly the kind of
    quiet wrong-pin this manifest machinery exists to prevent.
    """
    if isinstance(version, bool) or not isinstance(version, int):
        raise ValueError(
            f"Delta version must be an int, got {type(version).__name__}"
        )
    if version < 0:
        raise ValueError(f"Delta version must be >= 0, got {version}")
    return version


# ---------------------------------------------------------------------------
# Path resolution (config-driven; the contract bucket, no default)
# ---------------------------------------------------------------------------

def pinned_read_bucket() -> str:
    """Bucket for pinned reads: the required ``OVH_S3_BUCKET`` of the lake contract.

    No default: legacy gold lives on OVH and a pinned read with no contract
    configured fails naming the variable (``LakeSettingsError``).
    """
    return lake_bucket()


def layer_prefix(layer: str) -> str:
    """Key prefix for a pinned-read layer (single source: ``duckdb_paths``)."""
    if layer == LEGACY_GOLD_LAYER:
        return gold_prefix()
    if layer == GOLD_V2_LAYER:
        return gold_v2_prefix()
    raise ValueError(f"unknown pinned-read layer {layer!r}: expected one of {KNOWN_LAYERS}")


def pinned_delta_path(
    table_name: str,
    *,
    layer: str = LEGACY_GOLD_LAYER,
    bucket: str | None = None,
    prefix: str | None = None,
) -> str:
    """Fully qualified ``s3://`` path for a table in a pinned-read layer."""
    validate_identifier(table_name)
    b = bucket or pinned_read_bucket()
    p = (prefix or layer_prefix(layer)).strip("/")
    return f"s3://{b}/{p}/{table_name}"


# ---------------------------------------------------------------------------
# Pinned reads (delta-rs -> pyarrow dataset -> DuckDB registration)
# ---------------------------------------------------------------------------

def _default_storage_options() -> Mapping[str, str]:
    return storage_options(LakeSettings.from_environment(), allow_unsafe_rename=False)


def open_pinned_delta(
    table_name: str,
    *,
    version: int,
    layer: str = LEGACY_GOLD_LAYER,
    storage_options: Mapping[str, str] | None = None,
):
    """Open ``table_name`` pinned at Delta ``version`` via delta-rs.

    This is the ONLY open entry point the harness should use for pinned
    reads — ``DeltaTable(path)`` without a version silently follows head,
    which is exactly what the manifest exists to prevent.
    """
    from deltalake import DeltaTable

    return DeltaTable(
        pinned_delta_path(table_name, layer=layer),
        version=validate_version(version),
        storage_options=storage_options or _default_storage_options(),
    )


def open_layer_delta(
    table_name: str,
    *,
    layer: str = LEGACY_GOLD_LAYER,
    storage_options: Mapping[str, str] | None = None,
):
    """Open ``table_name`` at head — for MANIFEST GENERATION only.

    Manifest generation pins whatever head is at generation time (legacy gold
    is frozen, so head is stable); harness reads must go through
    ``open_pinned_delta`` with the manifest's version instead.
    """
    from deltalake import DeltaTable

    return DeltaTable(
        pinned_delta_path(table_name, layer=layer),
        storage_options=storage_options or _default_storage_options(),
    )


def register_pinned_table(
    con: Any,
    table_name: str,
    *,
    version: int,
    layer: str = LEGACY_GOLD_LAYER,
    view_name: str = DEFAULT_VIEW_NAME,
    storage_options: Mapping[str, str] | None = None,
) -> None:
    """Register ``table_name`` at pinned ``version`` into DuckDB connection ``con``.

    The registered object is the lazy pyarrow dataset (not a materialized
    Arrow table), so DuckDB pushes projections/filters down into the scan and
    heavy tables are never bulk-loaded. ``con`` is injected (the harness owns
    its own connection, e.g. an in-memory ``duckdb.connect()``).
    """
    validate_identifier(view_name, kind="view")
    dataset = open_pinned_delta(
        table_name, version=version, layer=layer, storage_options=storage_options
    ).to_pyarrow_dataset()
    con.register(view_name, dataset)


# ---------------------------------------------------------------------------
# Table enumeration (boto3 prefix listing — enumerate, never hardcode a count)
# ---------------------------------------------------------------------------

def _default_s3_client():
    import boto3

    return boto3.client("s3", **boto3_client_kwargs(LakeSettings.from_environment()))


def _is_delta_table_prefix(s3_client: Any, bucket: str, table_prefix: str) -> bool:
    """True when ``table_prefix`` contains a ``_delta_log/`` with >= 1 object."""
    resp = s3_client.list_objects_v2(
        Bucket=bucket, Prefix=f"{table_prefix}_delta_log/", MaxKeys=1
    )
    return bool(resp.get("Contents"))


def enumerate_layer_tables(
    *,
    layer: str = LEGACY_GOLD_LAYER,
    bucket: str | None = None,
    prefix: str | None = None,
    s3_client: Any | None = None,
) -> list[str]:
    """Sorted names of every Delta table directory under the layer's prefix.

    A directory counts as a table only when it has a non-empty ``_delta_log/``
    — stray non-table keys under the prefix are not pinned into the manifest.
    """
    client = s3_client or _default_s3_client()
    b = bucket or pinned_read_bucket()
    p = (prefix or layer_prefix(layer)).strip("/") + "/"
    paginator = client.get_paginator("list_objects_v2")
    tables: list[str] = []
    for page in paginator.paginate(Bucket=b, Prefix=p, Delimiter="/"):
        for common in page.get("CommonPrefixes", []):
            table_prefix = common["Prefix"]
            if _is_delta_table_prefix(client, b, table_prefix):
                tables.append(table_prefix[len(p):].strip("/"))
    return sorted(tables)


# ---------------------------------------------------------------------------
# Snapshot manifest
# ---------------------------------------------------------------------------

def snapshot_entry(
    table_name: str,
    *,
    layer: str = LEGACY_GOLD_LAYER,
    storage_options: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Pin one table at its current head: version, row count, max match_date.

    Bounded by construction: the row count uses ``Dataset.count_rows()``
    (Parquet footer metadata, no column payload), and ``max(match_date)``
    scans the single ``match_date`` column only — never a ``SELECT *``.
    """
    import pyarrow.compute as pc

    dt = open_layer_delta(table_name, layer=layer, storage_options=storage_options)
    dataset = dt.to_pyarrow_dataset()
    max_match_date: str | None = None
    if "match_date" in dataset.schema.names:
        column = dataset.scanner(columns=["match_date"]).to_table().column("match_date")
        value = pc.max(column).as_py()
        max_match_date = value.isoformat() if value is not None else None
    return {
        "delta_version": dt.version(),
        "row_count": dataset.count_rows(),
        "max_match_date": max_match_date,
    }


def build_manifest(
    *,
    layers: Sequence[str] = KNOWN_LAYERS,
    storage_options: Mapping[str, str] | None = None,
    generated_at_utc: str | None = None,
    s3_client: Any | None = None,
) -> dict[str, Any]:
    """Build the parity snapshot manifest over every table in each layer.

    ``generated_at_utc`` is injectable so tests can build byte-stable
    manifests; production callers leave it ``None`` (stamped with utcnow).
    """
    opts = storage_options or _default_storage_options()
    client = s3_client or _default_s3_client()
    stamp = generated_at_utc or datetime.now(timezone.utc).isoformat()
    layer_sections: dict[str, Any] = {}
    for layer in layers:
        tables = {
            name: snapshot_entry(name, layer=layer, storage_options=opts)
            for name in enumerate_layer_tables(layer=layer, s3_client=client)
        }
        layer_sections[layer] = {
            "prefix": layer_prefix(layer),
            # The freeze is a policy fact about warehouse/gold/ (08-18
            # re-scope), recorded so manifest consumers know head is expected
            # stable there — and NOT expected stable on gold_v2.
            "frozen": layer == LEGACY_GOLD_LAYER,
            "tables": tables,
        }
    return {
        "manifest_schema_version": MANIFEST_SCHEMA_VERSION,
        "generated_at_utc": stamp,
        "generator": "gold/scripts/build_parity_snapshot_manifest.py",
        "layers": layer_sections,
    }


def manifest_json_bytes(manifest: Mapping[str, Any]) -> bytes:
    """Canonical serialization: sorted keys, 2-space indent, trailing newline."""
    return (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")


def write_manifest(manifest: Mapping[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(manifest_json_bytes(manifest))


def validate_manifest(manifest: Mapping[str, Any]) -> Mapping[str, Any]:
    """Fail-fast schema check at the manifest-consumer boundary.

    Raises ``ValueError`` on any shape problem; returns the manifest
    unchanged on success so callers can chain.
    """
    problems: list[str] = []
    if manifest.get("manifest_schema_version") != MANIFEST_SCHEMA_VERSION:
        problems.append(
            "manifest_schema_version must be "
            f"{MANIFEST_SCHEMA_VERSION}, got {manifest.get('manifest_schema_version')!r}"
        )
    for key in ("generated_at_utc", "generator"):
        if not isinstance(manifest.get(key), str) or not manifest[key]:
            problems.append(f"{key} must be a non-empty string")
    layers = manifest.get("layers")
    if not isinstance(layers, Mapping) or not layers:
        problems.append("layers must be a non-empty mapping")
    else:
        for layer_name, section in layers.items():
            if not isinstance(section, Mapping):
                problems.append(f"layers.{layer_name} must be a mapping")
                continue
            if not isinstance(section.get("prefix"), str):
                problems.append(f"layers.{layer_name}.prefix must be a string")
            tables = section.get("tables")
            if not isinstance(tables, Mapping) or not tables:
                problems.append(f"layers.{layer_name}.tables must be a non-empty mapping")
                continue
            for table_name, entry in tables.items():
                where = f"layers.{layer_name}.tables.{table_name}"
                if not isinstance(entry, Mapping):
                    problems.append(f"{where} must be a mapping")
                    continue
                version = entry.get("delta_version")
                if isinstance(version, bool) or not isinstance(version, int) or version < 0:
                    problems.append(f"{where}.delta_version must be an int >= 0")
                row_count = entry.get("row_count")
                if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0:
                    problems.append(f"{where}.row_count must be an int >= 0")
                mmd = entry.get("max_match_date")
                if mmd is not None and not isinstance(mmd, str):
                    problems.append(f"{where}.max_match_date must be a string or null")
    if problems:
        raise ValueError("invalid parity snapshot manifest: " + "; ".join(problems))
    return manifest


def load_manifest(path: Path) -> dict[str, Any]:
    """Load and validate a manifest written by ``write_manifest``."""
    return validate_manifest(json.loads(path.read_text(encoding="utf-8")))  # type: ignore[return-value]


def iter_manifest_tables(manifest: Mapping[str, Any]) -> Iterable[tuple[str, str, Mapping[str, Any]]]:
    """Yield ``(layer, table_name, entry)`` for every pinned table, sorted."""
    for layer in sorted(manifest["layers"]):
        for table_name in sorted(manifest["layers"][layer]["tables"]):
            yield layer, table_name, manifest["layers"][layer]["tables"][table_name]


# ---------------------------------------------------------------------------
# Determinism probe (canonical query + canonical serialization)
# ---------------------------------------------------------------------------

def canonical_probe_sql(column_names: Iterable[str]) -> str:
    """The canonical deterministic probe query for a pinned table.

    Grouped by ``match_date`` when the column exists (the per-partition
    profile the parity harness actually cares about), a bare ``COUNT(*)``
    otherwise. Both forms carry an explicit ``ORDER BY``/single-row shape so
    result bytes are order-stable across cold processes.
    """
    return GROUPED_PROBE_SQL if "match_date" in set(column_names) else COUNT_PROBE_SQL


def canonical_result_bytes(rows: Iterable[tuple]) -> bytes:
    """Serialize query rows to canonical bytes for cross-process comparison.

    ``repr()`` per value keeps types visible (a date can never collide with
    its string form) and is stable for a fixed interpreter — determinism is
    asserted as run1 == run2 on the same host/interpreter, never against a
    hardcoded literal hash.
    """
    return "".join("\t".join(repr(v) for v in row) + "\n" for row in rows).encode("utf-8")
