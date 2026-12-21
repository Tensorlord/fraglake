"""Delta lake target selection for the silver maintenance job.

DESIGN (owner decision, 2026-07-24): the storage
backend is config-driven and the data source is never hardcoded. Since the
shared lake-access primitives the only target is OVH Object Storage
("ovh"); the local MinIO target and its ``CS2_MINIO_*`` variables are gone.

WHY THIS IS A SAFETY PROPERTY, NOT ERGONOMICS: the recurring silver
maintenance job VACUUMS. A silent default that resolves to the wrong lake
does not merely misconfigure -- it deletes files from a store the operator
did not intend to touch, while the intended store keeps accumulating
orphans and the job reports green. Resolution here FAILS CLOSED: an
unset/unrecognised CS2_DELTA_TARGET raises before any table is even listed,
and the lake settings come from the ``OVH_S3_*`` contract (all five variables
required, none with a default) through
``cs_platform_common.lake_access.LakeSettings``.

This module authors no credential path of its own: ``OvhDeltaTarget`` wraps a
validated ``LakeSettings`` behind the small structural shape
(``DeltaLakeConfig``) that every ``silver.maintenance.delta_ops`` helper
expects by duck typing, and takes the delta-rs storage options from
``lake_access.storage_options``.
"""
from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from cs_platform_common.lake_access import LakeSettings, RedactedOptions
from cs_platform_common.lake_access import storage_options as lake_storage_options

from silver.maintenance.delta_ops import DeltaStorageConfig

logger = logging.getLogger(__name__)

_TARGET_VAR = "CS2_DELTA_TARGET"
_EXPECTED_BUCKET_VAR = "CS2_DELTA_EXPECTED_BUCKET"
_TARGETS: tuple[str, ...] = ("ovh",)

# assert_endpoint_matches_target cross-checks the resolved BUCKET (the actual
# unambiguous discriminator) and the HOST against the target before any
# destructive stage. The contract validates the SHAPE of the bucket name, not
# which bucket it is, so this guard stays: the operator names the one bucket
# maintenance may delete from in CS2_DELTA_EXPECTED_BUCKET, separately from the
# OVH_S3_BUCKET the settings are read from.
_OVH_ENDPOINT_HOST_SUFFIX = ".io.cloud.ovh.net"


class DeltaTargetError(RuntimeError):
    """Raised when the storage backend cannot be safely resolved: an
    unset/unrecognised CS2_DELTA_TARGET, an unset CS2_DELTA_EXPECTED_BUCKET, or
    (assert_endpoint_matches_target) a resolved endpoint or bucket that does not
    match what the operator configured.
    Always fail-closed -- never falls back to a default backend."""


class DeltaLakeConfig(DeltaStorageConfig, Protocol):
    """The structural shape every silver.maintenance.delta_ops helper
    depends on, PLUS `.target` -- the one extra field delta_backend.py
    itself needs (for assert_endpoint_matches_target/resolve_delta_config)
    that delta_ops.py's own helpers never read.

    The shared base :class:`silver.maintenance.delta_ops.DeltaStorageConfig`
    is now hoisted into delta_ops.py and defines the S3/Delta attributes the
    helpers actually consume. This Protocol extends it only with `target`,
    keeping the two concerns separate: delta_ops.py does not care about the
    backend label, and delta_backend.py does not re-declare the storage
    contract.

    OvhDeltaTarget below satisfies the base protocol with no inheritance
    relationship and adds `target`; this Protocol exists to document and
    typecheck the contract the recurring job relies on.

    n10: `@runtime_checkable` was removed (round 4). Nothing anywhere
    isinstance-checks this Protocol, so the decorator advertised a runtime
    capability no caller used -- and for a Protocol of properties,
    `isinstance` would only ever check that the attribute NAMES exist, never
    their types, so it would be a misleading check to add later. If a runtime
    check is ever genuinely wanted, re-add the decorator in the same change
    as the isinstance call, not before it.

    Members inherited from :class:`DeltaStorageConfig` are declared as
    read-only properties because the adapters expose them as properties and
    because frozen dataclass fields satisfy a property-shaped Protocol member
    for both type checkers and duck typing.
    """

    @property
    def target(self) -> str: ...

    @property
    def expected_bucket(self) -> str: ...


@dataclass(frozen=True)
class OvhDeltaTarget:
    """Adapts a validated ``lake_access.LakeSettings`` to the shape the
    ``silver.maintenance.delta_ops`` helpers consume. This class never reads
    OVH_S3_* env vars itself and never re-validates settings it did not
    resolve.

    AC11: AWS_S3_ALLOW_UNSAFE_RENAME=true is added here for every OVH write
    (a vacuum commit, a set_table_properties commit, an optimize.compact()
    commit) because delta-rs refuses an S3 rename without a DynamoDB
    LockClient, and OVH has none configured. This is a single-writer-only
    escape hatch: once set, there is no lock client left to reject a
    concurrent second writer. That is exactly why AC4's in-flight-rebuild
    guard is correctness-critical (not hygiene) on this branch -- it is the
    only in-repo protection left in the OVH write path.

    m6 (round 4) -- what that guard does and does NOT cover, corrected here
    because an earlier version of this docstring implied full protection.
    assert_no_rebuild_in_flight() is a START-OF-RUN check (one 30-minute
    writer-quiet-period scan before the per-table loop), not a lease held
    across the ~55s of commits that follow, and max_active_runs=1 only stops
    the maintenance DAG overlapping ITSELF.

    Real mutual exclusion for the DAG-scheduled path now exists,
    added at the Airflow layer rather than in this guard. The maintenance
    DAG's `run_silver_maintenance` task
    (`pipeline/dags/tasks/silver_delta_maintenance_tasks.py`) joins
    every slot of the pool `lake_runs` -- the pool of every lake run task,
    `cs2_silver_duckdb`'s `build_window` among them
    (`pipeline/dags/tasks/lake_run_tasks.py`; it was formerly `silver_pool`).
    Airflow pools are enforced globally, so the two DAGs'
    writer tasks serialise: a rebuild that starts after the guard passes
    still cannot run its lake run concurrently with the maintenance task,
    because the maintenance task holds all the slots and a window task needs
    one (a lake run started by hand is not bound by the pool). This was
    chosen over creating a second, dedicated pool (redundant -- the pool
    already existed) and over a lease/DynamoDB-compatible LockClient (more coverage,
    more infra to build and operate); see
    SILVER_MAINTENANCE_RUNBOOK.md's AC11 section for the full trade-off,
    including the accepted cost that maintenance now QUEUES behind a long
    rebuild rather than racing it. Residual: an ad-hoc CLI invocation
    (`python -m silver.maintenance.silver_delta_maintenance run`) never
    goes through Airflow's scheduler, so it bypasses the pool and still
    relies solely on this guard, same as before.
    """

    settings: LakeSettings
    expected_bucket: str
    target: str = "ovh"

    @property
    def bucket(self) -> str:
        return self.settings.bucket

    @property
    def endpoint(self) -> str:
        return self.settings.endpoint_url

    @property
    def endpoint_host_port(self) -> str:
        return self.settings.endpoint_host

    def storage_options(self) -> RedactedOptions:
        return lake_storage_options(self.settings, allow_unsafe_rename=True)


def resolve_requested_target_label(
    target: str | None, environ: Mapping[str, str] | None = None
) -> str:
    """Derive the target label the OPERATOR asked for, independently of
    whatever resolve_delta_config() later returns on the resolved config
    object (m4). Every caller of assert_endpoint_matches_target must pass
    an `expected_target` derived this way -- never `config.target` read
    back off the very config object being checked, which would make the
    cross-check a tautology (it can never fail, since a resolved config's
    `.target` is always set to whatever was asked). Shared by main() (CLI)
    and pipeline.dags.tasks.silver_delta_maintenance_tasks (Airflow) so the
    two callers can't drift.

    ``environ`` defaults to the process environment (this is the factory's
    read of ``CS2_DELTA_TARGET``); tests pass a mapping.
    """
    source = os.environ if environ is None else environ
    return (target if target is not None else source.get(_TARGET_VAR, "")).strip().lower()


def resolve_delta_config(
    target: str | None = None, environ: Mapping[str, str] | None = None
) -> DeltaLakeConfig:
    """Resolve the active Delta lake backend.

    FAILS CLOSED (AC7): `target` (or, if omitted, the CS2_DELTA_TARGET env
    var) must be exactly "ovh". Anything else -- unset, blank, or an
    unrecognised value (including the removed "minio") -- raises
    DeltaTargetError before any table is listed or any S3 call is made. There
    is no implicit default. The lake settings come from the OVH_S3_*
    contract via ``LakeSettings.from_environment`` (a missing or malformed
    variable raises ``LakeSettingsError`` naming it, never a value).
    CS2_DELTA_EXPECTED_BUCKET, the bucket the destructive stages are allowed to
    run against, is required too and has no default.
    """
    resolved = resolve_requested_target_label(target, environ)
    if resolved not in _TARGETS:
        shown = repr(resolved) if resolved else "<unset>"
        raise DeltaTargetError(
            f"{_TARGET_VAR} must be one of {_TARGETS}; got {shown}. Refusing "
            "to start -- this job vacuums, so a silent default would risk "
            "deleting files from the wrong store. Set CS2_DELTA_TARGET "
            "explicitly to 'ovh'."
        )
    source = os.environ if environ is None else environ
    expected_bucket = source.get(_EXPECTED_BUCKET_VAR, "").strip()
    if not expected_bucket:
        raise DeltaTargetError(
            f"{_EXPECTED_BUCKET_VAR} is not set. It names the one bucket this job may "
            "delete files from and has no default. Refusing to start."
        )
    return OvhDeltaTarget(
        settings=LakeSettings.from_environment(environ), expected_bucket=expected_bucket
    )


def assert_endpoint_matches_target(config: DeltaLakeConfig, expected_target: str) -> None:
    """AC9 precondition, called immediately before any destructive stage
    (vacuum in particular): verify the RESOLVED config's target label
    matches what the operator configured, AND cross-check the resolved
    BUCKET (against CS2_DELTA_EXPECTED_BUCKET, carried on the config) and HOST
    are consistent with that target. This is a live assertion re-run at the call site, not a one-time check at resolve
    time -- so it still catches a config object threaded through the wrong
    destructive call. Vacuuming the wrong store is unrecoverable, so this
    raises rather than logging.
    """
    if config.target != expected_target:
        raise DeltaTargetError(
            f"Resolved backend target {config.target!r} does not match "
            f"configured target {expected_target!r} -- refusing to run any "
            "destructive stage."
        )
    # Fail closed on an unrecognised target label rather than falling
    # through the branch below as a silent no-op. See
    # SILVER_MAINTENANCE_RUNBOOK.md, "`assert_endpoint_matches_target` now
    # fails closed on an unrecognised label".
    if expected_target not in _TARGETS:
        raise DeltaTargetError(
            f"expected_target={expected_target!r} is not a recognised "
            f"target label {_TARGETS} -- refusing to run any destructive "
            "stage."
        )
    host = config.endpoint_host_port.split(":", 1)[0].lower()
    if expected_target == "ovh":
        if config.bucket != config.expected_bucket:
            raise DeltaTargetError(
                f"target=ovh but resolved bucket {config.bucket!r} != "
                f"{_EXPECTED_BUCKET_VAR} {config.expected_bucket!r} -- refusing to run any "
                "destructive stage against an unexpected bucket."
            )
        if not config.endpoint.startswith("https://"):
            raise DeltaTargetError(
                f"target=ovh but resolved endpoint {config.endpoint!r} is "
                "not https:// -- refusing to run any destructive stage."
            )
        if not host.endswith(_OVH_ENDPOINT_HOST_SUFFIX):
            raise DeltaTargetError(
                f"target=ovh but resolved host {host!r} does not end with "
                f"{_OVH_ENDPOINT_HOST_SUFFIX!r} -- this does not look like "
                "an OVH endpoint. Refusing to run any destructive stage."
            )
    # n5: library code -- use logging, matching
    # pipeline/dags/tasks/silver_delta_maintenance_tasks.py (the CLI stage
    # wrappers in silver_delta_maintenance.py's own main() still print, since
    # that IS this process's user-facing stdout). That
    # assumed the CLI actually surfaces this module's logger.info() calls --
    # it did not, until logging.basicConfig() was added to main()
    # (silver_delta_maintenance.py); before that fix this line was silently
    # dropped on the bare CLI path (no handler configured, logging.lastResort
    # only surfaces WARNING+). Still library code, still uses logging -- the
    # fix was in the CLI entry point, not here.
    logger.info(
        "CONFIRMED destructive-stage precondition: target=%s bucket=%s endpoint=%s",
        config.target, config.bucket, config.endpoint,
    )
