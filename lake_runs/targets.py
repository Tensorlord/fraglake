"""Which lake prefix a run writes and which silver it reads.

A writing run names exactly one target: a scratch name, or the live prefix typed out in full. There
is no default, so a live prefix cannot be written by leaving something out. All prefixes are keys
inside the lake bucket; the bucket itself comes from the ``OVH_S3_BUCKET`` contract in the
container.
"""

from __future__ import annotations

import re

SCRATCH_ROOT = "scratch/lake-runs"
LIVE_SILVER_PREFIX = "silver"
LIVE_GOLD_V2_PREFIX = "warehouse/gold_v2"

# The live prefix each writing kind may be pointed at.
LIVE_WRITE_PREFIXES = {"silver": LIVE_SILVER_PREFIX, "gold": LIVE_GOLD_V2_PREFIX}
_SCRATCH_LAYERS = {"silver": "silver", "gold": "gold_v2"}

# One path segment: a name can never leave the scratch root.
_SCRATCH_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,40}")
_SCRATCH_SOURCE = "scratch:"
LIVE_SOURCE = "live"


class TargetError(ValueError):
    """The write target or the silver source of a run is missing, ambiguous or not allowed."""


def scratch_prefix(name: str, layer: str) -> str:
    """``scratch/lake-runs/<name>/<layer>``."""
    if not isinstance(name, str) or not _SCRATCH_NAME.fullmatch(name):
        raise TargetError(
            "a scratch name is 1-41 characters of a-z, 0-9, '_' and '-', "
            "starting with a letter or digit"
        )
    return f"{SCRATCH_ROOT}/{name}/{layer}"


def write_prefix(kind: str, scratch: str | None, write_live: str | None) -> str | None:
    """The prefix a run of ``kind`` writes; ``None`` for a read-only kind."""
    if kind not in LIVE_WRITE_PREFIXES:
        if scratch is not None or write_live is not None:
            raise TargetError(f"a {kind} run writes nothing to the lake and takes no write target")
        return None
    if (scratch is None) == (write_live is None):
        raise TargetError(
            f"a {kind} run needs exactly one write target: --scratch NAME, or "
            f"--write-live {LIVE_WRITE_PREFIXES[kind]} to write the live prefix"
        )
    if write_live is None:
        return scratch_prefix(scratch, _SCRATCH_LAYERS[kind])
    if write_live != LIVE_WRITE_PREFIXES[kind]:
        raise TargetError(
            f"--write-live of a {kind} run must be exactly {LIVE_WRITE_PREFIXES[kind]!r}"
        )
    return write_live


def legacy_gold_prefix(scratch: str | None) -> str:
    """Where a stray legacy gold write would land: always scratch, the legacy prefix is frozen."""
    if scratch is None:
        return f"{SCRATCH_ROOT}/live-gold-v2/legacy-gold"
    return scratch_prefix(scratch, "gold")


def silver_source_prefix(source: str | None) -> str:
    """The silver prefix named by ``live`` or ``scratch:NAME``."""
    if source == LIVE_SOURCE:
        return LIVE_SILVER_PREFIX
    if isinstance(source, str) and source.startswith(_SCRATCH_SOURCE):
        return scratch_prefix(source.removeprefix(_SCRATCH_SOURCE), "silver")
    raise TargetError("--silver must be 'live' or 'scratch:NAME'")


def check(
    kind: str, scratch: str | None, write_live: str | None, silver_source: str | None
) -> None:
    """Refuse a combination of targets and source that a run of ``kind`` may not have."""
    write_prefix(kind, scratch, write_live)
    if kind == "silver":
        if silver_source is not None:
            raise TargetError("a silver run reads bronze and takes no --silver")
        return
    silver_source_prefix(silver_source)
    if write_live is not None and silver_source != LIVE_SOURCE:
        raise TargetError("live gold is built from live silver only: use --silver live")
