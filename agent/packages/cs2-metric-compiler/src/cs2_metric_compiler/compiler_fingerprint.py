"""Content-derived, platform-independent fingerprint of the SQL compiler.

``compiler.py`` used to carry a hand-maintained ``COMPILER_VERSION`` string
constant that nothing ever read; an earlier change deleted it as dead and replaced it
with an ACTUAL content identity: ``COMPILER_SOURCE_CHECKSUM``, at that time,
was a sha256 over a newline-joined per-file-digest manifest of the compiler's
declared source set -- ``compiler.py`` and ``validator.py``, the two modules
whose content determines the SQL a ``MetricSqlCompiler`` renders for a given
``MetricQuery``. (That manifest shape is HISTORICAL: the change described below
replaces it with a ``{"version": ..., "files": {...}}`` payload -- see
``compute_compiler_source_checksum``'s docstring for the current shape.)

**A later change deliberately REVERSES that deletion**: operators need
a legible label alongside the 64-hex digest, not just the digest. This module
now ALSO declares ``COMPILER_VERSION`` -- a short, human-readable label,
mirroring ``semantic_registry.catalog.REGISTRY_VERSION`` -- and ties it
STRUCTURALLY into the checksum (mechanism (b), exactly like
``REGISTRY_VERSION``/``EXPECTED_REGISTRY_CHECKSUM``): the label is part of the
hash INPUT, not a sidecar next to it, so a label bump alone moves the checksum.
The label deliberately lives HERE, not in ``compiler.py`` -- ``compiler.py`` is
itself one of the declared ``COMPILER_SOURCE_FILES``, so declaring the label
there would double-count it (the label would enter the checksum twice: once
as hashed file content, once as the label) and collide with
``tests/test_compiler_fingerprint.py::test_declared_source_set_is_compiler_and_validator``.

Design (collision-resistant, deterministic across OS/locale):

1. For each declared file, read its RAW BYTES (never ``read_text()``, which
   decodes using a locale-dependent codec -- cp1250/cp1252 on this project's
   Windows dev boxes vs UTF-8 elsewhere) and normalize CRLF -> LF so a
   Windows checkout (core.autocrlf converting LF -> CRLF on checkout) and a
   Linux/CI checkout (LF as committed) hash identically. Hash those
   normalized bytes with sha256.
2. Build a payload dict shaped like the registry's own
   ``{"version": ..., "metrics": ..., "semantic_models": ...}``:
   ``{"version": COMPILER_VERSION, "files": {...}}``, where ``"files"`` maps
   each declared filename to its per-file hex digest. Serialize with
   ``json.dumps(..., sort_keys=True, separators=(",", ":"))`` for a canonical
   byte representation, and sha256 that.

Per-file digests are hashed independently (not concatenated then hashed as a
single blob) specifically to be collision-resistant against a length-extension
or boundary-shifting attack across files (e.g. content moved from the end of
one file to the start of the next would change both files' bytes, but a naive
concatenation could theoretically still collide on a boundary shift). Keeping
them as distinct JSON object entries (rather than joining into one string)
preserves that property under the dict-payload shape. One property the OLD
newline-joined manifest had that this dict payload does NOT: the checksum is
now insensitive to the ORDER and MULTIPLICITY of ``source_files`` -- a
``dict``'s keys collapse duplicates and ``json.dumps(..., sort_keys=True)``
serializes them in sorted key order regardless of insertion order, so passing
``source_files`` reordered or with a repeated entry produces the identical
digest. This is harmless here because the declared SET itself is pinned
separately (``test_declared_source_set_is_compiler_and_validator`` asserts
``COMPILER_SOURCE_FILES == ("compiler.py", "validator.py")`` exactly) --
nothing relies on the checksum to detect a reordered/duplicated file list.

Because ``COMPILER_VERSION`` lives in THIS file (which is never itself hashed
-- it is not in ``COMPILER_SOURCE_FILES``), it enters the payload for every
``compute_compiler_source_checksum()`` call regardless of ``source_dir``,
including the scratch-directory calls the CRLF/LF-determinism and
boundary-shift tests make. Those tests' premise (a purely file-derived
checksum) does not hold literally anymore, but their assertions (determinism
across line-ending variants; sensitivity to a declared-file edit; insensitivity
to an undeclared-file edit) still pass unchanged, since the label is constant
across every such comparison.

A third change deleted the hand-maintained
``EXPECTED_COMPILER_CHECKSUM`` pin and its boot-time verifier
(``_verify_compiler_checksum_pin``): the pin imposed a "re-bump the literal
on every byte change" tax on ``compiler.py``/``validator.py`` without adding
safety beyond what review already provides. The COMPUTED checksum below
survives untouched -- it is threaded into the compiled-query cache key (see
``compiler.py`` and ``compiled_query_cache.py``), where a content change
simply yields a fresh key, which is the correct cache behavior. The
merge (origin/main into the integration branch) honors that deletion: the
``COMPILER_VERSION`` label and its hash-input mechanism survive,
the pin and verifier do NOT.

Constraint: this checksum (and ``COMPILER_VERSION``) is a server-side
operator-audit invariant only. It must never be threaded onto
``MetricProvenance`` or any other client-visible/``model_dump_client_safe``
surface -- that remains true here; nothing in this module touches contracts.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Final

# The compiler's declared source set: every module whose content participates
# in the SQL a MetricSqlCompiler renders. Adding a new file to this tuple is a
# conscious, reviewed decision -- exactly like a REGISTRY_VERSION bump in
# catalog.py or a re-pin of data/registry/registry.lock.json.
COMPILER_SOURCE_FILES: tuple[str, ...] = ("compiler.py", "validator.py")

# Human-readable compiler version label (reverses the earlier
# deletion of the old dead COMPILER_VERSION constant -- see module docstring).
# Mirrors semantic_registry.catalog.REGISTRY_VERSION's "YYYY.MM.vN" convention.
# Lives HERE (not in compiler.py) so it is never double-hashed: it is taken as
# a hash INPUT (mechanism (b), see compute_compiler_source_checksum) rather
# than a file whose bytes get hashed. Bump this deliberately whenever the
# compiler's semantic behavior changes and operators should see a legible
# version change alongside the digest.
COMPILER_VERSION: Final[str] = "2026.07.v1"

_SOURCE_DIR = Path(__file__).resolve().parent


def compute_file_digest(path: Path) -> str:
    """Return the sha256 hex digest of ``path``'s content, byte-normalized.

    Reads raw bytes -- never ``read_text()`` -- so no locale-dependent codec
    is ever involved, then normalizes CRLF line endings to LF so the digest
    is identical whether ``path`` was checked out with Windows CRLF endings
    or committed/checked-out LF endings.
    """
    raw = path.read_bytes().replace(b"\r\n", b"\n")
    return hashlib.sha256(raw).hexdigest()


def compute_compiler_source_checksum(
    *,
    source_dir: Path | None = None,
    source_files: Sequence[str] = COMPILER_SOURCE_FILES,
    version: str | None = None,
) -> str:
    """Compute the compiler's content-derived checksum over ``source_files``.

    Builds a payload shaped exactly like the registry's own
    ``SemanticMetricRegistry._calculate_checksum`` payload:
    ``{"version": <version>, "files": {"<filename>": "<hex digest>", ...}}``.
    Serializes it canonically (``json.dumps(..., sort_keys=True,
    separators=(",", ":"))``) and sha256-hashes the result -- mechanism (b):
    the version is a hash INPUT, so a version-only bump moves the
    checksum exactly as a file-content edit does.

    ``source_dir`` defaults to this module's own directory (where
    ``compiler.py`` and ``validator.py`` live); a caller may override it for
    testing (e.g. a ``tmp_path`` fixture proving CRLF/LF determinism).
    ``version`` defaults to the live ``COMPILER_VERSION`` -- read dynamically
    (looked up by name below, not bound as a literal default) so a caller can
    either pass an explicit override (e.g. to prove a version-only bump moves
    the checksum) or rely on the current module-level version.
    """
    directory = source_dir or _SOURCE_DIR
    version = COMPILER_VERSION if version is None else version
    file_digests = {
        filename: compute_file_digest(directory / filename) for filename in source_files
    }
    payload = {"version": version, "files": file_digests}
    # This canonical-JSON-then-sha256 step duplicates
    # SemanticMetricRegistry._hash_payload verbatim. That duplication is
    # intentional (a stated non-goal) -- extracting the eventual shared
    # helper is separate work; do not "helpfully" DRY this up here.
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# Computed eagerly at import (cheap: two small, known-local file reads) --
# this is a pure computation, not a verification. It carries no side effect
# and raises nothing, so import-time evaluation is safe for every consumer
# (including pytest collection of anything that transitively imports this
# module).
COMPILER_SOURCE_CHECKSUM = compute_compiler_source_checksum()
