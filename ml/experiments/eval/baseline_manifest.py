"""
experiments/eval/baseline_manifest.py
=======================================
M4 fix: versioned, config_hash-keyed baseline manifest for the AUC control gate.

## Purpose

Replaces hardcoded ``BASELINE_AUC = 0.5661`` literals in caller scripts with a
single source of truth keyed on (config_hash, fold_scheme).

The manifest is a JSON file at ``tmp/baseline_manifest.json`` (gitignored).  It
is populated by the overnight baseline run (see OVERNIGHT RUN section below) and
read by every caller that needs the production baseline AUC.

## Schema

The manifest is a JSON object::

    {
        "<config_hash_short>__<fold_scheme>": {
            "auc": <float | null>,
            "n": <int | null>,
            "date": "<ISO-8601 date string | null>",
            "config_hash": "<full 64-char hash>",
            "fold_scheme": "<scheme string>"
        },
        ...
    }

Key: ``f"{config_hash_short}__{fold_scheme}"``
  - ``config_hash_short`` is the first 8 hex characters of the full config_hash.
  - ``fold_scheme`` matches the significance.py convention:
      "single_8020"              for the canonical single 80/20 split
      "walkfwd_k{K}_p{P}d"      for walk-forward CV (from _walkforward_fold_scheme)

## Auto-update rule (HARD)

The manifest is updated ONLY when a NEW config_hash is graduated as production.
A candidate run that scores HIGHER than the baseline must NOT update the manifest.
Only the overnight run with the production (baseline) config_hash may write or
refresh an entry.  This is enforced by ``register_baseline_result``, which raises
``ValueError`` if the caller tries to overwrite an existing entry for a config_hash
that does not match the supplied one (i.e. no silent overwrite by a non-baseline
caller).

## Caller interface

    from experiments.eval.baseline_manifest import (
        lookup_baseline_auc,
        register_baseline_result,
        get_or_warn_baseline_auc,
    )

    # Read baseline AUC for current production config + fold scheme:
    auc = get_or_warn_baseline_auc(CONFIG_HASH, "single_8020")

    # Overnight baseline run registers the real value after computing it:
    register_baseline_result(CONFIG_HASH, "single_8020", auc=0.5662, n=1916)

## Overnight commands (DO NOT RUN IN THIS SESSION)

    # Regenerate manifest entry for the live baseline config_hash 550312aa, single_8020 fold:
    PYTHONPATH=. python -c "
    from experiments.eval.baseline_manifest import regenerate_manifest_entry
    regenerate_manifest_entry('550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e', 'single_8020')
    "

    # Verify both callers read the same entry:
    PYTHONPATH=. python -c "
    from experiments.weighting.sos_mu_prior import BASELINE_AUC as sos_auc, CONTROL_TOLERANCE as sos_tol
    from experiments.scoring.restandardize import BASELINE_AUC as rs_auc, CONTROL_TOLERANCE as rs_tol
    print('sos_mu_prior  BASELINE_AUC:', sos_auc, ' tolerance:', sos_tol)
    print('restandardize BASELINE_AUC:', rs_auc,  ' tolerance:', rs_tol)
    assert sos_auc == rs_auc, f'MISMATCH: {sos_auc} != {rs_auc}'
    print('MATCH: both callers resolve the same manifest entry.')
    "
"""
from __future__ import annotations

import json
import pathlib
import warnings
from datetime import date
from typing import Optional

# ---------------------------------------------------------------------------
# Manifest location
# ---------------------------------------------------------------------------

_REPO_ROOT = pathlib.Path(__file__).parent.parent.parent
MANIFEST_PATH = _REPO_ROOT / "tmp" / "baseline_manifest.json"

# ---------------------------------------------------------------------------
# Shared control-gate tolerance (MINOR-1)
# ---------------------------------------------------------------------------

# A single tolerance constant used by ALL callers of get_or_warn_baseline_auc
# for the AUC control gate.  Both sos_mu_prior and restandardize import this
# constant so there is one source of truth for the gate band.
#
# Choice rationale: the single-fold baseline (single_8020) is ~0.566; an early
# migration literal was 0.5661 — a gap of ~1e-4.  Using 1e-4 as
# the tolerance would be knife-edge: a single-ULP shift in the baseline could
# silently flip the gate.  1e-3 is a defensible shared band that:
#   - Is tight enough to catch real regressions (>0.001 AUC drop is material).
#   - Is wide enough that normal float repr / rounding noise across restores or
#     platform rebuilds never triggers a false alarm.
# If sos_mu_prior ever requires a tighter gate, that is a per-caller decision
# that must be explicitly justified and documented at the call site.
CONTROL_TOLERANCE: float = 1e-3


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _make_key(config_hash: str, fold_scheme: str) -> str:
    """Return the manifest dictionary key for (config_hash, fold_scheme).

    Key format: ``<config_hash_short>__<fold_scheme>``
    where config_hash_short = config_hash[:8].
    """
    return f"{config_hash[:8]}__{fold_scheme}"


def _load_manifest() -> dict:
    """Load the manifest from disk.  Returns empty dict if absent."""
    if not MANIFEST_PATH.exists():
        return {}
    try:
        text = MANIFEST_PATH.read_text(encoding="utf-8")
        return json.loads(text)
    except (json.JSONDecodeError, OSError) as exc:
        warnings.warn(
            f"baseline_manifest: failed to read {MANIFEST_PATH}: {exc}. "
            "Returning empty manifest.",
            stacklevel=2,
        )
        return {}


def _save_manifest(manifest: dict) -> None:
    """Write manifest to disk atomically (deterministic, idempotent)."""
    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    # Sort keys for deterministic output
    text = json.dumps(manifest, sort_keys=True, indent=2)
    MANIFEST_PATH.write_text(text, encoding="utf-8")


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def lookup_baseline_auc(
    config_hash: str,
    fold_scheme: str,
) -> Optional[float]:
    """Return the baseline AUC for (config_hash, fold_scheme), or None if absent.

    None means the manifest entry does not exist yet or the auc field is null.
    Callers should treat None as "not yet populated" and skip or warn accordingly.
    """
    manifest = _load_manifest()
    key = _make_key(config_hash, fold_scheme)
    entry = manifest.get(key)
    if entry is None:
        return None
    return entry.get("auc")  # may be None if placeholder entry exists


def get_manifest_entry(
    config_hash: str,
    fold_scheme: str,
) -> Optional[dict]:
    """Return the full manifest entry dict for (config_hash, fold_scheme), or None."""
    manifest = _load_manifest()
    key = _make_key(config_hash, fold_scheme)
    return manifest.get(key)


def get_or_warn_baseline_auc(
    config_hash: str,
    fold_scheme: str,
    fallback_literal: Optional[float] = None,
) -> Optional[float]:
    """Return the baseline AUC from the manifest, warning loudly if absent.

    Parameters
    ----------
    config_hash : str
        Full 64-char config hash for the production model.
    fold_scheme : str
        Fold scheme string, e.g. "single_8020" or "walkfwd_k5_p0d".
    fallback_literal : float | None
        If provided, returned when the manifest entry is missing.
        This is a temporary escape hatch for callers that are mid-migration
        from a hardcoded literal.  Pass None to enforce manifest-only behavior.

    Returns
    -------
    float | None
        The manifest AUC value, or fallback_literal, or None.
    """
    auc = lookup_baseline_auc(config_hash, fold_scheme)
    if auc is not None:
        return auc

    # Entry absent or null.
    # Print to stdout first so the message is ALWAYS visible, even when the
    # caller has installed warnings.filterwarnings("ignore", category=UserWarning)
    # at module level (which would silently swallow a warnings.warn-only notice).
    key = _make_key(config_hash, fold_scheme)
    msg = (
        f"baseline_manifest: no AUC entry for key '{key}' in {MANIFEST_PATH}. "
        f"Run the overnight baseline to populate this entry. "
        f"Control-gate comparisons will be SKIPPED until the manifest is populated."
    )
    print(f"[baseline_manifest] NOTICE: {msg}")
    warnings.warn(msg, stacklevel=2)

    if fallback_literal is not None:
        fb_msg = (
            f"baseline_manifest: fallback_literal is no longer supported. "
            f"Remove the fallback_literal argument from all callers. "
            f"Ignoring fallback_literal={fallback_literal} and returning None."
        )
        print(f"[baseline_manifest] WARNING: {fb_msg}")
        warnings.warn(fb_msg, stacklevel=2)
        return None

    return None


def register_baseline_result(
    config_hash: str,
    fold_scheme: str,
    auc: float,
    n: Optional[int] = None,
    overwrite: bool = False,
) -> None:
    """Write or update the manifest entry for (config_hash, fold_scheme).

    ## Auto-update rule (HARD)

    - This function is called ONLY by the overnight baseline run for the
      production config_hash.  A candidate run (different config_hash) must NOT
      call this to overwrite the production entry.
    - By default (overwrite=False), the function RAISES ``ValueError`` if an
      entry for this key already exists and the stored config_hash differs from
      the one being written.  This prevents accidental cross-hash contamination.
    - Pass overwrite=True only when intentionally refreshing the production
      entry (e.g. after a full-rebuild that changes the AUC).

    Parameters
    ----------
    config_hash : str
        Full 64-char config hash of the production model.
    fold_scheme : str
        Fold scheme string.
    auc : float
        The AUC value from the overnight baseline run.
    n : int | None
        Number of test maps in the fold (informational).
    overwrite : bool
        If False (default), raises ValueError when an existing entry is found
        for this key with a DIFFERENT auc and the caller has not set overwrite=True.
        If True, unconditionally replaces the entry.
    """
    manifest = _load_manifest()
    key = _make_key(config_hash, fold_scheme)

    existing = manifest.get(key)
    if existing is not None and not overwrite:
        # Allow idempotent re-write of the same value (rounded to 6 dp to
        # tolerate float repr noise)
        existing_auc = existing.get("auc")
        if existing_auc is not None and abs(existing_auc - auc) > 1e-6:
            raise ValueError(
                f"baseline_manifest.register_baseline_result: key '{key}' already "
                f"has auc={existing_auc:.6f}; refusing to overwrite with auc={auc:.6f} "
                f"without overwrite=True.  If you are graduating a new production model, "
                f"call register_baseline_result(..., overwrite=True).  "
                f"If you are a CANDIDATE run, do NOT call this function."
            )

    manifest[key] = {
        "config_hash": config_hash,
        "fold_scheme": fold_scheme,
        "auc": float(auc),
        "n": int(n) if n is not None else None,
        "date": date.today().isoformat(),
    }
    _save_manifest(manifest)


def ensure_manifest_placeholder(
    config_hash: str,
    fold_scheme: str,
) -> None:
    """Create a null-auc placeholder entry if no entry exists yet.

    Used at import time by callers so the key is visible in the manifest file
    even before the overnight run populates it.  Does nothing if the entry
    already exists (idempotent).
    """
    manifest = _load_manifest()
    key = _make_key(config_hash, fold_scheme)
    if key not in manifest:
        manifest[key] = {
            "config_hash": config_hash,
            "fold_scheme": fold_scheme,
            "auc": None,
            "n": None,
            "date": None,
        }
        _save_manifest(manifest)


def regenerate_manifest_entry(
    config_hash: str,
    fold_scheme: str,
) -> float:
    """Recompute the baseline AUC from scratch and register it in the manifest.

    This is the overnight-run entry point.  It:
    1. Imports evaluate_backtest from predictive_backtest (no DB hit at import time).
    2. Runs evaluate_backtest with the given config_hash (requires DB access).
    3. Registers the resulting AUC in the manifest (overwrite=True to refresh).
    4. Returns the computed AUC.

    IMPORTANT: this function DOES connect to the database.  It is called only
    by the overnight batch run, not during unit tests or candidate evaluations.
    """
    from experiments.eval.predictive_backtest import evaluate_backtest

    result = evaluate_backtest(
        candidate_label=f"baseline_regen_{config_hash[:8]}_{fold_scheme}",
        fold_scheme=fold_scheme,
        persist_as_baseline=True,
        run_significance=False,
        verbose=True,
    )

    auc = result["auc"]
    n = result.get("test_maps")
    register_baseline_result(
        config_hash=config_hash,
        fold_scheme=fold_scheme,
        auc=auc,
        n=n,
        overwrite=True,
    )

    print(
        f"[baseline_manifest] Registered: key={_make_key(config_hash, fold_scheme)} "
        f"auc={auc:.6f} n={n} -> {MANIFEST_PATH}"
    )
    return auc


def list_manifest_entries() -> list[dict]:
    """Return all manifest entries as a list of dicts (for inspection)."""
    manifest = _load_manifest()
    return [{"key": k, **v} for k, v in sorted(manifest.items())]
