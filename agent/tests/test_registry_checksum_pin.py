"""Governance gate for the externalized metric/semantic-model catalog.

DEFAULT_METRICS / DEFAULT_SEMANTIC_MODELS moved from inline Python dict/tuple
literals in ``catalog.py`` to packaged YAML data files under
``cs2_semantic_registry/data/registry/``. This module is the load-bearing
canonical-hash test the acceptance criteria call for:

  1. Loading the packaged YAML and building the registry must reproduce the
     exact MODEL-BASED checksum (``SemanticMetricRegistry.checksum`` /
     ``_calculate_checksum``) pinned in ``data/registry/registry.lock.json``
     (the pin VALUE moved out of ``catalog.py`` into the lock file;
     ``catalog.EXPECTED_REGISTRY_CHECKSUM`` remains as a read view of it).
  2. That checksum must equal the last CONSCIOUSLY RE-ANCHORED value (originally
     the checksum computed from the inline Python-literal catalog before the
     externalization; since then each deliberate catalog change re-anchors
     it -- see the _PRE_MOVE_CHECKSUM comment below for the full history).
  3. ``get_registry()`` (the real production loader) must boot cleanly against
     the pinned value.
  4. A tampered catalog (e.g. an unreviewed ``acceptance.status`` flip) must
     change the checksum and must be refused at boot by
     ``_verify_default_registry_checksum_pin`` -- this is the CI invariant that
     no acceptance-status flip (or any other catalog edit) can ship without a
     conscious pin regeneration (`cs2-agent registry pin --write`).
  5. The pin check must NOT fire for a test that monkeypatches
     ``DEFAULT_METRICS`` via ``unittest.mock.patch.object`` (the pattern
     ``test_registry_cache.py`` uses to exercise cache invalidation) -- those
     intentionally swap catalog content and must keep working.
  6. The lock file's ``accepted_count`` invariant catches a silent
     ``acceptance.status`` flip BY NAME (the offending metric id appears in
     the failure), which the opaque checksum alone cannot.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

import cs2_semantic_registry.catalog as _catalog_module
import cs2_semantic_registry.registry as _reg_module
from cs2_analytics_agent.interfaces.cli import app as cli_app
from cs2_semantic_registry.catalog import (
    DEFAULT_METRICS,
    DEFAULT_SEMANTIC_MODELS,
    EXPECTED_REGISTRY_CHECKSUM,
    REGISTRY_LOCK,
    REGISTRY_VERSION,
    RegistryLock,
    load_registry_lock,
)
from cs2_semantic_registry.registry import (
    SemanticMetricRegistry,
    compute_registry_lock,
    get_registry,
)

# Checksum computed from the ORIGINAL inline Python-literal DEFAULT_METRICS /
# DEFAULT_SEMANTIC_MODELS in catalog.py, captured immediately before the
# move to packaged YAML data files, THEN re-anchored for the
# metric graduation merged in alongside it (14 player_round_combat
# metrics staged -> accepted), THEN re-anchored repeatedly across the
# source_view repoint (to the governed main.agent.* thin-alias views, plus a
# text-only acceptance-evidence rewording), the new `team_map` semantic
# model (+ 6 new team.* metrics, plus a text-only half-win-rate caveat fix),
# and the opponent-tier bridge (`opponent_tier` added to the `team_map`
# model and to the allowed_dimensions/allowed_filters of
# team.combat_round_win_rate, team.economy_buy_conversion_rate and all 6
# team_map metrics, plus 1 new staged metric team.map_win_rate_vs_tier),
# THEN re-anchored on main for the ordered-window / last-N primitive
# (new optional MetricDefinition.window field + the staged player.form_last_5
# metric -- REGISTRY_VERSION 2026.07.v1 -> 2026.07.v2) and the dispersion
# primitive (new optional MetricComposition.dispersion field +
# SemanticModel.period_keys + 3 new staged dispersion metrics --
# REGISTRY_VERSION 2026.07.v2 -> 2026.07.v3), and the integration merge,
# whose union of the two branches' disjoint metric additions (7 team.* + 4
# player.*) hashes to neither parent's value -- 36 metrics / 2 semantic models,
# REGISTRY_VERSION unchanged at 2026.07.v3 (a content-only change; the version
# tracks schema, not catalog contents), THEN re-anchored for the own-team
# HLTV rank bridge (`team_tier` / `team_world_rank` added to the player_round
# semantic model and to the allowed_dimensions/allowed_filters of the 5
# evidence-view player metrics + 9 composed player_round metrics, plus
# as-of/unranked caveats on each -- content-only, REGISTRY_VERSION unchanged),
# THEN re-anchored again for the bridge's semantic fix (exclusive-band caveat
# added to all 14 metrics -- 'top10' = ranks 1-10, 'top20' = ranks 11-20,
# cumulative top-N via team_world_rank <= N -- plus a top-20 example on
# player.opening_success_rate; content-only, REGISTRY_VERSION unchanged),
# THEN re-anchored for a text-only edit of the acceptance evidence (references to
# material outside the repository removed; REGISTRY_VERSION unchanged).
# Each re-anchor is a conscious, reviewed content change, not a silent one.
# Must never drift further without an equally conscious pin bump: a mismatch
# here means the catalog changed underneath this pin.
_PRE_MOVE_CHECKSUM = "69152db6f78cf0b062cbfffe227b5e530cfb97a782ddaf3f6a19ead3f3414332"


def _build_default_registry() -> SemanticMetricRegistry:
    return SemanticMetricRegistry.from_raw(
        DEFAULT_METRICS,
        version=REGISTRY_VERSION,
        raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
    )


def test_yaml_loaded_checksum_matches_pin_and_pre_move_value() -> None:
    """Canonical-hash test: load YAML -> checksum == pin AND == pre-move value."""
    registry = _build_default_registry()
    assert registry.checksum == EXPECTED_REGISTRY_CHECKSUM
    assert registry.checksum == _PRE_MOVE_CHECKSUM


def test_get_registry_boots_cleanly_against_the_pinned_checksum() -> None:
    """The real production loader must currently satisfy the boot-time pin."""
    _reg_module.reset_registry_cache()
    try:
        registry = get_registry()
        assert registry.checksum == EXPECTED_REGISTRY_CHECKSUM
    finally:
        _reg_module.reset_registry_cache()


def test_metric_count_matches_lock_file() -> None:
    """The hardcoded ``== 36`` assertion is retired: the expected
    metric count is now DERIVED from the lock file, so a deliberate catalog
    growth only has to move in one place (registry.lock.json, regenerated by
    `cs2-agent registry pin --write`)."""
    assert len(DEFAULT_METRICS) == REGISTRY_LOCK.metric_count
    assert len(DEFAULT_SEMANTIC_MODELS) == 2


def test_lock_file_registry_version_matches_catalog_version() -> None:
    """REGISTRY_VERSION lives in two places (catalog.py constant + lock file
    field) -- this parity check is the single-source guard between them."""
    assert REGISTRY_LOCK.registry_version == REGISTRY_VERSION


def _assert_accepted_count_matches_lock(
    metrics: tuple[dict[str, Any], ...],
    lock: RegistryLock,
) -> None:
    """Assert the lock's accepted_count against a metrics tuple, naming names.

    On drift the message lists the accepted and staged metric ids explicitly,
    so a single silent ``acceptance.status`` flip is visible BY NAME (the
    flipped metric shows up in the wrong list) -- the diagnostic the opaque
    checksum cannot give.
    """
    accepted_ids = sorted(m["id"] for m in metrics if m["acceptance"]["status"] == "accepted")
    staged_ids = sorted(m["id"] for m in metrics if m["acceptance"]["status"] == "staged")
    assert len(accepted_ids) == lock.accepted_count, (
        f"accepted_count drift: registry.lock.json pins {lock.accepted_count} accepted "
        f"metrics, but the catalog now has {len(accepted_ids)}. "
        f"accepted={accepted_ids} staged={staged_ids} -- the metric whose "
        "acceptance.status flipped appears in the wrong list."
    )


def test_accepted_count_matches_lock_file() -> None:
    """The accepted_count invariant on the REAL packaged catalog."""
    _assert_accepted_count_matches_lock(DEFAULT_METRICS, REGISTRY_LOCK)


def test_accepted_count_invariant_names_a_flipped_metric() -> None:
    """Non-vacuity for the accepted_count invariant: flipping
    one metric accepted -> staged in a fixture must make the invariant fail
    with a message that names the OFFENDING METRIC, not just a count delta."""
    tampered_metrics = _flip_one_accepted_metric_to_staged(DEFAULT_METRICS)
    flipped_id = next(
        after["id"]
        for before, after in zip(DEFAULT_METRICS, tampered_metrics, strict=True)
        if before["acceptance"]["status"] != after["acceptance"]["status"]
    )
    with pytest.raises(AssertionError, match=re.escape(flipped_id)):
        _assert_accepted_count_matches_lock(tampered_metrics, REGISTRY_LOCK)


def test_registry_pin_write_regenerates_lock_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`cs2-agent registry pin --write` rewrites registry.lock.json from the
    current catalog, deterministically (LF-only bytes, parseable back into the
    same RegistryLock compute_registry_lock() derives)."""
    lock_path = tmp_path / "registry.lock.json"
    monkeypatch.setattr(_catalog_module, "REGISTRY_LOCK_PATH", lock_path)

    result = CliRunner().invoke(cli_app, ["registry", "pin", "--write"])

    assert result.exit_code == 0, result.output
    written = load_registry_lock(lock_path)
    assert written == compute_registry_lock()
    raw = lock_path.read_bytes()
    assert b"\r" not in raw
    assert json.loads(raw) == written._asdict()


def test_registry_pin_without_write_is_read_only_and_reports_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OPT-IN guard: plain `registry pin` verifies but NEVER
    writes -- a drifted lock file must come back byte-identical after the
    command reports the mismatch and exits non-zero."""
    lock_path = tmp_path / "registry.lock.json"
    drifted = {
        "registry_version": REGISTRY_VERSION,
        "checksum": "0" * 64,
        "metric_count": 1,
        "accepted_count": 1,
    }
    lock_path.write_text(json.dumps(drifted), encoding="utf-8")
    before = lock_path.read_bytes()
    monkeypatch.setattr(_catalog_module, "REGISTRY_LOCK_PATH", lock_path)

    result = CliRunner().invoke(cli_app, ["registry", "pin"])

    assert result.exit_code == 1
    assert '"status": "mismatch"' in result.output
    assert lock_path.read_bytes() == before


def test_cli_help_lists_no_history_or_compiler_commands() -> None:
    """The top-level and registry sub-app help render cleanly,
    the compiler sub-app is gone, and registry hosts only `pin`."""
    runner = CliRunner()
    top = runner.invoke(cli_app, ["--help"])
    registry_help = runner.invoke(cli_app, ["registry", "--help"])
    pin_help = runner.invoke(cli_app, ["registry", "pin", "--help"])

    assert top.exit_code == 0
    assert registry_help.exit_code == 0
    assert pin_help.exit_code == 0
    assert "compiler" not in top.output
    assert "history" not in registry_help.output
    assert "backfill" not in registry_help.output
    assert "pin" in registry_help.output


def _flip_one_accepted_metric_to_staged(
    metrics: tuple[dict[str, Any], ...],
) -> tuple[dict[str, Any], ...]:
    flipped = False
    result: list[dict[str, Any]] = []
    for metric in metrics:
        acceptance: dict[str, Any] = dict(metric["acceptance"])
        if not flipped and acceptance.get("status") == "accepted":
            acceptance["status"] = "staged"
            flipped = True
            result.append({**metric, "acceptance": acceptance})
        else:
            result.append(metric)
    assert flipped, "expected at least one accepted metric in DEFAULT_METRICS to tamper with"
    return tuple(result)


def test_tampered_acceptance_status_flip_changes_the_checksum() -> None:
    """No acceptance.status flip may land without shifting the checksum away
    from the pin (the mechanism that forces a conscious pin bump)."""
    tampered_metrics = _flip_one_accepted_metric_to_staged(DEFAULT_METRICS)
    tampered_registry = SemanticMetricRegistry.from_raw(
        tampered_metrics,
        version=REGISTRY_VERSION,
        raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
    )
    assert tampered_registry.checksum != EXPECTED_REGISTRY_CHECKSUM


def test_loader_refuses_boot_on_pin_mismatch() -> None:
    """_verify_default_registry_checksum_pin raises RuntimeError when the
    CANONICAL catalog's checksum drifts from EXPECTED_REGISTRY_CHECKSUM."""
    tampered_metrics = _flip_one_accepted_metric_to_staged(DEFAULT_METRICS)
    tampered_registry = SemanticMetricRegistry.from_raw(
        tampered_metrics,
        version=REGISTRY_VERSION,
        raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
    )
    assert tampered_registry.checksum != EXPECTED_REGISTRY_CHECKSUM

    # Force the identity check to treat this tampered tuple as "canonical" so
    # the pin comparison actually runs (mirrors the real boot path, where
    # DEFAULT_METRICS *is* the canonical snapshot).
    with (
        patch.object(_reg_module, "DEFAULT_METRICS", tampered_metrics),
        patch.object(_reg_module, "_CANONICAL_DEFAULT_METRICS", tampered_metrics),
        patch.object(
            _reg_module,
            "_CANONICAL_DEFAULT_SEMANTIC_MODELS",
            DEFAULT_SEMANTIC_MODELS,
        ),
        pytest.raises(RuntimeError, match="checksum mismatch"),
    ):
        _reg_module._verify_default_registry_checksum_pin(tampered_registry)


def test_pin_mismatch_message_points_at_registry_lock_json() -> None:
    """The frozen-pin RuntimeError must name the relocated pin
    (``data/registry/registry.lock.json``) and the re-pin command
    (``cs2-agent registry pin --write``), not the earlier
    "update EXPECTED_REGISTRY_CHECKSUM in catalog.py" flow."""
    tampered_metrics = _flip_one_accepted_metric_to_staged(DEFAULT_METRICS)
    tampered_registry = SemanticMetricRegistry.from_raw(
        tampered_metrics,
        version=REGISTRY_VERSION,
        raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
    )

    with (
        patch.object(_reg_module, "DEFAULT_METRICS", tampered_metrics),
        patch.object(_reg_module, "_CANONICAL_DEFAULT_METRICS", tampered_metrics),
        patch.object(
            _reg_module,
            "_CANONICAL_DEFAULT_SEMANTIC_MODELS",
            DEFAULT_SEMANTIC_MODELS,
        ),
        pytest.raises(RuntimeError) as exc_info,
    ):
        _reg_module._verify_default_registry_checksum_pin(tampered_registry)

    message = str(exc_info.value)
    assert "registry.lock.json" in message
    assert "registry pin --write" in message


def test_pin_check_skips_a_monkeypatched_non_canonical_catalog() -> None:
    """A test-only patch.object substitution (identity differs from the
    canonical snapshot) must never trip the governance gate -- this is exactly
    the pattern test_registry_cache.py relies on for cache-invalidation tests."""
    tampered_metrics = _flip_one_accepted_metric_to_staged(DEFAULT_METRICS)
    tampered_registry = SemanticMetricRegistry.from_raw(
        tampered_metrics,
        version=REGISTRY_VERSION,
        raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
    )
    assert tampered_registry.checksum != EXPECTED_REGISTRY_CHECKSUM

    # _CANONICAL_DEFAULT_METRICS is left untouched -> identity mismatch -> the
    # pin check must be skipped even though the checksum clearly differs.
    with patch.object(_reg_module, "DEFAULT_METRICS", tampered_metrics):
        _reg_module._verify_default_registry_checksum_pin(tampered_registry)
