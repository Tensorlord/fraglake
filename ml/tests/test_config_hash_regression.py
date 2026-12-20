"""Rebuild-from-repo regression test for config_hash 550312aa.

Guarantees that checking out the repo and loading the canonical config file
reproduces the live published config_hash exactly, and that the rendered SQL
artifacts also carry the correct hash — no manual step required.

Background: an earlier change introduced gold_schema_version=canonical_identity_2026_06
into the config payload to produce hash 550312aa (the live published canonical
baseline). The pre-canonical-gold ratings carried hash 19daee, which predates the
gold_schema_version key existing in the to_dict() payload at all. The hash is
single-sourced by:
  1. Baking gold_schema_version into player_strength_v1.yaml (canonical SSOT).
  2. Including it in config.py's to_dict() canonicalization payload.
  3. Re-rendering the SQL templates so the generated files carry the correct hash.
  4. Replacing all hard-coded 19daee literals in scripts/tests with references
     to the config-derived hash.

NOTE on hash sensitivity: gold_schema_version is hash METADATA only (it has zero
effect on rating math). Because the key now lives unconditionally in to_dict(),
clearing the YAML value to "" does NOT revert to 19daee -- it produces a third,
distinct hash. The exact value never matters to correctness; what matters is that
the YAML value, the config, and every rendered/checked-in artifact all agree on
the SAME hash. This module is the automated guard that they stay coherent on main.
"""
from __future__ import annotations

import re
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating import (  # noqa: E402
    DEFAULT_PLAYER_STRENGTH_CONFIG_PATH,
    DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH,
    DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH,
    DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH,
    DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH,
    load_player_strength_config,
    render_player_strength_metric_observations_sql,
    render_player_strength_rating_views_sql,
)

# ---------------------------------------------------------------------------
# Canonical expected values (single source of truth for this test module)
# ---------------------------------------------------------------------------
LIVE_CONFIG_HASH = "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"
LIVE_CONFIG_HASH_SHORT = LIVE_CONFIG_HASH[:8]
LIVE_GOLD_SCHEMA_VERSION = "canonical_identity_2026_06"
STALE_HASH_PREFIX = "19daee"


# ---------------------------------------------------------------------------
# Core: config loads correctly from the canonical YAML
# ---------------------------------------------------------------------------

def test_config_hash_matches_live_published_artifact() -> None:
    """load_player_strength_config() must reproduce 550312aa from the repo YAML.

    This is the primary regression test: a fresh checkout + import must reproduce
    the config_hash that is live in cs_platform without any out-of-band step.
    """
    config = load_player_strength_config()
    assert config.config_hash == LIVE_CONFIG_HASH, (
        f"config_hash mismatch: got {config.config_hash[:8]}..., "
        f"expected {LIVE_CONFIG_HASH_SHORT}... "
        f"(ensure gold_schema_version={LIVE_GOLD_SCHEMA_VERSION} is in the YAML "
        f"and included in config.py to_dict())"
    )


def test_gold_schema_version_present_in_config() -> None:
    """gold_schema_version must be set to the canonical value in the loaded config."""
    config = load_player_strength_config()
    assert config.gold_schema_version == LIVE_GOLD_SCHEMA_VERSION, (
        f"gold_schema_version mismatch: got '{config.gold_schema_version}', "
        f"expected '{LIVE_GOLD_SCHEMA_VERSION}'"
    )


def test_gold_schema_version_in_yaml() -> None:
    """The canonical YAML file must contain gold_schema_version explicitly."""
    yaml_text = DEFAULT_PLAYER_STRENGTH_CONFIG_PATH.read_text(encoding="utf-8")
    assert LIVE_GOLD_SCHEMA_VERSION in yaml_text, (
        f"'{LIVE_GOLD_SCHEMA_VERSION}' not found in {DEFAULT_PLAYER_STRENGTH_CONFIG_PATH}; "
        f"the YAML is the single source of truth for the config_hash"
    )


def test_config_hash_is_deterministic() -> None:
    """Config hash must be bit-for-bit identical across two independent loads."""
    config_a = load_player_strength_config()
    config_b = load_player_strength_config()
    assert config_a.config_hash == config_b.config_hash


# ---------------------------------------------------------------------------
# Rendered SQL artifacts carry the correct hash
# ---------------------------------------------------------------------------

def test_rendered_views_sql_carries_live_hash() -> None:
    """The rendered player_strength_views.sql must embed the live config_hash."""
    rendered = render_player_strength_rating_views_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH
    )
    assert LIVE_CONFIG_HASH in rendered, (
        f"Live config_hash ({LIVE_CONFIG_HASH_SHORT}...) not found in rendered views SQL"
    )
    assert STALE_HASH_PREFIX not in rendered, (
        f"Stale hash prefix '{STALE_HASH_PREFIX}' found in rendered views SQL — "
        f"re-render the template or check for hard-coded literals"
    )


def test_rendered_views_sql_matches_checked_in_file() -> None:
    """The checked-in player_strength_views.sql must match what the renderer produces.

    If this test fails, the template was re-rendered without committing the
    output, or the checked-in .sql was edited directly instead of via the template.
    """
    rendered = render_player_strength_rating_views_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH
    )
    on_disk = DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH.read_text(encoding="utf-8")
    assert on_disk == rendered, (
        "Checked-in player_strength_views.sql is out of sync with the template. "
        "Re-render: python -c \"from player_strength_rating.views import write_player_strength_rating_views_sql; write_player_strength_rating_views_sql()\""
    )


def test_rendered_observations_sql_carries_live_hash() -> None:
    """The rendered player_strength_metric_observations.sql must embed the live config_hash."""
    rendered = render_player_strength_metric_observations_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH
    )
    assert LIVE_CONFIG_HASH in rendered, (
        f"Live config_hash ({LIVE_CONFIG_HASH_SHORT}...) not found in rendered observations SQL"
    )
    assert STALE_HASH_PREFIX not in rendered, (
        f"Stale hash prefix '{STALE_HASH_PREFIX}' found in rendered observations SQL"
    )


def test_rendered_observations_sql_matches_checked_in_file() -> None:
    """The checked-in player_strength_metric_observations.sql must match what the renderer produces."""
    rendered = render_player_strength_metric_observations_sql(
        template_path=DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH
    )
    on_disk = DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH.read_text(encoding="utf-8")
    assert on_disk == rendered, (
        "Checked-in player_strength_metric_observations.sql is out of sync with the template. "
        "Re-render: python -c \"from player_strength_rating.observations import write_player_strength_metric_observations_sql; write_player_strength_metric_observations_sql()\""
    )


# ---------------------------------------------------------------------------
# platform_pg views SQL carries the correct hash (standalone file, not template-rendered)
# ---------------------------------------------------------------------------

PLATFORM_PG_VIEWS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_views_platform_pg.sql"


def test_platform_pg_views_sql_carries_live_hash() -> None:
    """player_strength_views_platform_pg.sql must embed the live config_hash in all WHERE/literal clauses."""
    sql_text = PLATFORM_PG_VIEWS_SQL_PATH.read_text(encoding="utf-8")
    assert LIVE_CONFIG_HASH in sql_text, (
        f"Live config_hash ({LIVE_CONFIG_HASH_SHORT}...) not found in {PLATFORM_PG_VIEWS_SQL_PATH.name}"
    )


def test_platform_pg_views_sql_no_stale_hash() -> None:
    """player_strength_views_platform_pg.sql must contain no hard-coded 19daee literals."""
    sql_text = PLATFORM_PG_VIEWS_SQL_PATH.read_text(encoding="utf-8")
    stale_lines = [
        line for line in sql_text.splitlines()
        if STALE_HASH_PREFIX in line and not line.strip().startswith("--")
    ]
    assert not stale_lines, (
        f"Stale hash prefix '{STALE_HASH_PREFIX}' found in functional lines of "
        f"{PLATFORM_PG_VIEWS_SQL_PATH.name}:\n" + "\n".join(stale_lines)
    )


# ---------------------------------------------------------------------------
# No stale 19daee literals in functional config + script code
# ---------------------------------------------------------------------------

def test_run_duckdb_fullhistory_expected_hash_is_live() -> None:
    """EXPECTED_CONFIG_HASH in run_duckdb_fullhistory.py must equal the live hash."""
    script_path = ROOT / "scripts" / "run_duckdb_fullhistory.py"
    script_text = script_path.read_text(encoding="utf-8")
    # Extract the EXPECTED_CONFIG_HASH assignment value
    match = re.search(r'EXPECTED_CONFIG_HASH\s*=\s*"([0-9a-f]{64})"', script_text)
    assert match is not None, "Could not find EXPECTED_CONFIG_HASH in run_duckdb_fullhistory.py"
    assert match.group(1) == LIVE_CONFIG_HASH, (
        f"EXPECTED_CONFIG_HASH in run_duckdb_fullhistory.py is {match.group(1)[:8]}..., "
        f"expected {LIVE_CONFIG_HASH_SHORT}..."
    )


def test_row_shape_from_config() -> None:
    """Config produces the expected component set (structural regression guard).

    Verifies that the canonical config yields the expected 6 components with the
    correct overall-weight structure — so a future config edit that shifts weights
    and therefore changes the hash is forced to update this test explicitly.
    """
    config = load_player_strength_config()
    assert config.gold_schema_version == LIVE_GOLD_SCHEMA_VERSION
    assert config.rating_version == "player_strength_v1"

    # 6 components, 5 contribute to overall (sniping excluded)
    assert set(config.components.keys()) == {
        "combat", "opening", "trading", "utility", "clutch", "sniping"
    }
    assert config.components["sniping"].include_in_overall is False
    overall_weights = {
        cid: config.components[cid].overall_weight
        for cid in config.components
        if config.components[cid].include_in_overall
    }
    assert abs(sum(overall_weights.values()) - 1.0) < 1e-9, (
        f"Overall component weights sum to {sum(overall_weights.values())}, expected 1.0"
    )
    # Spot-check the specific weights that entered the live hash
    assert overall_weights["combat"] == pytest.approx(0.50)
    assert overall_weights["opening"] == pytest.approx(0.20)
    assert overall_weights["trading"] == pytest.approx(0.15)
    assert overall_weights["utility"] == pytest.approx(0.05)
    assert overall_weights["clutch"] == pytest.approx(0.10)
