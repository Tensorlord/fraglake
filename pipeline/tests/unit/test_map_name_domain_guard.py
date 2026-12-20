"""Guard for the two-domain map-name contract.

The platform carries the same physical map under two token conventions:

* Domain A (demo -> gold): canonical LOWERCASE via ``canonicalize_map_name``;
  the de_dust2 family collapses to ``"dust"``. This is the SSOT.
* Domain B (HLTV bronze -> ``hltv_ml.v_*`` views): HLTV-native CAPITALIZED
  tokens ("Mirage", "Nuke", ...). The ML views ``lower()`` these.

Historically HLTV emitted ``"Dust2"`` (lowers to ``"dust2"``) -- the lone token
that did NOT match Domain A's ``"dust"``. An earlier change unified the HLTV token to
``"Dust"``. These tests fail if the shared HLTV normaliser regresses to producing
the non-unified ``Dust2`` / ``dust2`` token, and confirm the Domain-A SSOT is intact.
(The HLTV ingesters that call it are not part of the public repository.)
"""

from pathlib import Path

import pytest

from cs_data_pipeline.utils.map_metadata import (
    canonicalize_map_name,
    normalize_hltv_map_name,
)

# unit -> tests -> pipeline -> repo root
_PIPELINE_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _PIPELINE_DIR.parent


# ---------------------------------------------------------------------------
# (a) The fixed ingesters produce the unified "Dust" / "dust" token.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw", ["Dust2", "dust2", "DUST2", " Dust2 ", "de_dust2"])
def test_normalize_hltv_map_name_unifies_dust_family_to_capital_dust(raw):
    assert normalize_hltv_map_name(raw) == "Dust"
    # And once the ML views lower() it, it matches Domain A's "dust".
    assert normalize_hltv_map_name(raw).lower() == "dust"


@pytest.mark.parametrize(
    "raw",
    ["Mirage", "Nuke", "Ancient", "Inferno", "Overpass", "Anubis"],
)
def test_normalize_hltv_map_name_passes_other_maps_through_verbatim(raw):
    # Non-dust HLTV names are untouched (behavior-preserving).
    assert normalize_hltv_map_name(raw) == raw


def test_normalize_hltv_map_name_never_emits_dust2_token():
    for raw in ["Dust2", "dust2", "de_dust2", "dust_2", "dustii"]:
        assert normalize_hltv_map_name(raw) not in ("Dust2", "dust2")


@pytest.mark.parametrize("empty", [None, "", " "])
def test_normalize_hltv_map_name_handles_empty(empty):
    # Empty/None pass through so callers can keep length-aligned arrays.
    assert normalize_hltv_map_name(empty) == empty


def test_map_pool_seed_migration_uses_dust_not_dust2():
    """The versioned pool seed must store the unified lowercase 'dust' token."""
    migration = (
        _REPO_ROOT
        / "ml"
        / "map_prediction_model"
        / "migrations"
        / "20260531_v2_pool_versioning.sql"
    )
    if not migration.exists():
        pytest.skip("pool-versioning migration not present in this checkout")
    text = migration.read_text(encoding="utf-8")
    assert "'dust2'" not in text
    assert "'dust'" in text


# ---------------------------------------------------------------------------
# (b) The Domain-A SSOT is unchanged.
# ---------------------------------------------------------------------------

def test_domain_a_ssot_canonicalize_dust_family_still_lowercase_dust():
    for raw in ["dust2", "Dust2", "de_dust2", "dust_2", "dustii"]:
        assert canonicalize_map_name(raw) == "dust"


def test_domain_a_ssot_other_maps_unchanged():
    assert canonicalize_map_name("Mirage") == "mirage"
    assert canonicalize_map_name("de_nuke") == "nuke"


def test_two_domain_contract_is_documented_in_ssot_module():
    ssot = (
        _PIPELINE_DIR / "cs_data_pipeline" / "utils" / "map_metadata.py"
    ).read_text(encoding="utf-8")
    assert "Domain A" in ssot and "Domain B" in ssot
    assert "Two-domain map-name contract" in ssot
