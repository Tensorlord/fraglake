"""weapon_prices: the single verified price table.

Expected values come from ``fixtures/verified_weapon_prices.csv``, the table verified against
Valve's CS2 game data in a separate task (copied verbatim from its report, section 3). Silver's
``WEAPON_TYPE_MAP`` is read from the repository checkout: the test may import silver, the package
never does.
"""

from __future__ import annotations

import csv
import importlib.util
from pathlib import Path
from typing import Any

import pytest

from cs_platform_common import weapon_prices
from cs_platform_common.weapon_prices import (
    UNPRICED,
    WEAPON_PRICES,
    UnknownWeaponError,
    names,
    price_of,
)

FIXTURE = Path(__file__).parent / "fixtures" / "verified_weapon_prices.csv"
SILVER_ENUM_MAPPINGS = Path(__file__).resolve().parents[2] / "silver" / "enum_mappings.py"


def _fixture_rows() -> list[dict[str, str]]:
    with FIXTURE.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


ROWS = _fixture_rows()
PRICED = [(r["silver_name"], int(r["price_usd"])) for r in ROWS if r["status"] == "priced"]
UNPRICED_NAMES = [r["silver_name"] for r in ROWS if r["status"] == "unpriced"]


def _silver_weapon_type_map() -> dict[int, str]:
    if not SILVER_ENUM_MAPPINGS.is_file():
        pytest.skip("silver is not part of this checkout")
    spec = importlib.util.spec_from_file_location("_silver_enum_mappings", SILVER_ENUM_MAPPINGS)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    weapon_type_map: dict[int, str] = module.WEAPON_TYPE_MAP
    return weapon_type_map


def test_fixture_is_the_verified_table():
    # Guards the fixture itself: 61 silver names, 44 priced and 17 unpriced (T1 report, section 1).
    assert len(ROWS) == 61
    assert len(PRICED) == 44
    assert len(UNPRICED_NAMES) == 17
    assert all(r["status"] in {"priced", "unpriced"} for r in ROWS)
    assert all((r["price_usd"] == "") == (r["status"] == "unpriced") for r in ROWS)


@pytest.mark.parametrize(("name", "price"), PRICED)
def test_priced_names_equal_the_verified_price(name: str, price: int):
    result = price_of(name)

    assert type(result) is int
    assert result == price
    assert WEAPON_PRICES[name] == price


@pytest.mark.parametrize("name", UNPRICED_NAMES)
def test_unpriced_names_are_unpriced_not_zero(name: str):
    result = price_of(name)

    assert result is UNPRICED
    assert WEAPON_PRICES[name] is UNPRICED


def test_table_has_exactly_the_fixture_names_in_fixture_order():
    assert names() == tuple(r["silver_name"] for r in ROWS)
    assert list(WEAPON_PRICES) == list(names())


def test_every_silver_weapon_name_is_in_the_table_and_purchasable_ones_have_a_price():
    weapon_type_map = _silver_weapon_type_map()
    fixture_by_id = {int(r["weapon_id"]): r for r in ROWS}

    assert {i: r["silver_name"] for i, r in fixture_by_id.items()} == weapon_type_map
    for name in weapon_type_map.values():
        assert name in WEAPON_PRICES, name
    # every name the fixture marks as purchasable resolves to a price
    for weapon_id, row in fixture_by_id.items():
        if row["status"] == "priced":
            assert isinstance(price_of(weapon_type_map[weapon_id]), int)


@pytest.mark.parametrize("variant", [str.lower, str.upper, str.swapcase, str.title])
def test_lookup_is_case_insensitive_for_every_name(variant: Any):
    for name in names():
        assert price_of(variant(name)) == price_of(name)


@pytest.mark.parametrize(
    "name",
    [
        "Unknown",  # silver's fallback name is not in the table: reported as unknown
        "unknown",
        "",
        "AK47",  # only case is ignored, not punctuation
        "ak-47 ",  # no stripping
        " AK-47",
        "M4A1-S",  # silver's name for the silencer is M4A1
        "Fire",  # a damage source name that is not an item
        "Molotov Cocktail",
    ],
)
def test_names_outside_the_table_raise_instead_of_defaulting(name: str):
    with pytest.raises(UnknownWeaponError):
        price_of(name)


def test_unknown_is_distinct_from_unpriced_and_from_zero():
    with pytest.raises(UnknownWeaponError):
        price_of("Unknown")
    assert price_of("Knife") is UNPRICED
    assert UNPRICED != 0
    assert UNPRICED is not None


def test_unknown_error_is_a_lookup_error_and_names_the_offender():
    with pytest.raises(LookupError, match="'Nuke'"):
        price_of("Nuke")


def test_unpriced_does_not_act_as_a_number():
    with pytest.raises(TypeError):
        _ = price_of("C4") + 0  # type: ignore[operator]
    with pytest.raises(TypeError):
        _ = sum([price_of("AK-47"), price_of("Knife")])  # type: ignore[list-item]
    assert repr(UNPRICED) == "UNPRICED"


@pytest.mark.parametrize("bad", [None, 305, b"AWP", ("AWP",)])
def test_non_string_names_raise_type_error(bad: Any):
    with pytest.raises(TypeError):
        price_of(bad)


def test_there_is_no_free_item_and_no_hidden_zero():
    values = list(WEAPON_PRICES.values())

    assert 0 not in values
    assert all(v is UNPRICED or (type(v) is int and v > 0) for v in values)


def test_table_is_read_only():
    with pytest.raises(TypeError):
        WEAPON_PRICES["AWP"] = 1  # type: ignore[index]
    assert price_of("AWP") == 4750


def test_m4a1_is_the_silencer_and_both_m4s_cost_2900():
    assert price_of("M4A1") == price_of("M4A4") == 2900
    assert "M4A1-S" in (weapon_prices.__doc__ or "")


def test_module_docstring_states_source_and_build():
    doc = weapon_prices.__doc__ or ""

    assert "weapons.vdata" in doc
    assert "1.41.9.5" in doc
    assert "2026-11-02" in doc
