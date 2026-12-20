"""Verified CS2 buy prices: the single copy of the weapon price table.

``price_of(name)`` answers three different questions and never mixes them up:

* an ``int`` - the buy price in US dollars (in-game cash) of a purchasable item;
* ``UNPRICED`` - the name is a known item that has no buy price (the bomb, the knife, world
  damage, melee, Danger Zone items). This is "has no price", not "is free": ``UNPRICED`` is not a
  number and arithmetic on it raises ``TypeError``, so a caller that needs ``0`` for such an item
  has to write that decision down;
* ``UnknownWeaponError`` - the name is not in the table at all, including the silver fallback
  name ``Unknown``. A name that is missing is never silently priced or treated as free.

Names are the canonical weapon names that silver writes (``silver.enum_mappings.WEAPON_TYPE_MAP``
values); lookup ignores case only. ``M4A1`` is the M4A1-S (silver id 305, CS2 class
``weapon_m4a1_silencer``); ``M4A4`` is CS2 class ``weapon_m4a1``. Both cost 2900 since 2025-01-28.

Source: Valve's CS2 game data ``scripts/weapons.vdata`` (``m_nPrice``) and, for armour and the
defuse kit, ``scripts/items/items_game.txt`` (``in game price``), as committed per game build by
SteamDatabase/GameTracking-CS2. Verified against build 1.41.9.5 (ClientVersion 2000940, built
2026-11-02); every price change since 2024-05-03 is also confirmed by Valve's
release notes. The table is the base (matchmaking) price; other modes were not examined.

Validity: matches played from 2026-01-21 (the last price change, Premier Season Four). Before
that date MP7, MP5-SD and PP-Bizon cost 100 more; before 2025-01-28 M4A4 and FAMAS cost more; a
per-date table does not exist because silver holds no older demos. When a game build changes
``m_nPrice``, update this table and its test fixture in the same commit.

This module is pure standard library and imports nothing from the platform.
"""

from __future__ import annotations

import enum
from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, Literal

__all__ = ["UNPRICED", "WEAPON_PRICES", "UnknownWeaponError", "Unpriced", "names", "price_of"]


class Unpriced(enum.Enum):
    """Type of the ``UNPRICED`` marker: a known item without a buy price (not zero)."""

    UNPRICED = "unpriced"

    def __repr__(self) -> str:
        return "UNPRICED"


UNPRICED: Final = Unpriced.UNPRICED


class UnknownWeaponError(LookupError):
    """The name is not in the price table (it is not an unpriced item either)."""


_TABLE: dict[str, int | Literal[Unpriced.UNPRICED]] = {
    # Pistols
    "P2000": 200,
    "Glock-18": 200,
    "P250": 300,
    "Desert Eagle": 700,
    "Five-SeveN": 500,
    "Dual Berettas": 300,
    "Tec-9": 500,
    "CZ75 Auto": 500,
    "USP-S": 200,
    "R8 Revolver": 600,
    # SMGs
    "MP7": 1400,
    "MP9": 1250,
    "PP-Bizon": 1300,
    "MAC-10": 1050,
    "UMP-45": 1200,
    "P90": 2350,
    "MP5-SD": 1400,
    # Heavy weapons
    "Sawed-Off": 1100,
    "Nova": 1050,
    "MAG-7": 1300,
    "XM1014": 2000,
    "M249": 5200,
    "Negev": 1700,
    # Rifles
    "Galil AR": 1800,
    "FAMAS": 1950,
    "AK-47": 2700,
    "M4A4": 2900,
    "M4A1": 2900,
    "SSG 08": 1700,
    "SG 553": 3000,
    "AUG": 3300,
    "AWP": 4750,
    "SCAR-20": 5000,
    "G3SG1": 5000,
    # Equipment
    "Zeus x27": 200,
    "Kevlar Vest": 650,
    "Kevlar + Helmet": 1000,
    "C4": UNPRICED,  # bomb, not purchasable
    "Knife": UNPRICED,  # every player owns one
    "Defuse Kit": 400,
    "World": UNPRICED,  # world damage, not an item
    "Zone Repulsor": UNPRICED,  # Danger Zone item, no price in current game data
    "Shield": UNPRICED,  # Danger Zone item, no price in current game data
    "Heavy Assault Suit": UNPRICED,  # Danger Zone item, not in the competitive buy menu
    "Night Vision": UNPRICED,  # no price in game data
    "Health Shot": UNPRICED,  # game data price 0, not in the competitive buy menu
    "Tactical Awareness Grenade": UNPRICED,  # Danger Zone item, no price in current game data
    "Fists": UNPRICED,  # melee, no price
    "Breach Charge": UNPRICED,  # Danger Zone item, no price in current game data
    "Tablet": UNPRICED,  # Danger Zone item, no price in current game data
    "Axe": UNPRICED,  # melee, no buy price
    "Hammer": UNPRICED,  # melee, no buy price
    "Wrench": UNPRICED,  # melee, no buy price
    "Snowball": UNPRICED,  # event item, no buy price
    "Bump Mine": UNPRICED,  # Danger Zone item, no price in current game data
    # Grenades
    "Decoy Grenade": 50,
    "Molotov": 400,
    "Incendiary Grenade": 500,
    "Flashbang": 200,
    "Smoke Grenade": 300,
    "HE Grenade": 300,
}

WEAPON_PRICES: Final[Mapping[str, int | Literal[Unpriced.UNPRICED]]] = MappingProxyType(_TABLE)
"""Canonical weapon name -> price in dollars, or ``UNPRICED``. Read-only."""

_BY_FOLDED_NAME: Final[Mapping[str, str]] = MappingProxyType(
    {name.casefold(): name for name in _TABLE}
)
if len(_BY_FOLDED_NAME) != len(_TABLE):  # pragma: no cover - guards edits of the table
    raise RuntimeError("weapon names must stay distinct when compared case-insensitively")


def names() -> tuple[str, ...]:
    """Every canonical weapon name in the table, priced and unpriced, in table order."""
    return tuple(_TABLE)


def price_of(name: str) -> int | Literal[Unpriced.UNPRICED]:
    """Buy price of ``name`` (case-insensitive): an ``int``, or ``UNPRICED``.

    Raises ``UnknownWeaponError`` for a name that is not in the table and ``TypeError`` for a
    non-string. There is no default: a caller decides what ``UNPRICED`` or an unknown name means
    for it.
    """
    if not isinstance(name, str):
        raise TypeError(f"weapon name must be str, got {type(name).__name__}")
    canonical = _BY_FOLDED_NAME.get(name.casefold())
    if canonical is None:
        raise UnknownWeaponError(f"unknown weapon name: {name!r}")
    return _TABLE[canonical]
