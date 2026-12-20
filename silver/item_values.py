"""``item_value`` of an economy event: the buy price of the item, from the one verified table.

Prices live only in ``cs_platform_common.weapon_prices``;
this module maps silver's ``item_type`` ids to them through the names in ``WEAPON_TYPE_MAP`` and
states the one silver-specific rule on top: ``item_value`` is a plain integer column, so an item
that has no buy price (``UNPRICED``: C4, knife, world, melee, Danger Zone items, Health Shot) gets
0 here, written down in this function and nowhere else. An ``item_type`` id that is not in
``WEAPON_TYPE_MAP`` has the item name ``Unknown`` in silver and also gets 0.

Pure Python, no Spark and no DuckDB import, so the DuckDB pipeline and the legacy Spark transform
share it.
"""

from __future__ import annotations

from collections.abc import Mapping

from cs_platform_common.weapon_prices import UNPRICED, price_of

from .enum_mappings import WEAPON_TYPE_MAP

__all__ = ["item_value_by_id"]


def item_value_by_id(weapon_type_map: Mapping[int, str] = WEAPON_TYPE_MAP) -> dict[int, int]:
    """Return ``{item_type id: item_value}`` for every id of ``weapon_type_map``.

    A name missing from the price table raises ``UnknownWeaponError`` (a silver weapon name the
    verified table does not know is a bug to fix in the table, not a free item).
    """
    values: dict[int, int] = {}
    for item_type, name in weapon_type_map.items():
        price = price_of(name)
        values[item_type] = 0 if price is UNPRICED else price
    return values
