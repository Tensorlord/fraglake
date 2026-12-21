"""Delta table properties of the silver tables, from ``delta_table_properties.yaml`` beside this module.

Read by the writes that create a table and by the maintenance scripts, so the values exist once.
"""
from __future__ import annotations

from pathlib import Path

import yaml

PROPERTIES_MANIFEST = Path(__file__).with_name("delta_table_properties.yaml")


def load_properties(path: Path = PROPERTIES_MANIFEST) -> dict[str, str]:
    """The table properties of the manifest at ``path``."""
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    return dict(payload["properties"])
