"""Import helpers for running the desktop app from repo-root or module paths."""

from __future__ import annotations

import sys
from pathlib import Path


def ensure_map_prediction_path() -> None:
    package_root = Path(__file__).resolve().parents[1]
    package_root_text = str(package_root)
    if package_root_text not in sys.path:
        sys.path.insert(0, package_root_text)
