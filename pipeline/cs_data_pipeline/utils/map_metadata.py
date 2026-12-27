"""Canonical CS map-name parsing and HLTV metadata fallback helpers."""

from __future__ import annotations

import ast
import json
import re
from dataclasses import dataclass
from typing import Any, Iterable, Optional, Sequence


CANONICAL_MAP_NAMES = frozenset(
    {
        "ancient",
        "anubis",
        "cache",
        "cobblestone",
        "dust",
        "inferno",
        "mirage",
        "nuke",
        "overpass",
        "train",
        "vertigo",
    }
)

_MAP_ALIASES = {name: name for name in CANONICAL_MAP_NAMES}
_MAP_ALIASES.update({f"de_{name}": name for name in CANONICAL_MAP_NAMES})
_MAP_ALIASES.update(
    {
        "dust2": "dust",
        "dust_2": "dust",
        "dustii": "dust",
        "de_dust2": "dust",
    }
)

# ---------------------------------------------------------------------------
# Two-domain map-name contract
# ---------------------------------------------------------------------------
# The SAME physical map is carried under two token conventions in this platform:
#
#   * Domain A (demo -> gold): the CANONICAL LOWERCASE token produced by
#     ``canonicalize_map_name`` above. The de_dust2 family collapses to "dust".
#     This is the SSOT; DO NOT change it.
#
#   * Domain B (HLTV bronze -> hltv_ml.v_* views): HLTV-native CAPITALIZED
#     tokens ("Mirage", "Nuke", "Ancient", ...). The ``hltv_ml`` ML views
#     ``lower()`` these, so the ML-consumable layer emits lowercase
#     ("mirage", "nuke", ...).
#
# Every map already agrees across the two domains after ``lower()`` EXCEPT the
# dust map: HLTV historically labels de_dust2 as "Dust2", which lowers to
# "dust2" and would NOT match Domain A's "dust". ``normalize_hltv_map_name``
# unifies the HLTV token to "Dust" so Domain B is internally consistent
# (Dust/Mirage/Nuke) and, once lowered by the views, matches Domain A's "dust".
# This is the ONLY Domain-A/Domain-B bridge; it must NOT alter the demo/gold
# SSOT (``canonicalize_map_name`` / ``_MAP_ALIASES``).
_HLTV_MAP_NAME_OVERRIDES = {
    "dust2": "Dust",
    "dust_2": "Dust",
    "dustii": "Dust",
    "de_dust2": "Dust",
}


def normalize_hltv_map_name(value: Any) -> Any:
    """Normalize an HLTV-native (Domain B) map name to the unified token.

    Maps the HLTV "Dust2" family -> "Dust" (capitalized, consistent with the
    other HLTV map names). Every other value is returned unchanged so that
    length-aligned arrays and unknown maps pass through verbatim; empty/None
    inputs are also returned as-is.
    """
    if not value:
        return value
    override = _HLTV_MAP_NAME_OVERRIDES.get(str(value).strip().lower())
    return override if override is not None else value


DEFAULT_MAP_PARTITION = 1
MIN_MAP_PARTITION = 1
MAX_MAP_PARTITION = 7
_MAP_MARKER_TOKEN_RE = re.compile(r"^m(?P<partition>\d+)$", re.IGNORECASE)


@dataclass(frozen=True)
class DemoMapInfo:
    """Resolved map metadata for one demo filename."""

    map_name: Optional[str]
    map_partition: Optional[int]
    source: str
    extracted_token: Optional[str] = None
    fallback_token: Optional[str] = None
    reason: Optional[str] = None


def canonicalize_map_name(value: Any) -> Optional[str]:
    """Return the canonical map name for a known CS map token."""
    if value is None:
        return None

    token = str(value).strip().lower()
    if not token:
        return None

    token = re.sub(r"\.dem$", "", token, flags=re.IGNORECASE)
    token = re.sub(r"\s+", "_", token)
    token = re.sub(r"[^a-z0-9_]+", "_", token)
    token = re.sub(r"_+", "_", token).strip("_")
    if not token:
        return None

    return _MAP_ALIASES.get(token)


def extract_demo_map_partition(dem_file_key: Any) -> int:
    """Extract a valid map marker from a demo filename, defaulting to map 1."""
    marker = _find_last_valid_map_marker(dem_file_key)
    if marker is None:
        return DEFAULT_MAP_PARTITION
    return marker[0]


def resolve_demo_map_info(
    dem_file_key: Any,
    maps_played: Optional[Any] = None,
    *,
    explicit_map_partition: Optional[int] = None,
) -> DemoMapInfo:
    """Resolve canonical map metadata from filename, then HLTV maps_played.

    Filename extraction only trusts tokens following a valid map marker
    (for example ``-m1-``). If that token is invalid, HLTV ``maps_played``
    is used only when the map partition is known. ``explicit_map_partition``
    is a partition given by the caller: it replaces the file name's marker and
    picks the ``maps_played`` entry, also when the name has no marker. A map
    token after the marker still names the map.
    """
    base_name = _demo_basename(dem_file_key)
    stem = re.sub(r"\.dem$", "", base_name, flags=re.IGNORECASE)
    marker = _find_last_valid_map_marker(stem)

    map_partition = DEFAULT_MAP_PARTITION
    extracted_token = None
    canonical = None
    marker_found = marker is not None
    if marker_found:
        map_partition, marker_index, tokens = marker
        extracted_token = _extract_token_after_marker(tokens, marker_index)
        canonical = canonicalize_map_name(extracted_token)

    if explicit_map_partition is not None:
        map_partition = explicit_map_partition

    if marker_found and canonical:
        return DemoMapInfo(
            map_name=canonical,
            map_partition=map_partition,
            source="filename",
            extracted_token=extracted_token,
        )

    partition_known = marker_found or explicit_map_partition is not None
    fallback_token = _map_from_maps_played(maps_played, map_partition if partition_known else None)
    fallback_canonical = canonicalize_map_name(fallback_token)
    if fallback_canonical:
        return DemoMapInfo(
            map_name=fallback_canonical,
            map_partition=map_partition,
            source="hltv_maps_played",
            extracted_token=extracted_token,
            fallback_token=str(fallback_token),
            reason="filename_map_invalid",
        )

    if not marker_found:
        reason = "missing_valid_map_marker"
    elif extracted_token:
        reason = "unknown_filename_map"
    else:
        reason = "missing_filename_map"

    return DemoMapInfo(
        map_name=None,
        map_partition=map_partition,
        source="unresolved",
        extracted_token=extracted_token,
        fallback_token=str(fallback_token) if fallback_token is not None else None,
        reason=reason,
    )


def _demo_basename(dem_file_key: Any) -> str:
    text = str(dem_file_key or "").strip().replace("\\", "/")
    return text.rsplit("/", 1)[-1].lower()


def _find_last_valid_map_marker(dem_file_key: Any) -> Optional[tuple[int, int, list[str]]]:
    base_name = _demo_basename(dem_file_key)
    stem = re.sub(r"\.dem$", "", base_name, flags=re.IGNORECASE)
    tokens = [token.strip() for token in stem.split("-")]
    markers: list[tuple[int, int, list[str]]] = []
    for index, token in enumerate(tokens):
        marker = _MAP_MARKER_TOKEN_RE.fullmatch(token)
        if not marker:
            continue
        partition = int(marker.group("partition"))
        if MIN_MAP_PARTITION <= partition <= MAX_MAP_PARTITION:
            markers.append((partition, index, tokens))
    if not markers:
        return None
    return markers[-1]


def _extract_token_after_marker(tokens: Sequence[str], marker_index: int) -> Optional[str]:
    next_index = marker_index + 1
    if next_index >= len(tokens):
        return None

    token = tokens[next_index].strip()
    token = re.sub(r"_\d+$", "", token)
    return token or None


def _map_from_maps_played(maps_played: Optional[Any], map_partition: Optional[int]) -> Optional[Any]:
    if map_partition is None or map_partition < 1:
        return None

    values = list(_coerce_maps_played(maps_played))
    index = map_partition - 1
    if index >= len(values):
        return None
    return values[index]


def _coerce_maps_played(maps_played: Optional[Any]) -> Iterable[Any]:
    if maps_played is None:
        return []

    if isinstance(maps_played, str):
        text = maps_played.strip()
        if not text:
            return []
        parsed = _parse_maps_played_string(text)
        return parsed if parsed is not None else [text]

    if isinstance(maps_played, Sequence):
        return list(maps_played)

    return []


def _parse_maps_played_string(text: str) -> Optional[list[Any]]:
    if text.startswith("["):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            try:
                parsed = ast.literal_eval(text)
            except (ValueError, SyntaxError):
                parsed = None
        if isinstance(parsed, list):
            return parsed

    if text.startswith("{") and text.endswith("}"):
        inner = text[1:-1].strip()
        if not inner:
            return []
        return [part.strip().strip('"').strip("'") for part in inner.split(",")]

    if "," in text:
        return [part.strip().strip('"').strip("'") for part in text.split(",")]

    return None
