"""Characterization of demo-filename map/partition parsing.

Pins the output of the ``utils.map_metadata`` helpers for one table of
representative filenames.

The map NAME is routed through the alias SSOT
(``utils.map_metadata.canonicalize_map_name``), so the dust2 family resolves to the
canonical 'dust'. ``map_metadata`` enforces the 1..7 map-marker range, so an
out-of-range ``-m8-`` or a missing marker is unresolved.
"""

from __future__ import annotations

import pytest

# Representative filename table.
FILENAMES = {
    "plain_m1_dust2": "2400001-teamA-vs-teamB-m1-dust2.dem",
    "trailing_number_m2_ancient": "2400002-teamA-vs-teamB-m2-ancient_102854.dem",
    "dust2_with_trailing_number": "2400003-teamA-vs-teamB-m1-dust2_12345.dem",
    "no_map_marker": "2400004-teamA-vs-teamB-nomapmarker.dem",
    "m8_out_of_range": "2400005-teamA-vs-teamB-m8-nuke.dem",
    "de_dust2_alias": "2400006-teamA-vs-teamB-m1-de_dust2.dem",
    "dust_2_alias": "2400007-teamA-vs-teamB-m1-dust_2.dem",
}

# map_name as produced by map_metadata for the resolvable cases.
EXPECTED_MAP_NAME = {
    "plain_m1_dust2": "dust",
    "trailing_number_m2_ancient": "ancient",
    "dust2_with_trailing_number": "dust",
    "de_dust2_alias": "dust",
    "dust_2_alias": "dust",
}


# Cases with a valid, in-range map marker. (no_map_marker / m8_out_of_range are
# pinned separately below since map_metadata treats them as unresolved.)
RESOLVABLE_CASES = list(EXPECTED_MAP_NAME)


@pytest.mark.parametrize("case_name", RESOLVABLE_CASES)
def test_resolve_demo_map_info_current_output_is_already_correct_for_dust2(case_name):
    """map_metadata.resolve_demo_map_info already resolves 'dust2' -> 'dust' correctly
    (via _MAP_ALIASES), CONTRADICTING the plan's assumption that the "canonical path"
    also emits 'dust2'. Pinned as verified, not fixed here.
    """
    from cs_data_pipeline.utils.map_metadata import resolve_demo_map_info

    filename = FILENAMES[case_name]
    info = resolve_demo_map_info(filename)

    assert info.map_name == EXPECTED_MAP_NAME[case_name]


def test_resolve_demo_map_info_out_of_range_marker_is_unresolved_with_default_partition():
    """map_metadata enforces MIN_MAP_PARTITION..MAX_MAP_PARTITION (1..7) -- an m8 marker is treated as invalid,
    so the map is unresolved and the partition falls back to the default (1)."""
    from cs_data_pipeline.utils.map_metadata import resolve_demo_map_info

    info = resolve_demo_map_info(FILENAMES["m8_out_of_range"])

    assert info.map_name is None
    assert info.map_partition == 1
    assert info.source == "unresolved"
    assert info.reason == "missing_valid_map_marker"


def test_resolve_demo_map_info_no_marker_is_unresolved_with_default_partition():
    from cs_data_pipeline.utils.map_metadata import resolve_demo_map_info

    info = resolve_demo_map_info(FILENAMES["no_map_marker"])

    assert info.map_name is None
    assert info.map_partition == 1
    assert info.source == "unresolved"
    assert info.reason == "missing_valid_map_marker"


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("dust2", "dust"),
        ("de_dust2", "dust"),
        ("dust", "dust"),
        ("ancient", "ancient"),
        ("unknown_map_xyz", None),
    ],
)
def test_canonicalize_map_name_current_output(raw, expected):
    from cs_data_pipeline.utils.map_metadata import canonicalize_map_name

    assert canonicalize_map_name(raw) == expected
