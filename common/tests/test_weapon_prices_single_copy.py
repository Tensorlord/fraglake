"""No second weapon price table in the repository.

``cs_platform_common.weapon_prices`` is the only copy of the CS2 buy prices. The Airflow image once
shipped ``pipeline/parsers/config/price_map.json``, a table with stale prices (MP7, MP5-SD, PP-Bizon
100 too high) that no code read any more: the Go parser takes bronze ``equipment_value`` from the
game (``player.EquipmentValueCurrent()``), and the handler that loaded the file was deleted from the
source on 2025-11-12. The other file there, ``ammo_index.json``, had no reader either. These tests
keep a price table from coming back and from drifting.

Expected prices come from ``fixtures/verified_weapon_prices.csv`` (the research), not from
the module under test. The scan reads the repository checkout, as ``test_weapon_prices`` does for
silver; it needs git for the file list and skips without a checkout. No environment variable is
read.
"""

from __future__ import annotations

import csv
import re
import subprocess
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures" / "verified_weapon_prices.csv"
REPO_ROOT = Path(__file__).resolve().parents[2]

# Spellings the retired price_map.json used for three canonical names.
ALIASES = {"M4A1-S": "M4A1", "CZ75-Auto": "CZ75 Auto", "Taser (Zeus x27)": "Zeus x27"}
# A text is a price table when it says "price" or "cost" (a table of prices names itself; ammo_index
# maps the same weapon names to ammo slots) and has at least this many `<weapon name>: <number>`
# entries; fewer is incidental (a count or a rating keyed by one or two weapons).
MIN_ENTRIES_FOR_A_TABLE = 3
_NAMES_ITSELF_PRICES = re.compile(r"price|cost", re.IGNORECASE)
CONFIG_PATTERNS = ("*.json", "*.yaml", "*.yml")
# Fixtures that carry real parser output or the verified table itself, not configuration.
NOT_CONFIGURATION = ("testdata/", "/fixtures/")
SOURCE_PATTERNS = ("*.go", "*.py", "*.sh", "*.yaml", "*.yml", "*Dockerfile*")


def _verified_prices() -> dict[str, int | None]:
    """Lower-cased canonical name -> verified price, or None for an item without a buy price."""
    with FIXTURE.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    return {
        r["silver_name"].lower(): int(r["price_usd"]) if r["status"] == "priced" else None
        for r in rows
    }


VERIFIED = _verified_prices()
_ALL_NAMES = [*VERIFIED, *(a.lower() for a in ALIASES)]
# `"AK-47": 2700` (JSON) or `AK-47: 2700` (YAML); the name must be the whole key.
_ENTRY = re.compile(
    r"""(?P<q>["']?)(?P<name>"""
    + "|".join(re.escape(n) for n in sorted(_ALL_NAMES, key=len, reverse=True))
    + r""")(?P=q)\s*:\s*(?P<value>-?\d+)\b""",
    re.IGNORECASE,
)


def price_entries(text: str) -> dict[str, int]:
    """Canonical lower-cased weapon name -> number written next to it in ``text``."""
    entries: dict[str, int] = {}
    for match in _ENTRY.finditer(text):
        name = match.group("name")
        canonical = next((v for k, v in ALIASES.items() if k.lower() == name.lower()), name)
        entries[canonical.lower()] = int(match.group("value"))
    return entries


def price_table_differences(text: str, path: str = "") -> list[str]:
    """Differences from the verified prices, or [] when ``text`` is no price table or is exact.

    ``path`` is the file name, which may be what says the file holds prices.
    """
    entries = price_entries(text)
    if len(entries) < MIN_ENTRIES_FOR_A_TABLE:
        return []
    if not _NAMES_ITSELF_PRICES.search(f"{path} {text}"):
        return []
    differences = []
    for name, value in entries.items():
        expected = VERIFIED[name]
        if expected is None:
            differences.append(f"{name}: {value} but the item has no buy price")
        elif value != expected:
            differences.append(f"{name}: {value} but the verified price is {expected}")
    return differences


def _tracked_and_new_files(patterns: tuple[str, ...]) -> list[Path]:
    try:
        listing = subprocess.run(
            [
                "git",
                "-C",
                str(REPO_ROOT),
                "ls-files",
                "-z",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
                *patterns,
            ],
            check=True,
            capture_output=True,
        ).stdout.decode("utf-8")
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    paths = [REPO_ROOT / p for p in listing.split("\0") if p]
    return [p for p in paths if p.is_file()]


def _is_configuration(path: Path) -> bool:
    relative = "/" + path.relative_to(REPO_ROOT).as_posix()
    return not any(marker in relative for marker in NOT_CONFIGURATION)


# --- the scanner itself, so a green scan means something -----------------------------------------


def test_scanner_flags_the_retired_price_map_values():
    stale = '{"prices": {"MP7": 1500, "MP5-SD": 1500, "PP-Bizon": 1400, "AK-47": 2700}}'

    assert sorted(price_table_differences(stale)) == [
        "mp5-sd: 1500 but the verified price is 1400",
        "mp7: 1500 but the verified price is 1400",
        "pp-bizon: 1400 but the verified price is 1300",
    ]


def test_scanner_reads_yaml_and_aliases_and_flags_a_price_on_an_unpriced_item():
    text = "weapon_prices:\n  M4A1-S: 3100\n  CZ75-Auto: 500\n  Taser (Zeus x27): 200\n  Knife: 0\n"

    assert price_table_differences(text) == [
        "m4a1: 3100 but the verified price is 2900",
        "knife: 0 but the item has no buy price",
    ]


def test_scanner_accepts_the_verified_values_and_ignores_incidental_matches():
    exact = "prices\n" + "\n".join(f'"{n}": {p}' for n, p in VERIFIED.items() if p is not None)

    assert len(price_entries(exact)) == 44
    assert price_table_differences(exact) == []
    assert price_table_differences('{"prices": {"AK-47": 1, "AWP": 2}}') == []  # two: no table
    # the same names with other numbers and no word "price": ammo_index.json is not a price table
    ammo = '{"Flashbang": 20, "HE Grenade": 21, "Decoy Grenade": 25}'
    assert price_table_differences(ammo) == []
    assert price_table_differences(ammo, "shop_prices.json") != []
    assert price_table_differences('{"weapon": "AK-47", "price": 2700}') == []
    assert price_entries('{"AK-47s": 3}') == {}  # the name must be the whole key


# --- the repository -------------------------------------------------------------------------------


def test_no_configuration_file_disagrees_with_the_verified_prices():
    differences = {}
    for path in _tracked_and_new_files(CONFIG_PATTERNS):
        if not _is_configuration(path):
            continue
        found = price_table_differences(
            path.read_text(encoding="utf-8", errors="replace"), path.name
        )
        if found:
            differences[path.relative_to(REPO_ROOT).as_posix()] = found

    assert differences == {}


RETIRED_PARSER_CONFIG = ("price_map.json", "ammo_index.json")


def test_the_retired_parser_config_is_gone_and_nothing_loads_it():
    # The Go parser reads no configuration file, so pipeline/parsers/config/ holds nothing and the
    # image copies nothing from it.
    config_dir = REPO_ROOT / "pipeline" / "parsers" / "config"
    assert not config_dir.exists()

    this_file = Path(__file__).resolve()
    referrers = [
        f"{p.relative_to(REPO_ROOT).as_posix()}: {name}"
        for p in _tracked_and_new_files(SOURCE_PATTERNS)
        if p.resolve() != this_file
        for name in RETIRED_PARSER_CONFIG
        if name in p.read_text(errors="replace")
    ]

    assert referrers == []
