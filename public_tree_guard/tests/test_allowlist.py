"""The allow-list file: strict structure, exact matching, and the shipped file itself."""

from __future__ import annotations

import json

import pytest

from public_tree_guard import allowlist as allowlist_module
from public_tree_guard import guard

KNOWN = set(guard.ALLOWLISTABLE_CHECKS)


def entry(**overrides) -> dict:
    base = {"check": "addresses", "value": "192.0.2.1", "reason": "documentation example"}
    return {**base, **overrides}


def parse(*entries: dict) -> allowlist_module.AllowList:
    return allowlist_module.parse({"version": 1, "allow": list(entries)}, KNOWN)


def test_shipped_allowlist_is_valid() -> None:
    loaded = allowlist_module.load(allowlist_module.ALLOWLIST_FILE, KNOWN)

    assert loaded.entries


@pytest.mark.parametrize(
    "document",
    [
        [],
        {"allow": []},
        {"version": 2, "allow": []},
        {"version": 1},
        {"version": 1, "allow": [entry(check="no-such-check")]},
        {"version": 1, "allow": [entry(reason="")]},
        {"version": 1, "allow": [{"check": "addresses", "value": "x"}]},
        {"version": 1, "allow": [entry(prefix="x")]},
        {"version": 1, "allow": [{"check": "addresses", "reason": "r"}]},
        {"version": 1, "allow": [entry(value="")]},
        {"version": 1, "allow": [entry(files="docs/*")]},
        {"version": 1, "allow": [entry(pattern=".*")]},
    ],
)
def test_invalid_document_is_refused(document: object) -> None:
    with pytest.raises(allowlist_module.AllowListError):
        allowlist_module.parse(document, KNOWN)


def test_unreadable_file_is_refused(tmp_path) -> None:
    path = tmp_path / "list.json"
    path.write_text("{not json", encoding="utf-8")

    with pytest.raises(allowlist_module.AllowListError):
        allowlist_module.load(path, KNOWN)

    path.write_text(json.dumps({"version": 1, "allow": []}), encoding="utf-8")
    assert allowlist_module.load(path, KNOWN).entries == []


def test_value_matches_exactly_and_prefix_matches_the_start() -> None:
    exact = parse(entry(value="abc"))
    prefix = parse({"check": "addresses", "prefix": "abc", "reason": "documentation example"})

    assert exact.allows("addresses", "f.txt", "abc")
    assert not exact.allows("addresses", "f.txt", "abcd")
    assert prefix.allows("addresses", "f.txt", "abcd")
    assert not prefix.allows("addresses", "f.txt", "xabc")


def test_entry_applies_to_its_check_and_files_only() -> None:
    listed = parse(entry(value="abc", files=["docs/*"]))

    assert listed.allows("addresses", "docs/a/b.md", "abc")
    assert not listed.allows("addresses", "src/a.md", "abc")
    assert not listed.allows("emails", "docs/a.md", "abc")


def test_unused_entries_are_reported() -> None:
    listed = parse(entry(value="one"), entry(value="two"))
    listed.allows("addresses", "f", "one")

    assert [e.value for e in listed.unused()] == ["two"]
