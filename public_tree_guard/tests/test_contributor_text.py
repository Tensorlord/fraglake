"""The contributor and agent text of the repository is public-safe and its links resolve."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from public_tree_guard import guard
from public_tree_guard.tests import tree_builder as tb
from public_tree_guard.tests.conftest import REPO_ROOT

CONTRIBUTOR_FILES = ("CONTRIBUTING.md", "AGENTS.md")
# A Markdown link target: the text between the parentheses that follow a bracketed label.
_LINK_TARGET = re.compile(r"\]\(([^)\s]+)\)")


def tracked_text(name: str) -> str:
    return (REPO_ROOT / name).read_text(encoding="utf-8")


@pytest.mark.parametrize("name", CONTRIBUTOR_FILES)
def test_contributor_file_exists(name: str) -> None:
    assert (REPO_ROOT / name).is_file()


def test_contributor_text_passes_every_text_check_without_allow_list_entries(tmp_path: Path) -> None:
    root = tb.build_valid_tree(tmp_path / "tree")
    for name in CONTRIBUTOR_FILES:
        tb.write(root, name, tracked_text(name))

    report = guard.run(
        root,
        tb.empty_allowlist(),
        skip=["secrets", "registry-pin"],
    )

    assert [finding.render() for finding in report.findings] == []


@pytest.mark.parametrize("name", CONTRIBUTOR_FILES)
def test_contributor_text_links_resolve_inside_the_repository(name: str) -> None:
    targets = [
        target.split("#", 1)[0]
        for target in _LINK_TARGET.findall(tracked_text(name))
        if "://" not in target and not target.startswith("#")
    ]

    missing = [target for target in targets if target and not (REPO_ROOT / target).exists()]

    assert missing == []


def test_contributor_text_names_no_instruction_file_as_a_link_target() -> None:
    for name in CONTRIBUTOR_FILES:
        targets = _LINK_TARGET.findall(tracked_text(name))

        assert not [t for t in targets if Path(t.split("#", 1)[0]).name in {"CLAUDE.md", "CLAUDE.local.md"}]
