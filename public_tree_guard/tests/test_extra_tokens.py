"""--extra-tokens: literals from a file are found in text and paths, and never echoed."""

from __future__ import annotations

from pathlib import Path

import pytest

from public_tree_guard import extra_tokens, guard
from public_tree_guard.tests import tree_builder as tb

LITERAL = "zq-owner-handle"


def tokens_file(tmp_path: Path, *lines: str) -> list[extra_tokens.Token]:
    path = tmp_path / "tokens.txt"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return extra_tokens.load(path)


def run(root: Path, tokens: list[extra_tokens.Token]) -> guard.Report:
    return guard.run(root, tb.empty_allowlist(), tokens=tokens, secrets_runner=lambda _root: tb.NO_SECRETS_REPORT)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tb.build_valid_tree(tmp_path / "tree")


def test_load_skips_blank_and_comment_lines_and_lowercases(tmp_path: Path) -> None:
    tokens = tokens_file(tmp_path, "# a comment", "", "  Some-Literal  ", "second")

    assert [(t.literal, t.number) for t in tokens] == [("some-literal", 3), ("second", 4)]


def test_unreadable_tokens_file_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(extra_tokens.ExtraTokensError):
        extra_tokens.load(tmp_path / "missing.txt")


def test_token_in_text_is_found_case_insensitively_with_its_line(root: Path, tmp_path: Path) -> None:
    tb.append(root, "README.md", f"Maintained by {LITERAL.upper()} since long.\n")

    report = run(root, tokens_file(tmp_path, "# owner", LITERAL))

    assert [(f.check, f.path, f.line) for f in report.findings] == [("extra-tokens", "README.md", 7)]
    assert report.findings[0].detail == "extra token (line 2 of the tokens file)"


def test_token_in_a_path_is_found(root: Path, tmp_path: Path) -> None:
    tb.write(root, f"docs/{LITERAL}-notes.md", "Plain text.\n")

    report = run(root, tokens_file(tmp_path, LITERAL))

    assert [(f.check, f.line) for f in report.findings] == [("extra-tokens", 0)]


def test_token_in_a_binary_file_is_found_without_a_line(root: Path, tmp_path: Path) -> None:
    (root / "data/blob.bin").write_bytes(b"\x00" + LITERAL.encode() + b"\x00")

    report = run(root, tokens_file(tmp_path, LITERAL))

    assert [(f.check, f.path, f.line) for f in report.findings] == [("extra-tokens", "data/blob.bin", 0)]


def test_a_finding_in_text_never_contains_the_token(root: Path, tmp_path: Path) -> None:
    tb.append(root, "README.md", f"{LITERAL}\n")

    report = run(root, tokens_file(tmp_path, LITERAL))

    assert report.findings
    assert all(LITERAL not in finding.render().lower() for finding in report.findings)


def test_tree_without_the_token_passes(root: Path, tmp_path: Path) -> None:
    assert run(root, tokens_file(tmp_path, LITERAL)).findings == []
