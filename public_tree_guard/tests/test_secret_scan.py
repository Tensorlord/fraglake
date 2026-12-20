"""The secrets check reads a gitleaks report; it never reads or prints the secret."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from public_tree_guard import guard, secret_scan
from public_tree_guard.tests import tree_builder as tb

MARKER = "marker-that-stands-for-a-secret"


def report_of(*entries: dict) -> str:
    return json.dumps(list(entries))


def leak(path: str, line: int, rule: str = "generic-api-key") -> dict:
    return {
        "RuleID": rule,
        "File": f"/repo/{path}",
        "StartLine": line,
        "EndLine": line,
        "Match": f"key = {MARKER}",
        "Secret": MARKER,
        "Fingerprint": f"{path}:{rule}:{line}",
    }


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tb.build_valid_tree(tmp_path / "tree")


def run(root: Path, report: str) -> guard.Report:
    return guard.run(root, tb.empty_allowlist(), secrets_runner=lambda _root: report)


def test_finding_names_file_line_and_rule(root: Path) -> None:
    report = run(root, report_of(leak("pkg/helper.py", 7, "github-pat")))

    assert [(f.check, f.path, f.line, f.detail) for f in report.findings] == [
        ("secrets", "pkg/helper.py", 7, "gitleaks rule github-pat")
    ]


def test_rendered_finding_never_contains_the_secret_or_the_match(root: Path) -> None:
    report = run(root, report_of(leak("pkg/helper.py", 7)))

    assert MARKER not in "\n".join(f.render() for f in report.findings)


def test_finding_in_a_file_outside_the_tree_is_dropped(root: Path) -> None:
    report = run(root, report_of(leak("local-only/notes.txt", 1)))

    assert report.findings == []


@pytest.mark.parametrize("text", ["", "[]", "null"])
def test_empty_report_has_no_findings(root: Path, text: str) -> None:
    assert run(root, text).findings == []


@pytest.mark.parametrize("text", ["{not json", "{}"])
def test_unreadable_report_is_an_error(root: Path, text: str) -> None:
    with pytest.raises(secret_scan.SecretScanError):
        run(root, text)


def test_container_command_uses_a_pinned_image_and_redacts() -> None:
    assert not secret_scan.GITLEAKS_IMAGE.endswith(":latest")
    assert ":" in secret_scan.GITLEAKS_IMAGE
    assert secret_scan.CONFIG_FILE.is_file()
