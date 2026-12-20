"""Each row of the guard's table: the valid tree passes, and each one-change variant fails that check only."""

from __future__ import annotations

from pathlib import Path

import pytest

from public_tree_guard import guard, private_paths
from public_tree_guard.tests import tree_builder as tb


def run(root: Path, allowlist=None, **kwargs) -> guard.Report:
    kwargs.setdefault("secrets_runner", lambda _root: tb.NO_SECRETS_REPORT)
    return guard.run(root, allowlist or tb.empty_allowlist(), **kwargs)


def failed_checks(report: guard.Report) -> set[str]:
    return {finding.check for finding in report.findings}


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tb.build_valid_tree(tmp_path / "tree")


def test_valid_tree_passes(root: Path) -> None:
    report = run(root)

    assert report.findings == []
    assert report.files_checked == 6


@pytest.mark.parametrize(
    "line",
    [
        tb.private_address(),
        tb.ten_net_address(),
        ".".join(["172", "16", "0", "9"]),
        tb.public_address(),
        tb.link_local_v6(),
    ],
)
def test_address_outside_loopback_and_documentation_ranges_fails(root: Path, line: str) -> None:
    tb.append(root, "README.md", f"Connect to {line} now.\n")

    assert failed_checks(run(root)) == {"addresses"}


@pytest.mark.parametrize("line", ["127.0.0.1", "192.0.2.77", "198.51.100.1", "203.0.113.200", "2001:db8::10", "::1"])
def test_loopback_and_documentation_addresses_pass(root: Path, line: str) -> None:
    tb.append(root, "README.md", f"Connect to {line} now.\n")

    assert run(root).findings == []


@pytest.mark.parametrize(
    "path",
    [
        tb.drive_path(),
        tb.mount_path(),
        tb.home_path(),
        tb.server_path(),
        tb.users_path(),
        tb.profile_variable(),
    ],
)
def test_personal_path_fails(root: Path, path: str) -> None:
    tb.append(root, "README.md", f"Data lives in {path} here.\n")

    assert failed_checks(run(root)) == {"personal-paths"}


def test_home_directory_placeholders_pass(root: Path) -> None:
    tb.append(root, "README.md", "Use /home/<user>/work or /home/{user}/work as the account directory.\n")

    assert run(root).findings == []


def test_email_address_fails(root: Path) -> None:
    tb.append(root, "README.md", f"Write to {tb.real_looking_email()} please.\n")

    assert failed_checks(run(root)) == {"emails"}


def test_noreply_address_passes(root: Path) -> None:
    tb.append(root, "README.md", "Commits use 99+someone@users.noreply.github.com as author.\n")

    assert run(root).findings == []


@pytest.mark.parametrize("suffix", ["ab12", "AB12", "xyz", "ab12.3", "ab12.3.4"])
def test_tracker_shaped_token_in_text_fails(root: Path, suffix: str) -> None:
    tb.append(root, "README.md", f"Tracked in {tb.tracker_id(suffix)} for later.\n")

    assert failed_checks(run(root)) == {"tracker-ids"}


@pytest.mark.parametrize("template", ["2026-01-01_{id}_name", "2026-01-01_{id}", "{id}_name", "x_{id}.1_y"])
def test_tracker_shaped_token_glued_to_an_underscore_in_text_fails(root: Path, template: str) -> None:
    tb.append(root, "README.md", f"See {template.format(id=tb.tracker_id())} for later.\n")

    assert failed_checks(run(root)) == {"tracker-ids"}


@pytest.mark.parametrize("name", ["2026-01-01_{id}_name.sql", "2026-01-01_{id}.sql", "{id}_name.md"])
def test_tracker_shaped_token_glued_to_an_underscore_in_a_path_fails(root: Path, name: str) -> None:
    tb.write(root, f"docs/{name.format(id=tb.tracker_id())}", "Plain text.\n")

    report = run(root)

    assert failed_checks(report) == {"tracker-ids"}
    assert [finding.line for finding in report.findings] == [0]


@pytest.mark.parametrize("separator", ["_", ""])
def test_tracker_shaped_token_without_a_hyphen_in_text_fails(root: Path, separator: str) -> None:
    tb.append(root, "README.md", f"See {tb.tracker_id(separator=separator)} for later.\n")

    assert failed_checks(run(root)) == {"tracker-ids"}


@pytest.mark.parametrize("separator", ["_", ""])
def test_tracker_shaped_token_without_a_hyphen_in_a_path_fails(root: Path, separator: str) -> None:
    tb.write(root, f"docs/notes_{tb.tracker_id(separator=separator)}.md", "Plain text.\n")

    report = run(root)

    assert failed_checks(report) == {"tracker-ids"}
    assert [finding.line for finding in report.findings] == [0]


@pytest.mark.parametrize("separator", ["_", ""])
def test_tracker_shaped_token_without_a_hyphen_with_a_child_number_fails(root: Path, separator: str) -> None:
    tb.append(root, "README.md", f"See {tb.tracker_id(separator=separator)}.3 for later.\n")

    assert failed_checks(run(root)) == {"tracker-ids"}


@pytest.mark.parametrize("separator", ["-", "_", ""])
@pytest.mark.parametrize("template", ["{id}47", "{id}7", "_{id}47_name", "{id}47.3", "x_{id}105"])
def test_tracker_shaped_token_with_a_child_number_glued_to_the_hash_in_text_fails(
    root: Path, separator: str, template: str
) -> None:
    tb.append(root, "README.md", f"See {template.format(id=tb.tracker_id(separator=separator))} for later.\n")

    assert failed_checks(run(root)) == {"tracker-ids"}


@pytest.mark.parametrize("separator", ["-", "_", ""])
@pytest.mark.parametrize("name", ["notes_{id}47.md", "{id}47_name.md", "2026-01-01_{id}7_name.sql"])
def test_tracker_shaped_token_with_a_child_number_glued_to_the_hash_in_a_path_fails(
    root: Path, separator: str, name: str
) -> None:
    tb.write(root, f"docs/{name.format(id=tb.tracker_id(separator=separator))}", "Plain text.\n")

    report = run(root)

    assert failed_checks(report) == {"tracker-ids"}
    assert [finding.line for finding in report.findings] == [0]


@pytest.mark.parametrize("template", ["{id}47x", "x{id}47", "a.{id}47"])
def test_glued_child_number_inside_a_longer_word_passes(root: Path, template: str) -> None:
    tb.append(root, "README.md", f"See {template.format(id=tb.tracker_id())} for later.\n")

    assert run(root).findings == []


@pytest.mark.parametrize("separator", ["_", ""])
def test_classified_name_without_a_hyphen_passes(root: Path, separator: str) -> None:
    name = tb.tracker_id("lake", separator)
    tb.append(root, "README.md", f"The package {name} is imported here.\n")
    allowlist = tb.allowlist_of({"check": "tracker-ids", "value": name, "reason": "package name"})

    assert run(root, allowlist).findings == []


@pytest.mark.parametrize("template", ["cs__{suffix}", "cs.{suffix}", "cs {suffix}", "cs_{suffix}x", "xcs_{suffix}"])
def test_prefix_with_another_separator_or_a_longer_word_passes(root: Path, template: str) -> None:
    tb.append(root, "README.md", f"See {template.format(suffix='ab12')} for later.\n")

    assert run(root).findings == []


@pytest.mark.parametrize("template", ["{id}x", "x{id}", "{id}5x", "a.{id}"])
def test_tracker_shaped_token_inside_a_longer_word_passes(root: Path, template: str) -> None:
    tb.append(root, "README.md", f"See {template.format(id=tb.tracker_id())} for later.\n")

    assert run(root).findings == []


def test_tracker_shaped_token_in_a_path_fails(root: Path) -> None:
    tb.write(root, f"docs/notes-{tb.tracker_id()}.md", "Plain text.\n")

    report = run(root)

    assert failed_checks(report) == {"tracker-ids"}
    assert [finding.line for finding in report.findings] == [0]


def test_classified_name_of_tracker_shape_passes(root: Path) -> None:
    tb.append(root, "README.md", f"The image {tb.tracker_id('lake')} is built here.\n")
    allowlist = tb.allowlist_of({"check": "tracker-ids", "value": tb.tracker_id("lake"), "reason": "image name"})

    assert run(root, allowlist).findings == []


@pytest.mark.parametrize("tree", private_paths.PRIVATE_TREES)
def test_file_under_a_private_directory_fails(root: Path, tree: str) -> None:
    tb.write(root, f"{tree}/page.md", "Plain text.\n")

    assert failed_checks(run(root)) == {"private-paths"}


@pytest.mark.parametrize("tree", private_paths.PRIVATE_TREES)
@pytest.mark.parametrize("form", ["{tree}/page.md", "./{tree}/page.md", "../{tree}/page.md"])
def test_link_into_a_private_directory_fails(root: Path, tree: str, form: str) -> None:
    tb.append(root, "README.md", f"See [notes]({form.format(tree=tree)}) for details.\n")

    assert failed_checks(run(root)) == {"private-paths"}


def test_private_directory_name_inside_a_longer_path_or_url_passes(root: Path) -> None:
    tree = private_paths.PRIVATE_TREES[0]
    tb.append(root, "README.md", f"See https://example.org/{tree}/page and docs/other-{tree}/page.\n")

    assert run(root).findings == []


@pytest.mark.parametrize("name", private_paths.INSTRUCTION_FILE_NAMES)
def test_agent_instruction_file_in_the_tree_fails(root: Path, name: str) -> None:
    tb.write(root, f"sub/{name}", "Private rules.\n")

    assert "private-paths" in failed_checks(run(root))


def test_compile_error_fails(root: Path) -> None:
    tb.write(root, "pkg/broken.py", "def broken(:\n    pass\n")

    report = run(root)

    assert failed_checks(report) == {"compile"}
    assert [(finding.path, finding.line) for finding in report.findings] == [("pkg/broken.py", 1)]


@pytest.mark.parametrize(
    "source",
    [
        "import pkg.missing\n",
        "from pkg.missing import thing\n",
        "from .missing import thing\n",
        "from ..missing import thing\n",
    ],
)
def test_import_that_does_not_resolve_inside_the_tree_fails(root: Path, source: str) -> None:
    tb.write(root, "pkg/extra.py", source)

    report = run(root)

    assert failed_checks(report) == {"imports"}
    assert [(finding.path, finding.line) for finding in report.findings] == [("pkg/extra.py", 1)]


def test_third_party_and_standard_library_imports_pass(root: Path) -> None:
    tb.write(
        root,
        "pkg/extra.py",
        "import os\nimport yaml\nfrom collections import abc\nfrom yaml import safe_load\n",
    )

    assert run(root).findings == []


def test_directory_without_init_that_shares_a_name_with_an_installed_package_is_not_the_trees_own(
    root: Path,
) -> None:
    tb.write(root, "jobs/vendorlib/dag.py", "x = 1\n")
    tb.write(root, "pkg/extra.py", "import vendorlib.sdk\nfrom vendorlib.sdk import thing\n")

    assert run(root).findings == []


def test_text_check_skips_binary_files(root: Path) -> None:
    (root / "data/blob.bin").write_bytes(b"\x00" + tb.private_address().encode() + b"\x00")

    assert run(root).findings == []


def test_allow_list_covers_one_value_in_the_named_files_only(root: Path) -> None:
    tb.write(root, "docs/a.md", f"Host {tb.private_address()}\n")
    tb.write(root, "docs/b.md", f"Host {tb.private_address()}\n")
    allowlist = tb.allowlist_of(
        {
            "check": "addresses",
            "value": tb.private_address(),
            "files": ["docs/a.md"],
            "reason": "synthetic",
        }
    )

    report = run(root, allowlist)

    assert [(finding.check, finding.path) for finding in report.findings] == [("addresses", "docs/b.md")]


def test_allow_list_prefix_covers_the_whole_matched_path(root: Path) -> None:
    tb.write(root, "docs/a.md", f"Data in {tb.server_path()} and in {tb.home_path()}.\n")
    allowlist = tb.allowlist_of(
        {
            "check": "personal-paths",
            "prefix": tb.server_path().split("/lake")[0],
            "reason": "synthetic",
        }
    )

    report = run(root, allowlist)

    assert [finding.line for finding in report.findings] == [1]
    assert failed_checks(report) == {"personal-paths"}
    assert len(report.findings) == 1


def test_skipped_check_is_named_in_the_report(root: Path) -> None:
    tb.append(root, "README.md", f"Connect to {tb.private_address()} now.\n")

    report = run(root, skip=["addresses"])

    assert report.findings == []
    assert report.skipped == ["addresses"]
