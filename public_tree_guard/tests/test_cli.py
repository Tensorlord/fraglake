"""``python -m public_tree_guard check``: exit codes and a report that names places, not values."""

from __future__ import annotations

from pathlib import Path

import pytest

from public_tree_guard import cli, secret_scan
from public_tree_guard.tests import tree_builder as tb

SKIP_HEAVY = ["--skip", "secrets", "--skip", "registry-pin"]


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tb.build_valid_tree(tmp_path / "tree")


def run(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = cli.main(["check", *args])
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_clean_tree_exits_zero(root: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = run(capsys, "--root", str(root), *SKIP_HEAVY)

    assert code == cli.EXIT_PASSED
    assert "PASSED" in out


def test_finding_exits_one_and_names_file_and_line_but_not_the_value(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tb.append(root, "README.md", f"Connect to {tb.private_address()} now.\n")

    code, out, _ = run(capsys, "--root", str(root), *SKIP_HEAVY)

    assert code == cli.EXIT_FINDINGS
    assert "README.md:7: [addresses]" in out
    assert tb.private_address() not in out
    assert "FAILED (1 findings)" in out


def test_skipped_checks_and_missing_tokens_file_are_named(root: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = run(capsys, "--root", str(root), *SKIP_HEAVY)

    assert code == cli.EXIT_PASSED
    assert "check secrets was skipped" in out
    assert "check registry-pin was skipped" in out
    assert "no --extra-tokens file" in out


def test_extra_tokens_file_is_applied_and_the_note_disappears(
    root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tokens = tmp_path / "tokens.txt"
    tokens.write_text("zq-owner-handle\n", encoding="utf-8")
    tb.append(root, "README.md", "Maintained by zq-owner-handle.\n")

    code, out, _ = run(capsys, "--root", str(root), "--extra-tokens", str(tokens), *SKIP_HEAVY)

    assert code == cli.EXIT_FINDINGS
    assert "README.md:7: [extra-tokens] extra token (line 1 of the tokens file)" in out
    assert "no --extra-tokens file" not in out
    assert "zq-owner-handle" not in out


def test_missing_tree_exits_two(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, _, err = run(capsys, "--root", str(tmp_path / "absent"), *SKIP_HEAVY)

    assert code == cli.EXIT_ERROR
    assert err.startswith("error:")


def test_unreadable_tokens_file_exits_two(root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, _, err = run(capsys, "--root", str(root), "--extra-tokens", str(tmp_path / "absent.txt"), *SKIP_HEAVY)

    assert code == cli.EXIT_ERROR
    assert err.startswith("error:")


def test_check_that_cannot_run_exits_two(
    root: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_docker(_root: Path) -> str:
        raise secret_scan.SecretScanError("docker is not installed, so gitleaks cannot run")

    monkeypatch.setattr(secret_scan, "run_in_container", no_docker)

    code, _, err = run(capsys, "--root", str(root), "--skip", "registry-pin")

    assert code == cli.EXIT_ERROR
    assert "docker" in err


def test_unknown_check_name_is_a_usage_error(root: Path) -> None:
    with pytest.raises(SystemExit) as raised:
        cli.main(["check", "--root", str(root), "--skip", "no-such-check"])

    assert raised.value.code == 2
