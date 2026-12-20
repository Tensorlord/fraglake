"""Absolute-path recognition covers the Windows and the POSIX form on every platform."""

from __future__ import annotations

import pytest

from cs_platform_common.absolute_path import is_absolute_path

BACKSLASH = chr(92)


@pytest.mark.parametrize(
    "value",
    [
        f"D:{BACKSLASH}experiments",
        "C:/experiments",
        f"{BACKSLASH}{BACKSLASH}host{BACKSLASH}share{BACKSLASH}experiments",
        "/var/experiments",
        "/",
    ],
)
def test_absolute_forms_are_accepted(value: str) -> None:
    assert is_absolute_path(value)


@pytest.mark.parametrize(
    "value",
    ["experiments", "./experiments", f"..{BACKSLASH}experiments", "D:experiments", ""],
)
def test_relative_forms_are_rejected(value: str) -> None:
    assert not is_absolute_path(value)
