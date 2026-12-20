"""publish_directory replaces an output directory whole and never leaves staging behind."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from cs_platform_common.directory_publication import publish_directory


def _write_file(name: str) -> Callable[[Path], None]:
    def write(staging: Path) -> None:
        (staging / name).write_text(name, encoding="utf-8")

    return write


def test_a_new_output_is_created_with_its_parents_and_returned(tmp_path: Path) -> None:
    final = tmp_path / "a" / "b" / "name"

    assert publish_directory(final, _write_file("new.txt")) == final
    assert [p.name for p in final.iterdir()] == ["new.txt"]
    assert [p.name for p in final.parent.iterdir()] == ["name"]


def test_the_previous_output_is_replaced_whole(tmp_path: Path) -> None:
    final = tmp_path / "out" / "name"
    publish_directory(final, _write_file("old.txt"))

    publish_directory(final, _write_file("new.txt"))

    assert [p.name for p in final.iterdir()] == ["new.txt"]
    assert [p.name for p in final.parent.iterdir()] == ["name"]


def test_the_writer_fills_a_hidden_sibling_staging_directory(tmp_path: Path) -> None:
    final = tmp_path / "out" / "name"
    seen: list[Path] = []

    def write(staging: Path) -> None:
        seen.append(staging)
        assert staging.is_dir()
        assert staging.parent == final.parent

    publish_directory(final, write)

    assert seen[0].name.startswith(".name.")
    assert seen[0].name.endswith(".tmp")
    assert not seen[0].exists()


@pytest.mark.parametrize("error", [RuntimeError("disk full"), KeyboardInterrupt()])
def test_a_failed_write_keeps_the_previous_output_and_leaves_no_staging_directory(
    tmp_path: Path, error: BaseException
) -> None:
    final = tmp_path / "out" / "name"
    publish_directory(final, _write_file("old.txt"))

    def failing(staging: Path) -> None:
        (staging / "partial.txt").write_text("partial", encoding="utf-8")
        raise error

    with pytest.raises(type(error)):
        publish_directory(final, failing)

    assert [p.name for p in final.iterdir()] == ["old.txt"]
    assert [p.name for p in final.parent.iterdir()] == ["name"]
