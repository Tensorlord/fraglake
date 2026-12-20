"""One finding of a check: where it is and what kind it is, never the matched text."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, order=True)
class Finding:
    check: str
    path: str
    # 1-based; 0 when the finding belongs to the whole file (a path, a binary file, a missing file).
    line: int
    # A fixed description of the kind of finding. It never holds the matched text: a match may be a secret.
    detail: str

    def render(self) -> str:
        where = f"{self.path}:{self.line}" if self.line else self.path
        return f"{where}: [{self.check}] {self.detail}"


@dataclass(frozen=True)
class Hit:
    """A raw match of a scanner. ``value`` is used to consult the allow-list and is dropped after that."""

    line: int
    detail: str
    value: str
