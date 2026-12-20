"""Literals only the owner can list (handles, private names, exact tracker IDs), read from a file.

One literal per line; blank lines and lines starting with '#' are ignored. A literal matches as a case-insensitive
substring of a file's text or path. A finding names the line of the tokens file, never the token.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from public_tree_guard.findings import Hit

CHECK = "extra-tokens"


class ExtraTokensError(ValueError):
    """The tokens file cannot be read."""


@dataclass(frozen=True)
class Token:
    literal: str  # lower-cased
    number: int  # line of the tokens file


def load(path: Path) -> list[Token]:
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        raise ExtraTokensError(f"cannot read the extra-tokens file: {type(exc).__name__}") from exc
    tokens = []
    for number, line in enumerate(lines, 1):
        literal = line.strip()
        if literal and not literal.startswith("#"):
            tokens.append(Token(literal.lower(), number))
    return tokens


def _detail(token: Token) -> str:
    return f"extra token (line {token.number} of the tokens file)"


def scan(tokens: list[Token], text: str) -> Iterator[Hit]:
    for number, line in enumerate(text.splitlines(), 1):
        lowered = line.lower()
        for token in tokens:
            if token.literal in lowered:
                yield Hit(number, _detail(token), "")


def scan_path(tokens: list[Token], path: str) -> Iterator[Hit]:
    lowered = path.lower()
    return (Hit(0, _detail(token), "") for token in tokens if token.literal in lowered)
