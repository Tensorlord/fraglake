"""Issue-tracker IDs by shape: the project prefix, an optional ``-`` or ``_``, a 3 to 4 character hash, optional
child numbers (separated by a dot, or glued to the hash as digits).

The shape is a closed grammar. Which tokens of that shape are real IDs is not decided here: a token that is
an ordinary name (an image name, a bucket name, a package name) is listed in the allow-list under its lower-cased
root (``cs-lake``, ``cs_data``), and the exact IDs only the owner knows come in through
``--extra-tokens``. The separator is optional because an ID also appears glued to an underscore or to nothing:
those are the shapes that slipped through while only the hyphen was accepted. The same holds for a child number
glued to the hash (``<hash>47``): the hash is followed by digits there, and the digits belong to the ID.
"""

from __future__ import annotations

import re
from collections.abc import Iterator

from public_tree_guard.findings import Hit

CHECK = "tracker-ids"
PREFIX = "cs"

# The boundary classes are letters, digits and the dot: an ID glued to an underscore (a migration file name
# such as ``2026-01-01_<id>_name.sql``) is still an ID. The dot before keeps a file
# suffix such as ``foo.cs-ab12`` out. Digits right after the hash are a glued child number and are part of the
# match; the reported root is the prefix, the separator and the hash only.
_BEFORE = r"(?<![A-Za-z0-9.])"
_AFTER = r"(?![A-Za-z0-9])"
_ID = re.compile(
    rf"{_BEFORE}(?P<root>{PREFIX}[-_]?[a-z0-9]{{3,4}})\d*(?:\.\d+)*(?:\.[A-Z]\d+)?{_AFTER}",
    re.IGNORECASE,
)
DETAIL = "token with the shape of an issue-tracker ID"


def scan(text: str) -> Iterator[Hit]:
    for number, line in enumerate(text.splitlines(), 1):
        for match in _ID.finditer(line):
            yield Hit(number, DETAIL, match.group("root").lower())


def scan_path(path: str) -> Iterator[Hit]:
    for match in _ID.finditer(path):
        yield Hit(0, DETAIL, match.group("root").lower())
