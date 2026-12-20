"""E-mail addresses. Only the GitHub noreply domain is accepted without an allow-list entry.

The value handed to the allow-list is the lower-cased domain, so that reserved example domains are one entry each.
"""

from __future__ import annotations

import re
from collections.abc import Iterator

from public_tree_guard.findings import Hit

CHECK = "emails"
ACCEPTED_DOMAIN = "users.noreply.github.com"

_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,})")


def scan(text: str) -> Iterator[Hit]:
    for number, line in enumerate(text.splitlines(), 1):
        for match in _EMAIL.finditer(line):
            domain = match.group(1).lower()
            if domain != ACCEPTED_DOMAIN:
                yield Hit(number, "e-mail address", domain)
