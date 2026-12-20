"""IP addresses that are not loopback or in a documentation range. Closed grammar: IP literals."""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Iterator

from public_tree_guard.findings import Hit

CHECK = "addresses"

_IPV4 = re.compile(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?![\w.]*\d)")
_IPV6 = re.compile(r"(?<![\w:.])(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}(?![\w:])")
_ALLOWED = [
    ipaddress.ip_network(net)
    for net in (
        "127.0.0.0/8",
        "0.0.0.0/32",
        "192.0.2.0/24",
        "198.51.100.0/24",
        "203.0.113.0/24",
        "::1/128",
        "::/128",
        "2001:db8::/32",
    )
]


def scan(text: str) -> Iterator[Hit]:
    for number, line in enumerate(text.splitlines(), 1):
        for match in _IPV4.finditer(line):
            try:
                address = ipaddress.IPv4Address(match.group())
            except ValueError:
                continue
            if not any(address in net for net in _ALLOWED):
                yield Hit(
                    number,
                    "IPv4 address outside loopback and the documentation ranges",
                    match.group(),
                )
        for match in _IPV6.finditer(line):
            try:
                address6 = ipaddress.IPv6Address(match.group())
            except ValueError:
                continue
            if not any(address6 in net for net in _ALLOWED):
                yield Hit(
                    number,
                    "IPv6 address outside loopback and the documentation range",
                    match.group(),
                )
