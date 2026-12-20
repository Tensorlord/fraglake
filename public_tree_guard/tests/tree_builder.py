"""A valid tree and the helpers that change it. Negative cases are the valid tree plus one change.

Values the guard must reject are assembled from fragments at run time, so that this file holds no literal
that the guard would flag when it checks the repository that contains these tests.
"""

from __future__ import annotations

from pathlib import Path

from public_tree_guard import allowlist as allowlist_module
from public_tree_guard import guard
from public_tree_guard.allowlist import AllowList

NO_SECRETS_REPORT = "[]"


def private_address() -> str:
    return ".".join(["192", "168", "1", "20"])


def ten_net_address() -> str:
    return ".".join(["10", "4", "5", "6"])


def public_address() -> str:
    return ".".join(["8", "8", "4", "4"])


def link_local_v6() -> str:
    return "fe80" + "::" + "1"


def drive_path() -> str:
    return "C" + ":\\" + "Users\\someone\\notes"


def mount_path() -> str:
    return "/mnt/" + "d/data"


def home_path() -> str:
    return "/home/" + "someone/notes"


def server_path() -> str:
    return "/srv/" + "datastore/lake"


def users_path() -> str:
    return "/Users/" + "someone/notes"


def profile_variable() -> str:
    return "%" + "USERPROFILE%" + "\\notes"


def real_looking_email() -> str:
    return "alice@" + "corp-mail.net"


def tracker_id(suffix: str = "ab12", separator: str = "-") -> str:
    return "cs" + separator + suffix


def empty_allowlist() -> AllowList:
    return allowlist_module.parse({"version": 1, "allow": []}, set(guard.ALLOWLISTABLE_CHECKS))


def allowlist_of(*entries: dict) -> AllowList:
    return allowlist_module.parse({"version": 1, "allow": list(entries)}, set(guard.ALLOWLISTABLE_CHECKS))


def write(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def append(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.write_text(path.read_text(encoding="utf-8") + text, encoding="utf-8")


def build_valid_tree(root: Path) -> Path:
    """A small tree that every check accepts: documentation addresses, the noreply e-mail, resolving imports."""
    write(
        root,
        "README.md",
        "# Sample\n"
        "\n"
        "The service listens on 127.0.0.1 and on 192.0.2.10, 198.51.100.7 and 203.0.113.9 in the examples.\n"
        "Reach the maintainers through 12345+maintainer@users.noreply.github.com.\n"
        "Images are named after the platform, for example cs-platform.\n"
        "Documentation lives at https://example.org/wiki/start.\n",
    )
    write(root, "AGENTS.md", "# Contributor notes\n\nRun the tests before you open a pull request.\n")
    write(root, "pkg/__init__.py", "")
    write(
        root,
        "pkg/main.py",
        "import json\n"
        "import numpy\n"
        "from pkg import helper\n"
        "from pkg.helper import answer\n"
        "from . import helper as sibling\n"
        "from .helper import answer as again\n"
        "\n"
        "\n"
        "def run():\n"
        "    return json.dumps([answer(), helper.answer(), sibling.answer(), again(), numpy])\n",
    )
    write(root, "pkg/helper.py", "def answer():\n    return 42\n")
    write(root, "data/blob.bin", "")
    (root / "data/blob.bin").write_bytes(b"\x00\x01\x02binary\x00")
    return root
