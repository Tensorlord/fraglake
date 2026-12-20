"""``python -m public_tree_guard check``: fail when the tree holds something that must not be public.

Exit codes: 0 every check passed; 1 at least one finding; 2 the guard could not run (a file it needs is
unreadable, Docker or a package is missing, a bad argument). A finding names the file, the line and the kind
of problem, never the matched text.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from public_tree_guard import allowlist as allowlist_module
from public_tree_guard import extra_tokens, guard, registry_pin, secret_scan
from public_tree_guard.tree import TreeError

EXIT_PASSED = 0
EXIT_FINDINGS = 1
EXIT_ERROR = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m public_tree_guard", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check", help="run every check over the tree")
    check.add_argument("--root", default=".", help="the tree to check (default: the current directory)")
    check.add_argument(
        "--extra-tokens",
        metavar="FILE",
        help="file with one literal per line (handles, private names, exact tracker IDs) that must not appear",
    )
    check.add_argument(
        "--skip",
        action="append",
        default=[],
        choices=guard.ALL_CHECKS,
        metavar="CHECK",
        help="leave a check out (it is named in the output); one of: " + ", ".join(guard.ALL_CHECKS),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    root = Path(args.root)
    if not root.is_dir():
        print(f"error: the tree {args.root!r} is not a directory", file=sys.stderr)
        return EXIT_ERROR
    try:
        allowlist = allowlist_module.load(allowlist_module.ALLOWLIST_FILE, set(guard.ALLOWLISTABLE_CHECKS))
        tokens = extra_tokens.load(Path(args.extra_tokens)) if args.extra_tokens else None
        report = guard.run(root.resolve(), allowlist, tokens=tokens, skip=args.skip)
    except (
        TreeError,
        allowlist_module.AllowListError,
        extra_tokens.ExtraTokensError,
        secret_scan.SecretScanError,
        registry_pin.RegistryCheckError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_ERROR

    for finding in report.findings:
        print(finding.render())
    for check in report.skipped:
        print(f"note: check {check} was skipped")
    if tokens is None:
        print("note: no --extra-tokens file; the names only the owner can list were not checked")
    unused = allowlist.unused()
    if unused:
        print(f"note: {len(unused)} allow-list entries matched nothing in this tree")
    status = "PASSED" if report.passed else f"FAILED ({len(report.findings)} findings)"
    print(f"public_tree_guard: {report.files_checked} files checked: {status}")
    return EXIT_PASSED if report.passed else EXIT_FINDINGS
