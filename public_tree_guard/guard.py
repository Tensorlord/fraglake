"""Runs the checks over a tree and collects their findings."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from public_tree_guard import (
    addresses,
    emails,
    extra_tokens,
    local_only,
    personal_paths,
    private_paths,
    python_sources,
    registry_pin,
    secret_scan,
    tracker_ids,
)
from public_tree_guard.allowlist import ALLOWLIST_FILE, AllowList
from public_tree_guard.findings import Finding, Hit
from public_tree_guard.tree import TreeFile, read_tree

# Checks that read the text of every text file; each is a scanner over one file's text.
_TEXT_SCANNERS: dict[str, Callable[[str], Iterator[Hit]]] = {
    addresses.CHECK: addresses.scan,
    personal_paths.CHECK: personal_paths.scan,
    emails.CHECK: emails.scan,
    tracker_ids.CHECK: tracker_ids.scan,
    private_paths.CHECK: private_paths.scan,
}
_PATH_SCANNERS: dict[str, Callable[[str], Iterator[Hit]]] = {
    tracker_ids.CHECK: tracker_ids.scan_path,
    private_paths.CHECK: private_paths.scan_path,
}

ALL_CHECKS = (
    addresses.CHECK,
    personal_paths.CHECK,
    emails.CHECK,
    secret_scan.CHECK,
    tracker_ids.CHECK,
    private_paths.CHECK,
    local_only.CHECK,
    python_sources.COMPILE_CHECK,
    python_sources.IMPORTS_CHECK,
    registry_pin.CHECK,
)
# The allow-list as a tree path: it is exempt from the text checks because it names the accepted values.
ALLOWLIST_PATH = f"{ALLOWLIST_FILE.parent.name}/{ALLOWLIST_FILE.name}"
# The checks an allow-list entry may name.
ALLOWLISTABLE_CHECKS = frozenset(_TEXT_SCANNERS) | {python_sources.IMPORTS_CHECK}


@dataclass
class Report:
    files_checked: int = 0
    findings: list[Finding] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.findings


def _accepted(hits: Iterable[Hit], check: str, path: str, allowlist: AllowList) -> Iterator[Finding]:
    for hit in hits:
        if not allowlist.allows(check, path, hit.value):
            yield Finding(check, path, hit.line, hit.detail)


def _text_findings(file: TreeFile, enabled: set[str], allowlist: AllowList) -> Iterator[Finding]:
    for check, scan_path in _PATH_SCANNERS.items():
        if check in enabled:
            yield from _accepted(scan_path(file.path), check, file.path, allowlist)
    if file.is_binary or file.path == ALLOWLIST_PATH:
        return  # the allow-list quotes the values it accepts; the secrets and extra-tokens checks still read it
    text = file.text
    for check, scan in _TEXT_SCANNERS.items():
        if check in enabled:
            yield from _accepted(scan(text), check, file.path, allowlist)


def run(
    root: Path,
    allowlist: AllowList,
    *,
    tokens: list[extra_tokens.Token] | None = None,
    skip: Iterable[str] = (),
    secrets_runner: secret_scan.Runner | None = None,
    registry_runner: registry_pin.Runner | None = None,
) -> Report:
    skipped = set(skip)
    enabled = set(ALL_CHECKS) - skipped
    files = read_tree(root)
    report = Report(files_checked=len(files), skipped=sorted(skipped))
    found = report.findings

    for file in files:
        found.extend(_text_findings(file, enabled, allowlist))
        if tokens:
            found.extend(
                Finding(extra_tokens.CHECK, file.path, hit.line, hit.detail)
                for hit in extra_tokens.scan_path(tokens, file.path)
            )
            literal_view = file.raw_text if file.is_binary else file.text
            found.extend(
                Finding(extra_tokens.CHECK, file.path, 0 if file.is_binary else hit.line, hit.detail)
                for hit in extra_tokens.scan(tokens, literal_view)
            )

    if local_only.CHECK in enabled:
        found.extend(local_only.check(root))
    if python_sources.COMPILE_CHECK in enabled:
        found.extend(python_sources.compile_findings(files))
    if python_sources.IMPORTS_CHECK in enabled:
        index = python_sources.ModuleIndex([f.path for f in files])
        stdlib = python_sources.standard_library()
        for file in files:
            if file.path.endswith(".py"):
                found.extend(
                    _accepted(
                        python_sources.scan_imports(file, index, stdlib),
                        python_sources.IMPORTS_CHECK,
                        file.path,
                        allowlist,
                    )
                )
    if secret_scan.CHECK in enabled:
        found.extend(secret_scan.check(root, {f.path for f in files}, secrets_runner or secret_scan.run_in_container))
    if registry_pin.CHECK in enabled:
        found.extend(registry_pin.check(root, registry_runner or registry_pin.run_loader))

    report.findings = sorted(set(found))
    return report
