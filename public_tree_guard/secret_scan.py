"""Secrets: gitleaks, run in a container over the tree. A finding names file, line and rule, never the secret.

The triaged false-positive classes are the allow-list of ``gitleaks.toml``, next to this file.
"""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from collections.abc import Callable
from pathlib import Path

from public_tree_guard.findings import Finding

CHECK = "secrets"
GITLEAKS_IMAGE = "zricethezav/gitleaks:v8.30.1"
CONFIG_FILE = Path(__file__).resolve().parent / "gitleaks.toml"

# Runs gitleaks over ``root`` and returns the JSON report text. Tests replace it.
Runner = Callable[[Path], str]


class SecretScanError(RuntimeError):
    """gitleaks could not run or its report cannot be read."""


def run_in_container(root: Path) -> str:
    with tempfile.TemporaryDirectory(prefix="gitleaks-") as scratch:
        command = [
            "docker", "run", "--rm",
            "-v", f"{root.resolve().as_posix()}:/repo:ro",
            "-v", f"{CONFIG_FILE.parent.as_posix()}:/config:ro",
            "-v", f"{Path(scratch).resolve().as_posix()}:/out",
            GITLEAKS_IMAGE, "dir", "/repo", "--no-banner", "--redact=100",
            "-c", f"/config/{CONFIG_FILE.name}", "-f", "json", "-r", "/out/report.json",
        ]  # fmt: skip
        try:
            done = subprocess.run(
                command,
                capture_output=True,
                check=False,
                env={**os.environ, "MSYS_NO_PATHCONV": "1"},
            )
        except FileNotFoundError as exc:
            raise SecretScanError("docker is not installed, so gitleaks cannot run") from exc
        report = Path(scratch) / "report.json"
        # gitleaks exits 1 when it has findings and writes the report; any other failure writes none.
        if done.returncode not in (0, 1) or not report.is_file():
            raise SecretScanError(f"gitleaks did not run (exit {done.returncode}); is Docker running?")
        return report.read_text(encoding="utf-8")


def findings_from_report(report_text: str, tree_paths: set[str]) -> list[Finding]:
    """Findings of a gitleaks JSON report, restricted to files that belong to the tree.

    Only the file, the start line and the rule id are read; the matched text and the secret are never touched.
    """
    try:
        entries = json.loads(report_text or "[]")
    except json.JSONDecodeError as exc:
        raise SecretScanError("the gitleaks report is not valid JSON") from exc
    if entries is None:
        entries = []
    if not isinstance(entries, list):
        raise SecretScanError("the gitleaks report is not a list")
    found = []
    for entry in entries:
        path = str(entry.get("File", "")).removeprefix("/repo/")
        if path not in tree_paths:
            continue  # a file git ignores (a local-only file) is not part of the tree
        rule = str(entry.get("RuleID", "unknown"))
        found.append(Finding(CHECK, path, int(entry.get("StartLine") or 0), f"gitleaks rule {rule}"))
    return found


def check(root: Path, tree_paths: set[str], runner: Runner = run_in_container) -> list[Finding]:
    return findings_from_report(runner(root), tree_paths)
