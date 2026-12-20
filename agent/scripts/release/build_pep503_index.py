"""Build a static PEP 503 flat index from a directory of wheels.

Layout produced (what pip's simple protocol needs, and nothing more):

    <out>/simple/index.html                 root page: one anchor per project
    <out>/simple/<project>/index.html       project page: one anchor per file
    <out>/packages/<wheel files>            the wheel payloads (flat)

Project names are PEP 503-normalized (lowercase, runs of ``-_.`` -> ``-``).
Anchors carry ``#sha256=<hash>`` fragments so pip verifies payload integrity
against the page it fetched. Hrefs are relative (``../../packages/...``) so
the same tree works from a local ``python -m http.server``, a ``file://``
URL, and a MinIO bucket (where the project page is uploaded as the exact
``simple/<project>/`` object key -- see publish_index.sh).

Fail-closed: an empty wheels directory is an error, and every first-party
wheel expected by the release (the five first-party distributions) must be present
when ``--require`` is given.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import re
import shutil
import sys
from pathlib import Path

_REPOSITORY_META = '<meta name="pypi:repository-version" content="1.0">'


def normalize_project_name(name: str) -> str:
    """PEP 503 name normalization."""
    return re.sub(r"[-_.]+", "-", name).lower()


def _wheel_project_name(filename: str) -> str:
    # <distribution>-<version>-<python>-<abi>-<platform>.whl; the
    # distribution component itself cannot contain '-', so split once.
    return filename.split("-", 1)[0]


def build_index(wheels_dir: Path, out_dir: Path) -> dict[str, list[str]]:
    """Materialize the index tree. Returns ``{project: [wheel filenames]}``."""
    wheels = sorted(wheels_dir.glob("*.whl"))
    if not wheels:
        msg = f"{wheels_dir}: no *.whl files found -- build the wheels first"
        raise ValueError(msg)

    projects: dict[str, list[str]] = {}
    packages_dir = out_dir / "packages"
    packages_dir.mkdir(parents=True, exist_ok=True)
    for wheel in wheels:
        project = normalize_project_name(_wheel_project_name(wheel.name))
        projects.setdefault(project, []).append(wheel.name)
        shutil.copyfile(wheel, packages_dir / wheel.name)

    for project, filenames in sorted(projects.items()):
        project_dir = out_dir / "simple" / project
        project_dir.mkdir(parents=True, exist_ok=True)
        anchors = []
        for filename in sorted(filenames):
            digest = hashlib.sha256((packages_dir / filename).read_bytes()).hexdigest()
            escaped = html.escape(filename)
            anchors.append(
                f'    <a href="../../packages/{escaped}#sha256={digest}">{escaped}</a><br/>'
            )
        page = (
            "<!DOCTYPE html>\n<html>\n  <head>\n"
            f"    {_REPOSITORY_META}\n"
            f"    <title>Links for {project}</title>\n  </head>\n  <body>\n"
            f"    <h1>Links for {project}</h1>\n" + "\n".join(anchors) + "\n  </body>\n</html>\n"
        )
        (project_dir / "index.html").write_text(page, encoding="utf-8", newline="\n")

    simple_dir = out_dir / "simple"
    root_anchors = [
        f'    <a href="{project}/">{project}</a><br/>' for project in sorted(projects)
    ]
    root_page = (
        "<!DOCTYPE html>\n<html>\n  <head>\n"
        f"    {_REPOSITORY_META}\n"
        "    <title>Simple index</title>\n  </head>\n  <body>\n"
        + "\n".join(root_anchors)
        + "\n  </body>\n</html>\n"
    )
    (simple_dir / "index.html").write_text(root_page, encoding="utf-8", newline="\n")
    return projects


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheels", required=True, type=Path, help="directory of built wheels")
    parser.add_argument("--out", required=True, type=Path, help="output index directory")
    parser.add_argument(
        "--require",
        action="append",
        default=[],
        help="project name that must be present in the index (repeatable)",
    )
    args = parser.parse_args(argv)
    if args.out.exists():
        shutil.rmtree(args.out)
    projects = build_index(args.wheels, args.out)
    missing = [name for name in args.require if normalize_project_name(name) not in projects]
    if missing:
        print(f"index is missing required projects: {missing}", file=sys.stderr)
        return 1
    for project, filenames in sorted(projects.items()):
        print(f"  {project}: {len(filenames)} file(s)")
    print(f"index written to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
