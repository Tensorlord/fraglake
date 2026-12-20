"""Regenerate (or verify) the five distributions' release artifacts.

Usage (from ``agent/``):

    python -m scripts.release.generate_release --print   # show computed versions
    python -m scripts.release.generate_release --write   # regenerate + persist
    python -m scripts.release.generate_release --check   # CI lockfile gate
    python -m scripts.release.generate_release --print-committed-version cs2-analytics-agent

``--print-committed-version DIST`` prints one distribution's version as committed
in its pyproject (no git needed). agent-release.yml resolves the image version
through it, so the workflow step runs the same tested code path.

``--write`` rewrites, deterministically:

- each distribution's ``version = "..."`` pyproject line (MAJOR.MINOR from
  the package's strategy -- L2 derived from REGISTRY_VERSION, the others
  from their ``_version.py`` VERSION_BASE -- PATCH from the commit count of
  the shipped source tree, or from ``CS2_RELEASE_PATCHES`` where ``.git`` is
  unavailable, e.g. the Dockerfile.agent builder stage),
- every inter-distribution ``==`` pin (L2->L1, L3->L1/L2, L4->L0/L1/L2/L3),
- L4's committed ``_registry_expectation.py`` (from L2's registry.lock.json),
- each package's gitignored ``_build_info.py`` (version + commit sha stamp).

``--check`` is the CI lockfile gate: it renders the same tree and fails when
the committed state differs -- a PR that changes a distribution without
re-running ``--write`` (stale pins, stale versions, stale expectation)
fails here. After any commit that touches a distribution's shipped source
tree, re-run ``--write`` and commit the result.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from scripts.release import release_lib


def _agent_root() -> Path:
    # scripts/release/generate_release.py -> agent/
    return Path(__file__).resolve().parents[2]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--print", action="store_true", help="print computed versions as JSON")
    mode.add_argument("--write", action="store_true", help="regenerate and persist artifacts")
    mode.add_argument("--check", action="store_true", help="fail if committed state is stale")
    mode.add_argument(
        "--print-committed-version",
        metavar="DIST",
        choices=[spec.dist for spec in release_lib.PACKAGES],
        help="print DIST's version as committed in its pyproject, nothing else",
    )
    parser.add_argument(
        "--patches-json",
        default=None,
        help="explicit per-distribution patch counts as JSON "
        "(overrides CS2_RELEASE_PATCHES and git commit counts)",
    )
    parser.add_argument(
        "--build-sha",
        default=None,
        help="explicit commit sha to stamp (overrides CS2_AGENT_BUILD_SHA and git)",
    )
    parser.add_argument(
        "--stamp-only",
        action="store_true",
        help="with --write: do NOT recompute versions -- read the committed "
        "pyproject versions (the CI-gated release state) and only stamp the "
        "gitignored _build_info.py files. The Dockerfile.agent builder-stage "
        "mode: no .git in the build context, and the committed pyprojects "
        "already carry the CI-computed versions.",
    )
    args = parser.parse_args(argv)

    agent_root = _agent_root()
    if args.print_committed_version is not None:
        print(release_lib.read_committed_versions(agent_root)[args.print_committed_version])
        return 0

    if args.stamp_only:
        if not args.write:
            parser.error("--stamp-only only makes sense with --write")
        versions = release_lib.read_committed_versions(agent_root)
        sha = (
            args.build_sha
            if args.build_sha is not None
            else release_lib.resolve_build_sha(agent_root)
        )
        if sha == "unknown":
            print(
                "WARNING: stamping wheels with build sha 'unknown' -- pass "
                "BUILD_SHA/CS2_AGENT_BUILD_SHA for a release image",
                file=sys.stderr,
            )
        for spec in release_lib.PACKAGES:
            rel = f"{spec.rel_src}/{spec.import_name}/_build_info.py"
            (agent_root / rel).write_text(
                release_lib.render_build_info(versions[spec.dist], sha),
                encoding="utf-8",
                newline="\n",
            )
        print(f"stamped _build_info.py for {len(versions)} distributions (sha: {sha})")
        for dist, version in sorted(versions.items()):
            print(f"  {dist} == {version}")
        return 0

    tree = release_lib.render_generated_tree(
        agent_root,
        patches_json=args.patches_json,
        build_sha=args.build_sha,
    )

    if args.print:
        payload = {
            "versions": tree.versions,
            "build_sha": tree.build_sha,
        }
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    if args.write:
        written = release_lib.write_generated_tree(tree, agent_root)
        print(f"build sha: {tree.build_sha}")
        for dist, version in sorted(tree.versions.items()):
            print(f"  {dist} == {version}")
        print(f"wrote {len(written)} files:")
        for rel in written:
            print(f"  {rel}")
        return 0

    drift = release_lib.check_generated_tree(tree, agent_root)
    if drift:
        print("GENERATED RELEASE ARTIFACTS ARE STALE:", file=sys.stderr)
        for line in drift:
            print(f"  - {line}", file=sys.stderr)
        print(
            "Re-run `python -m scripts.release.generate_release --write` from agent/ "
            "and commit the result.",
            file=sys.stderr,
        )
        return 1
    print("generated release artifacts are current")
    for dist, version in sorted(tree.versions.items()):
        print(f"  {dist} == {version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
