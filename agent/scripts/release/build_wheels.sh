#!/usr/bin/env bash
# Build the five first-party wheels + the static PEP 503 index.
#
# Run from anywhere; operates on the agent/ tree containing this script.
# Steps: verify the committed release state is current (lockfile gate),
# re-stamp the gitignored _build_info.py files with the current commit sha,
# refuse to build an unstamped ("unknown" sha) release, build the five
# wheels, and lay out the PEP 503 index under release-index/.
set -euo pipefail

cd "$(dirname "$0")/../.."
PYTHON="${PYTHON:-python}"

"$PYTHON" -m scripts.release.generate_release --check
"$PYTHON" -m scripts.release.generate_release --write

"$PYTHON" - <<'PY'
from pathlib import Path

from scripts.release import release_lib

sha = release_lib.resolve_build_sha(Path(".").resolve())
if sha == "unknown":
    raise SystemExit(
        "refusing to build a release stamped 'unknown': pass CS2_AGENT_BUILD_SHA "
        "or run from a git checkout"
    )
print(f"build sha: {sha}")
PY

rm -rf dist release-index
"$PYTHON" -m pip wheel --no-deps -w dist \
    ../common \
    ./packages/cs2-metric-contracts \
    ./packages/cs2-semantic-registry \
    ./packages/cs2-metric-compiler \
    .

"$PYTHON" -m scripts.release.build_pep503_index --wheels dist --out release-index \
    --require cs-platform-common \
    --require cs2-metric-contracts \
    --require cs2-semantic-registry \
    --require cs2-metric-compiler \
    --require cs2-analytics-agent

ls -1 dist/*.whl
echo "OK: wheels + PEP 503 index ready under dist/ and release-index/"
