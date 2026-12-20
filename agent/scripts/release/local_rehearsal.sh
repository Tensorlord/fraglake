#!/usr/bin/env bash
# End-to-end LOCAL release rehearsal (AC1/AC3/AC5 evidence).
#
# Builds the five wheels + PEP 503 index from the CURRENT commit, serves the
# index over a local HTTP server, installs cs2-analytics-agent into a CLEAN
# venv from that index alone (third-party deps from PyPI; the five
# first-party distributions exist ONLY on the local index, so their
# provenance is structural), then verifies from the clean venv:
#
# - all five distributions import from the venv's site-packages (never the
#   working tree -- PYTHONPATH is scrubbed),
# - each installed version equals the CI-computed version,
# - the commit sha stamped into every wheel is retrievable at runtime and
#   resolves to a real commit,
# - L4's registry-expectation boot assertion passes against the installed L2.
set -euo pipefail

cd "$(dirname "$0")/../.."
PYTHON="${PYTHON:-python}"
PORT="${PORT:-8765}"
VENV_DIR=".rehearsal-venv"

bash scripts/release/build_wheels.sh

EXPECTED_JSON="$("$PYTHON" -m scripts.release.generate_release --print)"

"$PYTHON" -m http.server "$PORT" --bind 127.0.0.1 --directory release-index > /dev/null 2>&1 &
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null || true' EXIT
sleep 1

rm -rf "$VENV_DIR"
"$PYTHON" -m venv "$VENV_DIR"
VENV_PY="$VENV_DIR/Scripts/python"
[ -x "$VENV_PY" ] || VENV_PY="$VENV_DIR/bin/python"

# No --extra-index-url games for the five first-party dists: they exist only on the
# local index. PyPI is needed solely for third-party deps.
env -u PYTHONPATH "$VENV_PY" -m pip install --quiet \
    --index-url "http://127.0.0.1:${PORT}/simple/" \
    --extra-index-url https://pypi.org/simple/ \
    cs2-analytics-agent

env -u PYTHONPATH EXPECTED_JSON="$EXPECTED_JSON" "$VENV_PY" - <<'PY'
import json
import os
import subprocess
import sys

expected = json.loads(os.environ["EXPECTED_JSON"])
expected_versions = expected["versions"]
expected_sha = expected["build_sha"]
print(f"expected versions: {expected_versions}")
print(f"expected build sha: {expected_sha}")

import importlib
import importlib.metadata

dists = {
    "cs-platform-common": "cs_platform_common",
    "cs2-metric-contracts": "cs2_metric_contracts",
    "cs2-semantic-registry": "cs2_semantic_registry",
    "cs2-metric-compiler": "cs2_metric_compiler",
    "cs2-analytics-agent": "cs2_analytics_agent",
}
venv_root = sys.prefix
for dist, module_name in dists.items():
    module = importlib.import_module(module_name)
    module_file = str(module.__file__)
    assert module_file.startswith(venv_root), (
        f"{module_name} imported from {module_file}, NOT the clean venv {venv_root}"
    )
    installed = importlib.metadata.version(dist)
    assert installed == expected_versions[dist], (
        f"{dist}: installed {installed} != computed {expected_versions[dist]}"
    )
    stamp = importlib.import_module(f"{module_name}._build_info")
    assert stamp.__build_sha__ == expected_sha, (
        f"{dist}: stamped sha {stamp.__build_sha__} != build sha {expected_sha}"
    )
    assert stamp.__version__ == installed
    print(f"  {dist}=={installed} @ {stamp.__build_sha__[:12]} ({module_file})")

# The stamped sha resolves to a REAL commit.
subprocess.run(
    ["git", "cat-file", "-e", f"{expected_sha}^{{commit}}"], check=True
)
print(f"stamped sha {expected_sha[:12]} resolves to a real commit")

# L4's registry-expectation boot assertion passes against the installed L2.
from cs2_analytics_agent.composition import configure_registry_from_settings
from cs2_analytics_agent.settings import get_settings

configure_registry_from_settings(get_settings().retrieval)
print("boot assertion (registry expectation vs installed L2): OK")
PY

echo "REHEARSAL OK: clean venv resolved all five distributions from the local index alone"
