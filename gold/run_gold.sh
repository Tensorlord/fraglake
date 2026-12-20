#!/usr/bin/env bash
# run_gold.sh — thin wrapper around scripts/rebuild_gold_dbt_weekly.py.
#
# Runs the idempotent weekly-windowed gold dbt rebuild directly on the host
# Python venv (no docker exec, no Trino).  All arguments are forwarded to the
# Python driver unchanged.
#
# Usage:
#   ./run_gold.sh                        # incremental build, default date range
#   ./run_gold.sh --reset                # full rebuild (window 1 --full-refresh)
#   ./run_gold.sh --start 2026-03-17 --end 2026-03-31  # backfill sub-range
#   ./run_gold.sh --dry-run              # preview plan offline
#   ./run_gold.sh --help                 # show all options
#
# The script must be executed from the repo root (where dbt_project.yml lives).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$SCRIPT_DIR"

exec python "$REPO_ROOT/scripts/rebuild_gold_dbt_weekly.py" "$@"
