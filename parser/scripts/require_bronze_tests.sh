#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PARSER_OR_DEPS_RE='^(cmd/bronze_parser/|internal/bronze_handlers/|internal/models/|internal/roundclock/|internal/bombclock/|go\.mod$|go\.sum$)'
TEST_RE='^(cmd/bronze_parser/.*_test\.go$|internal/bronze_handlers/.*_test\.go$|internal/models/.*_test\.go$|internal/roundclock/.*_test\.go$|internal/bombclock/.*_test\.go$)'

resolve_range() {
	if [[ $# -ge 2 && -n "${1:-}" && -n "${2:-}" ]]; then
		echo "$1..$2"
		return
	fi

	if [[ -n "${GITHUB_BASE_REF:-}" ]] && git rev-parse --verify "origin/${GITHUB_BASE_REF}" >/dev/null 2>&1; then
		local base_sha
		base_sha="$(git merge-base "origin/${GITHUB_BASE_REF}" HEAD)"
		echo "${base_sha}..HEAD"
		return
	fi

	if git rev-parse --verify origin/main >/dev/null 2>&1; then
		local main_base
		main_base="$(git merge-base origin/main HEAD)"
		echo "${main_base}..HEAD"
		return
	fi

	echo "HEAD~1..HEAD"
}

RANGE="$(resolve_range "${1:-}" "${2:-}")"
echo "checking parser/dependency changes in range: ${RANGE}"

CHANGED_FILES="$(git diff --name-only --diff-filter=ACMR "$RANGE")"
if [[ -z "$CHANGED_FILES" ]]; then
	echo "no file changes found in range; skipping test-enforcement gate"
	exit 0
fi

PARSER_OR_DEPS_CHANGED="$(printf '%s\n' "$CHANGED_FILES" | grep -E "$PARSER_OR_DEPS_RE" || true)"
if [[ -z "$PARSER_OR_DEPS_CHANGED" ]]; then
	echo "no parser/dependency changes detected; gate passed"
	exit 0
fi

TEST_FILES_CHANGED="$(printf '%s\n' "$CHANGED_FILES" | grep -E "$TEST_RE" || true)"
if [[ -z "$TEST_FILES_CHANGED" ]]; then
	echo "test governance failed: parser/dependency changes require at least one updated test file" >&2
	echo "changed parser/dependency files:" >&2
	printf '%s\n' "$PARSER_OR_DEPS_CHANGED" >&2
	exit 1
fi

echo "test governance passed: parser/dependency changes include test updates"
