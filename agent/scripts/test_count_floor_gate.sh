#!/usr/bin/env bash
# Test-count floor gate with a per-PR waiver escape hatch.
#
# Usage: test_count_floor_gate.sh HEAD_DIR BASE_DIR
#   HEAD_DIR  agent/ directory of the PR head checkout
#   BASE_DIR  agent/ directory of the merge-target (base sha) checkout
#
# The floor itself is unchanged: the merge target is re-derived at run time
# from a FRESH checkout of the PR's base sha, never a hardcoded literal and
# never the PR branch's own history (a hardcoded floor drifts stale the
# moment main gains tests and can silently green-light a real test-suite
# shrink). The comparison is per-PR HEAD-vs-base, NOT
# cumulative: main gaining tests between phases never loosens later gates.
#
# Escape hatch: a PR that must deliberately delete tests commits a waiver
# file at agent/test-count-waiver.txt with exactly two fields:
#
#   delta: <integer 1..40>
#   reason: <free text, min 10 chars, naming the task and why the tests go>
#
# Comments: a '#' is a comment character ONLY when it is the first
# non-whitespace character of a line (a full-line comment). Inline
# trailing comments are NOT supported -- a line like 'delta: 5 # note'
# fails closed as unparsable. Every other '#' is literal text, so a
# reason such as 'drop obsolete tests per PR #123' survives intact.
#
# Semantics:
#   * drop = base_count - head_count; a drop larger than the declared delta
#     still fails.
#   * The waiver only applies to the PR that authored it. If the merge
#     target already contains the SAME waiver file (byte-identical), the
#     waiver is stale -- left over from an earlier merged PR -- and the
#     gate FAILS, forcing its deliberate removal. A subsequent PR that
#     needs its own waiver must rewrite the file (the change is then
#     visible in that PR's diff).
#   * MAX_WAIVER_DELTA caps any single waiver at the largest planned
#     single-phase drop (-40, in the package-split epic); raising it is a deliberate,
#     reviewable edit in the PR that needs more.
#   * A malformed waiver fails closed: unknown/duplicate keys, a non-integer
#     or out-of-range delta, or a missing/short reason are all hard errors.
#
# Counting: collected test IDs are counted directly -- `--collect-only -q`
# prints one "path::test_name" line per collected item, so `grep -c '::'`
# is correct regardless of line position (unlike parsing the summary line,
# which breaks if pytest appends a warnings summary block).
# `set -euo pipefail` is load-bearing: a zero-match side (or a pytest
# collection error) aborts the gate as a HARD ERROR, never a silent zero.
#
# Exit-code contract: every DESIGNED outcome is exit 0 (gate passes) or
# exit 1 (every designed failure -- floor violation, malformed/stale waiver,
# pytest collection error, zero-match side). pytest's own exit codes (e.g. 2
# for a collection error) are NOT propagated; count_tests maps them to an
# explicit return 1 before any floor comparison. (An undesigned `set -e`
# abort from an unrelated command failure can still propagate that command's
# status, e.g. 127 for a missing system binary.)
set -euo pipefail

HEAD_DIR="${1:?usage: test_count_floor_gate.sh HEAD_DIR BASE_DIR}"
BASE_DIR="${2:?usage: test_count_floor_gate.sh HEAD_DIR BASE_DIR}"
# Overridable only so the gate can be exercised locally; CI uses `python`.
PYTHON_BIN="${PYTHON_BIN:-python}"

WAIVER_NAME="test-count-waiver.txt"
MAX_WAIVER_DELTA=40

# Prints the collected-test count on stdout. On a collection error or a
# zero-match side, prints a diagnostic ::error:: on STDERR (stdout here is
# captured by the caller's command substitution) and returns 1, so the
# caller's `set -e` still aborts the gate non-zero BEFORE any floor
# comparison -- identical fail-closed semantics, but no longer silent.
count_tests() {
  local label="$1" dir="$2" output rc count
  output="$(cd "$dir" && PYTHONPATH=src "$PYTHON_BIN" -m pytest tests --collect-only -q)" && rc=0 || rc=$?
  # pytest exit 5 means "no tests collected"; any other non-zero is a real
  # collection error.
  if [ "$rc" -ne 0 ] && [ "$rc" -ne 5 ]; then
    echo "::error::pytest collection errored on the ${label} side (${dir}), pytest exit ${rc} -- aborting before any floor comparison. Collector output:" >&2
    printf '%s\n' "$output" >&2
    return 1
  fi
  count="$(printf '%s\n' "$output" | grep -c '::' || true)"
  if [ "$count" -eq 0 ]; then
    echo "::error::zero tests collected on the ${label} side (${dir}) -- aborting before any floor comparison; a silent zero would mask a broken test tree. Collector output:" >&2
    printf '%s\n' "$output" >&2
    return 1
  fi
  printf '%s\n' "$count"
}

fail() {
  echo "::error::$1"
  exit 1
}

head_count="$(count_tests HEAD "$HEAD_DIR")"
base_count="$(count_tests BASE "$BASE_DIR")"

echo "HEAD collected:              ${head_count}"
echo "Merge target collected:      ${base_count}"

drop=$((base_count - head_count))

head_waiver="${HEAD_DIR}/${WAIVER_NAME}"
base_waiver="${BASE_DIR}/${WAIVER_NAME}"

if [ ! -f "$head_waiver" ]; then
  if [ "$drop" -gt 0 ]; then
    fail "Test-count floor violated: this branch collects ${head_count} tests, below the merge-target baseline of ${base_count} (drop of ${drop}). This looks like a silent loss of test coverage -- restore the missing tests, or declare a bounded waiver in agent/${WAIVER_NAME} (delta + reason) if the deletion is deliberate."
  fi
  echo "Test-count floor OK: ${head_count} >= ${base_count}."
  exit 0
fi

# A waiver is present in the PR head. It must not outlive its authoring PR:
# if the merge target already carries the identical file, it is a leftover.
if [ -f "$base_waiver" ] && cmp -s "$head_waiver" "$base_waiver"; then
  fail "Stale test-count waiver: agent/${WAIVER_NAME} is byte-identical to the one already on the merge target, so it was left over from an earlier PR. A waiver only applies to the PR that authored it -- delete the file, or rewrite it if THIS PR also needs a bounded drop."
fi

# Strict waiver parsing (fail closed): after skipping full-line '#'
# comments and blank lines, every line must be exactly 'delta: <int>' or
# 'reason: <text>'. '#' is a comment character only as the first
# non-whitespace character of a line; elsewhere it is literal, so waiver
# reasons may reference e.g. 'PR #123' without being truncated.
delta=""
reason=""
while IFS= read -r raw_line || [ -n "$raw_line" ]; do
  [[ "$raw_line" =~ ^[[:space:]]*# ]] && continue
  line="$raw_line"
  # trim leading/trailing whitespace
  line="${line#"${line%%[![:space:]]*}"}"
  line="${line%"${line##*[![:space:]]}"}"
  [ -z "$line" ] && continue
  if [[ "$line" =~ ^delta:[[:space:]]+([0-9]+)$ ]]; then
    [ -n "$delta" ] && fail "Malformed waiver ${WAIVER_NAME}: duplicate 'delta' field."
    delta="${BASH_REMATCH[1]}"
  elif [[ "$line" =~ ^reason:[[:space:]]+(.+)$ ]]; then
    [ -n "$reason" ] && fail "Malformed waiver ${WAIVER_NAME}: duplicate 'reason' field."
    reason="${BASH_REMATCH[1]}"
  else
    fail "Malformed waiver ${WAIVER_NAME}: unparsable line '${line}'. Expected exactly 'delta: <integer>' and 'reason: <text>'."
  fi
done < "$head_waiver"

[ -z "$delta" ] && fail "Malformed waiver ${WAIVER_NAME}: missing 'delta' field."
[ -z "$reason" ] && fail "Malformed waiver ${WAIVER_NAME}: missing 'reason' field."
if [ "$delta" -lt 1 ] || [ "$delta" -gt "$MAX_WAIVER_DELTA" ]; then
  fail "Malformed waiver ${WAIVER_NAME}: delta ${delta} is outside the allowed range 1..${MAX_WAIVER_DELTA} (the cap is sized for the largest planned single-phase drop; raising it must be a deliberate, reviewed change)."
fi
if [ "${#reason}" -lt 10 ]; then
  fail "Malformed waiver ${WAIVER_NAME}: reason is too short ('${reason}') -- name the task and why the tests are being deleted."
fi

echo "Waiver declared: delta=${delta}, reason='${reason}'"

if [ "$drop" -gt "$delta" ]; then
  fail "Test-count floor violated despite waiver: drop of ${drop} exceeds the waived delta of ${delta} (head ${head_count}, merge target ${base_count}). Shrink the deletion or amend the waiver within the 1..${MAX_WAIVER_DELTA} bound."
fi
if [ "$drop" -gt 0 ]; then
  echo "Test-count floor OK under waiver: drop of ${drop} is within the waived delta of ${delta}."
else
  echo "Test-count floor OK: ${head_count} >= ${base_count} (waiver declared but no drop observed; the waiver file must still be removed before a later PR, or it will fail as stale)."
fi
