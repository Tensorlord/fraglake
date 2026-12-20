#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

HANDLERS_MIN=80
CLOCKS_MIN=90
ORCH_SAVE_MIN=70

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

fail() {
	echo "quality gate failed: $*" >&2
	exit 1
}

coverage_total() {
	local profile="$1"
	go tool cover -func="$profile" | awk '/^total:/ {gsub("%","",$3); print $3}'
}

assert_min() {
	local name="$1"
	local got="$2"
	local want="$3"
	if ! awk -v got="$got" -v want="$want" 'BEGIN { exit !(got + 0 >= want + 0) }'; then
		fail "$name coverage ${got}% is below ${want}%"
	fi
	echo "ok: $name coverage ${got}% (min ${want}%)"
}

echo "==> running required bronze suites"
go build -o "$TMP_DIR/bronze_parser" ./cmd/bronze_parser
go test ./...
go test ./cmd/bronze_parser -run 'Test(BronzeContract_|FixtureManifestCoverage|IntegrationHarnessFixtureCorpus|AssertScenarioExpectations|IntegrationParserForSideSwitchFixture|SideSwitchExpectation|Save|GetSliceLength|WriteParquetByType_)' -count=1
go test ./internal/bronze_handlers ./internal/roundclock ./internal/bombclock -count=1

echo "==> measuring bronze handler coverage"
go test ./internal/bronze_handlers -coverprofile="$TMP_DIR/handlers.out" -count=1 >/dev/null
handlers_cov="$(coverage_total "$TMP_DIR/handlers.out")"
assert_min "bronze handlers" "$handlers_cov" "$HANDLERS_MIN"

echo "==> measuring clock coverage"
go test ./internal/roundclock -coverprofile="$TMP_DIR/roundclock.out" -count=1 >/dev/null
go test ./internal/bombclock -coverprofile="$TMP_DIR/bombclock.out" -count=1 >/dev/null
round_cov="$(coverage_total "$TMP_DIR/roundclock.out")"
bomb_cov="$(coverage_total "$TMP_DIR/bombclock.out")"
clocks_cov="$(awk -v a="$round_cov" -v b="$bomb_cov" 'BEGIN { printf "%.1f", (a + b) / 2 }')"
assert_min "clocks (round+bomb average)" "$clocks_cov" "$CLOCKS_MIN"

echo "==> measuring parser orchestration/save-path coverage"
go test ./cmd/bronze_parser -coverprofile="$TMP_DIR/bronze_parser.out" -count=1 >/dev/null
orch_cov="$(go tool cover -func="$TMP_DIR/bronze_parser.out" | awk '
	/(SaveEvents|saveData|saveJSON|saveParquet|writeParquetByType|writeXitongParquetData|getSliceLength)/ {
		gsub("%","",$NF);
		sum += $NF;
		n += 1;
	}
	END {
		if (n == 0) {
			print "0.0";
		} else {
			printf "%.1f", sum / n;
		}
	}
')"
assert_min "parser orchestration/save paths" "$orch_cov" "$ORCH_SAVE_MIN"

echo "all bronze quality gates passed"
