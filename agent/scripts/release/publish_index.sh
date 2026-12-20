#!/usr/bin/env bash
# Publish the static PEP 503 index to MinIO on the OVH VPS.
#
# The bucket IS the index: wheels land under packages/<file>.whl and each
# project page is uploaded as the EXACT object key simple/<project>/ (trailing
# slash) with content-type text/html -- pip GETs <index-url>/<project>/ and
# MinIO returns that object verbatim. mc(1) refuses trailing-slash keys, so
# the pages go up with `aws s3api put-object` (verified against the VPS MinIO
# RELEASE.2025-05-24). The bucket is private: nothing is made anonymously
# readable; consumers install from the packages/ wheels fetched with
# credentials (pip install --find-links, agent/docs/deployment/release_pipeline.md §5).
#
# No-clobber: before ANY wheel upload the script HEADs every wheel key and
# REFUSES to overwrite an existing object (a same-name wheel with different
# content -- e.g. a metadata-only rebuild that did not move PATCH -- must
# never silently replace the published payload). The guard is two-phase:
# every colliding key is listed and the publish aborts BEFORE the first
# upload, so a collision never orphans earlier-sorting wheels in the bucket.
# The check fails closed: an ambiguous existence answer aborts the publish.
# Pass --clobber to overwrite deliberately (a loud per-key warning is
# printed). The simple/ index pages are exempt: they are index metadata
# rewritten on every publish by design.
#
# Single-distribution publish: --only <dist> (e.g. --only
# cs2-semantic-registry) uploads just that distribution's wheel(s) and
# rewrites just that project's simple/<project>/ page, leaving every other
# project (and the root simple/ page) untouched. The no-clobber guard applies
# unchanged to the wheels selected for upload. The dist name is validated
# against the known set of first-party distributions and a typo fails loudly.
#
# MinIO credentials: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are REQUIRED
# in the environment for --vps publishes (and for --init) -- there are no
# defaults. They are passed explicitly to the remote script over the ssh
# invocation. In CI they come from the MINIO_ACCESS_KEY_ID /
# MINIO_SECRET_ACCESS_KEY repo secrets (see
# agent/docs/deployment/release_pipeline.md §6).
#
# Usage:
#   publish_index.sh --index <dir> --vps <host> [--bucket <name>] [--ssh-key <path>] [--init] [--clobber] [--only <dist>]
#   publish_index.sh --index <dir> --local <dest-dir> [--only <dist>]
set -euo pipefail

# The known set of first-party distributions (mirrors PACKAGES in
# scripts/release/release_lib.py; test_publish_index.py asserts no drift).
# --only is validated against this list.
KNOWN_DISTS="cs-platform-common cs2-metric-contracts cs2-semantic-registry cs2-metric-compiler cs2-analytics-agent"

INDEX_DIR=""
MODE=""
DEST=""
VPS_HOST=""
BUCKET="example-python-index"
# SSH key and user for --vps: from --ssh-key / the environment, no defaults
# (checked below, only in --vps mode).
SSH_KEY="${SSH_KEY:-}"
SSH_USER="${SSH_USER:-}"
INIT=0
CLOBBER=0
ONLY=""

while [ $# -gt 0 ]; do
    case "$1" in
        --index) INDEX_DIR="$2"; shift 2 ;;
        --vps) MODE="vps"; VPS_HOST="$2"; shift 2 ;;
        --local) MODE="local"; DEST="$2"; shift 2 ;;
        --bucket) BUCKET="$2"; shift 2 ;;
        --ssh-key) SSH_KEY="$2"; shift 2 ;;
        --init) INIT=1; shift ;;
        --clobber) CLOBBER=1; shift ;;
        --only) ONLY="$2"; shift 2 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

[ -n "$INDEX_DIR" ] || { echo "--index is required" >&2; exit 2; }
[ -d "$INDEX_DIR/simple" ] || { echo "$INDEX_DIR does not look like a PEP 503 index" >&2; exit 2; }
[ -n "$MODE" ] || { echo "one of --vps / --local is required" >&2; exit 2; }

# Validate --only against the known distribution set (fail loudly on a typo)
# and against the index actually on disk.
WHEEL_PREFIX=""
if [ -n "$ONLY" ]; then
    case " $KNOWN_DISTS " in
        *" $ONLY "*) : ;;
        *)
            echo "ERROR: unknown distribution for --only: '$ONLY'" >&2
            echo "known distributions: $KNOWN_DISTS" >&2
            exit 2
            ;;
    esac
    [ -f "$INDEX_DIR/simple/$ONLY/index.html" ] || {
        echo "ERROR: --only $ONLY: $INDEX_DIR/simple/$ONLY/index.html not found" >&2
        exit 2
    }
    # Wheel filenames carry the PEP 503 normalized name with underscores
    # (cs2-semantic-registry -> cs2_semantic_registry-*.whl).
    WHEEL_PREFIX="${ONLY//-/_}"
fi

if [ "$MODE" = "local" ]; then
    if [ -n "$ONLY" ]; then
        # Single-distribution rehearsal: copy ONLY that project's wheel(s) and
        # project page. The destination is NOT wiped -- other projects already
        # staged there stay untouched, mirroring the remote --only semantics.
        mkdir -p "$DEST/packages" "$DEST/simple/$ONLY"
        copied=0
        for wheel in "$INDEX_DIR"/packages/"${WHEEL_PREFIX}"-*.whl; do
            [ -f "$wheel" ] || continue
            cp "$wheel" "$DEST/packages/"
            copied=$((copied + 1))
        done
        [ "$copied" -gt 0 ] || {
            echo "ERROR: --only $ONLY: no ${WHEEL_PREFIX}-*.whl under $INDEX_DIR/packages" >&2
            exit 1
        }
        cp "$INDEX_DIR/simple/$ONLY/index.html" "$DEST/simple/$ONLY/index.html"
        echo "OK: --only $ONLY: $copied wheel(s) + simple/$ONLY/ copied to $DEST"
        exit 0
    fi
    rm -rf "$DEST"
    mkdir -p "$DEST"
    cp -r "$INDEX_DIR/." "$DEST/"
    echo "OK: index copied to $DEST (serve with: python -m http.server --directory $DEST)"
    exit 0
fi

# MinIO creds are required from the environment -- no defaults. They are
# needed inside the SSH'd script on the VPS and are passed explicitly as
# arguments to it below.
missing_creds=""
[ -n "${AWS_ACCESS_KEY_ID:-}" ] || missing_creds="AWS_ACCESS_KEY_ID"
[ -n "${AWS_SECRET_ACCESS_KEY:-}" ] || missing_creds="${missing_creds:+$missing_creds }AWS_SECRET_ACCESS_KEY"
if [ -n "$missing_creds" ]; then
    echo "ERROR: missing required environment variable(s): $missing_creds" >&2
    echo "publish_index.sh no longer defaults MinIO credentials; export them" >&2
    echo "(CI: MINIO_ACCESS_KEY_ID / MINIO_SECRET_ACCESS_KEY repo secrets)." >&2
    exit 2
fi

: "${SSH_KEY:?set SSH_KEY or pass --ssh-key}"
: "${SSH_USER:?set SSH_USER}"

SSH=(ssh -i "$SSH_KEY" -o BatchMode=yes "${SSH_USER}@${VPS_HOST}")

# Stage the tree on the VPS.
tar czf - -C "$INDEX_DIR" . | "${SSH[@]}" '
    set -e
    rm -rf /tmp/example-python-index
    mkdir -p /tmp/example-python-index
    tar xzf - -C /tmp/example-python-index
'

# Upload: wheels via aws s3 cp behind a no-clobber guard, project pages as
# exact trailing-slash keys. MinIO creds and the --only selection are passed
# explicitly as arguments (the remote script has no credential defaults).
# PUBLISH_ENDPOINT_URL overrides the S3 endpoint the VPS-side script uploads
# to (default http://127.0.0.1:9000, the retired VPS MinIO). The current
# standing target is OVH Object Storage:
#   PUBLISH_ENDPOINT_URL=https://s3.waw.io.cloud.ovh.net \
#   AWS_ACCESS_KEY_ID=<ovh> AWS_SECRET_ACCESS_KEY=<ovh> \
#     publish_index.sh --index <dir> --vps <vps-host>
# (The bucket is private since 2026-12-13: the remote script sets no ACLs, so
#  every uploaded object keeps the private default.)
"${SSH[@]}" bash -s -- "$BUCKET" "$INIT" "$CLOBBER" "$ONLY" "$WHEEL_PREFIX" \
    "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" \
    "${PUBLISH_ENDPOINT_URL:-http://127.0.0.1:9000}" <<'EOS'
set -euo pipefail
BUCKET="$1"
INIT="$2"
CLOBBER="$3"
ONLY="$4"
WHEEL_PREFIX="$5"
export AWS_ACCESS_KEY_ID="$6"
export AWS_SECRET_ACCESS_KEY="$7"
ENDPOINT="$8"
cd /tmp/example-python-index

# The bucket is private: no ACL or anonymous policy is set on the bucket or on
# any uploaded object, so every object keeps the store's private default.
IS_MINIO=1
case "$ENDPOINT" in
    *cloud.ovh.net*) IS_MINIO=0 ;;
esac

if [ "$INIT" = "1" ]; then
    if [ "$IS_MINIO" = "1" ]; then
        mc mb --ignore-existing "dst/${BUCKET}"
    else
        aws --endpoint-url "$ENDPOINT" s3 mb "s3://${BUCKET}" || true
    fi
fi

# Wheel selection: with --only, only the wheels of that one distribution
# (matched by the normalized filename prefix) are guarded and uploaded;
# without it, every wheel in packages/.
wheels=()
for wheel in packages/*.whl; do
    [ -f "$wheel" ] || continue
    if [ -n "$WHEEL_PREFIX" ]; then
        case "$(basename "$wheel")" in
            "${WHEEL_PREFIX}"-*) : ;;
            *) continue ;;
        esac
    fi
    wheels+=("$wheel")
done
if [ -n "$ONLY" ] && [ "${#wheels[@]}" -eq 0 ]; then
    echo "ERROR: --only $ONLY: no ${WHEEL_PREFIX}-*.whl found in staged index" >&2
    exit 1
fi

# No-clobber guard, phase 1: HEAD every wheel key BEFORE any upload. A wheel
# key that already exists in the bucket is never overwritten unless --clobber
# was passed; every collision is listed and the publish aborts atomically
# (nothing uploaded), so a collision on a later-sorting wheel cannot orphan
# earlier wheels in the bucket. Fail CLOSED on an ambiguous existence answer
# (anything that is neither a clean head-object nor a clean 404) -- a silent
# overwrite of a same-version wheel with different METADATA is worse than an
# aborted publish. With --only, only the selected distribution's wheel keys
# are HEAD-checked.
collisions=0
for wheel in "${wheels[@]}"; do
    key="packages/$(basename "$wheel")"
    if head_out="$(aws --endpoint-url "$ENDPOINT" s3api head-object \
        --bucket "$BUCKET" --key "$key" 2>&1)"; then
        if [ "$CLOBBER" = "1" ]; then
            echo "WARNING: --clobber: overwriting existing s3://${BUCKET}/${key}" >&2
        else
            echo "ERROR: s3://${BUCKET}/${key} already exists; refusing to" >&2
            echo "overwrite (no-clobber)." >&2
            collisions=$((collisions + 1))
        fi
    else
        case "$head_out" in
            # A clean 404 confirms absence; anything else is ambiguous.
            *404*|*"Not Found"*|*NoSuchKey*) : ;;
            *)
                echo "ERROR: cannot determine whether" >&2
                echo "s3://${BUCKET}/${key} exists (failing closed):" >&2
                echo "${head_out}" >&2
                exit 1
                ;;
        esac
    fi
done
if [ "$collisions" -gt 0 ]; then
    echo "ERROR: $collisions wheel key(s) already exist (listed above);" >&2
    echo "aborting BEFORE any upload. A same-name wheel means you are" >&2
    echo "re-releasing an unchanged version -- bump VERSION_BASE for a" >&2
    echo "metadata-only change, or re-run with --clobber to force." >&2
    exit 1
fi

# Phase 2: all keys are clear (or --clobber was passed) -- upload.
for wheel in "${wheels[@]}"; do
    key="packages/$(basename "$wheel")"
    aws --endpoint-url "$ENDPOINT" s3 cp "$wheel" "s3://${BUCKET}/${key}"
done

if [ -n "$ONLY" ]; then
    # Single-distribution publish: rewrite ONLY this project's page; the root
    # page and every other project's page stay untouched.
    aws --endpoint-url "$ENDPOINT" s3api put-object \
        --bucket "$BUCKET" --key "simple/${ONLY}/" \
        --body "simple/${ONLY}/index.html" --content-type text/html > /dev/null
    echo "published simple/${ONLY}/ (--only: other projects untouched)"
else
    aws --endpoint-url "$ENDPOINT" s3api put-object \
        --bucket "$BUCKET" --key "simple/" \
        --body simple/index.html --content-type text/html > /dev/null
    for page in simple/*/index.html; do
        project="$(basename "$(dirname "$page")")"
        aws --endpoint-url "$ENDPOINT" s3api put-object \
            --bucket "$BUCKET" --key "simple/${project}/" \
            --body "$page" --content-type text/html > /dev/null
        echo "published simple/${project}/"
    done
fi
if [ "$IS_MINIO" = "1" ]; then
    echo "OK: index live at s3://${BUCKET} (private: install with credentials, agent/docs/deployment/release_pipeline.md §5)"
else
    echo "OK: index live at s3://${BUCKET} (private: install with credentials, agent/docs/deployment/release_pipeline.md §5)"
fi
EOS
