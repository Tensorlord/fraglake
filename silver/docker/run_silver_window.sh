#!/usr/bin/env bash
# run_silver_window.sh — cs-silver container entrypoint
#
# Runs the DuckDB silver build for a date window in one process, with bounded
# resources and 8x idempotent retry of the whole run (a process killed by the
# memory limit is retried once). The process builds
# economy_events first (SteamID authority: bronze) and then every other entity
# (authority: the economy_events rows this run holds for the silver table), so
# identity setup, match_metadata and the registries run once.
#
# Required environment variables:
#   MATCH_DATE_FROM          Start date (inclusive), e.g. 2026-06-22
#   MATCH_DATE_TO            End date (inclusive), e.g. 2026-06-22
#                            (both optional limits when SILVER_SELECT_MODE is set)
#   DUCKDB_THREADS           Number of DuckDB threads, e.g. 2
#   DUCKDB_MEMORY_LIMIT      DuckDB soft memory cap, e.g. 8GB
#   DUCKDB_TEMP_DIRECTORY    Spill-to-disk directory, e.g. /opt/duckdb-tmp; a build attempt
#                            uses a directory of its own under it and removes it
#   OVH_S3_ENDPOINT_URL / OVH_S3_ACCESS_KEY_ID / OVH_S3_SECRET_ACCESS_KEY /
#   OVH_S3_BUCKET / OVH_S3_REGION
#                            The object-storage contract
#                            (docs/development.md#configuration-and-secrets). All five are
#                            required and none has a default; silver reads
#                            them through cs_platform_common.lake_access.
#                            Normally they arrive from the host secret store
#                            (below), not from the DAG.
#
# Date selection: with SILVER_SELECT_MODE=incremental|backfill the
# container only reads bronze and silver metadata, prints the dates to build as
# one SILVER_SELECTION_JSON=... line and exits; nothing is written to the lake.
# With identity_resolution.defer_unresolved_matches on it also judges the
# deferred matches again, so it needs IDENTITY_RESOLUTION_POSTGRES_DSN.
#
# Optional:
#   SILVER_WINDOW_COPY_DIRECTORY  Local directory that gets the written window too,
#                            one Delta table per output table; gold reads it instead
#                            of the lake when it runs next in the same lake run.
#
# Optional (identity resolution — provide for enriched output):
#   CS_IDENTITY_PACKAGE_PATH  Path to CS_data_pipeline repo root
#   IDENTITY_RESOLUTION_POSTGRES_DSN  Postgres DSN for identity tables
#
# Host secret store: when the DAG bind-mounts the host's
# /etc/cs-platform at /run/secrets/cs-platform, every *.env file in it is
# sourced BEFORE anything below runs. Currently consumed:
#   ovh-s3.env               the five OVH_S3_* variables above
#   identity-resolution.env  IDENTITY_RESOLUTION_POSTGRES_DSN -> overrides
#                            the DAG-provided fallback DSN
# This keeps cloud credentials and the VPS DSN out of the DAG file, the
# Airflow environment, and XCom.

set -euo pipefail

# ---------------------------------------------------------------------------
# Source the host secret store, if mounted (VPS). Where it is absent the five
# OVH_S3_* variables must come from the container environment.
# ---------------------------------------------------------------------------
SECRETS_DIR="${CS_SECRETS_DIR:-/run/secrets/cs-platform}"
if [ -d "${SECRETS_DIR}" ]; then
    set -a
    for _env_file in "${SECRETS_DIR}"/*.env; do
        [ -f "${_env_file}" ] && . "${_env_file}"
    done
    set +a
fi

# Allow a scratch output prefix for seam testing. Default keeps the
# production path so existing behaviour is unchanged when the env var is unset.
DEFAULT_SILVER_OUTPUT_PREFIX="s3a://${OVH_S3_BUCKET:?OVH_S3_BUCKET is required}/silver"
export SILVER_OUTPUT_PREFIX="${SILVER_OUTPUT_PREFIX:-${DEFAULT_SILVER_OUTPUT_PREFIX}}"

# ---------------------------------------------------------------------------
# Validate required env vars (names only; a value is never printed)
# ---------------------------------------------------------------------------
if [ -z "${SILVER_SELECT_MODE:-}" ]; then
    : "${MATCH_DATE_FROM:?MATCH_DATE_FROM is required}"
    : "${MATCH_DATE_TO:?MATCH_DATE_TO is required}"
else
    MATCH_DATE_FROM="${MATCH_DATE_FROM:-}"
    MATCH_DATE_TO="${MATCH_DATE_TO:-}"
fi
: "${DUCKDB_THREADS:?DUCKDB_THREADS is required}"
: "${DUCKDB_MEMORY_LIMIT:?DUCKDB_MEMORY_LIMIT is required}"
: "${DUCKDB_TEMP_DIRECTORY:?DUCKDB_TEMP_DIRECTORY is required}"
: "${OVH_S3_ENDPOINT_URL:?OVH_S3_ENDPOINT_URL is required}"
: "${OVH_S3_ACCESS_KEY_ID:?OVH_S3_ACCESS_KEY_ID is required}"
: "${OVH_S3_SECRET_ACCESS_KEY:?OVH_S3_SECRET_ACCESS_KEY is required}"
: "${OVH_S3_BUCKET:?OVH_S3_BUCKET is required}"
: "${OVH_S3_REGION:?OVH_S3_REGION is required}"

echo "=== cs-silver window ${MATCH_DATE_FROM}..${MATCH_DATE_TO} START $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
echo "    DUCKDB_THREADS=${DUCKDB_THREADS} DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT}"
echo "    OVH_S3_ENDPOINT_URL=${OVH_S3_ENDPOINT_URL}"
echo "    OVH_S3_BUCKET=${OVH_S3_BUCKET} OVH_S3_REGION=${OVH_S3_REGION}"
echo "    SILVER_OUTPUT_PREFIX=${SILVER_OUTPUT_PREFIX}"

# ---------------------------------------------------------------------------
# Neutralize the config DSN precedence trap + repoint the lake bucket
#
# pipeline/identity_resolution.py:131-138 reads config postgres_dsn FIRST;
# the working config_local.yaml hardcodes localhost:5433 which is wrong
# inside a container. We write a container-local patched config where both
# DSN fields are blanked so IDENTITY_RESOLUTION_POSTGRES_DSN env wins.
#
# The same patch pass rewrites the lake bucket in every s3a:// / s3:// path
# (bronze base_path, silver_base_path, logs locations) from the checked-in
# example-legacy-lake-bucket to OVH_S3_BUCKET. The trailing slash in the pattern
# keeps example-lake-bucket from matching the example-legacy-lake-bucket rule. This is a
# no-op when OVH_S3_BUCKET=example-legacy-lake-bucket.
#
# It also sets delta.silver_base_path to SILVER_OUTPUT_PREFIX: the entities that
# read the economy_events silver table as steam id authority find it under that
# root, and writes that ignore --output fall back to it, so a scratch run must
# not keep the live root there.
# ---------------------------------------------------------------------------
ORIGINAL_CONFIG="${SILVER_CONFIG_FILE:-/opt/silver/pipeline/config_local.yaml}"
PATCHED_CONFIG="/tmp/config_local_container.yaml"

if [ -f "${ORIGINAL_CONFIG}" ]; then
    # Blank identity_resolution.postgres_dsn and map_name_repair.postgres_dsn
    sed \
        -e 's|^\(\s*postgres_dsn:\s*\)".*"|\1""|g' \
        -e "s|^\(\s*postgres_dsn:\s*\)'.*'|\1''|g" \
        -e 's|^\(\s*postgres_dsn:\s\+\)\S.*|\1""|' \
        -e "s|://example-legacy-lake-bucket/|://${OVH_S3_BUCKET}/|g" \
        -e "s|^\(\s*silver_base_path:\s*\).*|\1\"${SILVER_OUTPUT_PREFIX}\"|" \
        "${ORIGINAL_CONFIG}" > "${PATCHED_CONFIG}"
    if ! grep -qF "silver_base_path: \"${SILVER_OUTPUT_PREFIX}\"" "${PATCHED_CONFIG}"; then
        echo "ERROR: could not set silver_base_path to SILVER_OUTPUT_PREFIX from ${ORIGINAL_CONFIG}" >&2
        exit 1
    fi
    CONFIG_FLAG="--config ${PATCHED_CONFIG}"
    echo "    Config: patched DSN fields blanked, bucket -> ${OVH_S3_BUCKET} -> ${PATCHED_CONFIG}"
else
    CONFIG_FLAG=""
    echo "    WARNING: ${ORIGINAL_CONFIG} not found; proceeding without --config override"
fi

# ---------------------------------------------------------------------------
# Common knobs passed to every python invocation.
# --output is passed explicitly so SILVER_OUTPUT_PREFIX (which may be a scratch
# prefix) decides where silver is written. Without it local_runner
# writes to s3://${OVH_S3_BUCKET}/silver; the output root does not come from the
# config's silver_base_path, which the patch above sets to
# the same prefix for the reads that use it.
# ---------------------------------------------------------------------------
KNOBS="--duckdb-threads ${DUCKDB_THREADS} \
    --duckdb-memory-limit ${DUCKDB_MEMORY_LIMIT} \
    --output ${SILVER_OUTPUT_PREFIX}"
if [ -n "${SILVER_WINDOW_COPY_DIRECTORY:-}" ]; then
    KNOBS="${KNOBS} --window-copy-directory ${SILVER_WINDOW_COPY_DIRECTORY}"
fi

# ---------------------------------------------------------------------------
# Date selection: no write to the lake, no phases run.
# ---------------------------------------------------------------------------
if [ -n "${SILVER_SELECT_MODE:-}" ]; then
    SELECT_LIMITS=""
    [ -n "${MATCH_DATE_FROM}" ] && SELECT_LIMITS="${SELECT_LIMITS} --match-date-from ${MATCH_DATE_FROM}"
    [ -n "${MATCH_DATE_TO}" ] && SELECT_LIMITS="${SELECT_LIMITS} --match-date-to ${MATCH_DATE_TO}"
    # shellcheck disable=SC2086
    exec python -m pipeline.window_selection \
        --mode "${SILVER_SELECT_MODE}" \
        --duckdb-threads "${DUCKDB_THREADS}" \
        --duckdb-memory-limit "${DUCKDB_MEMORY_LIMIT}" \
        --duckdb-temp-directory "${DUCKDB_TEMP_DIRECTORY}" \
        --output "${SILVER_OUTPUT_PREFIX}" \
        ${SELECT_LIMITS} \
        ${CONFIG_FLAG}
fi

# economy_events is the SteamID authority source: it is built from the bronze
# authority, every other entity reads the economy_events rows this run holds.
# match_metadata is prepended and dq_rejected_maps is moved last by the runner.
ENTITIES="economy_events kill_events damage_events flash_events grenade_events weapon_fire_events \
    player_states player_event_states event_state_availability team_states \
    team_event_states event_index bomb_events round_events freeze_events dq_rejected_maps"

# ---------------------------------------------------------------------------
# run_window
#   One local_runner process for the whole window. Retries up to 8 times (the
#   run is idempotent); returns 0 on first success, 1 after the last attempt.
#   A process killed by the memory limit (exit 137) is retried once: the second
#   such kill is the last attempt. Each attempt has its own directory under
#   DUCKDB_TEMP_DIRECTORY for its spill files and held rows, removed when the
#   attempt ends, as a killed process cannot remove them itself.
# ---------------------------------------------------------------------------
ATTEMPT_DIRECTORY=""
remove_attempt_directory() {
    if [ -n "${ATTEMPT_DIRECTORY}" ]; then
        rm -rf -- "${ATTEMPT_DIRECTORY}"
        ATTEMPT_DIRECTORY=""
    fi
}
trap remove_attempt_directory EXIT

run_window() {
    local attempt rc memory_kills=0

    mkdir -p -- "${DUCKDB_TEMP_DIRECTORY}" || return 1
    for attempt in 1 2 3 4 5 6 7 8; do
        echo "  [run ${MATCH_DATE_FROM}..${MATCH_DATE_TO}] attempt ${attempt}/8"
        ATTEMPT_DIRECTORY="$(mktemp -d "${DUCKDB_TEMP_DIRECTORY%/}/attempt-XXXXXX")" || return 1
        # shellcheck disable=SC2086
        python -m pipeline.local_runner \
            --engine duckdb \
            --entities ${ENTITIES} \
            --steam-id-authority-source economy_events \
            --steam-id-authority-layer silver \
            --steam-id-authority-layer-for economy_events=bronze \
            --match-date-from "${MATCH_DATE_FROM}" \
            --match-date-to   "${MATCH_DATE_TO}" \
            --duckdb-temp-directory "${ATTEMPT_DIRECTORY}" \
            ${KNOBS} \
            ${CONFIG_FLAG}
        rc=$?
        remove_attempt_directory
        echo "    attempt ${attempt} -> exit ${rc}"
        if [ "${rc}" -eq 0 ]; then
            echo "  [run] SUCCEEDED on attempt ${attempt}"
            return 0
        fi
        if [ "${rc}" -eq 137 ]; then
            memory_kills=$((memory_kills + 1))
            if [ "${memory_kills}" -gt 1 ]; then
                echo "    attempt ${attempt} FAILED: killed again (exit 137); giving up"
                return 1
            fi
        fi
        if [ "${attempt}" -lt 8 ]; then
            echo "    attempt ${attempt} FAILED; retrying (idempotent) after 8s"
            sleep 8
        else
            echo "    attempt ${attempt} FAILED; giving up"
        fi
    done
    return 1
}

echo "--- Silver run (economy_events / authority=bronze, then 15 entities incl. dq_rejected_maps, run last / authority=silver) ---"
if ! run_window; then
    echo "SILVER_RUN_FAILED for window ${MATCH_DATE_FROM}..${MATCH_DATE_TO}"
    exit 1
fi

echo "=== cs-silver COMPLETE ${MATCH_DATE_FROM}..${MATCH_DATE_TO} $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
