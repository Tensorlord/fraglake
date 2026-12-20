#!/bin/sh
# with_lake_secrets.sh — overlay the lake/S3 + Postgres bindings from the
# host secret store onto the environment, then exec the gold driver.
#
# Mirroring the silver secrets pattern (see docs/deployment.md):
# OVH credentials and the
# VPS Postgres password NEVER transit the DAG, Airflow env, Airflow Variables,
# or XCom. The Airflow DockerOperator bind-mounts the host secret store
# (/etc/cs-platform, root:root 0600 files) read-only at
# /run/secrets/cs-platform; this shim sources it INSIDE the gold container and
# makes the OVH_S3_* contract available to dbt and its Python models
# (dbt_project.yml's on-run-start secret DDL and delta_writer).
#
# PLATFORM_PG_* remains separate and is loaded from its own secret file below.
#
# Env-file convention (same as silver): values MUST be quoted if they can
# contain '&' or spaces — this script sources the files with `set -a` +
# `. <file>` (shell sourcing, NOT dotenv parsing).
#
# Usage: with_lake_secrets.sh <cmd> [args...]
set -u

SECRETS_DIR="${GOLD_SECRETS_DIR:-/run/secrets/cs-platform}"

if [ -f "$SECRETS_DIR/ovh-s3.env" ]; then
    set -a
    . "$SECRETS_DIR/ovh-s3.env"
    set +a
fi

# Platform database binding for the gold dbt python models (PLATFORM_PG_HOST, PLATFORM_PG_PORT
# etc.). Separate file so the Postgres password never shares a file with the
# OVH object-storage keys (different blast radius, same 0600 root:root store).
if [ -f "$SECRETS_DIR/gold-platform-pg.env" ]; then
    set -a
    . "$SECRETS_DIR/gold-platform-pg.env"
    set +a
fi

exec "$@"
