# Airflow Parser Deployment Runbook

> The Docker Compose stack with Celery workers that this runbook installs into has been removed, and the current
> layout ([deployment](../../docs/deployment.md)) does not install the parser yet. The artifact checks below still
> apply; adapt the container names and restart steps to your own Airflow installation.

This runbook covers how to install, verify, upgrade, and roll back the pinned
bronze parser artifact used by Docker Compose Airflow workers. It complements
`docs/release_artifacts.md` in this repo; see also [deployment](../../docs/deployment.md).

## Ownership boundary

The bronze parser owns parser-native Parquet outputs plus the parser evidence
around them (`_parser_manifest.json`, parser version, parser schema version,
file checksums, and row counts when present in the manifest).

Airflow still owns downstream enrichment. After parser-native Parquet is
validated, Airflow adds or derives fields such as:

- map names and orchestration match metadata
- demo identity, source dates, run IDs, and batch metadata
- Delta partitioning and upload columns
- storage paths and table maintenance metadata

`game_flow_events.parquet` remains optional/debug output. Do not treat it as a
production-required file unless the run explicitly enables
`PARSER_ENABLE_GAME_FLOW_EVENTS=true`.

## Artifact source policy

The pinned parser release is consumed from the VPS-reachable OVH prefix
(see [deployment](../../docs/deployment.md)):

```text
s3://example-lake-bucket/example-parser-artifacts/releases/{version}/
```

The release workflow
(`.github/workflows/bronze-parser-release.yml`, `publish-s3-artifacts`) still
publishes to the local-MinIO `example-parser-artifacts` bucket; the OVH copy is
the mirror's deliverable and is the only source the VPS can reach. The
legacy local-MinIO layout remains readable by passing
`--bucket example-parser-artifacts --release-root releases` to the installer.

Airflow deployment does not consume the GHCR parser image. The GHCR package
remains private.

Each release prefix must contain:

- `release_manifest.json`
- the `linux/amd64` parser binary named in `SHA256SUMS`
- `SHA256SUMS` and sidecar `.sha256` files produced by the release workflow

## Install or upgrade the pinned parser release

Provisioning is runtime, via `pipeline/scripts/install_parser_release.py`.
You name the release (`--version`) and the SHA-256 you expect of its Linux
binary (`--expected-sha256`, the digest you recorded when you chose the
release); neither has a default. The installer downloads `SHA256SUMS` and the
binary, requires both to match the expected digest **before** installing,
installs atomically (temp file + rename, mode 0755), and is idempotent when the
installed binary already has that digest. The binary itself is gitignored — never commit it.

On the VPS (credentials in `/etc/cs-platform/ovh-s3.env`):

```bash
sudo bash -c '
  set -a; source /etc/cs-platform/ovh-s3.env; set +a
  export AWS_ACCESS_KEY_ID="$OVH_S3_ACCESS_KEY_ID" \
         AWS_SECRET_ACCESS_KEY="$OVH_S3_SECRET_ACCESS_KEY"
  python3 install_parser_release.py \
    --version v1.2.0 \
    --expected-sha256 "<sha256 of bronze_parser_v1.2.0_linux_amd64>" \
    --dest /opt/cs-platform/parsers/parser.exe \
    --endpoint-url "$OVH_S3_ENDPOINT_URL" \
    --bucket "$OVH_S3_BUCKET" \
    --region "$OVH_S3_REGION"
'
```

The Airflow compose stack must mount the install directory read-only so the
DAG default resolves in-container:

```text
/opt/cs-platform/parsers:/opt/airflow/parsers:ro
```

On a workstation with local-MinIO access (legacy layout):

```bash
python pipeline/scripts/install_parser_release.py \
  --version v1.2.0 --expected-sha256 "<sha256 of bronze_parser_v1.2.0_linux_amd64>" \
  --dest pipeline/parsers/parser.exe \
  --endpoint-url http://127.0.0.1:9000 \
  --bucket example-parser-artifacts --release-root releases
```

Upgrade is the same command with a new immutable `--version` and its
`--expected-sha256`. Before
upgrading, confirm the target release prefix contains `SHA256SUMS` with a
`bronze_parser_<version>_linux_amd64` entry.

## Verify the installed parser artifact

The Airflow worker must expose the verified binary at `PARSER_BINARY_PATH`
(default `/opt/airflow/parsers/parser.exe`, mounted from
`/opt/cs-platform/parsers` on the VPS host):

```bash
export AIRFLOW_WORKER=esports-airflow-worker-1
export PARSER_BINARY_PATH=/opt/airflow/parsers/parser.exe

docker exec "$AIRFLOW_WORKER" test -x "$PARSER_BINARY_PATH"
docker exec "$AIRFLOW_WORKER" "$PARSER_BINARY_PATH" --version
```

Expected `--version` output for release v1.2.0 includes:

```text
version=v1.2.0
schema_version=bronze_parser_v1.1
```

Re-running the installer is itself the checksum verification: it recomputes
the installed binary's SHA-256 against the expected digest and
replaces the binary only on mismatch (a tampered or truncated install is
therefore self-healing on the next provision run). To verify without S3
credentials, compare against the expected digest directly:

```bash
sha256sum "$PARSER_BINARY_PATH"
```

## Verify parser-native Parquet manifest evidence after a run

Once a demo-processing task has produced a local parser output directory, set
`LOCAL_PARQUET_DIR` to the path reported by the task payload or logs. Then
verify the parser evidence on the worker:

```bash
export AIRFLOW_WORKER=esports-airflow-worker-1
export LOCAL_PARQUET_DIR='/opt/airflow/data/demos/<run-specific-parser-output-dir>'

docker exec "$AIRFLOW_WORKER" test -f "$LOCAL_PARQUET_DIR/_parser_manifest.json"
docker exec "$AIRFLOW_WORKER" grep -E '"(schema_version|parser_version|version|output_format|success)"' \
  "$LOCAL_PARQUET_DIR/_parser_manifest.json"
docker exec "$AIRFLOW_WORKER" sh -lc 'ls "$1"/*.parquet' -- "$LOCAL_PARQUET_DIR"
```

Operator expectations:

- `_parser_manifest.json` is the primary validation surface when present
- `output_format` must include parquet for production parser-native runs
- required parser-owned Parquet files must be both listed in the manifest and
  present on disk
- `game_flow_events.parquet` is optional/debug unless that run explicitly turned
  on `PARSER_ENABLE_GAME_FLOW_EVENTS=true`

Airflow validation in `CS_data_pipeline/dags/tasks/parser_payload_contract.py`
checks manifest/file consistency, checksums, and row counts when the manifest
provides them. Runs without `_parser_manifest.json` fall back to legacy
directory-list validation only for rollout compatibility; that fallback is not
the long-term production target.

## Roll back to the previous known-good parser

Rollback uses the same verified install path. Do not copy a local binary into
the worker by hand — re-run the installer with the previous immutable
`--version` and its `--expected-sha256`:

```bash
sudo bash -c '
  set -a; source /etc/cs-platform/ovh-s3.env; set +a
  export AWS_ACCESS_KEY_ID="$OVH_S3_ACCESS_KEY_ID" \
         AWS_SECRET_ACCESS_KEY="$OVH_S3_SECRET_ACCESS_KEY"
  python3 install_parser_release.py \
    --version "<previous version>" \
    --expected-sha256 "<sha256 of that release's Linux binary>" \
    --dest /opt/cs-platform/parsers/parser.exe \
    --endpoint-url "$OVH_S3_ENDPOINT_URL" \
    --bucket "$OVH_S3_BUCKET" \
    --region "$OVH_S3_REGION"
'
docker exec "$AIRFLOW_WORKER" "$PARSER_BINARY_PATH" --version
```

A rollback is only complete after the worker again reports the expected
`parser --version` output and the installed binary's SHA-256 matches the
digest expected for the rolled-back release.
