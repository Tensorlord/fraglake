# cs-platform-common

Shared primitives for the CS platform components (import name `cs_platform_common`).

- `cs_platform_common.lake_access`: validated object-storage (OVH S3) settings read from the
  `OVH_S3_*` environment contract, with secrets redacted in every display path.
- `lake_access.connect` builds a DuckDB connection to the lake. Its HTTP settings
  (`apply_httpfs_settings`) bound one hung httpfs request at 30 s, retry it, and reuse object
  store connections where the DuckDB version can; a connection built another way that reads the
  lake calls `apply_httpfs_settings` itself.
- Delta log cleanup (`lake_access.delta_log_cleanup`): every writer passes
  `post_commithook_properties=writer_post_commit_properties()`, so no commit deletes expired log
  files. Maintenance deletes them with `cleanup_expired_logs`; for a whole lake prefix run
  `python -m cs_platform_common.lake_access.cleanup_delta_logs s3://<bucket>/<prefix>`.
- `cs_platform_common.restore_burst`: the definition of a round restore burst in CS2 kill rows,
  as DuckDB SQL; silver round instances and the split-demo merge gate share it.
- `cs_platform_common.redaction`: the `Secret` wrapper and `RedactedOptions` mapping that
  `lake_access` builds on.
- `cs_platform_common.artifact_store`: content-addressed, write-once store of ML artifacts
  (SeaweedFS bucket, `ML_ARTIFACTS_*` keys, boto3 extra) and the git registry of promoted models.

All five `OVH_S3_*` variables are required (`OVH_S3_ENDPOINT_URL`, `OVH_S3_ACCESS_KEY_ID`,
`OVH_S3_SECRET_ACCESS_KEY`, `OVH_S3_BUCKET`, `OVH_S3_REGION`). None has a default in code, the
region included: a missing or blank variable fails closed with an error that names it and never
prints a value.

Standard library only; `duckdb`, `boto3` and `deltalake` are optional extras.

## Install

From the repository root (one virtual environment per worktree):

```bash
python -m pip install -e common                # no extras
python -m pip install -e "common[duckdb,boto3,deltalake]"  # common's own CI
```

In CI use an absolute path: `python -m pip install -e "$GITHUB_WORKSPACE/common"`.
Never put `-e ../common` in a requirements file (pip resolves it against the current directory).

## Develop

```bash
python -m pip install -e "common[duckdb,boto3,deltalake]" "mypy>=1.11,<2.0" "pytest>=8.3,<9.0" "ruff>=0.6,<1.0"
cd common
python -m pytest -q
python -m ruff check .
python -m mypy
```

The package imports nothing from silver, gold, agent, ml or any other platform component; a test
enforces this.
