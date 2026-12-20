# Bronze Integration Fixture Demos

This folder is the default local fixture root for
`cmd/bronze_parser/integration_harness_test.go`.
It is a hydration cache only; real `.dem` files are stored outside git in
`s3://example-smoke-corpus/v1/`.

Manifest (contract + inventory):
`cmd/bronze_parser/testdata/bronze/fixture_manifest.json`

Contract documentation:
`docs/real_demo_smoke_corpus_contract.md`

Expected hydrated files from the manifest inventory:

- `mr12_baseline.dem`
- `overtime_sideswitch.dem`
- `truncated_eof.dem`

`overtime_sideswitch.dem` also carries the heavy-grenade and bomb-abort/retry
scenario tags. The manifest records the uploaded object's SHA-256 checksum,
size, source, and parser-evidence metadata for every fixture.

## Storage model

The source-of-truth demos live outside git in the shared artifact store.
This directory is only the local hydration target used by local runs and CI.

## Running the end-to-end harness

Hydrate and verify the fixture files from the manifest's `storage_object` keys
before running the harness:

```bash
python scripts/hydrate_bronze_fixtures.py
```

The helper writes every manifest entry into this directory by default and fails
if the hydrated file's `sha256` or `size_bytes` does not match the manifest. Use
`python scripts/hydrate_bronze_fixtures.py --verify-only` to validate an existing
cache without downloading.

Local and CI hydration use secret-backed S3-compatible configuration:

- `S3_ENDPOINT`
- `S3_REGION`
- `S3_ACCESS_KEY`
- `S3_SECRET_KEY`
- `S3_USE_SSL`

```bash
export CS2_RUN_INTEGRATION=1
# Optional: override fixture root directory
export CS2_DEMO_FIXTURE_DIR=/absolute/path/to/demos

python scripts/hydrate_bronze_fixtures.py
go test ./cmd/bronze_parser -run TestIntegrationHarnessFixtureCorpus
```
