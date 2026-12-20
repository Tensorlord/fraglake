# Bronze Parser Release Artifacts

Tag pushes matching `v*` run `.github/workflows/bronze-parser-release.yml`.
The workflow runs the existing bronze quality gates first, then builds release
artifacts for `linux/amd64` and `windows/amd64`.
It also builds the parser container image, verifies the image's `--version`
output against `release_manifest.json`, and publishes tag-triggered releases to
GHCR as:

- `ghcr.io/<owner>/<repo>/bronze-parser:<version>`
- `ghcr.io/<owner>/<repo>/bronze-parser:<commit-sha>`

The workflow only grants `packages: write` and does not change GHCR package
visibility. Keep the parser container package private.

For a local dry run:

```bash
python scripts/build_release_artifacts.py \
  --version v1.2.0-test \
  --commit "$(git rev-parse HEAD)" \
  --build-date "2026-01-01T00:00:00Z" \
  --schema-version bronze_parser_v1.1 \
  --dist-dir dist/release-test
```

The script writes:

- `bronze_parser_<version>_linux_amd64`
- `bronze_parser_<version>_windows_amd64.exe`
- one `.sha256` file per binary
- `SHA256SUMS`
- `release_manifest.json`

`release_manifest.json` records the release identity, target OS/architecture,
file sizes, and SHA-256 checksums. The build uses ldflags for `main.version`,
`main.commit`, `main.buildDate`, and `main.schemaVersion`, and verifies the
native binary's `--version` output when the host can execute one of the built
targets.

For a local container build matching the release identity:

```bash
docker build \
  --build-arg VERSION=v1.2.0 \
  --build-arg COMMIT=local-test \
  --build-arg BUILD_DATE=2026-05-24T00:00:00Z \
  --build-arg SCHEMA_VERSION=bronze_parser_v1.1 \
  -t bronze-parser:v1.2.0-local .

docker run --rm bronze-parser:v1.2.0-local --version
```

## Release assets

Release binaries, their per-file `.sha256` files, `SHA256SUMS` and `release_manifest.json` are attached to the
GitHub release, and the parser image is pushed to GHCR. An earlier mirror of the same files to an S3-compatible
bucket ran on a self-hosted runner and is not part of this repository.
