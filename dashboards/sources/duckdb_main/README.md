# duckdb_main — Evidence DuckDB-native datasource

Evidence serving is DuckDB-native. This source replaced `sources/trino_main`
(retired in the same change); there is no Trino dependency anywhere in the
dashboards build or runtime anymore.

## Architecture

- `connection.yaml` — `@evidence-dev/duckdb` source pointing at the persistent
  database file `duckdb_main.db`.
- `duckdb_main.db` (**generated, gitignored**) — persistent DuckDB catalog
  holding the 22 `evidence_views` SSOT views plus their 11 `gold.*`
  `delta_scan` backing views over the OVH gold Delta tables.
  Built by `../../scripts/build-duckdb-main.mjs` from
  `../../sql/evidence_views_duckdb/` (the SSOT, replayed in
  `bootstrap_manifest.json` topological order). Views are lazy: data is read
  from the lake via `delta_scan` at query time, so freshness matches the Trino
  path — no snapshotting.
- `initialize.sql` (**generated, gitignored**) — the `@evidence-dev/duckdb`
  connector runs this file on every query connection. DuckDB secrets are
  connection-scoped (never persisted into the catalog), so each connection
  must re-`LOAD` httpfs+delta and re-`CREATE SECRET` for the OVH lake. That is all
  it does — the 33 `CREATE VIEW` statements run ONCE in the bootstrap script,
  not per query file (this is the fix for the per-file `:memory:` re-init
  churn). The connector opens the file `READ_ONLY`; in-memory
  `CREATE OR REPLACE SECRET` is verified to work in that mode.

`npm run sources` / `npm run build` / `npm run dev` all run the bootstrap
first, so a fresh checkout only needs `npm install` + the `OVH_S3_*` variables.

## Environment variables

Consumed by `scripts/build-duckdb-main.mjs` (baked into the generated
`initialize.sql` + used for the bootstrap itself). The first five are the
OVH object-storage contract (`docs/development.md#configuration-and-secrets`):
all required, no defaults; a missing or blank one fails the build naming it.

| Variable | Notes |
| --- | --- |
| `OVH_S3_ENDPOINT_URL` | `https://HOST[:PORT]` or bare `HOST[:PORT]` (for example `https://s3.waw.io.cloud.ovh.net`); the script derives the bare host the DuckDB secret takes. `http://` is rejected |
| `OVH_S3_ACCESS_KEY_ID` | the OVH S3 access key |
| `OVH_S3_SECRET_ACCESS_KEY` | the OVH S3 secret key |
| `OVH_S3_REGION` | the OVH region id, for example `waw` |
| `OVH_S3_BUCKET` | the lake bucket; the replay binds it to the `${OVH_S3_BUCKET}` token of the SSOT `.sql` files |
| `EVIDENCE_S3_PLAIN_HTTP` | Evidence-only, optional: `true` writes `USE_SSL false` (VPS TLS proxy below). Unset or `false` means https |
| `EVIDENCE_DUCKDB_MEMORY_LIMIT` | Evidence-only, optional: when set, emitted as `SET memory_limit=...` into `initialize.sql` so every Evidence query connection is bounded |

On the VPS (retired) the five contract variables came from `/etc/cs-platform/ovh-s3.env`
(see the TLS proxy note below). `URL_STYLE` stays `'path'` - OVH's
S3-compatible endpoint requires it. **VPS caveat (verified 2026-07-29):** the
linux `@duckdb/node-api` delta extension cannot complete TLS with OVH's S3
frontend (transport error after retries; `httpfs` in the same binary works,
and python-duckdb's delta extension works against OVH). The VPS deployment
therefore terminated TLS at a local nginx proxy (`ovh-tls-proxy`; its compose
reference went with the retired VPS deployment files): the container
sets `EVIDENCE_S3_PLAIN_HTTP=true` with the real OVH host pinned via
`extra_hosts` to the proxy, so SigV4 signs the correct host while plain HTTP
stays inside the docker network. The host of `OVH_S3_ENDPOINT_URL` and the
`extra_hosts` entry must be the same name. python-duckdb and local dev are
unaffected.

The Python replay script `scripts/bootstrap_evidence_views_duckdb.py` takes its
connection from `cs_platform_common.lake_access` (same five variables; install
`python -m pip install -e "common[duckdb]"`).

## DATE/TIMESTAMP serving contract (re-derived; former MIGRATION_NOTES.md)

- The SSOT views (`sql/evidence_views_duckdb/*.sql`) expose **native**
  `DATE` / `TIMESTAMP` columns (`match_date`, `match_datetime`, ...) — no
  string casts in the view layer.
- The per-query `.sql` files in this directory preserve the Trino-era
  **rendering** contract by casting display columns to `VARCHAR`
  (`cast(match_date as varchar) as match_date`, etc.) at the serving edge.
  Pages therefore receive the exact same column names/types as they did from
  Trino. Keep these casts when adding or editing query files; do not "clean
  them up" — Evidence input components (Dropdown/DateRange) and page SQL
  were built against string values.
- `health_check.sql` is the one intentional dialect adaptation:
  `current_catalog`/`current_schema`/`current_user` (Trino) →
  `current_database()`/`current_schema()`/`version()` (DuckDB).

## Known connector behaviors (verified against `@evidence-dev/duckdb@2.0.1`)

- The connector opens a **new** DuckDB instance per query execution and runs
  `initialize.sql` each time; errors in `initialize.sql` are swallowed by the
  connector — a broken secret surfaces later as the query's S3 error. The
  bootstrap script's fail-closed smoke check (`v_team_match_summary`
  count > 0) catches misconfiguration at build time instead.
- Each query is executed with a `COUNT(*)` wrapper + `DESCRIBE` before the
  streamed result, so a `delta_scan`-backed query scans the lake more than once
  per build. This is connector-inherent; if build time becomes a problem,
  the fix belongs in the connector or in materialized query extracts, not in
  the view layer.
