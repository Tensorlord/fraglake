# Catalog / serving strategy spike

Time-boxed research spike. No migration, no code change, no commitment — this
document is the only artifact. Base: `main` @ `0a792e3` (after the DuckDB
migration and the hardening that followed; gold build runs on DuckDB + delta-rs, Trino kept
only for Evidence serving).

## TL;DR recommendation

1. **CATALOG: stay on Delta-on-MinIO (no HMS requirement from the build
   itself; the build is already catalog-free).** Do not adopt DuckLake now.
   Revisit only if/when a genuine multi-writer catalog need appears (e.g.
   concurrent writers across processes needing atomic cross-table commits or
   time-travel queries as a first-class product feature).
2. **SERVING: adopt DuckDB-native Evidence and drop Trino + Hive Metastore
   from the serving path.** This is the higher-value, lower-risk move — the
   dashboards already read a flat two-layer SQL structure
   (`main.gold.*` → `main.evidence_views.*`) with no Hive/Iceberg/partition
   storage features Trino uniquely provides, and DuckDB's `delta_scan` +
   `httpfs` + `CREATE SECRET` already do everything the gold *build* needs
   from Delta — there is no technical reason serving needs a second, heavier
   engine. Two caveats keep this honest: (a) 13 of the 21 Trino views carry a
   `SECURITY DEFINER` clause that DuckDB doesn't support and must be stripped
   on port (mechanical), and (b) only 1 of 21 view *bodies* was
   dialect-verified in this spike — the remaining 20 need a per-view parity
   pass in the follow-up task. Neither changes the direction; both re-size the
   cost toward "verification-dominated" rather than "trivial config swap."

Rationale and cost/risk detail below.

---

## 1. Current state (evidence, with paths)

### 1.1 Build side — already DuckDB + delta-rs, no Hive Metastore involved

- `dbt_project.yml:27-45` (`on-run-start`) creates a `PERSISTENT SECRET
  _minio_gold` with DuckDB's native `S3` secret type, gated on
  `target.type == 'duckdb'`. No Hive/Trino catalog object is created or read
  during the build.
- `models/sources/silver.yml:29-38` — every silver source is declared with
  `meta.external_location: "delta_scan('s3://example-legacy-lake-bucket/silver/<table>')"`.
  `SourceConfig.create_from_source` picks this up for the DuckDB target and
  compiles straight to `delta_scan(...)` in the generated SQL — **no catalog
  lookup, no VIEW, no Hive Metastore round-trip.** This is the load-bearing
  proof that the current build has zero HMS/Trino dependency for reads.
- `gold_pipeline/delta_writer.py` (`write_gold_delta`) writes gold marts
  directly via `deltalake.write_deltalake(..., mode="overwrite",
  predicate=..., partition_by=["match_date"])` against
  `s3://example-legacy-lake-bucket/warehouse/gold/<table>` (paths built by
  `gold_pipeline/duckdb_paths.py`). This is a raw Delta Lake (delta-rs)
  write — again, no Hive Metastore, no Iceberg/DuckLake catalog.
- `run_gold.sh` → `scripts/rebuild_gold_dbt_weekly.py` runs entirely on the
  host Python venv; no Trino container is started or required to build gold.
- `macros/trino_table_properties.sql` (a `trino__create_table_as` +
  `WITH (location=..., type='DELTA', format='PARQUET')` properties macro) was
  deleted along with the 17 `.sql.disabled` Trino-materialized
  gold marts it existed to support. It only ever mattered for a `dbt run`/`dbt build`
  that actually materialized tables *through* the trino adapter — the
  `dev`/`password`/`token` Trino targets in `profiles.yml.example:44-75` are
  serving-read-only (plain `SELECT`s from Evidence/Power BI/dbt-show), not a
  `dbt run`/`dbt build` target, and are unaffected by the deletion. Those
  targets remain, per the repo's own comments: "kept for thin Evidence/BI
  serving (read-only queries) ... Do not remove; Trino remains the serving
  layer until fully migrated."

**Conclusion: Hive Metastore is a serving-side-only dependency today.** It
exists so Trino can expose `main.gold.*` and `main.evidence_views.*` as SQL
tables/views over the same MinIO Delta files that DuckDB writes. If Trino
serving goes away, HMS has no remaining job in this stack.

### 1.2 Serving side — Evidence dashboards via Trino, two-layer SQL structure

Confirmed in `dashboards/` (`sources/trino_main/connection.yaml`,
`sql/evidence_views/*.sql`, `scripts/deploy-evidence-views.mjs`):

```
main.gold.*  (Delta marts, written by this repo's DuckDB build)
   └─► main.evidence_views.v_*        DDL: dashboards/sql/evidence_views/v_<name>.sql
          └─► Evidence source query   dashboards/sources/trino_main/<name>.sql
                 └─► page             dashboards/pages/<name>.md
```

- `sources/trino_main/connection.yaml`: Evidence's `@evidence-dev/trino`
  adapter (`package.json` — the *only* Evidence datasource plugin currently
  installed; no `@evidence-dev/duckdb` dependency exists yet), pointed at
  `catalog: main`, `schema: evidence_views`.
- `sources/trino_main/*.sql` are thin wrappers: `select ... from
  main.evidence_views.v_<name>`, casting date/timestamp columns to `varchar`
  (a Trino-connector-specific requirement, confirmed in
  `player_match_summary.sql:5-6` and the plan doc's shared-conventions
  section).
- There are **21** view files (`ls sql/evidence_views/*.sql | wc -l` = 21).
  Each is `create schema if not exists main.evidence_views; create or replace
  view main.evidence_views.v_<name> [SECURITY DEFINER] as <query over
  main.gold.* and/or other main.evidence_views.v_*>`.
- **⚠ Trino-only construct present — `SECURITY DEFINER` (verified count):**
  **13 of the 21** view files declare `CREATE OR REPLACE VIEW …
  SECURITY DEFINER AS` (a Trino view-security clause; verified with
  `grep -il "security definer" sql/evidence_views/*.sql | wc -l` = 13 —
  case-insensitive, because `v_player_role_fingerprint.sql` writes it
  lowercase). **DuckDB's `CREATE VIEW` has no `SECURITY DEFINER` equivalent**,
  so a verbatim port of any of those 13 would be a syntax error — the clause
  must be **mechanically stripped** on port. The 13:
  `v_clutch_events`, `v_opening_duels`, `v_pistol_followup`,
  `v_player_match_summary`, `v_player_pistol_followup`,
  `v_player_role_fingerprint`, `v_player_round_combat`,
  `v_player_round_economy`, `v_team_match_summary`, `v_team_round_combat`,
  `v_team_round_economy`, `v_team_trades`, `v_weapon_usage`. This is a
  bounded, mechanical edit (delete two words from the `CREATE VIEW` header),
  **not** a semantic rewrite — so it does not change the serving
  recommendation direction, but the views are **not** dialect-clean as
  written.
- **Only one view (`v_player_entrying_metrics.sql`, which happens to be one
  of the ~8 WITHOUT the `SECURITY DEFINER` clause) was read end-to-end** in
  this spike. It does non-trivial work — CTEs, `max_by(...)`, multi-way joins
  across `main.gold.gold_trades` and `main.gold.gold_player_round_stats`,
  chained on top of another view (`v_player_round_combat`) — and its *body*
  (below the header) uses no Trino-only construct (no `UNNEST` of Hive
  complex types, no Hive partitioning pragmas, no cross-catalog federation).
  **The other 20 views' bodies were NOT dialect-verified** — see §3 and the
  Open Questions. So the only construct-level claim this spike can stand
  behind is: the header-level `SECURITY DEFINER` incompatibility is *known*
  (13/21) and mechanical; the body-level dialect parity of 20/21 views is
  *unverified*.
- Deployment (`scripts/deploy-evidence-views.mjs`): POSTs each
  `sql/evidence_views/*.sql` file's statements to Trino's REST
  `/v1/statement` endpoint, in a pinned dependency order (`DEPLOY_ORDER`,
  because Trino validates view column references at `CREATE OR REPLACE VIEW`
  time — a view can't reference a not-yet-created view). `npm run sources` =
  `views:deploy && evidence sources`.
- A read of `dashboards/` confirms this is the **entire**
  pattern for all 15 dashboards (A1/A2/B1-B6/C1-C7): every one of them
  bottoms out in `main.gold.*` Delta marts, with 0-2 layers of Trino view
  logic on top, and zero references to raw Iceberg/Hive-native tables,
  materialized views, or engine-specific Trino connectors (e.g. no
  `postgresql.`, `kafka.`, etc. catalogs touched by these views).

**What Trino+HMS actually provide today that DuckDB-native would need to
replace:**
1. A **SQL view layer** (`main.evidence_views.*`) that Evidence can point a
   thin per-dashboard `select` at — this is just "named, reusable SQL," which
   DuckDB views or macros can do too.
2. A **stable two-part `catalog.schema.table` naming scheme** so
   `sources/trino_main/*.sql` don't need to embed `delta_scan('s3://...')`
   paths directly — this is a naming/ergonomics convenience, not a
   capability unique to Trino.
3. **Multi-client concurrent read access** to the same Delta tables over a
   network endpoint (Trino coordinator) — DuckDB serving would instead be
   Evidence's single embedded process reading Delta files directly (still
   fine for read-only BI; Delta's own snapshot isolation already handles
   concurrent readers vs. the writer).
4. Nothing HMS-specific: no Hive partition metadata, no Hive UDFs, no
   Hive-only file layout is exercised by any inspected view.

### 1.3 Storage — Delta-on-MinIO, delta-rs maintenance helper

- Gold: `s3://example-legacy-lake-bucket/warehouse/gold/*` (per
  `gold_pipeline/duckdb_paths.py:80-94`, default prefix
  `warehouse/gold`).
- Silver: `s3://example-legacy-lake-bucket/silver/*` (per `models/sources/silver.yml`).
- `test_delta_maintenance.py` / `gold_pipeline/delta_maintenance.py` (present
  in repo root / `gold_pipeline/`) — a delta-rs-based
  compaction/vacuum/optimize helper, operating directly on the Delta log, no
  catalog dependency.
- Local sanity check (metadata-only, no build run): local DuckDB CLI is
  `1.4.3` (`python -c "import duckdb; print(duckdb.__version__)"`), which is
  new enough to carry the `delta` extension used throughout
  `models/sources/silver.yml` — consistent with the build already exercising
  `delta_scan` in production.

---

## 2. Question 1 — Catalog: DuckLake vs stay on Delta-on-MinIO + HMS

### DuckLake — what it is, maturity (web research, current as of 2026-07)

- **DuckLake reached v1.0 in April 2026** — a "stable specification" release
  with "guaranteed backward-compatibility," described as production-ready by
  the DuckLake project itself, and the reference implementation ships as the
  `ducklake` DuckDB extension (paired with DuckDB v1.5.2). ([DuckLake v1.0
  announcement](https://ducklake.select/2026/04/13/ducklake-10/))
- **Catalog backends supported: SQLite (embedded), PostgreSQL (remote), and
  DuckDB itself** (self-referential) — metadata (table/schema/snapshot
  bookkeeping) lives in one of these SQL databases rather than in flat
  Parquet/JSON manifest files (Delta/Iceberg-style). This is the core
  architectural difference from Delta Lake: DuckLake treats "the catalog" as
  a first-class relational database, enabling `multiplayer` setups where
  several DuckDB processes coordinate writes through a shared Postgres
  catalog. ([DuckLake docs](https://ducklake.select/docs/stable/),
  [GitHub](https://github.com/duckdb/ducklake))
- **ACID / snapshots**: DuckLake supports snapshot-based time travel and
  ACID transactions coordinated through the catalog DB; v1.0 notes explicit
  hardening of "concurrent commit retry" and "transaction-local entities"
  edge cases — i.e., multi-writer correctness was still being actively
  bugfixed going into v1.0, which is normal for a format at its first stable
  release but is a signal of relative youth versus Delta Lake (open-sourced
  2019, multi-engine for years).
- **Adoption signal**: the `ducklake` extension is reported among DuckDB's
  top-10 extensions by downloads, and third-party clients exist for Apache
  DataFusion, Spark, Trino, and pandas — so ecosystem momentum is real, but
  DuckDB-first (client support for other engines is early/thin compared to
  Delta's multi-engine maturity — Delta already has first-class Spark,
  Trino, Databricks, Snowflake, and delta-rs/Python support that this
  project itself already depends on).
- **Explicit gaps at v1.0**: deletion vectors marked "experimental";
  geometry/spatial file-level pruning is a documented TODO. No official
  DuckLake-native migration path from an existing Delta Lake table was found
  in the v1.0 announcement — DuckLake's own docs discuss importing existing
  **Parquet** files into a new DuckLake catalog, not converting an existing
  Delta table's log/manifest in place. Migrating this project's tables would
  mean either (a) re-registering the existing Parquet data files under a new
  DuckLake catalog (metadata-only, feasible, but every writer and reader
  must switch simultaneously since it's a different manifest model), or (b)
  a rewrite. Neither path was validated in this spike (out of time-box; would
  require standing up a Postgres catalog + test migration, which the task
  brief explicitly says not to do).
- No DuckLake-specific Postgres catalog stand-up or migration rehearsal was
  performed in this spike — per the task's non-goals and verification
  guidance ("do NOT stand up DuckLake").

### Delta-on-MinIO + HMS — what staying costs/gives

- **Zero migration cost** — it's what's running today, in both the DuckDB
  build (delta-rs writes, `delta_scan` reads) and Trino serving (HMS-backed
  `main.gold`/`main.evidence_views`).
- **Proven multi-engine story already in production**: this repo's own
  `dbt_project.yml`/`profiles.yml.example` prove Delta already serves two
  independent engines (DuckDB for build, Trino for serving) against the same
  physical files with no catalog coordination needed beyond MinIO/S3 object
  storage + the Delta transaction log itself. That's the exact multi-engine
  flexibility DuckLake is newly building out.
- **The project doesn't currently have the problem DuckLake solves.** DuckLake's
  headline value is a *shared relational catalog* for **multi-writer, multi-DuckDB-process**
  coordination and cross-table atomic commits. This pipeline has a single
  writer (the dbt/DuckDB build, serialized via the existing file-lock in
  `gold_pipeline/delta_writer.py:85-142`, `DBT_THREADS` pinned to 1) and
  read-only downstream consumers (Trino/Evidence, CS_ML). There is no
  concurrent-multi-writer pain point today that a Postgres catalog would
  relieve.
- **Time-travel**: Delta already supports time-travel/version history
  natively (delta-rs exposes it); this is not a DuckLake-exclusive
  capability being missed today.
- **Risk of switching now**: v1.0 is 3 months old at the time of this spike
  (2026-07-02, release 2026-04-13). Early-adopter risk on a
  production analytics pipeline that just finished a DuckDB migration
  (closed same day as this task) is a real cost — the team
  would be absorbing two format-maturity risks back to back. There is no
  concrete pain point (identified in this repo) that DuckLake fixes today.

### Recommendation — Catalog

**Stay on Delta-on-MinIO. Do not adopt DuckLake now.** The build already
gets everything DuckLake would offer that this project actually uses
(single-writer ACID overwrite-by-partition, multi-engine reads via
`delta_scan`/Trino connectors, time-travel available if ever needed) without
a new catalog dependency (Postgres) or a young (3-month-old v1.0) multi-writer
transaction model this project doesn't need yet. Revisit if/when: (a) this
pipeline grows genuinely concurrent multi-process writers that need
cross-table atomic commits, or (b) DuckLake's Trino/Spark client support
matures to the point where it could **replace** — not add to — the current
HMS+Delta serving layer, which would reframe this as a serving-layer
decision, not a build-layer one.

---

## 3. Question 2 — Serving: DuckDB-native Evidence vs keep Trino-serving

### Evidence's DuckDB adapter — capability check (web research)

- Evidence ships a first-party `@evidence-dev/duckdb` datasource connector.
  Configuration is a `connection.yaml` with `type: duckdb` and an
  `options.filename` (a `.duckdb` file path relative to the source
  directory, or `:memory:`). ([Evidence DuckDB docs](https://docs.evidence.dev/core-concepts/data-sources/duckdb),
  [npm package](https://www.npmjs.com/package/@evidence-dev/duckdb))
- **Initialization SQL is supported**: an `initialize.sql` file placed in the
  source directory is run automatically when the connection is established —
  documented as the place to put `INSTALL httpfs; LOAD httpfs;` and similar
  setup statements. This is the mechanism `duckdb_paths.py`
  needs to be mirrored into for Evidence: install/load `httpfs` + `delta`,
  then issue the same `CREATE SECRET (... TYPE S3 ...)` DDL this repo's
  `dbt_project.yml:34-42` already uses for the DuckDB build target — i.e.
  **the exact secret pattern is already proven working in this codebase**,
  just needs to be duplicated (not invented) into an Evidence `initialize.sql`.
- **delta_scan compatibility**: DuckDB's `delta` extension (already a
  first-class core extension, used throughout this repo's `silver.yml`
  sources) exposes `delta_scan('s3://...')` as a table function, and DuckDB's
  `CREATE SECRET (TYPE S3, KEY_ID ..., SECRET ..., ENDPOINT ..., URL_STYLE
  'path', USE_SSL false)` is the documented mechanism for scoping S3/MinIO
  credentials to such scans. ([DuckDB Delta extension
  docs](https://duckdb.org/docs/current/core_extensions/delta), [DuckDB S3
  API docs](https://duckdb.org/docs/lts/core_extensions/httpfs/s3api)) There
  is no reason to expect `delta_scan` against `s3://example-legacy-lake-bucket/warehouse/gold/*`
  to behave differently for Evidence's embedded DuckDB than it does for the
  dbt-duckdb build target reading `s3://example-legacy-lake-bucket/silver/*` today — same
  extension, same credential mechanism, same MinIO endpoint.
- **What replaces `main.evidence_views.*`**: Evidence's DuckDB adapter
  supports arbitrary SQL per source file, so the same view-layering pattern
  (`v_player_entrying_metrics.sql`'s CTEs/joins/`max_by`) can be re-expressed
  either as (a) DuckDB views created in `initialize.sql` (a *near-verbatim*
  port of `create or replace view ... as ...` — with the required mechanical
  edit of **stripping the `SECURITY DEFINER` clause from the 13/21 views that
  carry it**, since DuckDB `CREATE VIEW` has no such clause), or (b) inlined
  directly as the Evidence source `.sql` file's query (Evidence already treats
  each `sources/<name>/<query>.sql` as a first-class query, so a two-layer
  indirection is a convenience, not a requirement). Either approach eliminates
  the separate `deploy-evidence-views.mjs` Trino-REST-API deployment step —
  DuckDB views defined in `initialize.sql` are created automatically on every
  connection, no separate deploy step. **Caveat:** the body-level SQL of 20 of
  the 21 views was not dialect-verified in this spike; DuckDB and Trino
  overlap for the constructs *seen so far* (CTEs, joins, window functions),
  but "overlap heavily" is an expectation to verify, not a proven fact, for
  the unread views — the per-view parity pass in the follow-up task is what
  confirms it (see Gaps below).
- **Gaps vs current Trino views** (identified, not yet resolved — this is
  exactly the follow-up work a migration task would need to do):
  0. **`SECURITY DEFINER` — KNOWN incompatibility (13/21 views)**: 13 of the
     21 view files declare `CREATE OR REPLACE VIEW … SECURITY DEFINER AS`,
     which DuckDB `CREATE VIEW` does not support — a verbatim port is a
     syntax error. The port must strip the clause from each. Mechanical and
     bounded (two-word deletion in the header), but it *is* a required,
     non-trivial (62% of files) edit, not a "just copy the SQL over" step.
  1. **Body-level dialect differences to re-verify per view**: the *body* of
     the one view read in full (`v_player_entrying_metrics.sql`) uses no
     Trino-specific function, but the bodies of the other **20 of 21** views
     were **not** verified statement-by-statement in this spike (time-box).
     A migration task must run every `sql/evidence_views/*.sql` file's logic
     through DuckDB and diff results against the live Trino views before
     cutover. Specific items already flagged for that parity checklist:
     - **`max_by(col, match_datetime)` tie-break semantics** — used across
       the identity/role views (10/21 files use `max_by`; e.g.
       `v_player_entrying_metrics.sql:87-91`). Trino and DuckDB both provide
       `max_by`, but their tie-break behavior on **equal** `match_datetime`
       values is not guaranteed identical — this drives displayed
       player/team-name/id resolution, so a divergence would silently change
       identity labels. Diff, don't assume.
     - Any other per-view construct the parity pass surfaces (this spike did
       not read the 20 remaining bodies, so this list is not exhaustive).
  2. **Cast semantics**: `sources/trino_main/*.sql` cast dates/timestamps to
     `varchar` specifically because "the Evidence Trino connector needs
     scalar types" (per the plan doc) — DuckDB's adapter may not need this
     workaround at all (DuckDB's native date/timestamp types are usually
     handled fine by Evidence's DuckDB connector), which is a simplification
     opportunity, not a blocker.
  3. **Concurrent multi-user serving**: Trino is a coordinator serving many
     concurrent BI clients over the network; DuckDB-native Evidence would
     read Delta files directly from Evidence's own process (single-user
     `evidence dev`/build-time queries, or Evidence Cloud's execution model
     for published dashboards). For this project's actual usage pattern
     (small team, scheduled/on-demand dashboard builds, not many concurrent
     interactive analysts hammering the same warehouse) this is very likely a
     non-issue, but it wasn't load-tested here.
  4. **Deployment/ops model change**: currently, `npm run sources` re-applies
     view DDL to a long-lived Trino coordinator via REST; DuckDB-native would
     shift to Evidence re-running `initialize.sql` fresh per build (or
     per-dev-session) — this is arguably simpler operationally (no separate
     server to keep alive) but is a different mental model the team would
     need to adjust to.
- **Performance**: not benchmarked in this spike (would require standing up
  the DuckDB Evidence source against live MinIO data — explicitly out of
  scope per the task's "no heavy builds" verification guidance). Directionally:
  DuckDB reading Delta/Parquet directly from MinIO via `httpfs` is typically
  competitive with or faster than Trino for single-node, moderate-data-volume
  analytical queries (this project's own `duckdb_over_trino_rating` decision
  already established this preference for the rating pipeline), but gold
  mart sizes (e.g. `v_weapon_usage` "2.17M rows") should be spot-checked
  before cutover.

### Recommendation — Serving

**Adopt DuckDB-native Evidence; drop Trino + Hive Metastore from serving.**
This is a much clearer win than the catalog question:

- The build side has already proven, in this exact repo, that DuckDB +
  `delta_scan` + `httpfs` + `CREATE SECRET` fully replaces what Trino+HMS
  used to do for reads (that's literally what the migration did for the
  build). Serving is the same read pattern (SQL over `main.gold.*` Delta
  tables) plus one thin view layer. The one Trino-only construct actually
  found — `SECURITY DEFINER` on 13/21 views — has no DuckDB equivalent but
  is a mechanical strip, not a capability DuckDB lacks; and no *body-level*
  Trino-only construct was found in the single view read in full. (The 20
  unread view bodies still need the parity pass — see §3 Gaps — so this is a
  direction that survives the known facts, not a claim that every view is
  already proven portable.)
- Removing Trino+HMS from serving means **one fewer service to operate**
  (this project has already been moving this direction: `duckdb_over_trino_rating`
  memory notes Trino is "too heavy for ~100k-row data" and is "left down"
  except for gold dbt builds which need Delta writes — and now even that
  build dependency is gone). Keeping Trino running *only* to serve
  Evidence, after it's already been removed from the build, is the worst of
  both worlds: full Trino+HMS operational cost for a read-only proxy role
  DuckDB can do natively.
- Cost is bounded but dominated by verification, not typing: port all 21
  view `.sql` files (stripping `SECURITY DEFINER` from the 13 that carry it,
  and dialect-verifying all 21 bodies against live Trino output), write one
  `initialize.sql` mirroring the already-proven `_minio_gold` secret DDL,
  swap the npm dependency from `@evidence-dev/trino` to `@evidence-dev/duckdb`,
  and retire `deploy-evidence-views.mjs` (or repurpose it to write/refresh
  `initialize.sql`).

### Migration cost/risk summary (serving)

- **Cost**: **Low-to-moderate, and dominated by 21-view dialect-parity
  verification + `SECURITY DEFINER` stripping — not by the config plumbing.**
  Rough shape: 1 `initialize.sql` (secrets + extensions + 21 `CREATE VIEW`
  statements ported from `sql/evidence_views/*.sql`, **with `SECURITY DEFINER`
  removed from the 13 that carry it**), update `sources/trino_main` → new
  `sources/duckdb_main` connection + per-dashboard query files (mostly drop
  the `cast(... as varchar)` workaround), swap npm dependency, retire or
  repurpose `deploy-evidence-views.mjs`, re-point `evidence.config.yaml`
  plugin block. The plumbing edits are a day or two; the real cost is the
  **per-view body dialect-parity pass across all 21 views** (only 1 body was
  read in this spike) plus dashboard-by-dashboard visual/data parity
  verification (15 pages). Budget for that verification work explicitly
  rather than assuming the SQL "just ports."
- **Risk**: **Low overall for the approach, but concentrated in the
  unverified 20/21 view bodies.** This is an additive/parallel migration —
  the new DuckDB source can be built and validated (`evidence sources`,
  `evidence build`) side by side with the existing Trino source before
  cutover, with a page-by-page or full-diff comparison against current
  Trino-backed output. Rollback is trivial (Trino source files are untouched
  until the swap). The known, bounded item is the `SECURITY DEFINER` strip
  (13/21); the genuinely unresolved risk is the **not-yet-verified body-level
  dialect parity** across the 20 views that were not read end-to-end
  (including the `max_by` tie-break concern in §3) — that verification is
  exactly the first step of a follow-up implementation task.
- **Sequencing note**: this migration is independent of the catalog
  decision — DuckDB-native Evidence reads Delta via `delta_scan` regardless
  of whether the underlying format later becomes DuckLake, so serving can
  move now without waiting on (or being blocked by) the catalog question.

---

## 4. Open questions for a follow-up implementation task

1. Full dialect-compatibility pass over all **21** `sql/evidence_views/*.sql`
   files (only `v_player_entrying_metrics.sql` was read in full here) —
   identify any Trino-only constructs before porting. Two items are already
   known/flagged going in:
   - **Strip `SECURITY DEFINER`** from the **13** views that declare it
     (verified: `grep -il "security definer" sql/evidence_views/*.sql | wc -l`
     = 13) — DuckDB `CREATE VIEW` has no equivalent; verbatim port = syntax
     error.
   - **Verify `max_by(col, match_datetime)` tie-break parity** (Trino vs.
     DuckDB) on equal `match_datetime` — used in 10/21 views for
     player/team-name/id resolution; a divergence would silently change
     identity labels. Diff, don't assume.
2. Row-count / spot-value parity check per dashboard page, Trino-view output
   vs. DuckDB-view output, before flipping the Evidence datasource (this is
   the load-bearing verification the cost estimate is dominated by).
3. Decide the *ops* model for `initialize.sql` view refresh — on every
   `evidence dev`/`evidence build` invocation (simplest, mirrors the current
   dbt `on-run-start` pattern) vs. a separate explicit "deploy" step
   analogous to today's `npm run sources`.
4. Confirm whether Evidence Cloud (if used for hosted publishing) supports
   the DuckDB adapter reading live MinIO-hosted Delta tables at query/build
   time, vs. requiring a pre-built local `.duckdb` file — this affects
   whether "DuckDB-native" means "query MinIO directly at Evidence build
   time" (matches today's on-demand freshness) or "snapshot to a local file
   first" (a behavior change).
5. Once serving no longer needs Trino+HMS at all, confirm no other consumer
   (CS_ML, ad hoc analyst queries, DataGrip-style access mentioned in
   `docs/silver_consolidation.md`) still depends on the live Trino
   coordinator before decommissioning it.
6. Re-evaluate DuckLake in ~6-12 months once v1.x has more field-proven
   multi-writer/Trino-client maturity, or sooner if a genuine concurrent-
   multi-writer requirement emerges in this pipeline.

## 5. Sources (web research)

- [DuckLake v1.0: The Lakehouse Format Built on SQL Reaches Production-Readiness](https://ducklake.select/2026/04/13/ducklake-10/)
- [DuckLake documentation](https://ducklake.select/docs/stable/)
- [DuckLake GitHub repository](https://github.com/duckdb/ducklake)
- [DuckLake 1.0: Data Lake Format with SQL Catalog Metadata — InfoQ](https://www.infoq.com/news/2026/05/ducklake-sql-catalog/)
- [Getting Started with DuckLake — MotherDuck blog](https://motherduck.com/blog/getting-started-ducklake-table-format/)
- [Evidence DuckDB data source docs](https://docs.evidence.dev/core-concepts/data-sources/duckdb)
- [@evidence-dev/duckdb — npm](https://www.npmjs.com/package/@evidence-dev/duckdb)
- [DuckDB Delta extension docs](https://duckdb.org/docs/current/core_extensions/delta)
- [Native Delta Lake Support in DuckDB — duckdb.org blog](https://duckdb.org/2024/06/10/delta)
- [DuckDB S3 API docs](https://duckdb.org/docs/lts/core_extensions/httpfs/s3api)
