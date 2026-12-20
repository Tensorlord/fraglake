# Gold Mart Schema Evolution Policy

Status: ACTIVE
Scope: the 10 consumed terminal gold marts listed below. Not all ~40+ gold models.

> DuckDB is the default and only dbt target (`profiles.yml.example`), so no `DBT_TARGET` is
> needed. The `schema_contract` test reads the Delta table with `delta_scan()` and relies on
> the `on-run-start` `_minio_gold` PERSISTENT SECRET (a legacy name; the secret is built from
> the `OVH_S3_*` contract) — both DuckDB-only. Run it as
> `dbt test --select tag:schema_contract`. On any non-DuckDB target it would error (loudly —
> never silently non-enforcing); the `on-run-start` secret DDL is itself guarded with
> `{% if target.type == 'duckdb' %}` so such a run is not aborted before reaching that error.

## Why this exists

Downstream consumers (CS_ML feature loaders, Evidence dashboards) read gold marts by
column name and type. An uncoordinated schema change on a consumed mart — a renamed
column, a retyped column, or a silently-added column nobody told the consumer about —
breaks those consumers without warning. This policy defines which marts are contracted,
how the contract is enforced, and what a contributor must do to change one.

## Why this is a custom test, not native dbt `contract: {enforced: true}`

Native dbt contracts cannot be used here. Every terminal gold
mart is a dbt **PYTHON model** (`.py`), and dbt-core hard-rejects `contract: {enforced:
true}` on python models at parse time:

```
ParsingError: Expected 'sql' but found 'python'
```

(raised in `SchemaParser._validate_constraint_prerequisites`). Even if that check were
bypassed, `dbt-duckdb`'s `py_write_table` materialization never reads `config.contract`,
so a native contract would be silently unenforced at write time regardless.

The equivalent enforcement mechanism is the custom generic test macro
`macros/test_schema_contract.sql`, applied to each contracted mart via a `schema_contract`
entry in that mart's `tests:` block (see `models/marts/gold/schema_*.yml`). It introspects
the **on-disk Delta table** schema and fails the `dbt test` / `dbt build` run if the live
schema doesn't match the declared `columns:` contract — functionally the same "a violation
fails the build" guarantee a native contract would give, just enforced one stage later in
the DAG (at test time, after the python model's Delta write, not at parse/compile time).
This follows the existing project convention of `macros/test_no_rejected_map_leakage.sql`
(a custom generic test doing Jinja/Python-side introspection) rather than adding a dbt
package — this project has no `packages.yml` and deliberately does not depend on
`dbt_utils` / `dbt_expectations`.

### Introspection basis: on-disk Delta table, not the in-memory relation

The test introspects the schema via
`run_query("DESCRIBE SELECT * FROM delta_scan('<mart delta path>')")` — the **same source
the contracts were derived from**, and the exact bytes CS_ML feature loaders and the
Evidence/dashboard serving layer actually read. The default Delta path is resolved from the
model's identifier via `macros/gold_delta_path.sql` (a Jinja mirror of
`gold_pipeline/duckdb_paths.py::gold_delta_path`, honoring `OVH_S3_BUCKET` /
`GOLD_PREFIX`), matching the standard `s3://<OVH_S3_BUCKET>/warehouse/gold/<mart>`
convention the models write to; an explicit `delta_path` test argument can override it
(e.g. for an isolated proof against a scratch prefix). The OVH S3 secret needed for
`delta_scan` is created by the `dbt_project.yml` `on-run-start` `_minio_gold` PERSISTENT
SECRET before any node runs.

This is deliberate and load-bearing. It must NOT use `adapter.get_columns_in_relation(model)`:
that returns the dbt in-memory relation dbt-duckdb registers immediately after the python
model's `return arrow_table` — **before** `gold_pipeline/delta_writer.py::write_gold_delta()`
runs its `_cast_ntz_timestamps_to_utc()` step. That pre-write snapshot reports tz-naive
`TIMESTAMP` for `match_datetime`, whereas the written Delta table (and every consumer) sees
tz-aware `TIMESTAMP WITH TIME ZONE`. An in-memory-relation basis therefore false-positived a
`type_mismatch` on `match_datetime` for all 10 marts on every real build. Introspecting the
on-disk Delta table makes the test basis identical to the contract basis, so a correct,
unmodified build yields ZERO violations (verified: `dbt test --select tag:schema_contract`
=> PASS on all 10 marts) while an injected drift is still caught
(verified: a wrong declared type => FAIL; a declared column removed while present on disk =>
FAIL as `undeclared_column` under `strict=true`). A further benefit: because the test reads
the Delta table directly, it does not require the mart to have been built in the same dbt
invocation — `dbt test --select tag:schema_contract` runs standalone and cheaply
(schema/metadata read only, no data scan).

### Type comparison is exact (DECIMAL/nested drift IS in scope)

The declared vs. on-disk type comparison is case-insensitive and otherwise **exact**, with
one deliberate exception: length-parametrization is stripped ONLY for a whitelist of
known length-parametrized bases (`VARCHAR`, `CHAR`), so a declared `VARCHAR` matches an
on-disk `VARCHAR(256)`. Every other type is compared as its full normalized string. This
means `DECIMAL(10,2)` vs `DECIMAL(38,0)` and differing `STRUCT(...)` internals ARE flagged
— a naive `split('(')[0]` would have collapsed them to `DECIMAL` / `STRUCT` and silently
missed the drift. None of the 10 marts use `DECIMAL` or nested types today (so no active
case), but the contract is genuinely exact for when one appears. `TIMESTAMP WITH TIME ZONE`
has spaces but no parenthesis, so it is compared in full and is unaffected by the
`VARCHAR`/`CHAR` stripping.

### Missing / unreadable Delta table => named `table_unreadable` violation

If a contracted mart's Delta table cannot be read (does not exist on a fresh env, bad
path, or MinIO returns nothing), the test emits a single `table_unreadable` violation row
naming the mart and the resolved path, instead of surfacing a raw DuckDB DeltaKernel
error with no context. It is detected via a non-raising `glob('<path>/_delta_log/*.json')`
count precheck (Jinja has no try/except). This still fails the test loudly — it is never a
vacuous pass. (If MinIO itself is unreachable, even the glob probe raises, which is an
appropriate loud infrastructure failure.)

## Contracted marts (10)

CS_ML `GOLD_TABLES` + Evidence dashboard consumers:

- `gold_player_round_stats`
- `gold_team_round_stats`
- `gold_weapon_usage`
- `gold_utility_impact`
- `gold_match_player_summary`
- `gold_trades`
- `gold_clutch_events`

Evidence-only consumers:

- `gold_match_team_summary`
- `gold_opening_duels`
- `gold_economy_round`

Each of these has a `schema_contract` generic test entry in its `schema.yml` (see
`models/marts/gold/schema_round_grain.yml`, `schema_combat_utility.yml`,
`schema_match_summary.yml`, `schema_event_objective.yml`) declaring every column's exact
name and DuckDB data type as introspected from the live production Delta table
(`s3://example-legacy-lake-bucket/warehouse/gold/<mart>`, via `delta_scan()` in DuckDB — the same
columns `adapter.get_columns_in_relation()` sees once the model has run in a given dbt
invocation).

### Explicitly excluded: `dim_team`, `dim_players`

`dim_team` and `dim_players` are gold marts but have **no live CS_ML or Evidence
consumer** as of this writing — they are referenced only in code comments describing
intended future use. They are deliberately **not** contracted. If a consumer starts
reading either dimension, add it to the contracted set in the same PR that wires the new
consumer.

## The additive-only rule

**Adding a column to a contracted mart requires updating that mart's `schema_contract`
`columns:` argument in the same PR.** There is no silent-accept path: `strict=true` (the
test's default) fails the build on *any* undeclared column, not just missing or
retyped ones — so an added column that isn't declared breaks the build immediately,
forcing the change to be explicit and reviewed rather than a surprise for a downstream
consumer.

**Removing or retyping a declared column is a breaking change.** It requires:

1. Updating the `columns:` contract to match the new reality.
2. A migration note in the PR description naming every known consumer of the
   removed/retyped column (check CS_ML `GOLD_TABLES` config and the Evidence
   `sources/` queries) and how they were updated or notified.
3. Coordinating the change with anyone actively depending on the old shape — this is a
   "stop and check downstream" step, not a mechanical one.

Adding a column is backward compatible for consumers doing `SELECT <explicit columns>`
(the common case here) and is the encouraged path; removing/retyping is not.

## `dim_team` / `dim_players`: the documented exception to strict writes

The 10 contracted marts (and in fact all 15 `match_date`-partitioned marts) write via
`gold_pipeline/delta_writer.py::write_gold_delta()`, which calls `write_deltalake(...,
schema_mode=None)` — Delta's strict mode, which raises loudly on any schema drift at
write time and never silently merges a new column into the table. This write-time
strictness is what gives the additive-only rule teeth below the dbt-test layer: even
before a `schema_contract` test runs, an unplanned column addition/type change on a
contracted mart fails the pipeline run itself.

`models/marts/gold/dim_team.py` and `models/marts/gold/dim_players.py` are the one
deliberate exception: both call `write_deltalake(..., schema_mode="overwrite")` directly
(not through `write_gold_delta()`), which **does** silently accept schema drift. This is
intentional — see the inline comments at `dim_team.py:173-182` and
`dim_players.py:155-164` — because these are small, statically full-refreshed dimension
tables (not match_date-partitioned incremental facts), and because (per the exclusion
above) neither currently has a live consumer to protect. If either dimension gains a
real consumer, revisit both this exception and the contracted-mart list together.

## How to change a contracted mart's schema

1. Change the model SQL (inside the `.py` model) to add/remove/retype the column, and
   run the mart so the change lands in the on-disk Delta table (`dbt build --select
   <mart>` windowed, not full-history — or the normal pipeline run).
2. In the **same PR**, update the corresponding `columns:` list in
   `models/marts/gold/schema_*.yml` under that mart's `schema_contract` test to match the
   new on-disk Delta schema (introspect it with `DESCRIBE SELECT * FROM
   delta_scan('<mart path>')` in DuckDB).
3. Run `dbt test --select tag:schema_contract` (cheap — reads Delta schema only, no build
   needed) and confirm the contract passes.
4. If removing/retyping (not just adding), follow the breaking-change steps above.

## Timestamp type note (why contracts declare `TIMESTAMP WITH TIME ZONE`)

`match_datetime` is the one non-trivial type across the 10 marts. Every gold python
model computes it as a tz-naive `TIMESTAMP`, but
`gold_pipeline/delta_writer.py::_cast_ntz_timestamps_to_utc()` casts all NTZ timestamps to
UTC before the Delta write, so the on-disk Delta column — and everything Evidence /
CS_ML read — is `TIMESTAMP WITH TIME ZONE`. The contracts declare
`TIMESTAMP WITH TIME ZONE` because they describe the written artifact, and the
`schema_contract` test introspects that same on-disk artifact (see "Introspection basis"
above), so the two agree and no false positive is produced. If a future change alters this
NTZ->UTC cast, update both the writer and every `match_datetime` contract entry together.
