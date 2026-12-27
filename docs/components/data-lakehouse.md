# Data lakehouse: bronze, silver, gold

The analytical backbone of the platform. Raw demo output is landed once, cleaned and made trustworthy in a
second step, and shaped into governed facts in a third. Everything is stored as Delta Lake tables on S3
compatible object storage and processed by DuckDB, with one dbt project in the last step. There is no
cluster, no metastore and no query server to operate.

This page is the narrative. Component details: [silver](../../silver/README.md),
[gold](../../gold/README.md), [dashboards](../../dashboards/README.md); grains and keys:
[data model](../data-model.md); upstream: [ingestion](ingestion.md); consumers:
[machine learning](machine-learning.md) and [analytics agent](analytics-agent.md).

## The layers at a glance

```mermaid
flowchart LR
    DEM[CS2 demo files] --> PARSER[Go parser<br/>raw facts only]
    PARSER --> BRONZE[(Bronze<br/>raw enums, every event)]
    BRONZE --> SILVER[(Silver<br/>clean, resolved, flagged)]
    PG[(Postgres<br/>HLTV reference + identity dictionaries)] <--> SILVER
    SILVER --> GOLD[(gold_v2<br/>atom-level facts + catalog)]
    PG --> GOLD
    GOLD --> BI[SQL serving views<br/>Evidence app retired]
    GOLD --> ML[ML training and inference]
    GOLD --> AGENT[Analytics agent]
    SILVER -.-> REPLAY[Ground-truth replay<br/>vs HLTV scoreboards]
```

| Layer | Owns | Does not do |
|---|---|---|
| Bronze | Faithful parser output plus match keys; idempotent landing per map. | No interpretation: integer enums, every event, no derived fields. |
| Silver | Interpretation and integrity: enum names, round instances and numbering, identity, clan hygiene, non-player handling, map verdicts, derived fields. | No aggregation into business metrics. |
| Gold | Grain, joins, atoms, schema contracts and a semantic catalog of measures. | Never re-derives identity or round integrity; reads only what silver decided. |

The split follows one rule: **bronze records what happened, silver decides what it means, gold decides what
to count.** Keeping parsing free of business logic means a rule change is a Python or SQL edit and a
rebuild from bronze, not a Go release and a re-parse of thousands of demos.

## Storage and engines

- **Storage.** One object-storage bucket holds `bronze/`, `silver/` and `warehouse/` (gold) prefixes as Delta
  tables partitioned by `match_date`. Every component reaches it through one shared package,
  `cs_platform_common.lake_access`, from five required environment variables (endpoint, access key id, secret,
  bucket, region). None has a default in code, a missing one fails the run naming it (never printing a
  value), https is required, and secrets are redacted in every display path.
- **Reads.** DuckDB's `delta_scan` over S3, with partition pruning on `match_date`. Predicates must be on the
  bare column: casting `match_date` defeats pruning.
- **Writes.** `delta-rs` (the `deltalake` Python package) with per-date predicate overwrite, never an
  append-only pattern that could duplicate.
- **Transform engines.** Silver is Python generating DuckDB SQL from YAML. Gold is dbt (`dbt-duckdb`) with
  Python models for the terminal marts. Exact versions pinned in the images are in
  `silver/docker/Dockerfile` and `gold/requirements-dbt.txt`.
- **Reference data.** HLTV metadata and the identity dictionaries live in Postgres. Silver reads and writes
  the identity schema; gold attaches the reference tables read-only.

### How the engine choice evolved

The first silver implementation was PySpark on Databricks (Delta Live Tables), and the first gold design
targeted Trino with dbt over a local Hive Metastore. Both were replaced, in this order, by DuckDB:

1. Silver moved to a DuckDB engine written alongside the Spark code and checked against it for output parity
   (a comparison tool and a validation report were part of that work). The Spark local runner, its metastore
   tooling and Databricks orchestration were then removed, and the pipeline classes archived.
2. Gold's dbt project moved from the Trino adapter to `dbt-duckdb`. The build already read silver with
   `delta_scan` and wrote with `delta-rs`, so Trino was only serving, and the Trino targets, orchestrator and
   control-plane tables were deleted.
3. Serving followed: the dashboards' Trino datasource was replaced by a DuckDB-native one, and the
   object store consolidated onto a single managed S3-compatible bucket.

Why: the workloads fit on one node (the largest silver table, `player_states`, holds hundreds of millions of
rows; a gold window is a few days of data), the transformations are SQL over columnar files, and every
extra service (cluster, Hive Metastore, query engine) had to be run, secured and kept in sync for no
capability the pipeline used. A design spike at the time of the gold move concluded that the dashboards read a
flat two-layer view structure with no feature that only Trino provides, and that no catalog service is
needed for Delta on object storage. The cost of the choice is explicit too: one host bounds memory and
parallelism, so work is cut into memory-bound windows, which the windowing design below absorbs.

The Spark code that remains is **legacy**: the original transformation modules sit at the top of `silver/` and
a few modules still import PySpark at load time, so the package is installed but no JVM is ever started. The
remaining Trino call sites were audited when Trino was switched off: each turned out to be a manually run
tool or a Trino-named import with no runtime coupling, and none was reached by a scheduled path.

## Config-first engine

Silver's behaviour is declared, not coded. `silver/pipeline/config.yaml` lists every entity with its bronze
source, deduplication keys, merge keys, ordering column, tie-break rule, partition columns and data-quality
filters; the Python engine is generic over those declarations and holds only logic that cannot be
declared. Adding a filter or changing a dedup key is a config edit. Tests round-trip the config and check properties that must hold for both checked-in configs
(deterministic tie-breaks for every deduplicating entity, mirrored run-option defaults). Required settings have no defaults in code: a config missing the
boundary-row threshold does not load.

Gold's equivalent is the semantic catalog: grain, dimensions, measures, additivity and named constants (the
5-second trade window, equipment-value thresholds for buy types) are YAML, linted by twelve rules, and
consumed by the agent's semantic registry rather than being re-typed in each consumer.

## Windowed, idempotent rebuilds

Every table is partitioned by `match_date` and every write replaces whole dates. That one property shapes
the operations:

- **A window is a pure function of its inputs.** Re-running a window replaces its own days and nothing else;
  after a failure the smaller sub-window is simply run again.
- **A window owns its dates.** Dates a run no longer produces (a map that moved or disappeared in bronze)
  are cleared, so stale copies cannot survive.
- **Dates are selected from data, not from the calendar.** Silver compares bronze ingestion dates with its
  own build times and builds what changed, grouping consecutive days; a backfill mode adds never-built
  dates. A scheduled run therefore cannot silently turn into a full rebuild.
- **A full rebuild needs no re-parse.** Silver rebuilds from bronze, then gold from silver, window by window
  (silver in roughly month-sized windows, gold in 7-day windows by default), with a documented fallback to
  smaller windows on memory pressure.
- **Resources are bounded.** Silver runs in a container with a hard memory cap and zero swap; DuckDB's soft
  memory limit sits at about 80 percent of it; the gold_v2 dbt thread count comes from the host configuration
  (`gold_dbt_threads`; the frozen legacy layer builds with one). Real-lake windows run through a small
  supervisor package (`lake_runs`) that runs the silver and gold containers of a delivered commit on the
  build host and records status, instead of ad-hoc shell sessions; the Airflow DAGs use the same path.
- **The cost is round trips.** Over object storage a window is dominated by Delta snapshot loads and commits,
  not compute, so silver code counts loads and commits per step and batches the heavy tables.

## SteamID identity authority

Player identity is the foundation of every per-player number, and bronze steam ids are not fully reliable:
some old batches passed ids through a float64 column, producing ids that are a multiple of 16 and a few
units away from the real one. These "ghosts" never belong to a player of that map but, left alone, each
spawned its own identity row.

The design is an explicit **authority order**:

1. `economy_events` is built first, with the authority pinned to bronze, and becomes the authority table.
2. Every other entity is then built with the authority switched to `silver.economy_events` for the same days.
   An id that is a rounded ghost is repaired to the single reference id of the *same map* within the rounding
   distance. The key is the map, never name or clan; ids from other maps are never candidates.
3. Identity resolution then maps repaired ids, clans and nicknames to HLTV player and team ids against the
   expected roster of the map, completed from other maps, the scoreboard and the roster bridge as of the match
   date. Strict mode fails the run on conflicts instead of guessing.
4. The identity dictionary keeps the **newest observation** (ordered by match date, not by run time), so a
   rerun of an old date cannot overwrite newer state.

Gold then treats identity as data: facts carry `*_hltv_id` and `*_identity_status` and keep all rows, and
the catalog declares per measure whether unresolved identities are kept, dropped or replaced by a synthetic
key. Display names come from the canonical identity chain only.

## Data-quality gates

Quality is enforced at five points, each with a different failure mode:

| Where | Mechanism | Fails by |
|---|---|---|
| Silver entity filters | Declared conditions (for example alive players between 0 and 5) | Removing the row, counted in stats |
| Silver gates | Boundary-row guard; event-state availability coverage; strict identity | Failing the run before or during the write |
| Silver map verdicts | One rule per reason in `dq_rejected_maps` (no usable round, duplicate recording, overlapping recordings, foreign demo, ...) | Flagging and purging the map from every table |
| Gold | Window-scoped dbt tests with negative-control fixtures; rejected-map leakage test; identity coverage rates | Failing `dbt test` |
| Ground truth | Read-only replay of silver against HLTV scoreboards with numeric thresholds | Failing the acceptance gate for a rebuild |

Two ideas run through these gates. First, **a filter that silently thins data is worse than a failure**: the
boundary-row guard exists because dropping a `freeze_time_end` row would not crash anything, it would turn
into a NULL buy type for the round downstream. Second, **no hand lists**: map rejections are rules over
data (the one exception, maps a person verified as filed under the wrong match, is a short explicit list with
the evidence stated per entry), so the next bad demo is caught by the same rule.

The replay gate compares silver with an independent source. On 8,645 maps the shared kill-extraction rule
reproduces HLTV's per-player kills and deaths exactly for 98.09 percent of player-maps; the remaining gaps are
documented, not hidden (split demos that restart their tick base, kill rows with no event id).

## Schema contracts

- **Silver** table properties (file size target, retention, deletion vectors) live in one checked-in
  manifest, `silver/pipeline/delta_table_properties.yaml`, read by compaction, maintenance and any new-table
  creation instead of being repeated as literals. A reference DDL (`silver/silver_schema.sql`) documents the
  tables.
- **Gold** marts are Python models, where native dbt contracts are not available. A custom `schema_contract`
  test therefore describes the *on-disk* Delta table, the bytes consumers actually read, and fails when
  column names or types differ from the declared contract. The policy is additive-first: a rename or retype
  is a deliberate event done through an opt-in `--schema-evolution` mode of the build driver on the first
  window only, with a documented rollback by restoring a Delta version.
- **BI views** have their own semantic-contract check (required columns and types, additive-only
  deprecation).
- **Silver to gold** is one boundary: marts never read silver directly except in `int_*` intermediates (and
  `held_maps`). The silver location comes from `models/sources/silver.yml` for the legacy `silver` source and from
  `gold_pipeline/duckdb_paths.py` (or `--silver-source-dir`) for the gold_v2 prefetch, with the same variables.

## How gold feeds consumers

| Consumer | Reads | Notes |
|---|---|---|
| Dashboards (serving views) | Serving views over gold Delta tables via DuckDB `delta_scan` | See [dashboards](../../dashboards/README.md). The Evidence app that rendered them is retired and Rill is the planned replacement; the views currently read the legacy marts and the move to gold_v2 is in progress. |
| Machine learning | Gold feature, label and training views and gold facts | Map-half features and the round-projection model read gold; see [machine learning](machine-learning.md). Some readers also read silver directly. |
| Agent | Governed `agent.*` views and a semantic registry of declared metrics with a SQL compiler | The agent answers from declared measures over governed views; see [analytics agent](analytics-agent.md). |

All three use the same DuckDB-over-Delta access pattern, so a metric defined once in the catalog means the
same thing in a serving view, a model feature and an agent answer.

## Operating notes and honest limits

- Gold has two generations side by side (legacy `gold`, frozen; `gold_v2`, current), compared by a parity
  harness whose known differences are listed with reasons. Not every consumer has moved.
- One host and no cluster are deliberate; throughput comes from small idempotent windows, a few lake runs at
  once on different dates and gold_v2's dbt threads, not from a distributed engine.
- `player_states` and `team_states` are per-tick snapshots and by far the largest tables: query them only
  with `match_date`, `match_id` and `map_partition` filters, and prefer the event-state tables.
- Event-state snapshots exist only from a point in 2026; earlier maps are served from sampled states, and
  routing is decided per map from `event_state_availability`, never by date.

## Where to go next

[Silver README](../../silver/README.md) · [Gold README](../../gold/README.md) ·
[Dashboards](../../dashboards/README.md) · [Data model](../data-model.md) ·
[Windowed rebuild runbook](../../silver/RUNBOOK_windowed_silver_gold_rebuild.md) ·
[Configuration and secrets](../development.md#configuration-and-secrets)
