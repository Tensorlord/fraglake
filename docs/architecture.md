# Architecture

How the pieces of the platform fit together, end to end: what flows where, which layer is responsible for what, how data is stored and orchestrated, how the gold layer feeds its consumers, and why the main design choices were made. For the details of one area, follow the links to the component pages; for the grains and keys of the tables, see the [data model](data-model.md).

## In one paragraph

Professional CS2 matches produce two kinds of source data: demo files (a tick-level recording of every map) and HLTV match metadata (teams, rosters, events, rankings). A Go parser extracts raw facts from the demos, Airflow enriches them with the metadata and lands them as **bronze** Delta tables. A DuckDB engine turns bronze into trustworthy **silver** tables, and a dbt project turns silver into governed atom-level **gold** facts and a semantic catalog. ML models and an analytics agent read gold, and SQL serving views expose it to dashboards. Everything is stored in S3-compatible object storage and processed by DuckDB; there is no cluster, metastore or query server to run.

## System overview

HLTV metadata ingestion and demo acquisition are not part of the public repository.

```mermaid
flowchart TB
    subgraph Sources["Sources"]
        DEM["CS2 demo files<br/>(.dem, one per map or part)"]
        HLTV["HLTV match metadata<br/>(loaded outside this repo)"]
    end

    subgraph Ingestion["Ingestion (parser/, pipeline/)"]
        PARSE["Go bronze parser<br/>raw facts + manifest"]
        ENRICH["Enrich + identity resolution<br/>+ duplicate-demo check"]
        LAND["Delta landing<br/>delete slice, append"]
        PARSE --> ENRICH --> LAND
    end

    DEM --> PARSE

    subgraph PG["Postgres"]
        META[("hltv_metadata_bronze<br/>HLTV reference data,<br/>processing status")]
        IDENT[("identity_resolution<br/>steam-id and alias dictionaries")]
        RATE[("rating views")]
    end
    HLTV --> META
    META --> ENRICH
    ENRICH <--> IDENT

    subgraph Lake["Object storage (Delta, partitioned by match_date)"]
        BRONZE[("bronze/")]
        SILVER[("silver/")]
        GOLD[("warehouse/gold_v2<br/>(and legacy warehouse/gold)")]
    end
    LAND --> BRONZE

    subgraph Transform["Batch transforms"]
        SENG["Silver engine (silver/)<br/>DuckDB + config.yaml"]
        DBT["Gold build (gold/)<br/>dbt-duckdb"]
        REPLAY["Ground-truth replay<br/>silver vs HLTV scoreboards"]
    end
    BRONZE -->|delta_scan| SENG
    META --> SENG
    IDENT <--> SENG
    SENG -->|delta-rs, per-date overwrite| SILVER
    SILVER --> DBT
    META -->|read-only attach| DBT
    DBT -->|delta-rs, predicate overwrite| GOLD
    SILVER -.-> REPLAY

    subgraph Consumers["Consumers"]
        BI["SQL serving views<br/>(dashboards/; Evidence app retired,<br/>Rill planned)"]
        ML["ML (ml/)<br/>map prediction, ratings,<br/>duel rating, round projection"]
        AGENT["Analytics agent (agent/)<br/>CLI / HTTP / MCP"]
    end
    GOLD --> BI
    GOLD --> ML
    GOLD --> AGENT
    SILVER --> ML
    META --> ML
    ML --> MLF[("MLflow registry")]
    ML --> RATE

    AF{{"Airflow: schedules, triggers,<br/>pools, status"}} -.-> Ingestion
    AF -.-> Transform
    AF -.-> ML
```

Solid arrows are data flow; dashed arrows are orchestration or reference. The two Postgres schemas and the object store are the only shared state between components.

## Layers and responsibilities

| Layer | Component | Responsibility | Does not do |
|---|---|---|---|
| Source parsing | [`parser/`](../parser/README.md) | One demo in, 14 required Parquet tables and a manifest (row counts, checksums, parser version and commit) out. Event-linked state snapshots so "state at the moment of this kill" is a join. | No HLTV knowledge, no inference (no round winners, no price tables), no storage access. |
| Bronze | [`pipeline/`](../pipeline/README.md) | Parse per map, enrich with match id, map, date, teams; resolve player identity; refuse duplicate demos; land idempotently. | No cleaning. Bronze is append-only and known not to be clean. |
| Silver | [`silver/`](../silver/README.md) | Enum names, round instances and numbering, steam-id repair, identity, clan hygiene, non-player handling, derived fields, map-level verdicts (`dq_rejected_maps`). | No aggregation into business metrics. |
| Gold | [`gold/`](../gold/README.md) | Grain, joins, atom-level facts (counts and sums, never rates), schema contracts, a semantic catalog of measures. | Never re-derives identity or round integrity; reads silver only through `int_*` intermediates. |
| Serving and consumers | [`dashboards/`](../dashboards/README.md), [`ml/`](../ml/README.md), [`agent/`](../agent/README.md) | Serving views, models, governed question answering. | Do not write to the lake (ML writes tracking data to MLflow and rating views to Postgres). |

The rule behind the split: **bronze records what happened, silver decides what it means, gold decides what to count.** Keeping interpretation out of the parser means a rule change is a Python or SQL edit and a rebuild from bronze, not a Go release and a re-parse of thousands of demos. The narrative is in [data lakehouse](components/data-lakehouse.md) and [ingestion](components/ingestion.md).

## Storage and formats

- **Object storage.** One S3-compatible bucket holds the `bronze/`, `silver/` and `warehouse/` (gold) prefixes; `gold_v2` is built in a parallel prefix so the legacy marts stay readable during the migration. All lake access goes through one shared package (`common/`, `cs_platform_common.lake_access`) from five required environment variables with no defaults, HTTPS only, and secrets redacted in every display path.
- **Table format.** Delta Lake, physically partitioned by `match_date` only. Reads use DuckDB `delta_scan` with partition pruning; writes use `delta-rs` with per-date predicate overwrite (silver, gold) or delete-then-append on `(match_id, map_partition)` (bronze landing).
- **Parser output.** Typed Parquet written natively by the parser (snappy), plus a JSON manifest. JSON output exists only for debugging.
- **Reference data.** Postgres holds HLTV metadata (`hltv_metadata_bronze`: matches, vetoes, teams, players, rosters, rankings, transfers, plus the demo processing status table) and the identity dictionaries (`identity_resolution`). Silver reads and writes the identity schema; gold attaches the metadata read-only.
- **Models and ratings.** MLflow holds experiments and the model registry; player ratings are published as Postgres views.
- **Keys.** `match_id` is the HLTV series id, not a map; every map- or round-grain key includes `map_partition` (see the [data model](data-model.md)).

## Orchestration

| Concern | Mechanism |
|---|---|
| Demo acquisition | Not part of the public repository; the processing DAG is triggered externally with matches and demos already on the Airflow demo mount. |
| Demo processing | Airflow DAG `cs2_demo_processing` (dynamic task mapping per demo with a cap on concurrent parse and upload tasks); a stricter sibling handles demos recorded in several parts. |
| HLTV metadata | Not part of the public repository; the pipeline reads an existing `hltv_metadata_bronze` schema. |
| Silver and gold builds | A daily silver DAG selects the changed dates and builds silver and then gold_v2 of each date window in one lake run; the gold DAG has no schedule and is for gold-only runs. Neither starts a container itself: both call the `lake_runs` supervisor, which runs each date window in a container of the delivered commit as a detached, resumable run and records status; how many run at once is a host setting. |
| Maintenance | Delta compaction and orphan cleanup with retention floors for silver and bronze, triggered by the gold_v2 Airflow Asset. The silver DAG publishes it, with the silver Asset, after it has built live windows; a live run of the gold DAG publishes it too. |
| ML | Weekly Airflow DAG retrains the map-prediction models in a container (so the pinned scientific stack cannot clash with Airflow's Python), registers candidates in MLflow `Staging` and produces go/no-go bundles; promotion is manual. |
| Resource control | A `lake_runs` start lock admits up to `max_concurrent_runs` runs of one kind, never two that write the same dates; an Airflow pool with as many slots, where a silver window task takes one and every other lake task takes all. That limit, DuckDB memory, threads and spill and a container memory cap per run kind are set in the host configuration. |
| Delivery | `platform_release` sends a commit to the host, builds its images, switches the `current` release and recreates the Airflow stack, refusing while work is active. |

Windows are the unit of work: a window is a pure function of its inputs and owns its dates, so any window can be re-run after a failure, and a full rebuild runs from bronze to gold without re-parsing ([windowed rebuilds](components/data-lakehouse.md#windowed-idempotent-rebuilds)).

## How gold feeds consumers

All consumers use the same access pattern, DuckDB over Delta on object storage, so a metric defined once means the same thing in a model feature, a serving view and an agent answer.

| Consumer | Reads | Notes |
|---|---|---|
| Serving views (dashboards) | Serving views (`delta_scan` over gold Delta tables), replayed from a bootstrap manifest | Views currently point at the legacy marts; the move to `gold_v2` is in progress. The Evidence app that used them is retired and Rill is the planned replacement ([dashboards](../dashboards/README.md)). |
| Agent | Curated source views over gold plus a semantic registry of declared metrics | The LLM produces a typed intent; the registry, validator and compiler produce read-only SQL; the engine adapter runs it with a timeout and row cap ([analytics agent](components/analytics-agent.md)). DuckDB is the default engine, Trino a preserved rollback. |
| ML | Gold feature, label and training views and facts; silver for the duel rating; HLTV metadata in Postgres for map prediction | The round projection reads `gold_v2`; the player rating and some loaders still read legacy gold ([machine learning](components/machine-learning.md)). |

The semantic catalog in `gold/catalog/` (grain, dimensions, measures, additivity, named constants such as the trade window) is linted by twelve rules and consumed by the agent's registry, which is why the same definitions are not re-typed per consumer.

## Deployment topology

Deliberately small: one Linux host with Docker, a Postgres server and an S3-compatible bucket. No Kubernetes, no message broker, no managed warehouse.

```mermaid
flowchart LR
    subgraph Host["Linux host (Docker)"]
        AF["Airflow 3, LocalExecutor<br/>api server, scheduler,<br/>dag processor, triggerer"]
        RUN["Silver / gold run containers<br/>(per window)"]
        AG["Agent API<br/>(DuckDB profile)"]
        AF -->|lake_runs| RUN
    end
    PGS[("Postgres 17")]
    OS[("S3-compatible<br/>object storage")]
    AF --- PGS
    RUN --- PGS
    RUN <--> OS
    AF --> OS
    AG --> OS
    EXT["LLM provider"] -.-> AG
```

The deployment layout is a self-managed Linux server. This repository holds no compose file for its Airflow stack. See [deployment](deployment.md) for what you need to run your own instance, and [CI/CD](ci-cd.md) for the
release flows.

## Key design decisions

Each row is a decision, the reason, and the cost accepted.

| Decision | Why | Trade-off |
|---|---|---|
| Parser emits raw facts only; enrichment lives in Python | The binary stays deterministic and testable from a demo alone; HLTV logic changes more often than the parser | Bronze is verbose and needs a second step before it is useful |
| Parquet written natively by the parser | An earlier JSON-then-convert path rounded 64-bit Steam ids through floating point in some batches | The legacy converter and affected batches still have to be handled in silver |
| Bronze append-only, defects repaired at read time in silver (no re-parse) | A rule change is a rebuild, not a days-long re-parse; every repair is a tested rule | Bronze is never "clean"; consumers must go through silver |
| Delete-then-append on `(match_id, map_partition)` instead of Delta `MERGE` | Retries have a trivial correctness argument and cost scales with the slice | Rows with NULL keys must be refused; two simultaneous runs of one game are not made safe by the landing step alone |
| Physical partition by `match_date` only | Per-map partitions would create very many tiny partitions | Slice deletes are predicates on ordinary columns, not partition drops |
| Identity resolution as a pure, scored, explained function with scoped overrides | A wrong player or team join is the most expensive error; decisions must be reviewable and reproducible | More machinery than a lookup table; ambiguous cases go to review |
| Config-first silver engine (`config.yaml`) and a linted gold semantic catalog | Behaviour changes are config edits; one definition per measure | A generic engine is harder to read than per-entity scripts |
| DuckDB instead of Spark and Trino | The workloads fit on one node and the build already read and wrote through DuckDB and delta-rs; every extra service had to be run, secured and kept in sync | One host bounds memory and parallelism, absorbed by small idempotent windows; runs that write one table at the same time must own different dates |
| Per-date overwrite with owned dates, windows selected from data | Any window is re-runnable; stale copies cannot survive; a scheduled run cannot silently become a full rebuild | Throughput comes from many small windows, and over object storage the cost is dominated by Delta snapshot loads and commits |
| Gold stores atoms (counts and sums), not rates; identity carried as columns | Removes the class of bug where two dashboards compute "the same" rate over different rows; policies on unresolved identity are explicit per measure | Consumers compute ratios through the catalog instead of reading a ready-made column |
| `gold_v2` built in a parallel prefix next to frozen legacy gold, compared by a parity harness | Consumers can migrate one at a time; differences are listed with reasons | Two generations coexist; not every consumer has moved |
| Fail-closed configuration: one lake contract, no defaults, redacted secrets | Misconfiguration fails loudly and never leaks; tests inject their environment | More setup before anything runs |
| Quality gates that fail instead of filter, with negative controls | A filter that silently thins data is worse than a failure; a check that cannot fail proves nothing | Some runs stop where a lenient pipeline would continue |
| Ground-truth replay against HLTV scoreboards | Judges silver against an independent source rather than its own output | Needs HLTV exports and lake access, so it runs on the batch host, not in PR CI |
| Few lake runs at once on one host (start lock, pool of as many slots, bounded memory) | Runs on a small, cheap server instead of a cluster | A refused start waits and relies on retries |
| Airflow tasks never start lake containers themselves; they call `lake_runs` | Manual and scheduled builds take one code path with the same lock, images and secrets | The DAGs depend on the delivered release layout |
| The LLM emits a typed intent, never SQL; registry pinned by checksum | Removes generated-SQL risk by structure; registry drift becomes a boot failure | Only declared metrics can be answered |
| Agent shipped as five layered wheels with enforced one-way imports | Pure, testable layers; release of exactly the tested code | Lockstep install and generated version pins; a documented un-split procedure exists |
| Agent engine: DuckDB default, Trino kept as rollback | A governed parity benchmark showed equivalent results with fewer services | The Python settings default is still `trino`; the two are decoupled until a gated follow-up |
| Map prediction as calibrated probabilities over a closed seven-map set, pre-veto only, with rolling backtests and popularity baselines | Comparable to baselines and usable downstream; leak-free; small data favours many folds over one hold-out | Narrower than a full veto model |
| Train/serve parity by contract: the SQL signature defines the feature contract, hashes travel as MLflow tags | A model trained on one feature definition cannot be silently served another | Contract changes need coordinated migrations |
| Models promoted only through MLflow, manually, behind machine-checked gates | Audited, reversible releases | Slower than automatic promotion |
| Agent-assisted development under written specs, waves, independent review and a human merge gate | Keeps agent-written changes reviewable by one maintainer | No second human reviewer ([engineering process](engineering-process.md)) |

## Known architectural limits

- One host and no cluster are deliberate; the platform scales only as far as that host's memory allows, with more date windows at once (`max_concurrent_runs`) and more gold dbt threads (`gold_dbt_threads`).
- The `gold` to `gold_v2` migration is unfinished; the serving views, the agent's source views and several ML readers still use legacy marts.
- Silver and gold builds run as scheduled or manually triggered windows, not as a streaming system.
- The platform has only been exercised against one S3-compatible provider and one small host.
- Some pipeline modules keep names from the earlier Databricks stack, and some Spark and Trino code is retained as archived or preserved-rollback code ([data lakehouse](components/data-lakehouse.md#how-the-engine-choice-evolved)).

## Where to read next

[Ingestion](components/ingestion.md) · [Data lakehouse](components/data-lakehouse.md) · [Analytics agent](components/analytics-agent.md) · [Machine learning](components/machine-learning.md) · [Data model](data-model.md) · [Documentation index](README.md)
