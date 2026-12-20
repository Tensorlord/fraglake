# Shared platform primitives — specification

Status: draft for refinement (2026-11-03). Plan: `shared_platform_primitives_plan.md` next to this file.
Origin: review of the duel rating epic, user request after the release check.
Evidence: inventory of object-storage access in 9 consumer groups and 3 weapon-price copies
(kept outside the repository).

## Problem Statement

Two kinds of facts are re-implemented in many places, and the copies disagree.

1. **Weapon prices.** Three tables: `ml/player_duel_rating/duel_extraction.py` (by lower-case name),
   `silver/pipeline/duckdb_entity_pipelines.py` and legacy `silver/economy_events.py` (by weapon type id).
   They differ: SCAR-20 4750 vs 5000, M4A1 3100 vs 2900, Molotov and Incendiary Grenade 850 each in silver.
   None of them records where the numbers come from.
2. **Object-storage (OVH S3 / local MinIO) access.** About 50 files. At least six naming schemes for the same four
   facts (`OVH_S3_*`, `MINIO_*`, `MINIO_S3_*`, `CS2_MINIO_*`, `CS2_AGENT_QUERY_ENGINE__MINIO_*`,
   `EVIDENCE_MINIO_*`/`S3_*`). Three default credential pairs in code (`minio`/`minio123`, `minioadmin`/`minioadmin`,
   neon `airflow`/`airflow`). Endpoint scheme handled four different ways. Several modules hard-code
   `USE_SSL false` and region `us-east-1` and so cannot reach OVH (ml/player_strength_rating, commentary, the map
   loader, dashboards bootstrap, silver `delta_ops.build_duckdb_connection`). SQL escaping of secrets is present in
   some copies only. The agent, dashboards and the pipelines therefore speak different dialects to the same store.

## Solution

One installable Python package, **`cs-platform-common`** (import name `cs_platform_common`, directory `common/`), with
two capability modules, plus one written environment contract that the components which cannot import Python
(Evidence, Rill, dbt) read.

- `cs_platform_common.weapon_prices` — a verified table of CS2 buy-menu prices keyed by the canonical weapon name used
  by silver (`WEAPON_TYPE_MAP` values), with case-insensitive lookup and an explicit result for unknown or unpriced
  items. The source and the verification date are recorded next to the table. The package does not import silver.
- `cs_platform_common.lake_access` — resolves which lake target is used and the credentials, validates them,
  and builds what consumers need from them: a DuckDB connection (httpfs, delta, secret, resilience settings), delta-rs
  storage options, boto3 client arguments. Nothing has a credential default in code. A missing or malformed value
  fails with the variable named and the value never printed.
- `docs/development.md#configuration-and-secrets` — the canonical environment contract (names, meaning, which target
  uses which) and the rule that components import `lake_access` instead of building secrets themselves.

Consumers are migrated one group at a time. The silver change (prices) is a separate, last step because it changes
published data.

## Behaviour and acceptance criteria

### Weapon prices
- Every purchasable weapon, armour, utility and grenade in `WEAPON_TYPE_MAP` has a price that was checked against a
  primary source (Valve game data or official patch notes); items that have no buy price (knife, C4, World, Fists, ...)
  are explicitly unpriced, not 0 by omission.
- Lookup is by canonical name and is case-insensitive; an unknown name is distinguishable from a free item.
- Differences against the three existing copies are listed in the investigation report with the decision for each.
- The duel module, and later the silver pipeline, import the table; no other copy remains.

### Lake access
- **One target: OVH Object Storage.** The user no longer uses the local MinIO, so there is no `minio` target, no http
  endpoint and no default credential anywhere. The contract is the existing production variables
  `OVH_S3_ENDPOINT_URL`, `OVH_S3_ACCESS_KEY_ID`, `OVH_S3_SECRET_ACCESS_KEY`, `OVH_S3_BUCKET`, `OVH_S3_REGION`. The VPS
  secret file `/etc/cs-platform/ovh-s3.env` keeps working unchanged. MinIO-only code (defaults `minio`/`minio123`,
  `minioadmin`, `CS2_DELTA_TARGET=minio`, `MINIO_*` reads) is deleted together with the consumer that holds it.
- Validation (carried over from `gold/gold_pipeline/ovh_s3_credentials.py`): https and a host, bucket-name
  charset, no `<placeholder>` or quoted values, secrets redacted in `repr` and in option dicts; an invalid object cannot
  be constructed.
- **DuckDB connection builder**: loads httpfs (and delta when asked), creates the secret with SSL, URL style and
  region taken from the settings, escapes every interpolated value, applies the resilience settings used by silver
  (retries, timeout) and optional thread/memory limits, and offers a bounded reachability preflight (the delta
  extension hangs about 180 s on a dead endpoint).
- **Adapters**: `storage_options()` for delta-rs (including the OVH-specific unsafe-rename flag where required) and
  boto3 client arguments; both derived from the same settings.
- Endpoint given with or without a scheme is accepted in one documented way and normalised once.
- A consumer test can inject a fake environment mapping; no function reads `os.environ` implicitly except the single
  documented `from_environment()` entry point.

### Components that cannot import Python
Evidence (`build-duckdb-main.mjs`), Rill (`connectors/s3.yaml`) and dbt (`gold/dbt_project.yml`) read the contract's
variable names. The contract page lists the mapping to their native names (for example Rill's `AWS_ACCESS_KEY_ID`).

### Packaging
- `common/pyproject.toml` (hatchling like agent/commentary), stdlib plus optional `duckdb`, `boto3` extras.
- ml, gold, silver and pipeline install it editable in their CI/dev install lines; agent and commentary depend on it.
  The agent ships as wheels in a release pipeline that currently knows four distributions; making
  `cs-platform-common` a fifth (or a vendored dependency) is part of the agent migration.

## Out of scope
- Renaming or rotating secrets on the VPS; rebuilding silver/gold data after a price correction (planned as a run task
  outside this epic); the Go parser; replacing the MinIO SDK usage in `pipeline` beyond what `lake_access` offers.

## Decisions (user, 2026-11-03)
1. Local MinIO is not used any more: OVH is the only target; the contract keeps the `OVH_S3_*` names.
2. Legacy variable names are not kept as aliases: each consumer moves to the contract atomically with its own
   environment files (compose, `.env`, dbt, CI) in one task.
3. `gold/gold_pipeline/ovh_s3_credentials.py` moves into the package; its importers (gold and
   `silver/maintenance/delta_backend.py`) are updated in the same tasks; no re-export is left behind.
4. Shared code lives in a new distribution `common/` with its own `pyproject.toml`. The first epic scope is the
   foundation, the first consumers and the core consumers; the silver price change is the last, separate wave with a
   rebuild plan. The duel rating epic is not touched.

## Consequences to check during planning review
- Developer tests that used a local MinIO must use fakes or the real OVH read-only credentials; the plan's smoke
  scenarios use OVH only.
- The shipped duel configuration points at `http://127.0.0.1:9000`; it must move to the contract (T9).
- Evidence on the VPS reaches OVH through a local TLS proxy with `USE_SSL=false`; that workaround is a Node-side
  setting documented in the contract page, not a `lake_access` feature.
