# Query Engine Evaluation Report

Status: deployment query strategy finalized on
2026-05-24. This report uses the recorded W01-W08 Trino pilot and W01
DuckDB/ClickHouse pilots as governed-query evidence. VPS resources are assumed
available for the updated epic scope, so this report does not make a synthetic
4 GB versus 8 GB sizing verdict.

> **Superseded 2026-07-11: DuckDB is now the accepted
> query-engine profile.** The "Executive Recommendation" and "Decision
> Record" below reflect the original Trino-baseline
> selection and are kept for historical context. The current decision,
> evidence, and promotion status are recorded in the "DuckDB Acceptance
> Update" section near the end of this report and in
> `docs/reports/duckdb_governed_parity.md` (full W01-W08 governed
> parity, including the paired Trino baseline). The compose deployment default is now `agent-duckdb`
> (`deploy/docker-compose.yml`); Trino is preserved as an explicit
> `--profile trino` rollback. The Python `settings.py` engine default is
> **not** flipped -- that is a separate, still-gated follow-up.

## Executive Recommendation (original, 2026-05-24 -- superseded, see banner above)

Target deployment query profile: **Trino single-node gold baseline**.

Trino remains the deployment baseline because it is the only candidate with a
recorded full governed W01-W08 pilot, including semantic contract validation,
query IDs, row counts, result hashes, and representative opening, utility,
trading, economy, objective, sniper, and broad team-round coverage. DuckDB and
ClickHouse are not rejected permanently, but neither has proven W01-W08
governed-query parity or an accepted materialization/mapping path yet.

Do not switch the deployment profile to DuckDB or ClickHouse until the follow-up
work proves the same governed metric semantics with lower operational cost:

- Run DuckDB W01-W08 governed parity on approved gold
  materialization.
- Implement ClickHouse governed gold mapping and W01-W08
  parity.

The DuckDB follow-up above is superseded by the DuckDB migration epic, which
completed the DuckDB W01-W08 governed parity run this
section called for -- see "DuckDB Acceptance Update" below.

## Evidence Summary

Local live services were checked during this update. Docker currently shows
`esports-trino-1` on port 8088 as unhealthy; an initial manual
`http://127.0.0.1:8088/v1/info` request timed out, while the later benchmark
manifest smoke reached the same endpoint in about 515 ms. ClickHouse was not
running and the manifest smoke timed out on `http://127.0.0.1:8123/ping`. No
fresh W01-W08 workload execution was attempted from that mixed service state;
this report uses the existing ignored benchmark artifacts listed below.

| Artifact | Scope | Outcome |
| --- | --- | --- |
| `artifacts/benchmarks/trino_w01_w08_pilot/summary.json` | Trino W01-W08 baseline pilot | 8 passed, 0 failed |
| `artifacts/benchmarks/duckdb_clickhouse_w01_pilot/summary.json` | DuckDB and ClickHouse W01 pilots from exported opening source view CSV | DuckDB W01 passed; ClickHouse W01 passed |
| `artifacts/benchmarks/clickhouse_w01_w08_parity/summary.json` | ClickHouse native-ingest and Delta-access W01-W08 parity helper | Blocked; no accepted source mapping, no Delta root, ClickHouse unavailable |
| `artifacts/benchmarks/readiness_memory_4gb/` | Prior readiness/health memory context | Context only; not an acceptance gate for this scoped task |

## Governed Workload Coverage

The selected Trino baseline executed the governed workload produced from the
semantic registry/compiler path. W08 is the semantic contract surface
`main.gold_powerbi.v_semantic_contract_validation_summary`.

| ID | Coverage | Metric or surface | Trino rows | Trino status | Query ID |
| --- | --- | --- | ---: | --- | --- |
| W01 | Opening | `player.opening_success_rate` | 25 | pass | `20260523_113709_00003_hf8uh` |
| W02 | Utility | `player.utility_flash_impact` | 100 | pass | `20260523_113720_00004_hf8uh` |
| W03 | Trading | `player.trade_success_rate` | 25 | pass | `20260523_113727_00005_hf8uh` |
| W04 | Economy | `team.economy_buy_conversion_rate` | 100 | pass | `20260523_113735_00006_hf8uh` |
| W05 | Objective | `team.objective_conversion_rate` | 100 | pass | `20260523_113736_00007_hf8uh` |
| W06 | Sniper/query role | `player.sniper_opening_pick_rate` | 100 | pass | `20260523_113737_00008_hf8uh` |
| W07 | Broad team-round aggregation | `team.combat_round_win_rate` | 0 | pass | `20260523_113743_00009_hf8uh` |
| W08 | Semantic contract | `main.gold_powerbi.v_semantic_contract_validation_summary` | 7 | pass | `20260523_113744_00010_hf8uh` |

Representative elapsed times from the pilot were 10.64s for W01, 7.14s for
W02, 7.81s for W03, 1.19s for W04, 0.60s for W05, 5.92s for W06, 1.42s for
W07, and 4.80s for W08. The artifact also records SQL hashes and result hashes
for W01-W08. The W07 zero-row result is accepted as a baseline pilot result,
not as a workload failure.

## Source Surfaces Required by W01-W08

The deployment baseline must expose these governed source views or exact
selected-engine equivalents. They are the source surfaces observed for the
Trino pilot and are the materialization boundary for any future DuckDB or
ClickHouse profile.

| Workloads | Required surface | Observed rows |
| --- | --- | ---: |
| W01 | `main.evidence_views.v_player_opening_metrics` | 224,763 |
| W02 | `main.evidence_views.v_player_utility_metrics` | 224,763 |
| W03 | `main.evidence_views.v_player_trading_metrics` | 224,763 |
| W04, W07 | `main.evidence_views.v_team_round_combat` | 178,607 |
| W05 | `main.gold_powerbi.v_objective_events` | 89,318 |
| W06 | `main.evidence_views.v_player_sniping_metrics` | 224,763 |
| W08 | `main.gold_powerbi.v_semantic_contract_validation_summary` | 7 |

The local parquet fallback under
`C:\path\to\cs-platform\pipeline\evidence\build\data\trino_main` does not
contain every source view/column needed for W02, W03, W05, and W06. It is not a
complete W01-W08 materialization target.

## Selected Target Execution Path

For the Trino deployment baseline:

1. Keep the agent configured for `query_engine.engine=trino` and
   `query_engine.dialect=trino`.
2. Deploy only the approved gold analytical surface required by W01-W08:
   `main.gold`, curated `main.evidence_views`, and `main.gold_powerbi`
   semantic-contract objects. Bronze and silver pipeline services remain out of
   scope for the VPS runtime.
3. Execute user-facing analytics only through structured `MetricQuery` objects,
   semantic registry validation, and compiler-produced SQL. The benchmark SQL
   remains an internal artifact; no raw SQL user, API, or MCP surface is added.
4. Validate deployment readiness by running W08 semantic contract first, then
   W01-W07 representative workload queries, and recording query-engine
   metadata: engine, dialect, query ID, row count, timeout/max-row settings,
   SQL hash, and result hash.
5. Treat the Trino pilot hashes/query IDs in
   `trino_w01_w08_pilot/summary.json` as the current parity baseline for
   future DuckDB and ClickHouse comparisons.

No SQL translation layer is required for Trino beyond the existing semantic
registry/compiler output. Parameter handling follows the current DB-API path
used by `TrinoQueryClient`.

## DuckDB Pilot and Gaps

DuckDB passed only W01 from an exported CSV of
`main.evidence_views.v_player_opening_metrics`:

- Source CSV size: 43,472,880 bytes.
- Mapping: three-part `main.evidence_views` names were rewritten to a local
  `evidence_views` schema.
- Load time: about 329 ms.
- Query time: about 29 ms.
- Rows: 25.
- SQL hash matched the Trino W01 SQL hash; result hash differs from the Trino
  artifact and still needs accepted parity interpretation.

DuckDB cannot be selected yet because W02-W08 were not run and the approved
source-materialization path is incomplete. A follow-up task owns a full DuckDB
W01-W08 run, semantic contract validation,
row/hash comparison against the Trino baseline, and any remaining Delta or
materialized-gold fallback work.

That follow-up now has a task-specific parity evidence helper and curated
blocker report at `docs/reports/duckdb_governed_parity.md`. The local
attempt against
`C:\path\to\cs-platform\pipeline\evidence\build\data\trino_main` observed 41
parquet files and 0 Delta logs, but that cached export is not an approved
W01-W08 source mapping. DuckDB was not accepted: W01-W08 all remain blocked on
missing approved mappings for the governed source views, and the ignored Trino
baseline summary artifact was not present in this worktree, so only documented
Trino row counts/query IDs were available for comparison.

Required DuckDB materialization work:

- Provide a true gold Delta root or an approved materialized gold fallback that
  covers all required W01-W08 source surfaces.
- Map Trino catalog-qualified surfaces to DuckDB schemas without changing
  metric semantics.
- Verify runtime behavior for Delta/httpfs or the selected fallback.
- Preserve governed SQL semantics for role/objective templates and any
  compiler-produced constructs before accepting DuckDB operational savings.

## ClickHouse Pilot and Gaps

ClickHouse passed only W01 from the same exported opening source view CSV:

- Mapping: three-part `main.evidence_views` names were rewritten to a
  `bench_evidence_views` database.
- Load time: about 1,290 ms.
- Query time: about 2,788 ms.
- Rows: 25.
- SQL hash differs from the Trino W01 hash because the pilot used
  ClickHouse-specific SQL rendering.

ClickHouse cannot be selected yet because W02-W08 were not run, native-ingest
mapping is not accepted, Delta access is not proven, and current dialect gaps
are larger than DuckDB's. A ClickHouse follow-up task owns native
mapping or Delta-access validation, W01-W08 execution, semantic contract
validation, and parity comparison.

The ClickHouse follow-up records this validation path. A local blocker run
against a Trino export root (`trino_main`)
observed a parquet cached/export root with no `_delta_log` directories, no
approved materialized fallback manifest, missing `clickhouse-connect`, and an
unavailable ClickHouse HTTP endpoint. Native-ingest and Delta-access remain
separate blocked profiles; neither can replace Trino without W01-W08 execution,
row-count/result-hash parity, and W08 semantic-contract pass evidence.

Required ClickHouse work:

- Decide and document native-ingest versus Delta-access separately.
- Materialize or map `main.evidence_views` and `main.gold_powerbi` surfaces in
  ClickHouse without changing metric semantics.
- Resolve per-workload SQL dialect gaps, including Trino catalog names,
  UNNEST-style constructs, varchar/null casts, and objective-union semantics.
- Verify parameter handling before acceptance. `ClickHouseQueryClient` passes a
  parameter dict to `clickhouse-connect`; compiled SQL may contain
  `:p001`-style bind names, so this path needs explicit runtime tests before a
  ClickHouse profile is considered deployment-ready.

## Readiness Helper and Manual Run Path

The benchmark manifest helper remains useful as a dry-run gate for source and
candidate readiness:

```powershell
.venv\Scripts\python scripts\benchmarks\query_engine_benchmark_manifest.py `
  --profile 4gb `
  --output-dir artifacts\benchmarks\final_manifest_smoke
```

Use `--fail-on-blockers` with explicit `--gate-candidate` values only for the
candidate being checked. The all-candidate report must continue to show
ClickHouse Delta access as blocked or not validated until a true Delta root and
compatibility proof exist.

For a deployment acceptance run on the selected Trino target, run the semantic
contract first and then W01-W07 through the governed metric path. Required
outputs are:

- W01-W08 status, row count, elapsed time, SQL hash, and result hash.
- Trino query IDs for every executed workload.
- Confirmation that W08 returns only passing semantic-contract rows.
- Source-surface inventory for every required view above.
- Any failures captured as follow-up tasks linked to the query-engine evaluation.

## Decision Record (original, 2026-05-24 -- superseded, see "DuckDB Acceptance Update" below)

Trino is accepted as the deployment query-engine strategy for the current
gold-only VPS work because it has full governed-query evidence and preserves the
approved semantic contract. DuckDB and ClickHouse remain optimization
candidates only. Their W01 pilots show that smaller engine profiles are worth
continuing, but they do not yet justify a deployment switch because W01-only
success does not prove W01-W08 parity, semantic contract safety, or full source
materialization readiness.

## DuckDB Acceptance Update (2026-07-11)

**DuckDB is the accepted query-engine profile for the compose deployment
default**, superseding the Trino-baseline decision above. This section is the
concise record the closeout requires; the full governed
evidence lives in `docs/reports/duckdb_governed_parity.md`.

**What changed and why:**

- The epic closed every gap this report's
  original Decision Record identified: DuckDB now has a full governed W01-W08
  run (not just W01), a paired Trino baseline through the identical
  tie-stable hash path, and an accepted gold-Delta materialization path
  (direct MinIO `httpfs`/`delta` read -- no exported CSV fallback).
- In a supervised maintenance window (2026-07-11), 6 of 7 paired workloads
  (W01, W03-W07) came back **bit-for-bit identical** between DuckDB and
  Trino. The 7th (W02) matched within a documented, scoped 12-significant-figure
  tolerance applied only to DECIMAL/DOUBLE-typed metrics (root cause: a
  `2.0*` literal is `DECIMAL` in Trino, `DOUBLE` in DuckDB -- max observed
  divergence 2.15e-16, ~8 orders of magnitude below any real metric
  difference). W08 was unpaired only because Trino's own
  `main.gold_powerbi.v_economy_round` view is broken upstream (tracked
  separately) -- DuckDB's W08 semantic-contract path is independently 7/7
  correct.
- A real in-container `/health?external_checks=true` run reported
  `status=pass` end to end (connectivity, provider, registry, and semantic
  contract all pass), a governed `/query` round-trip returned a real metric
  value, and peak container RSS (1220 MiB) stayed comfortably under the
  1536m limit with no OOM-kill.
- Net verdict: **DuckDB is value-equivalent to Trino where Trino works, and
  more correct than Trino where Trino is broken.**

**What did NOT change:**

- `deploy/docker-compose.yml`'s compose DEFAULT is now `agent-duckdb`; the
  Trino path (`agent` + `trino` services) is preserved, unmodified, behind
  explicit `--profile trino` -- this is a rollback path, not a deprecated
  one. `TrinoQueryClient` is not deleted; Trino/HMS decommissioning is a
  separate, not-yet-started concern.
- The Python `Settings` engine default (`settings.py`, `engine: Literal[...] =
  "trino"`) is **unchanged**, and the "Production Profile Gate" enforcement
  below is **unchanged** -- `accepted_non_trino_profile` still defaults to
  `false`. Promoting DuckDB to that application-level production gate is the
  separate, still-gated follow-up, blocked on ICM environment
  provisioning (the ICM harness shells `python -m cs2_analytics_agent` with
  no engine override and would either silently inherit DuckDB or gate-fail
  if the settings default flipped before ICM is ready for it).

## Production Profile Gate

### Overview

DuckDB and ClickHouse **cannot be selected as production query profiles** without
explicit accepted-parity and mapping evidence. This constraint is enforced by the
application at two layers:

1. **Settings construction**: `Settings._validate_non_trino_engine_in_production`
   raises `ValueError` at startup if `engine != "trino"` in staging/production and
   the accepted-profile gate is not configured. The deployment is rejected before
   any query executes.

2. **Runtime client creation**: `create_query_engine_client` refuses to construct
   a non-Trino client for a production environment lacking accepted evidence,
   raising `QueryEngineConfigurationError`.

3. **Operational health**: `_query_engine_health` in `operations.py` reports
   `status=fail` for ungated non-Trino engines in production before any external
   check runs, so `/health` surfaces the misconfiguration immediately.

Local and test environments are never blocked — benchmark scripts, local
development, and unit tests can freely use DuckDB and ClickHouse.

### How To Use Non-Trino Engines Locally / As Benchmarks

Set `CS2_AGENT_QUERY_ENGINE__ENGINE=duckdb` (or `clickhouse`) in your local `.env`.
The agent will use the non-Trino client with no further configuration required.
Benchmark scripts under `scripts/benchmarks/` are not affected by the gate.

### How To Promote A Non-Trino Engine To An Accepted Production Profile

Two conditions must both be met and set in the deployment configuration:

1. **`accepted_non_trino_profile=True`**
   (`CS2_AGENT_QUERY_ENGINE__ACCEPTED_NON_TRINO_PROFILE=true`)

   This is a deployment author's explicit acknowledgement that the engine has
   completed and passed the requirements below.

2. **`non_trino_mapping_manifest=<absolute-path>`**
   (`CS2_AGENT_QUERY_ENGINE__NON_TRINO_MAPPING_MANIFEST=/path/to/manifest.json`)

   A file documenting the approved source-surface mapping for the engine. It must
   exist on the deployment host. Its contents are not parsed by the gate — the
   presence of a non-None path combined with the boolean flag is the gate signal.

### Required Evidence Before Setting `accepted_non_trino_profile=True`

The following evidence must exist and be recorded in the mapping manifest before
a non-Trino engine is promoted to a production profile:

| Requirement (for each engine: DuckDB and ClickHouse) |
| --- |
| Full W01-W08 governed-query parity run |
| Accepted source-surface mapping (all required views) |
| W08 semantic contract pass |
| Row count and result hash parity with Trino baseline |
| Parameter handling verified for compiler-produced SQL |

**DuckDB status update (2026-07-11):** The first four evidence rows are now
satisfied for DuckDB -- see "DuckDB Acceptance Update" above and
`docs/reports/duckdb_governed_parity.md`. This table describes the
`accepted_non_trino_profile` **application-level production gate**, which is
a distinct decision from the compose deployment default flipped at the epic's
closeout: `accepted_non_trino_profile` remains `False` by design, pending a
separate follow-up (blocked on ICM environment provisioning). Do not set it to
`True` until that follow-up closes.

Until these tasks are completed, `accepted_non_trino_profile` must remain `False`
(the default) in all staging and production deployments.
