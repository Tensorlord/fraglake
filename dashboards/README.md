# Dashboards: SQL serving views over the gold lake

> **Status.** The [Evidence](https://evidence.dev/) app in this directory (pages, sources, theme and build
> scripts) is **retired** and is no longer the dashboard product. The directory stays because its SQL
> **serving views** are still in use: the analytics agent's DuckDB bootstrap loads
> `sql/evidence_views_duckdb/` (with `sql/evidence_views/` and `sql/agent_views/` alongside) at startup, and the gold CI runs
> `tests/test_gold_powerbi_duckdb_port_lake_access.py`. The planned dashboard tool is
> [Rill](https://www.rilldata.com/); it is not in this repository yet.

The serving layer of the platform. A set of DuckDB views points at the gold Delta tables on object storage
with `delta_scan`; there is no query server in between: no warehouse, no Trino, no catalog service. The
analytics agent reads these views, and the same definitions fed the (now retired) Evidence pages and the
Power BI views, because all of them share one set of "serving" definitions on top of gold.

## Where it sits

```mermaid
flowchart LR
    G[(Gold Delta tables<br/>on object storage)] -->|delta_scan| V[Serving views<br/>22 evidence_views + gold leaf views]
    V --> AG[Analytics agent views<br/>agent.agent_*]
    V --> PB[Power BI views<br/>gold_powerbi_*]
    V -.-> EV[Evidence app<br/>retired]
    V -.-> RILL[Rill<br/>planned]
```

Upstream: [gold](../gold/README.md), built from [silver](../silver/README.md). Overview:
[data lakehouse](../docs/components/data-lakehouse.md).

## How it works

1. **One SQL source of truth for the serving views.** [`sql/evidence_views_duckdb/`](sql/evidence_views_duckdb/)
   holds the DuckDB definitions: leaf views over the gold Delta tables (`gold/`), the 22 `evidence_views`
   (per-player and per-team metrics such as opening duels, clutches, economy, trading, utility, role
   fingerprints), the agent views, and the Power BI family. `bootstrap_manifest.json` lists them in
   dependency order.
2. **The agent replays the manifest at startup.** The analytics agent's DuckDB bootstrap opens a connection
   with `httpfs` and `delta`, creates the object-storage secret and replays `bootstrap_manifest.json` (and the
   views under `sql/agent_views/`), so its source views exist in memory without a persisted database file.
   The retired Evidence build did the same through [`scripts/build-duckdb-main.mjs`](scripts/build-duckdb-main.mjs),
   which wrote a generated `duckdb_main.db`; secrets are connection-scoped and never stored in a database file.
3. **Views are lazy.** Nothing is snapshotted. Data is read from the lake at query time, so a consumer is as
   fresh as the last gold build.
4. **A shared filter grain.** Role-level consumers share one view,
   `v_role_player_filter_contract`, with the grain `match_date, event_name, map_name, team_hltv_id,
   player_hltv_id, player_side, half_number, buy_type`. Where a team has no stable HLTV id the contract uses a
   negative transient team id so the row stays filterable without colliding with real ids. Metrics that need
   silver-level detail (true pathing, exact time alive) are documented as unavailable from the gold-backed v1
   contract. See [`docs/role_dashboard_contract.md`](docs/role_dashboard_contract.md).

### Design choices

- **DuckDB-native serving.** The gold build already depends on DuckDB and `delta_scan`; serving needs no
  second engine. The serving layer was originally Trino over a Hive Metastore; it was retired once the
  views had been ported (the Trino-dialect originals remain in `sql/evidence_views/` as read-only reference,
  and a test regenerates the DuckDB port from them and fails on any drift).
- **Rendering contract preserved.** The views expose native `DATE` and `TIMESTAMP` columns; the retired
  Evidence query files cast display columns to `VARCHAR` at the serving edge, because Evidence input
  components were built against string values.
- **Generated, not hand-edited.** The DuckDB ports of the Trino-dialect and Power BI views are produced by
  `scripts/evidence_views_duckdb_port.py` and `scripts/gold_powerbi_duckdb_port.py`.
- **Credentials from the shared contract.** The five `OVH_S3_*` variables (endpoint, access key id, secret,
  bucket, region) are all required and have no defaults; a missing one fails the bootstrap naming the variable.

## Directory structure

```
dashboards/
  sql/
    evidence_views_duckdb/  # SSOT DuckDB views, bootstrap_manifest.json (current, loaded by the agent)
    evidence_views/         # Trino-dialect originals, read-only reference (legacy)
    agent_views/            # views exposed to the analytics agent
  scripts/                  # view port generators (Python); Evidence build scripts (retired)
  tests/                    # pytest guards: port sync, bootstrap, lake-access wiring
  docs/                     # role dashboard data contract
  pages/, sources/, theme/, evidence.config.yaml, package.json   # retired Evidence app
```

## Testing

Needs the five `OVH_S3_*` variables only for the retired Evidence build; the Python guards need no network
(fake environment).

```bash
# Python guards for the SQL ports and the bootstrap.
# Install the shared package first: python -m pip install -e ../common[duckdb]
cd dashboards
python -m pytest tests -q
```

Continuous integration runs only the lake-access test of the Power BI port generator
(`tests/test_gold_powerbi_duckdb_port_lake_access.py`). At the time of writing the port sync-guard
(`test_evidence_views_duckdb_sync.py`) and the rank as-of fixture tests fail on the current tree, i.e. some
ported views have drifted from their generator or fixtures; treat them as known failures until fixed.

## Evidence app (retired) and Rill (planned)

The Evidence app (pages, sources, theme and build scripts, pinned in `package.json`) is retired and is not a
supported dashboard path. It is kept in this directory only because the serving views above are still used.
[Rill](https://www.rilldata.com/) is the planned dashboard tool; it is not in this repository yet.

## Legacy and caveats

- `sql/evidence_views/` (Trino dialect) and the Trino datasource it served are retired as a query path; the
  files remain as the reference the DuckDB port is generated from.
- The leaf views currently point at the frozen legacy `gold` marts (`warehouse/gold/`), not at gold_v2.
  Moving the serving views to gold_v2 is a migration still ahead (see [gold](../gold/README.md)).
- The SSOT view SQL carries one literal bucket name that the bootstrap rewrites only for an older name, so the
  bucket variable must match the literal until the rewrite is repointed.

## More documentation

[`docs/role_dashboard_contract.md`](docs/role_dashboard_contract.md), [data model](../docs/data-model.md),
[gold semantic contracts](../gold/pipeline/POWERBI_SEMANTIC_CONTRACTS.md).
