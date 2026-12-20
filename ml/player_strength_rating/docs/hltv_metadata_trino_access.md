# HLTV metadata access from Trino

> **Retired access path.** The Trino `neondb` catalog and its smoke query
> (`sql/hltv_access_smoke.sql`) were removed with the rest of Trino. Read the Postgres
> tables through `cs_platform_common.platform_pg`.
> The "As-of boundary policy" section below still governs every as-of join.

Makes the HLTV metadata tables in Postgres queryable from Trino so the player-strength
expected-value model can join them **as-of** to `main.gold.*`. Read-only context only.

## Decision: Option A — Trino PostgreSQL connector (not lake ingest)

Chosen a Trino `postgresql` connector catalog (`neondb`) over ingesting the tables into the
lake (`main`/Delta). Rationale:
- **Cost / ops**: zero pipeline; one catalog file + two env vars. Lake ingest would add a
  dbt/Airflow model, a schedule, and storage to maintain.
- **Freshness**: live reads — the catalog always reflects current Postgres (counts already
  tick up between reads). No staleness window.
- **Leakage-safety**: identical either way — leakage is controlled by the *as-of* predicate,
  not by where the bytes live. See "As-of boundary policy" below for the required `<` vs `<=` rules.
- **Scale**: these are small reference tables (4.6k / 2.8k / 9.2k / 91.7k rows); connector
  pushdown is fine. Revisit lake ingest only if we need offline reproducibility or to
  decouple ranking builds from Postgres availability.

## Connection (infra — lives in the CS_data_pipeline repo, not this one)

- Catalog file: `CS_data_pipeline/trino/catalog/neondb.properties`
  ```
  connector.name=postgresql
  connection-url=jdbc:postgresql://postgres:5432/neondb
  connection-user=${ENV:NEONDB_USER}
  connection-password=${ENV:NEONDB_PASSWORD}
  ```
- Credentials are injected via env, never hardcoded: `NEONDB_USER` / `NEONDB_PASSWORD` are
  passed to the `trino` service in `CS_data_pipeline/docker-compose.yaml` (`environment:`)
  and resolved from `CS_data_pipeline/.env`.
- Target is the **local docker Postgres** (`esports-postgres-1`, db `neondb`, schema
  `hltv_metadata_bronze`), reachable from the Trino container as host `postgres:5432` on the
  `esports_default` network. NOT cloud Neon.
- **Applying a catalog/env change requires a compose recreate, not a restart** (a plain
  `docker restart` keeps the old env). Use:
  ```
  docker compose -f CS_data_pipeline/docker-compose.yaml --env-file CS_data_pipeline/.env \
    up -d --no-deps --force-recreate trino
  ```

## Relation names

| Purpose | Trino relation |
|---|---|
| Team ranking as-of | `neondb.hltv_metadata_bronze.fact_team_rankings` |
| Player metric snapshot (sanity) | `neondb.hltv_metadata_bronze.fact_player_metrics_snapshot` |
| HLTV per-match rating (calibration-only) | `neondb.hltv_metadata_bronze.player_match_performances` |
| HLTV per-map rating (calibration-only) | `neondb.hltv_metadata_bronze.player_map_performances` |

## Cast contract (REQUIRED)

Gold HLTV team ids (`player_team_hltv_id`, `team1_hltv_id`, `team2_hltv_id`) and neondb
HLTV team ids (`hltv_team_id`) are both **INTEGER** today. The `CAST(... AS INTEGER)` in
the SQL is therefore an idempotent no-op at present — it would only matter if gold ids are
later widened to BIGINT (a schema change that would cause a type-mismatch at plan time
without the cast). Keep the cast as a defensive guard; do not remove it.

Always pre-cast in a CTE so the cast is applied once and reused:

```sql
-- Preferred: pre-cast in the CTE (matches the runnable smoke SQL)
WITH g AS (
    SELECT DISTINCT match_id, match_date,
           CAST(player_team_hltv_id AS INTEGER) AS team_hltv_id
    FROM main.gold.gold_match_player_summary
    WHERE player_team_hltv_id IS NOT NULL
)
... ON r.hltv_team_id = g.team_hltv_id
```

An inline cast on the join key (`ON r.hltv_team_id = CAST(g.player_team_hltv_id AS INTEGER)`) is
also valid and equivalent; the CTE form is preferred so the cast is not repeated per join.
A missing cast (either form) throws a type-mismatch at plan time.

## As-of boundary policy (REQUIRED for the as-of features)

We only have `match_date` (a DATE), not a match start time. HLTV snapshots are also dated,
with no published intra-day timestamp. We therefore **cannot prove** that a same-day HLTV
snapshot was captured before the match started.

- **Feature joins (training / inference) MUST use strict `<`:**
  ```sql
  AND r.snapshot_date < g.match_date   -- leakage-safe: no same-day snapshot
  ```
- **`<=` (same-day inclusive) is permissible only for calibration / sanity checks**, never for
  features. Using `<=` for features would be leakage if any same-day snapshot was published
  after the match.
- To allow `<=` in a feature context, you would need proven pre-match HLTV publish timing,
  which we do not currently assert.

## Verification (2026-06-05, all green)

- `SHOW CATALOGS` → `main`, `neondb`, `system`.
- Counts via Trino: fact_team_rankings 4602, fact_player_metrics_snapshot 2800,
  player_match_performances 9210, player_map_performances 91739.
- As-of smoke join (since 2026-05-01, strict `<`): 2007 team-match rows, **1831 matched a
  ranking (91.2%)**; down from 1836/91.5% with `<=` — 5 rows excluded as same-day snapshots.
  Sampled rows confirm `snapshot_date < match_date`.
- The smoke query (`hltv_access_smoke.sql`) was deleted with Trino; the evidence above is historical.
