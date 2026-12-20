# Gold-Only Migration And Restore

Status: implementation asset for the gold-only migration.

This procedure moves only the approved analytical surface required by the
agent runtime. The selected target is the Trino single-node baseline
(`docs/reports/query_engine_evaluation.md`); DuckDB and ClickHouse mappings
remain separate follow-up work.

## Scope

Restore exactly these logical surfaces into Trino catalog `main`:

| Surface | Target purpose |
| --- | --- |
| `main.gold` | Approved gold analytical tables needed by curated views |
| `main.evidence_views` | Curated governed metric inputs |
| `main.gold_powerbi` | PowerBI/semantic-contract views and metadata |

Do not copy, mount, or register bronze or silver data. Do not point
`CS2_GOLD_ROOT` at a full lake root.

## Required W01-W08 Inputs

The restored target must expose these source surfaces:

| Workload | Surface |
| --- | --- |
| W01 | `main.evidence_views.v_player_opening_metrics` |
| W02 | `main.evidence_views.v_player_utility_metrics` |
| W03 | `main.evidence_views.v_player_trading_metrics` |
| W04/W07 | `main.evidence_views.v_team_round_combat` |
| W05 | `main.gold_powerbi.v_objective_events` |
| W06 | `main.evidence_views.v_player_sniping_metrics` |
| W08 | `main.gold_powerbi.v_semantic_contract_validation_summary` |

`main.evidence_views` and `main.gold_powerbi` objects may be restored as views
only when their definitions reference the approved gold-only target surface.
Any view definition that references bronze or silver is a blocker. Materialize
that object to gold-only Parquet before export instead of preserving the
bronze/silver dependency.

## Source Export

1. Choose a source Trino catalog that already contains the accepted W01-W08
   analytical surface.
2. Export object inventory and DDL for only `gold`, `evidence_views`, and
   `gold_powerbi`:

```powershell
trino --server <source-trino-url> --catalog main --execute `
  "SELECT table_schema, table_name, table_type FROM main.information_schema.tables WHERE table_schema IN ('gold','evidence_views','gold_powerbi') ORDER BY table_schema, table_name" `
  --output-format CSV > artifacts\migration\gold_only_source_inventory.csv
```

3. For every approved table or view, save source DDL with `SHOW CREATE TABLE`
   or `SHOW CREATE VIEW`. Keep table DDL and view DDL in separate files so
   target tables are created before dependent views.
4. Reject the export if any saved DDL references bronze or silver:

```powershell
Select-String -Path artifacts\migration\*.sql -Pattern '\b(bronze|silver)\b'
```

5. Copy only the approved data files for `main.gold`, curated
   `main.evidence_views`, and `main.gold_powerbi` into the snapshot directory
   that will become `CS2_GOLD_ROOT`. Keep the target layout stable:

```text
<CS2_GOLD_ROOT>\main\gold\...
<CS2_GOLD_ROOT>\main\evidence_views\...
<CS2_GOLD_ROOT>\main\gold_powerbi\...
```

6. Record the observed snapshot footprint:

```powershell
.venv\Scripts\python scripts\migration\gold_only_restore_validation.py `
  --gold-root <CS2_GOLD_ROOT> `
  --output-dir artifacts\migration\gold_only_restore_preflight `
  --fail-on-blockers
```

The footprint in `gold_only_restore_manifest.json` is operational context only.
It is not a 4 GB versus 8 GB simulation gate.

## Target Restore

1. Stop the VPS runtime or keep the agent disabled while restoring metadata.
2. Copy the approved snapshot to the path configured as `CS2_GOLD_ROOT` in
   `deploy/.env`. The compose runtime mounts it read-only at `/data/cs2-gold`.
3. Keep Trino state under `TRINO_DATA_ROOT`; the file metastore catalog in
   `deploy/trino/etc/catalog/main.properties` stores metadata at
   `file:///data/trino/metastore`.
4. Create target schemas with explicit locations:

```sql
CREATE SCHEMA IF NOT EXISTS main.gold
WITH (location = 'file:///data/cs2-gold/main/gold');

CREATE SCHEMA IF NOT EXISTS main.evidence_views
WITH (location = 'file:///data/cs2-gold/main/evidence_views');

CREATE SCHEMA IF NOT EXISTS main.gold_powerbi
WITH (location = 'file:///data/cs2-gold/main/gold_powerbi');
```

5. Replay only approved table DDL, rewritten so every table location points
   under `file:///data/cs2-gold/main/<schema>/...`. Use external Parquet table
   definitions or the selected-engine equivalent. Do not create any object that
   points outside `/data/cs2-gold`.
6. Replay approved view DDL after tables exist. View definitions must resolve
   only to `main.gold`, `main.evidence_views`, or `main.gold_powerbi`.
7. Start the runtime:

```powershell
docker compose --env-file deploy\.env -f deploy\docker-compose.yml --profile trino up -d --build
docker compose --env-file deploy\.env -f deploy\docker-compose.yml --profile trino ps
```

## Restore Validation

Generate the validation SQL bundle:

```powershell
.venv\Scripts\python scripts\migration\gold_only_restore_validation.py `
  --gold-root <CS2_GOLD_ROOT> `
  --output-dir artifacts\migration\gold_only_restore_validation `
  --fail-on-blockers
```

Run `restore_validation.sql` against the target Trino service. The SQL checks:

- target schemas for `main.gold`, `main.evidence_views`, and
  `main.gold_powerbi`;
- W01-W08 surface availability;
- row counts for every W01-W08 input surface;
- `match_date` ranges for W01-W07 inputs;
- W08 semantic-contract rows and failed-row count;
- restored view definitions that still reference bronze or silver.

Then verify the application health and semantic-contract path from the agent:

```powershell
docker compose --env-file deploy\.env -f deploy\docker-compose.yml --profile trino exec agent `
  python -c "from cs2_analytics_agent.query_engine import create_query_engine_executor; from cs2_analytics_agent.settings import Settings; print(create_query_engine_executor(Settings().query_engine).check_health().model_dump_json(indent=2))"
```

Acceptance requires `semantic_contract_status` to be `pass`. Record the row
counts, date ranges, semantic-contract result, Trino query IDs, and the
generated `gold_only_restore_manifest.json` with deployment evidence.

## Rollback And Re-Sync

This procedure does not automate destructive cutovers.

For rollback:

1. Stop the agent and Trino services.
2. Restore the previous `CS2_GOLD_ROOT` directory or point `deploy/.env` back to
   the previous immutable snapshot.
3. Restore the matching `TRINO_DATA_ROOT` file-metastore backup, or recreate
   schemas/tables/views by replaying the previous approved DDL bundle.
4. Start Trino, then the agent, and rerun restore validation plus application
   health.

For re-sync:

1. Create a new immutable gold-only snapshot from the source.
2. Run the preflight helper against the new snapshot.
3. Replay metadata into a fresh or stopped target metastore.
4. Switch `CS2_GOLD_ROOT` only after validation passes.
5. Keep the previous snapshot and DDL bundle until the new restore has passed
   W01-W08 surface availability, row-count/date-range checks, and W08 semantic
   contract validation.

If validation fails, keep the runtime on the last known-good snapshot and record the
failed surface, row count/date-range mismatch, or
semantic-contract failure.
