-- fact_demo_processing_ops parser identity backfill + NOT NULL enforcement
-- ==================================================================================
-- One-time, idempotent migration for the hltv_metadata_bronze schema of the platform
-- database (cs_platform; on the VPS when this was written).
-- Apply with psql at deploy, before or with the first post-deploy parse run:
--   psql "postgresql://<user>@<host>:<port>/cs_platform" -v ON_ERROR_STOP=1 -f 2026-08-04_fact_demo_processing_ops_parser_identity.sql
--
-- Re-runnable by construction:
--   * ADD COLUMN IF NOT EXISTS is a no-op once the columns exist
--     (the DAG's write-time ensure adds the same columns, also nullable).
--   * Every backfill UPDATE is guarded by IS NULL, so a re-run never
--     clobbers a real parser identity recorded after the first run.
--   * ALTER COLUMN ... SET NOT NULL is a no-op when already enforced.
--   * ALTER COLUMN ... SET DEFAULT is likewise idempotent (re-states the
--     same default the fresh-install DDL in silver/postgres_schema.sql uses).
--
-- Backfill windows (verified live facts, orchestrator query 2026-08-04):
--   * 12,113 success rows created 2026-01-28..2026-06-30 were parsed by the
--     retired docker image: demoinfocs v5.2.0 at sampling 128 (parity-verified)
--     -> parser_version 'legacy-v5.2.0-s128'. Historical manifests were never
--     persisted, so no commit is recoverable -> parser_commit 'unknown'.
--   * Zero success rows 2026-07-06..2026-07-30 (broken-binary window): nothing
--     to backfill there.
--   * 3 success rows created 2026-07-31 (match 2395711) came from a scratch
--     binary whose --version reports version=test-v520-dmgeid, commit=scratch.
--   * Everything else NULL (failures, other windows) -> 'unknown'.

BEGIN;

-- (1) Nullable add -- the only way onto a 12k-row live table.
ALTER TABLE hltv_metadata_bronze.fact_demo_processing_ops
    ADD COLUMN IF NOT EXISTS parser_version text,
    ADD COLUMN IF NOT EXISTS parser_commit text;

-- (2a) Legacy docker-image successes (demoinfocs v5.2.0 @ sampling 128).
UPDATE hltv_metadata_bronze.fact_demo_processing_ops
SET parser_version = 'legacy-v5.2.0-s128',
    parser_commit = 'unknown'
WHERE parser_status = 'success'
  AND parser_version IS NULL
  AND created_at < DATE '2026-07-06';

-- (2b) Scratch-binary successes from 2026-07-31..2026-08-01 (match 2395711).
UPDATE hltv_metadata_bronze.fact_demo_processing_ops
SET parser_version = 'test-v520-dmgeid',
    parser_commit = 'scratch'
WHERE parser_status = 'success'
  AND parser_version IS NULL
  AND created_at >= DATE '2026-07-31'
  AND created_at < DATE '2026-08-02';

-- (2c) All remaining NULLs (failed parses, any other window) -> 'unknown'.
UPDATE hltv_metadata_bronze.fact_demo_processing_ops
SET parser_version = 'unknown'
WHERE parser_version IS NULL;

UPDATE hltv_metadata_bronze.fact_demo_processing_ops
SET parser_commit = 'unknown'
WHERE parser_commit IS NULL;

-- (3) Enforce NOT NULL now that no NULLs remain.
ALTER TABLE hltv_metadata_bronze.fact_demo_processing_ops
    ALTER COLUMN parser_version SET NOT NULL,
    ALTER COLUMN parser_commit SET NOT NULL;

-- (4) Parity with the fresh-install DDL (silver/postgres_schema.sql):
--     TEXT NOT NULL DEFAULT 'unknown' for both columns.
ALTER TABLE hltv_metadata_bronze.fact_demo_processing_ops
    ALTER COLUMN parser_version SET DEFAULT 'unknown',
    ALTER COLUMN parser_commit SET DEFAULT 'unknown';

COMMIT;
