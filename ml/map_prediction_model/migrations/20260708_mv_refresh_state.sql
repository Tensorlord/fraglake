-- =============================================================================
-- Neon migration: mv_refresh_state — HWM tracking table for the v2 inference
-- materialized-view refresh gate.
-- -----------------------------------------------------------------------------
-- Scope:
--   Creates a single-row state table used by the new Airflow DAG
--   `cs2_v2_inference_mv_refresh` (pipeline/dags/cs2_v2_inference_mv_refresh.py)
--   to persist the source high-water-mark (max `updated_at` across
--   hltv_metadata_bronze.dim_matches and hltv_metadata_bronze.fact_match_veto_process)
--   as of the last successful call to
--   hltv_ml.f_refresh_v2_inference_materialized_views(). The refresh DAG's
--   `should_refresh` gate compares the current source HWM against this stored
--   value to decide whether a refresh is actually needed (skips a full 5-MV
--   recompute when nothing changed since the last run).
--
--   No seed row is required here — a missing/NULL `last_refreshed_source_hwm`
--   is treated by the gate as "always refresh" (first-run / not-yet-initialized
--   case), so this table intentionally starts empty. See the deploy note below
--   for the one-time manual seed this repo's rollout actually uses instead.
--
-- Design: additive-only DDL (`CREATE TABLE IF NOT EXISTS`), no dependency on
-- the MVs or the refresh function — safe to apply independently of Phase 1/2
-- DAG changes, in either order.
--
-- ---------------------------------------------------------------------------
-- DEPLOY NOTES (human deploy steps, not executed by this migration):
--   1. Apply this migration against the live DB (e.g.
--      `docker exec -i esports-postgres-1 psql -U airflow -d cs_platform < 20260708_mv_refresh_state.sql`,
--      matching the precedent of the two prior hltv_ml migrations).
--   2. Seed the single row with the current source HWM at deploy time (plan
--      §7.1) so the new DAG's first triggered run doesn't immediately re-do a
--      redundant full 5-MV refresh. The seed COMPUTES the HWM at deploy time
--      (GREATEST of the two source tables' MAX(updated_at)) rather than
--      hardcoding a timestamp, so it stays correct even if the deploy slips
--      past the next matches run and new rows land in the interim. This
--      requires the 2026-07-08 manual close-out refresh (plan §7.1) to have
--      already run against exactly these rows — for reference, that HWM was
--      ~2026-07-08 08:20:39.009465 when captured this session.
--        INSERT INTO hltv_ml.mv_refresh_state
--          (key, last_refreshed_source_hwm, last_refreshed_at)
--        VALUES
--          ('v2_inference_mvs',
--           GREATEST(
--             (SELECT MAX(updated_at) FROM hltv_metadata_bronze.dim_matches),
--             (SELECT MAX(updated_at) FROM hltv_metadata_bronze.fact_match_veto_process)
--           ),
--           now())
--        ON CONFLICT (key) DO UPDATE SET
--          last_refreshed_source_hwm = EXCLUDED.last_refreshed_source_hwm,
--          last_refreshed_at = EXCLUDED.last_refreshed_at;
--   3. Unpause `cs2_v2_inference_mv_refresh` in Airflow.
--
--   GOTCHA — cross-role privileges: if step 1 is applied as role `airflow`
--   (per the precedent above), the new table is owned by `airflow`. The
--   refresh DAG's compute_hwm/write_hwm tasks connect via the
--   `platform_pg` Airflow connection, which authenticates as
--   `cs_platform_owner`, not `airflow`. Live-verified this session (read-only):
--   `cs_platform_owner` already holds MAINTAIN + full DML privileges on all 5
--   `hltv_ml` MVs (via an ad hoc GRANT ALL applied out-of-band, not captured
--   in any tracked migration — `has_table_privilege('cs_platform_owner', ...,
--   'MAINTAIN')` = true for all 5), which is why the plan's existing
--   `platform_pg` conn_id works for `refresh_mvs` without any new
--   Airflow connection. But `hltv_ml.mv_refresh_state` is a brand-new object
--   with no such ad hoc grant yet, and this schema has no
--   `ALTER DEFAULT PRIVILEGES` entry that would auto-grant `cs_platform_owner`
--   anything on tables newly created by `airflow` (checked live: `\ddp
--   hltv_ml.*` returns 0 default-ACL rows for that owner/type combination).
--   So after step 1, also run:
--        GRANT SELECT, INSERT, UPDATE ON hltv_ml.mv_refresh_state TO cs_platform_owner;
--   before step 3 (unpausing), or `compute_hwm`/`write_hwm` will fail with a
--   permission-denied error on first run. (Not baked into the DDL below to
--   keep this migration exactly matching the plan's §3.1 table definition.)
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE TABLE IF NOT EXISTS hltv_ml.mv_refresh_state (
    key                      text PRIMARY KEY DEFAULT 'v2_inference_mvs',
    last_refreshed_source_hwm timestamptz,
    last_refreshed_at         timestamptz
);

COMMIT;
