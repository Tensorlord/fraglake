# deploy_local_postgres.ps1
# Deploy the hltv_ml view/function/MV stack to the local Docker Postgres
# (esports-postgres-1, port 5433, database cs_platform) and populate MVs.
#
# Prerequisites:
#   - Docker container esports-postgres-1 is running
#   - Roles cs_platform_owner and map_model_infer_ro exist (see ROLE SETUP section below)
#   - bronze tables (hltv_metadata_bronze.*) are populated locally
#
# Usage:
#   From repo root:
#     pwsh map_prediction_model/scripts/deploy_local_postgres.ps1
#   Or with explicit options:
#     pwsh map_prediction_model/scripts/deploy_local_postgres.ps1 -SkipRoleSetup -SkipMvRefresh
#
# Role passwords (role setup only) come from -OwnerPassword / -InferPassword or
# the environment variables CS_RANKING_PG_PASSWORD / MAP_MODEL_INFER_PG_PASSWORD.
# There are no defaults: role setup stops if either is missing.

param(
    [switch]$SkipRoleSetup,
    [switch]$SkipMvRefresh,
    [switch]$DryRun,
    [string]$OwnerPassword = $env:CS_RANKING_PG_PASSWORD,
    [string]$InferPassword = $env:MAP_MODEL_INFER_PG_PASSWORD
)

$ErrorActionPreference = 'Stop'

if (-not $SkipRoleSetup) {
    if ([string]::IsNullOrEmpty($OwnerPassword)) {
        throw 'Role setup needs the neondb_owner password: pass -OwnerPassword or set CS_RANKING_PG_PASSWORD (or use -SkipRoleSetup).'
    }
    if ([string]::IsNullOrEmpty($InferPassword)) {
        throw 'Role setup needs the map_model_infer_ro password: pass -InferPassword or set MAP_MODEL_INFER_PG_PASSWORD (or use -SkipRoleSetup).'
    }
}
$OwnerPasswordSql = "$OwnerPassword".Replace("'", "''")
$InferPasswordSql = "$InferPassword".Replace("'", "''")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
$CONTAINER   = 'esports-postgres-1'
$PG_USER     = 'airflow'
$PG_DB       = 'cs_platform'
$PG_HOST     = '127.0.0.1'
$PG_PORT     = '5433'

# Paths relative to repo root
# Note: Join-Path with 3+ positional args requires PS 7+.
# Use nested calls for PS 5.1 compatibility.
$REPO_ROOT  = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$MPM_DIR    = Join-Path $REPO_ROOT 'map_prediction_model'
$MIG_DIR    = Join-Path $MPM_DIR   'migrations'
$SQL_01     = Join-Path $MPM_DIR '01_feature_helpers.sql'
$SQL_02     = Join-Path $MPM_DIR '02_map1_training_features.sql'
$SQL_03     = Join-Path $MPM_DIR '03_upcoming_match_scoring_function.sql'
$SQL_04     = Join-Path $MPM_DIR '04_map_targets_training_features.sql'
$SQL_05     = Join-Path $MPM_DIR '05_map_prediction_scoring_function_alias.sql'
$MIG_MV     = Join-Path $MIG_DIR '20260417_materialize_v2_inference_sources.sql'
$MIG_SF     = Join-Path $MIG_DIR '20260417_replace_v2_scoring_functions.sql'
$MIG_POOL   = Join-Path $MIG_DIR '20260531_v2_pool_versioning.sql'
$MIG_HIST   = Join-Path $MIG_DIR '20260601_materialize_v2_history_sources.sql'
$MIG_PRIORS = Join-Path $MIG_DIR '20260709_v2_global_priors_asof_running.sql'
$MIG_TFRAME = Join-Path $MIG_DIR '20260709_v2_training_feature_frame_mv.sql'

function Invoke-Psql {
    param([string]$Sql, [string]$Label)
    if ($DryRun) {
        Write-Host "[DRY-RUN] $Label"
        return
    }
    Write-Host "==> $Label"
    # Write SQL to a temp file in the container to avoid shell quoting issues
    $TmpPath = "/tmp/psql_inline_$(Get-Random).sql"
    # $Sql is written into a temp local file, then docker cp'd in
    $LocalTmp = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllText($LocalTmp, $Sql, [System.Text.Encoding]::UTF8)
    docker cp $LocalTmp "${CONTAINER}:${TmpPath}" | Out-Null
    Remove-Item $LocalTmp -Force
    docker exec $CONTAINER psql -U $PG_USER -d $PG_DB -f $TmpPath
    if ($LASTEXITCODE -ne 0) { throw "psql failed for: $Label" }
    docker exec $CONTAINER rm -f $TmpPath | Out-Null
}

function Invoke-PsqlFile {
    param([string]$FilePath, [string]$Label)
    if (-not (Test-Path $FilePath)) {
        Write-Warning "File not found (skipping): $FilePath"
        return
    }
    if ($DryRun) {
        Write-Host "[DRY-RUN] $Label <- $FilePath"
        return
    }
    Write-Host "==> $Label"
    # Copy file into container and execute
    $ContainerPath = "/tmp/deploy_$(Split-Path -Leaf $FilePath)"
    docker cp $FilePath "${CONTAINER}:${ContainerPath}"
    docker exec $CONTAINER psql -U $PG_USER -d $PG_DB -f $ContainerPath
    if ($LASTEXITCODE -ne 0) { throw "psql file failed for: $Label" }
    docker exec $CONTAINER rm -f $ContainerPath
}

Write-Host ""
Write-Host "=========================================================="
Write-Host " deploy_local_postgres.ps1"
Write-Host " Target: $CONTAINER / $PG_DB"
Write-Host "=========================================================="

# ---------------------------------------------------------------------------
# STEP 1: Role setup
# ---------------------------------------------------------------------------
if (-not $SkipRoleSetup) {
    Write-Host ""
    Write-Host "--- STEP 1: Role setup ---"

    # Set the configured passwords for cs_platform_owner and create map_model_infer_ro
    Invoke-Psql "ALTER ROLE cs_platform_owner WITH LOGIN PASSWORD '$OwnerPasswordSql';" `
        "Set cs_platform_owner password"

    Invoke-Psql @"
DO `$`$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'map_model_infer_ro') THEN
    CREATE ROLE map_model_infer_ro WITH LOGIN PASSWORD '$InferPasswordSql';
  ELSE
    ALTER ROLE map_model_infer_ro WITH LOGIN PASSWORD '$InferPasswordSql';
  END IF;
END
`$`$;
"@ "Ensure map_model_infer_ro exists with password"

    Invoke-Psql "GRANT CONNECT ON DATABASE cs_platform TO cs_platform_owner, map_model_infer_ro;" `
        "Grant CONNECT to roles"

    Invoke-Psql "GRANT USAGE ON SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
        "Grant USAGE on hltv_ml schema"

    Invoke-Psql "GRANT ALL ON ALL TABLES IN SCHEMA hltv_ml TO cs_platform_owner;" `
        "Grant ALL on hltv_ml tables to cs_platform_owner"

    Invoke-Psql "GRANT SELECT ON ALL TABLES IN SCHEMA hltv_ml TO map_model_infer_ro;" `
        "Grant SELECT on hltv_ml tables to map_model_infer_ro"

    Invoke-Psql "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
        "Grant EXECUTE on hltv_ml functions"

    Invoke-Psql "GRANT USAGE ON SCHEMA hltv_metadata_bronze TO cs_platform_owner, map_model_infer_ro;" `
        "Grant USAGE on hltv_metadata_bronze"

    Invoke-Psql "GRANT SELECT ON ALL TABLES IN SCHEMA hltv_metadata_bronze TO cs_platform_owner, map_model_infer_ro;" `
        "Grant SELECT on hltv_metadata_bronze tables"
}

# ---------------------------------------------------------------------------
# STEP 2: Deploy pool-versioning migration (prerequisite for 01_feature_helpers)
# ---------------------------------------------------------------------------
# 20260531_v2_pool_versioning.sql creates hltv_ml.map_pool_version_history and
# seeds it.  01_feature_helpers.sql (STEP 3) reads that table in
# v_map_prediction_v2_active_map_pool, so this migration MUST run first.
Write-Host ""
Write-Host "--- STEP 2: Pool-versioning migration (prerequisite for view stack) ---"
Write-Host "(20260531_v2_pool_versioning.sql creates map_pool_version_history + seeds pool)"

Invoke-PsqlFile $MIG_POOL "20260531_v2_pool_versioning.sql (map_pool_version_history + as-of function)"

# ---------------------------------------------------------------------------
# STEP 3: Deploy view / function stack
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 3: Deploy view/function stack ---"
Write-Host "(Note: 01_feature_helpers.sql deploys the core hltv_ml views; depends on map_pool_version_history)"

Invoke-PsqlFile $SQL_01 "01_feature_helpers.sql (core views + v2 map pool + v2 training views)"
Invoke-PsqlFile $SQL_02 "02_map1_training_features.sql"
Invoke-PsqlFile $SQL_03 "03_upcoming_match_scoring_function.sql"
Invoke-PsqlFile $SQL_04 "04_map_targets_training_features.sql"
Invoke-PsqlFile $SQL_05 "05_map_prediction_scoring_function_alias.sql"

# ---------------------------------------------------------------------------
# STEP 4: Deploy materialized views + refresh function
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 4: Deploy materialized views + refresh function (migration) ---"
Write-Host "(20260417_materialize_v2_inference_sources.sql creates MVs and f_refresh_v2_inference_materialized_views)"

Invoke-PsqlFile $MIG_MV "20260417_materialize_v2_inference_sources.sql (MVs + refresh function)"

# ---------------------------------------------------------------------------
# STEP 4b: Re-apply grants after MV migration
# ---------------------------------------------------------------------------
# The MV migration (STEP 4) drops and recreates the two MVs.
# Grants from STEP 1 on the old objects are gone; re-apply them now.
Write-Host ""
Write-Host "--- STEP 4b: Re-apply grants after MV migration ---"

Invoke-Psql "GRANT ALL ON ALL TABLES IN SCHEMA hltv_ml TO cs_platform_owner;" `
    "Re-grant ALL on hltv_ml tables to cs_platform_owner (post-migration)"

Invoke-Psql "GRANT SELECT ON ALL TABLES IN SCHEMA hltv_ml TO map_model_infer_ro;" `
    "Re-grant SELECT on hltv_ml tables to map_model_infer_ro (post-migration)"

Invoke-Psql "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
    "Re-grant EXECUTE on hltv_ml functions (post-migration)"

# ---------------------------------------------------------------------------
# STEP 5: Deploy updated scoring functions
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 5: Deploy updated scoring functions (migration) ---"

Invoke-PsqlFile $MIG_SF "20260417_replace_v2_scoring_functions.sql (scoring function refresh)"

# ---------------------------------------------------------------------------
# STEP 5b: Re-apply grants after scoring function migration
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 5b: Re-apply grants after scoring function migration ---"

Invoke-Psql "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
    "Re-grant EXECUTE on hltv_ml functions (post-scoring-migration)"

# ---------------------------------------------------------------------------
# STEP 6: Deploy history-source materialized views
# ---------------------------------------------------------------------------
# 20260601_materialize_v2_history_sources.sql materializes the three history
# source views (team_veto_events, team_map_results, team_match_results) into
# indexed MVs and extends f_refresh_v2_inference_materialized_views() to cover
# all 5 MVs.  This migration depends on STEP 3 views existing.
Write-Host ""
Write-Host "--- STEP 6: History-source MV migration ---"
Write-Host "(20260601_materialize_v2_history_sources.sql materializes 3 history MVs + extends refresh helper)"

Invoke-PsqlFile $MIG_HIST "20260601_materialize_v2_history_sources.sql (3 history MVs + refresh helper update)"

# ---------------------------------------------------------------------------
# STEP 6b: Re-apply grants after history-source migration
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 6b: Re-apply grants after history-source migration ---"

Invoke-Psql "GRANT ALL ON ALL TABLES IN SCHEMA hltv_ml TO cs_platform_owner;" `
    "Re-grant ALL on hltv_ml tables to cs_platform_owner (post-history-migration)"

Invoke-Psql "GRANT SELECT ON ALL TABLES IN SCHEMA hltv_ml TO map_model_infer_ro;" `
    "Re-grant SELECT on hltv_ml tables to map_model_infer_ro (post-history-migration)"

Invoke-Psql "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
    "Re-grant EXECUTE on hltv_ml functions (post-history-migration)"

# ---------------------------------------------------------------------------
# STEP 6c: Global-priors as-of running-window MV migration (change D1)
# ---------------------------------------------------------------------------
# 20260709_v2_global_priors_asof_running.sql materializes
# mv_map_prediction_v2_global_priors_running (per-(best_of, candidate_map,
# match_datetime) inclusive cumulative sums/counts), extends
# f_refresh_v2_inference_materialized_views() to refresh it, and replaces
# f_v2_team_matchup_feature_frame so global_priors is an as-of lookup instead of
# an O(history) per-call re-aggregation. Depends on the opportunity MV (STEP 4).
Write-Host ""
Write-Host "--- STEP 6c: Global-priors as-of running-window migration (D1) ---"
Write-Host "(20260709_v2_global_priors_asof_running.sql adds the running-priors MV + as-of rewrite)"

Invoke-PsqlFile $MIG_PRIORS "20260709_v2_global_priors_asof_running.sql (global_priors running MV + as-of rewrite)"

# ---------------------------------------------------------------------------
# STEP 6d: Re-apply grants after global-priors migration
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 6d: Re-apply grants after global-priors migration ---"

Invoke-Psql "GRANT ALL ON ALL TABLES IN SCHEMA hltv_ml TO cs_platform_owner;" `
    "Re-grant ALL on hltv_ml tables to cs_platform_owner (post-global-priors-migration)"

Invoke-Psql "GRANT SELECT ON ALL TABLES IN SCHEMA hltv_ml TO map_model_infer_ro;" `
    "Re-grant SELECT on hltv_ml tables to map_model_infer_ro (post-global-priors-migration)"

Invoke-Psql "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
    "Re-grant EXECUTE on hltv_ml functions (post-global-priors-migration)"

# ---------------------------------------------------------------------------
# STEP 6e: Training feature-frame MV migration (change D2)
# ---------------------------------------------------------------------------
# 20260709_v2_training_feature_frame_mv.sql materializes the shared per-match
# matchup feature frame ONCE into hltv_ml.mv_map_prediction_v2_training_feature_frame,
# extends f_refresh_v2_inference_materialized_views() to refresh it LAST (after the
# global-priors running MV), and rewrites the three v2 training views
# (team_pick_unordered_v2 / team_pick_ordered_v2 / leftover_v2) to JOIN their labels
# onto that MV instead of recomputing the frame per match via a scoring wrapper.
# Depends on the frame function (STEP 6c), the running-priors MV (STEP 6c), the
# other inference MVs (STEP 4/6), and the STEP-3 training/label views.
Write-Host ""
Write-Host "--- STEP 6e: Training feature-frame MV migration (D2) ---"
Write-Host "(20260709_v2_training_feature_frame_mv.sql adds the training frame MV + rewrites 3 training views)"

Invoke-PsqlFile $MIG_TFRAME "20260709_v2_training_feature_frame_mv.sql (training feature-frame MV + view rewrites)"

# ---------------------------------------------------------------------------
# STEP 6f: Re-apply grants after training feature-frame migration
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 6f: Re-apply grants after training feature-frame migration ---"

Invoke-Psql "GRANT ALL ON ALL TABLES IN SCHEMA hltv_ml TO cs_platform_owner;" `
    "Re-grant ALL on hltv_ml tables to cs_platform_owner (post-training-frame-migration)"

Invoke-Psql "GRANT SELECT ON ALL TABLES IN SCHEMA hltv_ml TO map_model_infer_ro;" `
    "Re-grant SELECT on hltv_ml tables to map_model_infer_ro (post-training-frame-migration)"

Invoke-Psql "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA hltv_ml TO cs_platform_owner, map_model_infer_ro;" `
    "Re-grant EXECUTE on hltv_ml functions (post-training-frame-migration)"

# ---------------------------------------------------------------------------
# STEP 7: Populate materialized views
# ---------------------------------------------------------------------------
if (-not $SkipMvRefresh) {
    Write-Host ""
    Write-Host "--- STEP 7: Refresh all 7 materialized views ---"
    Write-Host "(This reads from hltv_metadata_bronze; empty result means bronze is not yet populated)"
    Write-Host "(f_refresh_v2_inference_materialized_views() refreshes all 7 MVs in dependency order;"
    Write-Host " the training feature-frame MV is refreshed LAST, after the global-priors running MV)"

    Invoke-Psql "SELECT hltv_ml.f_refresh_v2_inference_materialized_views();" `
        "Refresh all 7 MVs via f_refresh_v2_inference_materialized_views()"
}

# ---------------------------------------------------------------------------
# STEP 8: Row-count smoke check (all 5 MVs)
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "--- STEP 8: Row-count smoke check ---"
$countSql = @"
SELECT 'mv_map_prediction_v2_match_map_outcomes' AS relation, COUNT(*) AS row_count
FROM hltv_ml.mv_map_prediction_v2_match_map_outcomes
UNION ALL
SELECT 'mv_map_prediction_v2_team_map_opportunities', COUNT(*)
FROM hltv_ml.mv_map_prediction_v2_team_map_opportunities
UNION ALL
SELECT 'mv_map_prediction_team_veto_events', COUNT(*)
FROM hltv_ml.mv_map_prediction_team_veto_events
UNION ALL
SELECT 'mv_map_prediction_team_map_results', COUNT(*)
FROM hltv_ml.mv_map_prediction_team_map_results
UNION ALL
SELECT 'mv_map_prediction_team_match_results', COUNT(*)
FROM hltv_ml.mv_map_prediction_team_match_results
UNION ALL
SELECT 'mv_map_prediction_v2_global_priors_running', COUNT(*)
FROM hltv_ml.mv_map_prediction_v2_global_priors_running
UNION ALL
SELECT 'mv_map_prediction_v2_training_feature_frame', COUNT(*)
FROM hltv_ml.mv_map_prediction_v2_training_feature_frame
UNION ALL
SELECT 'v_map_prediction_v2_match_map_outcomes (live view)', COUNT(*)
FROM hltv_ml.v_map_prediction_v2_match_map_outcomes
UNION ALL
SELECT 'v_map_prediction_v2_team_map_opportunities (live view)', COUNT(*)
FROM hltv_ml.v_map_prediction_v2_team_map_opportunities;
"@

if ($DryRun) {
    Write-Host "[DRY-RUN] Row-count smoke check skipped"
} else {
    docker exec $CONTAINER psql -U $PG_USER -d $PG_DB -c $countSql
}

Write-Host ""
Write-Host "=========================================================="
Write-Host " Deploy complete."
Write-Host " Local env URLs:"
Write-Host "   MAP_MODEL_TRAIN_DB_URL=postgresql+psycopg2://cs_platform_owner:<password>@127.0.0.1:5433/cs_platform"
Write-Host "   MAP_MODEL_INFER_DB_URL=postgresql+psycopg2://map_model_infer_ro:<password>@127.0.0.1:5433/cs_platform"
Write-Host "=========================================================="
