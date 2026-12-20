{#
  SSOT read: gold_rejected_maps_cte()
  =====================================
  Reads the materialized gold_rejected_maps_keys relation, sourced from
  silver.dq_rejected_maps — the SINGLE SOURCE OF TRUTH for quarantined maps.

  The detection LOGIC (15 source columns / 10 silver tables) lives in exactly
  ONE place: gold_pipeline/rejected_maps.py CLAN_IDENTITY_SOURCE_COLUMNS.
  The silver writer (databricks_cs_transformations) runs that logic once at
  write time and persists the result to silver.dq_rejected_maps.  Gold consumers
  (through gold_rejected_maps_keys.sql) read that small artifact instead of
  re-deriving the 15-leg UNION ALL.

  Prior art: an earlier task ported the macro off main.logs (Trino control table) to
  delta_scan.  This task collapses from re-derivation to SSOT read.

  HARD ORDERING REQUIREMENT (silver-first; no fallback):
    silver.dq_rejected_maps MUST be produced by the silver pipeline AND visible
    to Trino BEFORE any gold build that uses this macro.  There is intentionally
    NO re-derivation fallback here — if the Delta table is absent the build fails
    fast rather than quarantining nothing.  Sequence: run silver -> sync Trino
    metadata for silver.dq_rejected_maps -> run gold.

  CROSS-REPO DRIFT: the silver port (databricks_cs_transformations
    pipeline/rejected_maps_dq.py) and the canonical column set
    (gold_pipeline/rejected_maps.py CLAN_IDENTITY_SOURCE_COLUMNS) must be kept in
    sync — no shared module across repos.

  NOTE: the silver-write step (formerly the databricks_cs_transformations
    repo) is now IN this monorepo at silver/ (legacy Spark dead; live writer is
    DuckDB). silver/ and gold/ are co-located now — prefer a shared column-set
    module over manual cross-dir sync.

  Silver Delta path: the macro reads no path itself. gold_rejected_maps_keys.sql
  reads source('silver', 'dq_rejected_maps'), whose location comes from the one
  silver path of models/sources/silver.yml (bucket OVH_S3_BUCKET, required, no
  default: the shared object-storage contract, docs/development.md#configuration-and-secrets;
  env SILVER_PREFIX, default silver), so a scratch silver prefix applies here
  like for every other silver source. Silver tables live at
  <bucket>/silver/<table> (NOT warehouse/silver/; "warehouse/" is the
  gold-only prefix).

  Grain: DISTINCT (match_id, map_partition)
  The shared key model is deliberately unwindowed so every SQL reader uses the
  same complete exclusion set.

  SSOT canonical: gold_pipeline/rejected_maps.py CLAN_IDENTITY_SOURCE_COLUMNS
  (15 entries across 10 silver tables — round_events: ct/t/winner_clan_name;
  kill_events: killer/victim_clan_name; damage_events: attacker/victim_clan_name;
  flash_events: flasher/flashed_clan_name; economy_events: player_clan_name;
  grenade_events: thrower_clan_name; weapon_fire_events: shooter_clan_name;
  bomb_plant_events: player_clan_name; bomb_defuses: player_clan_name;
  bomb_pickup_drop_events: player_clan_name)
#}
{% macro gold_rejected_maps_cte() -%}
    SELECT DISTINCT rm.match_id, rm.map_partition
    FROM {{ ref('gold_rejected_maps_keys') }} AS rm
{%- endmacro %}
