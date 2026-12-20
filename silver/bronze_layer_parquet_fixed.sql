%sql
-- =============================================================================
-- CS2 Demo Parser Bronze Layer - Delta Lake Tables - FINAL
-- Reads from: s3://example-legacy-lake-bucket/bronze/{table_name}/
-- Architecture: Medallion with Delta Lake (ACID, Time Travel, Schema Evolution)
-- Partitioned by: match_id, map_partition, map_name
-- =============================================================================

-- Create catalogs for medallion architecture
USE CATALOG main;

-- Create schema
CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Raw event data from CS2 demo files';

USE SCHEMA bronze;

-- =============================================================================
-- BRONZE LAYER TABLES - Delta Lake Tables with S3 locations
-- Partitioned by (match_id, map_partition, map_name) - Three-level partitioning
-- S3 Structure: s3://example-legacy-lake-bucket/bronze/{table_name}/match_id=2388080/map_partition=1/map_name=ancient/
-- Delta Features: ACID transactions, time travel, schema evolution, compute independence
-- =============================================================================

-- -----------------------------------------------------------------------------
-- bomb_events - Bomb Plant/Defuse/Explosion Events
-- Updated: Three-level partitioning (match_id, map_partition, map_name)
-- S3 Structure: s3://example-legacy-lake-bucket/bronze/bomb_events/match_id=2388080/map_partition=1/map_name=ancient/
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.bomb_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/bomb_events/';


-- -----------------------------------------------------------------------------
-- damage_events - Player Damage Events
-- Updated: Three-level partitioning (match_id, map_partition, map_name)
-- S3 Structure: s3://example-legacy-lake-bucket/bronze/damage_events/match_id=2388080/map_partition=1/map_name=ancient/
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.damage_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/damage_events/';

-- -----------------------------------------------------------------------------
-- economy_events - Economy Events (Buy/Drop/Pickup)
-- Updated: Using MAP<STRING, BIGINT> for inventory_snapshot to store only items player has
-- MAP structure: ('item_id': count) - Only stores items with count > 0, no null values
-- Example: [('405', 1), ('2', 1), ('9', 1)] - Player has Kevlar, Dual Berettas, Knife
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.economy_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/economy_events/';

-- -----------------------------------------------------------------------------
-- flash_events - Flashbang Events
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.flash_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/flash_events/';

-- -----------------------------------------------------------------------------
-- grenade_events - Grenade Throw/Trajectory/Explosion Events
-- Updated: Added start_tick, end_tick, damage_ticks for complete grenade lifecycle tracking
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.grenade_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/grenade_events/';

-- -----------------------------------------------------------------------------
-- kill_events - Player Kill Events
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.kill_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/kill_events/';

-- -----------------------------------------------------------------------------
-- player_states - Player State Snapshots (Per Tick)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.player_states
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/player_states/';

-- -----------------------------------------------------------------------------
-- round_events - Round Start/End Events
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.round_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/round_events/';

-- -----------------------------------------------------------------------------
-- team_states - Team State Snapshots (Per Tick)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.team_states
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/team_states/';

-- -----------------------------------------------------------------------------
-- weapon_fire_events - Weapon Fire Events
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.weapon_fire_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/weapon_fire_events/';


CREATE TABLE IF NOT EXISTS bronze.freeze_events
USING DELTA
LOCATION 's3://example-legacy-lake-bucket/bronze/freeze_time_changed_events/';
