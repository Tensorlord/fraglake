CREATE TABLE main.silver.match_metadata (
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  map_name STRING,
  match_key BIGINT,
  match_date_key INT,
  match_datetime TIMESTAMP,
  event_key BIGINT,
  event_name STRING,
  team1_key BIGINT,
  team2_key BIGINT,
  team1_name STRING,
  team2_name STRING,
  team1_hltv_id INT,
  team2_hltv_id INT,
  ingest_date DATE,
  transformation_timestamp TIMESTAMP,
  pipeline_version STRING,
  pipeline_environment STRING)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/match_metadata'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

-- event_id is nullable in-game event/snapshot identity. event_key/event_name are
-- tournament metadata on match_metadata and are not gameplay event identity.
CREATE TABLE main.silver.event_index (
  event_id STRING,
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  round_num INT,
  tick BIGINT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  is_bomb_planted BOOLEAN,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  event_type STRING,
  event_subtype STRING,
  source_table STRING,
  event_key BIGINT,
  event_name STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/event_index'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.player_event_states (
  event_id STRING,
  event_type STRING,
  event_subtype STRING,
  source_table STRING,
  tick BIGINT,
  game_time DOUBLE,
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  round_num INT,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  steam_id_64 BIGINT,
  player_name STRING,
  team_id INT,
  clan_name STRING,
  player_last_place_name STRING,
  position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  view_x DOUBLE,
  view_y DOUBLE,
  health INT,
  armor INT,
  armor_type STRING,
  has_helmet BOOLEAN,
  has_defuse_kit BOOLEAN,
  money INT,
  equipment_value INT,
  active_weapon STRING,
  is_alive BOOLEAN,
  is_ducking BOOLEAN,
  is_scoped BOOLEAN,
  is_walking BOOLEAN,
  is_defusing BOOLEAN,
  is_planting BOOLEAN,
  inventory STRING,
  player_hltv_id INT,
  player_canonical_name STRING,
  player_team_hltv_id INT,
  player_identity_status STRING,
  team STRING,
  event_key BIGINT,
  event_name STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/player_event_states'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.team_event_states (
  event_id STRING,
  event_type STRING,
  event_subtype STRING,
  source_table STRING,
  tick BIGINT,
  game_time DOUBLE,
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  round_num INT,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  team_id INT,
  score INT,
  money INT,
  equipment_value INT,
  clan_name STRING,
  alive_players INT,
  team STRING,
  team_hltv_id INT,
  team_canonical_name STRING,
  team_identity_status STRING,
  event_key BIGINT,
  event_name STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/team_event_states'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.event_state_availability (
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  has_event_index BOOLEAN,
  has_player_event_states BOOLEAN,
  has_team_event_states BOOLEAN,
  event_index_event_ids BIGINT,
  player_event_state_event_ids BIGINT,
  team_event_state_event_ids BIGINT,
  observed_event_ids BIGINT,
  event_index_coverage_pct DOUBLE,
  player_event_id_coverage_pct DOUBLE,
  team_event_id_coverage_pct DOUBLE,
  event_state_capture_status STRING,
  transformation_timestamp TIMESTAMP,
  source_system STRING,
  pipeline_version STRING,
  pipeline_environment STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/event_state_availability'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.bomb_defuses (
  event_id STRING,
  tick BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  event_type STRING,
  player_steam_id BIGINT,
  player_name STRING,
  player_last_place_name STRING,
  player_team STRING,
  position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  bomb_site STRING,
  bomb_site_code INT,
  is_bomb_planted BOOLEAN,
  clan_name STRING,
  round_time DOUBLE,
  plant_attempt_id STRING,
  defuse_start_tick BIGINT,
  defuse_end_tick BIGINT,
  defuse_status STRING,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  player_hltv_id INT
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/bomb_defuses'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.bomb_pickup_drop_events (
  event_id STRING,
  tick BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  event_type STRING,
  player_steam_id BIGINT,
  player_name STRING,
  player_last_place_name STRING,
  player_team STRING,
  position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  clan_name STRING,
  round_time DOUBLE,
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  player_hltv_id INT
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/bomb_pickup_drop_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')


CREATE TABLE main.silver.bomb_plant_events (
  event_id STRING,
  tick BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  event_type STRING,
  player_steam_id BIGINT,
  player_name STRING,
  player_last_place_name STRING,
  player_team STRING,
  position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  bomb_site STRING,
  bomb_site_code INT,
  clan_name STRING,
  round_time DOUBLE,
  plant_attempt_id STRING,
  plant_event_status STRING,
  bomb_plant_start_tick BIGINT,
  bomb_plant_end_tick BIGINT,
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  player_hltv_id INT
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/bomb_plant_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.kill_events (
  event_id STRING,
  tick BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  killer_steam_id BIGINT,
  killer_name STRING,
  killer_team STRING,
  killer_team_id INT,
  killer_clan_name STRING,
  killer_last_place_name STRING,
  killer_armor INT,
  killer_has_helmet BOOLEAN,
  killer_has_defuse_kit BOOLEAN,
  killer_armor_type STRING,
  killer_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  killer_view_x FLOAT,
  killer_view_y FLOAT,
  victim_steam_id BIGINT,
  victim_name STRING,
  victim_team STRING,
  victim_team_id INT,
  victim_clan_name STRING,
  victim_last_place_name STRING,
  victim_armor INT,
  victim_has_helmet BOOLEAN,
  victim_has_defuse_kit BOOLEAN,
  victim_armor_type STRING,
  victim_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  victim_view_x FLOAT,
  victim_view_y FLOAT,
  assister_steam_id BIGINT,
  assister_name STRING,
  assister_last_place_name STRING,
  weapon_type INT,
  weapon_type_id INT,
  weapon_class_id INT,
  weapon_class STRING,
  weapon STRING,
  is_headshot BOOLEAN,
  no_scope BOOLEAN,
  through_smoke BOOLEAN,
  assisted_flash BOOLEAN,
  attacker_blind BOOLEAN,
  distance DOUBLE,
  is_wallbang BOOLEAN,
  penetrated_objects INT,
  is_knife_kill BOOLEAN,
  is_suicide BOOLEAN,
  is_team_kill BOOLEAN,
  kill_type STRING,
  is_bomb_planted BOOLEAN,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  round_time DOUBLE,
  match_id BIGINT,
  map_partition BIGINT,
  killer_inventory_snapshot MAP<STRING, BIGINT>,
  killer_inventory_snapshot_name MAP<STRING, BIGINT>,
  victim_inventory_snapshot MAP<STRING, BIGINT>,
  victim_inventory_snapshot_name MAP<STRING, BIGINT>,
  match_date DATE,
  killer_hltv_id INT,
  victim_hltv_id INT,
  assister_hltv_id INT
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/kill_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.damage_events (
  event_id STRING,
  tick BIGINT,
  match_id BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  is_bomb_planted BOOLEAN,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  attacker_steam_id BIGINT,
  attacker_name STRING,
  attacker_team_id INT,
  attacker_clan_name STRING,
  attacker_last_place_name STRING,
  attacker_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  victim_steam_id BIGINT,
  victim_name STRING,
  victim_team_id INT,
  victim_clan_name STRING,
  victim_last_place_name STRING,
  victim_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  weapon_type INT,
  weapon STRING,
  weapon_class INT,
  health_damage INT,
  armor_damage INT,
  health_remaining INT,
  armor_remaining INT,
  hit_group INT,
  map_partition BIGINT,
  attacker_hltv_id INT,
  victim_hltv_id INT,
  match_date DATE,
  attacker_team STRING,
  victim_team STRING,
  hit_group_name STRING,
  weapon_class_name STRING,
  is_team_damage BOOLEAN,
  is_self_damage BOOLEAN,
  is_world_damage BOOLEAN
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/damage_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.flash_events (
  event_id STRING,
  tick BIGINT,
  match_id BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  is_bomb_planted BOOLEAN,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  flasher_steam_id BIGINT,
  flasher_name STRING,
  flasher_team_id INT,
  flasher_clan_name STRING,
  flasher_last_place_name STRING,
  flasher_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  flashed_steam_id BIGINT,
  flashed_name STRING,
  flashed_team_id INT,
  flashed_clan_name STRING,
  flashed_last_place_name STRING,
  flashed_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  flash_duration_raw DOUBLE,
  map_partition BIGINT,
  flasher_hltv_id INT,
  flashed_hltv_id INT,
  match_date DATE,
  flasher_team STRING,
  flashed_team STRING,
  flash_duration_seconds DOUBLE,
  is_team_flash BOOLEAN
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/flash_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')


CREATE TABLE main.silver.grenade_events (
  event_id STRING,
  tick BIGINT,
  match_id BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  is_bomb_planted BOOLEAN,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  projectile_id BIGINT,
  entity_id INT,
  thrower_steam_id BIGINT,
  thrower_name STRING,
  thrower_team_id INT,
  thrower_clan_name STRING,
  thrower_last_place_name STRING,
  throw_position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  grenade_type INT,
  explode_position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  explode_tick BIGINT,
  start_tick BIGINT,
  end_tick BIGINT,
  trajectory ARRAY<STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>>,
  damage_ticks ARRAY<BIGINT>,
  map_partition BIGINT,
  thrower_hltv_id INT,
  match_date DATE,
  thrower_team STRING,
  grenade_name STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/grenade_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.economy_events (
  tick BIGINT,
  match_id BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  player_steam_id BIGINT,
  player_name STRING,
  player_team_id INT,
  player_clan_name STRING,
  player_last_place_name STRING,
  event_type STRING,
  item_type INT,
  item_class INT,
  inventory_snapshot_id MAP<STRING, BIGINT>,
  map_partition BIGINT,
  player_hltv_id INT,
  match_date DATE,
  round_time DOUBLE,
  player_team STRING,
  item_name STRING,
  item_class_name STRING,
  inventory_snapshot MAP<STRING, BIGINT>,
  item_value INT,
  inventory_size INT,
  has_inventory_snapshot BOOLEAN
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/economy_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.freeze_events (
  event_id STRING,
  tick BIGINT,
  match_id BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  old_is_freezetime BOOLEAN,
  new_is_freezetime BOOLEAN,
  map_partition BIGINT,
  match_date DATE,
  freeze_state_change STRING,
  round_time DOUBLE
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/freeze_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.player_states (
  tick BIGINT,
  game_time DOUBLE,
  match_id BIGINT,
  round_num INT,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  steam_id_64 BIGINT,
  player_name STRING,
  team_id INT,
  clan_name STRING,
  player_last_place_name STRING,
  position STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  view_x DOUBLE,
  view_y DOUBLE,
  health INT,
  armor INT,
  armor_type STRING,
  has_helmet BOOLEAN,
  has_defuse_kit BOOLEAN,
  money INT,
  equipment_value INT,
  active_weapon STRING,
  is_alive BOOLEAN,
  is_ducking BOOLEAN,
  is_walking BOOLEAN,
  inventory STRING,
  map_partition BIGINT,
  player_hltv_id INT,
  player_canonical_name STRING,
  player_team_hltv_id INT,
  player_identity_status STRING,
  match_date DATE,
  team STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/player_states'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.round_events (
  event_id STRING,
  match_id BIGINT,
  round_num INT,
  start_tick BIGINT,
  end_tick BIGINT,
  winner_team_id INT,
  round_end_reason INT,
  ct_score INT,
  t_score INT,
  ct_clan_name STRING,
  t_clan_name STRING,
  objective STRING,
  map_partition BIGINT,
  match_date DATE,
  winner_team STRING,
  round_end_reason_name STRING,
  round_duration_seconds DECIMAL(27,6),
  winner_team_name STRING,
  round_winner STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/round_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.team_states (
  tick BIGINT,
  game_time DOUBLE,
  match_id BIGINT,
  round_num INT,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  team_id INT,
  score INT,
  money INT,
  equipment_value INT,
  clan_name STRING,
  alive_players INT,
  map_partition BIGINT,
  match_date DATE,
  team STRING,
  team_hltv_id INT,
  team_canonical_name STRING,
  team_identity_status STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/team_states'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

CREATE TABLE main.silver.weapon_fire_events (
  tick BIGINT,
  match_id BIGINT,
  round_num INT,
  game_time DOUBLE,
  round_start_tick BIGINT,
  round_time_from_freeze_start DOUBLE,
  round_time_from_freeze_end DOUBLE,
  round_time_from_freeze_end_source STRING,
  is_bomb_planted BOOLEAN,
  bomb_plant_tick BIGINT,
  bomb_time_remaining DOUBLE,
  bomb_time_since_plant DOUBLE,
  shooter_steam_id BIGINT,
  shooter_name STRING,
  shooter_team_id INT,
  shooter_clan_name STRING,
  shooter_last_place_name STRING,
  shooter_pos STRUCT<x: DOUBLE, y: DOUBLE, z: DOUBLE>,
  shooter_view_x DOUBLE,
  shooter_view_y DOUBLE,
  weapon_type INT,
  weapon_class INT,
  weapon STRING,
  ammo_in_clip BIGINT,
  ammo_reserve BIGINT,
  map_partition BIGINT,
  shooter_hltv_id INT,
  match_date DATE,
  shooter_team STRING,
  weapon_class_name STRING
)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/weapon_fire_events'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

-- One row per rejected map and rejection reason (pipeline/rejected_maps_dq.py). match_id and
-- map_partition keep the types of the silver source tables. The writer creates the table with
-- delta-rs and sets no table properties.
CREATE TABLE main.silver.dq_rejected_maps (
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  rejection_reason STRING)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/dq_rejected_maps'

-- Matches held for a player without an HLTV identity (pipeline/match_deferral.py): one row per map that
-- holds a blocking id, replaced for the dates of every run window. observed_players is what the resolver and the
-- blocking rule need to judge the map again.
CREATE TABLE main.silver.deferred_match_maps (
  match_id BIGINT,
  map_partition BIGINT,
  match_date DATE,
  map_name STRING,
  blocking_players ARRAY<STRUCT<steam_id_64: BIGINT, names: ARRAY<STRING>, reason: STRING>>,
  non_player_steam_ids ARRAY<BIGINT>,
  has_event_states BOOLEAN,
  observed_players ARRAY<STRUCT<steam_id_64: BIGINT, aliases: ARRAY<STRING>, clan_names: ARRAY<STRING>, has_event_state: BOOLEAN, is_non_player: BOOLEAN, in_kill_events: BOOLEAN>>,
  written_at TIMESTAMP)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/deferred_match_maps'

-- History of held matches: those deferred for a player and those with a map rejected for any other reason.
-- One row per match and holding period; released_at is NULL while the match waits. blocking_players is empty
-- when no player blocks the match. Not partitioned: a run rewrites the table when a record changes.
CREATE TABLE main.silver.deferred_match_history (
  match_id BIGINT,
  match_date DATE,
  held_since TIMESTAMP,
  released_at TIMESTAMP,
  rejection_reasons ARRAY<STRING>,
  map_partitions ARRAY<BIGINT>,
  blocking_players ARRAY<STRUCT<steam_id_64: BIGINT, names: ARRAY<STRING>, reason: STRING>>)
USING delta
LOCATION 's3://example-legacy-lake-bucket/silver/deferred_match_history'

-- Dates of window runs that have not finished (pipeline/unfinished_windows.py): a run records its dates before
-- anything else and removes them when it has finished; the date selection takes what is left. run_id is the run
-- that recorded the row.
CREATE TABLE main.silver.unfinished_window_dates (
  match_date DATE,
  run_id STRING)
USING delta
PARTITIONED BY (match_date)
LOCATION 's3://example-legacy-lake-bucket/silver/unfinished_window_dates'
