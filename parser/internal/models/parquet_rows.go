package models

import (
	"encoding/json"
	"regexp"
	"strconv"
	"time"
)

// Dedicated Parquet row models keep xitongsys schema tags separate from JSON-facing bronze models.
// Complex map/list payloads are encoded to deterministic JSON strings for stable parquet writes.

type ParquetPosition struct {
	X float64 `parquet:"name=x, type=DOUBLE"`
	Y float64 `parquet:"name=y, type=DOUBLE"`
	Z float64 `parquet:"name=z, type=DOUBLE"`
}

type KillEventParquetRow struct {
	EventID                      string          `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32           `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64           `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64        `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64        `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string         `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool            `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64          `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64        `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64        `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	KillerSteamID                *int64          `parquet:"name=killer_steam_id, type=INT64, repetitiontype=OPTIONAL"`
	KillerName                   string          `parquet:"name=killer_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	KillerTeam                   int32           `parquet:"name=killer_team, type=INT32"`
	KillerClanName               string          `parquet:"name=killer_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	KillerLastPlaceName          string          `parquet:"name=killer_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	KillerPos                    ParquetPosition `parquet:"name=killer_pos"`
	KillerViewX                  float32         `parquet:"name=killer_view_x, type=FLOAT"`
	KillerViewY                  float32         `parquet:"name=killer_view_y, type=FLOAT"`
	VictimSteamID                int64           `parquet:"name=victim_steam_id, type=INT64"`
	VictimName                   string          `parquet:"name=victim_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimTeam                   int32           `parquet:"name=victim_team, type=INT32"`
	VictimClanName               string          `parquet:"name=victim_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimLastPlaceName          string          `parquet:"name=victim_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimPos                    ParquetPosition `parquet:"name=victim_pos"`
	VictimViewX                  float32         `parquet:"name=victim_view_x, type=FLOAT"`
	VictimViewY                  float32         `parquet:"name=victim_view_y, type=FLOAT"`
	AssisterSteamID              *int64          `parquet:"name=assister_steam_id, type=INT64, repetitiontype=OPTIONAL"`
	AssisterName                 string          `parquet:"name=assister_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	AssisterLastPlaceName        string          `parquet:"name=assister_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	KillerInventorySnapshot      string          `parquet:"name=killer_inventory_snapshot, type=BYTE_ARRAY, convertedtype=UTF8"`
	VictimInventorySnapshot      string          `parquet:"name=victim_inventory_snapshot, type=BYTE_ARRAY, convertedtype=UTF8"`
	KillerArmor                  int32           `parquet:"name=killer_armor, type=INT32"`
	KillerHasHelmet              bool            `parquet:"name=killer_has_helmet, type=BOOLEAN"`
	KillerHasDefuseKit           bool            `parquet:"name=killer_has_defuse_kit, type=BOOLEAN"`
	KillerArmorType              string          `parquet:"name=killer_armor_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimArmor                  int32           `parquet:"name=victim_armor, type=INT32"`
	VictimHasHelmet              bool            `parquet:"name=victim_has_helmet, type=BOOLEAN"`
	VictimHasDefuseKit           bool            `parquet:"name=victim_has_defuse_kit, type=BOOLEAN"`
	VictimArmorType              string          `parquet:"name=victim_armor_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	WeaponType                   int32           `parquet:"name=weapon_type, type=INT32"`
	WeaponClass                  int32           `parquet:"name=weapon_class, type=INT32"`
	IsHeadshot                   bool            `parquet:"name=is_headshot, type=BOOLEAN"`
	NoScope                      bool            `parquet:"name=no_scope, type=BOOLEAN"`
	ThroughSmoke                 bool            `parquet:"name=through_smoke, type=BOOLEAN"`
	AssistedFlash                bool            `parquet:"name=assisted_flash, type=BOOLEAN"`
	AttackerBlind                bool            `parquet:"name=attacker_blind, type=BOOLEAN"`
	PenetratedObjects            int32           `parquet:"name=penetrated_objects, type=INT32"`
	Distance                     float64         `parquet:"name=distance, type=DOUBLE"`
}

type DamageEventParquetRow struct {
	// EventID is the bronze upload contract's damage event identifier column.
	// The contract is name+type based and order-agnostic; placing EventID first
	// in this struct is project convention, not a contract requirement. It is
	// empty for legacy parser output (legacy semantics) and exists so the
	// column is always present in damage_events.parquet.
	EventID                      string          `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32           `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64           `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64        `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64        `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string         `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool            `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64          `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64        `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64        `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	AttackerSteamID              *int64          `parquet:"name=attacker_steam_id, type=INT64, repetitiontype=OPTIONAL"`
	AttackerName                 string          `parquet:"name=attacker_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	AttackerTeam                 int32           `parquet:"name=attacker_team, type=INT32"`
	AttackerClanName             string          `parquet:"name=attacker_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	AttackerLastPlaceName        string          `parquet:"name=attacker_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	AttackerPos                  ParquetPosition `parquet:"name=attacker_pos"`
	VictimSteamID                int64           `parquet:"name=victim_steam_id, type=INT64"`
	VictimName                   string          `parquet:"name=victim_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimTeam                   int32           `parquet:"name=victim_team, type=INT32"`
	VictimClanName               string          `parquet:"name=victim_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimLastPlaceName          string          `parquet:"name=victim_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	VictimPos                    ParquetPosition `parquet:"name=victim_pos"`
	WeaponType                   int32           `parquet:"name=weapon_type, type=INT32"`
	WeaponClass                  int32           `parquet:"name=weapon_class, type=INT32"`
	HealthDamage                 int32           `parquet:"name=health_damage, type=INT32"`
	ArmorDamage                  int32           `parquet:"name=armor_damage, type=INT32"`
	HealthRemaining              int32           `parquet:"name=health_remaining, type=INT32"`
	ArmorRemaining               int32           `parquet:"name=armor_remaining, type=INT32"`
	HitGroup                     int32           `parquet:"name=hit_group, type=INT32"`
}

type BombEventParquetRow struct {
	EventID                      string          `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32           `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64           `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64        `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64        `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string         `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool            `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64          `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64        `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64        `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	EventType                    string          `parquet:"name=event_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlantAttemptID               *string         `parquet:"name=plant_attempt_id, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	PlayerSteamID                *int64          `parquet:"name=player_steam_id, type=INT64, repetitiontype=OPTIONAL"`
	PlayerName                   string          `parquet:"name=player_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlayerTeam                   int32           `parquet:"name=player_team, type=INT32"`
	PlayerClanName               string          `parquet:"name=player_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlayerLastPlaceName          string          `parquet:"name=player_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Position                     ParquetPosition `parquet:"name=position"`
	BombSiteCode                 int32           `parquet:"name=bomb_site_code, type=INT32"`
	StartTick                    *int64          `parquet:"name=start_tick, type=INT64, repetitiontype=OPTIONAL"`
	EndTick                      *int64          `parquet:"name=end_tick, type=INT64, repetitiontype=OPTIONAL"`
}

type FlashEventParquetRow struct {
	EventID                      string          `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32           `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64           `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64        `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64        `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string         `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool            `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64          `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64        `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64        `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	FlasherSteamID               int64           `parquet:"name=flasher_steam_id, type=INT64"`
	FlasherName                  string          `parquet:"name=flasher_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	FlasherTeam                  int32           `parquet:"name=flasher_team, type=INT32"`
	FlasherClanName              string          `parquet:"name=flasher_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	FlasherLastPlaceName         string          `parquet:"name=flasher_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	FlasherPos                   ParquetPosition `parquet:"name=flasher_pos"`
	FlashedSteamID               int64           `parquet:"name=flashed_steam_id, type=INT64"`
	FlashedName                  string          `parquet:"name=flashed_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	FlashedTeam                  int32           `parquet:"name=flashed_team, type=INT32"`
	FlashedClanName              string          `parquet:"name=flashed_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	FlashedLastPlaceName         string          `parquet:"name=flashed_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	FlashedPos                   ParquetPosition `parquet:"name=flashed_pos"`
	FlashDurationRaw             float64         `parquet:"name=flash_duration_raw, type=DOUBLE"`
}

type EconomyEventParquetRow struct {
	Tick                         int64    `parquet:"name=tick, type=INT64"`
	MatchID                      int64    `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32    `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32    `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64  `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64    `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64 `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64 `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string  `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	PlayerSteamID                int64    `parquet:"name=player_steam_id, type=INT64"`
	PlayerName                   string   `parquet:"name=player_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlayerTeam                   int32    `parquet:"name=player_team, type=INT32"`
	PlayerClanName               string   `parquet:"name=player_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlayerLastPlaceName          string   `parquet:"name=player_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	EventType                    string   `parquet:"name=event_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ItemType                     int32    `parquet:"name=item_type, type=INT32"`
	ItemClass                    int32    `parquet:"name=item_class, type=INT32"`
	InventorySnapshot            string   `parquet:"name=inventory_snapshot, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type FreezeTimeChangedParquetRow struct {
	EventID                      string   `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	Tick                         int64    `parquet:"name=tick, type=INT64"`
	MatchID                      int64    `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32    `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32    `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64  `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64    `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64 `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64 `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string  `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	OldIsFreezetime              bool     `parquet:"name=old_is_freezetime, type=BOOLEAN"`
	NewIsFreezetime              bool     `parquet:"name=new_is_freezetime, type=BOOLEAN"`
}

type GrenadeEventParquetRow struct {
	EventID                      string          `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32           `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64           `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64        `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64        `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string         `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool            `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64          `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64        `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64        `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	ProjectileID                 int64           `parquet:"name=projectile_id, type=INT64"`
	EntityID                     *int32          `parquet:"name=entity_id, type=INT32, repetitiontype=OPTIONAL"`
	ThrowerSteamID               int64           `parquet:"name=thrower_steam_id, type=INT64"`
	ThrowerName                  string          `parquet:"name=thrower_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ThrowerTeam                  int32           `parquet:"name=thrower_team, type=INT32"`
	ThrowerClanName              string          `parquet:"name=thrower_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ThrowerLastPlaceName         string          `parquet:"name=thrower_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ThrowPosition                ParquetPosition `parquet:"name=throw_position"`
	GrenadeType                  int32           `parquet:"name=grenade_type, type=INT32"`
	ExplodePosition              ParquetPosition `parquet:"name=explode_position"`
	ExplodeTick                  int64           `parquet:"name=explode_tick, type=INT64"`
	StartTick                    int64           `parquet:"name=start_tick, type=INT64"`
	EndTick                      int64           `parquet:"name=end_tick, type=INT64"`
	Trajectory                   string          `parquet:"name=trajectory, type=BYTE_ARRAY, convertedtype=UTF8"`
	DamageTicks                  string          `parquet:"name=damage_ticks, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type PlayerStateParquetRow struct {
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundTimeFromFreezeEnd       float64         `parquet:"name=round_time_from_freeze_end, type=DOUBLE"`
	RoundTimeFromFreezeEndSource string          `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	SteamID64                    int64           `parquet:"name=steam_id_64, type=INT64"`
	PlayerName                   string          `parquet:"name=player_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Team                         int32           `parquet:"name=team, type=INT32"`
	ClanName                     string          `parquet:"name=clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlayerLastPlaceName          string          `parquet:"name=player_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Position                     ParquetPosition `parquet:"name=position"`
	ViewX                        float64         `parquet:"name=view_x, type=DOUBLE"`
	ViewY                        float64         `parquet:"name=view_y, type=DOUBLE"`
	Health                       int32           `parquet:"name=health, type=INT32"`
	Armor                        int32           `parquet:"name=armor, type=INT32"`
	ArmorType                    string          `parquet:"name=armor_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	HasHelmet                    bool            `parquet:"name=has_helmet, type=BOOLEAN"`
	HasDefuseKit                 bool            `parquet:"name=has_defuse_kit, type=BOOLEAN"`
	Money                        int32           `parquet:"name=money, type=INT32"`
	EquipmentValue               int32           `parquet:"name=equipment_value, type=INT32"`
	ActiveWeapon                 string          `parquet:"name=active_weapon, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	IsAlive                      bool            `parquet:"name=is_alive, type=BOOLEAN"`
	IsDucking                    bool            `parquet:"name=is_ducking, type=BOOLEAN"`
	IsScoped                     bool            `parquet:"name=is_scoped, type=BOOLEAN"`
	IsWalking                    bool            `parquet:"name=is_walking, type=BOOLEAN"`
	IsDefusing                   bool            `parquet:"name=is_defusing, type=BOOLEAN"`
	IsPlanting                   bool            `parquet:"name=is_planting, type=BOOLEAN"`
	Inventory                    string          `parquet:"name=inventory, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type PlayerEventStateParquetRow struct {
	EventID                      string          `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	EventType                    string          `parquet:"name=event_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	EventSubtype                 string          `parquet:"name=event_subtype, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	SourceTable                  string          `parquet:"name=source_table, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundTimeFromFreezeEnd       float64         `parquet:"name=round_time_from_freeze_end, type=DOUBLE"`
	RoundTimeFromFreezeEndSource string          `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	SteamID64                    int64           `parquet:"name=steam_id_64, type=INT64"`
	PlayerName                   string          `parquet:"name=player_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Team                         int32           `parquet:"name=team, type=INT32"`
	ClanName                     string          `parquet:"name=clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PlayerLastPlaceName          string          `parquet:"name=player_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Position                     ParquetPosition `parquet:"name=position"`
	ViewX                        float64         `parquet:"name=view_x, type=DOUBLE"`
	ViewY                        float64         `parquet:"name=view_y, type=DOUBLE"`
	Health                       int32           `parquet:"name=health, type=INT32"`
	Armor                        int32           `parquet:"name=armor, type=INT32"`
	ArmorType                    string          `parquet:"name=armor_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	HasHelmet                    bool            `parquet:"name=has_helmet, type=BOOLEAN"`
	HasDefuseKit                 bool            `parquet:"name=has_defuse_kit, type=BOOLEAN"`
	Money                        int32           `parquet:"name=money, type=INT32"`
	EquipmentValue               int32           `parquet:"name=equipment_value, type=INT32"`
	ActiveWeapon                 string          `parquet:"name=active_weapon, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	IsAlive                      bool            `parquet:"name=is_alive, type=BOOLEAN"`
	IsDucking                    bool            `parquet:"name=is_ducking, type=BOOLEAN"`
	IsScoped                     bool            `parquet:"name=is_scoped, type=BOOLEAN"`
	IsWalking                    bool            `parquet:"name=is_walking, type=BOOLEAN"`
	IsDefusing                   bool            `parquet:"name=is_defusing, type=BOOLEAN"`
	IsPlanting                   bool            `parquet:"name=is_planting, type=BOOLEAN"`
	Inventory                    string          `parquet:"name=inventory, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type WeaponFireEventParquetRow struct {
	Tick                         int64           `parquet:"name=tick, type=INT64"`
	MatchID                      int64           `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32           `parquet:"name=round_num, type=INT32"`
	RoundStartCount              int32           `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64         `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64           `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64        `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64        `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string         `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool            `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64          `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64        `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64        `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	ShooterSteamID               int64           `parquet:"name=shooter_steam_id, type=INT64"`
	ShooterName                  string          `parquet:"name=shooter_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ShooterTeam                  int32           `parquet:"name=shooter_team, type=INT32"`
	ShooterClanName              string          `parquet:"name=shooter_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ShooterLastPlaceName         string          `parquet:"name=shooter_last_place_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ShooterPos                   ParquetPosition `parquet:"name=shooter_pos"`
	ShooterViewX                 float64         `parquet:"name=shooter_view_x, type=DOUBLE"`
	ShooterViewY                 float64         `parquet:"name=shooter_view_y, type=DOUBLE"`
	WeaponType                   int32           `parquet:"name=weapon_type, type=INT32"`
	WeaponClass                  int32           `parquet:"name=weapon_class, type=INT32"`
	AmmoInClip                   int64           `parquet:"name=ammo_in_clip, type=INT64"`
	AmmoReserve                  int64           `parquet:"name=ammo_reserve, type=INT64"`
}

type RoundEventParquetRow struct {
	EventID         string `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	MatchID         int64  `parquet:"name=match_id, type=INT64"`
	RoundNum        int32  `parquet:"name=round_num, type=INT32"`
	RoundStartCount int32  `parquet:"name=round_start_count, type=INT32"`
	StartTick       int64  `parquet:"name=start_tick, type=INT64"`
	EndTick        int64  `parquet:"name=end_tick, type=INT64"`
	WinnerTeam     int32  `parquet:"name=winner_team, type=INT32"`
	RoundEndReason int32  `parquet:"name=round_end_reason, type=INT32"`
	CTScore        int32  `parquet:"name=ct_score, type=INT32"`
	TScore         int32  `parquet:"name=t_score, type=INT32"`
	CTClanName     string `parquet:"name=ct_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	TClanName      string `parquet:"name=t_clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Objective      string `parquet:"name=objective, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

type TeamStateParquetRow struct {
	Tick                         int64    `parquet:"name=tick, type=INT64"`
	GameTime                     float64  `parquet:"name=game_time, type=DOUBLE"`
	MatchID                      int64    `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32    `parquet:"name=round_num, type=INT32"`
	RoundStartTick               int64    `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64 `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64 `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string  `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	Team                         int32    `parquet:"name=team, type=INT32"`
	Score                        int32    `parquet:"name=score, type=INT32"`
	Money                        int32    `parquet:"name=money, type=INT32"`
	EquipmentValue               int32    `parquet:"name=equipment_value, type=INT32"`
	ClanName                     string   `parquet:"name=clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	AlivePlayers                 int32    `parquet:"name=alive_players, type=INT32"`
}

type TeamEventStateParquetRow struct {
	EventID                      string   `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	EventType                    string   `parquet:"name=event_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	EventSubtype                 string   `parquet:"name=event_subtype, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	SourceTable                  string   `parquet:"name=source_table, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Tick                         int64    `parquet:"name=tick, type=INT64"`
	GameTime                     float64  `parquet:"name=game_time, type=DOUBLE"`
	MatchID                      int64    `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32    `parquet:"name=round_num, type=INT32"`
	RoundStartTick               int64    `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64 `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64 `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string  `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	Team                         int32    `parquet:"name=team, type=INT32"`
	Score                        int32    `parquet:"name=score, type=INT32"`
	Money                        int32    `parquet:"name=money, type=INT32"`
	EquipmentValue               int32    `parquet:"name=equipment_value, type=INT32"`
	ClanName                     string   `parquet:"name=clan_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	AlivePlayers                 int32    `parquet:"name=alive_players, type=INT32"`
}

type EventIndexParquetRow struct {
	EventID                      string   `parquet:"name=event_id, type=BYTE_ARRAY, convertedtype=UTF8"`
	MatchID                      int64    `parquet:"name=match_id, type=INT64"`
	RoundNum                     int32    `parquet:"name=round_num, type=INT32"`
	Tick                         int64    `parquet:"name=tick, type=INT64"`
	GameTime                     float64  `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               int64    `parquet:"name=round_start_tick, type=INT64"`
	RoundTimeFromFreezeStart     *float64 `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64 `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string  `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	IsBombPlanted                bool     `parquet:"name=is_bomb_planted, type=BOOLEAN"`
	BombPlantTick                *int64   `parquet:"name=bomb_plant_tick, type=INT64, repetitiontype=OPTIONAL"`
	BombTimeRemaining            *float64 `parquet:"name=bomb_time_remaining, type=DOUBLE, repetitiontype=OPTIONAL"`
	BombTimeSincePlant           *float64 `parquet:"name=bomb_time_since_plant, type=DOUBLE, repetitiontype=OPTIONAL"`
	EventType                    string   `parquet:"name=event_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	EventSubtype                 string   `parquet:"name=event_subtype, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	SourceTable                  string   `parquet:"name=source_table, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

type GameFlowEventParquetRow struct {
	Tick                         int64    `parquet:"name=tick, type=INT64"`
	MatchID                      int64    `parquet:"name=match_id, type=INT64"`
	RoundNum                     *int32   `parquet:"name=round_num, type=INT32, repetitiontype=OPTIONAL"`
	RoundStartCount              int32    `parquet:"name=round_start_count, type=INT32"`
	GameTime                     float64  `parquet:"name=game_time, type=DOUBLE"`
	RoundStartTick               *int64   `parquet:"name=round_start_tick, type=INT64, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeStart     *float64 `parquet:"name=round_time_from_freeze_start, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEnd       *float64 `parquet:"name=round_time_from_freeze_end, type=DOUBLE, repetitiontype=OPTIONAL"`
	RoundTimeFromFreezeEndSource *string  `parquet:"name=round_time_from_freeze_end_source, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	EventType                    string   `parquet:"name=event_type, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	PreviousPhase                int32    `parquet:"name=previous_phase, type=INT32"`
	NewPhase                     int32    `parquet:"name=new_phase, type=INT32"`
	OldTeam                      int32    `parquet:"name=old_team, type=INT32"`
	NewTeam                      int32    `parquet:"name=new_team, type=INT32"`
	FreezeStartTick              int64    `parquet:"name=freeze_start_tick, type=INT64"`
	FreezeEndTick                int64    `parquet:"name=freeze_end_tick, type=INT64"`
}

type MatchMetadataParquetRow struct {
	MatchID         int64   `parquet:"name=match_id, type=INT64"`
	MapName         string  `parquet:"name=map_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	DateUnixMillis  int64   `parquet:"name=date_unix_millis, type=INT64"`
	DateRFC3339Nano string  `parquet:"name=date_rfc3339_nano, type=BYTE_ARRAY, convertedtype=UTF8"`
	TickRate        float64 `parquet:"name=tick_rate, type=DOUBLE"`
	Duration        int64   `parquet:"name=duration, type=INT64"`
	TeamCTName      string  `parquet:"name=team_ct_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	TeamCTPlayers   string  `parquet:"name=team_ct_players, type=BYTE_ARRAY, convertedtype=UTF8"`
	TeamTName       string  `parquet:"name=team_t_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	TeamTPlayers    string  `parquet:"name=team_t_players, type=BYTE_ARRAY, convertedtype=UTF8"`
	ScoreCT         int32   `parquet:"name=score_ct, type=INT32"`
	ScoreT          int32   `parquet:"name=score_t, type=INT32"`
	ServerName      string  `parquet:"name=server_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

var matchIDRegex = regexp.MustCompile(`\d+`)

func MapKillEventsToParquetRows(events []KillEventBronze) []KillEventParquetRow {
	rows := make([]KillEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, KillEventParquetRow{
			EventID:                      event.EventID,
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			KillerSteamID:                uint64PtrToInt64Ptr(event.KillerSteamID),
			KillerName:                   event.KillerName,
			KillerTeam:                   int32(event.KillerTeam),
			KillerClanName:               event.KillerClanName,
			KillerLastPlaceName:          event.KillerLastPlaceName,
			KillerPos:                    toParquetPosition(event.KillerPos),
			KillerViewX:                  event.KillerViewX,
			KillerViewY:                  event.KillerViewY,
			VictimSteamID:                int64(event.VictimSteamID),
			VictimName:                   event.VictimName,
			VictimTeam:                   int32(event.VictimTeam),
			VictimClanName:               event.VictimClanName,
			VictimLastPlaceName:          event.VictimLastPlaceName,
			VictimPos:                    toParquetPosition(event.VictimPos),
			VictimViewX:                  event.VictimViewX,
			VictimViewY:                  event.VictimViewY,
			AssisterSteamID:              uint64PtrToInt64Ptr(event.AssisterSteamID),
			AssisterName:                 event.AssisterName,
			AssisterLastPlaceName:        event.AssisterLastPlaceName,
			KillerInventorySnapshot:      mapIntIntToJSON(event.KillerInventorySnapshot),
			VictimInventorySnapshot:      mapIntIntToJSON(event.VictimInventorySnapshot),
			KillerArmor:                  int32(event.KillerArmor),
			KillerHasHelmet:              event.KillerHasHelmet,
			KillerHasDefuseKit:           event.KillerHasDefuseKit,
			KillerArmorType:              event.KillerArmorType,
			VictimArmor:                  int32(event.VictimArmor),
			VictimHasHelmet:              event.VictimHasHelmet,
			VictimHasDefuseKit:           event.VictimHasDefuseKit,
			VictimArmorType:              event.VictimArmorType,
			WeaponType:                   int32(event.WeaponType),
			WeaponClass:                  int32(event.WeaponClass),
			IsHeadshot:                   event.IsHeadshot,
			NoScope:                      event.NoScope,
			ThroughSmoke:                 event.ThroughSmoke,
			AssistedFlash:                event.AssistedFlash,
			AttackerBlind:                event.AttackerBlind,
			PenetratedObjects:            int32(event.PenetratedObjects),
			Distance:                     event.Distance,
		})
	}
	return rows
}

func MapDamageEventsToParquetRows(events []DamageEventBronze) []DamageEventParquetRow {
	rows := make([]DamageEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, DamageEventParquetRow{
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			AttackerSteamID:              uint64PtrToInt64Ptr(event.AttackerSteamID),
			AttackerName:                 event.AttackerName,
			AttackerTeam:                 int32(event.AttackerTeam),
			AttackerClanName:             event.AttackerClanName,
			AttackerLastPlaceName:        event.AttackerLastPlaceName,
			AttackerPos:                  toParquetPosition(event.AttackerPos),
			VictimSteamID:                int64(event.VictimSteamID),
			VictimName:                   event.VictimName,
			VictimTeam:                   int32(event.VictimTeam),
			VictimClanName:               event.VictimClanName,
			VictimLastPlaceName:          event.VictimLastPlaceName,
			VictimPos:                    toParquetPosition(event.VictimPos),
			WeaponType:                   int32(event.WeaponType),
			WeaponClass:                  int32(event.WeaponClass),
			HealthDamage:                 int32(event.HealthDamage),
			ArmorDamage:                  int32(event.ArmorDamage),
			HealthRemaining:              int32(event.HealthRemaining),
			ArmorRemaining:               int32(event.ArmorRemaining),
			HitGroup:                     int32(event.HitGroup),
		})
	}
	return rows
}

func MapBombEventsToParquetRows(events []BombEventBronze) []BombEventParquetRow {
	rows := make([]BombEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, BombEventParquetRow{
			EventID:                      event.EventID,
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			EventType:                    event.EventType,
			PlantAttemptID:               cloneStringPtr(event.PlantAttemptID),
			PlayerSteamID:                uint64PtrToInt64Ptr(event.PlayerSteamID),
			PlayerName:                   event.PlayerName,
			PlayerTeam:                   int32(event.PlayerTeam),
			PlayerClanName:               event.PlayerClanName,
			PlayerLastPlaceName:          event.PlayerLastPlaceName,
			Position:                     toParquetPosition(event.Position),
			BombSiteCode:                 event.BombSiteCode,
			StartTick:                    intPtrToInt64Ptr(event.StartTick),
			EndTick:                      intPtrToInt64Ptr(event.EndTick),
		})
	}
	return rows
}

func MapFlashEventsToParquetRows(events []FlashEventBronze) []FlashEventParquetRow {
	rows := make([]FlashEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, FlashEventParquetRow{
			EventID:                      event.EventID,
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			FlasherSteamID:               int64(event.FlasherSteamID),
			FlasherName:                  event.FlasherName,
			FlasherTeam:                  int32(event.FlasherTeam),
			FlasherClanName:              event.FlasherClanName,
			FlasherLastPlaceName:         event.FlasherLastPlaceName,
			FlasherPos:                   toParquetPosition(event.FlasherPos),
			FlashedSteamID:               int64(event.FlashedSteamID),
			FlashedName:                  event.FlashedName,
			FlashedTeam:                  int32(event.FlashedTeam),
			FlashedClanName:              event.FlashedClanName,
			FlashedLastPlaceName:         event.FlashedLastPlaceName,
			FlashedPos:                   toParquetPosition(event.FlashedPos),
			FlashDurationRaw:             event.FlashDurationRaw,
		})
	}
	return rows
}

func MapEconomyEventsToParquetRows(events []EconomyEventBronze) []EconomyEventParquetRow {
	rows := make([]EconomyEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, EconomyEventParquetRow{
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			PlayerSteamID:                int64(event.PlayerSteamID),
			PlayerName:                   event.PlayerName,
			PlayerTeam:                   int32(event.PlayerTeam),
			PlayerClanName:               event.PlayerClanName,
			PlayerLastPlaceName:          event.PlayerLastPlaceName,
			EventType:                    event.EventType,
			ItemType:                     int32(event.ItemType),
			ItemClass:                    int32(event.ItemClass),
			InventorySnapshot:            mapIntIntToJSON(event.InventorySnapshot),
		})
	}
	return rows
}

func MapFreezeTimeChangedEventsToParquetRows(events []FreezeTimeChangedBronze) []FreezeTimeChangedParquetRow {
	rows := make([]FreezeTimeChangedParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, FreezeTimeChangedParquetRow{
			EventID:                      event.EventID,
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			OldIsFreezetime:              event.OldIsFreezetime,
			NewIsFreezetime:              event.NewIsFreezetime,
		})
	}
	return rows
}

func MapGrenadeEventsToParquetRows(events []GrenadeEventBronze) []GrenadeEventParquetRow {
	rows := make([]GrenadeEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, GrenadeEventParquetRow{
			EventID:                      event.EventID,
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			ProjectileID:                 event.ProjectileID,
			EntityID:                     intPtrToInt32Ptr(event.EntityID),
			ThrowerSteamID:               int64(event.ThrowerSteamID),
			ThrowerName:                  event.ThrowerName,
			ThrowerTeam:                  int32(event.ThrowerTeam),
			ThrowerClanName:              event.ThrowerClanName,
			ThrowerLastPlaceName:         event.ThrowerLastPlaceName,
			ThrowPosition:                toParquetPosition(event.ThrowPosition),
			GrenadeType:                  int32(event.GrenadeType),
			ExplodePosition:              toParquetPosition(event.ExplodePosition),
			ExplodeTick:                  int64(event.ExplodeTick),
			StartTick:                    int64(event.StartTick),
			EndTick:                      int64(event.EndTick),
			Trajectory:                   positionsToJSON(event.Trajectory),
			DamageTicks:                  intsToJSON(event.DamageTicks),
		})
	}
	return rows
}

func MapPlayerStatesToParquetRows(states []PlayerState) []PlayerStateParquetRow {
	rows := make([]PlayerStateParquetRow, 0, len(states))
	for _, state := range states {
		rows = append(rows, PlayerStateParquetRow{
			Tick:                         int64(state.Tick),
			GameTime:                     state.GameTime,
			MatchID:                      matchIDToInt64(state.MatchID),
			RoundNum:                     int32(state.RoundNum),
			RoundTimeFromFreezeEnd:       state.RoundTimeFromFreezeEnd,
			RoundTimeFromFreezeEndSource: state.RoundTimeFromFreezeEndSource,
			SteamID64:                    int64(state.SteamID64),
			PlayerName:                   state.Name,
			Team:                         int32(state.Team),
			ClanName:                     state.ClanName,
			PlayerLastPlaceName:          state.LastPlaceName,
			Position:                     toParquetPosition(state.Position),
			ViewX:                        float64(state.ViewX),
			ViewY:                        float64(state.ViewY),
			Health:                       int32(state.Health),
			Armor:                        int32(state.Armor),
			ArmorType:                    state.ArmorType,
			HasHelmet:                    state.HasHelmet,
			HasDefuseKit:                 state.HasDefuseKit,
			Money:                        int32(state.Money),
			EquipmentValue:               int32(state.EquipmentValue),
			ActiveWeapon:                 state.ActiveWeapon,
			IsAlive:                      state.IsAlive,
			IsDucking:                    state.IsDucking,
			IsScoped:                     state.IsScoped,
			IsWalking:                    state.IsWalking,
			IsDefusing:                   state.IsDefusing,
			IsPlanting:                   state.IsPlanting,
			Inventory:                    inventoryToJSON(state.Inventory),
		})
	}
	return rows
}

func MapPlayerEventStatesToParquetRows(states []PlayerEventState) []PlayerEventStateParquetRow {
	rows := make([]PlayerEventStateParquetRow, 0, len(states))
	for _, state := range states {
		rows = append(rows, PlayerEventStateParquetRow{
			EventID:                      state.EventID,
			EventType:                    state.EventType,
			EventSubtype:                 state.EventSubtype,
			SourceTable:                  state.SourceTable,
			Tick:                         int64(state.Tick),
			GameTime:                     state.GameTime,
			MatchID:                      matchIDToInt64(state.MatchID),
			RoundNum:                     int32(state.RoundNum),
			RoundTimeFromFreezeEnd:       state.RoundTimeFromFreezeEnd,
			RoundTimeFromFreezeEndSource: state.RoundTimeFromFreezeEndSource,
			SteamID64:                    int64(state.SteamID64),
			PlayerName:                   state.Name,
			Team:                         int32(state.Team),
			ClanName:                     state.ClanName,
			PlayerLastPlaceName:          state.LastPlaceName,
			Position:                     toParquetPosition(state.Position),
			ViewX:                        float64(state.ViewX),
			ViewY:                        float64(state.ViewY),
			Health:                       int32(state.Health),
			Armor:                        int32(state.Armor),
			ArmorType:                    state.ArmorType,
			HasHelmet:                    state.HasHelmet,
			HasDefuseKit:                 state.HasDefuseKit,
			Money:                        int32(state.Money),
			EquipmentValue:               int32(state.EquipmentValue),
			ActiveWeapon:                 state.ActiveWeapon,
			IsAlive:                      state.IsAlive,
			IsDucking:                    state.IsDucking,
			IsScoped:                     state.IsScoped,
			IsWalking:                    state.IsWalking,
			IsDefusing:                   state.IsDefusing,
			IsPlanting:                   state.IsPlanting,
			Inventory:                    inventoryToJSON(state.Inventory),
		})
	}
	return rows
}

func MapWeaponFireEventsToParquetRows(events []WeaponFireEventBronze) []WeaponFireEventParquetRow {
	rows := make([]WeaponFireEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, WeaponFireEventParquetRow{
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			ShooterSteamID:               int64(event.ShooterSteamID),
			ShooterName:                  event.ShooterName,
			ShooterTeam:                  int32(event.ShooterTeam),
			ShooterClanName:              event.ShooterClanName,
			ShooterLastPlaceName:         event.ShooterLastPlaceName,
			ShooterPos:                   toParquetPosition(event.ShooterPos),
			ShooterViewX:                 float64(event.ShooterViewX),
			ShooterViewY:                 float64(event.ShooterViewY),
			WeaponType:                   int32(event.WeaponType),
			WeaponClass:                  int32(event.WeaponClass),
			AmmoInClip:                   int64(event.AmmoInClip),
			AmmoReserve:                  int64(event.AmmoReserve),
		})
	}
	return rows
}

func MapRoundEventsToParquetRows(events []RoundEventBronze) []RoundEventParquetRow {
	rows := make([]RoundEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, RoundEventParquetRow{
			EventID:         event.EventID,
			MatchID:         matchIDToInt64(event.MatchID),
			RoundNum:        int32(event.RoundNum),
			RoundStartCount: int32(event.RoundStartCount),
			StartTick:       int64(event.StartTick),
			EndTick:        int64(event.EndTick),
			WinnerTeam:     int32(event.WinnerTeam),
			RoundEndReason: int32(event.RoundEndReason),
			CTScore:        int32(event.CTScore),
			TScore:         int32(event.TScore),
			CTClanName:     event.CTClanName,
			TClanName:      event.TClanName,
			Objective:      event.Objective,
		})
	}
	return rows
}

func MapTeamStatesToParquetRows(states []TeamState) []TeamStateParquetRow {
	rows := make([]TeamStateParquetRow, 0, len(states))
	for _, state := range states {
		rows = append(rows, TeamStateParquetRow{
			Tick:                         int64(state.Tick),
			GameTime:                     state.GameTime,
			MatchID:                      matchIDToInt64(state.MatchID),
			RoundNum:                     int32(state.RoundNum),
			RoundStartTick:               int64(state.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(state.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(state.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(state.RoundTimeFromFreezeEndSource),
			Team:                         int32(state.Team),
			Score:                        int32(state.Score),
			Money:                        int32(state.Money),
			EquipmentValue:               int32(state.EquipmentValue),
			ClanName:                     state.ClanName,
			AlivePlayers:                 int32(state.AlivePlayers),
		})
	}
	return rows
}

func MapTeamEventStatesToParquetRows(states []TeamEventState) []TeamEventStateParquetRow {
	rows := make([]TeamEventStateParquetRow, 0, len(states))
	for _, state := range states {
		rows = append(rows, TeamEventStateParquetRow{
			EventID:                      state.EventID,
			EventType:                    state.EventType,
			EventSubtype:                 state.EventSubtype,
			SourceTable:                  state.SourceTable,
			Tick:                         int64(state.Tick),
			GameTime:                     state.GameTime,
			MatchID:                      matchIDToInt64(state.MatchID),
			RoundNum:                     int32(state.RoundNum),
			RoundStartTick:               int64(state.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(state.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(state.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(state.RoundTimeFromFreezeEndSource),
			Team:                         int32(state.Team),
			Score:                        int32(state.Score),
			Money:                        int32(state.Money),
			EquipmentValue:               int32(state.EquipmentValue),
			ClanName:                     state.ClanName,
			AlivePlayers:                 int32(state.AlivePlayers),
		})
	}
	return rows
}

func MapEventIndexToParquetRows(events []EventIndex) []EventIndexParquetRow {
	rows := make([]EventIndexParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, EventIndexParquetRow{
			EventID:                      event.EventID,
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     int32(event.RoundNum),
			Tick:                         int64(event.Tick),
			GameTime:                     event.GameTime,
			RoundStartTick:               int64(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			IsBombPlanted:                event.IsBombPlanted,
			BombPlantTick:                intPtrToInt64Ptr(event.BombPlantTick),
			BombTimeRemaining:            cloneFloat64Ptr(event.BombTimeRemaining),
			BombTimeSincePlant:           cloneFloat64Ptr(event.BombTimeSincePlant),
			EventType:                    event.EventType,
			EventSubtype:                 event.EventSubtype,
			SourceTable:                  event.SourceTable,
		})
	}
	return rows
}

func MapGameFlowEventsToParquetRows(events []GameFlowEventBronze) []GameFlowEventParquetRow {
	rows := make([]GameFlowEventParquetRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, GameFlowEventParquetRow{
			Tick:                         int64(event.Tick),
			MatchID:                      matchIDToInt64(event.MatchID),
			RoundNum:                     intPtrToInt32Ptr(event.RoundNum),
			RoundStartCount:              int32(event.RoundStartCount),
			GameTime:                     event.GameTime,
			RoundStartTick:               intPtrToInt64Ptr(event.RoundStartTick),
			RoundTimeFromFreezeStart:     cloneFloat64Ptr(event.RoundTimeFromFreezeStart),
			RoundTimeFromFreezeEnd:       cloneFloat64Ptr(event.RoundTimeFromFreezeEnd),
			RoundTimeFromFreezeEndSource: cloneStringPtr(event.RoundTimeFromFreezeEndSource),
			EventType:                    event.EventType,
			PreviousPhase:                int32(event.PreviousPhase),
			NewPhase:                     int32(event.NewPhase),
			OldTeam:                      int32(event.OldTeam),
			NewTeam:                      int32(event.NewTeam),
			FreezeStartTick:              int64(event.FreezeStartTick),
			FreezeEndTick:                int64(event.FreezeEndTick),
		})
	}
	return rows
}

func MapMatchMetadataToParquetRows(metadata *MatchMetadata) []MatchMetadataParquetRow {
	if metadata == nil {
		return nil
	}

	return []MatchMetadataParquetRow{{
		MatchID:         matchIDToInt64(metadata.MatchID),
		MapName:         metadata.MapName,
		DateUnixMillis:  metadata.Date.UnixMilli(),
		DateRFC3339Nano: metadata.Date.Format(time.RFC3339Nano),
		TickRate:        metadata.TickRate,
		Duration:        int64(metadata.Duration),
		TeamCTName:      metadata.TeamCT.Name,
		TeamCTPlayers:   stringSliceToJSON(metadata.TeamCT.Players),
		TeamTName:       metadata.TeamT.Name,
		TeamTPlayers:    stringSliceToJSON(metadata.TeamT.Players),
		ScoreCT:         int32(metadata.ScoreCT),
		ScoreT:          int32(metadata.ScoreT),
		ServerName:      metadata.ServerName,
	}}
}

func toParquetPosition(value Position) ParquetPosition {
	return ParquetPosition{X: value.X, Y: value.Y, Z: value.Z}
}

func matchIDToInt64(matchID string) int64 {
	if matchID == "" {
		return 0
	}
	if value, err := strconv.ParseInt(matchID, 10, 64); err == nil {
		return value
	}

	match := matchIDRegex.FindString(matchID)
	if match == "" {
		return 0
	}
	value, err := strconv.ParseInt(match, 10, 64)
	if err != nil {
		return 0
	}
	return value
}

func cloneFloat64Ptr(value *float64) *float64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneStringPtr(value *string) *string {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func intPtrToInt32Ptr(value *int) *int32 {
	if value == nil {
		return nil
	}
	converted := int32(*value)
	return &converted
}

func intPtrToInt64Ptr(value *int) *int64 {
	if value == nil {
		return nil
	}
	converted := int64(*value)
	return &converted
}

func uint64PtrToInt64Ptr(value *uint64) *int64 {
	if value == nil {
		return nil
	}
	converted := int64(*value)
	return &converted
}

func mapIntIntToJSON(value map[int]int) string {
	if len(value) == 0 {
		return "{}"
	}
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}

func positionsToJSON(value []Position) string {
	if len(value) == 0 {
		return "[]"
	}
	data, err := json.Marshal(value)
	if err != nil {
		return "[]"
	}
	return string(data)
}

func intsToJSON(value []int) string {
	if len(value) == 0 {
		return "[]"
	}
	data, err := json.Marshal(value)
	if err != nil {
		return "[]"
	}
	return string(data)
}

func inventoryToJSON(value PlayerInventory) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}

func stringSliceToJSON(value []string) string {
	if len(value) == 0 {
		return "[]"
	}
	data, err := json.Marshal(value)
	if err != nil {
		return "[]"
	}
	return string(data)
}
