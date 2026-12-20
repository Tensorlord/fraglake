package models

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

// Bronze layer event models - store raw data without transformations
// These models capture raw enum codes, all events (no filtering), and raw values
// All business logic and transformations are moved to the silver layer (Python/Spark)

// KillEventBronze represents a player kill (bronze layer - raw data)
type KillEventBronze struct {
	// Context
	EventID                      string   `json:"event_id"`                          // Event snapshot identifier
	Tick                         int      `json:"tick"`                              // Game tick when kill occurred
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)
	IsBombPlanted                bool     `json:"is_bomb_planted"`                   // Whether the bomb is currently planted
	BombPlantTick                *int     `json:"bomb_plant_tick"`                   // Tick when bomb was planted (nullable)
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`               // Seconds left until detonation (null when not planted)
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`             // Seconds elapsed since the bomb was planted (null when not planted)

	// Killer information - store raw enum values and enhanced team data
	KillerSteamID       *uint64     `json:"killer_steam_id"`        // Killer's Steam ID (nullable for missing killer)
	KillerName          string      `json:"killer_name"`            // Killer's name
	KillerTeam          common.Team `json:"killer_team"`            // Killer's raw team enum value
	KillerClanName      string      `json:"killer_clan_name"`       // Killer's clan name from Team.ClanName()
	KillerLastPlaceName string      `json:"killer_last_place_name"` // Killer's last known place name
	KillerArmor         int         `json:"killer_armor"`           // Killer armor value
	KillerHasHelmet     bool        `json:"killer_has_helmet"`      // Killer has helmet
	KillerHasDefuseKit  bool        `json:"killer_has_defuse_kit"`  // Killer has defuse kit
	KillerArmorType     string      `json:"killer_armor_type"`      // "none", "kevlar", "kevlar+helmet"
	KillerPos           Position    `json:"killer_pos"`             // Killer's position
	KillerViewX         float32     `json:"killer_view_x"`          // Killer's view angle yaw
	KillerViewY         float32     `json:"killer_view_y"`          // Killer's view angle pitch

	// Victim information - store raw enum values and enhanced team data
	VictimSteamID       uint64      `json:"victim_steam_id"`        // Victim's Steam ID
	VictimName          string      `json:"victim_name"`            // Victim's name
	VictimTeam          common.Team `json:"victim_team"`            // Victim's raw team enum value
	VictimClanName      string      `json:"victim_clan_name"`       // Victim's clan name from Team.ClanName()
	VictimLastPlaceName string      `json:"victim_last_place_name"` // Victim's last known place name
	VictimArmor         int         `json:"victim_armor"`           // Victim armor value
	VictimHasHelmet     bool        `json:"victim_has_helmet"`      // Victim has helmet
	VictimHasDefuseKit  bool        `json:"victim_has_defuse_kit"`  // Victim has defuse kit
	VictimArmorType     string      `json:"victim_armor_type"`      // "none", "kevlar", "kevlar+helmet"
	VictimPos           Position    `json:"victim_pos"`             // Victim's position
	VictimViewX         float32     `json:"victim_view_x"`          // Victim's view angle yaw
	VictimViewY         float32     `json:"victim_view_y"`          // Victim's view angle pitch

	// Inventory snapshots for economic analysis
	KillerInventorySnapshot map[int]int `json:"killer_inventory_snapshot,omitempty"` // Killer's inventory at time of kill
	VictimInventorySnapshot map[int]int `json:"victim_inventory_snapshot,omitempty"` // Victim's inventory at time of kill

	// Assister information (optional)
	AssisterSteamID       *uint64 `json:"assister_steam_id"`        // Assister's Steam ID (nullable)
	AssisterName          string  `json:"assister_name"`            // Assister's name
	AssisterLastPlaceName string  `json:"assister_last_place_name"` // Assister's last known place name

	// Weapon details - store raw values
	WeaponID    *int32                `json:"weapon_id"`    // Weapon entity ID (nullable)
	WeaponType  common.EquipmentType  `json:"weapon_type"`  // Raw weapon type enum value
	WeaponClass common.EquipmentClass `json:"weapon_class"` // Raw equipment class enum value

	// Kill details - store raw values from parser (not derived)
	IsHeadshot        bool `json:"is_headshot"`        // From parser event
	NoScope           bool `json:"no_scope"`           // From parser event
	ThroughSmoke      bool `json:"through_smoke"`      // From parser event
	AssistedFlash     bool `json:"assisted_flash"`     // From parser event
	AttackerBlind     bool `json:"attacker_blind"`     // From parser event
	PenetratedObjects int  `json:"penetrated_objects"` // Raw penetration count from parser

	// Distance
	Distance float64 `json:"distance"` // Distance between killer and victim

	// NOTE: Derived fields removed - calculated in silver layer:
	// IsWallbang, IsKnifeKill, IsSuicide, IsTeamKill, Weapon, WeaponClass
}

// DamageEventBronze represents damage dealt to a player (bronze layer - raw data)
type DamageEventBronze struct {
	// Context
	Tick                         int      `json:"tick"`                              // Game tick when damage occurred
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)
	IsBombPlanted                bool     `json:"is_bomb_planted"`                   // Whether the bomb is currently planted
	BombPlantTick                *int     `json:"bomb_plant_tick"`                   // Tick when bomb was planted (nullable)
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`               // Seconds left until detonation (null when not planted)
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`             // Seconds elapsed since the bomb was planted (null when not planted)

	// Attacker information - store raw enum values
	AttackerSteamID       *uint64     `json:"attacker_steam_id"`        // Attacker's Steam ID (nullable for world/environment)
	AttackerName          string      `json:"attacker_name"`            // Attacker's name
	AttackerTeam          common.Team `json:"attacker_team"`            // Attacker's raw team enum value
	AttackerClanName      string      `json:"attacker_clan_name"`       // Attacker's clan name from Team.ClanName()
	AttackerLastPlaceName string      `json:"attacker_last_place_name"` // Attacker's last known place name
	AttackerPos           Position    `json:"attacker_pos"`             // Attacker's position

	// Victim information - store raw enum values
	VictimSteamID       uint64      `json:"victim_steam_id"`        // Victim's Steam ID
	VictimName          string      `json:"victim_name"`            // Victim's name
	VictimTeam          common.Team `json:"victim_team"`            // Victim's raw team enum value
	VictimClanName      string      `json:"victim_clan_name"`       // Victim's clan name from Team.ClanName()
	VictimLastPlaceName string      `json:"victim_last_place_name"` // Victim's last known place name
	VictimPos           Position    `json:"victim_pos"`             // Victim's position

	// Damage details - store all events (no filtering)
	WeaponType      common.EquipmentType  `json:"weapon_type"`      // Raw weapon type enum value
	WeaponClass     common.EquipmentClass `json:"weapon_class"`     // Raw equipment class enum value
	HealthDamage    int                   `json:"health_damage"`    // Effective health damage (excluding over-damage)
	ArmorDamage     int                   `json:"armor_damage"`     // Effective armor damage (excluding over-damage)
	HealthRemaining int                   `json:"health_remaining"` // Victim's health after damage
	ArmorRemaining  int                   `json:"armor_remaining"`  // Victim's armor after damage

	// Hit location - store raw enum value
	HitGroup int `json:"hit_group"` // Raw hit group enum value (int)

	// NOTE: Derived fields removed - calculated in silver layer:
	// IsTeamDamage, IsFallDamage, HitGroup (string), Weapon (string)
}

// GrenadeEventBronze represents a grenade throw and explosion/effect (bronze layer - raw data)
type GrenadeEventBronze struct {
	// Context
	EventID                      string   `json:"event_id"`                          // Event snapshot identifier
	Tick                         int      `json:"tick"`                              // Game tick when thrown
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time (seconds) when thrown
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)
	IsBombPlanted                bool     `json:"is_bomb_planted"`                   // Whether the bomb is currently planted
	BombPlantTick                *int     `json:"bomb_plant_tick"`                   // Tick when bomb was planted (nullable)
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`               // Seconds left until detonation (null when not planted)
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`             // Seconds elapsed since the bomb was planted (null when not planted)

	// Identifier for linking follow-up events
	ProjectileID int64 `json:"projectile_id"`
	EntityID     *int  `json:"entity_id"` // Entity ID for updates (nullable)

	// Thrower information - store raw enum values
	ThrowerSteamID       uint64      `json:"thrower_steam_id"`        // Thrower's Steam ID
	ThrowerName          string      `json:"thrower_name"`            // Thrower's name
	ThrowerTeam          common.Team `json:"thrower_team"`            // Thrower's raw team enum value
	ThrowerClanName      string      `json:"thrower_clan_name"`       // Thrower's clan name from Team.ClanName()
	ThrowerLastPlaceName string      `json:"thrower_last_place_name"` // Thrower's last known place name
	ThrowPosition        Position    `json:"throw_position"`          // Position where grenade was thrown

	// Grenade details - store raw enum value
	GrenadeType common.EquipmentType `json:"grenade_type"` // Raw grenade type enum value

	// Effect/explosion details
	ExplodePosition Position `json:"explode_position,omitempty"` // Where it exploded/landed
	ExplodeTick     int      `json:"explode_tick,omitempty"`     // When it exploded

	// Trajectory
	Trajectory []Position `json:"trajectory,omitempty"` // Path of grenade (optional)

	// Effect duration (for smokes/molotovs) - store raw ticks
	StartTick int `json:"start_tick,omitempty"` // When effect started
	EndTick   int `json:"end_tick,omitempty"`   // When effect ended

	// Related damage ticks (HE/Incendiary aftermath)
	DamageTicks []int `json:"damage_ticks,omitempty"`

	// NOTE: Derived field removed - calculated in silver layer:
	// GrenadeType (string)
}

// FlashEventBronze represents a player being flashed (bronze layer - raw data)
type FlashEventBronze struct {
	// Context
	EventID                      string   `json:"event_id"`                          // Event snapshot identifier
	Tick                         int      `json:"tick"`                              // Game tick
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)
	IsBombPlanted                bool     `json:"is_bomb_planted"`                   // Whether the bomb is currently planted
	BombPlantTick                *int     `json:"bomb_plant_tick"`                   // Tick when bomb was planted (nullable)
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`               // Seconds left until detonation (null when not planted)
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`             // Seconds elapsed since the bomb was planted (null when not planted)

	// Flasher (attacker) information - store raw enum values
	FlasherSteamID       uint64      `json:"flasher_steam_id"`        // Flasher's Steam ID
	FlasherName          string      `json:"flasher_name"`            // Flasher's name
	FlasherTeam          common.Team `json:"flasher_team"`            // Flasher's raw team enum value
	FlasherClanName      string      `json:"flasher_clan_name"`       // Flasher's clan name from Team.ClanName()
	FlasherLastPlaceName string      `json:"flasher_last_place_name"` // Flasher's last known place name
	FlasherPos           Position    `json:"flasher_pos"`             // Flasher's position

	// Flashed (victim) information - store raw enum values
	FlashedSteamID       uint64      `json:"flashed_steam_id"`        // Victim's Steam ID
	FlashedName          string      `json:"flashed_name"`            // Victim's name
	FlashedTeam          common.Team `json:"flashed_team"`            // Victim's raw team enum value
	FlashedClanName      string      `json:"flashed_clan_name"`       // Flashed player's clan name from Team.ClanName()
	FlashedLastPlaceName string      `json:"flashed_last_place_name"` // Flashed player's last known place name
	FlashedPos           Position    `json:"flashed_pos"`             // Victim's position

	// Flash details - store raw duration value
	FlashDurationRaw float64 `json:"flash_duration_raw"` // Raw flash duration from game

	// NOTE: Derived fields removed - calculated in silver layer:
	// Duration (seconds), IsTeamFlash
}

// BombEventBronze represents bomb-related events (bronze layer - raw data)
type BombEventBronze struct {
	// Context
	EventID                      string   `json:"event_id"`                          // Event snapshot identifier
	Tick                         int      `json:"tick"`                              // Game tick
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)
	IsBombPlanted                bool     `json:"is_bomb_planted"`                   // Whether the bomb is currently planted
	BombPlantTick                *int     `json:"bomb_plant_tick"`                   // Tick when bomb was planted (nullable)
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`               // Seconds left until detonation (null when not planted)
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`             // Seconds elapsed since the bomb was planted (null when not planted)

	// Event type
	EventType string `json:"event_type"` // "plant_start", "plant", "plant_aborted", "defuse_start", "defuse", "defuse_aborted", "explode", "pickup", "drop"

	// Plant/Defuse attempt tracking
	PlantAttemptID *string `json:"plant_attempt_id,omitempty"` // Unique UUID for each plant attempt (links plant with defuse)

	// Player information - store raw enum values and enhanced team data
	PlayerSteamID       *uint64     `json:"player_steam_id"`        // Player's Steam ID (nullable)
	PlayerName          string      `json:"player_name"`            // Player's name
	PlayerTeam          common.Team `json:"player_team"`            // Player's raw team enum value
	PlayerClanName      string      `json:"player_clan_name"`       // Player's clan name from Team.ClanName()
	PlayerLastPlaceName string      `json:"player_last_place_name"` // Player's last known place name

	// Position
	Position Position `json:"position"` // Where the event occurred

	// Site - store ONLY raw enum code (rune as int32)
	BombSiteCode int32 `json:"bomb_site_code"` // Raw rune value: 'A'=65, 'B'=66, 0=Unknown

	// Timing - store separate events instead of calculated duration
	StartTick *int `json:"start_tick"` // When action started (nullable)
	EndTick   *int `json:"end_tick"`   // When action completed (nullable)

	// NOTE: Derived fields removed - calculated in silver layer:
	// BombSite (string), Duration (calculated from StartTick/EndTick)
}

// WeaponFireEventBronze represents a weapon being fired (bronze layer - raw data)
type WeaponFireEventBronze struct {
	// Context
	Tick                         int      `json:"tick"`                              // Game tick
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)
	IsBombPlanted                bool     `json:"is_bomb_planted"`                   // Whether the bomb is currently planted
	BombPlantTick                *int     `json:"bomb_plant_tick"`                   // Tick when bomb was planted (nullable)
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`               // Seconds left until detonation (null when not planted)
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`             // Seconds elapsed since the bomb was planted (null when not planted)

	// Shooter information - store raw enum values
	ShooterSteamID       uint64      `json:"shooter_steam_id"`        // Shooter's Steam ID
	ShooterName          string      `json:"shooter_name"`            // Shooter's name
	ShooterTeam          common.Team `json:"shooter_team"`            // Shooter's raw team enum value
	ShooterClanName      string      `json:"shooter_clan_name"`       // Shooter's clan name from Team.ClanName()
	ShooterLastPlaceName string      `json:"shooter_last_place_name"` // Shooter's last known place name
	ShooterPos           Position    `json:"shooter_pos"`             // Shooter's position
	ShooterViewX         float32     `json:"shooter_view_x"`          // View angle yaw
	ShooterViewY         float32     `json:"shooter_view_y"`          // View angle pitch

	// Weapon details - store raw enum values
	WeaponString *string               `json:"weapon_string"` // Weapon string from event (nullable)
	WeaponType   common.EquipmentType  `json:"weapon_type"`   // Raw weapon type enum value
	WeaponClass  common.EquipmentClass `json:"weapon_class"`  // Raw equipment class enum value

	// Ammo
	AmmoInClip  int `json:"ammo_in_clip"` // Rounds left in the magazine after the shot
	AmmoReserve int `json:"ammo_reserve"` // Reserve ammo

	// NOTE: Derived fields removed - calculated in silver layer:
	// Weapon (string), WeaponClass (string)
}

// EconomyEventBronze represents economy-related events (bronze layer - raw data)
type EconomyEventBronze struct {
	// Context
	Tick                         int      `json:"tick"`                              // Game tick
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)

	// Player information - store raw enum values
	PlayerSteamID       uint64      `json:"player_steam_id"`        // Player's Steam ID
	PlayerName          string      `json:"player_name"`            // Player's name
	PlayerTeam          common.Team `json:"player_team"`            // Player's raw team enum value
	PlayerClanName      string      `json:"player_clan_name"`       // Player's clan name from Team.ClanName()
	PlayerLastPlaceName string      `json:"player_last_place_name"` // Player's last known place name

	// Economy details
	EventType string `json:"event_type"` // "pickup", "drop", "equip"

	// Item details - store raw enum values
	ItemType  common.EquipmentType  `json:"item_type"`  // Raw equipment type enum value
	ItemClass common.EquipmentClass `json:"item_class"` // Raw equipment class enum value

	// Inventory snapshot - store raw structure with integer keys
	InventorySnapshot map[int]int `json:"inventory_snapshot"` // Raw inventory map {item_type: count}

	// NOTE: Derived field removed - calculated in silver layer:
	// EquipmentClass (string)
}

// RoundEventBronze represents round lifecycle events (bronze layer - raw data)
type RoundEventBronze struct {
	// Context
	EventID         string `json:"event_id"`          // Event snapshot identifier
	MatchID         string `json:"match_id"`          // Match identifier
	RoundNum        int    `json:"round_num"`         // Round number
	RoundStartCount int    `json:"round_start_count"` // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances

	// Round timing - store raw tick values
	StartTick int `json:"start_tick"` // Round start tick
	EndTick   int `json:"end_tick"`   // Round end tick

	// Round details - store raw values (no sanitization)

	// Winner information - store raw enum values
	WinnerTeam     common.Team           `json:"winner_team"`      // Raw winner team enum value
	RoundEndReason events.RoundEndReason `json:"round_end_reason"` // Raw round end reason enum value

	// Scores
	CTScore int `json:"ct_score"` // CT score after round
	TScore  int `json:"t_score"`  // T score after round

	// Team clan names for reliable team identification
	CTClanName string `json:"ct_clan_name"` // CT team clan name from Team.ClanName()
	TClanName  string `json:"t_clan_name"`  // T team clan name from Team.ClanName()

	// Objective
	Objective string `json:"objective"` // Round objective string (raw, not trimmed)

	// NOTE: Derived fields removed - calculated in silver layer:
	// Duration (seconds), Winner (string), RoundEndReason (string),
	// TimeLimitNormalized, MVPReason (string)
}

// GameFlowEventBronze represents high-level game state transitions (bronze layer - raw data)
type GameFlowEventBronze struct {
	// Context
	Tick                         int      `json:"tick"`                              // Game tick
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     *int     `json:"round_num"`                         // Round number (nullable for some events)
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at the last round start; 0 for global events
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               *int     `json:"round_start_tick"`                  // Round start tick (nullable)
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)

	// Event type
	EventType string `json:"event_type"` // "phase_change", "side_switch", "freeze_time"

	// Game phase information - store raw enum values
	PreviousPhase common.GamePhase `json:"previous_phase"` // Previous game phase enum value
	NewPhase      common.GamePhase `json:"new_phase"`      // New game phase enum value

	// Side switch information
	OldTeam common.Team `json:"old_team"` // Old team enum value
	NewTeam common.Team `json:"new_team"` // New team enum value

	// Freeze time information
	FreezeStartTick int `json:"freeze_start_tick"` // Freeze time start tick
	FreezeEndTick   int `json:"freeze_end_tick"`   // Freeze time end tick

	// NOTE: Derived fields removed - calculated in silver layer:
	// PreviousPhase (string), NewPhase (string), Sanitized values
}

// FreezeTimeChangedBronze represents a freeze time state change event (bronze layer - raw data)
// This event tracks when freeze time starts and ends, providing buy time vs post-buy time classification
type FreezeTimeChangedBronze struct {
	// Context
	EventID                      string   `json:"event_id"`                          // Event snapshot identifier
	Tick                         int      `json:"tick"`                              // Game tick when state changed
	MatchID                      string   `json:"match_id"`                          // Match identifier
	RoundNum                     int      `json:"round_num"`                         // Round number
	RoundStartCount              int      `json:"round_start_count"`                 // m_pGameRules.m_nRoundStartCount at round start; distinguishes replayed round instances
	GameTime                     float64  `json:"game_time"`                         // Game time in seconds
	RoundStartTick               int      `json:"round_start_tick"`                  // Round start tick for time calculations
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)

	// Freeze time state - raw boolean values from parser
	OldIsFreezetime bool `json:"old_is_freezetime"` // Previous freeze time state
	NewIsFreezetime bool `json:"new_is_freezetime"` // New freeze time state

	// NOTE: This event fires when freeze time starts (Old=False, New=True)
	// and when freeze time ends (Old=True, New=False)
	// Use NewIsFreezetime=true to identify "Buy Time" phase
	// Use NewIsFreezetime=false to identify "Post Buy Time" phase
}
