package models

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
)

// PlayerState represents the state of a player at a specific tick
type PlayerState struct {
	// Identifiers
	Tick         int     `json:"tick"`                   // Game tick number
	GameTime     float64 `json:"game_time"`              // Elapsed game time in seconds
	MatchID      string  `json:"match_id"`               // Match identifier
	RoundNum     int     `json:"round_num"`              // Current round number
	RoundTimeFromFreezeEnd       float64 `json:"round_time_from_freeze_end"`                  // Seconds since freeze end (fallback to start)
	RoundTimeFromFreezeEndSource string  `json:"round_time_from_freeze_end_source"`           // "freeze_end" or "round_start"
	Interpolated bool    `json:"interpolated,omitempty"` // True if generated via interpolation

	// Player info
	SteamID64     uint64      `json:"steam_id_64"`     // Steam ID
	Name          string      `json:"player_name"`     // Player name
	Team          common.Team `json:"team"`            // Team code (0=Unassigned, 1=Spectator, 2=T, 3=CT)
	ClanName      string      `json:"clan_name"`       // Clan/team name
	LastPlaceName string      `json:"last_place_name"` // Last known place name (callout)

	// Position and orientation
	Position Position `json:"position"` // X, Y, Z coordinates
	ViewX    float32  `json:"view_x"`   // View angle yaw
	ViewY    float32  `json:"view_y"`   // View angle pitch

	// Health, armor, and utility
	Health       int    `json:"health"`         // Health points (0-100)
	Armor        int    `json:"armor"`          // Armor points (0-100)
	ArmorType    string `json:"armor_type"`     // Armor classification ("None", "Kevlar", "Kevlar_helm")
	HasHelmet    bool   `json:"has_helmet"`     // Has helmet
	HasDefuseKit bool   `json:"has_defuse_kit"` // Has defuse kit (CT only)

	// Money
	Money          int `json:"money"`           // Current money
	EquipmentValue int `json:"equipment_value"` // Total value of equipment (current/real-time)

	// Current weapon
	ActiveWeapon string `json:"active_weapon"` // Currently held weapon

	// Player state flags
	IsAlive    bool `json:"is_alive"`    // Is player alive
	IsDucking  bool `json:"is_ducking"`  // Is crouching
	IsScoped   bool `json:"is_scoped"`   // Is scoped with sniper
	IsWalking  bool `json:"is_walking"`  // Is walking (shift)
	IsDefusing bool `json:"is_defusing"` // Is defusing bomb
	IsPlanting bool `json:"is_planting"` // Is planting bomb

	// Inventory snapshot
	Inventory PlayerInventory `json:"inventory,omitempty"` // Detailed inventory state
}

// Position represents a 3D position in game
type Position struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
	Z float64 `json:"z"`
}

// PlayerInventory represents a player's full inventory at a point in time
type PlayerInventory struct {
	Weapons   []WeaponInfo  `json:"weapons,omitempty"`  // All weapons and equipment
	Grenades  []GrenadeInfo `json:"grenades,omitempty"` // Grenade counts by type
	HasDefuse bool          `json:"has_defuse"`         // Has defuse kit
}

// GrenadeInfo summarizes the remaining count of a specific grenade type.
type GrenadeInfo struct {
	Name  string `json:"name"`  // Grenade type (e.g., "Flashbang")
	Count int    `json:"count"` // Total grenades owned of this type
}

// WeaponInfo represents information about a weapon in inventory
type WeaponInfo struct {
	Name        string `json:"name"`         // Weapon name (e.g., "AK-47")
	Type        string `json:"type"`         // Equipment class (e.g., "rifle")
	AmmoInClip  int    `json:"ammo_in_clip"` // Rounds in the magazine
	AmmoReserve int    `json:"ammo_reserve"` // Reserve ammo
}
