package utils

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
)

// InventorySnapshot captures a player's complete inventory state at a specific moment.
// This provides rich context for economy analysis across different event types.
type InventorySnapshot struct {
	PlayerSteamID  uint64      `json:"player_steam_id"`
	PlayerName     string      `json:"player_name"`
	PlayerTeam     common.Team `json:"player_team"`
	PlayerClanName string      `json:"player_clan_name"`
	Tick           int         `json:"tick"`
	GameTime       float64     `json:"game_time"`
	RoundNum       int         `json:"round_num"`
	Inventory      map[int]int `json:"inventory"`      // {item_type: quantity}
	InventorySize  int         `json:"inventory_size"` // Total number of different items
}

// CaptureInventorySnapshot creates a snapshot of a player's current inventory.
// This reads directly from the Player entity for maximum accuracy.
func CaptureInventorySnapshot(player *common.Player, tick int, gameTime float64, roundNum int, clanName string) InventorySnapshot {
	inventory := make(map[int]int)

	if player == nil {
		return InventorySnapshot{
			PlayerSteamID:  0,
			PlayerName:     "Unknown",
			PlayerTeam:     common.TeamUnassigned,
			PlayerClanName: clanName,
			Tick:           tick,
			GameTime:       gameTime,
			RoundNum:       roundNum,
			Inventory:      inventory,
			InventorySize:  0,
		}
	}

	// Use player.Weapons() instead of player.Inventory for better CS2 compatibility
	// player.Weapons() returns []*Equipment which is more reliable
	weapons := player.Weapons()
	for _, equipment := range weapons {
		if equipment != nil {
			// Convert to item type and increment count
			inventory[int(equipment.Type)] += 1
		}
	}

	return InventorySnapshot{
		PlayerSteamID:  player.SteamID64,
		PlayerName:     player.Name,
		PlayerTeam:     player.Team,
		PlayerClanName: clanName,
		Tick:           tick,
		GameTime:       gameTime,
		RoundNum:       roundNum,
		Inventory:      inventory,
		InventorySize:  len(inventory),
	}
}

// CaptureInventorySnapshotForPlayers creates snapshots for multiple players.
// Useful for events involving multiple players (like kills).
func CaptureInventorySnapshotForPlayers(players []*common.Player, tick int, gameTime float64, roundNum int, clanNameProvider func(uint64) string) []InventorySnapshot {
	snapshots := make([]InventorySnapshot, 0, len(players))

	for _, player := range players {
		if player != nil {
			clanName := clanNameProvider(player.SteamID64)
			snapshot := CaptureInventorySnapshot(player, tick, gameTime, roundNum, clanName)
			snapshots = append(snapshots, snapshot)
		}
	}

	return snapshots
}

// GetInventoryValue calculates the total monetary value of a player's inventory.
// Useful for economic analysis and round economy assessment.
func (s *InventorySnapshot) GetInventoryValue(pricing map[string]int) int {
	total := 0

	// Convert item_type to item_name using weapon mapping
	// Note: This would need to be imported or passed in from the calling context
	for _ = range s.Inventory {
		// This would need the WEAPON_TYPE_MAP from enum_mappings
		// For now, returning 0 - would be calculated in silver layer
		total += 0 // Placeholder
	}

	return total
}

// HasItem checks if player has a specific item type in inventory.
func (s *InventorySnapshot) HasItem(itemType int) bool {
	_, exists := s.Inventory[itemType]
	return exists
}

// GetItemCount returns the quantity of a specific item type.
func (s *InventorySnapshot) GetItemCount(itemType int) int {
	return s.Inventory[itemType]
}

// GetWeaponCategories categorizes inventory items by weapon class.
// This would need equipment class mapping from enum_mappings.
func (s *InventorySnapshot) GetWeaponCategories() map[string]int {
	categories := make(map[string]int)

	for range s.Inventory {
		// This would need the EQUIPMENT_CLASS_MAP
		// categories["Pistol"] += quantity
		// categories["Rifle"] += quantity
		// etc.
	}

	return categories
}

// IsEmpty checks if player has no items in inventory.
func (s *InventorySnapshot) IsEmpty() bool {
	return len(s.Inventory) == 0
}

// GetItemNames converts item_type IDs to human-readable names.
// This would need the WEAPON_TYPE_MAP from enum_mappings.
func (s *InventorySnapshot) GetItemNames() map[string]int {
	itemNames := make(map[string]int)

	for range s.Inventory {
		// This would need the WEAPON_TYPE_MAP
		// itemNames[weaponName] = quantity
	}

	return itemNames
}
