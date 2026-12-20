package models

// EconomyInventoryItem represents a single item and count in a player's inventory snapshot.
type EconomyInventoryItem struct {
	Item  string `json:"item"`
	Count int    `json:"count"`
}

// EconomyEvent captures item pickup, drop, and equip actions for a player.
type EconomyEvent struct {
	// Context
	Tick      int     `json:"tick"`       // Game tick when the action happened
	GameTime  float64 `json:"game_time"`  // Game time in seconds
	RoundTime float64 `json:"round_time"` // Seconds elapsed in the current round
	MatchID   string  `json:"match_id"`   // Match identifier
	RoundNum  int     `json:"round_num"`  // Current round number

	// Player information
	PlayerSteamID       uint64 `json:"player_steam_id"`        // Player's Steam ID
	PlayerName          string `json:"player_name"`            // Player's name
	Team                string `json:"team"`                   // Player's team ("CT", "T", etc.)
	PlayerLastPlaceName string `json:"player_last_place_name"` // Player's last known place name

	// Event details
	EventType      string `json:"event_type"`      // "pickup", "drop", or "equip"
	ItemName       string `json:"item_name"`       // Item friendly name (e.g., "AK-47")
	ItemType       string `json:"item_type"`       // Equipment type identifier (e.g., "EqAK47")
	ItemClass      string `json:"item_class"`      // Equipment class (e.g., "Rifle")
	QuantityChange int    `json:"quantity_change"` // Inventory delta (+1 pickup, -1 drop, 0 equip)

	// Inventory snapshot after the action
	InventoryAfter []EconomyInventoryItem `json:"inventory_after,omitempty"`
}
