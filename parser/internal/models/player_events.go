package models

// PlayerConnectEvent represents a player connecting to the server
type PlayerConnectEvent struct {
	// Context
	Tick     int     `json:"tick"`      // Game tick when player connected
	GameTime float64 `json:"game_time"` // Game time in seconds
	MatchID  string  `json:"match_id"`  // Match identifier

	// Player information
	SteamID64     uint64 `json:"steam_id_64"`     // Player's Steam ID
	Name          string `json:"name"`            // Player's name
	Team          string `json:"team"`            // Player's team ("CT", "T", "Spectator", "Unassigned")
	LastPlaceName string `json:"last_place_name"` // Player's last known place name

	// Connection details
	IsBot bool `json:"is_bot"` // Is this a bot player
}

// PlayerDisconnectEvent represents a player disconnecting from the server
type PlayerDisconnectEvent struct {
	// Context
	Tick     int     `json:"tick"`      // Game tick when player disconnected
	GameTime float64 `json:"game_time"` // Game time in seconds
	MatchID  string  `json:"match_id"`  // Match identifier

	// Player information
	SteamID64     uint64 `json:"steam_id_64"`     // Player's Steam ID
	Name          string `json:"name"`            // Player's name
	Team          string `json:"team"`            // Player's team at time of disconnect
	LastPlaceName string `json:"last_place_name"` // Player's last known place name

	// Disconnection details
	Reason string `json:"reason,omitempty"` // Reason for disconnect (if available)
}

// PlayerTeamChangeEvent represents a player changing teams
type PlayerTeamChangeEvent struct {
	// Context
	Tick     int     `json:"tick"`      // Game tick when team change occurred
	GameTime float64 `json:"game_time"` // Game time in seconds
	MatchID  string  `json:"match_id"`  // Match identifier

	// Player information
	SteamID64     uint64 `json:"steam_id_64"`     // Player's Steam ID
	Name          string `json:"name"`            // Player's name
	LastPlaceName string `json:"last_place_name"` // Player's last known place name

	// Team change details
	OldTeam string `json:"old_team"` // Previous team ("CT", "T", "Spectator", "Unassigned")
	NewTeam string `json:"new_team"` // New team ("CT", "T", "Spectator", "Unassigned")

	// Round context
	RoundNum int `json:"round_num"` // Current round number
}

// PlayerJumpEvent represents a player jumping (high volume - optional)
type PlayerJumpEvent struct {
	// Context
	Tick     int     `json:"tick"`      // Game tick when jump occurred
	GameTime float64 `json:"game_time"` // Game time in seconds
	MatchID  string  `json:"match_id"`  // Match identifier
	RoundNum int     `json:"round_num"` // Round number

	// Player information
	SteamID64     uint64   `json:"steam_id_64"`     // Player's Steam ID
	Name          string   `json:"name"`            // Player's name
	Team          string   `json:"team"`            // Player's team
	Position      Position `json:"position"`        // Position where jump occurred
	LastPlaceName string   `json:"last_place_name"` // Player's last known place name

	// Jump details
	IsStanding bool `json:"is_standing"` // Whether player was standing before jump
}

// PlayerFootstepEvent represents a player footstep (very high volume - optional)
type PlayerFootstepEvent struct {
	// Context
	Tick     int     `json:"tick"`      // Game tick when footstep occurred
	GameTime float64 `json:"game_time"` // Game time in seconds
	MatchID  string  `json:"match_id"`  // Match identifier
	RoundNum int     `json:"round_num"` // Round number

	// Player information
	SteamID64     uint64   `json:"steam_id_64"`     // Player's Steam ID
	Name          string   `json:"name"`            // Player's name
	Team          string   `json:"team"`            // Player's team
	Position      Position `json:"position"`        // Position where footstep occurred
	LastPlaceName string   `json:"last_place_name"` // Player's last known place name

	// Movement details
	IsWalking bool `json:"is_walking"` // True if walking (shift), false if running
}
