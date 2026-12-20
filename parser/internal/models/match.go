package models

import "time"

// MatchMetadata contains high-level information about a match
type MatchMetadata struct {
	MatchID  string    `json:"match_id"`  // Unique identifier for the match
	MapName  string    `json:"map_name"`  // e.g., "de_ancient", "de_mirage"
	Date     time.Time `json:"date"`      // When the match was played
	TickRate float64   `json:"tick_rate"` // Server tick rate (usually 64 or 128)
	Duration int       `json:"duration"`  // Match duration in ticks

	// Team information
	TeamCT TeamInfo `json:"team_ct"` // Counter-Terrorist team
	TeamT  TeamInfo `json:"team_t"`  // Terrorist team

	// Final scores
	ScoreCT int `json:"score_ct"` // CT final score
	ScoreT  int `json:"score_t"`  // T final score

	// Server info
	ServerName string `json:"server_name"` // Server hostname
}

// TeamInfo contains information about a team
type TeamInfo struct {
	Name    string   `json:"name"`    // Team name/clan tag
	Players []string `json:"players"` // List of player names
}
